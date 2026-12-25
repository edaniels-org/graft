package graft

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.viam.com/test"
	"golang.org/x/crypto/ssh/agent"
	"google.golang.org/grpc"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// fakeAgentForwardServer implements the ForwardSSHAgent bidi stream server
// side: the first Recv yields the queued handshake message and later Recvs
// block until the context is canceled.
type fakeAgentForwardServer struct {
	grpc.ServerStream

	//nolint:containedctx // a stream's context is inherent to the faked interface
	ctx context.Context

	mu        sync.Mutex
	handshake *graftv1.ForwardSSHAgentRequest
}

func newFakeAgentForwardServer(ctx context.Context, connName string) *fakeAgentForwardServer {
	return &fakeAgentForwardServer{
		ctx:       ctx,
		handshake: &graftv1.ForwardSSHAgentRequest{ConnectionName: connName},
	}
}

func (f *fakeAgentForwardServer) Context() context.Context { return f.ctx }

func (f *fakeAgentForwardServer) Recv() (*graftv1.ForwardSSHAgentRequest, error) {
	f.mu.Lock()
	msg := f.handshake
	f.handshake = nil
	f.mu.Unlock()

	if msg != nil {
		return msg, nil
	}

	<-f.ctx.Done()

	return nil, errors.Wrap(f.ctx.Err())
}

func (f *fakeAgentForwardServer) Send(*graftv1.ForwardSSHAgentResponse) error { return nil }

// waitForAgentForwardEntry polls until srv's forward entry for connName
// satisfies want (e.g. registered, replaced, or gone) and returns it.
func waitForAgentForwardEntry(
	t *testing.T,
	srv *Server,
	connName string,
	want func(*sshAgentForward) bool,
) *sshAgentForward {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)

	for time.Now().Before(deadline) {
		srv.serverMu.Lock()
		entry := srv.sshAuthSockPaths[connName]
		srv.serverMu.Unlock()

		if want(entry) {
			return entry
		}

		time.Sleep(5 * time.Millisecond)
	}

	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	test.That(t, want(srv.sshAuthSockPaths[connName]), test.ShouldBeTrue)

	return srv.sshAuthSockPaths[connName]
}

func TestForwardSSHAgentReplacesStaleForward(t *testing.T) {
	// A short path keeps the agent socket under the unix socket path limit.
	stateDir, err := os.MkdirTemp("/tmp", "af-") //nolint:usetesting // t.TempDir path too long for Unix socket
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(func() { os.RemoveAll(stateDir) })

	srv := &Server{role: ServerRoleRemote, sockPath: filepath.Join(stateDir, "graftd.sock")}

	// First forward registers and parks in Accept.
	ctx1 := t.Context()

	err1 := make(chan error, 1)

	go func() { err1 <- srv.ForwardSSHAgent(newFakeAgentForwardServer(ctx1, "c")) }()

	first := waitForAgentForwardEntry(t, srv, "c", func(e *sshAgentForward) bool { return e != nil })

	// The socket lives in a directory only its owner can enter.
	sockDirInfo, err := os.Stat(filepath.Dir(first.sockPath))
	test.That(t, err, test.ShouldBeNil)
	test.That(t, sockDirInfo.Mode().Perm(), test.ShouldEqual, os.FileMode(0o700))
	test.That(t, filepath.Dir(filepath.Dir(first.sockPath)), test.ShouldEqual, stateDir)

	// A second forward for the same connection arrives while the first is
	// still registered (its stream outlived the local side, so cleanup never
	// ran). The new stream is by definition the live one: it must replace the
	// stale entry, not be rejected. The old behavior - erroring with "already
	// active" - made the local side retry in a hot loop.
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	err2 := make(chan error, 1)

	go func() { err2 <- srv.ForwardSSHAgent(newFakeAgentForwardServer(ctx2, "c")) }()

	second := waitForAgentForwardEntry(t, srv, "c", func(e *sshAgentForward) bool {
		return e != nil && e != first
	})

	// The replacement binds the same path, so commands holding the old
	// SSH_AUTH_SOCK reach the agent again.
	test.That(t, second.sockPath, test.ShouldEqual, first.sockPath)

	// Exactly one entry exists, and it's the replacement's.
	srv.serverMu.Lock()
	test.That(t, len(srv.sshAuthSockPaths), test.ShouldEqual, 1)
	test.That(t, srv.sshAuthSockPaths["c"], test.ShouldEqual, second)
	srv.serverMu.Unlock()

	// The replaced handler unwound (its listener was closed) and did not
	// clobber the replacement's map entry or socket file.
	select {
	case <-err1:
	case <-time.After(5 * time.Second):
		test.That(t, "timeout waiting for replaced handler to unwind", test.ShouldBeEmpty)
	}

	_, statErr := os.Stat(second.sockPath)
	test.That(t, statErr, test.ShouldBeNil)

	srv.serverMu.Lock()
	test.That(t, srv.sshAuthSockPaths["c"], test.ShouldEqual, second)
	srv.serverMu.Unlock()

	// Canceling the replacement's stream ends its handler and cleans up its
	// own entry.
	cancel2()
	test.That(t, <-err2, test.ShouldBeNil)
	waitForAgentForwardEntry(t, srv, "c", func(e *sshAgentForward) bool { return e == nil })
}

func TestHoldAgentForwardBackoffSkipsCanceledContext(t *testing.T) {
	// An explicit stop racing the failure cancels the forward's context
	// first; recording a failure behind it would leave a stale count that
	// doubles the next start's backoff.
	daemon := newRemoteDaemon(&noopConnector{}, slog.LevelDebug)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	daemon.holdAgentForwardBackoff(ctx, "c")

	daemon.mu.Lock()
	test.That(t, daemon.agentForwardFailures, test.ShouldBeEmpty)
	daemon.mu.Unlock()
}

func TestAgentForwardBackoffDuration(t *testing.T) {
	oldBase, oldMax := agentForwardBaseBackoff, agentForwardMaxBackoff
	agentForwardBaseBackoff = time.Second
	agentForwardMaxBackoff = 30 * time.Second

	t.Cleanup(func() { agentForwardBaseBackoff, agentForwardMaxBackoff = oldBase, oldMax })

	test.That(t, agentForwardBackoffFor(1), test.ShouldEqual, time.Second)
	test.That(t, agentForwardBackoffFor(2), test.ShouldEqual, 2*time.Second)
	test.That(t, agentForwardBackoffFor(3), test.ShouldEqual, 4*time.Second)
	test.That(t, agentForwardBackoffFor(6), test.ShouldEqual, 30*time.Second)
	// Many consecutive failures stay capped, never overflowing the shift.
	test.That(t, agentForwardBackoffFor(64), test.ShouldEqual, 30*time.Second)
}

func TestStartAgentForwardBackoff(t *testing.T) {
	oldBase := agentForwardBaseBackoff
	agentForwardBaseBackoff = time.Hour // only an explicit cancel unblocks the test

	t.Cleanup(func() { agentForwardBaseBackoff = oldBase })

	daemon := newRemoteDaemon(&noopConnector{}, slog.LevelDebug)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	daemon.runCtx = ctx

	daemon.startAgentForward("c")

	// The forward fails immediately (no remote client conn). Once the failure
	// is recorded, the slot stays held for the backoff window, so the
	// reconcile loop's every-second startAgentForward calls no-op instead of
	// hot-looping restarts (~120 errors/min in production).
	deadline := time.Now().Add(5 * time.Second)

	for time.Now().Before(deadline) {
		daemon.mu.Lock()
		failures := daemon.agentForwardFailures["c"]
		daemon.mu.Unlock()

		if failures == 1 {
			break
		}

		time.Sleep(5 * time.Millisecond)
	}

	daemon.mu.Lock()
	test.That(t, daemon.agentForwardFailures["c"], test.ShouldEqual, 1)
	daemon.mu.Unlock()

	_, _, started := daemon.tryBeginAgentForward("c")
	test.That(t, started, test.ShouldBeFalse)

	// Tearing down the daemon context unblocks the backoff wait and frees
	// the slot.
	cancel()

	deadline = time.Now().Add(5 * time.Second)

	var freed bool

	for time.Now().Before(deadline) {
		if _, _, started := daemon.tryBeginAgentForward("c"); started {
			freed = true

			break
		}

		time.Sleep(5 * time.Millisecond)
	}

	test.That(t, freed, test.ShouldBeTrue)

	// Clean up the slot the successful probe reserved.
	daemon.endAgentForward("c")
}

// serveSSHAgent runs an SSH agent with a new key on the socket at path. The returned func stops it as if its process ended.
func serveSSHAgent(t *testing.T, path string) (*agent.Key, func()) {
	t.Helper()

	_, key, err := ed25519.GenerateKey(rand.Reader)
	test.That(t, err, test.ShouldBeNil)

	keyring := agent.NewKeyring()
	test.That(t, keyring.Add(agent.AddedKey{PrivateKey: key}), test.ShouldBeNil)

	keys, err := keyring.List()
	test.That(t, err, test.ShouldBeNil)

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
	test.That(t, err, test.ShouldBeNil)

	var (
		mu    sync.Mutex
		conns []net.Conn
	)

	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			mu.Lock()

			conns = append(conns, conn)

			mu.Unlock()

			go agent.ServeAgent(keyring, conn) //nolint:errcheck // until the test closes it
		}
	}()

	stop := func() {
		listener.Close()

		mu.Lock()
		defer mu.Unlock()

		for _, conn := range conns {
			conn.Close()
		}
	}
	t.Cleanup(stop)

	return keys[0], stop
}

func TestSSHAgentForwardUsesRestartedAgent(t *testing.T) {
	sockPath, srv := startTestRemoteDaemonWithServer(t)
	agentPath := testSocketPath(t, "agent.sock")
	t.Setenv("SSH_AUTH_SOCK", agentPath)

	daemon := testDaemonForRelay(connectToTestDaemon(t, sockPath))
	key, stopAgent := serveSSHAgent(t, agentPath)
	ctx, stop := context.WithCancel(t.Context())
	forwarded := make(chan error, 1)

	go func() { forwarded <- daemon.ForwardSSHAgent(ctx, "restarted") }()

	remote := waitForAgentForwardEntry(t, srv, "restarted", func(entry *sshAgentForward) bool { return entry != nil })
	listKeys := func() ([]*agent.Key, error) {
		conn, err := (&net.Dialer{}).DialContext(t.Context(), "unix", remote.sockPath)
		test.That(t, err, test.ShouldBeNil)

		defer conn.Close()

		return agent.NewClient(conn).List()
	}

	keys, err := listKeys()
	test.That(t, err, test.ShouldBeNil)
	test.That(t, keys, test.ShouldHaveLength, 1)
	test.That(t, keys[0].Blob, test.ShouldResemble, key.Blob)

	// While there is no agent, requests fail and the forward stays.
	stopAgent()

	_, err = listKeys()
	test.That(t, err, test.ShouldNotBeNil)

	newKey, _ := serveSSHAgent(t, agentPath)
	keys, err = listKeys()
	test.That(t, err, test.ShouldBeNil)
	test.That(t, keys, test.ShouldHaveLength, 1)
	test.That(t, keys[0].Blob, test.ShouldResemble, newKey.Blob)

	stop()
	<-forwarded
}

func TestForwardAgentWithoutAgent(t *testing.T) {
	srv, _ := newTestLocalServer(t, &RootConfig{})
	srv.connMgr.RegisterConnectorFactory(sshSchemeName, &aliasConnectorFactory{})
	test.That(t, connectSSH(t.Context(), srv, "dev", "host"), test.ShouldBeNil)

	client, _ := newTestLocalClient(t, srv)
	set := func(enabled bool) error { return client.SetForwardAgent(t.Context(), enabled, "dev") }
	reason := func() string {
		resp, err := srv.ListConnections(t.Context(), &graftv1.ListConnectionsRequest{})
		test.That(t, err, test.ShouldBeNil)

		return resp.GetConnections()["dev"].GetStateReason()
	}

	t.Setenv("SSH_AUTH_SOCK", "")
	test.That(t, set(true).Error(), test.ShouldContainSubstring, "without SSH_AUTH_SOCK")
	test.That(t, set(false), test.ShouldBeNil)

	// Connecting goes on, and an agent that comes later is forwarded.
	test.That(t, client.postInitConnection(t.Context(), "dev", ConnectParams{ForwardAgent: true}), test.ShouldBeNil)
	test.That(t, srv.rootConfig.Connections[0].ForwardAgent, test.ShouldBeTrue)

	agentPath := testSocketPath(t, "agent.sock")
	t.Setenv("SSH_AUTH_SOCK", agentPath)

	_, stopAgent := serveSSHAgent(t, agentPath)
	test.That(t, set(true), test.ShouldBeNil)
	test.That(t, reason(), test.ShouldBeEmpty)

	stopAgent()
	test.That(t, reason(), test.ShouldContainSubstring, "can not reach the SSH agent")

	test.That(t, set(false), test.ShouldBeNil)
	test.That(t, reason(), test.ShouldBeEmpty)
}

func TestDaemonClosesWhileSSHAgentDoesNotAnswer(t *testing.T) {
	sockPath, srv := startTestRemoteDaemonWithServer(t)
	agentPath := testSocketPath(t, "agent.sock")
	t.Setenv("SSH_AUTH_SOCK", agentPath)

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", agentPath)
	test.That(t, err, test.ShouldBeNil)

	defer listener.Close()

	daemon := testDaemonForRelay(connectToTestDaemon(t, sockPath))
	daemon.runCtx = t.Context()
	daemon.startAgentForward("silent")

	remote := waitForAgentForwardEntry(t, srv, "silent", func(entry *sshAgentForward) bool { return entry != nil })
	conn, err := (&net.Dialer{}).DialContext(t.Context(), "unix", remote.sockPath)
	test.That(t, err, test.ShouldBeNil)

	defer conn.Close()

	go agent.NewClient(conn).List() //nolint:errcheck // it gets no answer

	asked, err := listener.Accept()
	test.That(t, err, test.ShouldBeNil)

	defer asked.Close()

	_, err = asked.Read(make([]byte, 1))
	test.That(t, err, test.ShouldBeNil)

	closed := make(chan struct{})

	go func() {
		defer close(closed)

		errors.Unchecked(daemon.Close())
	}()

	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("closing the daemon waits for the SSH agent")
	}
}
