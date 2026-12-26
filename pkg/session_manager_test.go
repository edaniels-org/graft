package graft

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.viam.com/test"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// newTestConnection returns a connected connection whose remote has not listed its commands.
func newTestConnection(name, localRoot string) *Connection {
	daemon := newRemoteDaemon(&noopConnector{}, slog.LevelDebug)
	daemon.setState(ConnectionStateConnected)

	return newConnection(daemon, name, localRoot, "", false)
}

// newTestSessionManager returns a session manager with the given connections, and its folder of sessions.
func newTestSessionManager(t *testing.T, conns map[string]*Connection) (*SessionManager, string) {
	t.Helper()

	t.Setenv("GRAFT_STATE_HOME", t.TempDir())

	connMgr := NewConnectionManager(slog.LevelDebug)
	t.Cleanup(connMgr.Close)

	connMgr.connections = conns
	connMgr.publishConnectionsLocked()

	mgr, err := NewSessionManager(connMgr)
	test.That(t, err, test.ShouldBeNil)

	return mgr, mgr.rootPath
}

// testSessionPID is a PID that stays in use during a test.
var testSessionPID = uint64(os.Getpid())

// newTestShell reports cwd as the directory of the session testSessionPID, and returns a function that returns
// the shims of the session and one that returns the connection its prompt shows.
func newTestShell(t *testing.T, mgr *SessionManager, cwd string) (func() []string, func() string) {
	t.Helper()

	test.That(t, mgr.UpdateSessionCWD(t.Context(), testSessionPID, cwd), test.ShouldBeNil)

	sessPath := SessionPathFromRoot(mgr.rootPath, strconv.FormatUint(testSessionPID, 10))

	return func() []string {
			t.Helper()

			entries, err := os.ReadDir(filepath.Join(sessPath, "shims"))
			test.That(t, err, test.ShouldBeNil)

			var names []string
			for _, entry := range entries {
				names = append(names, entry.Name())
			}

			return names
		}, func() string {
			return readSessionFile(sessPath, currentConnectionFileName)
		}
}

func setAvailableCommands(conn *Connection, paths ...string) {
	conn.lockedDaemon().availableCommands.Store(&paths)
}

func runShimmed(ctx context.Context, mgr *SessionManager, command, cwd string) error {
	_, err := mgr.RunCommand(ctx, &graftv1.StartCommand{Pid: testSessionPID, Cwd: cwd, Command: command})

	return err
}

func TestSessionConnection(t *testing.T) {
	rootA, rootB := t.TempDir(), t.TempDir()
	connA, connB := newTestConnection("connA", rootA), newTestConnection("connB", rootB)
	mgr, _ := newTestSessionManager(t, map[string]*Connection{"connA": connA, "connB": connB})
	_, prompt := newTestShell(t, mgr, rootA)
	test.That(t, prompt(), test.ShouldEqual, "connA")

	test.That(t, mgr.UpdateSessionCWD(t.Context(), testSessionPID, rootB), test.ShouldBeNil)
	test.That(t, prompt(), test.ShouldEqual, "connB")

	_, err := mgr.PinConnection(t.Context(), testSessionPID, "nonexistent")
	test.That(t, errors.Is(err, errConnectionNotFound), test.ShouldBeTrue)

	// The pin overrides the directory, also while the connection is down and after the daemon restarts.
	_, err = mgr.PinConnection(t.Context(), testSessionPID, "connA")
	test.That(t, err, test.ShouldBeNil)
	connA.lockedDaemon().setState(ConnectionStateReconnecting)

	restarted, err := NewSessionManager(mgr.connMgr)
	test.That(t, err, test.ShouldBeNil)

	for _, currentMgr := range []*SessionManager{mgr, restarted} {
		currentMgr.tick(t.Context(), 0)
		test.That(t, prompt(), test.ShouldEqual, "connA")

		sess, sessErr := currentMgr.SessionByPID(testSessionPID)
		test.That(t, sessErr, test.ShouldBeNil)
		test.That(t, sess.CWD(), test.ShouldEqual, rootB)

		conn, selectErr := currentMgr.selectConnection(t.Context(), sess, "", rootB)
		test.That(t, selectErr, test.ShouldBeNil)
		test.That(t, conn, test.ShouldEqual, connA)
	}

	_, err = mgr.PinConnection(t.Context(), testSessionPID, "")
	test.That(t, err, test.ShouldBeNil)
	test.That(t, prompt(), test.ShouldEqual, "connB")
}

func TestShimsOutliveConnection(t *testing.T) {
	root, elsewhere := t.TempDir(), t.TempDir()
	dev := newTestConnection("dev", root)
	dev.UpdateForwardCommands([]ForwardCommandIntent{{Name: "make"}, {Name: "missing"}, {Name: "../escape"}})

	srv := newTestServer(t, nil, dev)
	shims, _ := newTestShell(t, srv.sessMgr, root)

	// Every forward has a shim until the remote says which commands it has.
	test.That(t, shims(), test.ShouldResemble, []string{"make", "missing", "sudo"})
	test.That(t, errors.Is(runShimmed(t.Context(), srv.sessMgr, "../escape", root), errForwardingNotFound), test.ShouldBeTrue)
	setAvailableCommands(dev, "/usr/bin/make")
	srv.sessMgr.tick(t.Context(), 0)
	test.That(t, shims(), test.ShouldResemble, []string{"make", "sudo"})

	dev.lockedDaemon().setStateWithReason(ConnectionStateReconnecting, "no route to host")
	srv.sessMgr.tick(t.Context(), 0)
	test.That(t, shims(), test.ShouldResemble, []string{"make", "sudo"})

	err := runShimmed(t.Context(), srv.sessMgr, "make", root)
	test.That(t, errors.Is(err, errConnectionNotConnected), test.ShouldBeTrue)
	test.That(t, err.Error(), test.ShouldContainSubstring, "dev (Reconnecting: no route to host), so make did not run")

	// The new transport of a reconnect does not forget what the remote has.
	dev.lockedDaemon().setConnectedState("", "", nil)
	srv.sessMgr.tick(t.Context(), 0)
	test.That(t, shims(), test.ShouldResemble, []string{"make", "sudo"})

	test.That(t, srv.sessMgr.UpdateSessionCWD(t.Context(), testSessionPID, elsewhere), test.ShouldBeNil)
	test.That(t, shims(), test.ShouldResemble, []string{"sudo"})
	test.That(t, srv.sessMgr.UpdateSessionCWD(t.Context(), testSessionPID, root), test.ShouldBeNil)
	test.That(t, shims(), test.ShouldResemble, []string{"make", "sudo"})

	// A command that runs right after a forward is added or removed already follows it.
	_, err = srv.RemoveConnectionForwardCommands(t.Context(),
		&graftv1.RemoveConnectionForwardCommandsRequest{ConnectionName: "dev", Commands: []string{"make"}})
	test.That(t, err, test.ShouldBeNil)
	test.That(t, shims(), test.ShouldResemble, []string{"sudo"})

	dev.lockedDaemon().setState(ConnectionStateConnected)

	_, err = srv.UpdateConnectionForwardCommands(t.Context(),
		&graftv1.UpdateConnectionForwardCommandsRequest{ConnectionName: "dev", Commands: []string{"make"}})
	test.That(t, err, test.ShouldBeNil)
	test.That(t, shims(), test.ShouldResemble, []string{"make", "sudo"})
}

// In zsh, the parent of graft in (cd elsewhere && graft run -- true) is the shell itself, which stays where it is.
func TestCommandInSubshellDoesNotMoveSession(t *testing.T) {
	root, elsewhere := t.TempDir(), t.TempDir()
	dev, other := newTestConnection("dev", root), newTestConnection("other", elsewhere)
	dev.UpdateForwardCommands([]ForwardCommandIntent{{Name: "make"}})

	other.remoteRoot = "/remote"
	other.synchronizations[elsewhere] = activeSync{destination: "/remote"}

	srv := newTestServer(t, nil, dev, other)
	shims, prompt := newTestShell(t, srv.sessMgr, root)

	selected, err := srv.SessionSelectConnection(t.Context(),
		&graftv1.SessionSelectConnectionRequest{Pid: testSessionPID, Cwd: elsewhere})
	test.That(t, err, test.ShouldBeNil)
	test.That(t, selected.GetConnectionName(), test.ShouldEqual, "other")
	test.That(t, len(selected.GetPathRemappings()), test.ShouldEqual, 1) // the synced root counts once

	_, err = srv.GetConnectionAvailableCommands(t.Context(),
		&graftv1.GetConnectionAvailableCommandsRequest{Pid: testSessionPID, Cwd: elsewhere})
	test.That(t, err, test.ShouldBeNil)

	test.That(t, prompt(), test.ShouldEqual, "dev")
	test.That(t, shims(), test.ShouldResemble, []string{"make", "sudo"})
}

// newTestServer returns a local daemon that is not running, with saved connections and with conns.
func newTestServer(t *testing.T, saved []ConnectionConfig, conns ...*Connection) *Server {
	t.Helper()

	t.Setenv("GRAFT_STATE_HOME", mkShortTempDir(t, "sess-"))

	srv, err := NewServer(&RootConfig{Connections: saved}, ServerRoleLocal, "", true, &BufferedLineWriter{MaxLines: 10}, "", slog.LevelDebug)
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(srv.Close)

	for _, conn := range conns {
		srv.connMgr.connections[conn.Name()] = conn
	}

	return srv
}

// slowConnectorFactory takes long enough to register a connection that a session served meanwhile misses it.
type slowConnectorFactory struct{ ConnectorFactory }

func (f slowConnectorFactory) CreateConnector(ctx context.Context, destURL *url.URL, identity string) (RemoteConnector, error) {
	<-time.After(200 * time.Millisecond)

	return f.ConnectorFactory.CreateConnector(ctx, destURL, identity) //nolint:wrapcheck // test fake
}

func TestShimsOfSavedConnectionBeforeItConnects(t *testing.T) {
	root := t.TempDir()
	conf := ConnectionConfig{
		Name: "dev", Destination: "ssh://host", LocalRoot: filepath.Join(root, "project"), RemoteRoot: "/remote/project",
		Forward: []string{"make"}, PrefixForward: []string{"go"},
		Synchronizations: []SynchronizationIntentConfig{{FromLocal: root, ToRemote: "/remote"}},
	}
	test.That(t, os.Mkdir(conf.LocalRoot, DirPerms), test.ShouldBeNil)

	// The first attempt to connect fails once the test lets it, and the second one never ends.
	network, retried := make(chan struct{}), make(chan struct{})

	var attempts atomic.Int32

	connector := &fakeInitConnector{initFunc: func(ctx context.Context) (bool, error) {
		if attempts.Add(1) == 1 {
			select {
			case <-network:
			case <-ctx.Done():
			}

			return false, errors.New("network is down")
		}

		close(retried)
		<-ctx.Done()

		return false, errors.Wrap(context.Cause(ctx))
	}}

	srv := newTestServer(t, []ConnectionConfig{conf})
	srv.connMgr.RegisterConnectorFactory(sshSchemeName, slowConnectorFactory{&fakeConnectorFactory{connector: connector}})
	test.That(t, srv.Run(t.Context()), test.ShouldBeNil)

	shims, prompt := newTestShell(t, srv.sessMgr, conf.LocalRoot)
	test.That(t, prompt(), test.ShouldEqual, "dev")
	test.That(t, shims(), test.ShouldResemble, []string{"dev-go", "make", "sudo"})
	test.That(t, runShimmed(t.Context(), srv.sessMgr, "make", conf.LocalRoot).Error(), test.ShouldContainSubstring, "dev (Initializing)")

	close(network)
	<-retried
	srv.sessMgr.tick(t.Context(), 0)
	test.That(t, shims(), test.ShouldResemble, []string{"dev-go", "make", "sudo"})
	test.That(t, runShimmed(t.Context(), srv.sessMgr, "make", conf.LocalRoot).Error(),
		test.ShouldContainSubstring, "dev (Reconnecting: network is down)")

	conn, err := srv.connMgr.LookupConnection("dev")
	test.That(t, err, test.ShouldBeNil)

	// A directory that only a synchronization covers has its place on the remote before that is established.
	remoteDir, ok := conn.MatchCWD(filepath.Join(root, "library"))
	test.That(t, ok, test.ShouldBeTrue)
	test.That(t, remoteDir, test.ShouldEqual, "/remote/library")
}

func TestForwardsOfSeveralConnections(t *testing.T) {
	devRoot, buildRoot, elsewhere := t.TempDir(), t.TempDir(), t.TempDir()
	dev, build, clash := newTestConnection("dev", devRoot), newTestConnection("build", buildRoot), newTestConnection("build-dev", "")
	dev.UpdateForwardCommands([]ForwardCommandIntent{{Name: "make"}, {Name: "make", Prefix: true, Everywhere: true}})
	build.UpdateForwardCommands([]ForwardCommandIntent{
		{Name: "make"},
		{Name: "make", Prefix: true, Everywhere: true},
		{Name: "dev-go", Prefix: true, Everywhere: true},
		{Name: "cc", Prefix: true, Everywhere: true},
		{Name: "build-cc"},
	})
	clash.UpdateForwardCommands([]ForwardCommandIntent{{Name: "go", Prefix: true, Everywhere: true}, {Name: "cc"}})

	mgr, _ := newTestSessionManager(t, map[string]*Connection{"dev": dev, "build": build, "build-dev": clash})
	shims, _ := newTestShell(t, mgr, elsewhere)
	sess, err := mgr.SessionByPID(testSessionPID)
	test.That(t, err, test.ShouldBeNil)

	which := func(command, cwd string) string {
		forwarded, whichErr := mgr.Which(t.Context(), sess, command, cwd)
		if whichErr != nil {
			return whichErr.Error()
		}

		return forwarded.conn.Name() + ":" + forwarded.name
	}

	// Prefixed names work everywhere, and a plain one only where its connection is the chosen one.
	test.That(t, shims(), test.ShouldResemble, []string{"build-cc", "build-dev-go", "build-make", "dev-make", "sudo"})

	for _, cwd := range []string{devRoot, buildRoot, elsewhere} {
		test.That(t, which("dev-make", cwd), test.ShouldEqual, "dev:make")
		test.That(t, which("build-make", cwd), test.ShouldEqual, "build:make")
	}

	test.That(t, which("make", devRoot), test.ShouldEqual, "dev:make")
	test.That(t, which("make", buildRoot), test.ShouldEqual, "build:make")
	test.That(t, which("make", elsewhere), test.ShouldContainSubstring, "no forwarding found")
	test.That(t, which("build-cc", elsewhere), test.ShouldEqual, "build:cc")
	test.That(t, which("build-cc", buildRoot), test.ShouldEqual, "build:build-cc")

	// A name of two connections runs on neither, unless one of them is the chosen one.
	test.That(t, which("build-dev-go", elsewhere), test.ShouldContainSubstring, "more than one connection")
	test.That(t, which("build-dev-go", elsewhere), test.ShouldContainSubstring, "build, build-dev")
	test.That(t, which("build-dev-go", buildRoot), test.ShouldEqual, "build:dev-go")
	sess.SetPinnedConnection("build-dev")
	test.That(t, which("build-dev-go", elsewhere), test.ShouldEqual, "build-dev:go")
	sess.SetPinnedConnection("")

	// Neither do the plain names in a directory of two connections.
	test.That(t, dev.SetRoots(buildRoot, ""), test.ShouldBeNil)
	test.That(t, which("make", buildRoot), test.ShouldContainSubstring, "belongs to more than one connection")
	test.That(t, which("make", buildRoot), test.ShouldContainSubstring, "build, dev")
	test.That(t, which("dev-make", buildRoot), test.ShouldEqual, "dev:make")
	test.That(t, mgr.UpdateSessionCWD(t.Context(), testSessionPID, buildRoot), test.ShouldBeNil)
	test.That(t, shims(), test.ShouldResemble, []string{"build-cc", "build-dev-go", "build-make", "dev-make", "make", "sudo"})
}

// TestPrefixedForwardsOfProjectStayThere covers prefixed commands that the graft.yaml of a repository chose. In
// other directories they could replace a local command, such as docker-compose.
func TestPrefixedForwardsOfProjectStayThere(t *testing.T) {
	project, elsewhere := t.TempDir(), t.TempDir()
	srv, configPath := newTestLocalServer(t, &RootConfig{})
	srv.connMgr.RegisterConnectorFactory(sshSchemeName, &aliasConnectorFactory{})

	_, err := srv.InitializeSSHConnection(t.Context(), &graftv1.InitializeSSHConnectionRequest{
		Name: "docker", Destination: "h", LocalRoot: project,
	})
	test.That(t, err, test.ShouldBeNil)

	client, output := newTestLocalClient(t, srv)
	for _, params := range []ConnectParams{
		{ForwardCommands: []string{"compose", "mine"}, ForwardPrefix: true},
		{ForwardCommands: []string{"mine"}, ForwardPrefix: true, ForwardEverywhere: true},
		{ForwardCommands: []string{"mine"}, ForwardPrefix: true},
	} {
		test.That(t, client.postInitConnection(t.Context(), "docker", params), test.ShouldBeNil)
	}

	test.That(t, output.String(), test.ShouldContainSubstring, "forwards:     docker-compose, docker-mine\n")
	test.That(t, len(srv.connMgr.Connections()["docker"].ForwardIntents()), test.ShouldEqual, 2)

	forwarded := func(srv *Server, cwd string) []string {
		return slices.Sorted(maps.Keys(srv.sessMgr.forwardedCommands(t.Context(), &Session{}, cwd)))
	}

	var saved RootConfig
	test.That(t, saved.Reload(configPath), test.ShouldBeNil)

	restarted, _ := newTestLocalServer(t, &saved)
	restarted.connMgr.RegisterConnectorFactory(sshSchemeName, &aliasConnectorFactory{})
	restarted.registerSavedConnections(t.Context())

	for _, current := range []*Server{srv, restarted} {
		test.That(t, forwarded(current, project), test.ShouldResemble, []string{"docker-compose", "docker-mine"})
		test.That(t, forwarded(current, elsewhere), test.ShouldResemble, []string{"docker-mine"})
	}

	// A project that asks for a removed command later does not get it everywhere.
	test.That(t, srv.RemoveForwardCommands([]string{"mine"}, "docker"), test.ShouldBeNil)
	test.That(t, client.postInitConnection(t.Context(), "docker", ConnectParams{
		ForwardCommands: []string{"mine"}, ForwardPrefix: true,
	}), test.ShouldBeNil)
	test.That(t, saved.Reload(configPath), test.ShouldBeNil)
	test.That(t, saved.Connections[0].PrefixForward, test.ShouldResemble, []string{"compose", "mine"})
	test.That(t, saved.Connections[0].PrefixForwardEverywhere, test.ShouldBeEmpty)
}

func TestLocalNameOfForwardedCommand(t *testing.T) {
	for _, tc := range []struct {
		connName, command, localName string
	}{
		{"linux1", "python3.12", "linux1-python3.12"},
		{"user@host:22", "g++", "user@host:22-g++"},
		{"büro", "make", "büro-make"},
		{"../../bin", "make", ".._.._bin-make"},
		{"-rf", "make", "_rf-make"},
		{"a b\n$(id)", "make", "a_b___id_-make"},
		{"nul\x00", "make", "nul_-make"},
	} {
		localName := ForwardCommandIntent{Name: tc.command, Prefix: true}.LocalName(tc.connName)
		test.That(t, localName, test.ShouldEqual, tc.localName)
		test.That(t, canBeShim(localName), test.ShouldBeTrue)
	}

	for _, localName := range []string{"", ".", "..", "/bin/ls", "../ls", "a\x00", strings.Repeat("a", 256)} {
		test.That(t, canBeShim(localName), test.ShouldBeFalse)
	}
}

func TestPruneSessions(t *testing.T) {
	mgr, sessionsRoot := newTestSessionManager(t, map[string]*Connection{})

	startShell := func() (string, func()) {
		shell := exec.CommandContext(t.Context(), "cat")
		stdin, err := shell.StdinPipe()
		test.That(t, err, test.ShouldBeNil)
		test.That(t, shell.Start(), test.ShouldBeNil)

		sessPath := filepath.Join(sessionsRoot, strconv.Itoa(shell.Process.Pid))
		test.That(t, os.MkdirAll(filepath.Join(sessPath, "shims"), DirPerms), test.ShouldBeNil)

		return sessPath, func() {
			stdin.Close()
			test.That(t, shell.Wait(), test.ShouldBeNil)
		}
	}

	exists := func(sessPath string) bool {
		_, err := os.Stat(sessPath)

		return err == nil
	}

	live, exitLive := startShell()
	defer exitLive()

	dead, exitDead := startShell()
	unrelated, exitUnrelated := startShell()

	defer exitUnrelated()

	reused, exitReused := startShell()
	defer exitReused()

	for _, name := range []string{"0", "junk", "-1", "99999999999999999999"} {
		test.That(t, os.MkdirAll(filepath.Join(sessionsRoot, name), DirPerms), test.ShouldBeNil)
	}

	mgr.tick(t.Context(), 0)

	for _, sessPath := range []string{live, dead, unrelated, reused} {
		test.That(t, exists(filepath.Join(sessPath, "shims", "sudo")), test.ShouldBeTrue)
	}

	entries, err := os.ReadDir(sessionsRoot)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, len(entries), test.ShouldEqual, 4)

	// Two PIDs now belong to processes that are not the ones that made the folder. Only one of them activated
	// graft, in the folder that was already there.
	for _, sessPath := range []string{live, unrelated, reused} {
		writeSessionFile(sessPath, pinnedConnectionFileName, "old")
	}

	for _, sessPath := range []string{unrelated, reused} {
		writeSessionFile(sessPath, processStartFileName, "earlier")
	}

	test.That(t, os.WriteFile(filepath.Join(reused, activatedFileName), nil, FilePerms), test.ShouldBeNil)
	exitDead()

	for range 2 {
		mgr.tick(t.Context(), 0)
		test.That(t, exists(live), test.ShouldBeTrue)
		test.That(t, readSessionFile(live, pinnedConnectionFileName), test.ShouldEqual, "old")
		test.That(t, exists(dead), test.ShouldBeFalse)
		test.That(t, exists(unrelated), test.ShouldBeFalse)
		test.That(t, exists(filepath.Join(reused, "shims")), test.ShouldBeTrue)
		test.That(t, readSessionFile(reused, pinnedConnectionFileName), test.ShouldBeEmpty)
		test.That(t, exists(filepath.Join(reused, activatedFileName)), test.ShouldBeFalse)
	}

	test.That(t, len(mgr.sessions), test.ShouldEqual, 2)
	test.That(t, os.RemoveAll(live), test.ShouldBeNil)
	mgr.tick(t.Context(), 0)
	test.That(t, len(mgr.sessions), test.ShouldEqual, 1)
}

func TestCommandRunsInItsOwnDirectory(t *testing.T) {
	remoteRoot, err := filepath.EvalSymlinks(t.TempDir())
	test.That(t, err, test.ShouldBeNil)

	localRoot := t.TempDir()
	conn := newTestConnection("dev", localRoot)
	conn.remoteRoot = remoteRoot
	conn.lockedDaemon().remoteConn = connectToTestDaemon(t, startTestRemoteDaemon(t))
	conn.UpdateForwardCommands([]ForwardCommandIntent{{Name: "pwd"}})
	setAvailableCommands(conn, "/bin/pwd")

	mgr, _ := newTestSessionManager(t, map[string]*Connection{"dev": conn})

	// The shell goes back and forth while commands run.
	done := make(chan struct{})

	var shell sync.WaitGroup

	shell.Go(func() {
		for {
			for _, cwd := range []string{localRoot, "/"} {
				if mgr.UpdateSessionCWD(t.Context(), testSessionPID, cwd) != nil {
					return
				}
			}

			select {
			case <-done:
				return
			default:
			}
		}
	})

	defer shell.Wait()
	defer close(done)

	for _, exact := range []bool{false, true, false, true} {
		cmd, runErr := mgr.RunCommand(t.Context(), &graftv1.StartCommand{
			Pid: testSessionPID, Cwd: localRoot, Command: "pwd", ExactCommand: exact,
			Persistence: graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL,
		})
		test.That(t, runErr, test.ShouldBeNil)

		output, readErr := io.ReadAll(cmd.Stdout())
		test.That(t, readErr, test.ShouldBeNil)
		test.That(t, string(output), test.ShouldEqual, remoteRoot+"\n")
	}
}

func TestClientShowsForwardsOfSeveralConnections(t *testing.T) {
	root := t.TempDir()
	dev, build := newTestConnection("dev", root), newTestConnection("build", t.TempDir())
	dev.UpdateForwardCommands([]ForwardCommandIntent{{Name: "make"}, {Name: "cc"}})
	build.UpdateForwardCommands([]ForwardCommandIntent{{Name: "make", Prefix: true, Everywhere: true}, {Name: "cc"}})
	setAvailableCommands(dev, "/usr/bin/make")

	srv := newTestServer(t, nil, dev, build)
	newTestShell(t, srv.sessMgr, root)
	t.Setenv("GRAFT_SESSION", strconv.FormatUint(testSessionPID, 10))

	client, output := newTestLocalClient(t, srv)
	client.handleErrorMiddleware = func(err error) error { return err }
	client.cwd = root

	var notes bytes.Buffer

	client.errWriter = nopWriteCloser{&notes}

	statusText, err := client.GetStatus(t.Context())
	test.That(t, err, test.ShouldBeNil)
	test.That(t, statusText, test.ShouldContainSubstring, "[current]:\n  Commands: make\n  Commands not run here from this shell: cc\n")
	test.That(t, statusText, test.ShouldContainSubstring, "  Commands: build-make\n  Commands not run here from this shell: cc\n")

	// The variables for a command go to the connection it runs on, not to the one of the directory.
	for command, connName := range map[string]string{"make": "dev", "build-make": "build", "cc": ""} {
		test.That(t, client.resolveConnectionNameForEnvForward(t.Context(),
			RunCommandOptions{CallerPID: testSessionPID, CWD: root, Command: command}), test.ShouldEqual, connName)
	}

	dev.lockedDaemon().setState(ConnectionStateReconnecting)

	statusText, err = client.GetStatus(t.Context())
	test.That(t, err, test.ShouldBeNil)
	test.That(t, statusText, test.ShouldContainSubstring, "[current]:\n  Commands unavailable until connected: cc, make\n")
	test.That(t, client.Which(t.Context(), "make"), test.ShouldBeNil)
	test.That(t, output.String(), test.ShouldEqual, "dev: /usr/bin/make\n")
	test.That(t, notes.String(), test.ShouldEqual,
		"dev is reconnecting, so make fails until it is connected\nalso forwarded by build (as build-make)\n")
}

// A shell leaves its directory in a file if the daemon does not answer.
func TestDaemonTakesUnansweredCWD(t *testing.T) {
	rootA, rootB := t.TempDir(), t.TempDir()
	connA, connB := newTestConnection("connA", rootA), newTestConnection("connB", rootB)
	mgr, _ := newTestSessionManager(t, map[string]*Connection{"connA": connA, "connB": connB})
	_, prompt := newTestShell(t, mgr, rootA)

	unanswered := filepath.Join(SessionPathFromRoot(mgr.rootPath, strconv.FormatUint(testSessionPID, 10)), UnansweredCWDFileName)
	test.That(t, os.WriteFile(unanswered, []byte(rootB), 0o600), test.ShouldBeNil)

	// The report of before comes late.
	stoppedWaiting, cancel := context.WithCancel(t.Context())
	cancel()
	test.That(t, mgr.UpdateSessionCWD(stoppedWaiting, testSessionPID, rootA), test.ShouldNotBeNil)

	mgr.tick(t.Context(), 0)
	test.That(t, prompt(), test.ShouldEqual, "connB")
	test.That(t, localPathExists(unanswered), test.ShouldBeFalse)

	// What the shell reports later counts.
	test.That(t, os.WriteFile(unanswered, []byte(rootB), 0o600), test.ShouldBeNil)
	test.That(t, mgr.UpdateSessionCWD(t.Context(), testSessionPID, rootA), test.ShouldBeNil)
	mgr.tick(t.Context(), 0)
	test.That(t, prompt(), test.ShouldEqual, "connA")
}

// firstConnectRequests are the requests that need a connection, by name or as that of the directory.
var firstConnectRequests = map[string]func(ctx context.Context, srv *Server, cwd string) error{
	"run by name": func(ctx context.Context, srv *Server, cwd string) error {
		_, err := srv.sessMgr.RunCommand(ctx, &graftv1.StartCommand{Command: "true", ExactCommand: true, ConnectionName: "dev", Cwd: cwd})

		return err
	},
	"run in directory": func(ctx context.Context, srv *Server, cwd string) error {
		_, err := srv.sessMgr.RunCommand(ctx, &graftv1.StartCommand{Command: "true", ExactCommand: true, Cwd: cwd})

		return err
	},
	"use": func(ctx context.Context, srv *Server, _ string) error {
		_, err := srv.sessMgr.PinConnection(ctx, testSessionPID, "dev")

		return err
	},
	"available-commands by name": func(ctx context.Context, srv *Server, cwd string) error {
		_, err := srv.GetConnectionAvailableCommands(ctx, &graftv1.GetConnectionAvailableCommandsRequest{
			Pid: testSessionPID, ConnectionName: "dev", Cwd: cwd,
		})

		return err
	},
	"available-commands in directory": func(ctx context.Context, srv *Server, cwd string) error {
		_, err := srv.GetConnectionAvailableCommands(ctx, &graftv1.GetConnectionAvailableCommandsRequest{Pid: testSessionPID, Cwd: cwd})

		return err
	},
}

// startFirstConnect starts to connect dev, as after graft daemon restart. The host answers once the returned channel is closed.
func startFirstConnect(t *testing.T, project string) (*Server, chan struct{}) {
	t.Helper()

	answers := make(chan struct{})
	srv, _ := newTestLocalServer(t, &RootConfig{Connections: []ConnectionConfig{{
		Name: "dev", Destination: "ssh://host", LocalRoot: project,
	}}})
	srv.connMgr.RegisterConnectorFactory(sshSchemeName, &fakeConnectorFactory{connector: &mockReconnectConnector{
		destination: "ssh://host", initGate: answers, connectOK: true, oneShotOut: "/home/test",
	}})

	go srv.connectSavedConnections(t.Context(), srv.registerSavedConnections(t.Context()))

	return srv, answers
}

func TestRequestsWaitForFirstConnect(t *testing.T) {
	for name, request := range firstConnectRequests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				project := t.TempDir()
				srv, answers := startFirstConnect(t, project)
				results := make(chan error, 1)

				go func() { results <- request(t.Context(), srv, project) }()

				<-time.After(firstConnectWait / 2)
				test.That(t, results, test.ShouldBeEmpty)

				close(answers)

				// There is no remote daemon to run a command.
				err := <-results
				test.That(t, errors.Is(err, errConnectionNotConnected), test.ShouldBeFalse)

				state, _ := srv.connMgr.Connections()["dev"].State()
				test.That(t, state, test.ShouldEqual, ConnectionStateConnected)
			})
		})
	}
}

// Only the first command pays for a host that does not answer.
func TestRequestsWaitOnceForHangingHost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		project := t.TempDir()
		srv, _ := startFirstConnect(t, project)

		synctest.Wait()

		start := time.Now()

		test.That(t, firstConnectRequests["run in directory"](t.Context(), srv, project), test.ShouldNotBeNil)
		test.That(t, time.Since(start), test.ShouldEqual, firstConnectWait)

		for _, request := range firstConnectRequests {
			start = time.Now()

			test.That(t, request(t.Context(), srv, project), test.ShouldNotBeNil)
			test.That(t, time.Since(start), test.ShouldEqual, time.Duration(0))
		}
	})
}
