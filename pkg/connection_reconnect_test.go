package graft

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"go.viam.com/test"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// mockRemoteDaemonConnection implements RemoteDaemonConnection for testing.
type mockRemoteDaemonConnection struct {
	clientConn *grpc.ClientConn
}

func newMockRemoteDaemonConnection() *mockRemoteDaemonConnection {
	// Another program could get a port that was let go.
	cc, err := grpc.NewClient("passthrough:///nobody",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return nil, syscall.ECONNREFUSED }),
	)
	if err != nil {
		panic(err)
	}

	return &mockRemoteDaemonConnection{clientConn: cc}
}

func (m *mockRemoteDaemonConnection) ClientConn() *grpc.ClientConn {
	return m.clientConn
}

func (m *mockRemoteDaemonConnection) Close() error {
	if err := m.clientConn.Close(); err != nil {
		return errors.Wrap(err)
	}

	return nil
}

// mockReconnectConnector implements RemoteConnector for reconnect tests.
type mockReconnectConnector struct {
	destination string
	initCount   atomic.Int32
	closeCount  atomic.Int32
	mu          sync.Mutex
	initErr     error
	connectOK   bool
	oneShotOut  string
	initGate    chan struct{} // if non-nil, InitializeRemote blocks until closed
	onInit      func(count int32)
}

func (m *mockReconnectConnector) Destination() string     { return m.destination }
func (m *mockReconnectConnector) SafeDestination() string { return m.destination }
func (m *mockReconnectConnector) Identity() string        { return "" }
func (m *mockReconnectConnector) StateFields() []any      { return nil }

func (m *mockReconnectConnector) InitializeRemote(ctx context.Context) (bool, error) {
	count := m.initCount.Add(1)

	if m.onInit != nil {
		m.onInit(count)
	}

	if m.initGate != nil {
		select {
		case <-m.initGate:
		case <-ctx.Done():
			return false, errors.Wrap(context.Cause(ctx))
		}
	}

	m.mu.Lock()
	err := m.initErr
	m.mu.Unlock()

	if err != nil {
		return false, err
	}

	return false, nil
}

func (m *mockReconnectConnector) DeinitializeRemote(_ context.Context) error {
	return nil
}

func (m *mockReconnectConnector) RunOneShotCommand(_ context.Context, command string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	switch command {
	case unameOSCmd + " && " + unameArchCmd + " && " + homeDirCmd:
		return "Linux\nx86_64\n" + m.oneShotOut + "\n", nil
	case privatePathCheck(m.oneShotOut, "d") + " && " + privatePathCheck(filepath.Join(m.oneShotOut, daemonBinName(osLinux, "amd64")), "f"):
		// No daemon has to be shut down before the installation then, which takes seconds.
		return "", errors.New("no daemon binary")
	default:
		return "", nil
	}
}

func (m *mockReconnectConnector) ConnectToRemoteDaemon(
	_ context.Context,
	_ string,
	_ string,
) (RemoteDaemonConnection, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.connectOK {
		return nil, false, nil
	}

	return newMockRemoteDaemonConnection(), true, nil
}

func (m *mockReconnectConnector) CopyFile(_ context.Context, _, _, _ string) error {
	return nil
}

func (m *mockReconnectConnector) Close() error {
	m.closeCount.Add(1)

	return nil
}

// newTestDaemon returns a daemon that is connected through connector.
func newTestDaemon(t *testing.T, connector RemoteConnector) *remoteDaemon {
	t.Helper()

	d := newRemoteDaemon(connector, slog.LevelDebug)
	d.runCtx = t.Context()
	d.setConnectedState("/home/test", "", newMockRemoteDaemonConnection())
	d.setState(ConnectionStateConnected)

	return d
}

func TestReconnectSkipsClosedConnection(t *testing.T) {
	connector := &mockReconnectConnector{destination: "test://host"}
	daemon := newTestDaemon(t, connector)

	test.That(t, daemon.Close(), test.ShouldBeNil)

	result := daemon.Reconnect(t.Context())
	test.That(t, result, test.ShouldBeFalse)

	state, _ := daemon.State()
	test.That(t, state, test.ShouldEqual, ConnectionStateClosed)
}

// hangingConnector does not reach its remote until it is told to stop, and records in what order that happens.
type hangingConnector struct {
	*mockReconnectConnector

	connecting chan struct{}
	mu         sync.Mutex
	events     []string
}

func (c *hangingConnector) InitializeRemote(ctx context.Context) (bool, error) {
	close(c.connecting)
	<-ctx.Done()

	c.mu.Lock()
	defer c.mu.Unlock()

	c.events = append(c.events, "attempt ended")

	return true, errors.Wrap(context.Cause(ctx))
}

func (c *hangingConnector) DeinitializeRemote(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.events = append(c.events, "remote removed")

	return nil
}

func TestDestroyEndsHangingAttempt(t *testing.T) {
	for name, attempt := range map[string]func(ctx context.Context, d *remoteDaemon){
		"first": func(ctx context.Context, d *remoteDaemon) { errors.Unchecked(d.Initialize(ctx, nil)) },
		"later": func(ctx context.Context, d *remoteDaemon) { errors.Unchecked(d.retry(ctx)) },
	} {
		t.Run(name, func(t *testing.T) {
			connector := &hangingConnector{mockReconnectConnector: &mockReconnectConnector{}, connecting: make(chan struct{})}
			daemon := newRemoteDaemon(connector, slog.LevelDebug)

			go attempt(t.Context(), daemon)

			<-connector.connecting
			test.That(t, daemon.Destroy(t.Context()), test.ShouldBeNil)
			test.That(t, connector.events, test.ShouldResemble, []string{"attempt ended", "remote removed"})
		})
	}
}

func TestReconnectConcurrentAttemptsPrevented(t *testing.T) {
	connector := &mockReconnectConnector{destination: "test://host"}
	daemon := newTestDaemon(t, connector)

	daemon.mu.Lock()
	daemon.reconnecting = true
	daemon.mu.Unlock()

	result := daemon.Reconnect(t.Context())
	test.That(t, result, test.ShouldBeFalse)
}

func TestReconnectBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connector := &mockReconnectConnector{initErr: errConnectionNotFound, connectOK: true, oneShotOut: "/home/test"}
		daemon := newTestDaemon(t, connector)
		t.Cleanup(func() { errors.Unchecked(daemon.Close()) })

		start := time.Now()

		var attempts []time.Duration

		connector.onInit = func(count int32) {
			attempts = append(attempts, time.Since(start)/time.Second)

			if count == 8 {
				connector.mu.Lock()
				connector.initErr = nil
				connector.mu.Unlock()
			}
		}

		test.That(t, daemon.Reconnect(t.Context()), test.ShouldBeTrue)
		test.That(t, attempts, test.ShouldResemble, []time.Duration{0, 1, 3, 7, 15, 31, 61, 91})
	})
}

func TestReconnectReportsWhyItFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connector := &mockReconnectConnector{initErr: errors.New("not a known host"), connectOK: true, oneShotOut: "/home/user"}
		daemon := newRemoteDaemon(connector, slog.LevelDebug)
		daemon.runCtx = t.Context()
		t.Cleanup(func() { errors.Unchecked(daemon.Close()) })

		test.That(t, daemon.Initialize(t.Context(), nil), test.ShouldNotBeNil)

		state, reason := daemon.State()
		test.That(t, state, test.ShouldEqual, ConnectionStateFailed)
		test.That(t, reason, test.ShouldEqual, "not a known host")

		connector.onInit = func(count int32) {
			switch count {
			case 2:
				connector.mu.Lock()
				connector.initErr = errors.New("host key has changed")
				connector.mu.Unlock()
			case 3:
				state, reason = daemon.State()

				connector.mu.Lock()
				connector.initErr = nil
				connector.mu.Unlock()
			}
		}

		test.That(t, daemon.Reconnect(t.Context()), test.ShouldBeTrue)
		test.That(t, state, test.ShouldEqual, ConnectionStateReconnecting)
		test.That(t, reason, test.ShouldEqual, "host key has changed")

		state, reason = daemon.State()
		test.That(t, state, test.ShouldEqual, ConnectionStateConnected)
		test.That(t, reason, test.ShouldBeEmpty)
	})
}

// silentConnector runs no commands until answers is closed.
type silentConnector struct {
	*mockReconnectConnector

	asked   chan struct{}
	answers chan struct{}
}

func (c *silentConnector) RunOneShotCommand(ctx context.Context, command string) (string, error) {
	select {
	case <-c.answers:
		return c.mockReconnectConnector.RunOneShotCommand(ctx, command)
	default:
	}

	c.asked <- struct{}{}

	<-ctx.Done()

	return "", errors.Wrap(context.Cause(ctx))
}

// messageWriter sends what is written.
type messageWriter chan string

func (w messageWriter) Write(b []byte) (int, error) {
	w <- string(b)

	return len(b), nil
}

func TestRemoteThatRunsNoCommands(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connector := &silentConnector{
			&mockReconnectConnector{connectOK: true, oneShotOut: "/home/test"}, make(chan struct{}, 10), make(chan struct{}),
		}
		daemon := newRemoteDaemon(connector, slog.LevelDebug)
		daemon.runCtx = t.Context()
		t.Cleanup(func() { errors.Unchecked(daemon.Close()) })

		messages := make(messageWriter, 1)
		initialized := make(chan error, 1)

		go func() { initialized <- daemon.Initialize(ContextWithOOBWriter(t.Context(), messages), nil) }()

		<-connector.asked

		message := <-messages

		state, reason := daemon.State()
		test.That(t, state, test.ShouldEqual, ConnectionStateInitializing)
		test.That(t, reason, test.ShouldEqual, errRemoteRunsNoCommands.Error())
		test.That(t, message, test.ShouldEqual, "still waiting: "+reason+"\n")
		test.That(t, errors.Is(<-initialized, errRemoteRunsNoCommands), test.ShouldBeTrue)

		// It recovers while graft tries again. The command from before is never answered.
		go daemon.Reconnect(t.Context())

		<-connector.asked

		// A connect that joins has to wait for that attempt.
		start := time.Now()

		go func() { errors.Unchecked(daemon.retry(ContextWithOOBWriter(t.Context(), messages))) }()

		test.That(t, <-messages, test.ShouldEqual, message)
		test.That(t, time.Since(start), test.ShouldBeLessThan, quickCommandTimeout/2)
		close(connector.answers)
		<-time.After(quickCommandTimeout + 2*reconnectInitialBackoff)

		state, reason = daemon.State()
		test.That(t, state, test.ShouldEqual, ConnectionStateConnected)
		test.That(t, reason, test.ShouldBeEmpty)
	})
}

// Each graft command asks for the reasons, and gRPC passes on only 4 MiB at once.
func TestLongReasonIsShortened(t *testing.T) {
	daemon := newTestDaemon(t, &mockReconnectConnector{destination: "ssh://h"})

	for _, set := range []func(string){
		func(reason string) { daemon.setStateWithReason(ConnectionStateReconnecting, reason) }, daemon.setReconnectReason,
	} {
		set(strings.Repeat("\u00e4", 5<<20) + " why")

		_, reason := daemon.State()
		test.That(t, reason, test.ShouldStartWith, "... \u00e4")
		test.That(t, reason, test.ShouldEndWith, "\u00e4 why")
		test.That(t, len(reason), test.ShouldBeLessThan, 2*maxReasonLength)
	}
}

func TestTextFromRemoteCannotControlTerminal(t *testing.T) {
	const text = "\x1b]0;title\a\u009b2J\u202eevil\r\nbox (Connected)"

	daemon := newTestDaemon(t, &mockReconnectConnector{destination: "ssh://h"})
	daemon.setState(ConnectionStateReconnecting)
	daemon.setReconnectReason(text)
	daemon.reconcilePortForwards(t.Context(), []*graftv1.PortInfo{{Protocol: text, Port: 1}})
	test.That(t, daemon.PortForwardStatuses(), test.ShouldBeEmpty)

	client, _ := newTestLocalClient(t, newTestServer(t, nil, newConnection(daemon, "c", "", "", false)))
	statusText, err := client.GetStatus(t.Context())
	test.That(t, err, test.ShouldBeNil)
	test.That(t, statusText, test.ShouldContainSubstring, "evil box (Connected))\n")

	line, err := json.Marshal(map[string]string{"msg": text, "error": text})
	test.That(t, err, test.ShouldBeNil)

	var log bytes.Buffer
	RenderJSONLogLine(&log, string(line))

	for _, shown := range []string{statusText, log.String()} {
		for _, control := range []string{"\x1b]", "\a", "\u009b", "\u202e", "\r"} {
			test.That(t, shown, test.ShouldNotContainSubstring, control)
		}
	}
}

func TestReconnectAbortsOnClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connector := &mockReconnectConnector{
			destination: "test://host",
			initErr:     errConnectionNotFound, // always fail so it keeps retrying
		}
		daemon := newTestDaemon(t, connector)

		// Close the daemon after a few attempts to break the retry loop.
		connector.onInit = func(count int32) {
			if count == 3 {
				daemon.mu.Lock()
				daemon.closed = true
				daemon.mu.Unlock()
			}
		}

		test.That(t, daemon.Reconnect(t.Context()), test.ShouldBeFalse)
		test.That(t, connector.initCount.Load(), test.ShouldEqual, 3)
	})
}

func TestReconnectTransportReInit(t *testing.T) {
	connector := &mockReconnectConnector{
		destination: "test://host",
		connectOK:   true,
		oneShotOut:  "/home/test",
	}
	daemon := newTestDaemon(t, connector)

	initBefore := connector.initCount.Load()
	closeBefore := connector.closeCount.Load()

	result := daemon.Reconnect(t.Context())
	test.That(t, result, test.ShouldBeTrue)

	test.That(t, connector.closeCount.Load(), test.ShouldEqual, closeBefore+1)
	test.That(t, connector.initCount.Load(), test.ShouldEqual, initBefore+1)

	state, _ := daemon.State()
	test.That(t, state, test.ShouldEqual, ConnectionStateConnected)
}

func TestCheckDaemonRetriesFailedConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		daemon := newTestDaemon(t, &mockReconnectConnector{connectOK: true, oneShotOut: "/home/test"})
		daemon.setState(ConnectionStateFailed)
		t.Cleanup(func() { errors.Unchecked(daemon.Close()) })

		(&ConnectionManager{}).checkDaemon(t.Context(), daemon)
		synctest.Wait()

		state, _ := daemon.State()
		test.That(t, state, test.ShouldEqual, ConnectionStateConnected)
	})
}

func TestConnectionStateDerivedFromDaemon(t *testing.T) {
	connector := &mockReconnectConnector{destination: "test://host"}
	daemon := newTestDaemon(t, connector)

	conn := newConnection(daemon, "myconn", "/local", "/remote", false)

	// Connection derives Connected from daemon.
	state, _ := conn.State()
	test.That(t, state, test.ShouldEqual, ConnectionStateConnected)

	// Close connection which should report Closed while daemon is still Connected.
	test.That(t, conn.Close(), test.ShouldBeNil)

	connState, _ := conn.State()
	test.That(t, connState, test.ShouldEqual, ConnectionStateClosed)

	daemonState, _ := daemon.State()
	test.That(t, daemonState, test.ShouldEqual, ConnectionStateConnected)
}

// localHostConnector is a RemoteConnector whose remote host is the test
// process with a home in a temporary directory. Commands run in a real shell,
// and starting the daemon binary also runs an in-process remote daemon.
// Copying the binary writes a file with the given mode, and Shutdown stops
// the daemon.
type localHostConnector struct {
	t        *testing.T
	sockPath string
	home     string
	identity string

	mu            sync.Mutex
	stopDaemon    func() // nil when no daemon runs
	startAttempts int
	copies        int
}

const (
	workingBinary = "#!/bin/sh\n"
	// brokenBinary is the content of a daemon binary that fails to start, as a partly copied one does.
	brokenBinary = "broken"
)

func newLocalHostConnector(t *testing.T) *localHostConnector {
	t.Helper()

	sockPath, err := DaemonSocketPathForCurrentHost(ServerRoleRemote)
	test.That(t, err, test.ShouldBeNil)

	// The shell commands that install the daemon must take any home directory name. This does not cover
	// copying the binary, where the scp library puts the path in double quotes and $(...) still expands.
	home := filepath.Join(t.TempDir(), "it's $(touch pwned) home")
	test.That(t, os.Mkdir(home, 0o700), test.ShouldBeNil)

	return &localHostConnector{t: t, sockPath: sockPath, home: home}
}

// binaryPath returns where the daemon binary lives on the host.
func (c *localHostConnector) binaryPath() string {
	dir := c.home

	if c.identity != "" {
		sockPath, err := DaemonSocketPathForRemote(c.home, c.identity)
		test.That(c.t, err, test.ShouldBeNil)

		dir = filepath.Dir(sockPath)
	}

	return filepath.Join(dir, daemonBinName(osLinux, "amd64"))
}

func (c *localHostConnector) Destination() string                      { return "test://localhost" }
func (c *localHostConnector) SafeDestination() string                  { return c.Destination() }
func (c *localHostConnector) Identity() string                         { return c.identity }
func (c *localHostConnector) StateFields() []any                       { return nil }
func (c *localHostConnector) DeinitializeRemote(context.Context) error { return nil }
func (c *localHostConnector) Close() error                             { return nil }

func (c *localHostConnector) InitializeRemote(context.Context) (bool, error) { return false, nil }

func (c *localHostConnector) RunOneShotCommand(ctx context.Context, command string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch {
	case command == unameOSCmd+" && "+unameArchCmd+" && "+homeDirCmd:
		return "Linux\nx86_64\n" + c.home + "\n", nil
	case strings.Contains(command, " daemon --as-remote"):
		c.startAttempts++

		cmd := exec.CommandContext(ctx, "sh", "-c", command)
		// The interactive shell in the command must not take over the terminal the tests run in.
		cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}

		cmd.Env = append(os.Environ(), "HOME="+c.home)

		if output, err := cmd.CombinedOutput(); err != nil {
			return "", errors.WrapSuffix(err, string(output))
		}

		c.stopDaemonLocked()
		_, _, c.stopDaemon = runTestRemoteDaemon(c.t)

		return "", nil
	default:
		output, err := exec.CommandContext(ctx, "sh", "-c", command).CombinedOutput()
		if err != nil {
			return "", errors.WrapSuffix(err, string(output))
		}

		return string(output), nil
	}
}

// stopDaemonLocked stops the host's daemon. Must hold mu.
func (c *localHostConnector) stopDaemonLocked() {
	if c.stopDaemon != nil {
		c.stopDaemon()
		c.stopDaemon = nil
	}
}

// ConnectToRemoteDaemon dials the host's daemon socket and returns false when
// no daemon answers.
func (c *localHostConnector) ConnectToRemoteDaemon(ctx context.Context, _, _ string) (RemoteDaemonConnection, bool, error) {
	var dialer net.Dialer

	probe, err := dialer.DialContext(ctx, "unix", c.sockPath)
	if err != nil {
		return nil, false, nil //nolint:nilerr // no daemon answers on the socket
	}

	errors.Unchecked(probe.Close())

	cc, err := grpc.NewClient("unix://"+c.sockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(c.interceptShutdown))
	if err != nil {
		return nil, false, errors.Wrap(err)
	}

	return &testRemoteDaemonConn{cc: cc}, true, nil
}

// interceptShutdown stops the host's daemon on a Shutdown call, which on an
// in-process daemon would signal the test process itself.
func (c *localHostConnector) interceptShutdown(
	ctx context.Context,
	method string,
	req, reply any,
	cc *grpc.ClientConn,
	invoker grpc.UnaryInvoker,
	opts ...grpc.CallOption,
) error {
	if method != graftv1.GraftService_Shutdown_FullMethodName {
		return invoker(ctx, method, req, reply, cc, opts...)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.stopDaemonLocked()

	return nil
}

// CopyFile writes a working binary at remotePath with exactly the given mode, as a host
// with umask 0 would.
func (c *localHostConnector) CopyFile(_ context.Context, _, remotePath, permissions string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.copies++

	mode, err := strconv.ParseUint(permissions, 8, 32)
	if err != nil {
		return errors.Wrap(err)
	}

	if err := os.WriteFile(remotePath, []byte(workingBinary), 0o600); err != nil {
		return errors.Wrap(err)
	}

	return errors.Wrap(os.Chmod(remotePath, os.FileMode(mode)))
}

// writeTestBinary returns a func that writes a daemon binary with the given content and mode.
func writeTestBinary(content string, mode os.FileMode) func(t *testing.T, path string) {
	return func(t *testing.T, path string) {
		t.Helper()

		test.That(t, os.WriteFile(path, []byte(content), 0o600), test.ShouldBeNil)
		test.That(t, os.Chmod(path, mode), test.ShouldBeNil)
	}
}

// symlinkTestBinary makes the daemon binary path a symlink to a working binary elsewhere.
// binaryInLooseDirs returns a func that writes a working binary and makes the given number of
// directories above it writable by their group.
func binaryInLooseDirs(levels int) func(t *testing.T, path string) {
	return func(t *testing.T, path string) {
		t.Helper()

		writeTestBinary(workingBinary, 0o700)(t, path)

		for dir := filepath.Dir(path); levels > 0; levels-- {
			test.That(t, os.Chmod(dir, 0o775), test.ShouldBeNil)
			dir = filepath.Dir(dir)
		}
	}
}

func symlinkTestBinary(t *testing.T, path string) {
	t.Helper()

	target := filepath.Join(t.TempDir(), "elsewhere")
	writeTestBinary(workingBinary, 0o700)(t, target)
	test.That(t, os.Symlink(target, path), test.ShouldBeNil)
}

func TestReconnectRestartsRemoteDaemon(t *testing.T) {
	for _, tc := range []struct {
		name string
		// daemonRuns keeps the daemon running, as when only the transport dropped.
		daemonRuns bool
		// noIdentity puts the daemon binary in the home directory, as a daemon without an identity does.
		noIdentity bool
		// placeBinary leaves the daemon binary on the host at path in the state the row needs.
		placeBinary func(t *testing.T, path string)
		// otherVersion makes the daemon binary on the host another version than ours.
		otherVersion bool
		wantStarts   int
		wantCopies   int
	}{
		{name: "running daemon is kept", daemonRuns: true, placeBinary: writeTestBinary(workingBinary, 0o700)},
		{name: "binary in place restarts without a copy", placeBinary: writeTestBinary(workingBinary, 0o700), wantStarts: 1},
		{
			name: "binary of another version is reinstalled", placeBinary: writeTestBinary(workingBinary, 0o700), otherVersion: true,
			wantStarts: 2, wantCopies: 1,
		},
		{
			name: "binary that fails to start is reinstalled", placeBinary: writeTestBinary(brokenBinary, 0o700),
			wantStarts: 2, wantCopies: 1,
		},
		{
			name: "binary others can write is replaced before it runs", placeBinary: writeTestBinary("planted", 0o770),
			wantStarts: 1, wantCopies: 1,
		},
		{
			name: "binary any user can write is replaced before it runs", placeBinary: writeTestBinary("planted", 0o757),
			wantStarts: 1, wantCopies: 1,
		},
		{
			name: "binary behind a symlink is replaced before it runs", placeBinary: symlinkTestBinary,
			wantStarts: 1, wantCopies: 1,
		},
		{
			name: "state directories others can write are made private", placeBinary: binaryInLooseDirs(3),
			wantStarts: 1,
		},
		{
			name: "binary in a home others can write is copied fresh", noIdentity: true, placeBinary: binaryInLooseDirs(1),
			wantStarts: 1, wantCopies: 1,
		},
		{name: "missing binary is installed", placeBinary: func(*testing.T, string) {}, wantStarts: 1, wantCopies: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			useTestStateHome(t)
			detachTestCommandHolders(t)

			savedBuildVersion, savedOurVersion, savedWait := buildVersion, ourVersion, daemonShutdownWait

			t.Cleanup(func() { buildVersion, ourVersion, daemonShutdownWait = savedBuildVersion, savedOurVersion, savedWait })

			// This connector returns from Shutdown once the daemon has ended.
			daemonShutdownWait = 0
			buildVersion = "v1.0.0-test"
			ourVersion = BuildVersion()

			if tc.otherVersion {
				ourVersion = &graftv1.VersionInfo{Version: new("v1.0.1-test")}
			}

			connector := newLocalHostConnector(t)
			if !tc.noIdentity {
				connector.identity = "test-identity"
			}

			test.That(t, os.MkdirAll(filepath.Dir(connector.binaryPath()), 0o700), test.ShouldBeNil)
			writeTestBinary(workingBinary, 0o700)(t, connector.binaryPath())
			_, err := connector.RunOneShotCommand(t.Context(), QuotePathForShell(connector.binaryPath())+" daemon --as-remote")
			test.That(t, err, test.ShouldBeNil)

			client := graftv1.NewGraftServiceClient(connectToTestDaemon(t, connector.sockPath).ClientConn())
			runClient, commandID, cancel := startCommandRequestOnDaemon(t, client, &graftv1.StartCommand{
				Command:     "sh",
				Arguments:   []string{"-c", "echo ready; exec cat"},
				Cwd:         "/tmp",
				Persistence: graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP,
			})
			recvUntilStdoutContains(t, runClient, "ready")
			cancel()

			daemon := newTestDaemon(t, connector)
			t.Cleanup(func() { errors.Unchecked(daemon.Close()) })

			reconnectCtx, cancelReconnect := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancelReconnect()

			connector.mu.Lock()

			if !tc.daemonRuns {
				// The daemon stops while the command it holds keeps running.
				connector.stopDaemonLocked()
			}

			test.That(t, os.Remove(connector.binaryPath()), test.ShouldBeNil)
			tc.placeBinary(t, connector.binaryPath())

			connector.startAttempts = 0

			connector.mu.Unlock()

			reconnected := daemon.Reconnect(reconnectCtx)

			connector.mu.Lock()
			test.That(t, connector.startAttempts, test.ShouldEqual, tc.wantStarts)
			test.That(t, connector.copies, test.ShouldEqual, tc.wantCopies)
			connector.mu.Unlock()

			test.That(t, reconnected, test.ShouldBeTrue)

			// The binary left on the host is a regular file that only its owner can write.
			binaryInfo, err := os.Lstat(connector.binaryPath())
			test.That(t, err, test.ShouldBeNil)
			test.That(t, binaryInfo.Mode().IsRegular(), test.ShouldBeTrue)
			test.That(t, binaryInfo.Mode().Perm()&0o022, test.ShouldEqual, os.FileMode(0))

			// With an identity, the daemon directory and the two state directories above it are
			// private to their owner.
			for dir, levels := filepath.Dir(connector.binaryPath()), 3; !tc.noIdentity && levels > 0; levels-- {
				dirInfo, err := os.Stat(dir)
				test.That(t, err, test.ShouldBeNil)
				test.That(t, dirInfo.Mode().Perm(), test.ShouldEqual, os.FileMode(0o700))

				dir = filepath.Dir(dir)
			}

			state, _ := daemon.State()
			test.That(t, state, test.ShouldEqual, ConnectionStateConnected)

			commands := listCommandsOnDaemon(t, graftv1.NewGraftServiceClient(daemon.RemoteClientConn()))
			test.That(t, len(commands), test.ShouldEqual, 1)
			test.That(t, commands[0].GetCommandId(), test.ShouldEqual, commandID)
			test.That(t, commands[0].GetRunning(), test.ShouldBeTrue)
		})
	}
}
