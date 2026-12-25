package graft

import (
	"context"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"go.viam.com/test"

	"github.com/edaniels/graft/errors"
)

// newTestConnectionManager returns a real manager that keeps its files in a directory of the test.
func newTestConnectionManager(t *testing.T) *ConnectionManager {
	t.Helper()

	useTestStateHome(t)

	mgr := NewConnectionManager(slog.LevelDebug)
	t.Cleanup(mgr.Close)
	test.That(t, os.MkdirAll(filepath.Dir(mgr.connectionRootsPath), DirPerms), test.ShouldBeNil)

	return mgr
}

// newTestManagedDaemon returns a connected daemon for [ConnectionManager.createConnection].
func newTestManagedDaemon(mgr *ConnectionManager) *remoteDaemon {
	daemon := newRemoteDaemon(&noopConnector{}, slog.LevelDebug)
	daemon.runCtx = mgr.runCtx
	daemon.setState(ConnectionStateConnected)

	return daemon
}

func TestConnectionManagerConnectionsSnapshot(t *testing.T) {
	mgr := newTestConnectionManager(t)

	// Empty manager returns empty map.
	conns := mgr.Connections()
	test.That(t, conns, test.ShouldBeEmpty)

	// Add a connection directly to the map (simulating createConnection).
	daemon := newTestManagedDaemon(mgr)
	conn, err := mgr.createConnection("test-conn", "/local", "/remote", daemon, false)
	test.That(t, err, test.ShouldBeNil)

	// Connections() returns the connection.
	conns = mgr.Connections()
	test.That(t, len(conns), test.ShouldEqual, 1)
	test.That(t, conns["test-conn"], test.ShouldEqual, conn)

	// Returned map is an independent copy.
	delete(conns, "test-conn")

	conns2 := mgr.Connections()
	test.That(t, len(conns2), test.ShouldEqual, 1)
}

func TestConnectionManagerConnectionVisibleDuringInit(t *testing.T) {
	initStarted := make(chan struct{})
	initContinue := make(chan struct{})

	connector := &fakeInitConnector{
		initFunc: func(ctx context.Context) (bool, error) {
			close(initStarted)

			select {
			case <-initContinue:
				// Fail so we don't need full daemon setup.
				return false, errors.New("intentional fail")
			case <-ctx.Done():
				return false, errors.Wrap(context.Cause(ctx))
			}
		},
	}

	mgr := newTestConnectionManager(t)

	mgr.RegisterConnectorFactory("ssh", &fakeConnectorFactory{connector: connector})

	destURL, err := url.Parse("ssh://host")
	test.That(t, err, test.ShouldBeNil)

	// A registered connection exists before anything connects it.
	conn, err := mgr.Register(t.Context(), "myconn", destURL, "/local", "/remote", "", false)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, mgr.Connections()["myconn"], test.ShouldEqual, conn)

	initDone := make(chan error, 1)

	go func() {
		initDone <- mgr.Connect(t.Context(), conn, destURL, "")
	}()

	// Wait for transport init to start.
	<-initStarted

	// Connection should be visible in Initializing state.
	state, _ := conn.State()
	test.That(t, state, test.ShouldEqual, ConnectionStateInitializing)

	// Let init finish (with failure).
	close(initContinue)
	<-initDone
}

func TestConnectionManagerFailedInitDestroyIfFailRemovesConnection(t *testing.T) {
	connector := &fakeInitConnector{
		initFunc: func(_ context.Context) (bool, error) {
			return false, errors.New("transport failed")
		},
	}

	mgr := newTestConnectionManager(t)

	mgr.RegisterConnectorFactory("ssh", &fakeConnectorFactory{connector: connector})

	destURL, err := url.Parse("ssh://host")
	test.That(t, err, test.ShouldBeNil)

	// Initialize should fail and remove connection from map.
	_, initErr := mgr.Initialize(t.Context(), "myconn", destURL, "/local", "/remote", "", false, nil)
	test.That(t, initErr, test.ShouldNotBeNil)

	conns := mgr.Connections()
	test.That(t, conns, test.ShouldBeEmpty)
}

func TestInitializeSharesOnlyDaemonThatIsUp(t *testing.T) {
	connector := &mockReconnectConnector{destination: "ssh://host", connectOK: true, oneShotOut: "/home/test"}
	destURL := &url.URL{Scheme: sshSchemeName, Host: "host"}

	mgr := newTestConnectionManager(t)
	mgr.RegisterConnectorFactory(sshSchemeName, &fakeConnectorFactory{connector: connector})

	first, err := mgr.Initialize(t.Context(), "first", destURL, "", "", "", false, nil)
	test.That(t, err, test.ShouldBeNil)

	setInitErr := func(err error) {
		connector.mu.Lock()
		defer connector.mu.Unlock()

		connector.initErr = err
	}

	first.lockedDaemon().setState(ConnectionStateReconnecting)
	setInitErr(errors.New("no route to host"))

	_, err = mgr.Initialize(t.Context(), "second", destURL, "", "", "", false, nil)
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, "no route to host")
	test.That(t, mgr.Connections(), test.ShouldHaveLength, 1)

	// Connecting brings the daemon back for both, with a new connection to it.
	setInitErr(nil)

	second, err := mgr.Initialize(t.Context(), "second", destURL, "", "", "", false, nil)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, second.lockedDaemon(), test.ShouldEqual, first.lockedDaemon())

	state, _ := first.State()
	test.That(t, state, test.ShouldEqual, ConnectionStateConnected)
	test.That(t, connector.closeCount.Load(), test.ShouldEqual, 1)
}

func TestConnectionManagerRemoveForwardCommands(t *testing.T) {
	t.Run("removes commands from an existing connection", func(t *testing.T) {
		mgr := newTestConnectionManager(t)

		daemon := newTestManagedDaemon(mgr)
		conn, createErr := mgr.createConnection("test-conn", "/local", "/remote", daemon, false)
		test.That(t, createErr, test.ShouldBeNil)
		conn.UpdateForwardCommands([]ForwardCommandIntent{
			{Name: "go", Prefix: false},
			{Name: "python", Prefix: false},
		})

		err := mgr.RemoveForwardCommands("test-conn", []string{"go"})
		test.That(t, err, test.ShouldBeNil)

		intents := conn.ForwardIntents()
		test.That(t, len(intents), test.ShouldEqual, 1)
		test.That(t, intents[0].Name, test.ShouldEqual, "python")
	})

	t.Run("returns error for unknown connection", func(t *testing.T) {
		mgr := newTestConnectionManager(t)

		err := mgr.RemoveForwardCommands("nonexistent", []string{"go"})
		test.That(t, err, test.ShouldNotBeNil)
		test.That(t, errors.Is(err, errConnectionNotFound), test.ShouldBeTrue)
	})
}

func TestConnectionManagerEnvForward(t *testing.T) {
	t.Run("adds and removes env forward names on an existing connection", func(t *testing.T) {
		mgr := newTestConnectionManager(t)

		daemon := newTestManagedDaemon(mgr)
		conn, createErr := mgr.createConnection("test-conn", "/local", "/remote", daemon, false)
		test.That(t, createErr, test.ShouldBeNil)

		err := mgr.UpdateEnvForward("test-conn", []string{"FOO_API_KEY", "FOO_APP_KEY"})
		test.That(t, err, test.ShouldBeNil)
		test.That(t, conn.EnvForwardNames(), test.ShouldResemble, []string{"FOO_API_KEY", "FOO_APP_KEY"})

		err = mgr.RemoveEnvForward("test-conn", []string{"FOO_API_KEY"})
		test.That(t, err, test.ShouldBeNil)
		test.That(t, conn.EnvForwardNames(), test.ShouldResemble, []string{"FOO_APP_KEY"})
	})

	t.Run("returns error for unknown connection", func(t *testing.T) {
		mgr := newTestConnectionManager(t)

		err := mgr.UpdateEnvForward("nonexistent", []string{"FOO_API_KEY"})
		test.That(t, err, test.ShouldNotBeNil)
		test.That(t, errors.Is(err, errConnectionNotFound), test.ShouldBeTrue)

		err = mgr.RemoveEnvForward("nonexistent", []string{"FOO_API_KEY"})
		test.That(t, err, test.ShouldNotBeNil)
		test.That(t, errors.Is(err, errConnectionNotFound), test.ShouldBeTrue)
	})
}

// fakeConnectorFactory implements ConnectorFactory for testing.
type fakeConnectorFactory struct {
	connector RemoteConnector
}

func (f *fakeConnectorFactory) CreateConnector(_ context.Context, _ *url.URL, _ string) (RemoteConnector, error) {
	return f.connector, nil
}

func TestConnectionRootsFile(t *testing.T) {
	mgr := newTestConnectionManager(t)
	daemon := newTestManagedDaemon(mgr)
	readRoots := func() string {
		data, err := os.ReadFile(mgr.connectionRootsPath)
		test.That(t, err, test.ShouldBeNil)

		return string(data)
	}

	mgr.RefreshConnectionRootsFile()
	test.That(t, readRoots(), test.ShouldEqual, "")

	// The file has the path that a symlinked local root stands for.
	realDir, err := filepath.EvalSymlinks(t.TempDir())
	test.That(t, err, test.ShouldBeNil)

	linkPath := filepath.Join(t.TempDir(), "link")
	test.That(t, os.Symlink(realDir, linkPath), test.ShouldBeNil)

	for _, conn := range []struct {
		name, localRoot string
		background      bool
	}{
		{name: "dev", localRoot: "/home/user/project"},
		{name: "linked", localRoot: linkPath},
		{name: "no-root"},
		{name: "background", localRoot: "/home/user/monorepo", background: true},
	} {
		_, err = mgr.createConnection(conn.name, conn.localRoot, "/remote", daemon, conn.background)
		test.That(t, err, test.ShouldBeNil)
	}

	want := "/home/user/project\tdev\n" + realDir + "\tlinked\n"
	test.That(t, readRoots(), test.ShouldEqual, want)

	// A tick leaves an unchanged file alone and writes a removed one again.
	before, err := os.Stat(mgr.connectionRootsPath)
	test.That(t, err, test.ShouldBeNil)
	mgr.tick(t.Context())

	after, err := os.Stat(mgr.connectionRootsPath)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, after.ModTime(), test.ShouldEqual, before.ModTime())

	test.That(t, os.Remove(mgr.connectionRootsPath), test.ShouldBeNil)
	mgr.tick(t.Context())
	test.That(t, readRoots(), test.ShouldEqual, want)
}

func TestUpdateDaemonRemoteRoots(t *testing.T) {
	t.Run("populated on connection creation", func(t *testing.T) {
		mgr := newTestConnectionManager(t)

		daemon := newTestManagedDaemon(mgr)

		_, err := mgr.createConnection("conn1", "/local", "/remote/project", daemon, false)
		test.That(t, err, test.ShouldBeNil)

		roots := daemon.remoteRoots.Load()
		test.That(t, roots, test.ShouldNotBeNil)
		test.That(t, len(*roots), test.ShouldEqual, 1)
		test.That(t, (*roots)[0], test.ShouldEqual, "/remote/project")
	})

	t.Run("accumulates across multiple connections on same daemon", func(t *testing.T) {
		mgr := newTestConnectionManager(t)

		daemon := newTestManagedDaemon(mgr)

		_, err := mgr.createConnection("conn1", "/local1", "/remote/project1", daemon, false)
		test.That(t, err, test.ShouldBeNil)

		_, err = mgr.createConnection("conn2", "/local2", "/remote/project2", daemon, false)
		test.That(t, err, test.ShouldBeNil)

		roots := daemon.remoteRoots.Load()
		test.That(t, roots, test.ShouldNotBeNil)
		test.That(t, len(*roots), test.ShouldEqual, 2)

		rootSet := map[string]bool{}
		for _, r := range *roots {
			rootSet[r] = true
		}

		test.That(t, rootSet["/remote/project1"], test.ShouldBeTrue)
		test.That(t, rootSet["/remote/project2"], test.ShouldBeTrue)
	})

	t.Run("skips empty remote roots", func(t *testing.T) {
		mgr := newTestConnectionManager(t)

		daemon := newTestManagedDaemon(mgr)

		_, err := mgr.createConnection("conn1", "/local", "", daemon, false)
		test.That(t, err, test.ShouldBeNil)

		roots := daemon.remoteRoots.Load()
		test.That(t, roots, test.ShouldNotBeNil)
		test.That(t, *roots, test.ShouldBeEmpty)
	})
}

func TestConnectionByCWDBackgroundStillExplicitlyUsable(t *testing.T) {
	mgr := newTestConnectionManager(t)

	daemon := newTestManagedDaemon(mgr)
	_, createErr := mgr.createConnection("bg-conn", "/local", "/remote", daemon, true)
	test.That(t, createErr, test.ShouldBeNil)

	conn, err := mgr.Connection("bg-conn")
	test.That(t, err, test.ShouldBeNil)
	test.That(t, conn.Name(), test.ShouldEqual, "bg-conn")
	test.That(t, conn.Background(), test.ShouldBeTrue)
}

func TestConnectionByCWD(t *testing.T) {
	mgr := newTestConnectionManager(t)
	daemon := newTestManagedDaemon(mgr)

	root := t.TempDir()
	projectRoot := filepath.Join(root, "project")
	nestedRoot := filepath.Join(projectRoot, "nested")
	backgroundRoot := filepath.Join(root, "background")

	test.That(t, os.MkdirAll(nestedRoot, DirPerms), test.ShouldBeNil)
	test.That(t, os.MkdirAll(backgroundRoot, DirPerms), test.ShouldBeNil)

	for _, conn := range []struct {
		name, localRoot string
		background      bool
	}{
		{name: "project", localRoot: projectRoot},
		{name: "nested", localRoot: nestedRoot, background: true},
		{name: "background", localRoot: backgroundRoot, background: true},
	} {
		_, err := mgr.createConnection(conn.name, conn.localRoot, "/remote", daemon, conn.background)
		test.That(t, err, test.ShouldBeNil)
	}

	for _, tc := range []struct {
		name, cwd       string
		allowBackground bool
		want            string
	}{
		{name: "local root", cwd: projectRoot, allowBackground: true, want: "project"},
		{name: "background connection is not selected", cwd: nestedRoot, want: "project"},
		{name: "several matches select none", cwd: nestedRoot, allowBackground: true},
		{name: "background connection alone", cwd: backgroundRoot},
		{name: "background connection when allowed", cwd: backgroundRoot, allowBackground: true, want: "background"},
		{name: "outside all roots", cwd: root, allowBackground: true},
		{name: "no cwd", allowBackground: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, ok := mgr.connectionByCWD(t.Context(), tc.cwd, tc.allowBackground)
			test.That(t, ok, test.ShouldEqual, tc.want != "")

			if ok {
				test.That(t, conn.Name(), test.ShouldEqual, tc.want)
			}
		})
	}
}

func TestCreateConnectionRejectsOverlappingRoots(t *testing.T) {
	t.Run("new root is parent of existing", func(t *testing.T) {
		parentRoot := t.TempDir()
		childRoot := filepath.Join(parentRoot, "child")
		test.That(t, os.MkdirAll(childRoot, DirPerms), test.ShouldBeNil)

		mgr := newTestConnectionManager(t)

		daemon := newTestManagedDaemon(mgr)
		_, err := mgr.createConnection("child-conn", childRoot, "/remote", daemon, false)
		test.That(t, err, test.ShouldBeNil)

		_, err = mgr.createConnection("parent-conn", parentRoot, "/remote2", daemon, false)
		test.That(t, err, test.ShouldNotBeNil)
		test.That(t, err.Error(), test.ShouldContainSubstring, "overlaps")
	})

	t.Run("new root is child of existing", func(t *testing.T) {
		parentRoot := t.TempDir()
		childRoot := filepath.Join(parentRoot, "child")
		test.That(t, os.MkdirAll(childRoot, DirPerms), test.ShouldBeNil)

		mgr := newTestConnectionManager(t)

		daemon := newTestManagedDaemon(mgr)
		_, err := mgr.createConnection("parent-conn", parentRoot, "/remote", daemon, false)
		test.That(t, err, test.ShouldBeNil)

		_, err = mgr.createConnection("child-conn", childRoot, "/remote2", daemon, false)
		test.That(t, err, test.ShouldNotBeNil)
		test.That(t, err.Error(), test.ShouldContainSubstring, "overlaps")
	})

	t.Run("background connections do not conflict", func(t *testing.T) {
		parentRoot := t.TempDir()
		childRoot := filepath.Join(parentRoot, "child")
		test.That(t, os.MkdirAll(childRoot, DirPerms), test.ShouldBeNil)

		mgr := newTestConnectionManager(t)

		daemon := newTestManagedDaemon(mgr)
		_, err := mgr.createConnection("fg-conn", childRoot, "/remote", daemon, false)
		test.That(t, err, test.ShouldBeNil)

		_, err = mgr.createConnection("bg-conn", parentRoot, "/remote2", daemon, true)
		test.That(t, err, test.ShouldBeNil)
	})

	t.Run("non-overlapping roots are fine", func(t *testing.T) {
		rootA := t.TempDir()
		rootB := t.TempDir()

		mgr := newTestConnectionManager(t)

		daemon := newTestManagedDaemon(mgr)
		_, err := mgr.createConnection("connA", rootA, "/remote", daemon, false)
		test.That(t, err, test.ShouldBeNil)

		_, err = mgr.createConnection("connB", rootB, "/remote2", daemon, false)
		test.That(t, err, test.ShouldBeNil)
	})

	t.Run("empty root never conflicts", func(t *testing.T) {
		root := t.TempDir()

		mgr := newTestConnectionManager(t)

		daemon := newTestManagedDaemon(mgr)
		_, err := mgr.createConnection("connA", root, "/remote", daemon, false)
		test.That(t, err, test.ShouldBeNil)

		_, err = mgr.createConnection("connB", "", "/remote2", daemon, false)
		test.That(t, err, test.ShouldBeNil)
	})
}

func TestInitializeRefusedForOverlapLeavesNoDaemon(t *testing.T) {
	mgr := newTestConnectionManager(t)
	mgr.RegisterConnectorFactory(sshSchemeName, &fakeConnectorFactory{connector: &noopConnector{}})

	_, err := mgr.createConnection("first", "/local", "/remote", newTestManagedDaemon(mgr), false)
	test.That(t, err, test.ShouldBeNil)

	// A daemon left behind would serve the next connection with the same key.
	_, err = mgr.Initialize(t.Context(), "second", &url.URL{Scheme: sshSchemeName, Host: "h"}, "/local/sub", "", "", false, nil)
	test.That(t, errors.Is(err, errOverlappingLocalRoot), test.ShouldBeTrue)
	test.That(t, mgr.daemons, test.ShouldBeEmpty)
}

// resolvingConnector simulates SSH config alias resolution: InitializeRemote rewrites
// target in place (as sshConnector does to conn.destURL) to a different host, resolveTo.
type resolvingConnector struct {
	noopConnector

	target    *url.URL
	resolveTo *url.URL
}

func (c *resolvingConnector) Destination() string { return c.target.String() }

func (c *resolvingConnector) InitializeRemote(_ context.Context) (bool, error) {
	c.target.Host = c.resolveTo.Host
	c.target.User = c.resolveTo.User

	return true, nil
}

// TestConnectionManagerSupersedeResolvesRootsAgainstMergedDaemon covers a real bug: two
// connections to the same physical host (e.g. via different SSH aliases) race during
// connect/restore. One of them resolves its alias, mid-InitializeRemote, to the same
// canonical host as an already-connected daemon and gets superseded (see
// reassignDaemon). The superseded daemon's own initialization is aborted before
// ensureDaemon runs, so its HomeDir is never populated. Root resolution (the "~/"
// prefix case here) must use the merged, already-connected daemon's HomeDir - not the
// superseded daemon's empty one - or a "~/"-prefixed remote root resolves to a bare
// relative path (e.g. "proj" instead of "/home/user/proj"), which then makes every
// remote command do `cd proj && ...` and fail with "No such file or directory".
func TestConnectionManagerSupersedeResolvesRootsAgainstMergedDaemon(t *testing.T) {
	mgr := newTestConnectionManager(t)

	mergedURL, err := url.Parse("ssh://user@resolved-host")
	test.That(t, err, test.ShouldBeNil)

	// Simulates a connection that already resolved to, and is fully connected to,
	// the shared physical host.
	merged := newRemoteDaemon(&noopConnector{}, slog.LevelDebug)
	merged.runCtx = mgr.runCtx
	merged.mapKey = daemonKey(mergedURL, "")
	merged.homeDir = "/home/user"
	merged.setState(ConnectionStateConnected)
	mgr.daemons[merged.mapKey] = merged

	// "myconn" connects via a distinct alias that SSH config resolution rewrites,
	// mid-InitializeRemote, to the same canonical host as "merged" - triggering the
	// daemon-supersede path in reassignDaemon.
	aliasURL, err := url.Parse("ssh://host-alias")
	test.That(t, err, test.ShouldBeNil)

	connector := &resolvingConnector{target: aliasURL, resolveTo: mergedURL}
	mgr.RegisterConnectorFactory("ssh", &fakeConnectorFactory{connector: connector})

	conn, initErr := mgr.Initialize(t.Context(), "myconn", aliasURL, "/Users/eric/proj", "~/proj", "", false, nil)
	test.That(t, initErr, test.ShouldBeNil)
	test.That(t, conn.RemoteRoot(), test.ShouldEqual, "/home/user/proj")
}
