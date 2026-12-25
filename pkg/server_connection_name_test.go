package graft

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mutagen-io/mutagen/pkg/logging"
	"github.com/mutagen-io/mutagen/pkg/selection"
	"github.com/mutagen-io/mutagen/pkg/synchronization"
	urlpkg "github.com/mutagen-io/mutagen/pkg/url"
	"go.viam.com/test"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// The tests in this file replace a connection by another one of the same name while work for the first still runs.

// connectSSH does what graft connect does for a host.
func connectSSH(ctx context.Context, srv *Server, name, host string) error {
	_, err := srv.InitializeSSHConnection(ctx, &graftv1.InitializeSSHConnectionRequest{Name: name, Destination: host})

	return err
}

// disconnect does what graft disconnect does.
func disconnect(ctx context.Context, srv *Server, name string) error {
	_, err := srv.RemoveConnection(ctx, &graftv1.RemoveConnectionRequest{Name: name})

	return err
}

func TestDisconnectRemovesNoLaterConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, configPath := newTestLocalServer(t, &RootConfig{})
		srv.connMgr.RegisterConnectorFactory(sshSchemeName, &aliasConnectorFactory{})
		test.That(t, connectSSH(t.Context(), srv, "dev", "slow"), test.ShouldBeNil)

		conn, err := srv.connMgr.Connection("dev")
		test.That(t, err, test.ShouldBeNil)

		stopped := make(chan struct{})
		conn.synchronizations["/work"] = activeSync{closeFunc: func() { <-stopped }}

		results := make(chan error, 3)

		go func() { results <- disconnect(t.Context(), srv, "dev") }()

		synctest.Wait()

		// The user does not wait for that, and connects and disconnects again. The second disconnect is for the first
		// connection too, even if the new one has the name once it is its turn.
		go func() { results <- connectSSH(t.Context(), srv, "dev", "new") }()

		synctest.Wait()

		go func() { results <- disconnect(t.Context(), srv, "dev") }()

		synctest.Wait()
		close(stopped)

		for range 3 {
			test.That(t, <-results, test.ShouldBeNil)
		}

		conn, err = srv.connMgr.Connection("dev")
		test.That(t, err, test.ShouldBeNil)
		test.That(t, conn.lockedDaemon().Destination(), test.ShouldEqual, "ssh://new")

		var saved RootConfig
		test.That(t, saved.Reload(configPath), test.ShouldBeNil)
		test.That(t, saved.Connections, test.ShouldHaveLength, 1)
		test.That(t, saved.Connections[0].Destination, test.ShouldEqual, "ssh://new")
	})
}

// A connection that has started to close can not be used any more, so it must not stay.
func TestDisconnectIsFinishedAfterInterrupt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, _ := newTestLocalServer(t, &RootConfig{Connections: []ConnectionConfig{{Name: "dev", Destination: "ssh://hanging"}}})
		srv.connMgr.RegisterConnectorFactory(sshSchemeName, &fakeConnectorFactory{
			connector: &mockReconnectConnector{destination: "ssh://hanging", initGate: make(chan struct{})},
		})
		srv.registerSavedConnections(t.Context())

		connected := make(chan error, 1)

		go func() { connected <- connectSSH(t.Context(), srv, "dev", "hanging") }()

		synctest.Wait()

		ctx, interrupt := context.WithCancel(t.Context())
		interrupt()
		errors.Unchecked(disconnect(ctx, srv, "dev"))
		test.That(t, <-connected, test.ShouldNotBeNil)
		test.That(t, srv.connMgr.Connections(), test.ShouldBeEmpty)
	})
}

func TestDisconnectStopsForwardsToSharedHost(t *testing.T) {
	srv, _ := newTestLocalServer(t, &RootConfig{})
	srv.connMgr.RegisterConnectorFactory(sshSchemeName, &aliasConnectorFactory{})
	test.That(t, connectSSH(t.Context(), srv, "dev", "host"), test.ShouldBeNil)
	test.That(t, connectSSH(t.Context(), srv, "other", "host"), test.ShouldBeNil)

	conn, err := srv.connMgr.Connection("dev")
	test.That(t, err, test.ShouldBeNil)

	daemon := conn.lockedDaemon()

	// Both have the first port.
	var ports []string

	for remotePort := 1001; remotePort <= 1002; remotePort++ {
		ports = append(ports, fmt.Sprintf("%d:%d", freePort(t), remotePort))
	}

	// The other one has a third remote port already, so the first can not have it on another local port.
	third := PortForwardSpec{RemotePort: 1003, LocalPort: freePort(t), Protocol: ProtocolTCP}
	test.That(t, daemon.AddExplicitPortForward(t.Context(), third), test.ShouldBeNil)

	srv.rootConfig.Connections[0].Ports = slices.Concat(ports, []string{fmt.Sprintf("%d:1003", freePort(t))})
	srv.rootConfig.Connections[1].Ports = []string{ports[0] + "/tcp", third.String()}
	srv.reconcileConnections(t.Context())
	test.That(t, daemon.IsExplicitPortForward("tcp", 1002), test.ShouldBeTrue)

	conf := cloneConnectionConfig(srv.rootConfig.Connections[0])
	conf.ForwardAgent = true
	forward, _, started := daemon.tryBeginAgentForward("dev")
	test.That(t, started, test.ShouldBeTrue)
	test.That(t, disconnect(t.Context(), srv, "dev"), test.ShouldBeNil)
	test.That(t, forward.Err(), test.ShouldNotBeNil)
	test.That(t, daemon.IsExplicitPortForward("tcp", 1001), test.ShouldBeTrue)
	test.That(t, daemon.IsExplicitPortForward("tcp", 1003), test.ShouldBeTrue)
	test.That(t, daemon.IsExplicitPortForward("tcp", 1002), test.ShouldBeFalse)

	// The reconcile loop had its config before the disconnect, and gets to the forwards only now.
	srv.applyConnectionSpec(t.Context(), conn, conf)
	test.That(t, daemon.IsExplicitPortForward("tcp", 1002), test.ShouldBeFalse)

	_, _, started = daemon.tryBeginAgentForward("dev")
	test.That(t, started, test.ShouldBeTrue)
}

// The name of a container is free again only once it is removed.
func TestConnectAgainRightAfterInterrupt(t *testing.T) {
	srv, configPath := newTestLocalServer(t, &RootConfig{})
	connecting := make(chan struct{})
	connectors := []RemoteConnector{
		slowRemovalConnector{&mockReconnectConnector{
			destination: "docker://first", initGate: make(chan struct{}), onInit: func(int32) { close(connecting) },
		}, 100 * time.Millisecond},
		&mockReconnectConnector{destination: "docker://second", connectOK: true, oneShotOut: "/home/test"},
	}

	srv.connMgr.RegisterConnectorFactory(dockerSchemeName, connectorFactoryFunc(
		func(context.Context, *url.URL, string) (RemoteConnector, error) {
			connector := connectors[0]
			connectors = connectors[1:]

			return connector, nil
		}))

	connect := func(ctx context.Context) error {
		_, err := srv.InitializeContainerConnection(ctx, &graftv1.InitializeContainerConnectionRequest{Name: "box", ImageTag: "i"})

		return err
	}

	ctx, interrupt := context.WithCancel(t.Context())
	first := make(chan error, 1)

	go func() { first <- connect(ctx) }()

	<-connecting
	interrupt()

	start := time.Now()
	messages := make(messageWriter, 10)

	test.That(t, connect(ContextWithOOBWriter(t.Context(), messages)), test.ShouldBeNil)
	test.That(t, <-messages, test.ShouldEqual, "waiting for an earlier connect or disconnect of box\n")
	test.That(t, time.Since(start), test.ShouldBeGreaterThanOrEqualTo, 90*time.Millisecond)
	test.That(t, <-first, test.ShouldNotBeNil)

	var saved RootConfig
	test.That(t, saved.Reload(configPath), test.ShouldBeNil)
	test.That(t, saved.Connections, test.ShouldHaveLength, 1)
	test.That(t, saved.Connections[0].Destination, test.ShouldEqual, "docker://second")
}

// busyConnector does not answer commands once busy is closed, until it is released.
type busyConnector struct {
	*mockReconnectConnector

	busy, asked, release chan struct{}
}

func (c *busyConnector) RunOneShotCommand(ctx context.Context, command string) (string, error) {
	select {
	case <-c.busy:
		close(c.asked)
		<-c.release

		return "", errors.New("busy")
	default:
		return c.mockReconnectConnector.RunOneShotCommand(ctx, command)
	}
}

func TestConnectFromAnotherDirectorySaysThatRootStays(t *testing.T) {
	srv, _ := newTestLocalServer(t, &RootConfig{})
	srv.connMgr.RegisterConnectorFactory(sshSchemeName, &aliasConnectorFactory{})

	for _, tc := range []struct{ localRoot, wantNote string }{
		{"/work/a", ""}, {"/work/a", ""}, {"", ""}, {"/work/b", "stays the connection of '/work/a'"},
	} {
		resp, err := srv.InitializeSSHConnection(t.Context(),
			&graftv1.InitializeSSHConnectionRequest{Name: "dev", Destination: "host", LocalRoot: tc.localRoot})
		test.That(t, err, test.ShouldBeNil)
		test.That(t, resp.GetNote(), test.ShouldContainSubstring, tc.wantNote)
		test.That(t, resp.GetNote() == "", test.ShouldEqual, tc.wantNote == "")
	}
}

func TestReconcileUsesConfigOfConnection(t *testing.T) {
	srv, _ := newTestLocalServer(t, &RootConfig{Connections: []ConnectionConfig{
		{Name: "busy", Destination: "ssh://busy"},
		{Name: "dev", Destination: "ssh://trusted", EnvForward: []string{"TOKEN"}},
	}})
	busy := &busyConnector{
		&mockReconnectConnector{destination: "ssh://busy", connectOK: true, oneShotOut: "/home/test"},
		make(chan struct{}), make(chan struct{}), make(chan struct{}),
	}

	srv.connMgr.RegisterConnectorFactory(sshSchemeName, connectorFactoryFunc(
		func(ctx context.Context, destURL *url.URL, identity string) (RemoteConnector, error) {
			if destURL.Host == "busy" {
				return busy, nil
			}

			return (&aliasConnectorFactory{}).CreateConnector(ctx, destURL, identity)
		}))
	srv.connectSavedConnections(t.Context(), srv.registerSavedConnections(t.Context()))

	conn, err := srv.connMgr.Connection("dev")
	test.That(t, err, test.ShouldBeNil)
	test.That(t, conn.EnvForwardNames(), test.ShouldResemble, []string{"TOKEN"})

	srv.rootConfig.Connections[0].Synchronizations = []SynchronizationIntentConfig{{FromLocal: t.TempDir(), ToRemote: "/work"}}
	srv.rootConfig.Connections[1].EnvForward = []string{"TOKEN", "OTHER"}

	close(busy.busy)

	reconciled := make(chan struct{})

	go func() {
		srv.reconcileConnections(t.Context())
		close(reconciled)
	}()

	<-busy.asked

	// The host that does not answer holds up only its own connection.
	test.That(t, waitFor(t, func() bool { return slices.Equal(conn.EnvForwardNames(), []string{"TOKEN", "OTHER"}) }), test.ShouldBeNil)

	test.That(t, disconnect(t.Context(), srv, "dev"), test.ShouldBeNil)
	test.That(t, connectSSH(t.Context(), srv, "dev", "untrusted"), test.ShouldBeNil)
	<-reconciled // it does not wait for the host either
	close(busy.release)
	srv.activeWorkers.Wait()

	conn, err = srv.connMgr.Connection("dev")
	test.That(t, err, test.ShouldBeNil)
	test.That(t, conn.EnvForwardNames(), test.ShouldBeEmpty)
}

func TestRootsAreNotSavedForLaterConnection(t *testing.T) {
	srv, _ := newTestLocalServer(t, &RootConfig{})
	srv.connMgr.RegisterConnectorFactory(sshSchemeName, &aliasConnectorFactory{})
	test.That(t, connectSSH(t.Context(), srv, "dev", "first"), test.ShouldBeNil)

	first, err := srv.connMgr.Connection("dev")
	test.That(t, err, test.ShouldBeNil)

	updated := make(chan error, 1)

	srv.serverMu.Lock()

	go func() {
		_, updateErr := srv.UpdateConnectionRoots(t.Context(),
			&graftv1.UpdateConnectionRootsRequest{ConnectionName: "dev", LocalRoot: "/work/first"})
		updated <- updateErr
	}()

	// It waits for the lock next.
	test.That(t, waitFor(t, func() bool { return first.LocalRoot() == "/work/first" }), test.ShouldBeNil)

	_, err = srv.connMgr.startRemoving(t.Context(), "dev")
	test.That(t, err, test.ShouldBeNil)
	_, err = srv.connMgr.createConnection("dev", "/work/second", "", newTestManagedDaemon(srv.connMgr), false)
	test.That(t, err, test.ShouldBeNil)

	srv.rootConfig.Connections = []ConnectionConfig{{Name: "dev", Destination: "ssh://second", LocalRoot: "/work/second"}}
	srv.serverMu.Unlock()

	test.That(t, errors.Is(<-updated, errConnectionNotFound), test.ShouldBeTrue)
	test.That(t, srv.rootConfig.Connections[0].LocalRoot, test.ShouldEqual, "/work/second")
}

// slowSyncProtocolHandler does not connect a sync before it is told to stop, and is slow to do so.
type slowSyncProtocolHandler struct {
	connecting chan struct{}
}

func (h slowSyncProtocolHandler) Connect(
	ctx context.Context, _ *logging.Logger, _ *urlpkg.URL, _, _ string, _ synchronization.Version, _ *synchronization.Configuration, _ bool,
) (synchronization.Endpoint, error) {
	h.connecting <- struct{}{}

	<-ctx.Done()
	<-time.After(100 * time.Millisecond)

	return nil, errors.Wrap(ctx.Err())
}

// A sync finds its connection by name, so it would go on with the next one.
func TestDisconnectEndsSyncThatIsSetUp(t *testing.T) {
	for _, changedIgnores := range []string{"", "log\n"} { // graft moves the history to a new session if they changed
		st := newSyncTest(t, map[string]string{"a": "1"})
		st.disconnect(t)

		if changedIgnores != "" {
			writeFiles(t, st.localDir, map[string]string{".gitignore": changedIgnores})
		}

		handler := slowSyncProtocolHandler{make(chan struct{}, 10)}
		synchronization.ProtocolHandlers[urlpkg.Protocol(syncProtoNum)] = handler

		connected := make(chan struct{})

		go func() {
			st.connect(t)
			close(connected)
		}()

		<-handler.connecting
		test.That(t, disconnect(t.Context(), st.srv, "box"), test.ShouldBeNil)
		test.That(t, st.onlySession(t).GetPaused(), test.ShouldBeTrue)
		<-connected
	}
}

func TestClosedConnectionDoesNotRestartLaterSync(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})
	conn, err := st.srv.connMgr.Connection("box")
	test.That(t, err, test.ShouldBeNil)

	st.disconnect(t)
	st.connect(t)
	test.That(t, conn.restartSync(t.Context(), st.srv.synchronizationManager, st.onlySession(t), st.localDir, true), test.ShouldNotBeNil)
	test.That(t, st.onlySession(t).GetPaused(), test.ShouldBeFalse)
}

func TestNewHostOfClosedConnectionKeepsLaterSync(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})
	conn, err := st.srv.connMgr.Connection("box")
	test.That(t, err, test.ShouldBeNil)

	st.disconnect(t)
	st.connect(t)
	test.That(t, conn.discardSyncHistory(t.Context(), st.srv.synchronizationManager), test.ShouldBeNil)
	test.That(t, st.onlySession(t).GetPaused(), test.ShouldBeFalse)
}

// onlySession returns the sync session, of which there must be one.
func (st *syncTest) onlySession(t *testing.T) *synchronization.Session {
	t.Helper()

	_, states, err := st.srv.synchronizationManager.List(t.Context(), &selection.Selection{All: true}, 0)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, states, test.ShouldHaveLength, 1)

	return states[0].GetSession()
}
