package graft

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.viam.com/test"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// newTestLocalServer returns a local server that is not running and saves its config to the returned path.
func newTestLocalServer(t *testing.T, config *RootConfig) (*Server, string) {
	t.Helper()

	useTestStateHome(t)

	configPath := filepath.Join(t.TempDir(), "config.yml")

	srv, err := NewServer(config, ServerRoleLocal, configPath, false, &BufferedLineWriter{MaxLines: 10}, "", slog.LevelDebug)
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(srv.synchronizationManager.Shutdown)
	t.Cleanup(srv.connMgr.Close)

	return srv, configPath
}

// aliasConnectorFactory connects to mock hosts, some of which also have an alias.
type aliasConnectorFactory struct {
	addresses map[string]string
	// connectErr is why no host can be reached, if set.
	connectErr error
}

func (f *aliasConnectorFactory) ResolveDestination(_ context.Context, requested *url.URL) (*url.URL, string, error) {
	if address, ok := f.addresses[requested.Host]; ok {
		resolved, err := url.Parse(address)

		return resolved, "", err //nolint:wrapcheck // test fake
	}

	return requested, "", nil
}

func (f *aliasConnectorFactory) CreateConnector(ctx context.Context, destURL *url.URL, _ string) (RemoteConnector, error) {
	resolved, _, err := f.ResolveDestination(ctx, destURL)
	if err != nil {
		return nil, err
	}

	return &mockReconnectConnector{
		destination: resolved.String(), initErr: f.connectErr, connectOK: true, oneShotOut: "/home/test",
	}, nil
}

func TestSSHConnectionKeepsRequestedDestination(t *testing.T) {
	factory := &aliasConnectorFactory{addresses: map[string]string{
		"myalias": "ssh://eric@10.0.0.5:22",
		// The real name of the host behind jump is an alias of another host.
		"jump": "ssh://myalias",
	}}

	srv, configPath := newTestLocalServer(t, &RootConfig{})
	srv.connMgr.RegisterConnectorFactory(sshSchemeName, factory)

	initialize := func(name, destination string) error {
		_, err := srv.InitializeSSHConnection(t.Context(), &graftv1.InitializeSSHConnectionRequest{
			Name: name, Destination: destination, RemoteRoot: "/srv/" + name,
		})

		return err
	}

	test.That(t, initialize("jump", "jump"), test.ShouldBeNil)
	test.That(t, initialize("", "myalias"), test.ShouldBeNil)
	test.That(t, initialize("again", "myalias"), test.ShouldBeNil)
	test.That(t, initialize("address", "eric@10.0.0.5"), test.ShouldBeNil)

	// Connecting again by either spelling is not another connection, and going elsewhere is refused.
	test.That(t, initialize("myalias", "myalias"), test.ShouldBeNil)
	test.That(t, initialize("myalias", "eric@10.0.0.5"), test.ShouldBeNil)
	test.That(t, errors.Is(initialize("myalias", "elsewhere"), errConflictingDestinationSameName), test.ShouldBeTrue)
	test.That(t, srv.rootConfig.Validate(), test.ShouldBeNil)

	var saved RootConfig
	test.That(t, saved.Reload(configPath), test.ShouldBeNil)

	destinations := map[string]string{}
	for _, conn := range saved.Connections {
		destinations[conn.Name] = conn.Destination
	}

	test.That(t, len(saved.Connections), test.ShouldEqual, 4)
	test.That(t, destinations, test.ShouldResemble, map[string]string{
		"jump": "ssh://jump", "myalias": "ssh://myalias", "again": "ssh://myalias", "address": "ssh://eric@10.0.0.5",
	})

	checkDaemons := func(srv *Server) {
		t.Helper()

		conns := srv.connMgr.Connections()
		daemon := conns["address"].lockedDaemon()
		test.That(t, conns["myalias"].lockedDaemon(), test.ShouldEqual, daemon)
		test.That(t, conns["again"].lockedDaemon(), test.ShouldEqual, daemon)
		test.That(t, daemon.refCount, test.ShouldEqual, 3)
		test.That(t, len(*daemon.remoteRoots.Load()), test.ShouldEqual, 3)
		test.That(t, conns["jump"].lockedDaemon(), test.ShouldNotEqual, daemon)
		test.That(t, len(srv.connMgr.daemons), test.ShouldEqual, 2)
	}
	checkDaemons(srv)

	// After a restart, all connections exist before any connects. They share daemons as before even when no host
	// can be reached, whichever comes first.
	restarted, _ := newTestLocalServer(t, &saved)
	factory.connectErr = errConnectionNotFound
	restarted.connMgr.RegisterConnectorFactory(sshSchemeName, factory)

	registered := restarted.registerSavedConnections(t.Context())
	test.That(t, len(registered), test.ShouldEqual, 4)

	for _, restoring := range registered {
		state, _ := restoring.conn.State()
		test.That(t, state, test.ShouldEqual, ConnectionStateNew)
	}

	for idx := range slices.Backward(registered) {
		restarted.connectSavedConnections(t.Context(), registered[idx:idx+1])
	}

	checkDaemons(restarted)

	// Connecting again says why the saved connection is down, such as which host key is not trusted.
	_, err := restarted.InitializeSSHConnection(t.Context(), &graftv1.InitializeSSHConnectionRequest{
		Name: "myalias", Destination: "myalias",
	})
	test.That(t, errors.Is(err, errCannotUseConnectionInState), test.ShouldBeTrue)
	test.That(t, err.Error(), test.ShouldContainSubstring, "Failed: "+errConnectionNotFound.Error())
}

func TestConnectAfterRemoveLeavesNoDaemon(t *testing.T) {
	mgr := newTestConnectionManager(t)
	mgr.RegisterConnectorFactory(sshSchemeName, &aliasConnectorFactory{
		addresses: map[string]string{"myalias": "ssh://eric@10.0.0.5:22"},
	})

	destURL := &url.URL{Scheme: sshSchemeName, Host: "myalias"}
	conn, err := mgr.Register(t.Context(), "c", destURL, "", "", "", false)
	test.That(t, err, test.ShouldBeNil)

	// A saved connection can be removed before its turn to connect comes.
	test.That(t, mgr.Remove(t.Context(), "c"), test.ShouldBeNil)
	errors.Unchecked(mgr.Connect(t.Context(), conn, destURL, ""))
	test.That(t, mgr.daemons, test.ShouldBeEmpty)
}

// offlineSSHConnectorFactory resolves destinations as ssh does and reaches none of them.
type offlineSSHConnectorFactory struct{ *sshConnectorFactory }

func (f offlineSSHConnectorFactory) CreateConnector(context.Context, *url.URL, string) (RemoteConnector, error) {
	return &mockReconnectConnector{destination: "ssh://h", initErr: errConnectionNotFound}, nil
}

func TestRestoredSSHAliasesShareDaemonOnlyWithSameSettings(t *testing.T) {
	alias := func(settings map[string]string) map[string]string {
		values := map[string]string{"Hostname": "h", "User": "eric", "ProxyCommand": "nc jump1 %h"}
		maps.Copy(values, settings)

		return values
	}

	aliases := map[string]map[string]string{
		"jump1":       alias(nil),
		"same":        alias(nil),
		"jump2":       alias(map[string]string{"ProxyCommand": "nc jump2 %h"}),
		"strict":      alias(map[string]string{"StrictHostKeyChecking": "yes"}),
		"known hosts": alias(map[string]string{"UserKnownHostsFile": "/other"}),
		"key alias":   alias(map[string]string{"HostKeyAlias": "other"}),
		"port":        alias(map[string]string{"Port": "2222"}),
	}

	config := &RootConfig{Connections: []ConnectionConfig{
		{Name: "address", Destination: "ssh://eric@h"}, {Name: "port 22", Destination: "ssh://port:22"},
	}}
	values := map[string]map[string]string{}

	for name, settings := range aliases {
		host := strings.ReplaceAll(name, " ", "-")
		values[host] = settings
		config.Connections = append(config.Connections, ConnectionConfig{Name: name, Destination: "ssh://" + host})
	}

	srv, _ := newTestLocalServer(t, config)
	srv.connMgr.RegisterConnectorFactory(sshSchemeName, offlineSSHConnectorFactory{&sshConnectorFactory{
		sshConfigLookup: &fakeSSHConfigResolver{
			values:    values,
			allValues: map[string]map[string][]string{"same": {"IdentityFile": {"/key"}}},
		},
	}})
	srv.connectSavedConnections(t.Context(), srv.registerSavedConnections(t.Context()))

	// Each would otherwise reach the host through, and trust it because of, the settings of another.
	conns := srv.connMgr.Connections()
	test.That(t, len(conns), test.ShouldEqual, 9)

	names := map[*remoteDaemon][]string{}
	for name, conn := range conns {
		names[conn.lockedDaemon()] = append(names[conn.lockedDaemon()], name)
	}

	test.That(t, len(names), test.ShouldEqual, 7)
	test.That(t, conns["same"].lockedDaemon(), test.ShouldEqual, conns["jump1"].lockedDaemon())
	test.That(t, conns["port 22"].lockedDaemon(), test.ShouldEqual, conns["jump1"].lockedDaemon())
}

func TestConnectTriesAgainAfterFailure(t *testing.T) {
	factory := &aliasConnectorFactory{connectErr: errors.New("not a known host")}
	srv, _ := newTestLocalServer(t, &RootConfig{Connections: []ConnectionConfig{{Name: "saved", Destination: "ssh://h"}}})

	var connector *mockReconnectConnector

	srv.connMgr.RegisterConnectorFactory(sshSchemeName, connectorFactoryFunc(
		func(ctx context.Context, destURL *url.URL, identity string) (RemoteConnector, error) {
			created, err := factory.CreateConnector(ctx, destURL, identity)
			if mock, ok := created.(*mockReconnectConnector); ok {
				connector = mock
			}

			return created, err
		}))
	srv.connectSavedConnections(t.Context(), srv.registerSavedConnections(t.Context()))

	connect := func() error {
		_, err := srv.InitializeSSHConnection(t.Context(), &graftv1.InitializeSSHConnectionRequest{Name: "other", Destination: "ssh://h"})

		return err
	}
	test.That(t, connect().Error(), test.ShouldContainSubstring, "not a known host")

	// Such as after the user approved the key.
	connector.mu.Lock()
	connector.initErr = nil
	connector.mu.Unlock()
	test.That(t, connect(), test.ShouldBeNil)

	state, _ := srv.connMgr.Connections()["saved"].State()
	test.That(t, state, test.ShouldEqual, ConnectionStateConnected)
}

// connectorFactoryFunc is a function that is a [ConnectorFactory].
type connectorFactoryFunc func(ctx context.Context, destURL *url.URL, identity string) (RemoteConnector, error)

func (f connectorFactoryFunc) CreateConnector(ctx context.Context, destURL *url.URL, identity string) (RemoteConnector, error) {
	return f(ctx, destURL, identity)
}

func TestParseSSHConnectionRequest(t *testing.T) {
	for _, tc := range []struct {
		name, connName, destination, userName, remoteRoot string
		want, wantErr                                     string
	}{
		{name: "alias", destination: "myalias", want: "ssh://myalias"},
		{name: "separate user", connName: "my conn", destination: "h:2222", userName: `CORP\eric`, want: "ssh://CORP%5Ceric@h:2222"},
		{name: "user in destination wins", destination: "ssh://a@h/", userName: "b", remoteRoot: "~/x", want: "ssh://a@h"},
		{name: "ipv6", destination: "a@[::1]:22", want: "ssh://a@[::1]:22"},
		{name: "no host", destination: "a@:22", wantErr: "no host"},
		{name: "other scheme", destination: "docker://image", wantErr: "scheme"},
		{name: "password", destination: "ssh://a:secret@h", wantErr: "password"},
		{name: "path", destination: "h/srv", wantErr: "more than"},
		{name: "option as host", destination: "-oX", wantErr: "dash"},
		{name: "option as user", destination: "h", userName: "-oX", wantErr: "dash"},
		{name: "terminal control in host", destination: "h%C2%9B1m", wantErr: "print"},
		{name: "invalid text in host", destination: "h%9B1m", wantErr: "print"},
		{name: "terminal control in user", destination: "a%1Bb@h", wantErr: "print"},
		{name: "terminal control in name", connName: "a\x1b[1m", destination: "h", wantErr: "print"},
		{name: "path as name", connName: "../../bin/x", destination: "h", wantErr: "slash"},
		{name: "option as name", connName: "-x", destination: "h", wantErr: "dash"},
		{name: "shell variable in remote root", destination: "h", remoteRoot: "$HOME/x", wantErr: "shell variable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			destURL, err := ParseSSHConnectionRequest(tc.connName, tc.destination, tc.userName, tc.remoteRoot)
			if tc.wantErr != "" {
				test.That(t, err, test.ShouldNotBeNil)
				test.That(t, err.Error(), test.ShouldContainSubstring, tc.wantErr)
				test.That(t, err.Error(), test.ShouldNotContainSubstring, "secret")

				return
			}

			test.That(t, err, test.ShouldBeNil)
			test.That(t, destURL.String(), test.ShouldEqual, tc.want)
		})
	}
}

func TestCommandsWaitForAnnouncedSync(t *testing.T) {
	srv, _ := newTestLocalServer(t, &RootConfig{})
	srv.connMgr.RegisterConnectorFactory(sshSchemeName, &aliasConnectorFactory{})

	localRoot := t.TempDir()
	_, err := srv.InitializeSSHConnection(t.Context(), &graftv1.InitializeSSHConnectionRequest{
		Name: "c", Destination: "ssh://h", LocalRoot: localRoot, WillSync: true,
	})
	test.That(t, err, test.ShouldBeNil)

	// The connection is up, and running the command now would run it in the remote home directory.
	const sessionPID = 99997

	test.That(t, srv.sessMgr.UpdateSessionCWD(t.Context(), sessionPID, localRoot), test.ShouldBeNil)
	_, err = srv.sessMgr.RunCommand(t.Context(), &graftv1.StartCommand{
		Pid: sessionPID, Cwd: localRoot, ConnectionName: "c", ExactCommand: true, Command: "make",
	})
	test.That(t, errors.Is(err, errAwaitingFirstSync), test.ShouldBeTrue)

	conn, err := srv.connMgr.Connection("c")
	test.That(t, err, test.ShouldBeNil)
	test.That(t, conn.recordSync(localRoot, activeSync{destination: "/srv/c", closeFunc: func() {}}), test.ShouldBeNil)

	cwd, err := conn.RemoteCWD(filepath.Join(localRoot, "sub"))
	test.That(t, err, test.ShouldBeNil)
	test.That(t, cwd, test.ShouldEqual, "/srv/c/sub")

	// A directory outside the sync has no counterpart, as on a connection without one.
	cwd, err = conn.RemoteCWD("/elsewhere")
	test.That(t, err, test.ShouldBeNil)
	test.That(t, cwd, test.ShouldBeEmpty)
}

func TestFirstSyncHoldsBackOnlyItsDirectory(t *testing.T) {
	srv, _ := newTestLocalServer(t, &RootConfig{})
	srv.connMgr.RegisterConnectorFactory(sshSchemeName, &aliasConnectorFactory{})

	workspace, elsewhere := t.TempDir(), t.TempDir()
	project, sibling := filepath.Join(workspace, "project"), filepath.Join(workspace, "sibling")
	link := filepath.Join(elsewhere, "link")

	test.That(t, os.Mkdir(project, DirPerms), test.ShouldBeNil)
	test.That(t, os.Mkdir(sibling, DirPerms), test.ShouldBeNil)
	test.That(t, os.Symlink(workspace, link), test.ShouldBeNil)

	// A project in a workspace syncs the whole workspace, which is more than its local root.
	_, err := srv.InitializeSSHConnection(t.Context(), &graftv1.InitializeSSHConnectionRequest{
		Name: "c", Destination: "ssh://h", LocalRoot: project, WillSync: true, SyncSourceDir: workspace,
	})
	test.That(t, err, test.ShouldBeNil)
	test.That(t, srv.UpdateForwardCommands([]ForwardCommandIntent{{Name: "make", Prefix: true, Everywhere: true}}, "c"), test.ShouldBeNil)

	check := func() {
		t.Helper()

		for _, cwd := range []string{workspace, project, sibling, filepath.Join(link, "sibling")} {
			test.That(t, errors.Is(runShimmed(t.Context(), srv.sessMgr, "c-make", cwd), errAwaitingFirstSync), test.ShouldBeTrue)
		}

		// The mock connection has no daemon to run the command, which is as far as it can get.
		runErr := runShimmed(t.Context(), srv.sessMgr, "c-make", elsewhere)
		test.That(t, runErr, test.ShouldNotBeNil)
		test.That(t, errors.Is(runErr, errAwaitingFirstSync), test.ShouldBeFalse)
	}
	check()

	_, err = srv.SyncFilesToConnection(t.Context(), &graftv1.SyncFilesToConnectionRequest{
		ToConnectionName: "c", SourceDir: workspace, DefaultFileMode: "invalid",
	})
	test.That(t, err, test.ShouldNotBeNil)
	check()
}

// mockDaemonSSHConnector connects over SSH for real and has a mock daemon on the other side.
type mockDaemonSSHConnector struct {
	*sshConnector

	daemon *mockReconnectConnector
}

func (c mockDaemonSSHConnector) RunOneShotCommand(ctx context.Context, command string) (string, error) {
	return c.daemon.RunOneShotCommand(ctx, command)
}

func (c mockDaemonSSHConnector) CopyFile(ctx context.Context, localPath, remotePath, permissions string) error {
	return c.daemon.CopyFile(ctx, localPath, remotePath, permissions)
}

func (c mockDaemonSSHConnector) ConnectToRemoteDaemon(
	ctx context.Context, binPath, socketPath string,
) (RemoteDaemonConnection, bool, error) {
	return c.daemon.ConnectToRemoteDaemon(ctx, binPath, socketPath)
}

func TestConnectAfterSSHSettingsChange(t *testing.T) {
	server := newHostKeyServer(t, nil)
	writeKnownHosts(t, knownHostLine(server.name, server.ed25519.PublicKey()))

	config := map[string]map[string]string{
		"box": server.sshConfig(t), "other": server.sshConfig(t), "plain": server.sshConfig(t),
	}
	config["other"]["StrictHostKeyChecking"] = "yes"

	factory := server.conn.scheme
	factory.sshConfigLookup = &fakeSSHConfigResolver{values: config}

	srv, _ := newTestLocalServer(t, &RootConfig{})
	srv.connMgr.RegisterConnectorFactory(sshSchemeName, mockDaemonSSHConnectorFactory{factory})

	connect := func(destination string) (string, error) {
		resp, connectErr := srv.InitializeSSHConnection(t.Context(),
			&graftv1.InitializeSSHConnectionRequest{Name: "box", Destination: destination})

		return resp.GetNote(), connectErr
	}

	check := func(wantNote bool) {
		t.Helper()

		note, connectErr := connect("box")
		test.That(t, connectErr, test.ShouldBeNil)
		test.That(t, strings.Contains(note, "run: graft daemon restart"), test.ShouldEqual, wantNote)
	}
	check(false)

	// These do not change how the server is reached or trusted.
	config["box"]["HashKnownHosts"], config["box"]["IdentityFile"] = sshConfigYes, "/key"

	check(false)

	_, err := connect("other")
	test.That(t, errors.Is(err, errSSHSettingsDiffer), test.ShouldBeTrue)
	test.That(t, err.Error(), test.ShouldContainSubstring, "run: graft disconnect 'box'")

	_, err = connect("elsewhere")
	test.That(t, errors.Is(err, errConflictingDestinationSameName), test.ShouldBeTrue)

	config["box"]["StrictHostKeyChecking"] = config["other"]["StrictHostKeyChecking"]

	check(true)

	// A reconnect uses the new settings.
	test.That(t, srv.connMgr.Connections()["box"].lockedDaemon().Reconnect(t.Context()), test.ShouldBeTrue)
	check(false)

	// Nor does a destination with the old settings share the connection now.
	_, err = srv.InitializeSSHConnection(t.Context(), &graftv1.InitializeSSHConnectionRequest{Name: "plain", Destination: "plain"})
	test.That(t, err, test.ShouldBeNil)

	conns := srv.connMgr.Connections()
	test.That(t, conns["plain"].lockedDaemon(), test.ShouldNotEqual, conns["box"].lockedDaemon())
	check(false)

	// Back on the settings that the other connection has by now, neither takes the place of the other.
	delete(config["box"], "StrictHostKeyChecking")
	test.That(t, conns["box"].lockedDaemon().Reconnect(t.Context()), test.ShouldBeTrue)
	test.That(t, len(srv.connMgr.daemons), test.ShouldEqual, 2)
	check(false)

	config["box"]["Hostname"] = "h2"

	check(true)
}

// hookedSSHConfigResolver calls onLookup before each lookup, if it is set, with how many there have been since.
type hookedSSHConfigResolver struct {
	fakeSSHConfigResolver

	onLookup func(count int)
	lookups  int
}

func (r *hookedSSHConfigResolver) Resolve(ctx context.Context, alias, port, user string) (sshConfigValues, error) {
	if r.onLookup != nil {
		r.lookups++
		r.onLookup(r.lookups)
	}

	return r.fakeSSHConfigResolver.Resolve(ctx, alias, port, user)
}

// checkSSHServers checks that every connection is up and reaches the server that config has for its alias, which is its
// name without the digit at the end.
func checkSSHServers(t *testing.T, srv *Server, config map[string]map[string]string) {
	t.Helper()

	for name, conn := range srv.connMgr.Connections() {
		alias := config[name[:len(name)-1]]
		state, reason := conn.State()
		test.That(t, stateWithReason(state, reason), test.ShouldEqual, ConnectionStateConnected.String())
		test.That(t, fmt.Sprint(conn.StateFields()[1]), test.ShouldEqual, net.JoinHostPort(alias["Hostname"], alias["Port"]))
	}
}

type sharedSSHCase struct {
	name      string
	aliases   []string // of the two connections, in the order in which they are made
	loosened  []string // aliases that accept new host keys after the edit of the ssh config
	elsewhere []string // aliases that are of another server after the edit
	down      bool     // whether the first connection is saved and has not been up when the other is made
	removed   bool     // whether the first connection is removed before the reconnect
	joins     bool     // whether the second connection is made while the reconnect looks up the first
	late      bool     // whether the edit comes after the reconnect has looked up both
	refused   string   // part of the error, or empty if the connections reach their servers
}

func checkSharedSSHConnection(t *testing.T, tc sharedSSHCase) {
	t.Helper()

	server, other := newHostKeyServer(t, nil), newHostKeyServer(t, nil)
	config := map[string]map[string]string{"lax": server.sshConfig(t), "strict": server.sshConfig(t)}
	resolver := &hookedSSHConfigResolver{fakeSSHConfigResolver: fakeSSHConfigResolver{values: config}}
	factory := mockDaemonSSHConnectorFactory{&sshConnectorFactory{
		sshConfigLookup: resolver, agentTimeout: defaultAgentTimeout,
	}}

	edit := func() {
		for _, alias := range tc.loosened {
			config[alias]["StrictHostKeyChecking"] = "accept-new"
		}

		for _, alias := range tc.elsewhere {
			config[alias] = other.sshConfig(t)
		}
	}

	first := ConnectionConfig{Name: tc.aliases[0] + "1", Destination: "ssh://" + tc.aliases[0]}
	second := ConnectionConfig{Name: tc.aliases[1] + "2", Destination: "ssh://" + tc.aliases[1]}

	start := func(saved ...ConnectionConfig) *Server {
		srv, _ := newTestLocalServer(t, &RootConfig{Connections: saved})
		srv.connMgr.RegisterConnectorFactory(sshSchemeName, factory)
		srv.connectSavedConnections(t.Context(), srv.registerSavedConnections(t.Context()))

		return srv
	}

	trusted := knownHostLine(server.name, server.ed25519.PublicKey()) + knownHostLine(other.name, other.ed25519.PublicKey())
	if !tc.down {
		writeKnownHosts(t, trusted)
	}

	srv := start(first)
	daemon := srv.connMgr.Connections()[first.Name].lockedDaemon()

	connectSecond := func() error {
		_, err := srv.InitializeSSHConnection(t.Context(), &graftv1.InitializeSSHConnectionRequest{
			Name: second.Name, Destination: second.Destination,
		})

		return err
	}

	var err error

	if tc.down {
		writeKnownHosts(t, trusted)
		edit()

		err = connectSecond()
	} else {
		if !tc.joins {
			test.That(t, connectSecond(), test.ShouldBeNil)
		}

		checkSSHServers(t, srv, config)

		if tc.removed {
			test.That(t, srv.connMgr.Remove(t.Context(), first.Name), test.ShouldBeNil)
		}

		if !tc.late {
			edit()
		}

		joined := make(chan error, 1)

		resolver.onLookup = func(count int) {
			if tc.joins && count == 1 {
				// It waits for the reconnect once it shares the daemon.
				go func() { joined <- connectSecond() }()

				test.That(t, waitFor(t, func() bool {
					conn, ok := srv.connMgr.Connections()[second.Name]

					return ok && conn.lockedDaemon() == daemon
				}), test.ShouldBeNil)
			}

			if tc.late && count == 3 {
				edit()
			}
		}

		daemon.teardownForReconnect(t.Context())
		daemon.setState(ConnectionStateReconnecting)

		err = daemon.retry(t.Context())

		if tc.joins {
			joinErr := <-joined
			test.That(t, joinErr, test.ShouldNotBeNil)
			test.That(t, joinErr.Error(), test.ShouldContainSubstring, tc.refused)
		}

		resolver.onLookup = nil

		for _, conn := range srv.connMgr.Connections() {
			test.That(t, conn.lockedDaemon(), test.ShouldEqual, daemon)
		}
	}

	if tc.refused == "" {
		test.That(t, err, test.ShouldBeNil)
		checkSSHServers(t, srv, config)
	} else {
		test.That(t, err, test.ShouldNotBeNil)
		test.That(t, err.Error(), test.ShouldContainSubstring, tc.refused)
		test.That(t, daemon.StateFields(), test.ShouldBeNil)
	}

	// The restart that the error asks for.
	checkSSHServers(t, start(first, second), config)

	for name := range srv.connMgr.Connections() {
		test.That(t, srv.connMgr.Remove(t.Context(), name), test.ShouldBeNil)
	}

	test.That(t, errors.Is(daemon.beforeConnect(t.Context()), errDaemonConnectionClosed), test.ShouldBeTrue)
}

// Connections share an SSH connection while their ssh settings are equal. Whatever happens to the ssh config, each has to
// reach the server that its own alias names, checked the way that its own alias asks for, or not connect.
func TestSharedSSHConnectionFollowsConfigOfEach(t *testing.T) {
	const (
		wantRestart   = "To connect each with its own settings, run: graft daemon restart"
		laxChanged    = "ssh://lax and ssh://strict share one, and the ssh config changed for ssh://lax. " + wantRestart
		strictChanged = "ssh://lax and ssh://strict share one, and the ssh config changed for ssh://strict. " + wantRestart
	)

	both := []string{"lax", "strict"}

	for _, tc := range []sharedSSHCase{
		{name: "first loosened", aliases: both, loosened: []string{"lax"}, refused: laxChanged},
		{name: "first elsewhere", aliases: both, elsewhere: []string{"lax"}, refused: laxChanged},
		{name: "first elsewhere before it was up", aliases: both, elsewhere: []string{"lax"}, down: true, refused: laxChanged},
		{name: "second elsewhere", aliases: both, elsewhere: []string{"strict"}, refused: strictChanged},
		{name: "first elsewhere, then second joins", aliases: both, elsewhere: []string{"lax"}, joins: true, refused: laxChanged},
		{name: "late edit", aliases: both, elsewhere: []string{"lax"}, late: true, refused: "changed while connecting"},
		{name: "both loosened", aliases: both, loosened: both},
		{name: "both elsewhere", aliases: both, elsewhere: both},
		{name: "first removed", aliases: both, elsewhere: []string{"lax"}, removed: true},
		{name: "one alias", aliases: []string{"lax", "lax"}, elsewhere: []string{"lax"}},
	} {
		t.Run(tc.name, func(t *testing.T) { checkSharedSSHConnection(t, tc) })
	}
}

type mockDaemonSSHConnectorFactory struct{ *sshConnectorFactory }

//nolint:forcetypeassert // it returns no other type
func (f mockDaemonSSHConnectorFactory) CreateConnector(
	_ context.Context, destURL *url.URL, identity string,
) (RemoteConnector, error) {
	return mockDaemonSSHConnector{
		f.newSSHConnector(destURL, identity).(*sshConnector), &mockReconnectConnector{connectOK: true, oneShotOut: "/home/test"},
	}, nil
}

// The connections share a connector, which must not write to the URL that the other connection still reads.
func TestSavedConnectionsToOneAliasKeepIt(t *testing.T) {
	factory := mockDaemonSSHConnectorFactory{&sshConnectorFactory{
		sshConfigLookup: &fakeSSHConfigResolver{values: map[string]map[string]string{
			"box": {"Hostname": "127.0.0.1", "Port": "1", "HostKeyAlias": "box"},
		}},
	}}

	for range 50 {
		srv, _ := newTestLocalServer(t, &RootConfig{Connections: []ConnectionConfig{
			{Name: "a", Destination: "ssh://box"}, {Name: "b", Destination: "ssh://box"},
		}})
		srv.connMgr.RegisterConnectorFactory(sshSchemeName, factory)

		saved := srv.registerSavedConnections(t.Context())
		srv.connectSavedConnections(t.Context(), saved)

		destURL, err := ParseDestination("ssh://box")
		test.That(t, err, test.ShouldBeNil)

		key, err := resolvedKey(t.Context(), factory, destURL, srv.identity)
		test.That(t, err, test.ShouldBeNil)

		for _, restored := range saved {
			test.That(t, restored.conn.lockedDaemon().mapKey, test.ShouldEqual, key)
		}
	}
}

// slowRemovalConnector takes some time to remove its remote.
type slowRemovalConnector struct {
	*mockReconnectConnector

	removal time.Duration
}

func (c slowRemovalConnector) DeinitializeRemote(ctx context.Context) error {
	select {
	case <-time.After(c.removal):
	case <-ctx.Done():
	}

	return nil
}

// The name of a container is free again once it is removed, so connecting right after disconnecting works.
func TestDisconnectWaitsForRemoval(t *testing.T) {
	for _, tc := range []struct{ removal, want time.Duration }{
		{removal: 3 * time.Second, want: 3 * time.Second},
		{removal: time.Hour, want: remoteRemovalWait},
	} {
		synctest.Test(t, func(t *testing.T) {
			srv, _ := newTestLocalServer(t, &RootConfig{})
			daemon := newTestDaemon(t, slowRemovalConnector{&mockReconnectConnector{}, tc.removal})
			daemon.refCount = 1
			_, err := srv.connMgr.createConnection("box", "", "", daemon, false)
			test.That(t, err, test.ShouldBeNil)

			start := time.Now()

			go func() {
				<-time.After(time.Second)
				test.That(t, srv.serverMu.TryLock(), test.ShouldBeTrue)
				srv.serverMu.Unlock()
			}()

			_, err = srv.RemoveConnection(t.Context(), &graftv1.RemoveConnectionRequest{Name: "box"})
			test.That(t, err, test.ShouldBeNil)
			test.That(t, time.Since(start), test.ShouldEqual, tc.want)
		})
	}
}

func TestConnectWaitsForSlowRemovalOfEarlierContainer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, _ := newTestLocalServer(t, &RootConfig{})
		srv.connMgr.RegisterConnectorFactory(dockerSchemeName, &fakeConnectorFactory{
			connector: &mockReconnectConnector{destination: "docker://new", connectOK: true, oneShotOut: "/home/test"},
		})

		daemon := newTestDaemon(t, slowRemovalConnector{&mockReconnectConnector{}, 3 * remoteRemovalWait})
		daemon.refCount = 1
		_, err := srv.connMgr.createConnection("box", "", "", daemon, false)
		test.That(t, err, test.ShouldBeNil)

		start := time.Now()
		_, err = srv.RemoveConnection(t.Context(), &graftv1.RemoveConnectionRequest{Name: "box"})
		test.That(t, err, test.ShouldBeNil)
		test.That(t, time.Since(start), test.ShouldEqual, remoteRemovalWait)

		messages := make(messageWriter, 10)
		_, err = srv.InitializeContainerConnection(ContextWithOOBWriter(t.Context(), messages),
			&graftv1.InitializeContainerConnectionRequest{Name: "box", ImageTag: "some-image"})
		test.That(t, err, test.ShouldBeNil)
		test.That(t, time.Since(start), test.ShouldBeGreaterThanOrEqualTo, 3*remoteRemovalWait)
		test.That(t, <-messages, test.ShouldEqual, "waiting until the last container of box is removed\n")
	})
}

// The name is not taken on an SSH host, and a connection to one that is gone can take very long to close.
func TestConnectToHostDoesNotWaitForEarlierRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, _ := newTestLocalServer(t, &RootConfig{})
		srv.connMgr.RegisterConnectorFactory(sshSchemeName, &aliasConnectorFactory{})

		daemon := newTestDaemon(t, slowRemovalConnector{&mockReconnectConnector{}, time.Hour})
		daemon.refCount = 1
		_, err := srv.connMgr.createConnection("dev", "", "", daemon, false)
		test.That(t, err, test.ShouldBeNil)

		start := time.Now()
		_, err = srv.RemoveConnection(t.Context(), &graftv1.RemoveConnectionRequest{Name: "dev"})
		test.That(t, err, test.ShouldBeNil)
		_, err = srv.InitializeSSHConnection(t.Context(), &graftv1.InitializeSSHConnectionRequest{Name: "dev", Destination: "host"})
		test.That(t, err, test.ShouldBeNil)
		test.That(t, time.Since(start), test.ShouldBeLessThan, time.Minute)
	})
}

func TestStopEndsHangingConnect(t *testing.T) {
	srv, _ := newTestLocalServer(t, &RootConfig{})

	runCtx, stop := context.WithCancel(t.Context())
	test.That(t, srv.Run(runCtx), test.ShouldBeNil)

	connecting := make(chan struct{})
	srv.connMgr.RegisterConnectorFactory(sshSchemeName, &fakeConnectorFactory{connector: &mockReconnectConnector{
		destination: "ssh://h", initGate: make(chan struct{}), onInit: func(int32) { close(connecting) },
	}})

	// The client goes on waiting, so its request does not end by itself.
	go srv.InitializeSSHConnection(context.WithoutCancel(t.Context()), //nolint:errcheck // only the stop matters
		&graftv1.InitializeSSHConnectionRequest{Name: "c", Destination: "h"})

	<-connecting
	stop()

	closed := make(chan struct{})

	go func() {
		srv.Close()
		close(closed)
	}()

	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		test.That(t, "server still running", test.ShouldBeEmpty)
	}
}

// graft makes another container if a saved one was removed outside graft. It has to find that one after a restart.
func TestReplacedContainerIsSaved(t *testing.T) {
	const lost, replacement = "docker://old?imageTag=i", "docker://new?imageTag=i"

	srv, configPath := newTestLocalServer(t, &RootConfig{Connections: []ConnectionConfig{
		{Name: "box", Destination: lost}, {Name: "other", Destination: "ssh://alias"},
	}})

	for _, conf := range srv.connectionConfigsSnapshot() {
		daemon := newTestDaemon(t, &mockReconnectConnector{destination: replacement})
		conn, err := srv.connMgr.createConnection(conf.Name, "", "", daemon, false)
		test.That(t, err, test.ShouldBeNil)
		srv.applyConnectionSpec(t.Context(), conn, conf)
	}

	var saved RootConfig
	test.That(t, saved.Reload(configPath), test.ShouldBeNil)
	test.That(t, saved.Connections[0].Destination, test.ShouldEqual, replacement)
	test.That(t, saved.Connections[1].Destination, test.ShouldEqual, "ssh://alias")
}

func TestInitializeContainerConnectionChecksName(t *testing.T) {
	srv, _ := newTestLocalServer(t, &RootConfig{})

	_, err := srv.InitializeContainerConnection(t.Context(), &graftv1.InitializeContainerConnectionRequest{
		Name: "../x", ImageTag: "image",
	})
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, "slash")

	// Closing a server that never ran leaves it usable enough to ask about.
	srv.Close()
	test.That(t, srv.RestartRequested(), test.ShouldBeFalse)
}

func TestForwardedCommandsAreSavedOnce(t *testing.T) {
	// Config files edited by hand can repeat a forward.
	configPath := filepath.Join(t.TempDir(), "config.yml")
	test.That(t, os.WriteFile(configPath, []byte(`connections:
- name: c
  destination: ssh://u@h:22
  forward: [make, go, make]
  prefixForward: [make, make]
  envForward: [A, A]
`), FilePerms), test.ShouldBeNil)

	var config RootConfig
	test.That(t, config.Reload(configPath), test.ShouldBeNil)

	srv, savedPath := newTestLocalServer(t, &config)
	conn, err := srv.connMgr.createConnection("c", "", "", newTestManagedDaemon(srv.connMgr), false)
	test.That(t, err, test.ShouldBeNil)

	for range 2 {
		test.That(t, srv.UpdateForwardCommands([]ForwardCommandIntent{
			{Name: "go"}, {Name: "npm"}, {Name: "npm"}, {Name: "npm", Prefix: true},
		}, "c"), test.ShouldBeNil)
		srv.applyConnectionSpec(t.Context(), conn, srv.rootConfig.Connections[0])
	}

	test.That(t, srv.rootConfig.Validate(), test.ShouldBeNil)
	test.That(t, len(conn.ForwardIntents()), test.ShouldEqual, 5)

	var saved RootConfig
	test.That(t, saved.Reload(savedPath), test.ShouldBeNil)
	test.That(t, saved.Connections[0].Forward, test.ShouldResemble, []string{"make", "go", "npm"})
	test.That(t, saved.Connections[0].PrefixForward, test.ShouldResemble, []string{"make", "npm"})
	test.That(t, saved.Connections[0].EnvForward, test.ShouldResemble, []string{"A"})

	// An invalid file leaves the config as it was.
	test.That(t, os.WriteFile(configPath, []byte("connections: [{name: c}]"), FilePerms), test.ShouldBeNil)
	test.That(t, saved.Reload(configPath), test.ShouldNotBeNil)
	test.That(t, saved.Connections[0].Destination, test.ShouldEqual, "ssh://u@h:22")
}

func TestRunStartsNothingWhenListenFails(t *testing.T) {
	srv, _ := newTestLocalServer(t, &RootConfig{Connections: []ConnectionConfig{{Name: "c", Destination: "ssh://h"}}})
	srv.connMgr.RegisterConnectorFactory(sshSchemeName, &fakeConnectorFactory{connector: &mockReconnectConnector{
		destination: "ssh://h", initGate: make(chan struct{}),
	}})
	test.That(t, os.WriteFile(srv.sockPath, nil, FilePerms), test.ShouldBeNil)

	test.That(t, srv.Run(t.Context()), test.ShouldNotBeNil)

	stopped := make(chan struct{})

	go func() {
		srv.activeWorkers.Wait()
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		test.That(t, "workers still running", test.ShouldBeEmpty)
	}
}

func TestDiscoverCommandsAppliesAllowList(t *testing.T) {
	sockPath, _ := startTestRemoteDaemonWithServer(t)
	client := graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())

	stream, err := client.DiscoverCommands(t.Context(), &graftv1.DiscoverCommandsRequest{AllowList: []string{"sh", "no-such-command"}})
	test.That(t, err, test.ShouldBeNil)

	resp, err := stream.Recv()
	test.That(t, err, test.ShouldBeNil)
	test.That(t, len(resp.GetCommands()), test.ShouldEqual, 1)
	test.That(t, filepath.Base(resp.GetCommands()[0]), test.ShouldEqual, "sh")
}

func TestAvailableCommandsPrefersRemoteRootEnvironment(t *testing.T) {
	conn := newTestConnectionWithRoots("/local", "/remote")
	daemon := conn.lockedDaemon()
	daemon.availableCommands.Store(&[]string{"/usr/bin/python", "/usr/bin/make"})
	daemon.availableCommandsByDirectory.Store(&map[string][]string{
		"/remote": {"/mise/go", "/mise/python"},
		"/other":  {"/other/make"},
	})

	test.That(t, conn.AvailableCommands(), test.ShouldResemble, []string{"/mise/go", "/mise/python", "/usr/bin/make"})
}

func TestCommandsOfNewRemoteRootAreDiscovered(t *testing.T) {
	// nothing is discovered without mise
	tools := t.TempDir()
	writeTestBinary(workingBinary, 0o700)(t, filepath.Join(tools, "mise"))
	t.Setenv("PATH", tools+":"+os.Getenv("PATH"))

	st := newSyncTest(t, map[string]string{"a": "1"})

	// roots can not change while there is a sync
	st.disconnect(t)

	st.srv.rootConfig.Connections[0].Synchronizations = nil

	st.connect(t)

	conn, err := st.srv.connMgr.Connection("box")
	test.That(t, err, test.ShouldBeNil)

	for _, root := range []string{t.TempDir(), t.TempDir()} {
		_, err := st.srv.UpdateConnectionRoots(t.Context(), &graftv1.UpdateConnectionRootsRequest{ConnectionName: "box", RemoteRoot: root})
		test.That(t, err, test.ShouldBeNil)
		test.That(t, waitFor(t, func() bool {
			_, byDirectory := conn.lockedDaemon().AvailableCommands()
			_, ok := byDirectory[root]

			return ok
		}), test.ShouldBeNil)
	}
}

func TestUpdateSynchronizationKeepsOthers(t *testing.T) {
	srv, configPath := newTestLocalServer(t, &RootConfig{Connections: []ConnectionConfig{{
		Name: "c", Destination: "ssh://h", LocalRoot: "/work/infra/app",
		Synchronizations: []SynchronizationIntentConfig{
			{FromLocal: "../..", ToRemote: "~/old"},
			{FromLocal: "/not/active/yet", ToRemote: "/pending"},
		},
	}}})
	conn, err := srv.connMgr.createConnection("c", "/work/infra/app", "", newTestManagedDaemon(srv.connMgr), false)
	test.That(t, err, test.ShouldBeNil)

	conn.synchronizations["/work"] = activeSync{destination: "/home/u/work", closeFunc: func() {}}

	// The project in the synchronized workspace gets its directory there, once.
	test.That(t, conn.adoptSyncRoot("/work"), test.ShouldBeTrue)
	test.That(t, conn.RemoteRoot(), test.ShouldEqual, "/home/u/work/infra/app")
	test.That(t, conn.adoptSyncRoot("/work"), test.ShouldBeFalse)

	test.That(t, srv.UpdateSynchronization(conn, "/work"), test.ShouldBeNil)

	var saved RootConfig
	test.That(t, saved.Reload(configPath), test.ShouldBeNil)
	test.That(t, saved.Connections[0].RemoteRoot, test.ShouldEqual, "/home/u/work/infra/app")
	test.That(t, saved.Connections[0].Synchronizations, test.ShouldResemble, []SynchronizationIntentConfig{
		{FromLocal: "/not/active/yet", ToRemote: "/pending"},
		{FromLocal: "/work", ToRemote: "/home/u/work"},
	})
}

// Hosts that do not answer keep only those waiting who connect to them, until they give up or disconnect.
func TestHangingHostHoldsUpNothingElse(t *testing.T) {
	srv, configPath := newTestLocalServer(t, &RootConfig{})
	connecting := make(chan struct{}, 10)
	hanging := &mockReconnectConnector{
		destination: "ssh://hanging", connectOK: true, oneShotOut: "/home/test",
		initGate: make(chan struct{}), onInit: func(int32) { connecting <- struct{}{} },
	}

	srv.connMgr.RegisterConnectorFactory(sshSchemeName, connectorFactoryFunc(
		func(_ context.Context, destURL *url.URL, _ string) (RemoteConnector, error) {
			if destURL.Host == "hanging" {
				return hanging, nil
			}

			return &mockReconnectConnector{destination: destURL.String(), connectOK: true, oneShotOut: "/home/test"}, nil
		}))

	connectLater := func(ctx context.Context, name string) <-chan error {
		result := make(chan error, 1)

		go func() { result <- connectSSH(ctx, srv, name, "hanging") }()

		test.That(t, waitFor(t, func() bool {
			_, err := srv.connMgr.LookupConnection(name)

			return err == nil
		}), test.ShouldBeNil)

		return result
	}

	firstCtx, interrupt := context.WithCancel(t.Context())
	first := connectLater(firstCtx, "first")

	<-connecting

	// Someone who runs the same command again can give up too.
	givenUp, giveUp := context.WithCancel(t.Context())
	giveUp()
	test.That(t, connectSSH(givenUp, srv, "first", "hanging"), test.ShouldNotBeNil)

	second := connectLater(t.Context(), "second")
	third := connectLater(t.Context(), "third")

	test.That(t, connectSSH(t.Context(), srv, "other", "answering"), test.ShouldBeNil)
	test.That(t, disconnect(t.Context(), srv, "other"), test.ShouldBeNil)

	test.That(t, disconnect(t.Context(), srv, "second"), test.ShouldBeNil)
	test.That(t, errors.Is(<-second, errConnectionClosed), test.ShouldBeTrue)

	// The third goes on when the first, whose attempt it waits for, is interrupted.
	interrupt()
	test.That(t, <-first, test.ShouldNotBeNil)
	<-connecting
	close(hanging.initGate)
	test.That(t, <-third, test.ShouldBeNil)

	var saved RootConfig
	test.That(t, saved.Reload(configPath), test.ShouldBeNil)
	test.That(t, saved.Connections, test.ShouldHaveLength, 1)
	test.That(t, saved.Connections[0].Name, test.ShouldEqual, "third")
}
