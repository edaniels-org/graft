package graft

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mutagen-io/mutagen/pkg/logging"
	"github.com/mutagen-io/mutagen/pkg/selection"
	"github.com/mutagen-io/mutagen/pkg/synchronization"
	urlpkg "github.com/mutagen-io/mutagen/pkg/url"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// A Server in graft is what implements the GraftService monolith. Its RPC methods, in the server_grpc files,
// are the transport layer over the services it owns, such as the ConnectionManager and the SessionManager.
type Server struct {
	graftv1.UnimplementedGraftServiceServer

	//nolint:containedctx // self-owned
	runCtx                 context.Context
	role                   ServerRole
	synchronizationManager *synchronization.Manager
	replacedFilesDir       string // has the files that syncs replaced or deleted
	rootConfig             *RootConfig
	connMgr                *ConnectionManager
	sessMgr                *SessionManager
	cmdRegistry            *CommandRegistry
	grpcSrv                *grpc.Server
	oobListeners           map[*oobListener]struct{}
	rootConfigPath         string
	sockPath               string
	pidPath                string
	envProviders           *EnvProviderSet
	activeWorkers          sync.WaitGroup
	serverMu               sync.Mutex // not held while waiting for a remote
	configUnsaved          error      // why the config is not saved, or nil
	nameLocks              sync.Map   // channels by connection name, see lockName
	oobListenersMu         sync.Mutex
	namedStartMu           sync.Mutex // held while a command with a name starts
	closed                 bool
	restartRequested       atomic.Bool
	buffLineWriter         *BufferedLineWriter

	identity string
	// sshAuthSockPaths holds the active forwarded SSH agent per
	// origin_connection_name (see StartCommand), so connections sharing this
	// remote daemon can have independent agent-forwarding settings. Guarded
	// by serverMu. Only populated on ServerRoleRemote.
	sshAuthSockPaths map[string]*sshAgentForward
	startedAt        time.Time
	lastOrphanReap   time.Time
}

// sshAgentForward tracks one connection's active server-side agent forward:
// the unix socket commands dial via SSH_AUTH_SOCK and the listener feeding
// it. The listener is kept so a stale forward can be force-closed when a
// replacement stream arrives (the old stream is by definition dead or dying
// when a new one shows up; rejecting the new one instead caused a local-side
// hot retry loop).
type sshAgentForward struct {
	sockPath string
	listener net.Listener
}

// NewServer returns a new daemon capable of serving any server role. All configuration is specified
// by the given config.
func NewServer(
	config *RootConfig,
	role ServerRole,
	rootConfigPath string,
	replace bool,
	buffLineWriter *BufferedLineWriter,
	identity string,
	logLevel slog.Level,
) (*Server, error) {
	var (
		connMgr      *ConnectionManager
		sessMgr      *SessionManager
		envProviders *EnvProviderSet
	)

	switch role {
	case ServerRoleLocal:
		connMgr = NewConnectionManager(logLevel)

		connMgr.RegisterConnectorFactory(dockerSchemeName, newDockerConnectorFactory())

		connMgr.RegisterConnectorFactory(sshSchemeName, newSSHConnectorFactory())

		var err error

		sessMgr, err = NewSessionManager(connMgr)
		if err != nil {
			return nil, err
		}
	case ServerRoleRemote:
		// Remote daemons track ports opened by commands they run.
		// Remote daemons detect directory-aware env managers (e.g. mise).
		envProviders = NewEnvProviderSet()
	default:
		return nil, errors.WrapSuffix(errUnknownServerRole, role.String())
	}

	// Setup socket for client/server communication. It's also kind of a process lock.
	// For remote daemons with an identity, namespace the socket path.
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return nil, errors.Wrap(err)
	}

	// Use a graft-namespaced mutagen data dir. On local, NewManager reloads
	// paused sessions from here so ancestor archives survive daemon restarts.
	// On remote, mutagen's endpoint writes its cache and staging here;
	// identity scoping keeps multiple remote daemons on one machine from
	// colliding.
	syncStateDir, syncDirErr := graftSyncDir(homeDir, role, identity)
	if syncDirErr != nil {
		return nil, syncDirErr
	}

	if mkErr := os.MkdirAll(syncStateDir, DirPerms); mkErr != nil {
		return nil, errors.Wrap(mkErr)
	}

	if setErr := os.Setenv("MUTAGEN_DATA_DIRECTORY", syncStateDir); setErr != nil {
		return nil, errors.Wrap(setErr)
	}

	var sockIdentity string
	if role == ServerRoleRemote && identity != "" {
		sockIdentity = identity
	}

	sockPath, err := daemonSocketPath(graftStateHome(homeDir), role, sockIdentity)
	if err != nil {
		return nil, err
	}

	sockDir := filepath.Dir(sockPath)
	pidPath := filepath.Join(sockDir, daemonPIDFileName)

	if mkErr := os.MkdirAll(sockDir, DirPerms); mkErr != nil {
		return nil, errors.Wrap(mkErr)
	}

	// Replace any previous daemon BEFORE loading sessions below: loading
	// first meant a replacement daemon did its session I/O (and then died on
	// the socket bind) while the old daemon lived on, so --replace failed to
	// replace. If the old daemon can't be killed, abort rather than start a
	// second daemon over it.
	if replace {
		if killErr := killDaemonByPIDFile(pidPath); killErr != nil {
			return nil, errors.WrapPrefix(killErr, "error replacing existing daemon")
		}
	} else if runningErr := checkNoDaemon(sockPath); runningErr != nil {
		return nil, runningErr
	}

	// Remote daemons don't own sync sessions, so the non-persistent manager
	// is fine. They still need MUTAGEN_DATA_DIRECTORY set above for the
	// remote endpoint's cache and staging.
	var synchronizationManager *synchronization.Manager

	// Mutagen's loggers run through the bridge so sync loop terminations
	// (logged at DEBUG by mutagen) reach daemon logs at WARN; everything else
	// keeps the daemon's configured level.
	mutagenLogBridge := &mutagenSyncLogBridge{inner: slog.Default().Handler()}

	if role == ServerRoleLocal {
		loadFailures := newSessionLoadFailureCapture()
		managerLogger := logging.NewLoggerOnSlogger(slog.New(&sessionLoadFailureLogHandler{
			Handler: mutagenLogBridge,
			capture: loadFailures,
		}))

		synchronizationManager, err = synchronization.NewManager(managerLogger)
		if err == nil {
			// Sessions that failed to load are invisible to every session
			// lookup and to the orphan reaper; without quarantine, every
			// daemon start would create a fresh duplicate under the same name
			// while the broken file keeps failing to load (each duplicate
			// cold-scanning from an empty ancestor archive). Move them aside.
			if quarantineErr := quarantineUnloadableSyncSessions(
				syncStateDir, synchronizationManager, loadFailures.snapshot(),
			); quarantineErr != nil {
				slog.Warn("error quarantining unloadable sync sessions", "error", quarantineErr)
			}
		}
	} else {
		synchronizationManager, err = synchronization.NewManagerWithoutPersistence(
			logging.NewLoggerOnSlogger(slog.New(mutagenLogBridge)))
	}

	if err != nil {
		return nil, errors.Wrap(err)
	}

	if connMgr != nil {
		connMgr.syncManager = synchronizationManager
	}

	// Remote daemons own the commands they spawn; commands.json records the
	// running set so a fresh daemon can clean up after a crashed predecessor.
	// Kept commands run under command holders in commands/ instead, which
	// outlive the daemon and are adopted by the next one. Those that exited
	// are saved in commands-finished/.
	var cmdRegistry *CommandRegistry
	if role == ServerRoleRemote {
		cmdRegistry = NewCommandRegistry(filepath.Join(sockDir, "commands.json"))
		cmdRegistry.holderDir = filepath.Join(sockDir, "commands")
		cmdRegistry.finishedDir = filepath.Join(sockDir, "commands-finished")
	}

	server := &Server{
		role:           role,
		identity:       identity,
		connMgr:        connMgr,
		sessMgr:        sessMgr,
		cmdRegistry:    cmdRegistry,
		envProviders:   envProviders,
		rootConfig:     config,
		rootConfigPath: rootConfigPath,
		sockPath:       sockPath,
		pidPath:        pidPath,

		synchronizationManager: synchronizationManager,
		replacedFilesDir:       filepath.Join(filepath.Dir(syncStateDir), "replaced"),

		oobListeners:   map[*oobListener]struct{}{},
		buffLineWriter: buffLineWriter,

		startedAt: time.Now(),
	}
	synchronization.ProtocolHandlers[urlpkg.Protocol(syncProtoNum)] = &mutagenSyncProtocolHandler{
		resolveConn:      syncConnResolver(server.connMgr),
		replacedFilesDir: server.replacedFilesDir,
	}
	synchronization.ProtocolHandlers[urlpkg.Protocol_Local] = &localSyncProtocolHandler{server.replacedFilesDir}
	grpcServer := grpc.NewServer(grpc.UnaryInterceptor(server.OOBUnaryServerInterceptor))
	graftv1.RegisterGraftServiceServer(grpcServer, server)
	reflection.Register(grpcServer)
	server.grpcSrv = grpcServer

	return server, nil
}

// Run runs the server until it's requestesd to stop by either Close or runCtx.
func (srv *Server) Run(runCtx context.Context) error {
	srv.serverMu.Lock()

	if srv.closed {
		srv.serverMu.Unlock()

		return errors.New("server closed")
	}

	srv.runCtx = runCtx
	srv.serverMu.Unlock()

	// Bind before starting any work, so that a failure leaves nothing running. A client that connects from here
	// on waits for Serve below.
	listener, err := listenDaemonSocket(srv.sockPath)
	if err != nil {
		return err
	}

	if err := os.WriteFile(srv.pidPath, []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
		listener.Close()

		return errors.Wrap(err)
	}

	if srv.role == ServerRoleRemote {
		// Clean up command groups a previous daemon incarnation left behind,
		// adopt the held commands it left running, load the ones that exited,
		// then periodically forget those that exited long ago.
		srv.cmdRegistry.ReconcileStale()
		srv.cmdRegistry.AdoptHolders()
		srv.cmdRegistry.LoadFinished()
		srv.activeWorkers.Go(func() {
			srv.commandReapLoop(runCtx)
		})
	}

	if srv.role == ServerRoleLocal {
		saved := srv.registerSavedConnections(runCtx)

		srv.activeWorkers.Go(func() {
			srv.connMgr.Run(runCtx)
		})
		srv.activeWorkers.Go(func() {
			srv.sessMgr.Run(runCtx)
		})
		srv.activeWorkers.Go(func() {
			srv.connectSavedConnections(runCtx, saved)
		})
		srv.activeWorkers.Go(func() {
			srv.reconcileLoop(runCtx)
		})
	}

	slog.InfoContext(runCtx, "serving", "address", listener.Addr().String())

	srv.activeWorkers.Go(func() {
		err := srv.grpcSrv.Serve(listener)
		if err != nil {
			slog.DebugContext(runCtx, "grpc server serve error", "error", err)
		}
	})

	return nil
}

// commandReapInterval is how often commands that exited are checked for their age.
const commandReapInterval = time.Minute

// commandReapLoop periodically forgets managed commands that exited long ago.
func (srv *Server) commandReapLoop(runCtx context.Context) {
	ticker := time.NewTicker(commandReapInterval)
	defer ticker.Stop()

	for {
		select {
		case <-runCtx.Done():
			return
		case <-ticker.C:
			srv.cmdRegistry.ReapExited()
		}
	}
}

// connectionConfigsSnapshot returns a copy of the configured connections, taken under serverMu,
// which the RPCs that add and change connections hold.
func (srv *Server) connectionConfigsSnapshot() []ConnectionConfig {
	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	snapshot := make([]ConnectionConfig, 0, len(srv.rootConfig.Connections))
	for _, connConfig := range srv.rootConfig.Connections {
		snapshot = append(snapshot, cloneConnectionConfig(connConfig))
	}

	return snapshot
}

// configOf returns the entry of conn in the config, or nil if conn was removed, also if another connection has its name by
// now. Work that is done for a connection after waiting for something must not find the entry by name. Must be called with
// serverMu held, which is also held while a connection is removed together with its entry.
func (srv *Server) configOf(conn *Connection) *ConnectionConfig {
	if current, err := srv.connMgr.LookupConnection(conn.Name()); err != nil || current != conn {
		return nil
	}

	for idx := range srv.rootConfig.Connections {
		if conf := &srv.rootConfig.Connections[idx]; conf.Name == conn.Name() {
			return conf
		}
	}

	return nil
}

// savedConfig returns a copy of what configOf returns, and false if that is nil.
func (srv *Server) savedConfig(conn *Connection) (ConnectionConfig, bool) {
	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	conf := srv.configOf(conn)
	if conf == nil {
		return ConnectionConfig{}, false
	}

	return cloneConnectionConfig(*conf), true
}

// lockName waits until no other request connects or disconnects under the connection name, and then keeps them out until
// the returned func is called. So a connection and its entry in the config are gone before another one gets its name.
func (srv *Server) lockName(ctx context.Context, name string) (func(), error) {
	value, _ := srv.nameLocks.LoadOrStore(name, make(chan struct{}, 1))
	lock, _ := value.(chan struct{})

	select {
	case lock <- struct{}{}:
		return func() { <-lock }, nil
	default:
		fmt.Fprintf(OOBWriterFromContext(ctx), "waiting for an earlier connect or disconnect of %s\n", name)
	}

	select {
	case lock <- struct{}{}:
		return func() { <-lock }, nil
	case <-ctx.Done():
		return nil, errors.Wrap(context.Cause(ctx))
	}
}

// savedConnection is a connection from the config that is registered and not yet connected.
type savedConnection struct {
	conn    *Connection
	destURL *url.URL
}

// registerSavedConnections registers every connection in the config, with the commands it forwards and the
// directories it syncs, so that they all exist before the server takes requests. Sessions would otherwise take a
// forwarded command for a local one. It connects none of them, which is up to connectSavedConnections. It logs and
// skips the ones that are not valid.
func (srv *Server) registerSavedConnections(ctx context.Context) []savedConnection {
	srv.saveCreationIDs()

	connConfigs := srv.connectionConfigsSnapshot()
	saved := make([]savedConnection, 0, len(connConfigs))

	for _, conf := range connConfigs {
		destURL, err := ParseDestination(conf.Destination)
		if err != nil {
			slog.ErrorContext(ctx, "error restoring connection", "name", conf.Name, "error", err)

			continue
		}

		conn, err := srv.connMgr.Register(ctx, conf.Name, destURL, conf.LocalRoot, conf.RemoteRoot, srv.identity, conf.Background)
		if err != nil {
			slog.ErrorContext(ctx, "error restoring connection", "name", conf.Name, "error", err)

			continue
		}

		conn.UpdateForwardCommands(forwardIntentsFromConfig(conf))
		conn.savedSyncs = canonicalizeSyncIntentConfigs(conf.LocalRoot, conf.Synchronizations)

		for _, portSpec := range conf.Ports {
			if _, err := ParsePortSpec(portSpec); err != nil {
				slog.ErrorContext(ctx, "invalid port spec in config, skipping", "name", conf.Name, "spec", portSpec, "error", err)
			}
		}

		saved = append(saved, savedConnection{conn: conn, destURL: destURL})
	}

	return saved
}

// connectSavedConnections connects the registered connections in parallel (no limit) and applies their config.
// The reconcile loop does the latter for the ones that only connect later.
func (srv *Server) connectSavedConnections(runCtx context.Context, saved []savedConnection) {
	var connecting sync.WaitGroup
	defer connecting.Wait()

	for _, restoring := range saved {
		connecting.Go(func() {
			name := restoring.conn.Name()

			if err := srv.connMgr.Connect(runCtx, restoring.conn, restoring.destURL, srv.identity); err != nil {
				if !IsCanceledError(err) {
					slog.ErrorContext(runCtx, "error restoring connection", "name", name, "error", err)
				}

				return
			}

			// The config can have changed while connecting.
			if conf, ok := srv.savedConfig(restoring.conn); ok {
				srv.applyConnectionSpec(runCtx, restoring.conn, conf)
			}

			slog.DebugContext(runCtx, "restored connection", "name", name)
		})
	}
}

// reconcileInterval is how often the server reconciles desired connection state
// (from config) against the live state on each connection.
const reconcileInterval = time.Second

// reconcileWait is how long a host that does not answer holds up the others.
const reconcileWait = 5 * time.Second

// orphanReapInterval is how often we scan for sync sessions to terminate.
// Slow because orphans only appear when a user removes an intent from config,
// and each reap walks the full session list under a lock.
const orphanReapInterval = 30 * time.Second

// reconcileLoop periodically re-establishes per-connection state (sync intents,
// forward commands, port forwards) that's declared in the config but not active
// on a Connected connection. This makes restoration resilient to: (a) initial
// Restore failing because the network isn't ready yet at user-login, and
// (b) the daemon reconnecting after a transport drop.
func (srv *Server) reconcileLoop(runCtx context.Context) {
	ticker := time.NewTicker(reconcileInterval)
	defer ticker.Stop()

	for {
		select {
		case <-runCtx.Done():
			return
		case <-ticker.C:
		}

		srv.reconcileConnections(runCtx)
	}
}

// reconcileConnections walks the configured connections and ensures each one's
// desired state is applied to its connection (when Connected). Errors are
// logged and the next tick will retry. It waits for up to reconcileWait, and
// skips connections that an earlier call still works on.
func (srv *Server) reconcileConnections(ctx context.Context) {
	pending := srv.connectionConfigsSnapshot()

	anyConnected := false

	var working sync.WaitGroup

	for _, saved := range pending {
		if ctx.Err() != nil {
			return
		}

		conn, err := srv.connMgr.LookupConnection(saved.Name)
		if err != nil {
			continue
		}

		state, _ := conn.State()
		if state != ConnectionStateConnected {
			continue
		}

		anyConnected = true

		if !conn.reconciling.CompareAndSwap(false, true) {
			continue
		}

		working.Add(1)

		srv.activeWorkers.Go(func() {
			defer working.Done()
			defer conn.reconciling.Store(false)

			// Another connection can have got the name since the snapshot.
			if conf, ok := srv.savedConfig(conn); ok {
				srv.applyConnectionSpec(ctx, conn, conf)
			}
		})
	}

	done := make(chan struct{})

	go func() {
		working.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(reconcileWait):
	}

	// Reap orphan sync sessions. Gated on at least one Connected connection
	// so we don't terminate everything during the startup window where no
	// connection has come up yet.
	if anyConnected && time.Since(srv.lastOrphanReap) >= orphanReapInterval {
		srv.reapOrphanSyncs(ctx)
		removeOldReplacedFiles(srv.replacedFilesDir)
		srv.lastOrphanReap = time.Now()
	}
}

// applyConnectionSpec ensures the live state of conn matches the desired state
// expressed by conf. New connection-level features (env vars, watches, etc.)
// should add a step here rather than wiring themselves into both the startup
// restore path and the reconcile loop. Each step must itself be idempotent.
//
// Callers are responsible for ensuring conn is in a state where remote calls
// are safe (typically ConnectionStateConnected).
func (srv *Server) applyConnectionSpec(ctx context.Context, conn *Connection, conf ConnectionConfig) {
	srv.saveReplacedContainer(conn, conf)
	srv.reconcileForwardCommands(ctx, conn, conf)
	srv.reconcileEnvForward(ctx, conn, conf)
	srv.reconcileSyncs(ctx, conn, conf)
	srv.reconcilePortForwards(ctx, conn, conf)
	srv.reconcileAgentForward(conn, conf)

	// A disconnect meanwhile can have ended the forwards before they were started here.
	if conn.closing.Err() != nil {
		srv.serverMu.Lock()
		srv.endForwards(conn, conf)
		srv.serverMu.Unlock()
	}
}

// endForwards ends the SSH agent and port forwards of a connection that is removed, since other connections can go on using
// its remote daemon. It keeps the ports that those have in their config. Must be called with serverMu held.
func (srv *Server) endForwards(conn *Connection, conf ConnectionConfig) {
	daemon := conn.lockedDaemon()
	daemon.stopAgentForward(conn.Name())

	var kept []PortForwardSpec

	for _, other := range srv.rootConfig.Connections {
		if otherConn, err := srv.connMgr.LookupConnection(other.Name); err == nil && otherConn.lockedDaemon() == daemon {
			for _, port := range other.Ports {
				if spec, err := ParsePortSpec(port); err == nil {
					kept = append(kept, spec)
				}
			}
		}
	}

	for _, port := range conf.Ports {
		// Another connection can have the remote port on another local port.
		if spec, err := ParsePortSpec(port); err == nil && !slices.Contains(kept, spec) && daemon.hasExplicitPortForward(spec) {
			daemon.RemoveExplicitPortForward(spec)
		}
	}
}

// saveCreationIDs saves a creation ID for each docker connection that has none, for the containers it makes from now on.
func (srv *Server) saveCreationIDs() {
	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	changed := false

	for idx := range srv.rootConfig.Connections {
		conf := &srv.rootConfig.Connections[idx]

		if destination, err := withCreationID(conf.Destination); err == nil && destination != conf.Destination {
			conf.Destination = destination
			changed = true
		}
	}

	if changed {
		srv.persistConfig()
	}
}

// saveReplacedContainer saves the destination of a docker connection whose container was gone, so that graft made
// another one. The saved ID would otherwise stay that of the container that is gone.
func (srv *Server) saveReplacedContainer(conn *Connection, conf ConnectionConfig) {
	destination := conn.lockedDaemon().Destination()
	if !strings.HasPrefix(conf.Destination, dockerSchemeName+"://") || destination == conf.Destination {
		return
	}

	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	for idx := range srv.rootConfig.Connections {
		if saved := &srv.rootConfig.Connections[idx]; saved.Name == conf.Name && saved.Destination == conf.Destination {
			saved.Destination = destination

			srv.persistConfig()
		}
	}
}

// contextUntilStopped returns ctx, which also ends when the server stops.
func (srv *Server) contextUntilStopped(ctx context.Context) (context.Context, func()) {
	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	if srv.runCtx == nil {
		return ctx, func() {}
	}

	return contextUntil(ctx, srv.runCtx)
}

// cloneConnectionConfig returns a copy of conf safe to use after dropping the
// server lock. ConnectionConfig contains slices of value-type elements, so a
// per-slice Clone is a sufficient deep copy.
func cloneConnectionConfig(conf ConnectionConfig) ConnectionConfig {
	conf.Forward = slices.Clone(conf.Forward)
	conf.PrefixForward = slices.Clone(conf.PrefixForward)
	conf.PrefixForwardEverywhere = slices.Clone(conf.PrefixForwardEverywhere)
	conf.Synchronizations = slices.Clone(conf.Synchronizations)
	conf.Ports = slices.Clone(conf.Ports)
	conf.EnvForward = slices.Clone(conf.EnvForward)

	return conf
}

// reapOrphanSyncs terminates graft-owned sync sessions whose name doesn't
// match any intent in config. The only Terminate path; every other lifecycle
// step (network drop, daemon restart, disconnect) pauses instead. A sync that
// is new, or being set up, is not in the config yet and stays.
func (srv *Server) reapOrphanSyncs(ctx context.Context) {
	if srv.synchronizationManager == nil {
		return
	}

	_, states, err := srv.synchronizationManager.List(ctx, &selection.Selection{All: true}, 0)
	if err != nil {
		slog.WarnContext(ctx, "reconcile: error listing sync sessions for orphan reap", "error", err)

		return
	}

	// after the sessions, so that it has all that were saved by then
	expected := expectedSyncSessionNames(srv.connectionConfigsSnapshot())

	for _, state := range states {
		if name := state.GetSession().GetName(); isGraftSyncName(name) && !expected[name] {
			srv.reapOrphanSync(ctx, state.GetSession())
		}
	}
}

func (srv *Server) reapOrphanSync(ctx context.Context, session *synchronization.Session) {
	id, name := session.GetIdentifier(), session.GetName()

	if conn, err := srv.connMgr.LookupConnection(session.GetBeta().GetHost()); err == nil {
		// the next time is soon enough if a sync is being set up
		if !conn.syncMu.TryLock() {
			return
		}
		defer conn.syncMu.Unlock()

		active := ConnectionConfig{Name: conn.Name()}
		for _, intent := range conn.Synchronizations() {
			active.Synchronizations = append(active.Synchronizations, intent.AsConfig())
		}

		if expectedSyncSessionNames([]ConnectionConfig{active})[name] {
			return
		}
	}

	if err := srv.synchronizationManager.Terminate(
		ctx, &selection.Selection{Specifications: []string{id}}, "",
	); err != nil {
		slog.WarnContext(ctx, "reconcile: error terminating orphan sync",
			"session_id", id, "name", name, "error", err)

		return
	}

	slog.InfoContext(ctx, "reconcile: terminated orphan sync", "session_id", id, "name", name)
}

func (srv *Server) reconcileSyncs(ctx context.Context, conn *Connection, conf ConnectionConfig) {
	// Compare canonical spellings against live (canonical) state: a relative
	// config entry like "." resolves against the connection's local root, so
	// it must not look perpetually missing (which would log a spurious
	// "established synchronization" every tick before no-op'ing).
	desired := canonicalizeSyncIntentConfigs(conf.LocalRoot, conf.Synchronizations)

	for _, intent := range computeMissingSyncs(desired, conn.Synchronizations()) {
		shadowed, err := conn.EstablishSynchronization(ctx, intent, srv.synchronizationManager)
		if err != nil {
			slog.WarnContext(ctx, "reconcile: error establishing synchronization",
				"name", conf.Name, "from", intent.FromLocal, "to", intent.ToRemote, "error", err)
			conn.noteFailedSync(intent, err, false)

			continue
		}

		logShadowedSyncIncludes(ctx, conf.Name, intent.FromLocal, shadowed)

		slog.InfoContext(ctx, "reconcile: established synchronization",
			"name", conf.Name, "from", intent.FromLocal, "to", intent.ToRemote)
	}
}

// logShadowedSyncIncludes logs any syncInclude patterns that will not take
// effect. Config-driven establishment (restore/reconcile) has no client to
// return to, so the warning goes to the daemon log; the CLI path surfaces the
// same warnings directly to the user via the RPC response.
func logShadowedSyncIncludes(ctx context.Context, connName, fromLocal string, shadowed []string) {
	for _, pattern := range shadowed {
		slog.WarnContext(ctx, "syncInclude pattern is shadowed by a directory-level ignore and will not sync; "+
			"ignore the directory's contents (e.g. \"dir/**\") instead of the directory itself",
			"name", connName, "from", fromLocal, "pattern", pattern)
	}
}

func forwardIntentsFromConfig(conf ConnectionConfig) []ForwardCommandIntent {
	intents := make([]ForwardCommandIntent, 0, len(conf.Forward)+len(conf.PrefixForward))
	for _, name := range conf.Forward {
		intents = append(intents, ForwardCommandIntent{Name: name, Prefix: false})
	}

	for _, name := range conf.PrefixForward {
		intents = append(intents, ForwardCommandIntent{
			Name: name, Prefix: true, Everywhere: slices.Contains(conf.PrefixForwardEverywhere, name),
		})
	}

	return intents
}

func (srv *Server) reconcileForwardCommands(ctx context.Context, conn *Connection, conf ConnectionConfig) {
	missing := computeMissingForwardCommands(forwardIntentsFromConfig(conf), conn.ForwardIntents())
	if len(missing) == 0 {
		return
	}

	conn.UpdateForwardCommands(missing)
	slog.InfoContext(ctx, "reconcile: added forward commands", "name", conf.Name, "count", len(missing))
}

func (srv *Server) reconcileEnvForward(ctx context.Context, conn *Connection, conf ConnectionConfig) {
	missing := computeMissingEnvForward(conf.EnvForward, conn.EnvForwardNames())
	if len(missing) == 0 {
		return
	}

	conn.UpdateEnvForward(missing)
	slog.InfoContext(ctx, "reconcile: added env forward names", "name", conf.Name, "count", len(missing))
}

// reconcileAgentForward starts or stops SSH agent forwarding for conn based
// on conf.ForwardAgent. Both directions are idempotent (see
// remoteDaemon.startAgentForward/stopAgentForward) and keyed by conn's name,
// so connections sharing a remote daemon (same host+identity) can have
// independent settings without fighting over shared state. Safe to call
// every tick.
func (srv *Server) reconcileAgentForward(conn *Connection, conf ConnectionConfig) {
	daemon := conn.lockedDaemon()

	if conf.ForwardAgent {
		daemon.startAgentForward(conn.Name())
	} else {
		daemon.stopAgentForward(conn.Name())
	}
}

func (srv *Server) reconcilePortForwards(ctx context.Context, conn *Connection, conf ConnectionConfig) {
	if len(conf.Ports) == 0 {
		return
	}

	daemon := conn.lockedDaemon()

	for _, portSpec := range conf.Ports {
		parsed, parseErr := ParsePortSpec(portSpec)
		if parseErr != nil {
			continue
		}

		// AddExplicitPortForward is idempotent (no-op when the spec is already
		// recorded as explicit), so it's safe to call every tick.
		if err := daemon.AddExplicitPortForward(ctx, parsed); errors.Is(err, errPortForwardedElsewhere) {
			slog.DebugContext(ctx, "reconcile: port forward is ignored", "name", conf.Name, "spec", portSpec, "error", err)
		} else if err != nil {
			slog.WarnContext(ctx, "reconcile: error establishing port forward",
				"name", conf.Name, "spec", portSpec, "error", err)
		}
	}
}

// computeMissingSyncs returns the desired sync intents that are not already
// represented in active by an exact (FromLocal, ToRemote) match.
func computeMissingSyncs(desired []SynchronizationIntentConfig, active []SynchronizationIntent) []SynchronizationIntent {
	if len(desired) == 0 {
		return nil
	}

	activeByLocal := make(map[string]SynchronizationIntent, len(active))
	for _, a := range active {
		activeByLocal[a.FromLocal] = a
	}

	missing := make([]SynchronizationIntent, 0, len(desired))

	for _, d := range desired {
		intent := SynchronizationIntentFromConfig(d)
		if existing, ok := activeByLocal[intent.FromLocal]; ok &&
			existing.ToRemote == intent.ToRemote && existing.SyncGit == intent.SyncGit &&
			syncModesCompatible(existing.DefaultFileMode, existing.DefaultDirectoryMode,
				intent.DefaultFileMode, intent.DefaultDirectoryMode) &&
			syncIncludesCompatible(existing.SyncInclude, intent.SyncInclude) {
			continue
		}

		missing = append(missing, intent)
	}

	return missing
}

// expectedSyncSessionNames returns the session names implied by the given
// configs: one per synchronization, plus a .git replica name for each
// synchronization that enables SyncGit. The orphan reaper terminates any
// graft-owned session not in this set. Config intents are canonicalized
// first: sessions are created under canonical (absolute) names, so a relative
// config entry must name its session the same way or the reaper would
// terminate the live session as an "orphan".
func expectedSyncSessionNames(pending []ConnectionConfig) map[string]bool {
	expected := make(map[string]bool)

	for _, conf := range pending {
		for _, s := range canonicalizeSyncIntentConfigs(conf.LocalRoot, conf.Synchronizations) {
			intent := SynchronizationIntentFromConfig(s)
			expected[syncSessionName(conf.Name, intent)] = true

			if intent.SyncGit {
				expected[syncSessionName(conf.Name, gitReplicaIntent(intent))] = true
			}
		}
	}

	return expected
}

// computeMissingForwardCommands returns the desired forward intents not already
// present in active (matched by exact (Name, Prefix) equality).
func computeMissingForwardCommands(desired, active []ForwardCommandIntent) []ForwardCommandIntent {
	if len(desired) == 0 {
		return nil
	}

	activeSet := make(map[ForwardCommandIntent]struct{}, len(active))
	for _, a := range active {
		activeSet[a] = struct{}{}
	}

	missing := make([]ForwardCommandIntent, 0, len(desired))

	for _, d := range desired {
		if _, ok := activeSet[d]; ok {
			continue
		}

		missing = append(missing, d)
	}

	return missing
}

// computeMissingEnvForward returns the desired env forward names not already
// present in active (matched by exact string equality).
func computeMissingEnvForward(desired, active []string) []string {
	if len(desired) == 0 {
		return nil
	}

	activeSet := make(map[string]struct{}, len(active))
	for _, a := range active {
		activeSet[a] = struct{}{}
	}

	missing := make([]string, 0, len(desired))

	for _, d := range desired {
		if _, ok := activeSet[d]; ok {
			continue
		}

		missing = append(missing, d)
	}

	return missing
}

// saveNewConnection adds a connection to the config and persists it. Connecting again under the same name keeps
// what is saved. It returns whether the connection is new. Must be called with serverMu held.
func (srv *Server) saveNewConnection(conf ConnectionConfig) bool {
	isSaved := func(saved ConnectionConfig) bool { return saved.Name == conf.Name }

	added := !slices.ContainsFunc(srv.rootConfig.Connections, isSaved)
	if added {
		srv.rootConfig.Connections = append(srv.rootConfig.Connections, conf)
	}

	srv.persistConfig()

	return added
}

// configUnsavedMessage starts the error of a request that did what it should, but whose change could not be saved.
const configUnsavedMessage = "this lasts only until the graft daemon restarts, as the config can not be saved"

// persistConfig saves the config, unless the server has no path for it. An error is logged and kept in configUnsaved. Must
// be called with serverMu held.
func (srv *Server) persistConfig() {
	srv.configUnsaved = nil

	if srv.rootConfigPath == "" {
		return
	}

	if err := srv.rootConfig.Persist(srv.rootConfigPath); err != nil {
		slog.Error("error persisting config", "error", err)

		srv.configUnsaved = errors.WrapPrefix(err, configUnsavedMessage)
	}
}

// saveConfig is persistConfig for a request, which fails if the config can not be saved.
func (srv *Server) saveConfig() error {
	srv.persistConfig()

	return srv.configUnsaved
}

// UpdateForwardCommands updates the commands to forward for the connection associated with the destination label and
// then persists them; if an error happens updating, the config is not persisted.
func (srv *Server) UpdateForwardCommands(commands []ForwardCommandIntent, toDestination string) error {
	for _, cmd := range commands {
		if err := checkNoPortSpec(cmd.Name); err != nil {
			return err
		}
	}

	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	conn, err := srv.connMgr.Connection(toDestination)
	if err != nil {
		return err
	}

	if err := srv.connMgr.UpdateForwardCommands(conn.Name(), commands); err != nil {
		return err
	}

	for idx, connConfig := range srv.rootConfig.Connections {
		if connConfig.Name == conn.Name() {
			for _, cmd := range commands {
				if cmd.Prefix {
					connConfig.PrefixForward = appendMissing(connConfig.PrefixForward, cmd.Name)
					if cmd.Everywhere {
						connConfig.PrefixForwardEverywhere = appendMissing(connConfig.PrefixForwardEverywhere, cmd.Name)
					}

					continue
				}

				connConfig.Forward = appendMissing(connConfig.Forward, cmd.Name)
			}

			srv.rootConfig.Connections[idx] = connConfig

			break
		}
	}

	return srv.saveConfig()
}

// RemoveForwardCommands removes the specified commands from the connection associated with the
// destination label and then persists the config.
func (srv *Server) RemoveForwardCommands(commands []string, fromDestination string) error {
	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	conn, err := srv.connMgr.LookupConnection(fromDestination)
	if err != nil {
		return err
	}

	forwarded := make([]string, 0, len(commands))
	for _, intent := range conn.ForwardIntents() {
		forwarded = append(forwarded, intent.Name)
	}

	if err := srv.connMgr.RemoveForwardCommands(conn.Name(), commands); err != nil {
		return err
	}

	isRemoved := func(name string) bool { return slices.Contains(commands, name) }

	for idx, connConfig := range srv.rootConfig.Connections {
		if connConfig.Name == conn.Name() {
			connConfig.Forward = slices.DeleteFunc(connConfig.Forward, isRemoved)
			connConfig.PrefixForward = slices.DeleteFunc(connConfig.PrefixForward, isRemoved)
			connConfig.PrefixForwardEverywhere = slices.DeleteFunc(connConfig.PrefixForwardEverywhere, isRemoved)
			srv.rootConfig.Connections[idx] = connConfig

			break
		}
	}

	if err := srv.saveConfig(); err != nil {
		return err
	}

	return checkForwarded(conn.Name(), commands, forwarded)
}

// checkForwarded returns an error that names those of names that a connection did not forward.
func checkForwarded(connName string, names, forwarded []string) error {
	missing := slices.DeleteFunc(slices.Clone(names), func(name string) bool { return slices.Contains(forwarded, name) })
	if len(missing) != 0 {
		return errors.Errorf("%s does not forward %s", connName, strings.Join(missing, ", "))
	}

	return nil
}

// UpdateEnvForward adds the given env var names/patterns to be forwarded for the connection associated
// with the destination label and then persists them; if an error happens updating, the config is not persisted.
func (srv *Server) UpdateEnvForward(names []string, toDestination string) error {
	if err := validateEnvForwardNames(names); err != nil {
		return err
	}

	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	conn, err := srv.connMgr.Connection(toDestination)
	if err != nil {
		return err
	}

	if err := srv.connMgr.UpdateEnvForward(conn.Name(), names); err != nil {
		return err
	}

	for idx, connConfig := range srv.rootConfig.Connections {
		if connConfig.Name == conn.Name() {
			connConfig.EnvForward = appendMissing(connConfig.EnvForward, names...)
			srv.rootConfig.Connections[idx] = connConfig

			break
		}
	}

	return srv.saveConfig()
}

var errEnvForwardTooBroad = errors.NewBare("env forward pattern is too broad")

// validateEnvForwardNames rejects values, malformed glob patterns, and patterns such as "*",
// which would forward the entire environment (PATH, HOME, etc. included) and
// defeat the explicit-allowlist design this feature relies on (see the
// "Security:" comment near __INLINE_VARS in local_client_commands.go).
func validateEnvForwardNames(names []string) error {
	for _, name := range names {
		if key, _, hasValue := strings.Cut(name, "="); hasValue {
			return errors.Errorf("only the name of a variable is saved, so leave out the value of %q", key)
		}

		if strings.Trim(name, "*?") == "" {
			return errors.WrapSuffix(errEnvForwardTooBroad, name)
		}

		if _, err := path.Match(name, ""); err != nil {
			return errors.WrapPrefix(err, "invalid env forward pattern "+name)
		}
	}

	return nil
}

// RemoveEnvForward removes the specified env var names/patterns from the connection associated with the
// destination label and then persists the config.
func (srv *Server) RemoveEnvForward(names []string, fromDestination string) error {
	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	conn, err := srv.connMgr.Connection(fromDestination)
	if err != nil {
		return err
	}

	forwarded := conn.EnvForwardNames()

	if err := srv.connMgr.RemoveEnvForward(conn.Name(), names); err != nil {
		return err
	}

	toRemove := make(map[string]struct{}, len(names))
	for _, name := range names {
		toRemove[name] = struct{}{}
	}

	for idx, connConfig := range srv.rootConfig.Connections {
		if connConfig.Name == conn.Name() {
			connConfig.EnvForward = slices.DeleteFunc(connConfig.EnvForward, func(name string) bool {
				_, remove := toRemove[name]

				return remove
			})
			srv.rootConfig.Connections[idx] = connConfig

			break
		}
	}

	if err := srv.saveConfig(); err != nil {
		return err
	}

	return checkForwarded(conn.Name(), names, forwarded)
}

// SetForwardAgent enables or disables automatic SSH agent forwarding for the connection associated
// with the destination label and then persists the config. The change takes effect on the next
// reconcile tick (see reconcileAgentForward).
func (srv *Server) SetForwardAgent(enabled bool, toDestination string) error {
	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	conn, err := srv.connMgr.Connection(toDestination)
	if err != nil {
		return err
	}

	for idx, connConfig := range srv.rootConfig.Connections {
		if connConfig.Name == conn.Name() {
			connConfig.ForwardAgent = enabled
			srv.rootConfig.Connections[idx] = connConfig

			break
		}
	}

	return srv.saveConfig()
}

// UpdateSynchronization saves the synchronization of fromLocal, as conn resolved it, and then persists the config. It can
// have ended again because the connection has a new host, and reconcile then sets it up from the config. Other
// synchronizations in the config stay, whether or not they are active yet.
func (srv *Server) UpdateSynchronization(conn *Connection, fromLocal string) error {
	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	conf := srv.configOf(conn)
	if conf == nil {
		return errors.WrapSuffix(errConnectionNotFound, conn.Name())
	}

	intent, ok := conn.syncOf(fromLocal)
	if !ok {
		return errors.Wrap(errConnectionClosedDuringSync)
	}

	isSaved := func(saved SynchronizationIntentConfig) bool {
		return canonicalFromLocal(conf.LocalRoot, saved.FromLocal) == fromLocal
	}
	conf.Synchronizations = append(slices.DeleteFunc(conf.Synchronizations, isSaved), intent)

	conf.RemoteRoot = cmp.Or(conf.RemoteRoot, conn.RemoteRoot())

	return srv.saveConfig()
}

// Close shuts down each service and removes the daemon's socket and PID file. Another daemon can start as soon as the
// socket is gone, and then keeps its own.
func (srv *Server) Close() {
	srv.serverMu.Lock()

	if srv.closed {
		srv.serverMu.Unlock()

		return
	}

	srv.closed = true
	started := srv.runCtx != nil
	srv.serverMu.Unlock()

	if !started {
		return
	}

	defer removePIDFile(srv.pidPath, os.Getpid())

	// Close connections before Shutdown. Shutdown halts the controllers,
	// after which Pause fails with "controller disabled" and never flips the
	// paused flag the next startup needs.
	if srv.connMgr != nil {
		srv.connMgr.Close()
	}

	srv.synchronizationManager.Shutdown()

	if srv.sessMgr != nil {
		srv.sessMgr.Close()
	}

	// Terminate managed commands before stopping gRPC so attached streams can
	// still observe exit statuses. With no daemon to drain or re-attach them,
	// surviving commands would only be orphans. Held commands keep running in
	// their holders for the next daemon.
	if srv.cmdRegistry != nil {
		srv.cmdRegistry.CloseAll()
	}

	srv.grpcSrv.Stop()
	srv.activeWorkers.Wait()
	slog.Info("cleanly shutdown")
}

// A ServerRole identifies a server as either a local or remote daemon.
type ServerRole int

const (
	// ServerRoleLocal is for a local daemon where a client lives.
	ServerRoleLocal ServerRole = iota
	// ServerRoleRemote is for a remote daemon where a server lives that accepts
	// commands/file synchronization.
	ServerRoleRemote
)

var errUnknownServerRole = errors.NewBare("unknown server role")

func (r ServerRole) String() string {
	switch r {
	case ServerRoleLocal:
		return "local"
	case ServerRoleRemote:
		return "remote"
	default:
		return "<unknown>"
	}
}

// RestartRequested returns whether or not the server has been asked to restart.
func (srv *Server) RestartRequested() bool {
	return srv.restartRequested.Load()
}
