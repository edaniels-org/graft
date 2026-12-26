package graft

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mutagen-io/mutagen/pkg/synchronization"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// The ConnectionManager is responsible for the lifetime of [Connection]s. Once a connection is running,
// the manager doesn't do very much other than fetching connections and forwarding methods to them in
// a guarded fashion (when they are in the right state).
type ConnectionManager struct {
	logLevel slog.Level
	//nolint:containedctx // self-owned
	runCtx              context.Context
	connections         map[string]*Connection
	daemons             map[string]*remoteDaemon   // keyed by "host::identity"
	removals            map[string]<-chan struct{} // by connection name, see waitForEarlierRemoval
	runCtxCancel        func()
	schemes             map[string]ConnectorFactory
	connectionRootsPath string // global file mapping local roots to connection names
	connMgrMu           sync.Mutex

	// syncManager has the sync sessions of all connections. It is nil if there can be none.
	syncManager *synchronization.Manager

	// published is a copy of connections republished on every mutation, for
	// lookups that must not take connMgrMu (see lookupConnectionLockFree).
	published atomic.Pointer[map[string]*Connection]
}

// NewConnectionManager returns a non-started ConnectionManager.
func NewConnectionManager(logLevel slog.Level) *ConnectionManager {
	runCtx, runCtxCancel := context.WithCancel(context.Background())

	var rootsPath string
	if sessRoot, err := SessionsRoot(); err == nil {
		rootsPath = filepath.Join(filepath.Dir(sessRoot), connectionRootsFileName)
	}

	return &ConnectionManager{
		logLevel:            logLevel,
		connections:         map[string]*Connection{},
		daemons:             map[string]*remoteDaemon{},
		removals:            map[string]<-chan struct{}{},
		schemes:             map[string]ConnectorFactory{},
		connectionRootsPath: rootsPath,
		runCtx:              runCtx,
		runCtxCancel:        runCtxCancel,
	}
}

// RegisterConnectorFactory associates a scheme key to the [ConnectorFactory] factory.
func (mgr *ConnectionManager) RegisterConnectorFactory(key string, scheme ConnectorFactory) {
	slog.DebugContext(context.Background(), "registering connector factory", "scheme", key)
	mgr.connMgrMu.Lock()
	mgr.schemes[key] = scheme
	mgr.connMgrMu.Unlock()
}

const connectionRootsFileName = "connection_roots"

var (
	errConflictingDestinationSameName = errors.NewBare("a different destination exists under the same name")
	errSSHSettingsDiffer              = errors.NewBare("the connection uses other ssh settings")
	errSharedSettingsDiffer           = errors.NewBare("connections that share an SSH connection need different ssh settings")
)

// checkSameDestination returns errConflictingDestinationSameName if conn does not go to destURL, and
// errSSHSettingsDiffer if only the ssh settings are not the ones of destURL. A connection that was made for the same
// ssh destination passes even if the ssh config changed since, see unusedSettingsNote.
func (mgr *ConnectionManager) checkSameDestination(
	ctx context.Context, conn *Connection, scheme ConnectorFactory, destURL *url.URL, identity string,
) error {
	_, resolves := scheme.(destinationResolver)

	if resolves && mgr.requestedDestination(conn) == destURL.String() {
		return nil
	}

	if requested, err := ParseDestination(mgr.requestedDestination(conn)); err == nil && sameContainer(requested, destURL) {
		return nil
	}

	key, err := resolvedKey(ctx, scheme, destURL, identity)
	if err != nil {
		return err
	}

	mgr.connMgrMu.Lock()
	defer mgr.connMgrMu.Unlock()

	// A connection that has yet to resolve its destination has a daemon under the requested one.
	daemon := conn.lockedDaemon()
	if daemon.keyInUse() == key || daemon.mapKey == requestedKey(scheme, destURL, identity) {
		return nil
	}

	if resolves && keyWithoutSettings(daemon.keyInUse()) == keyWithoutSettings(key) {
		return errors.WrapSuffix(errSSHSettingsDiffer, fmt.Sprintf(
			"'%s' was made for %s, which reaches the same host with other settings than %s. To replace it, which "+
				"forgets its forwards and syncs, run: graft disconnect %s, and then connect again",
			conn.Name(), conn.requested, destURL, quoteForShell(conn.Name())))
	}

	return errors.WrapSuffix(
		errConflictingDestinationSameName,
		fmt.Sprintf("other_destination='%s',name='%s'", daemon.SafeDestination(), conn.Name()))
}

// requestedDestination returns the destination that conn was made for, as the user wrote it.
func (mgr *ConnectionManager) requestedDestination(conn *Connection) string {
	mgr.connMgrMu.Lock()
	defer mgr.connMgrMu.Unlock()

	return conn.requested
}

// unsharedMark follows the [resolvedKey] in the map key of a daemon that is not the first with that resolvedKey.
const unsharedMark = "::unshared::"

// keyInUse returns the key that the daemon last tried to connect with, or if it has not, the one it is shared under.
// Must be called with connMgrMu held.
func (d *remoteDaemon) keyInUse() string {
	key, _, _ := strings.Cut(d.mapKey, unsharedMark)

	return key
}

// agreeOnSettings makes the connector of d connect with the settings that the ssh config gives now to every connection
// that shares d, and re-keys d to them, so that only connections with these settings can come to share it. It returns
// errSharedSettingsDiffer if the connections need different settings, and errDaemonConnectionClosed if there are none.
func (mgr *ConnectionManager) agreeOnSettings(ctx context.Context, d *remoteDaemon, scheme ConnectorFactory) error {
	connector, ok := d.connector.(sharedConnector)
	if !ok {
		return nil
	}

	mgr.connMgrMu.Lock()
	defer mgr.connMgrMu.Unlock()

	keys := map[string]string{} // by requested destination

	for {
		requested := mgr.requestedDestinations(d)
		if len(requested) == 0 || mgr.daemons[d.mapKey] != d {
			return errors.Wrap(errDaemonConnectionClosed)
		}

		// Looking a destination up runs ssh, during which another connection can come to share d.
		unknown := slices.IndexFunc(requested, func(destination string) bool { return keys[destination] == "" })
		if unknown >= 0 {
			mgr.connMgrMu.Unlock()

			destURL, err := url.Parse(requested[unknown])
			if err == nil {
				keys[requested[unknown]], err = resolvedKey(ctx, scheme, destURL, d.connector.Identity())
			}

			mgr.connMgrMu.Lock()

			if err != nil {
				return errors.Wrap(err)
			}

			continue
		}

		if !slices.Contains(requested, d.connectAs) {
			d.connectAs = requested[0]
		}

		agreedKey := keys[d.connectAs]

		if slices.ContainsFunc(requested, func(destination string) bool { return keys[destination] != agreedKey }) {
			changed := slices.DeleteFunc(slices.Clone(requested), func(destination string) bool {
				return keys[destination] == d.keyInUse()
			})

			return errors.WrapSuffix(errSharedSettingsDiffer, fmt.Sprintf(
				"%s share one, and the ssh config changed for %s. To connect each with its own settings, "+
					"run: graft daemon restart, and connect again if the connection was new",
				strings.Join(requested, " and "), strings.Join(changed, " and ")))
		}

		if d.keyInUse() != agreedKey {
			delete(mgr.daemons, d.mapKey)

			d.mapKey = agreedKey
			if _, taken := mgr.daemons[agreedKey]; taken {
				d.mapKey += fmt.Sprintf("%s%p", unsharedMark, d)
			}

			mgr.daemons[d.mapKey] = d
		}

		return errors.Wrap(connector.ConnectAs(d.connectAs, agreedKey))
	}
}

// discardSyncHistories terminates the sync sessions of the connections that use d, whose host is new. Their history is
// about the files of another machine or of a container that is gone, and mutagen would delete the local copies of all
// that the new one lacks. The syncs then start anew, and local files win.
func (mgr *ConnectionManager) discardSyncHistories(ctx context.Context, d *remoteDaemon) error {
	if mgr.syncManager == nil {
		return nil
	}

	mgr.connMgrMu.Lock()

	var uses []*Connection

	for _, conn := range mgr.connections {
		if conn.lockedDaemon() == d {
			uses = append(uses, conn)
		}
	}

	mgr.connMgrMu.Unlock()

	for _, conn := range uses {
		if err := conn.discardSyncHistory(ctx, mgr.syncManager); err != nil {
			return err
		}
	}

	return nil
}

// requestedDestinations returns the different destinations of the connections that share d, as the user wrote them, in
// alphabetical order. Must be called with connMgrMu held.
func (mgr *ConnectionManager) requestedDestinations(d *remoteDaemon) []string {
	var requested []string

	for _, conn := range mgr.connections {
		if conn.lockedDaemon() == d {
			requested = append(requested, conn.requested)
		}
	}

	slices.Sort(requested)

	return slices.Compact(requested)
}

// unusedSettingsNote returns a note for the user if the ssh config gives the destination of conn other settings, which
// decide how it is reached or trusted, than the connection uses. Otherwise, or if that is not known, it returns "".
func (mgr *ConnectionManager) unusedSettingsNote(ctx context.Context, conn *Connection, destination, identity string) string {
	destURL, err := url.Parse(destination)
	if err != nil {
		return ""
	}

	scheme, err := mgr.scheme(destURL)
	if err != nil {
		return ""
	}

	key, err := resolvedKey(ctx, scheme, destURL, identity)
	if err != nil {
		return ""
	}

	mgr.connMgrMu.Lock()
	defer mgr.connMgrMu.Unlock()

	if conn.lockedDaemon().keyInUse() == key {
		return ""
	}

	return fmt.Sprintf("the ssh config for %s changed since '%s' connected, and applies when it reconnects. "+
		"To reconnect all connections now, run: graft daemon restart", destURL.Host, conn.Name())
}

var errOverlappingLocalRoot = errors.NewBare("local root overlaps with existing connection")

// createConnection creates a new connection backed by the given daemon and registers it.
// It returns an error if a non-background connection's local root overlaps with an
// existing non-background connection's local root.
func (mgr *ConnectionManager) createConnection(
	name, localRoot, remoteRoot string, daemon *remoteDaemon, background bool,
) (*Connection, error) {
	mgr.connMgrMu.Lock()
	defer mgr.connMgrMu.Unlock()

	return mgr.createConnectionLocked(name, "", localRoot, remoteRoot, daemon, background)
}

// createConnectionLocked is createConnection for callers that hold connMgrMu and know the destination that the user
// requested.
func (mgr *ConnectionManager) createConnectionLocked(
	name, requested, localRoot, remoteRoot string, daemon *remoteDaemon, background bool,
) (*Connection, error) {
	if !background && localRoot != "" {
		if err := mgr.checkOverlappingRoots(localRoot); err != nil {
			return nil, err
		}
	}

	conn := newConnection(daemon, name, localRoot, remoteRoot, background)
	conn.requested = requested
	mgr.connections[name] = conn
	mgr.publishConnectionsLocked()
	mgr.updateDaemonRemoteRoots(daemon)
	mgr.writeConnectionRootsFile()

	return conn, nil
}

// checkOverlappingRoots checks whether localRoot overlaps with any existing non-background
// connection's local root. Must be called with connMgrMu held.
func (mgr *ConnectionManager) checkOverlappingRoots(localRoot string) error {
	newRoot := strings.ToLower(localRoot)

	for _, conn := range mgr.connections {
		if conn.background || conn.localRoot == "" {
			continue
		}

		existingRoot := strings.ToLower(conn.localRoot)

		if _, ok := hasPathPrefix(newRoot, existingRoot); ok {
			return errors.WrapSuffix(errOverlappingLocalRoot,
				fmt.Sprintf("'%s' overlaps with connection '%s' (%s)", localRoot, conn.name, conn.localRoot))
		}

		if _, ok := hasPathPrefix(existingRoot, newRoot); ok {
			return errors.WrapSuffix(errOverlappingLocalRoot,
				fmt.Sprintf("'%s' overlaps with connection '%s' (%s)", localRoot, conn.name, conn.localRoot))
		}
	}

	return nil
}

// reassignDaemon re-keys a daemon once its destination is known (e.g. SSH config resolution
// may change the host). If another daemon already exists at the new key, the
// caller's daemon is superseded: d.supersededBy is set and the existing daemon is
// returned. Ref counts are NOT adjusted here; each caller must follow the returned
// daemon itself (see followReassign). Must be called with connMgrMu held.
func (mgr *ConnectionManager) reassignDaemon(d *remoteDaemon, newKey string) *remoteDaemon {
	if d.supersededBy != nil {
		return d.supersededBy
	}

	// Already keyed correctly, or no longer in use because its last connection was removed.
	if d.mapKey == newKey || mgr.daemons[d.mapKey] != d {
		return d
	}

	// Check if another daemon already exists at the resolved key.
	if existing, ok := mgr.daemons[newKey]; ok {
		// Supersede: remove the duplicate daemon from the map.
		delete(mgr.daemons, d.mapKey)
		d.supersededBy = existing

		// Close the duplicate daemon's transport. It was never used to
		// install a remote daemon, so Close is sufficient.
		go func() {
			if err := d.connector.Close(); err != nil {
				slog.Error("error closing duplicate connector during daemon supersede", "error", err)
			}
		}()

		return existing
	}

	delete(mgr.daemons, d.mapKey)
	d.mapKey = newKey
	mgr.daemons[newKey] = d

	return d
}

// requestedKey returns the daemon key of a destination that has not been resolved. It never equals the key of a
// resolved destination, since a host name can be an ssh config alias of one host and the real name of another.
func requestedKey(scheme ConnectorFactory, destURL *url.URL, identity string) string {
	if _, ok := scheme.(destinationResolver); ok {
		// Port 22 counts, since the config can give the host another port if the destination has none.
		return "requested::" + destURL.String() + "::" + identity
	}

	return daemonKey(destURL, identity)
}

// resolvedKey returns the daemon key shared by all destinations that reach the same place as destURL with the same
// settings. Sharing a daemon skips connecting, and with it the checks that the settings of destURL ask for.
func resolvedKey(ctx context.Context, scheme ConnectorFactory, destURL *url.URL, identity string) (string, error) {
	resolver, ok := scheme.(destinationResolver)
	if !ok {
		return daemonKey(destURL, identity), nil
	}

	resolved, settings, err := resolver.ResolveDestination(ctx, destURL)
	if err != nil {
		return "", errors.WrapPrefix(err, "error resolving destination")
	}

	return daemonKey(resolved, identity) + "::" + settings, nil
}

// keyWithoutSettings returns the part of a resolvedKey that says which place it is for.
func keyWithoutSettings(key string) string {
	return key[:max(strings.LastIndex(key, "::"), 0)]
}

// getOrCreateDaemon returns the shared remoteDaemon for the given key,
// creating one that connects to destURL if it doesn't exist.
func (mgr *ConnectionManager) getOrCreateDaemon(
	ctx context.Context,
	key string,
	destURL *url.URL,
	identity string,
	scheme ConnectorFactory,
	logLevel slog.Level,
) (*remoteDaemon, error) {
	mgr.connMgrMu.Lock()

	if d, ok := mgr.daemons[key]; ok {
		d.refCount++

		mgr.connMgrMu.Unlock()

		return d, nil
	}

	mgr.connMgrMu.Unlock()

	connector, err := scheme.CreateConnector(ctx, destURL, identity)
	if err != nil {
		return nil, errors.Wrap(err)
	}

	d := newRemoteDaemon(connector, logLevel)
	d.runCtx = mgr.runCtx
	d.mapKey = key
	d.connectAs = destURL.String()
	d.refCount = 1
	d.beforeConnect = func(ctx context.Context) error { return mgr.agreeOnSettings(ctx, d, scheme) }
	d.afterNewHost = func(ctx context.Context) error { return mgr.discardSyncHistories(ctx, d) }

	mgr.connMgrMu.Lock()

	if existing, ok := mgr.daemons[key]; ok {
		existing.refCount++

		mgr.connMgrMu.Unlock()

		if err := d.Close(); err != nil {
			slog.ErrorContext(ctx, "unlikely: error closing duplicate daemon", "error", err)
		}

		return existing, nil
	}

	mgr.daemons[key] = d
	mgr.connMgrMu.Unlock()

	return d, nil
}

// daemonKey returns a canonical key for a remote daemon based on the destination
// URL and identity. Two connections to the same user@host with the same identity
// share a daemon. The key normalizes away scheme differences and default ports. A container that
// has no ID yet is not shared.
func daemonKey(destURL *url.URL, identity string) string {
	if destURL.Host == "" {
		return destURL.String() + "::" + identity
	}

	user := ""
	if destURL.User != nil {
		user = destURL.User.Username()
	}

	host := destURL.Hostname()
	port := destURL.Port()

	// Strip default SSH port.
	if port == "22" {
		port = ""
	}

	hostPart := host
	if port != "" {
		hostPart = host + ":" + port
	}

	if user != "" {
		hostPart = user + "@" + hostPart
	}

	return hostPart + "::" + identity
}

var errUnknownScheme = errors.NewBare("unknown scheme")

func (mgr *ConnectionManager) scheme(destURL *url.URL) (ConnectorFactory, error) {
	mgr.connMgrMu.Lock()
	defer mgr.connMgrMu.Unlock()

	scheme, ok := mgr.schemes[destURL.Scheme]
	if !ok {
		return nil, errors.WrapSuffix(errUnknownScheme, destURL.Scheme)
	}

	return scheme, nil
}

// updateDaemonRemoteRoots refreshes the remote root directories stored on a daemon
// by scanning all connections that use it, and makes the daemon discover the commands
// of a new one. Must be called with connMgrMu held.
func (mgr *ConnectionManager) updateDaemonRemoteRoots(d *remoteDaemon) {
	var roots []string

	for _, conn := range mgr.connections {
		if conn.lockedDaemon() == d {
			if root := conn.RemoteRoot(); root != "" {
				roots = append(roots, root)
			}
		}
	}

	known := d.remoteRoots.Swap(&roots)
	if known != nil && slices.ContainsFunc(roots, func(root string) bool { return !slices.Contains(*known, root) }) {
		d.restartMonitor()
	}
}

// refreshDaemonRemoteRoots calls updateDaemonRemoteRoots with connMgrMu held.
func (mgr *ConnectionManager) refreshDaemonRemoteRoots(d *remoteDaemon) {
	mgr.connMgrMu.Lock()
	defer mgr.connMgrMu.Unlock()

	mgr.updateDaemonRemoteRoots(d)
}

// Connections returns a snapshot of all connections, safe for concurrent iteration.
func (mgr *ConnectionManager) Connections() map[string]*Connection {
	mgr.connMgrMu.Lock()
	defer mgr.connMgrMu.Unlock()

	snapshot := make(map[string]*Connection, len(mgr.connections))
	maps.Copy(snapshot, mgr.connections)

	return snapshot
}

// Connection returns an existing connection so long as it's in a valid state.
func (mgr *ConnectionManager) Connection(name string) (*Connection, error) {
	return mgr.connection(name, true)
}

// LookupConnection returns an existing connection regardless of its current state.
// Use this when you want to inspect or reconcile state on a connection that may
// be Initializing, Failed, or Reconnecting.
func (mgr *ConnectionManager) LookupConnection(name string) (*Connection, error) {
	return mgr.connection(name, false)
}

// awaitedConnection is Connection, but first waits for a connection that the daemon is making for the first time.
func (mgr *ConnectionManager) awaitedConnection(ctx context.Context, name string) (*Connection, error) {
	if conn, err := mgr.LookupConnection(name); err == nil {
		waitForFirstConnect(ctx, conn)
	}

	return mgr.Connection(name)
}

// firstConnectWait is how long a command waits for a connection that the daemon makes when it starts.
const firstConnectWait = 10 * time.Second

// waitForFirstConnect waits until the first attempt to connect has ended, at most for firstConnectWait. Once a command has
// waited that long, the later ones do not wait for the same attempt.
func waitForFirstConnect(ctx context.Context, conn *Connection) {
	timeout := time.After(firstConnectWait)

	for !conn.lockedDaemon().firstConnectHangs.Load() {
		if state, _ := conn.State(); state != ConnectionStateNew && state != ConnectionStateInitializing {
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-timeout:
			conn.lockedDaemon().firstConnectHangs.Store(true)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// publishConnectionsLocked republishes the lock-free connections snapshot.
// Must be called with connMgrMu held after every change to connections.
func (mgr *ConnectionManager) publishConnectionsLocked() {
	snapshot := maps.Clone(mgr.connections)
	mgr.published.Store(&snapshot)
}

// lookupConnectionLockFree returns an existing connection regardless of its
// state without taking connMgrMu or conn.mu. It exists for callers that run
// while a conn.mu is held (the sync resolver inside mutagen Create/Resume):
// manager paths take connMgrMu then conn.mu, so taking connMgrMu there would
// invert the lock order and deadlock.
func (mgr *ConnectionManager) lookupConnectionLockFree(name string) (*Connection, error) {
	if snapshot := mgr.published.Load(); snapshot != nil {
		if conn, ok := (*snapshot)[name]; ok {
			return conn, nil
		}
	}

	return nil, errors.WrapSuffix(errConnectionNotFound, name)
}

// Register adds a connection to destURL without connecting it, which is up to Connect. It does no I/O on the
// destination or its config, so that at daemon start all saved connections exist before any is up. Unlike
// Initialize it takes a remote root that is not usable. Commands that need the root return the error, so that
// the connection can still be given another one. Sync sessions of the name are paused until the connection resumes them.
func (mgr *ConnectionManager) Register(
	ctx context.Context,
	name string,
	destURL *url.URL,
	localRoot, remoteRoot, identity string,
	background bool,
) (*Connection, error) {
	scheme, err := mgr.scheme(destURL)
	if err != nil {
		return nil, err
	}

	// Mutagen runs the sessions of a killed daemon by itself, and they would sync with whatever host has the name.
	if mgr.syncManager != nil {
		sessions, listErr := syncSessionsOf(ctx, mgr.syncManager, name)
		if listErr != nil {
			return nil, errors.WrapPrefix(listErr, "error looking up earlier syncs")
		}

		for _, session := range sessions {
			if !session.GetPaused() {
				pauseSessionFunc(mgr.syncManager, session.GetIdentifier())()
			}
		}
	}

	daemon, err := mgr.getOrCreateDaemon(ctx, requestedKey(scheme, destURL, identity), destURL, identity, scheme, mgr.logLevel)
	if err != nil {
		return nil, err
	}

	mgr.connMgrMu.Lock()
	conn, err := mgr.createConnectionLocked(name, destURL.String(), localRoot, remoteRoot, daemon, background)
	mgr.connMgrMu.Unlock()

	if err != nil {
		mgr.dropUnusedDaemon(daemon)

		return nil, err
	}

	return conn, nil
}

// Connect connects a registered connection to destURL and starts the daemon there. Connections that reach the
// same place share a daemon, for which the first caller does the work and the others wait. A connection that
// fails to connect stays registered in the Failed state, and Run retries it.
func (mgr *ConnectionManager) Connect(ctx context.Context, conn *Connection, destURL *url.URL, identity string) error {
	ctx, done := contextUntil(ctx, conn.closing)
	defer done()

	scheme, err := mgr.scheme(destURL)
	if err != nil {
		return err
	}

	// On an error the daemon keeps its key, and initializing it below reports the same error.
	if key, keyErr := resolvedKey(ctx, scheme, destURL, identity); keyErr != nil {
		slog.DebugContext(ctx, "connecting to unresolved destination", "name", conn.Name(), "error", keyErr)
	} else {
		// One lock covers both steps, so that agreeOnSettings sees a connection which is about to share a daemon. A
		// daemon with a resolved key keeps it, since it may have connected with it.
		mgr.connMgrMu.Lock()

		if daemon := conn.lockedDaemon(); daemon.mapKey == requestedKey(scheme, destURL, identity) {
			mgr.followReassign(conn, mgr.reassignDaemon(daemon, key))
		}

		mgr.connMgrMu.Unlock()
	}

	daemon := conn.lockedDaemon()

	// A shared daemon can be down by now, and what made its first attempt fail can be fixed, such as a host key that the
	// user has approved.
	initialize := daemon.Initialize
	if daemon.initialized() {
		initialize = func(ctx context.Context, _ func() error) error { return daemon.retry(ctx) }
	}

	initErr := initialize(ctx, func() error {
		if _, ok := scheme.(destinationResolver); ok {
			return nil
		}

		// Connecting can change a destination that was not resolved. A new container gets its id, for example.
		connectedURL, err := ParseDestination(daemon.Destination())
		if err != nil {
			return err
		}

		mgr.connMgrMu.Lock()
		defer mgr.connMgrMu.Unlock()

		if mgr.reassignDaemon(daemon, daemonKey(connectedURL, identity)) != daemon {
			return errDaemonSuperseded
		}

		return nil
	})

	if errors.Is(initErr, errDaemonSuperseded) {
		// The superseded daemon never finished initializing, so it has no HomeDir for the root resolution
		// below. Wait for the one that replaces it, whose initialization may still be in progress.
		mgr.connMgrMu.Lock()
		mgr.followReassign(conn, daemon.supersededBy)
		mgr.connMgrMu.Unlock()

		daemon = conn.lockedDaemon()
		initErr = daemon.Initialize(ctx, nil)
	}

	// The first attempt of a shared daemon ends with the connection that made it.
	if initErr != nil && ctx.Err() == nil && (IsCanceledError(initErr) || errors.Is(initErr, errConnectionClosed)) {
		initErr = daemon.retry(ctx)
	}

	if initErr != nil {
		return errors.WrapPrefix(initErr, "error initializing connection")
	}

	if remoteRoot := conn.RemoteRoot(); daemon.HomeDir() != "" && strings.HasPrefix(remoteRoot, "~/") {
		if err := conn.SetRoots("", filepath.Join(daemon.HomeDir(), remoteRoot[2:])); err != nil {
			return err
		}

		mgr.refreshDaemonRemoteRoots(daemon)
	}

	return nil
}

// followReassign makes conn use the daemon that reassignDaemon returned for its current one, and transfers its
// ref count. It leaves a connection alone that was removed meanwhile, since that gave its ref count back. Must be called
// with connMgrMu held.
func (mgr *ConnectionManager) followReassign(conn *Connection, to *remoteDaemon) {
	from := conn.lockedDaemon()
	if from == to || mgr.connections[conn.Name()] != conn {
		return
	}

	from.refCount--
	to.refCount++

	conn.updateDaemon(to)
	mgr.updateDaemonRemoteRoots(to)
}

// Initialize registers a new connection and connects it, and removes it again if that fails. If the connection
// exists already and goes to the same destination, it is returned as it is, provided it is connected. Give the
// synchronization that follows, if any, so that no command runs before it in a directory that it covers.
func (mgr *ConnectionManager) Initialize(
	ctx context.Context,
	name string,
	destURL *url.URL,
	localRoot, remoteRoot, identity string,
	background bool,
	followingSync *announcedSync,
) (*Connection, error) {
	if err := checkRemoteRoot(remoteRoot); err != nil {
		return nil, err
	}

	scheme, err := mgr.scheme(destURL)
	if err != nil {
		return nil, err
	}

	if name == "" {
		name = destURL.Host
		slog.DebugContext(ctx, "no name provided; using host", "name", name)
	}

	if existing, lookupErr := mgr.LookupConnection(name); lookupErr == nil {
		if conflictErr := mgr.checkSameDestination(ctx, existing, scheme, destURL, identity); conflictErr != nil {
			return nil, conflictErr
		}

		// Joining would copy the files of one project into the container of another.
		if root := existing.LocalRoot(); destURL.Scheme == dockerSchemeName && root != localRoot {
			return nil, errors.WrapSuffix(errConflictingDestinationSameName, fmt.Sprintf(
				"'%s' has a container for the local directory '%s'", name, root))
		}

		// The local daemon may have just started and not have connected it yet. The state has the error, if any.
		if state, _ := existing.State(); state == ConnectionStateNew || state == ConnectionStateInitializing {
			errors.Unchecked(mgr.Connect(ctx, existing, destURL, identity))
		}

		return mgr.Connection(name)
	}

	if destURL.Scheme == dockerSchemeName {
		if waitErr := mgr.waitForEarlierRemoval(ctx, name); waitErr != nil {
			return nil, waitErr
		}
	}

	conn, err := mgr.Register(ctx, name, destURL, localRoot, remoteRoot, identity, background)
	if err != nil {
		return nil, err
	}

	conn.awaitSync(followingSync)

	if err := mgr.Connect(ctx, conn, destURL, identity); err != nil {
		mgr.connMgrMu.Lock()
		delete(mgr.connections, name)
		mgr.publishConnectionsLocked()
		remoteDone := mgr.releaseDaemon(conn)
		mgr.connMgrMu.Unlock()

		// The name of a container can be used again after this, also if it was an interrupt that failed the connect.
		waitForRemoteRemoval(context.WithoutCancel(ctx), remoteDone)

		return nil, err
	}

	return conn, nil
}

var (
	errConnectionNotFound         = errors.NewBare("connection not found")
	errCannotUseConnectionInState = errors.NewBare("cannot use connection in current state")
)

func (mgr *ConnectionManager) connection(name string, safely bool) (*Connection, error) {
	mgr.connMgrMu.Lock()
	defer mgr.connMgrMu.Unlock()

	conn, ok := mgr.connections[name]
	if !ok {
		return nil, errors.WrapSuffix(errConnectionNotFound, name)
	}

	if safely {
		if state, reason := conn.State(); state != ConnectionStateConnected {
			return nil, errors.WrapSuffix(errCannotUseConnectionInState, stateWithReason(state, reason))
		}
	}

	return conn, nil
}

// UpdateForwardCommands updates the commands to forward for the given connection.
func (mgr *ConnectionManager) UpdateForwardCommands(name string, commands []ForwardCommandIntent) error {
	conn, err := mgr.Connection(name)
	if err != nil {
		return err
	}

	conn.UpdateForwardCommands(commands)

	return nil
}

// RemoveForwardCommands removes the named commands from the given connection's forward list.
func (mgr *ConnectionManager) RemoveForwardCommands(name string, commands []string) error {
	conn, err := mgr.LookupConnection(name)
	if err != nil {
		return err
	}

	conn.RemoveForwardCommands(commands)

	return nil
}

// UpdateEnvForward updates the env var names/patterns to forward for the given connection.
func (mgr *ConnectionManager) UpdateEnvForward(name string, names []string) error {
	conn, err := mgr.Connection(name)
	if err != nil {
		return err
	}

	conn.UpdateEnvForward(names)

	return nil
}

// RemoveEnvForward removes the named entries from the given connection's env forward list.
func (mgr *ConnectionManager) RemoveEnvForward(name string, names []string) error {
	conn, err := mgr.Connection(name)
	if err != nil {
		return err
	}

	conn.RemoveEnvForward(names)

	return nil
}

// Close ends our sessions with any existing connection and closes daemons.
func (mgr *ConnectionManager) Close() {
	// Snapshot under the lock, then close outside it. Closing a connection
	// pauses its sync sessions, which blocks until each session's loop
	// exits; a loop mid-reconnect resolves its connection through
	// mgr.connection and needs connMgrMu, so holding the mutex across the
	// pauses deadlocks shutdown.
	mgr.connMgrMu.Lock()
	mgr.runCtxCancel()

	conns := make([]*Connection, 0, len(mgr.connections))
	for _, conn := range mgr.connections {
		conns = append(conns, conn)
	}

	daemons := mgr.daemons
	mgr.daemons = map[string]*remoteDaemon{}
	rootsPath := mgr.connectionRootsPath
	mgr.connMgrMu.Unlock()

	for _, conn := range conns {
		conn.Close()
	}

	for _, d := range daemons {
		if err := d.Close(); err != nil {
			slog.Error("error closing daemon", "error", err)
		}
	}

	if rootsPath != "" {
		os.Remove(rootsPath)
	}
}

// Run periodically checks in and reports on all connections.
func (mgr *ConnectionManager) Run(runCtx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
		case <-runCtx.Done():
			err := context.Cause(runCtx)
			if err != nil {
				if errors.Is(err, ErrShuttingDown) {
					slog.DebugContext(runCtx, "stopping connection manager")
				} else {
					slog.ErrorContext(runCtx, "stopping connection manager", "error", context.Cause(runCtx))
				}
			}

			return
		}

		mgr.tick(runCtx)
	}
}

func (mgr *ConnectionManager) tick(ctx context.Context) {
	mgr.checkAndLogDaemons(ctx)
	mgr.RefreshConnectionRootsFile()
}

// checkAndLogDaemons health-checks each daemon (one Status RPC per daemon)
// and logs connection state changes using the cached responses.
func (mgr *ConnectionManager) checkAndLogDaemons(ctx context.Context) {
	mgr.connMgrMu.Lock()

	daemonSnapshot := make([]*remoteDaemon, 0, len(mgr.daemons))
	for _, d := range mgr.daemons {
		daemonSnapshot = append(daemonSnapshot, d)
	}

	connSnapshot := make([]*Connection, 0, len(mgr.connections))
	for _, conn := range mgr.connections {
		connSnapshot = append(connSnapshot, conn)
	}

	mgr.connMgrMu.Unlock()

	// Health check each daemon and cache the status response.
	daemonStatuses := make(map[*remoteDaemon]*graftv1.StatusResponse, len(daemonSnapshot))

	for _, d := range daemonSnapshot {
		resp := mgr.checkDaemon(ctx, d)
		if resp != nil {
			daemonStatuses[d] = resp
		}
	}

	// Log connection states using cached daemon status.
	for _, conn := range connSnapshot {
		state, _ := conn.State()
		if state == ConnectionStateConnected {
			resp := daemonStatuses[conn.lockedDaemon()]
			if resp == nil {
				continue
			}

			if _, changed := conn.Hash(resp); changed {
				logArgs := []any{
					"name", conn.Name(),
					"state", state,
				}
				logArgs = append(logArgs, conn.StateFields()...)
				slog.DebugContext(ctx, "conn info", logArgs...)
				slog.DebugContext(ctx, "system status",
					"name", conn.Name(),
					"healthy", resp.GetHealthy(),
					"version_info", resp.GetVersionInfo(),
					"uptime", resp.GetUptime().AsDuration().String(),
					"recent_logs", resp.GetRecentLogs(),
				)
			}
		} else {
			if _, changed := conn.Hash(nil); changed {
				slog.DebugContext(ctx, "conn info", "name", conn.Name(), "state", state)
			}
		}
	}
}

// checkDaemon asks a connected daemon for its status, and reconnects in the background if the
// connection is dead or no answer arrives within healthCheckTimeout. It returns the status, or nil
// if there is none within healthCheckWait or an earlier check is still waiting for its answer.
func (mgr *ConnectionManager) checkDaemon(ctx context.Context, d *remoteDaemon) *graftv1.StatusResponse {
	state, _ := d.State()
	if state == ConnectionStateFailed {
		slog.InfoContext(ctx, "retrying failed connection", "destination", d.Destination())

		go d.Reconnect(d.runCtx)

		return nil
	}

	if state != ConnectionStateConnected {
		return nil
	}

	cc := d.RemoteClientConn()
	if cc == nil {
		return nil
	}

	if !d.checkPending.CompareAndSwap(false, true) {
		return nil
	}

	result := make(chan *graftv1.StatusResponse, 1)

	go func() {
		defer d.checkPending.Store(false)

		healthCtx, healthCancel := context.WithTimeout(ctx, healthCheckTimeout)
		defer healthCancel()

		resp, err := graftv1.NewGraftServiceClient(cc).Status(healthCtx, &graftv1.StatusRequest{})
		result <- resp

		if err == nil || ctx.Err() != nil {
			return
		}

		slog.ErrorContext(ctx, "health check failed; triggering reconnect",
			"error", err, "destination", d.Destination())
		d.Reconnect(d.runCtx)
	}()

	select {
	case resp := <-result:
		return resp
	case <-time.After(healthCheckWait):
		slog.DebugContext(ctx, "health check not answered yet", "destination", d.Destination())

		return nil
	}
}

// Remove removes the named connection. Depending on the scheme, the daemon may be destroyed as well.
func (mgr *ConnectionManager) Remove(ctx context.Context, name string) error {
	remoteDone, err := mgr.startRemoving(ctx, name)
	if err != nil {
		return err
	}

	waitForRemoteRemoval(ctx, remoteDone)

	return nil
}

// remoteRemovalWait is how long removing a connection waits for the remote, such as for a container to be removed.
const remoteRemovalWait = 10 * time.Second

// waitForRemoteRemoval waits for the channel that startRemoving returned, but not forever, since Docker may not
// answer. The removal then goes on in the background.
func waitForRemoteRemoval(ctx context.Context, remoteDone <-chan struct{}) {
	select {
	case <-remoteDone:
	case <-ctx.Done():
	case <-time.After(remoteRemovalWait):
		slog.WarnContext(ctx, "remote is still being removed", "waited", remoteRemovalWait.String())
	}
}

// startRemoving removes the named connection and returns a channel that is closed once the remote is done with it. Until
// then, the name of its container is taken.
func (mgr *ConnectionManager) startRemoving(ctx context.Context, name string) (<-chan struct{}, error) {
	conn, err := mgr.LookupConnection(name)
	if err != nil {
		return nil, err
	}

	if err := conn.Close(); err != nil {
		slog.ErrorContext(ctx, "error closing connection; still removing from records", "error", err)
	}

	mgr.connMgrMu.Lock()
	defer mgr.connMgrMu.Unlock()

	delete(mgr.connections, name)
	mgr.publishConnectionsLocked()
	mgr.updateDaemonRemoteRoots(conn.lockedDaemon())
	mgr.writeConnectionRootsFile()

	// Decrement daemon ref count and destroy if last connection.
	return mgr.releaseDaemon(conn), nil
}

// waitForEarlierRemoval waits until the remote is done with the last connection that had the name, which can take longer
// than remoteRemovalWait. The new connection could not make its container before.
func (mgr *ConnectionManager) waitForEarlierRemoval(ctx context.Context, name string) error {
	mgr.connMgrMu.Lock()
	remoteDone, ok := mgr.removals[name]
	mgr.connMgrMu.Unlock()

	if !ok {
		return nil
	}

	select {
	case <-remoteDone:
		return nil
	default:
		fmt.Fprintf(OOBWriterFromContext(ctx), "waiting until the last container of %s is removed\n", name)
	}

	select {
	case <-remoteDone:
		return nil
	case <-ctx.Done():
		return errors.Wrap(context.Cause(ctx))
	}
}

// releaseDaemon decrements the refCount of the daemon of a removed connection and destroys it when it reaches zero. The
// returned channel is closed once that is done, or if there is nothing to do. Must be called under connMgrMu.
func (mgr *ConnectionManager) releaseDaemon(conn *Connection) <-chan struct{} {
	d := conn.lockedDaemon()
	done := make(chan struct{})
	mgr.removals[conn.Name()] = done
	d.refCount--

	if d.refCount > 0 {
		close(done)

		return done
	}

	delete(mgr.daemons, d.mapKey)

	// Destroy asynchronously to avoid holding the lock during I/O.
	// Use the manager's runCtx rather than the request context so the
	// teardown isn't cancelled when the RPC returns.
	go func() {
		defer close(done)

		if err := d.Destroy(mgr.runCtx); err != nil {
			slog.ErrorContext(mgr.runCtx, "error destroying daemon", "error", err)
		}
	}()

	return done
}

// dropUnusedDaemon gives back a ref count that no connection came to use. It closes the daemon when none are
// left, and unlike releaseDaemon does not deinitialize the remote, which was not initialized for this caller.
func (mgr *ConnectionManager) dropUnusedDaemon(d *remoteDaemon) {
	mgr.connMgrMu.Lock()

	d.refCount--

	unused := d.refCount <= 0
	if unused {
		delete(mgr.daemons, d.mapKey)
	}

	mgr.connMgrMu.Unlock()

	if unused {
		if err := d.Close(); err != nil {
			slog.Error("error closing unused daemon", "error", err)
		}
	}
}

// writeConnectionRootsFile writes a global file mapping local roots to connection names.
// This allows new shell sessions to resolve connection names from CWD before the
// per-session file is written by the daemon's reconciliation tick.
//
// Assumes connMgrMu is held.
func (mgr *ConnectionManager) writeConnectionRootsFile() {
	if mgr.connectionRootsPath == "" {
		return
	}

	var buf strings.Builder
	// Sort for deterministic output so the skip-if-unchanged check works.
	names := make([]string, 0, len(mgr.connections))
	for name := range mgr.connections {
		names = append(names, name)
	}

	slices.Sort(names)

	for _, name := range names {
		conn := mgr.connections[name]

		if conn.background {
			continue
		}

		localRoot := conn.localRoot
		if localRoot == "" {
			continue
		}

		if resolved, err := filepath.EvalSymlinks(localRoot); err == nil {
			localRoot = resolved
		}

		if abs, err := filepath.Abs(localRoot); err == nil {
			localRoot = abs
		}

		fmt.Fprintf(&buf, "%s\t%s\n", localRoot, name)
	}

	content := buf.String()

	existing, err := os.ReadFile(mgr.connectionRootsPath)
	if err == nil && string(existing) == content {
		return
	}

	if err := replaceFile(mgr.connectionRootsPath, []byte(content), false); err != nil {
		slog.Error("error writing connection roots file", "error", err)
	}
}

// RefreshConnectionRootsFile re-writes the global connection_roots file.
func (mgr *ConnectionManager) RefreshConnectionRootsFile() {
	mgr.connMgrMu.Lock()
	defer mgr.connMgrMu.Unlock()

	mgr.writeConnectionRootsFile()
}

func (mgr *ConnectionManager) connectionByCWD(ctx context.Context, cwd string, allowBackground bool) (*Connection, bool) {
	mgr.connMgrMu.Lock()
	defer mgr.connMgrMu.Unlock()

	return mgr.matchConnectionByCWD(ctx, cwd, allowBackground)
}

// matchConnectionByCWD returns the only connection whose local root contains cwd, if there is exactly one.
// Must be called with connMgrMu held.
func (mgr *ConnectionManager) matchConnectionByCWD(ctx context.Context, cwd string, allowBackground bool) (*Connection, bool) {
	matches := mgr.connectionsMatchingCWDLocked(ctx, cwd, allowBackground)
	if len(matches) != 1 {
		return nil, false
	}

	return matches[0], true
}

// connectionsMatchingCWD returns the connections whose local root contains cwd.
func (mgr *ConnectionManager) connectionsMatchingCWD(ctx context.Context, cwd string, allowBackground bool) []*Connection {
	mgr.connMgrMu.Lock()
	defer mgr.connMgrMu.Unlock()

	return mgr.connectionsMatchingCWDLocked(ctx, cwd, allowBackground)
}

func (mgr *ConnectionManager) connectionsMatchingCWDLocked(ctx context.Context, cwd string, allowBackground bool) []*Connection {
	if cwd == "" {
		return nil
	}

	cwd, err := filepath.EvalSymlinks(cwd)
	if err != nil {
		slog.DebugContext(ctx, "error calling EvalSymlinks", "path", cwd, "error", err)

		return nil
	}

	cwd, err = filepath.Abs(cwd)
	if err != nil {
		slog.DebugContext(ctx, "error calling Abs", "path", cwd, "error", err)

		return nil
	}

	cwd = strings.ToLower(cwd)

	matches := make([]*Connection, 0, len(mgr.connections))

	for _, conn := range mgr.connections {
		if !allowBackground && conn.background {
			continue
		}

		localRoot := conn.LocalRoot()
		if localRoot == "" {
			continue
		}

		localRoot, err := filepath.EvalSymlinks(localRoot)
		if err != nil {
			slog.DebugContext(ctx, "error calling EvalSymlinks", "path", localRoot, "error", err)

			continue
		}

		localRoot, err = filepath.Abs(localRoot)
		if err != nil {
			slog.DebugContext(ctx, "error calling Abs", "path", localRoot, "error", err)

			continue
		}

		localRoot = strings.ToLower(localRoot)

		if _, ok := hasPathPrefix(cwd, localRoot); !ok {
			continue
		}

		matches = append(matches, conn)
	}

	return matches
}
