package graft

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/crypto/ssh/agent"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// discoveryInfo holds the results of discovering the remote host's environment.
// All fields are derived from the remote host and are identical for all connections
// sharing the same remoteDaemon.
type discoveryInfo struct {
	OS               string
	Arch             string
	HomeDir          string
	RemoteSocketPath string
}

type activePortForward struct {
	remotePort     uint32
	localPort      uint32
	protocol       string
	host           string             // the remote address it goes to
	listener       io.Closer          // for both protocols
	cancel         context.CancelFunc // cancels listener accept loop (fwdCtx)
	relayCancel    context.CancelFunc // cancels relay goroutines (relayCtx); used during Close()
	conflict       bool
	conflictReason string
	explicit       bool // true if user-requested, false if auto-detected
}

// remoteDaemon is the first-class entity representing a connection to a remote daemon.
// It owns the transport (connector), gRPC connection, daemon lifecycle, health checking,
// reconnection, command discovery, and port forwarding. Connections are lightweight
// wrappers that reference a daemon for running commands and derive their state from
// the daemon's state.
type remoteDaemon struct {
	connector RemoteConnector
	logLevel  slog.Level

	//nolint:containedctx // long-lived context for monitoring goroutines; set by ConnectionManager
	runCtx context.Context
	// beforeConnect, if set, runs before each attempt to reach the remote, which is not made if it fails.
	beforeConnect func(ctx context.Context) error
	// afterNewHost, if set, runs once the connector is connected to another host than before, such as a container that
	// it made or found again, and before anything uses it. The host counts as new until it succeeds.
	afterNewHost func(ctx context.Context) error
	// knownHosts are the last IDs of the host, by kind.
	knownHosts map[string]string

	mu                sync.Mutex
	state             ConnectionState
	stateReason       string
	closed            bool
	closing           context.Context //nolint:containedctx // self-owned, ends once Close is called
	cancelAttempts    context.CancelCauseFunc
	reconnecting      bool
	attempting        chan struct{} // holds an element while retry runs
	checkPending      atomic.Bool   // set while a health check or the reconnect it caused is running
	remoteConn        RemoteDaemonConnection
	homeDir           string
	remoteSocketPath  string
	cancelMonitor     func()
	cancelMonitorPort func()
	// agentForwards holds an entry per connection name currently forwarding
	// the SSH agent, keyed independently so connections sharing this daemon
	// (same host+identity) can have different ForwardAgent settings without
	// fighting over shared state. Each entry is tagged with a generation
	// number (agentForwardGen) so a slow-finishing worker whose forward was
	// already stopped can't tear down a newer forward registered for the
	// same connection name in the meantime (see endAgentForwardGen).
	agentForwards   map[string]agentForwardEntry
	agentForwardGen uint64
	// agentForwardFailures counts consecutive forward failures per
	// connection name; it sizes the backoff the slot is held for after a
	// failure (see holdAgentForwardBackoff). Reset on a clean forward end.
	agentForwardFailures map[string]int
	portForwards         map[string]*activePortForward
	explicitPorts        map[string]PortForwardSpec // keyed by portForwardKey(protocol, remotePort)
	forwardsMu           sync.Mutex                 // held before mu until forwards that start are in portForwards
	explicitPortRemoved  bool                       // set until the next reconciliation

	remoteRoots                  atomic.Pointer[[]string]
	availableCommands            atomic.Pointer[[]string]
	availableCommandsByDirectory atomic.Pointer[map[string][]string]
	activeWorkers                sync.WaitGroup

	installMu       sync.Mutex
	reinstalledOnce bool

	discoverMu    sync.Mutex
	discoveryDone bool
	discovery     discoveryInfo
	discoveryErr  error

	initDone     chan struct{} // closed when Initialize completes
	initErr      error         // result stored by the first Initialize caller
	supersededBy *remoteDaemon // set when an existing daemon already handles this destination

	// firstConnectHangs is set once a command has waited in vain for the first attempt to connect.
	firstConnectHangs atomic.Bool

	mapKey    string // key in ConnectionManager.daemons; managed under connMgrMu
	connectAs string // requested destination that the connector looks up in the ssh config; managed under connMgrMu
	refCount  int    // managed by ConnectionManager under connMgrMu
}

// newRemoteDaemon creates a remoteDaemon that owns the given connector.
func newRemoteDaemon(connector RemoteConnector, logLevel slog.Level) *remoteDaemon {
	d := &remoteDaemon{
		connector:     connector,
		logLevel:      logLevel,
		portForwards:  map[string]*activePortForward{},
		explicitPorts: map[string]PortForwardSpec{},
		attempting:    make(chan struct{}, 1),

		knownHosts: map[string]string{},
	}
	d.closing, d.cancelAttempts = context.WithCancelCause(context.Background())

	if kind, id := hostID(connector); kind != "" {
		d.knownHosts[kind] = id // of a saved container, or empty if there is none yet
	}

	d.availableCommands.Store(&[]string{})
	d.availableCommandsByDirectory.Store(&map[string][]string{})

	return d
}

// Connector returns the underlying transport connector.
func (d *remoteDaemon) Connector() RemoteConnector {
	return d.connector
}

// State returns the current daemon state and reason.
func (d *remoteDaemon) State() (ConnectionState, string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.state, d.stateReason
}

// setState atomically sets the daemon into a new state.
func (d *remoteDaemon) setState(newState ConnectionState) {
	d.setStateWithReason(newState, "")
}

// setStateWithReason sets the daemon into a new state with a reason, which can have text that the remote chose.
func (d *remoteDaemon) setStateWithReason(newState ConnectionState, reason string) {
	d.mu.Lock()
	d.state = newState
	d.stateReason = reasonText(PrintableLine(reason))
	d.mu.Unlock()
}

// HomeDir returns the remote $HOME directory discovered during initialization.
func (d *remoteDaemon) HomeDir() string {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.homeDir
}

// RemoteClientConn returns the gRPC client connection to the remote daemon.
func (d *remoteDaemon) RemoteClientConn() *grpc.ClientConn {
	cc, err := d.lockedRemoteClientConn()
	if err != nil {
		slog.Error("error getting remote client conn", "error", err)
	}

	return cc
}

// lockedRemoteClientConn returns the gRPC client connection under the mutex.
func (d *remoteDaemon) lockedRemoteClientConn() (*grpc.ClientConn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.remoteConn == nil {
		return nil, errors.New("connection is not available")
	}

	return d.remoteConn.ClientConn(), nil
}

// AvailableCommands returns the commands discovered on the remote.
func (d *remoteDaemon) AvailableCommands() ([]string, map[string][]string) {
	return *d.availableCommands.Load(), *d.availableCommandsByDirectory.Load()
}

// commandListWait is how long waitForCommandList waits. The list usually comes right after the connection is up.
const commandListWait = 3 * time.Second

// waitForCommandList waits until the remote has listed its commands, if it is connected.
func (d *remoteDaemon) waitForCommandList(ctx context.Context) {
	timeout := time.After(commandListWait)

	for len(*d.availableCommands.Load()) == 0 {
		if state, _ := d.State(); state != ConnectionStateConnected {
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-timeout:
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// PortForwardStatuses returns the current status of all port forwards.
func (d *remoteDaemon) PortForwardStatuses() []*graftv1.PortForwardStatus {
	d.mu.Lock()
	defer d.mu.Unlock()

	statuses := make([]*graftv1.PortForwardStatus, 0, len(d.portForwards))

	for _, fwd := range d.portForwards {
		statuses = append(statuses, &graftv1.PortForwardStatus{
			RemotePort:     fwd.remotePort,
			LocalPort:      fwd.localPort,
			Protocol:       fwd.protocol,
			Conflict:       fwd.conflict,
			ConflictReason: fwd.conflictReason,
			Explicit:       fwd.explicit,
		})
	}

	return statuses
}

type portForwardOptions struct {
	localPort uint32
	explicit  bool
}

type portForwardOption func(*portForwardOptions)

func withLocalPort(localPort uint32) portForwardOption {
	return func(o *portForwardOptions) {
		o.localPort = localPort
	}
}

func withExplicit() portForwardOption {
	return func(o *portForwardOptions) {
		o.explicit = true
	}
}

// AddExplicitPortForward adds a user-requested port forward. Explicit port forwards
// survive auto-detection reconciliation; they are never torn down by the auto-detection
// lifecycle. Returns an error if the local port is already in use.
func (d *remoteDaemon) AddExplicitPortForward(ctx context.Context, spec PortForwardSpec) error {
	localPort := spec.EffectiveLocalPort()
	protocol := spec.EffectiveProtocol()
	key := spec.key()
	host := loopbackIPv4

	// Otherwise an automatic forward that starts at the same time has the local port.
	d.forwardsMu.Lock()
	defer d.forwardsMu.Unlock()

	d.mu.Lock()

	if explicit, ok := d.explicitPorts[key]; ok {
		d.mu.Unlock()

		return checkSameLocalPort(explicit, spec)
	}

	if existing, ok := d.portForwards[key]; ok {
		if existing.localPort == localPort && !existing.conflict {
			// Same local port, just mark as explicit.
			existing.explicit = true
			d.explicitPorts[key] = spec
			d.mu.Unlock()

			return nil
		}

		host = existing.host
	}

	d.mu.Unlock()

	portInfo := &graftv1.PortInfo{Port: spec.RemotePort, Host: host, Protocol: protocol}

	// Use the daemon's long-lived context, not the caller's request context.
	// The caller is typically a gRPC handler whose context is canceled when
	// the RPC returns, which would immediately tear down the listener and
	// relay goroutines.
	fwdCtx := d.runCtx
	if fwdCtx == nil {
		fwdCtx = ctx
	}

	newFwd := d.startPortForward(fwdCtx, portInfo, withLocalPort(localPort), withExplicit())

	d.mu.Lock()
	defer d.mu.Unlock()

	if newFwd.conflict || d.closed {
		newFwd.stop()

		if d.closed {
			return errors.New("daemon is closed")
		}

		return errors.New(newFwd.conflictReason)
	}

	// An auto-detected forward to another local port ends only now that this one works.
	if existing, ok := d.portForwards[key]; ok {
		existing.stop()
	}

	d.explicitPorts[key] = spec
	d.portForwards[key] = newFwd

	return nil
}

var errPortForwardedElsewhere = errors.NewBare("the remote port is forwarded already")

// checkSameLocalPort returns an error if a remote port that is forwarded as existing says is requested on another local port.
func checkSameLocalPort(existing, requested PortForwardSpec) error {
	if existing.EffectiveLocalPort() == requested.EffectiveLocalPort() {
		return nil
	}

	return errors.WrapSuffix(errPortForwardedElsewhere, fmt.Sprintf(
		"port %d to local port %d. To use another one, run 'graft forward remove %s' first",
		existing.RemotePort, existing.EffectiveLocalPort(), existing))
}

// stop closes the local port and every connection through it.
func (fwd *activePortForward) stop() {
	fwd.close()
	fwd.relayCancel()
}

// close closes the local port. TCP connections that were accepted stay.
func (fwd *activePortForward) close() {
	if fwd.listener != nil {
		fwd.listener.Close()
	}

	fwd.cancel()
}

// RemoveExplicitPortForward removes a user-requested port forward. Returns true if the
// port was an explicit forward and was removed, false if it was only auto-detected.
func (d *remoteDaemon) RemoveExplicitPortForward(spec PortForwardSpec) bool {
	key := spec.key()

	d.forwardsMu.Lock()
	defer d.forwardsMu.Unlock()

	d.mu.Lock()
	defer d.mu.Unlock()

	if _, ok := d.explicitPorts[key]; !ok {
		return false
	}

	delete(d.explicitPorts, key)

	d.explicitPortRemoved = true

	// Cancel the active forward. On the next reconciliation, if auto-detection
	// sees this port, it will re-create it as auto-detected.
	if fwd, ok := d.portForwards[key]; ok {
		fwd.stop()
		delete(d.portForwards, key)
	}

	return true
}

// IsExplicitPortForward returns true if the given port spec is currently an explicit forward.
func (d *remoteDaemon) IsExplicitPortForward(protocol string, remotePort uint32) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	_, ok := d.explicitPorts[PortForwardSpec{Protocol: protocol, RemotePort: remotePort}.key()]

	return ok
}

// Destination returns the connector's destination URI.
func (d *remoteDaemon) Destination() string {
	return d.connector.Destination()
}

// SafeDestination returns the connector's display-safe destination.
func (d *remoteDaemon) SafeDestination() string {
	return d.connector.SafeDestination()
}

// StateFields returns connector state fields for logging.
func (d *remoteDaemon) StateFields() []any {
	return d.connector.StateFields()
}

// errDaemonSuperseded is a sentinel returned by an afterTransport callback to signal
// that an existing daemon already handles this destination and this daemon should
// stop initializing.
var errDaemonSuperseded = errors.NewBare("daemon superseded by existing")

// Initialize sets up the transport and installs the remote daemon. It uses a
// channel-based blocking pattern: the first caller does the work while
// concurrent callers block on an internal channel until initialization completes.
// The optional afterTransport callback runs after the transport is established
// (hostnames resolved) but before the remote daemon is installed; the
// ConnectionManager uses it to re-key daemons after SSH config resolution.
func (d *remoteDaemon) Initialize(ctx context.Context, afterTransport func() error) error {
	d.mu.Lock()

	// If initialization was already started or completed, wait for the result.
	// This handles concurrent callers and callers arriving after init finishes.
	if d.initDone != nil {
		ch := d.initDone
		d.mu.Unlock()

		select {
		case <-ch:
			return d.initErr
		case <-ctx.Done():
			return errors.Wrap(context.Cause(ctx))
		}
	}

	switch d.state {
	case ConnectionStateNew:
		d.state = ConnectionStateInitializing
		d.initDone = make(chan struct{})
		d.mu.Unlock()

		d.initErr = d.doInitialize(ctx, afterTransport)
		close(d.initDone)

		return d.initErr

	case ConnectionStateConnected:
		d.mu.Unlock()

		return nil

	case ConnectionStateInitializing,
		ConnectionStateFailed,
		ConnectionStateClosed,
		ConnectionStateReconnecting:
		state := d.state
		d.mu.Unlock()

		return errors.Errorf("cannot Initialize daemon in state %s", state)
	}

	panic("unreachable")
}

// initializeRemote connects to the remote, unless the connections that share the daemon do not agree on how. It returns
// true if the remote existed before the call.
func (d *remoteDaemon) initializeRemote(ctx context.Context) (bool, error) {
	if d.beforeConnect != nil {
		if err := d.beforeConnect(ctx); err != nil {
			return false, err
		}
	}

	existed, err := d.connector.InitializeRemote(ctx)
	if err != nil {
		return existed, err //nolint:wrapcheck // the callers do
	}

	kind, id := hostID(d.connector)
	if known, ok := d.knownHosts[kind]; ok && known != id && d.afterNewHost != nil {
		if err := d.afterNewHost(ctx); err != nil {
			return existed, err
		}
	}

	d.knownHosts[kind] = id

	return existed, nil
}

// doInitialize performs the actual initialization: transport setup, optional
// callback, and daemon installation.
func (d *remoteDaemon) doInitialize(ctx context.Context, afterTransport func() error) error {
	ctx, done := contextUntil(ctx, d.closing)
	defer done()

	initCtx, cancel := context.WithTimeout(ctx, initializeTimeout)
	defer cancel()

	alreadyInit, err := d.initializeRemote(initCtx)

	// A remote that existed before this call, such as the container of a saved connection, is kept.
	fail := func(cause error) {
		d.setStateWithReason(ConnectionStateFailed, cause.Error())

		undoInit := d.connector.DeinitializeRemote
		if alreadyInit {
			undoInit = func(context.Context) error { return d.connector.Close() }
		}

		if undoErr := undoInit(ctx); undoErr != nil {
			slog.ErrorContext(ctx, "error deinitializing remote", "error", undoErr)
		}
	}

	if err != nil {
		fail(err)

		return errors.Wrap(err)
	}

	if afterTransport != nil {
		if err := afterTransport(); err != nil {
			if !errors.Is(err, errDaemonSuperseded) {
				fail(err)
			}

			return err
		}
	}

	if err := d.ensureDaemon(ctx); err != nil {
		fail(err)

		return err
	}

	d.setState(ConnectionStateConnected)

	d.monitor()
	d.monitorPorts()

	return nil
}

// setConnectedState sets the daemon into the Connected state with discovered info.
func (d *remoteDaemon) setConnectedState(
	homeDir string,
	remoteSocketPath string,
	remoteConn RemoteDaemonConnection,
) {
	d.mu.Lock()
	d.homeDir = homeDir
	d.remoteSocketPath = remoteSocketPath
	d.remoteConn = remoteConn
	d.mu.Unlock()
}

// discover runs OS/arch/home directory detection on the remote host, or returns
// cached results if another connection has already discovered.
// Safe to call under installMu (lock order: installMu → discoverMu).
func (d *remoteDaemon) discover(ctx context.Context) (discoveryInfo, error) {
	d.discoverMu.Lock()
	defer d.discoverMu.Unlock()

	if d.discoveryDone {
		return d.discovery, d.discoveryErr
	}

	info, err := discoverRemote(ctx, quickCommands{d})

	d.discovery = info
	d.discoveryErr = err
	d.discoveryDone = true

	return info, err
}

// resetDiscovery clears cached discovery results so the next Discover call
// re-runs remote detection.
func (d *remoteDaemon) resetDiscovery() {
	d.discoverMu.Lock()
	defer d.discoverMu.Unlock()

	d.discoveryDone = false
	d.discovery = discoveryInfo{}
	d.discoveryErr = nil
}

// alreadyInstalled reports whether the daemon has already been installed
// in this lifecycle. Must be called under installMu.
func (d *remoteDaemon) alreadyInstalled() bool {
	return d.reinstalledOnce
}

// markInstalled records that the daemon has been installed.
// Must be called under installMu.
func (d *remoteDaemon) markInstalled() {
	d.reinstalledOnce = true
}

// resetInstallState clears the installed flag. Must be called under installMu.
func (d *remoteDaemon) resetInstallState() {
	d.reinstalledOnce = false
}

// ensureDaemon (re)installs the graft daemon at the remote destination.
func (d *remoteDaemon) ensureDaemon(ctx context.Context) error {
	d.installMu.Lock()
	defer d.installMu.Unlock()

	info, err := d.discover(ctx)
	if err != nil {
		return err
	}

	graftBinPath, err := daemonBinPath(ctx, info.OS, info.Arch)
	if err != nil {
		return errors.WrapPrefix(err, "error getting daemon binary path")
	}

	daemonPath, err := d.remoteDaemonBinPath(ctx, info.HomeDir, graftBinPath, info.RemoteSocketPath)
	if err != nil {
		return err
	}

	remoteConn, daemonIsOnline, binaryIsOurs, err := d.tryConnectExistingDaemon(ctx, daemonPath, info.RemoteSocketPath)
	if err != nil {
		return err
	}

	var success bool

	defer func() {
		if !success && remoteConn != nil {
			if disErr := remoteConn.Close(); disErr != nil {
				slog.DebugContext(ctx, "error disconnecting from remote daemon", "error", disErr)
			}
		}
	}()

	reinstall := !daemonIsOnline || remoteConn == nil
	if reinstall {
		d.resetInstallState()
	}

	// A binary with no daemon answering is a daemon that exited or does not answer. Starting
	// that binary again avoids copying it, and the version check below replaces it if it is stale.
	if reinstall && binaryIsOurs {
		remoteConn, daemonIsOnline = d.startExistingDaemon(ctx, daemonPath, info.RemoteSocketPath)
		reinstall = !daemonIsOnline || remoteConn == nil
	}

	if !reinstall {
		var checkErr error

		reinstall, checkErr = d.checkReinstallNeeded(ctx, remoteConn)
		if checkErr != nil {
			return checkErr
		}
	}

	if reinstall {
		slog.DebugContext(ctx, "need to reinstall daemon")

		if reinstallErr := d.reinstallDaemon(
			ctx,
			info.HomeDir,
			daemonPath,
			graftBinPath,
			remoteConn,
		); reinstallErr != nil {
			return reinstallErr
		}

		if remoteConn != nil {
			if disErr := remoteConn.Close(); disErr != nil {
				slog.DebugContext(ctx, "error disconnecting from remote daemon", "error", disErr)
			}
		}

		var ok bool

		remoteConn, ok, err = d.connector.ConnectToRemoteDaemon(ctx, daemonPath, info.RemoteSocketPath)
		if err != nil {
			slog.ErrorContext(ctx, "error connecting to remote daemon", "error", err)

			return errors.WrapPrefix(err, "error connecting to remote daemon")
		}

		if !ok {
			return errors.New("invariant: expected to have connection after connecting to remote daemon")
		}
	}

	d.setConnectedState(info.HomeDir, info.RemoteSocketPath, remoteConn)

	success = true

	return nil
}

// remoteDaemonBinPath returns the path where the daemon binary should be placed on the remote.
func (d *remoteDaemon) remoteDaemonBinPath(
	ctx context.Context, homeDir, graftBinPath, remoteSocketPath string,
) (string, error) {
	binBase := filepath.Base(graftBinPath)

	identity := d.connector.Identity()
	if identity == "" {
		return filepath.Join(homeDir, binBase), nil
	}

	// The daemon directory and graft's two state directories above it are made private to the
	// connecting user, since anyone who can write one of them can swap the daemon binary. A
	// daemon directory owned by another user is removed and made again. A state directory
	// owned by another user fails the chmod, which fails the connection.
	daemonDir := filepath.Dir(remoteSocketPath)
	remoteDir := filepath.Dir(daemonDir)

	privateDirCmd := "sh -c " + quoteForShell(fmt.Sprintf(
		"umask 077 && mkdir -p %[1]s && (test -O %[1]s || rm -rf %[1]s) && mkdir -p %[1]s && chmod 700 %[3]s %[2]s %[1]s",
		QuotePathForShell(daemonDir), QuotePathForShell(remoteDir), QuotePathForShell(filepath.Dir(remoteDir))))
	if _, mkErr := (quickCommands{d}).RunOneShotCommand(ctx, privateDirCmd); mkErr != nil {
		return "", errors.WrapPrefix(mkErr, "error creating daemon directory")
	}

	return filepath.Join(daemonDir, binBase), nil
}

// tryConnectExistingDaemon checks that the daemon binary is a regular file and its directory
// a directory, both owned by the connecting user and writable by no other user, and if so
// tries to connect. It returns the connection, whether a daemon answered, and whether the
// binary passed the check. Any other binary is replaced by a fresh copy before it runs. An error
// is returned only if the remote runs no commands.
func (d *remoteDaemon) tryConnectExistingDaemon(
	ctx context.Context, daemonPath, remoteSocketPath string,
) (RemoteDaemonConnection, bool, bool, error) {
	checkCmd := privatePathCheck(filepath.Dir(daemonPath), "d") + " && " + privatePathCheck(daemonPath, "f")
	if _, checkErr := (quickCommands{d}).RunOneShotCommand(ctx, checkCmd); checkErr != nil {
		if errors.Is(checkErr, errRemoteRunsNoCommands) {
			return nil, false, false, checkErr
		}

		slog.DebugContext(ctx, "no daemon binary of ours in place", "error", checkErr)

		return nil, false, false, nil
	}

	slog.DebugContext(ctx, "checking if daemon is already running")

	remoteConn, daemonIsOnline, connectErr := d.connector.ConnectToRemoteDaemon(ctx, daemonPath, remoteSocketPath)
	if connectErr != nil {
		slog.ErrorContext(ctx, "error connecting to remote daemon", "error", connectErr)
	}

	return remoteConn, daemonIsOnline, true, nil
}

// privatePathCheck returns a shell test that path has the given find type, is owned by the
// connecting user, and is writable by neither its group nor other users.
func privatePathCheck(path, findType string) string {
	return fmt.Sprintf("test -O %[1]s && find %[1]s -maxdepth 0 -type %[2]s ! -perm -020 ! -perm -002 | grep -q .",
		QuotePathForShell(path), findType)
}

// startExistingDaemon starts the daemon binary already at daemonPath and connects to it. It
// returns the connection and whether the daemon answered.
func (d *remoteDaemon) startExistingDaemon(
	ctx context.Context, daemonPath, remoteSocketPath string,
) (RemoteDaemonConnection, bool) {
	fmt.Fprintln(OOBWriterFromContext(ctx), "starting daemon")

	if startErr := d.startDaemon(ctx, daemonPath); startErr != nil {
		return nil, false
	}

	remoteConn, daemonIsOnline, connectErr := d.connector.ConnectToRemoteDaemon(ctx, daemonPath, remoteSocketPath)
	if connectErr != nil {
		slog.ErrorContext(ctx, "error connecting to started remote daemon", "error", connectErr)
	}

	return remoteConn, daemonIsOnline
}

// checkReinstallNeeded returns whether the daemon should be reinstalled.
func (d *remoteDaemon) checkReinstallNeeded(ctx context.Context, candRemoteConn RemoteDaemonConnection) (bool, error) {
	tempDialCtx, cancelTempDial := context.WithTimeout(ctx, daemonAnswerTimeout)
	defer cancelTempDial()

	remClient := graftv1.NewGraftServiceClient(candRemoteConn.ClientConn())

	resp, statusErr := remClient.Status(tempDialCtx, &graftv1.StatusRequest{})
	if statusErr != nil {
		slog.ErrorContext(ctx, "error getting system status", "error", statusErr)

		return true, nil
	}

	if reason := BuildVersionsEqual(resp.GetVersionInfo(), ourVersion); reason != "" {
		slog.InfoContext(
			ctx,
			"local daemon version differs from remote",
			"why", reason,
			"destination", d.connector.Destination(),
			"local_version", versionString(ourVersion),
			"remote_version", versionString(resp.GetVersionInfo()))

		return true, nil
	}

	slog.DebugContext(ctx, "no need to reinstall daemon",
		"destination", d.connector.Destination(),
		"local_version", versionString(ourVersion),
		"remote_version", versionString(resp.GetVersionInfo()),
	)

	return false, nil
}

// reinstallDaemon copies graft and starts it up as a daemon on the remote.
func (d *remoteDaemon) reinstallDaemon(
	ctx context.Context,
	homeDir string,
	daemonPath string,
	graftBinPath string,
	remoteConn RemoteDaemonConnection,
) error {
	if d.alreadyInstalled() {
		return nil
	}

	d.markInstalled()

	fmt.Fprintln(OOBWriterFromContext(ctx), "installing daemon")
	slog.DebugContext(ctx, "installing daemon on remote", "destination", d.connector.Destination())

	if remoteConn != nil {
		slog.DebugContext(ctx, "shutting down existing daemon")

		remClient := graftv1.NewGraftServiceClient(remoteConn.ClientConn())
		if _, shutdownErr := remClient.Shutdown(ctx, &graftv1.ShutdownRequest{}); shutdownErr != nil {
			slog.ErrorContext(ctx, "error shutting down daemon; will try to continue", "error", shutdownErr)
		}

		slog.DebugContext(ctx, "waiting a bit post remote shutdown")

		select {
		case <-ctx.Done():
			return errors.Wrap(context.Cause(ctx))
		case <-time.After(daemonShutdownWait):
		}
	}

	slog.DebugContext(ctx, "copying graft to remote", "to", homeDir)

	// Remove the old binary first to avoid ETXTBSY ("Text file busy") on Linux.
	// If the previous daemon process is still running, unlinking the directory
	// entry lets it keep its inode while we write a fresh file at the same path.
	rmCmd := "rm -f " + QuotePathForShell(daemonPath)
	if _, rmErr := (quickCommands{d}).RunOneShotCommand(ctx, rmCmd); rmErr != nil {
		slog.DebugContext(ctx, "error removing old daemon binary; will try to continue", "error", rmErr)
	}

	if copyErr := d.connector.CopyFile(
		ctx,
		graftBinPath,
		daemonPath,
		"700",
	); copyErr != nil {
		slog.ErrorContext(ctx, "error copying daemon", "error", copyErr)

		return errors.Wrap(copyErr)
	}

	if startErr := d.startDaemon(ctx, daemonPath); startErr != nil {
		return startErr
	}

	slog.DebugContext(ctx, "done (re)installing")

	return nil
}

// startDaemon starts the daemon binary at daemonPath on the remote, replacing any daemon
// that holds its socket.
func (d *remoteDaemon) startDaemon(ctx context.Context, daemonPath string) error {
	daemonArgs := QuotePathForShell(daemonPath) + " daemon --as-remote"
	if identity := d.connector.Identity(); identity != "" {
		daemonArgs += " --identity " + identity
	}

	daemonArgs += " --replace"

	// The shell is interactive so that the daemon gets the environment that .bashrc sets.
	cmd := fmt.Sprintf("GRAFT_LOG_LEVEL=%s %s -c %s", d.logLevel.String(), defaultShellPath,
		quoteForShell("exec $(command -v bash || command -v sh) -ic "+quoteForShell(daemonArgs)))
	slog.DebugContext(ctx, "starting daemon on remote", "cmd", cmd)

	if _, runErr := (quickCommands{d}).RunOneShotCommand(ctx, cmd); runErr != nil {
		slog.ErrorContext(ctx, "error starting daemon", "error", runErr)

		return errors.WrapPrefix(runErr, "error starting daemon")
	}

	return nil
}

const (
	// healthCheckTimeout is how long a remote daemon gets to answer a health check. The answer
	// can queue behind megabytes of file sync on a slow link.
	healthCheckTimeout = 60 * time.Second

	// healthCheckWait is how long one health check holds up the checks of other daemons.
	healthCheckWait = 5 * time.Second

	// daemonAnswerTimeout is how long a remote daemon gets to answer on a new connection before
	// it is replaced.
	daemonAnswerTimeout = 15 * time.Second

	reconnectInitialBackoff = time.Second
	reconnectMaxBackoff     = 30 * time.Second
)

// daemonShutdownWait is how long a remote daemon gets to end before it is replaced. A variable for tests.
var daemonShutdownWait = 3 * time.Second

// teardownForReconnect cancels monitors and port forwards, closes the old
// remote connection and connector transport.
func (d *remoteDaemon) teardownForReconnect(ctx context.Context) {
	d.mu.Lock()

	if d.cancelMonitor != nil {
		d.cancelMonitor()
		d.cancelMonitor = nil
	}

	if d.cancelMonitorPort != nil {
		d.cancelMonitorPort()
		d.cancelMonitorPort = nil
	}

	for _, entry := range d.agentForwards {
		entry.cancel()
	}

	d.agentForwards = nil
	d.agentForwardFailures = nil

	for key, fwd := range d.portForwards {
		fwd.cancel()
		fwd.relayCancel()
		delete(d.portForwards, key)
	}

	remoteConn := d.remoteConn
	d.remoteConn = nil
	d.mu.Unlock()

	if remoteConn != nil {
		if err := remoteConn.Close(); err != nil {
			slog.ErrorContext(ctx, "error closing old remote connection during reconnect", "error", err)
		}
	}

	if err := d.connector.Close(); err != nil {
		slog.ErrorContext(ctx, "error closing connector during reconnect", "error", err)
	}
}

// errRemoteRunsNoCommands is the reason while a remote accepts connections and does not get further, for example because a
// file system hangs that its shell needs.
var errRemoteRunsNoCommands = errors.NewBare("the remote accepts the connection but has not answered a command yet")

const (
	// quickCommandNotice is how long a remote gets to run a quick command before the user is told that it does not.
	quickCommandNotice = 10 * time.Second
	// quickCommandTimeout is how long it gets in all. A loaded host can take a while to start a shell.
	quickCommandTimeout = 2 * time.Minute
)

// quickCommands runs commands on the remote of a daemon that take no time by themselves. The one that a remote does not
// answer can stay unanswered when it works again, so quickCommands gives up at some point.
type quickCommands struct {
	daemon *remoteDaemon
}

func (q quickCommands) Identity() string { return q.daemon.connector.Identity() }

func (q quickCommands) RunOneShotCommand(ctx context.Context, command string) (string, error) {
	ctx, cancel := context.WithTimeoutCause(ctx, quickCommandTimeout, errors.Wrap(errRemoteRunsNoCommands))
	defer cancel()

	notice := time.AfterFunc(quickCommandNotice, func() {
		q.daemon.setReconnectReason(errRemoteRunsNoCommands.Error())
		q.daemon.tellReason(ctx)
	})

	output, err := q.daemon.connector.RunOneShotCommand(ctx, command)
	if !notice.Stop() && err == nil {
		q.daemon.setReconnectReason("") // it did answer
	}

	return output, errors.Wrap(err)
}

// tellReason tells the client that waits why the daemon is not up yet, if that is known.
func (d *remoteDaemon) tellReason(ctx context.Context) {
	if _, reason := d.State(); reason != "" {
		fmt.Fprintf(OOBWriterFromContext(ctx), "still waiting: %s\n", PrintableLine(reason))
	}
}

// setReconnectReason records why the daemon is not up yet, for status output.
func (d *remoteDaemon) setReconnectReason(reason string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	switch d.state { //nolint:exhaustive // the others need no reason
	case ConnectionStateInitializing, ConnectionStateReconnecting, ConnectionStateFailed:
		d.stateReason = reasonText(PrintableLine(reason))
	}
}

// reconnectOnce connects to the remote again and makes sure that its daemon runs.
func (d *remoteDaemon) reconnectOnce(ctx context.Context) error {
	initCtx, cancel := context.WithTimeout(ctx, initializeTimeout)
	defer cancel()

	if _, err := d.initializeRemote(initCtx); err != nil {
		slog.ErrorContext(ctx, "error re-initializing transport during reconnect", "error", err)

		return errors.Wrap(err)
	}

	d.resetDiscovery()

	if err := d.ensureDaemon(ctx); err != nil {
		slog.ErrorContext(ctx, "error ensuring daemon during reconnect", "error", err)

		return err
	}

	return nil
}

var errDaemonConnectionClosed = errors.NewBare("connection closed")

// retry makes one attempt to connect a daemon that is down. Attempts run one at a time, and it makes none if an
// earlier one connected the daemon meanwhile. It returns errDaemonConnectionClosed if the daemon is closed.
func (d *remoteDaemon) retry(ctx context.Context) error {
	ctx, done := contextUntil(ctx, d.closing)
	defer done()

	notice := time.AfterFunc(quickCommandNotice+time.Second, func() { d.tellReason(ctx) })
	defer notice.Stop()

	select {
	case d.attempting <- struct{}{}:
		notice.Stop()

		defer func() { <-d.attempting }()
	case <-ctx.Done():
		return errors.Wrap(context.Cause(ctx))
	}

	d.mu.Lock()
	state, closed, stale := d.state, d.closed, d.remoteConn != nil
	d.mu.Unlock()

	if closed {
		return errors.Wrap(errDaemonConnectionClosed)
	}

	if state == ConnectionStateConnected {
		return nil
	}

	// Reconnect does this too, but another caller can get here before it does.
	if stale {
		d.teardownForReconnect(ctx)
	}

	if err := d.reconnectOnce(ctx); err != nil {
		d.setReconnectReason(err.Error())

		return err
	}

	d.mu.Lock()

	if d.closed {
		d.mu.Unlock()

		return errors.Wrap(errDaemonConnectionClosed)
	}

	d.state = ConnectionStateConnected
	d.stateReason = ""
	d.mu.Unlock()

	slog.InfoContext(ctx, "reconnected successfully", "destination", d.connector.Destination())

	d.monitor()
	d.monitorPorts()

	return nil
}

// initialized returns whether Initialize has ended, after which it returns the same result forever. A superseded daemon
// does not count.
func (d *remoteDaemon) initialized() bool {
	d.mu.Lock()
	done := d.initDone
	d.mu.Unlock()

	select {
	case <-done:
		return !errors.Is(d.initErr, errDaemonSuperseded)
	default:
		return false
	}
}

// Reconnect attempts to re-establish a broken connection, retrying with
// exponential backoff until it succeeds or the context is canceled.
func (d *remoteDaemon) Reconnect(runCtx context.Context) bool {
	d.mu.Lock()

	if d.closed || d.reconnecting {
		d.mu.Unlock()

		return false
	}

	d.reconnecting = true
	d.state = ConnectionStateReconnecting
	d.mu.Unlock()

	defer func() {
		d.mu.Lock()
		d.reconnecting = false
		d.mu.Unlock()
	}()

	// An attempt that is running may connect the daemon, which must then stay connected.
	select {
	case d.attempting <- struct{}{}:
	case <-runCtx.Done():
		return false
	}

	if state, _ := d.State(); state == ConnectionStateReconnecting {
		d.teardownForReconnect(runCtx)
	}

	<-d.attempting

	backoff := reconnectInitialBackoff

	for {
		err := d.retry(runCtx)
		if err == nil {
			return true
		}

		if errors.Is(err, errDaemonConnectionClosed) {
			return false
		}

		slog.WarnContext(runCtx, "reconnect attempt failed, retrying",
			"destination", d.connector.Destination(), "backoff", backoff)

		select {
		case <-time.After(backoff):
			backoff = min(backoff*2, reconnectMaxBackoff) //nolint:mnd // exponential backoff doubling
		case <-runCtx.Done():
			return false
		}
	}
}

// monitor starts command discovery on the remote daemon.
// No-op if already monitoring.
func (d *remoteDaemon) monitor() {
	d.mu.Lock()

	if d.cancelMonitor != nil {
		d.mu.Unlock()

		return
	}

	d.activeWorkers.Add(1)

	cancelCtx, cancelMonitor := context.WithCancel(d.runCtx)
	d.cancelMonitor = cancelMonitor
	d.mu.Unlock()

	go func() {
		defer d.activeWorkers.Done()

		cc, err := d.lockedRemoteClientConn()
		if err != nil {
			return
		}

		remClient := graftv1.NewGraftServiceClient(cc)

		var directories []string
		if roots := d.remoteRoots.Load(); roots != nil {
			directories = *roots
		}

		commandsClient, err := remClient.DiscoverCommands(cancelCtx, &graftv1.DiscoverCommandsRequest{
			Directories: directories,
		})
		if err != nil {
			slog.ErrorContext(cancelCtx, "error starting DiscoverCommands", "error", err)

			return
		}

		for {
			resp, err := commandsClient.Recv()
			if err != nil {
				if !IsCanceledError(err) {
					slog.ErrorContext(cancelCtx, "error receiving DiscoverCommands", "error", err)
				}

				return
			}

			clonedResp := proto.CloneOf(resp)
			d.availableCommands.Store(&clonedResp.Commands)

			cmdsByDir := make(map[string][]string, len(clonedResp.GetCommandsByDirectory()))
			for dir, cmds := range clonedResp.GetCommandsByDirectory() {
				cmdsByDir[dir] = cmds.GetCommands()
			}

			d.availableCommandsByDirectory.Store(&cmdsByDir)
		}
	}()
}

// restartMonitor starts command discovery again, for other remote roots, if it runs.
func (d *remoteDaemon) restartMonitor() {
	d.mu.Lock()
	cancel := d.cancelMonitor
	d.cancelMonitor = nil
	closed := d.closed
	d.mu.Unlock()

	if cancel == nil {
		return
	}

	cancel()

	if !closed {
		d.monitor()
	}
}

// monitorPorts starts port watching and forwarding on the remote daemon.
// No-op if already monitoring.
func (d *remoteDaemon) monitorPorts() {
	d.mu.Lock()

	if d.cancelMonitorPort != nil {
		d.mu.Unlock()

		return
	}

	d.activeWorkers.Add(1)

	cancelCtx, cancelMonitorPort := context.WithCancel(d.runCtx)
	d.cancelMonitorPort = cancelMonitorPort
	d.mu.Unlock()

	go func() {
		defer d.activeWorkers.Done()

		d.watchAndForwardPorts(cancelCtx)
	}()
}

// agentForwardEntry tracks one connection's active agent forward: its cancel
// func plus the generation it was registered under (see endAgentForwardGen).
type agentForwardEntry struct {
	cancel context.CancelFunc
	gen    uint64
}

// agentForwardBaseBackoff and agentForwardMaxBackoff bound the retry cadence
// for a failed agent forward. The reconcile loop calls startAgentForward
// every second; without a backoff, a forward that fails fast (rejected by
// the remote, a dangling SSH_AUTH_SOCK) busy-loops errors (~146k errors at
// ~120/min in production). Variables for tests.
var (
	agentForwardBaseBackoff = time.Second
	agentForwardMaxBackoff  = 30 * time.Second
)

// agentForwardBackoffFor returns how long a connection's forward slot stays
// held after its failures-th consecutive failure, doubling from the base and
// capping at the max. The held slot is what rate-limits retries: reconcile
// ticks no-op while it's occupied.
func agentForwardBackoffFor(failures int) time.Duration {
	shift := min(failures-1, 5)

	backoff := min(agentForwardBaseBackoff<<shift, agentForwardMaxBackoff)

	return backoff
}

// tryBeginAgentForward atomically checks whether an agent forward is already
// active for connName and, if not, reserves the slot and returns a context
// tied to it plus the generation it was registered under. Forwarding is
// keyed per connection name (not just per remoteDaemon) because multiple
// Connections can share one remote daemon process with different
// ForwardAgent settings; without this per-key guard, two Connections would
// fight over a single shared forwarding slot.
func (d *remoteDaemon) tryBeginAgentForward(connName string) (context.Context, uint64, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.closed {
		return nil, 0, false
	}

	if _, active := d.agentForwards[connName]; active {
		return nil, 0, false
	}

	ctx, cancel := context.WithCancel(d.runCtx)
	d.agentForwardGen++
	gen := d.agentForwardGen

	if d.agentForwards == nil {
		d.agentForwards = map[string]agentForwardEntry{}
	}

	d.agentForwards[connName] = agentForwardEntry{cancel: cancel, gen: gen}

	return ctx, gen, true
}

// endAgentForward unconditionally tears down whatever agent forward is
// currently active for connName, regardless of generation (used for
// explicit stop requests, e.g. stopAgentForward). No-op if connName isn't
// currently forwarding.
func (d *remoteDaemon) endAgentForward(connName string) {
	d.mu.Lock()
	entry, active := d.agentForwards[connName]

	if active {
		delete(d.agentForwards, connName)
	}

	// An explicit stop/start cycle restarts the backoff from the base.
	delete(d.agentForwardFailures, connName)
	d.mu.Unlock()

	if active {
		entry.cancel()
	}
}

// holdAgentForwardBackoff records a forward failure for connName and holds
// its slot for the resulting backoff window, so the reconcile loop's
// every-second startAgentForward calls no-op instead of hot-looping
// restarts. The wait yields early on cancellation (explicit stop or daemon
// teardown); the worker's endAgentForwardGen then releases the slot.
func (d *remoteDaemon) holdAgentForwardBackoff(ctx context.Context, connName string) {
	// An explicit stop (or daemon teardown) racing the failure already
	// canceled this forward's context and cleared any failure record; don't
	// re-record one behind it, or the next start begins at a doubled backoff.
	if ctx.Err() != nil {
		return
	}

	d.mu.Lock()

	if d.agentForwardFailures == nil {
		d.agentForwardFailures = map[string]int{}
	}

	d.agentForwardFailures[connName]++
	failures := d.agentForwardFailures[connName]
	d.mu.Unlock()

	timer := time.NewTimer(agentForwardBackoffFor(failures))
	defer timer.Stop()

	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// resetAgentForwardBackoff clears connName's failure count after a forward
// ended cleanly, so the next failure's backoff starts from the base.
func (d *remoteDaemon) resetAgentForwardBackoff(connName string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	delete(d.agentForwardFailures, connName)
}

// endAgentForwardGen clears connName's forward only if it's still the one
// tagged with gen. A worker started by startAgentForward calls this (rather
// than endAgentForward) when its ForwardSSHAgent call returns, so that a slow
// worker whose forward was already stopped can't tear down a newer forward
// registered for the same connName in the meantime (ABA).
func (d *remoteDaemon) endAgentForwardGen(connName string, gen uint64) {
	d.mu.Lock()

	entry, active := d.agentForwards[connName]
	if !active || entry.gen != gen {
		d.mu.Unlock()

		return
	}

	delete(d.agentForwards, connName)
	d.mu.Unlock()

	entry.cancel()
}

// startAgentForward begins forwarding the local SSH agent to the remote
// daemon on connName's behalf, in the background, for as long as the daemon
// lives (or until stopAgentForward(connName) is called). No-op if a forward
// for connName is already active.
func (d *remoteDaemon) startAgentForward(connName string) {
	ctx, gen, started := d.tryBeginAgentForward(connName)
	if !started {
		return
	}

	d.activeWorkers.Go(func() {
		if err := d.ForwardSSHAgent(ctx, connName); err != nil && !IsCanceledError(err) {
			slog.ErrorContext(ctx, "ssh agent forward ended", "connection", connName, "error", err)
			d.holdAgentForwardBackoff(ctx, connName)
		} else {
			d.resetAgentForwardBackoff(connName)
		}

		d.endAgentForwardGen(connName, gen)
	})
}

// stopAgentForward tears down connName's active agent forward, if any.
func (d *remoteDaemon) stopAgentForward(connName string) {
	d.endAgentForward(connName)
}

// ForwardSSHAgent relays the local SSH agent (dialed via SSH_AUTH_SOCK) to
// this daemon's remote counterpart for the lifetime of ctx, scoped to
// connName so the remote daemon can serve it only to commands running
// through that connection (see StartCommand.origin_connection_name and
// server_grpc_command.go's matching lookup). Blocks until ctx is canceled or
// the underlying stream fails.
func (d *remoteDaemon) ForwardSSHAgent(ctx context.Context, connName string) error {
	cc, err := d.lockedRemoteClientConn()
	if err != nil {
		return err
	}

	remClient := graftv1.NewGraftServiceClient(cc)

	sshAgentClient, err := remClient.ForwardSSHAgent(ctx)
	if err != nil {
		return errors.Wrap(err)
	}

	if sendErr := sshAgentClient.Send(&graftv1.ForwardSSHAgentRequest{ConnectionName: connName}); sendErr != nil {
		return errors.Wrap(sendErr)
	}

	conn, err := dialSSHAgent(ctx)
	if err != nil {
		// Return the error (rather than logging and swallowing it) so the
		// caller's backoff path rate-limits the retry; a dangling or missing
		// SSH_AUTH_SOCK otherwise busy-loops once per reconcile tick.
		return err
	}

	sock := &sshAgentConn{ctx: ctx, conn: conn}
	defer sock.Close()

	sockAgent := agent.NewClient(sock)

	localToRemoteConn := newForwardSSHAgentStreamClientWrapper(sshAgentClient)

	return errors.Wrap(agent.ServeAgent(sockAgent, localToRemoteConn))
}

func (d *remoteDaemon) watchAndForwardPorts(ctx context.Context) {
	cc, err := d.lockedRemoteClientConn()
	if err != nil {
		return
	}

	remClient := graftv1.NewGraftServiceClient(cc)

	backoff := time.Second

	const maxBackoff = 30 * time.Second

	for {
		start := time.Now()

		err := d.runPortWatchStream(ctx, remClient)

		if IsCanceledError(err) {
			return
		}

		d.mu.Lock()
		closed := d.closed
		d.mu.Unlock()

		if closed {
			return
		}

		if time.Since(start) > maxBackoff {
			backoff = time.Second
		}

		slog.WarnContext(ctx, "port watch stream failed, reconnecting", "error", err, "backoff", backoff)

		select {
		case <-time.After(backoff):
			backoff = min(backoff*2, maxBackoff) //nolint:mnd // exponential backoff doubling
		case <-ctx.Done():
			return
		}
	}
}

func (d *remoteDaemon) runPortWatchStream(
	ctx context.Context,
	remClient graftv1.GraftServiceClient,
) error {
	watchClient, err := remClient.WatchPorts(ctx, &graftv1.WatchPortsRequest{})
	if err != nil {
		return errors.Wrap(err)
	}

	type recvResult struct {
		resp *graftv1.WatchPortsResponse
		err  error
	}

	recvCh := make(chan recvResult, 1)

	go func() {
		for {
			resp, recvErr := watchClient.Recv()
			recvCh <- recvResult{resp, recvErr}

			if recvErr != nil {
				return
			}
		}
	}()

	const conflictRetryInterval = 3 * time.Second

	conflictRetry := time.NewTicker(conflictRetryInterval)
	defer conflictRetry.Stop()

	var lastPorts []*graftv1.PortInfo

	for {
		select {
		case result := <-recvCh:
			if result.err != nil {
				return errors.Wrap(result.err)
			}

			lastPorts = result.resp.GetPorts()
			d.reconcilePortForwards(ctx, lastPorts)
		case <-conflictRetry.C:
			if lastPorts != nil && d.needsPortReconciliation() {
				d.reconcilePortForwards(ctx, lastPorts)
			}
		case <-ctx.Done():
			return nil
		}
	}
}

// needsPortReconciliation returns whether there can be something to do though the remote ports are the same.
func (d *remoteDaemon) needsPortReconciliation() bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.explicitPortRemoved {
		return true
	}

	for _, fwd := range d.portForwards {
		if fwd.conflict {
			return true
		}
	}

	return false
}

// reconcilePortForwards is only called serially from the single runPortWatchStream goroutine.
//
//nolint:gocognit // reconciliation logic with explicit port injection is inherently branchy
func (d *remoteDaemon) reconcilePortForwards(ctx context.Context, remotePorts []*graftv1.PortInfo) {
	d.forwardsMu.Lock()
	defer d.forwardsMu.Unlock()

	d.mu.Lock()

	d.explicitPortRemoved = false

	remoteSet := make(map[string]*graftv1.PortInfo, len(remotePorts))
	for _, p := range remotePorts {
		// The protocol is shown to the user and to agents, so it must not be any text the remote likes.
		if p.GetProtocol() != ProtocolTCP && p.GetProtocol() != ProtocolUDP {
			continue
		}

		remoteSet[portForwardKey(p.GetProtocol(), p.GetPort())] = p
	}

	// Inject explicit ports so they are never torn down by auto-detection disappearing.
	for key, spec := range d.explicitPorts {
		if _, ok := remoteSet[key]; !ok {
			host := loopbackIPv4
			if fwd, ok := d.portForwards[key]; ok {
				host = fwd.host
			}

			remoteSet[key] = &graftv1.PortInfo{
				Port:     spec.RemotePort,
				Host:     host,
				Protocol: spec.EffectiveProtocol(),
			}
		}
	}

	for key, fwd := range d.portForwards {
		// A program that restarted can listen on another address, and gets a new forward below.
		if p, ok := remoteSet[key]; !ok || dialableHost(p.GetHost()) != fwd.host {
			slog.InfoContext(ctx, "stopping port forward", "protocol", fwd.protocol, "port", fwd.remotePort)

			fwd.close()
			delete(d.portForwards, key)
		}
	}

	type portToStart struct {
		info *graftv1.PortInfo
		opts []portForwardOption
	}

	// explicitOptsForKey returns port forward options if the key corresponds to an explicit forward.
	// Must be called under d.mu.
	explicitOptsForKey := func(key string) []portForwardOption {
		spec, isExplicit := d.explicitPorts[key]
		if !isExplicit {
			return nil
		}

		return []portForwardOption{withLocalPort(spec.EffectiveLocalPort()), withExplicit()}
	}

	toStart := map[string]portToStart{}

	for key, fwd := range d.portForwards {
		if !fwd.conflict {
			continue
		}

		if p, ok := remoteSet[key]; ok {
			fwd.close()
			delete(d.portForwards, key)

			toStart[key] = portToStart{info: p, opts: explicitOptsForKey(key)}
		}
	}

	for key, p := range remoteSet {
		if _, ok := d.portForwards[key]; ok {
			continue
		}

		if _, retrying := toStart[key]; !retrying {
			toStart[key] = portToStart{info: p, opts: explicitOptsForKey(key)}
		}
	}

	d.mu.Unlock()

	newForwards := make(map[string]*activePortForward, len(toStart))

	for key, pts := range toStart {
		newFwd := d.startPortForward(ctx, pts.info, pts.opts...)
		newForwards[key] = newFwd

		if !newFwd.conflict {
			slog.InfoContext(ctx, "forwarding port", "protocol", newFwd.protocol, "port", newFwd.remotePort,
				"localPort", newFwd.localPort, "explicit", newFwd.explicit)
		}
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	for key, fwd := range newForwards {
		if d.closed {
			fwd.stop()

			continue
		}

		d.portForwards[key] = fwd
	}
}

func (d *remoteDaemon) startPortForward(ctx context.Context, portInfo *graftv1.PortInfo, opts ...portForwardOption) *activePortForward {
	port := portInfo.GetPort()
	protocol := portInfo.GetProtocol()
	host := dialableHost(portInfo.GetHost())

	var pfo portForwardOptions
	for _, o := range opts {
		o(&pfo)
	}

	localPort := port
	if pfo.localPort != 0 {
		localPort = pfo.localPort
	}

	relayCtx, relayCancel := context.WithCancel(ctx)
	fwdCtx, cancel := context.WithCancel(relayCtx)

	fwd := &activePortForward{
		remotePort:  port,
		localPort:   localPort,
		protocol:    protocol,
		host:        host,
		cancel:      cancel,
		relayCancel: relayCancel,
		explicit:    pfo.explicit,
	}

	if conflict, reason := probePortConflict(protocol, localPort); conflict {
		fwd.conflict = true
		fwd.conflictReason = reason

		cancel()
		relayCancel()

		return fwd
	}

	if protocol == "udp" {
		addr, err := net.ResolveUDPAddr("udp", fmt.Sprintf("127.0.0.1:%d", localPort))
		if err != nil {
			fwd.conflict = true
			fwd.conflictReason = err.Error()

			cancel()
			relayCancel()

			return fwd
		}

		udpConn, err := net.ListenUDP("udp", addr)
		if err != nil {
			fwd.conflict = true
			fwd.conflictReason = portConflictReason(localPort, err)

			cancel()
			relayCancel()

			return fwd
		}

		fwd.listener = udpConn

		d.activeWorkers.Go(func() {
			defer udpConn.Close()

			d.handleUDPForward(relayCtx, fwdCtx, udpConn, host, port)
		})

		return fwd
	}

	// TCP
	var lc net.ListenConfig

	listener, err := lc.Listen(fwdCtx, "tcp", fmt.Sprintf("127.0.0.1:%d", localPort))
	if err != nil {
		fwd.conflict = true
		fwd.conflictReason = portConflictReason(localPort, err)

		cancel()
		relayCancel()

		return fwd
	}

	fwd.listener = listener

	d.activeWorkers.Go(func() {
		defer listener.Close()

		d.handleTCPForward(relayCtx, fwdCtx, listener, host, port)
	})

	return fwd
}

func (d *remoteDaemon) handleTCPForward(
	relayCtx context.Context,
	listenerCtx context.Context,
	listener net.Listener,
	host string,
	port uint32,
) {
	d.activeWorkers.Go(func() {
		<-listenerCtx.Done()
		listener.Close()
	})

	for {
		localConn, err := listener.Accept()
		if err != nil {
			return
		}

		d.activeWorkers.Go(func() {
			defer localConn.Close()

			d.relayTCPConnection(relayCtx, localConn, host, port)
		})
	}
}

//nolint:gocognit,cyclop // bidirectional relay inherently has branching
func (d *remoteDaemon) relayTCPConnection(ctx context.Context, localConn net.Conn, host string, port uint32) {
	cc, err := d.lockedRemoteClientConn()
	if err != nil {
		return
	}

	remClient := graftv1.NewGraftServiceClient(cc)

	streamCtx, streamCancel := context.WithCancel(ctx)
	defer streamCancel()

	stream, err := remClient.ForwardPort(streamCtx)
	if err != nil {
		slog.ErrorContext(ctx, "error opening ForwardPort stream", "error", err)

		return
	}

	if err := stream.Send(&graftv1.ForwardPortRequest{
		Data: &graftv1.ForwardPortRequest_Start{
			Start: &graftv1.ForwardPortStart{
				Port:     port,
				Host:     host,
				Protocol: "tcp",
			},
		},
	}); err != nil {
		slog.ErrorContext(ctx, "error sending ForwardPortStart", "error", err)

		return
	}

	errCh := make(chan error, 2) //nolint:mnd // two directions

	// local -> gRPC
	go func() {
		buf := make([]byte, 32*1024)

		for {
			n, readErr := localConn.Read(buf)
			if n > 0 {
				if sendErr := stream.Send(&graftv1.ForwardPortRequest{
					Data: &graftv1.ForwardPortRequest_Payload{
						Payload: buf[:n],
					},
				}); sendErr != nil {
					errCh <- sendErr

					return
				}
			}

			if readErr != nil {
				if errors.Is(readErr, io.EOF) {
					if closeErr := stream.CloseSend(); closeErr != nil {
						errCh <- closeErr

						return
					}

					errCh <- nil
				} else {
					errCh <- readErr
				}

				return
			}
		}
	}()

	// gRPC -> local
	go func() {
		for {
			resp, recvErr := stream.Recv()
			if recvErr != nil {
				if errors.Is(recvErr, io.EOF) {
					if tc, ok := localConn.(*net.TCPConn); ok {
						tc.CloseWrite() //nolint:errcheck // best-effort half-close
					}

					errCh <- nil
				} else {
					errCh <- recvErr
				}

				return
			}

			if len(resp.GetPayload()) > 0 {
				if _, writeErr := localConn.Write(resp.GetPayload()); writeErr != nil {
					errCh <- writeErr

					return
				}
			}
		}
	}()

	err1 := <-errCh
	if err1 != nil {
		localConn.Close()
		streamCancel()

		<-errCh

		slog.ErrorContext(ctx, "relay error", "error", err1)

		return
	}

	err2 := <-errCh
	if err2 != nil {
		slog.ErrorContext(ctx, "relay error", "error", err2)
	}
}

// udpSession tracks a per-client-address UDP relay stream.
type udpSession struct {
	stream   graftv1.GraftService_ForwardPortClient
	lastUsed time.Time
	cancel   context.CancelFunc
}

const udpSessionTimeout = 30 * time.Second

//nolint:gocognit,cyclop // UDP session management inherently has branching
func (d *remoteDaemon) handleUDPForward(
	relayCtx context.Context,
	listenerCtx context.Context,
	udpConn *net.UDPConn,
	host string,
	port uint32,
) {
	d.activeWorkers.Go(func() {
		<-listenerCtx.Done()
		udpConn.Close()
	})

	sessions := map[string]*udpSession{}

	var sessionsMu sync.Mutex

	d.activeWorkers.Go(func() {
		ticker := time.NewTicker(udpSessionTimeout / 2) //nolint:mnd // reap at half the timeout
		defer ticker.Stop()

		for {
			select {
			case <-listenerCtx.Done():
				sessionsMu.Lock()

				for _, s := range sessions {
					s.cancel()
				}

				sessions = map[string]*udpSession{}

				sessionsMu.Unlock()

				return
			case <-ticker.C:
				sessionsMu.Lock()

				now := time.Now()
				for key, s := range sessions {
					if now.Sub(s.lastUsed) > udpSessionTimeout {
						s.cancel()
						delete(sessions, key)
					}
				}

				sessionsMu.Unlock()
			}
		}
	})

	buf := make([]byte, 65535)

	for {
		n, clientAddr, err := udpConn.ReadFromUDP(buf)
		if err != nil {
			return
		}

		payload := make([]byte, n)
		copy(payload, buf[:n])

		sessionKey := clientAddr.String()

		sessionsMu.Lock()

		sess, ok := sessions[sessionKey]

		if ok {
			sess.lastUsed = time.Now()
		}

		sessionsMu.Unlock()

		if ok {
			if sendErr := sess.stream.Send(&graftv1.ForwardPortRequest{
				Data: &graftv1.ForwardPortRequest_Payload{
					Payload: payload,
				},
			}); sendErr != nil {
				sess.cancel()
				sessionsMu.Lock()
				delete(sessions, sessionKey)
				sessionsMu.Unlock()

				ok = false
			}
		}

		if !ok {
			sess = d.startUDPSession(relayCtx, udpConn, clientAddr, host, port, payload)
			if sess == nil {
				continue
			}

			sessionsMu.Lock()

			sessions[sessionKey] = sess

			sessionsMu.Unlock()

			d.activeWorkers.Go(func() {
				defer func() {
					sess.cancel()
					sessionsMu.Lock()
					delete(sessions, sessionKey)
					sessionsMu.Unlock()
				}()

				for {
					resp, recvErr := sess.stream.Recv()
					if recvErr != nil {
						return
					}

					if _, writeErr := udpConn.WriteToUDP(resp.GetPayload(), clientAddr); writeErr != nil {
						return
					}
				}
			})
		}
	}
}

func (d *remoteDaemon) startUDPSession(
	ctx context.Context,
	_ *net.UDPConn,
	_ *net.UDPAddr,
	host string,
	port uint32,
	initialPayload []byte,
) *udpSession {
	cc, err := d.lockedRemoteClientConn()
	if err != nil {
		return nil
	}

	remClient := graftv1.NewGraftServiceClient(cc)

	sessCtx, sessCancel := context.WithCancel(ctx)

	stream, err := remClient.ForwardPort(sessCtx)
	if err != nil {
		if !IsCanceledError(err) {
			slog.ErrorContext(ctx, "error opening ForwardPort stream for UDP", "error", err)
		}

		sessCancel()

		return nil
	}

	if err := stream.Send(&graftv1.ForwardPortRequest{
		Data: &graftv1.ForwardPortRequest_Start{
			Start: &graftv1.ForwardPortStart{
				Port:     port,
				Host:     host,
				Protocol: "udp",
			},
		},
	}); err != nil {
		sessCancel()

		return nil
	}

	if err := stream.Send(&graftv1.ForwardPortRequest{
		Data: &graftv1.ForwardPortRequest_Payload{
			Payload: initialPayload,
		},
	}); err != nil {
		sessCancel()

		return nil
	}

	return &udpSession{
		stream:   stream,
		lastUsed: time.Now(),
		cancel:   sessCancel,
	}
}

// DumpLogs dumps all found daemon logs in a single round-trip.
func (d *remoteDaemon) DumpLogs(ctx context.Context) (string, string, error) {
	logsPath, err := DaemonLogsPathForRemote(d.HomeDir())
	if err != nil {
		return "", "", err
	}

	outLogPath := filepath.Join(logsPath, "out.log")
	errLogPath := filepath.Join(logsPath, "error.log")

	const separator = "---GRAFT_LOG_SEPARATOR---"

	combined, err := d.connector.RunOneShotCommand(ctx,
		"cat "+QuotePathForShell(outLogPath)+" 2>/dev/null; echo '"+separator+"'; cat "+QuotePathForShell(errLogPath)+" 2>/dev/null")
	if err != nil {
		return "", "", errors.WrapPrefix(err, "error getting daemon logs")
	}

	parts := strings.SplitN(combined, separator+"\n", 2)
	outLogs := parts[0]

	var errLogs string
	if len(parts) > 1 {
		errLogs = parts[1]
	}

	return outLogs, errLogs, nil
}

// hasExplicitPortForward returns whether the remote port of spec is forwarded to its local port, as the user requested.
func (d *remoteDaemon) hasExplicitPortForward(spec PortForwardSpec) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.explicitPorts[spec.key()] == spec
}

// Close tears down the daemon. Shutdown ordering:
//  1. Cancel monitor and all port forward listener contexts.
//  2. Cancel all relay contexts.
//  3. Close the remote gRPC connection.
//  4. Close the connector (SSH/Docker transport).
//  5. Wait for all active worker goroutines to finish.
func (d *remoteDaemon) Close() error {
	d.mu.Lock()

	if d.closed {
		d.mu.Unlock()

		return nil
	}

	d.closed = true
	d.cancelAttempts(errors.Wrap(errDaemonConnectionClosed))
	d.state = ConnectionStateClosed

	remoteConn := d.remoteConn
	if d.cancelMonitor != nil {
		d.cancelMonitor()
	}

	if d.cancelMonitorPort != nil {
		d.cancelMonitorPort()
	}

	for _, entry := range d.agentForwards {
		entry.cancel()
	}

	for key, fwd := range d.portForwards {
		fwd.cancel()
		fwd.relayCancel()
		delete(d.portForwards, key)
	}

	d.mu.Unlock()

	defer d.activeWorkers.Wait()

	var remoteCloseErr error
	if remoteConn != nil {
		remoteCloseErr = remoteConn.Close()
	}

	return errors.Join(remoteCloseErr, d.connector.Close())
}

// Destroy closes the daemon and deinitializes the remote (e.g. removes Docker container).
func (d *remoteDaemon) Destroy(ctx context.Context) error {
	closeErr := d.Close()

	d.mu.Lock()
	initDone := d.initDone
	d.mu.Unlock()

	// An attempt that is still running could make a container after this has looked for one.
	if initDone != nil {
		<-initDone
	}

	d.attempting <- struct{}{}

	defer func() { <-d.attempting }()

	return errors.Join(d.connector.DeinitializeRemote(ctx), closeErr)
}

var errDetectingOSArch = errors.NewBare("unable to detect destination operating system and architecture")

// parseDetectedOS normalizes a `uname -s` output into a known OS string.
func parseDetectedOS(raw string) (string, error) {
	switch foundOS := strings.ToLower(strings.TrimSpace(raw)); foundOS {
	case osLinux:
		return osLinux, nil
	case osDarwin:
		return osDarwin, nil
	default:
		return "", errors.WrapSuffix(errDetectingOSArch, "found "+foundOS)
	}
}

// parseDetectedArch normalizes a `uname -m` output into a known architecture string.
func parseDetectedArch(raw string) (string, error) {
	switch foundArch := strings.ToLower(strings.TrimSpace(raw)); foundArch {
	case "x86_64", "amd64":
		return "amd64", nil
	case "aarch64", "arm64":
		return "arm64", nil
	default:
		return "", errors.WrapSuffix(errDetectingOSArch, "found "+foundArch)
	}
}

// discoverRemote runs remote detection commands to determine OS, arch, and home directory
// in a single round-trip.
func discoverRemote(ctx context.Context, connector DoctorRemoteConnector) (discoveryInfo, error) {
	// Combine three commands into one to avoid 3 sequential round-trips.
	output, err := connector.RunOneShotCommand(ctx, unameOSCmd+" && "+unameArchCmd+" && "+homeDirCmd)
	if err != nil {
		return discoveryInfo{}, errors.WrapPrefix(err, "error detecting remote environment")
	}

	lines := strings.Split(strings.TrimSpace(output), "\n")
	if len(lines) < 3 { //nolint:mnd // expecting OS, arch, home
		return discoveryInfo{}, errors.Errorf(
			"expected 3 lines from remote detection, got %d: %q", len(lines), reasonText(output))
	}

	detOS, err := parseDetectedOS(lines[0])
	if err != nil {
		return discoveryInfo{}, err
	}

	detArch, err := parseDetectedArch(lines[1])
	if err != nil {
		return discoveryInfo{}, err
	}

	homeDir := strings.TrimSpace(lines[2])

	remoteSocketPath, err := DaemonSocketPathForRemote(homeDir, connector.Identity())
	if err != nil {
		return discoveryInfo{}, err
	}

	return discoveryInfo{
		OS:               detOS,
		Arch:             detArch,
		HomeDir:          homeDir,
		RemoteSocketPath: remoteSocketPath,
	}, nil
}

func portForwardKey(protocol string, port uint32) string {
	return protocol + ":" + strconv.FormatUint(uint64(port), 10)
}

// probePortConflict checks whether a port is already in use locally, or may not be used. It does not connect to the program
// that has it, which would be asked again and again otherwise.
func probePortConflict(protocol string, port uint32) (bool, string) {
	err := bindTCPPort(port)

	if protocol == ProtocolUDP {
		var probe net.PacketConn
		if probe, err = (&net.ListenConfig{}).ListenPacket(context.Background(), "udp", fmt.Sprintf(":%d", port)); err == nil {
			err = probe.Close()
		}
	}

	if err != nil {
		return true, portConflictReason(port, err)
	}

	return false, ""
}

// portConflictReason says why listening on a local port failed.
func portConflictReason(port uint32, err error) string {
	if errors.Is(err, os.ErrPermission) {
		return fmt.Sprintf("no permission to listen on local port %d, use one above 1023 such as in 8080:80", port)
	}

	return fmt.Sprintf("port %d already in use locally", port)
}

// bindTCPPort returns an error if a program has the local port, without listening on it.
func bindTCPPort(port uint32) error {
	addresses := [][4]byte{{127, 0, 0, 1}}

	// macOS lets graft listen on 127.0.0.1 and take the connections of a program that listens on all addresses.
	if runtime.GOOS == osDarwin {
		addresses = append(addresses, [4]byte{})
	}

	for _, address := range addresses {
		// A command that starts meanwhile must not inherit it.
		syscall.ForkLock.RLock()

		fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
		if err == nil {
			syscall.CloseOnExec(fd)
		}

		syscall.ForkLock.RUnlock()

		if err != nil {
			return errors.Wrap(err)
		}

		// As Go does when it listens, so that connections that have ended do not count.
		err = syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
		if err == nil {
			err = syscall.Bind(fd, &syscall.SockaddrInet4{Port: int(port), Addr: address})
		}

		if err = errors.Join(err, syscall.Close(fd)); err != nil {
			return errors.Wrap(err)
		}
	}

	return nil
}
