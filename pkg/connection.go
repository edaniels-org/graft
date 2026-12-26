package graft

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"hash/fnv"
	"log/slog"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mutagen-io/mutagen/pkg/selection"
	"github.com/mutagen-io/mutagen/pkg/synchronization"
	"github.com/mutagen-io/mutagen/pkg/synchronization/core"
	"github.com/mutagen-io/mutagen/pkg/synchronization/core/ignore"
	urlpkg "github.com/mutagen-io/mutagen/pkg/url"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
	"github.com/edaniels/graft/pkg/embedded"
)

// various paths and commands.
const (
	defaultShellPath = "/bin/sh"
	homeDirCmd       = "printenv HOME"
	unameOSCmd       = "uname -s"
	unameArchCmd     = "uname -m"
)

type activeSync struct {
	destination string
	closeFunc   func()
	// syncGit records whether the intent enables the .git replica session.
	// gitCloseFunc pauses that session; it is nil when the replica is
	// disabled.
	syncGit      bool
	gitCloseFunc func()
	// defaultFileMode/defaultDirectoryMode record the intent's explicit
	// remote mode overrides ("" when graft's defaults apply); used to detect
	// configuration changes that require recreating the sessions.
	defaultFileMode      string
	defaultDirectoryMode string
	// syncInclude records the intent's syncInclude override patterns; used to
	// detect changes that require recreating the session (they alter the
	// assembled ignore list).
	syncInclude []string
}

func (s activeSync) intent(fromLocal string) SynchronizationIntent {
	return SynchronizationIntent{
		FromLocal:            fromLocal,
		ToRemote:             s.destination,
		SyncGit:              s.syncGit,
		SyncInclude:          s.syncInclude,
		DefaultFileMode:      s.defaultFileMode,
		DefaultDirectoryMode: s.defaultDirectoryMode,
	}
}

// inheritModesInto fills an intent's empty modes from the active sync's
// recorded modes, and empty includes too. Empty means "no opinion": a bare graft sync (or a .git
// replica flip) must not reset modes configured elsewhere.
func (s activeSync) inheritModesInto(intent *SynchronizationIntent) {
	if intent.DefaultFileMode == "" {
		intent.DefaultFileMode = s.defaultFileMode
	}

	if intent.DefaultDirectoryMode == "" {
		intent.DefaultDirectoryMode = s.defaultDirectoryMode
	}

	if len(intent.SyncInclude) == 0 {
		intent.SyncInclude = s.syncInclude
	}
}

// Connection is a lightweight per-connection wrapper around a shared remoteDaemon.
// It holds per-connection metadata (name, roots, forward intents, synchronizations)
// and derives its state from the daemon.
type Connection struct {
	// daemon is atomic (not guarded by mu) so the mutagen sync protocol
	// resolver can reach it from within syncManager.Create/Resume without
	// taking any connection lock (mutagen connects endpoints synchronously on
	// the caller's goroutine).
	daemon atomic.Pointer[remoteDaemon]

	name       string
	localRoot  string
	remoteRoot string
	background bool

	// savedSyncs are the synchronizations in the config when the daemon started, and those of forgetSync. They tell
	// where a local directory is on the remote until the synchronizations are established.
	savedSyncs []SynchronizationIntentConfig

	// syncMu serializes sync setup and root changes for their full duration,
	// including slow local file reads and remote I/O. It is taken before mu,
	// and mu itself is only held briefly, so readers (status, cwd matching)
	// never wait behind sync I/O.
	syncMu contextMutex

	// closing ends when the connection starts to close, at the latest in Close.
	closing context.Context //nolint:containedctx // self-owned
	close   context.CancelCauseFunc

	// reconciling is set while the reconcile loop works on the connection.
	reconciling atomic.Bool

	mu               sync.Mutex
	stateHash        uint32
	closed           bool
	fwdList          []ForwardCommandIntent
	envFwdList       []string
	synchronizations map[string]activeSync
	// failedSyncs are the synchronizations that could not be set up, by local directory, until they are.
	failedSyncs map[string]*graftv1.SyncStatus
	// awaitedSync is set from before the connection is up until its first sync is, if one was announced.
	awaitedSync *announcedSync
	// requested is the destination that was asked for, before the ssh config resolved it. Guarded by the
	// connMgrMu of the ConnectionManager.
	requested string
}

var errConnectionClosed = errors.NewBare("the connection was closed")

// newConnection creates a connection backed by the given daemon.
func newConnection(daemon *remoteDaemon, name, localRoot, remoteRoot string, background bool) *Connection {
	conn := &Connection{
		name:             name,
		localRoot:        localRoot,
		remoteRoot:       remoteRoot,
		background:       background,
		syncMu:           newContextMutex(),
		synchronizations: map[string]activeSync{},
		failedSyncs:      map[string]*graftv1.SyncStatus{},
	}
	conn.daemon.Store(daemon)
	conn.closing, conn.close = context.WithCancelCause(context.Background())

	return conn
}

// Background returns whether this is a background connection excluded from CWD-based auto-selection.
func (conn *Connection) Background() bool {
	return conn.background
}

// remoteServiceClient returns a service client against the connection's
// remote daemon.
func (conn *Connection) remoteServiceClient() (graftv1.GraftServiceClient, error) {
	cc, err := conn.lockedDaemon().lockedRemoteClientConn()
	if err != nil {
		return nil, err
	}

	return graftv1.NewGraftServiceClient(cc), nil
}

// RunCommand runs a command on the remote daemon.
func (conn *Connection) RunCommand(
	ctx context.Context,
	cwd string,
	shell bool,
	command string,
	arguments []string,
	extraEnv []string,
	sudo bool,
	allocatePty bool,
	redirectStdout, redirectStderr bool,
	persistence graftv1.CommandPersistence,
	name string,
	window *graftv1.WindowChange,
) (RunningCommand, error) {
	remClient, err := conn.remoteServiceClient()
	if err != nil {
		return nil, err
	}

	// The daemon can only end the command by its id, so a client that leaves earlier must not end the stream.
	streamCtx, cancelStream := context.WithCancel(context.WithoutCancel(ctx))

	runClient, err := remClient.RunCommand(streamCtx)
	if err != nil {
		cancelStream()

		return nil, errors.Wrap(err)
	}

	sendErr := runClient.Send(&graftv1.RunCommandRequest{
		Data: &graftv1.RunCommandRequest_Start{
			Start: &graftv1.StartCommand{
				Cwd:                  cwd,
				Shell:                shell,
				ExactCommand:         true,
				Command:              command,
				Arguments:            arguments,
				ExtraEnv:             extraEnv,
				Sudo:                 sudo,
				AllocatePty:          allocatePty,
				RedirectStdout:       redirectStdout,
				RedirectStderr:       redirectStderr,
				Persistence:          persistence,
				OriginConnectionName: conn.Name(),
				Name:                 name,
				Window:               window,
			},
		},
	})
	if sendErr != nil {
		cancelStream()

		return nil, errors.Wrap(sendErr)
	}

	// Wait for the remote daemon to confirm the command is running.
	// This ensures the local daemon's own Started message truthfully means
	// the command is running end-to-end.
	resp, err := runClient.Recv()

	context.AfterFunc(ctx, cancelStream)

	if err != nil {
		return nil, errors.Wrap(err)
	}

	started, ok := resp.GetData().(*graftv1.RunCommandResponse_Started)
	if !ok {
		return nil, errors.New("expected CommandStarted response from remote daemon")
	}

	commandID, persistence := started.Started.GetCommandId(), started.Started.GetPersistence()

	// A client that left by now does not know that the command runs, so a kept one ends too.
	if ctx.Err() != nil {
		persistence = graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL
	}

	runningCmd := newResumableRemoteRunningCommand(
		ctx, runClient, started.Started.GetAcceptsStdinEof(), commandID, conn.Name(), conn.reattachFunc(commandID), 0, 0,
		conn.deliberateDetachFunc(commandID, persistence), started.Started.GetStdinOffset(),
	)
	runningCmd.name = started.Started.GetName()

	return runningCmd, nil
}

// deliberateDetachFunc returns a hook (nil unless the command is
// kill-policy) that gracefully kills the command once its client has
// deliberately gone away. The remote daemon alone cannot distinguish a client
// exit from a transport break, so without this explicit goodbye it would
// keep the command alive for its whole re-attach window.
func (conn *Connection) deliberateDetachFunc(
	commandID string,
	persistence graftv1.CommandPersistence,
) func() {
	if persistence != graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL || commandID == "" {
		return nil
	}

	return func() {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			remClient, err := conn.remoteServiceClient()
			if err != nil {
				return
			}

			if _, killErr := remClient.KillCommand(ctx, &graftv1.KillCommandRequest{
				CommandId: commandID,
				Escalate:  true,
			}); killErr != nil {
				slog.DebugContext(ctx, "error killing command after deliberate client exit",
					"command_id", commandID, "error", killErr)
			}
		}()
	}
}

// reattachFunc returns a single-attempt attach dialer for the given command;
// each call grabs the connection's current (possibly reconnected) transport.
func (conn *Connection) reattachFunc(commandID string) reattachFunc {
	return func(ctx context.Context, stdoutOffset, stderrOffset uint64) (
		runCommandStreamClient, *graftv1.CommandAttached, error,
	) {
		if state, _ := conn.State(); state == ConnectionStateClosed {
			// Removed connections never come back; end the resume loop
			// instead of retrying forever.
			return nil, nil, status.Error(codes.NotFound, "connection closed: "+conn.Name())
		}

		remClient, err := conn.remoteServiceClient()
		if err != nil {
			return nil, nil, err
		}

		runClient, err := remClient.RunCommand(ctx)
		if err != nil {
			return nil, nil, errors.Wrap(err)
		}

		if sendErr := runClient.Send(&graftv1.RunCommandRequest{
			Data: &graftv1.RunCommandRequest_Attach{
				Attach: &graftv1.AttachCommand{
					CommandId:    commandID,
					StdoutOffset: stdoutOffset,
					StderrOffset: stderrOffset,
				},
			},
		}); sendErr != nil {
			return nil, nil, errors.Wrap(sendErr)
		}

		resp, err := runClient.Recv()
		if err != nil {
			//nolint:wrapcheck // preserve the gRPC status (e.g. NotFound) for resume decisions
			return nil, nil, err
		}

		attached, ok := resp.GetData().(*graftv1.RunCommandResponse_Attached)
		if !ok {
			return nil, nil, errors.New("expected CommandAttached response from remote daemon")
		}

		return runClient, attached.Attached, nil
	}
}

// AttachCommand re-attaches to a managed command on the remote daemon,
// resuming output from the given offsets. The returned command is resumable
// across transport breaks like a freshly started one.
func (conn *Connection) AttachCommand(
	ctx context.Context,
	idOrName string,
	stdoutOffset, stderrOffset uint64,
) (RunningCommand, *graftv1.CommandAttached, error) {
	runClient, attached, err := conn.reattachFunc(idOrName)(ctx, stdoutOffset, stderrOffset)
	if err != nil {
		return nil, nil, err
	}

	// A later command can take over the name.
	commandID := attached.GetCommandId()

	runningCmd := newResumableRemoteRunningCommand(
		ctx, runClient, attached.GetAcceptsStdinEof(), commandID, conn.Name(), conn.reattachFunc(commandID),
		attached.GetStdoutReplayOffset(), attached.GetStderrReplayOffset(),
		conn.deliberateDetachFunc(commandID, attached.GetPersistence()), attached.GetStdinOffset(),
	)

	return runningCmd, attached, nil
}

// forwardSSHAgentStreamer and its wrappers below back remoteDaemon.ForwardSSHAgent;
// forwarding is a property of the shared remoteDaemon (not an individual Connection)
// since multiple Connections may share one remote daemon.

type forwardSSHAgentStreamer[ReadT binaryDataMessage] interface {
	Recv() (ReadT, error)
}

type forwardSSHAgentStreamWrapper[ReadT binaryDataMessage] struct {
	streamer forwardSSHAgentStreamer[ReadT]
	buf      bytes.Buffer
	send     func(data []byte) error
	close    func() error
}

func (w *forwardSSHAgentStreamWrapper[ReadT]) Read(p []byte) (int, error) {
	if w.buf.Len() != 0 {
		n, err := w.buf.Read(p)
		if err == nil {
			return n, nil
		}
	}

	resp, err := w.streamer.Recv()
	if err != nil {
		return 0, errors.Wrap(err)
	}

	_, err = w.buf.Write(resp.GetData())
	if err != nil {
		return 0, errors.Wrap(err)
	}

	return w.Read(p)
}

func (w *forwardSSHAgentStreamWrapper[ReadT]) Write(p []byte) (int, error) {
	err := w.send(p)
	if err != nil {
		return 0, err
	}

	return len(p), nil
}

func (w *forwardSSHAgentStreamWrapper[ReadT]) Close() error {
	return w.close()
}

func newForwardSSHAgentStreamClientWrapper(
	syncClient graftv1.GraftService_ForwardSSHAgentClient,
) *forwardSSHAgentStreamWrapper[*graftv1.ForwardSSHAgentResponse] {
	return &forwardSSHAgentStreamWrapper[*graftv1.ForwardSSHAgentResponse]{
		streamer: syncClient,
		send: func(data []byte) error {
			if err := syncClient.Send(&graftv1.ForwardSSHAgentRequest{Data: data}); err != nil {
				return errors.Wrap(err)
			}

			return nil
		},
		close: func() error {
			if err := syncClient.CloseSend(); err != nil {
				return errors.Wrap(err)
			}

			return nil
		},
	}
}

func newForwardSSHAgentStreamServerWrapper(
	syncServer graftv1.GraftService_ForwardSSHAgentServer,
) *forwardSSHAgentStreamWrapper[*graftv1.ForwardSSHAgentRequest] {
	return &forwardSSHAgentStreamWrapper[*graftv1.ForwardSSHAgentRequest]{
		streamer: syncServer,
		send: func(data []byte) error {
			if err := syncServer.Send(&graftv1.ForwardSSHAgentResponse{Data: data}); err != nil {
				return errors.Wrap(err)
			}

			return nil
		},
		close: func() error {
			return nil
		},
	}
}

// ForwardIntents returns the forward intents for this connection.
func (conn *Connection) ForwardIntents() []ForwardCommandIntent {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	return slices.Clone(conn.fwdList)
}

// UpdateForwardCommands adds to the commands a user wishes to forward. Commands already forwarded are kept once,
// and one that exists everywhere stays so.
func (conn *Connection) UpdateForwardCommands(commands []ForwardCommandIntent) {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	for _, command := range commands {
		narrow, everywhere := command, command
		narrow.Everywhere, everywhere.Everywhere = false, true

		if command.Everywhere {
			conn.fwdList = slices.DeleteFunc(conn.fwdList, func(intent ForwardCommandIntent) bool { return intent == narrow })
		} else if slices.Contains(conn.fwdList, everywhere) {
			continue
		}

		conn.fwdList = appendMissing(conn.fwdList, command)
	}
}

// RemoveForwardCommands removes the named commands from the forward list.
func (conn *Connection) RemoveForwardCommands(commands []string) {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	toRemove := make(map[string]struct{}, len(commands))
	for _, cmd := range commands {
		toRemove[cmd] = struct{}{}
	}

	conn.fwdList = slices.DeleteFunc(conn.fwdList, func(intent ForwardCommandIntent) bool {
		_, remove := toRemove[intent.Name]

		return remove
	})
}

// EnvForwardNames returns the environment variable names (or glob patterns)
// this connection forwards on every graft run.
func (conn *Connection) EnvForwardNames() []string {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	return slices.Clone(conn.envFwdList)
}

// UpdateEnvForward adds the given names/patterns to the env forward list, which keeps each once.
func (conn *Connection) UpdateEnvForward(names []string) {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	conn.envFwdList = appendMissing(conn.envFwdList, names...)
}

// RemoveEnvForward removes the named entries from the env forward list.
func (conn *Connection) RemoveEnvForward(names []string) {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	toRemove := make(map[string]struct{}, len(names))
	for _, name := range names {
		toRemove[name] = struct{}{}
	}

	conn.envFwdList = slices.DeleteFunc(conn.envFwdList, func(name string) bool {
		_, remove := toRemove[name]

		return remove
	})
}

func (conn *Connection) Name() string {
	return conn.name
}

func (conn *Connection) LocalRoot() string {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	return conn.localRoot
}

func (conn *Connection) RemoteRoot() string {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	return conn.remoteRoot
}

func (conn *Connection) Roots() (string, string) {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	return conn.localRoot, conn.remoteRoot
}

func (conn *Connection) SetRoots(localRoot, remoteRoot string) error {
	if err := checkRemoteRoot(remoteRoot); err != nil {
		return err
	}

	conn.syncMu.Lock()
	defer conn.syncMu.Unlock()

	conn.mu.Lock()
	defer conn.mu.Unlock()

	if len(conn.synchronizations) > 0 {
		return errors.New(
			"cannot update roots on a connection with active synchronization; disconnect and reconnect with new roots",
		)
	}

	if localRoot != "" {
		conn.localRoot = localRoot
	}

	if remoteRoot != "" {
		conn.remoteRoot = remoteRoot
	}

	return nil
}

// adoptSyncRoot gives a connection that has no remote root the directory its local root is synchronized to
// by the sync of sourceDir. It returns whether the remote root changed.
func (conn *Connection) adoptSyncRoot(sourceDir string) bool {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	active, ok := conn.synchronizations[sourceDir]
	if !ok || conn.localRoot == "" || conn.remoteRoot != "" {
		return false
	}

	subDir, ok := hasPathPrefix(conn.localRoot, sourceDir)
	if !ok {
		return false
	}

	conn.remoteRoot = filepath.Join(active.destination, subDir)

	return true
}

// lockedDaemon returns the connection's current daemon. It is lock-free (the
// pointer is atomic) so the sync protocol resolver, which runs inside
// mutagen's synchronous endpoint connects, can use it without taking a lock.
func (conn *Connection) lockedDaemon() *remoteDaemon {
	return conn.daemon.Load()
}

// updateDaemon replaces the connection's daemon pointer (e.g. after supersede).
func (conn *Connection) updateDaemon(d *remoteDaemon) {
	conn.daemon.Store(d)
}

// State returns the connection state. If this connection is closed, it returns Closed.
// Otherwise it returns the daemon's state.
func (conn *Connection) State() (ConnectionState, string) {
	conn.mu.Lock()
	closed := conn.closed
	conn.mu.Unlock()

	if closed {
		return ConnectionStateClosed, ""
	}

	return conn.lockedDaemon().State()
}

func (conn *Connection) HomeDir() string {
	return conn.lockedDaemon().HomeDir()
}

// DumpLogs delegates to the daemon.
func (conn *Connection) DumpLogs(ctx context.Context) (string, string, error) {
	return conn.lockedDaemon().DumpLogs(ctx)
}

// Synchronizations returns the active synchronizations for this connection.
func (conn *Connection) Synchronizations() []SynchronizationIntent {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	syncs := make([]SynchronizationIntent, 0, len(conn.synchronizations))
	for from, active := range conn.synchronizations {
		syncs = append(syncs, active.intent(from))
	}

	return syncs
}

// syncOf returns the synchronization of a local directory, also if forgetSync ended it and it is not set up again yet.
func (conn *Connection) syncOf(fromLocal string) (SynchronizationIntentConfig, bool) {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	if active, ok := conn.synchronizations[fromLocal]; ok {
		return active.intent(fromLocal).AsConfig(), true
	}

	idx := slices.IndexFunc(conn.savedSyncs, func(saved SynchronizationIntentConfig) bool { return saved.FromLocal == fromLocal })
	if idx < 0 {
		return SynchronizationIntentConfig{}, false
	}

	return conn.savedSyncs[idx], true
}

// EstablishSynchronization sets up bidi file sync. Idempotent: if a sync with the
// exact same (FromLocal, ToRemote) intent is already active, it is a no-op. If a
// sync exists for the same FromLocal but with a different destination, an error is
// returned.
//
// It returns any syncInclude patterns that are shadowed by a directory-level
// ignore and so will not take effect (see shadowedSyncIncludes); callers should
// surface these to the user. The slice is non-nil only when a session is
// actually created or recreated.
func (conn *Connection) EstablishSynchronization(
	ctx context.Context,
	syncIntent SynchronizationIntent,
	syncManager *synchronization.Manager,
) ([]string, error) {
	return conn.establishSynchronization(ctx, syncIntent, syncManager, false)
}

// establishSynchronization is EstablishSynchronization. With discardHistory, a sync that is not established yet starts
// without what both sides had in common.
func (conn *Connection) establishSynchronization(
	ctx context.Context,
	syncIntent SynchronizationIntent,
	syncManager *synchronization.Manager,
	discardHistory bool,
) ([]string, error) {
	if err := checkRemoteRoot(syncIntent.ToRemote); err != nil {
		return nil, err
	}

	ctx, release, keep := conn.syncContext(ctx)

	defer func() { release() }()

	// syncMu, not mu, is held across the I/O below; syncMu makes this the only
	// writer of synchronizations (Close aside), so the snapshot stays current.
	if err := conn.syncMu.LockContext(ctx); err != nil {
		return nil, err
	}
	defer conn.syncMu.Unlock()

	localRoot, synchronizations := conn.syncSnapshot()

	// Canonicalize the local source before any map lookup or session naming:
	// relative paths resolve against the connection's local root (never the
	// daemon's cwd), so "." and the absolute spelling of one tree key and
	// name a single session.
	canonicalFrom, err := canonicalizeSyncFromLocal(localRoot, syncIntent.FromLocal)
	if err != nil {
		return nil, err
	}

	syncIntent.FromLocal = canonicalFrom

	// Overlap is rejected outright: two sessions over one tree double-watch
	// it and can fight over content (a two-way session containing a .git
	// directory battles the one-way replica session managing it).
	if overlapErr := checkSyncOverlap(synchronizations, syncIntent.FromLocal); overlapErr != nil {
		return nil, overlapErr
	}

	if existing, ok := synchronizations[syncIntent.FromLocal]; ok {
		existing.inheritModesInto(&syncIntent)
	}

	// Fast path: when reconciling from config (which stores already-resolved paths),
	// the intent matches an active sync exactly. Skip without doing any remote I/O.
	if existing, ok := synchronizations[syncIntent.FromLocal]; ok &&
		existing.destination == syncIntent.ToRemote && existing.syncGit == syncIntent.SyncGit &&
		syncModesCompatible(existing.defaultFileMode, existing.defaultDirectoryMode,
			syncIntent.DefaultFileMode, syncIntent.DefaultDirectoryMode) &&
		syncIncludesCompatible(existing.syncInclude, syncIntent.SyncInclude) {
		return nil, nil
	}

	syncIntent.ToRemote, err = conn.resolveRemotePath(ctx, syncIntent.ToRemote)
	if err != nil {
		return nil, err
	}

	// Re-check after resolution: an unresolved intent (e.g., "~/foo") may now match
	// an already-active resolved entry.
	if existing, ok := synchronizations[syncIntent.FromLocal]; ok {
		if existing.destination != syncIntent.ToRemote {
			return nil, otherDestinationError(syncIntent.FromLocal, existing.destination, syncIntent.ToRemote)
		}

		if syncModesCompatible(existing.defaultFileMode, existing.defaultDirectoryMode,
			syncIntent.DefaultFileMode, syncIntent.DefaultDirectoryMode) &&
			syncIncludesCompatible(existing.syncInclude, syncIntent.SyncInclude) {
			if existing.syncGit == syncIntent.SyncGit {
				return nil, nil
			}

			if flipErr := conn.applyGitReplicaFlip(ctx, syncManager, syncIntent, existing); flipErr != nil {
				return nil, flipErr
			}

			release = keep

			return nil, nil
		}

		// Explicit mode or syncInclude changes fall through: establishSession
		// terminates the now-stale mutagen sessions and creates fresh ones (the
		// new includes alter the ignore list), and the map entry is replaced below.
	}

	// Assembled here, past the no-op returns above, so the shadowed-include
	// check runs only when a session is genuinely (re)created rather than on
	// every reconcile tick.
	stateFolders := stateFolderIgnores(syncIntent, conn.HomeDir())

	ignores, err := settleSyncIgnores(ctx, syncManager, syncSessionName(conn.Name(), syncIntent), syncIntent.FromLocal, stateFolders)
	if err != nil {
		return nil, err
	}

	ignores = applySyncIncludes(ignores, syncIntent.SyncInclude)
	shadowed := shadowedSyncIncludes(ignores, syncIntent.SyncInclude)
	ignores = append(ignores, stateFolders...)

	betaConfig, betaErr := syncBetaConfiguration(syncIntent)
	if betaErr != nil {
		return nil, errors.WrapPrefix(betaErr, "invalid sync permission modes")
	}

	// The sync root is created by graft, not mutagen, so its mode must be
	// pinned to the session's directory mode rather than inherited from the
	// remote umask: a umask-derived 0700 root would block traversal into an
	// otherwise world-readable tree.
	if mkdirErr := conn.makeSyncRoot(ctx, syncIntent.ToRemote, betaConfig.GetDefaultDirectoryMode()); mkdirErr != nil {
		return nil, mkdirErr
	}

	// Fail fast when the daemon has no live transport rather than creating a
	// session that would sit in a reconnect loop.
	if _, connErr := conn.lockedDaemon().lockedRemoteClientConn(); connErr != nil {
		return nil, errors.New("connection is not available")
	}

	if err = resetSession(ctx, syncManager, syncSessionName(conn.Name(), syncIntent), discardHistory); err != nil {
		conn.forgetSync(syncIntent.FromLocal) // the session can be paused, and reconcile resumes it

		return nil, err
	}

	sessionID, err := conn.establishSession(ctx, syncManager,
		syncSessionName(conn.Name(), syncIntent),
		syncIntent.FromLocal, syncIntent.ToRemote,
		&synchronization.Configuration{
			SynchronizationMode: core.SynchronizationMode_SynchronizationModeTwoWayResolved,
			IgnoreSyntax:        ignore.Syntax_SyntaxMutagen,
			IgnoreVCSMode:       ignore.IgnoreVCSMode_IgnoreVCSModeIgnore,
			Ignores:             ignores,
		},
		betaConfig,
	)
	if err != nil {
		conn.forgetSync(syncIntent.FromLocal)

		return nil, err
	}

	// The mode-change fall-through can be replacing an entry whose replica is
	// being dropped along with the mode change; pause it now rather than
	// leaving it replicating until the orphan reaper's next tick.
	if existing, ok := synchronizations[syncIntent.FromLocal]; ok &&
		existing.gitCloseFunc != nil && !syncIntent.SyncGit {
		existing.gitCloseFunc()
	}

	release = keep

	return shadowed, conn.recordNewSync(ctx, syncManager, syncIntent, sessionID)
}

// resolveRemotePath returns a remote path with a leading ~/ expanded.
func (conn *Connection) resolveRemotePath(ctx context.Context, path string) (string, error) {
	output, err := quickCommands{conn.lockedDaemon()}.RunOneShotCommand(ctx, resolveRemotePathCommand(path))

	return trimResolvedPath(output), errors.WrapPrefix(err, "error resolving sync to remote path")
}

func otherDestinationError(fromLocal, destination, requested string) error {
	return errors.Errorf("synchronization for %q already exists with destination %q (cannot override to %q)",
		fromLocal, destination, requested)
}

// checkSyncDestination returns an error if a local directory is synced already, and with another remote directory.
func (conn *Connection) checkSyncDestination(ctx context.Context, fromLocal, toRemote string) error {
	existing, ok := conn.syncOf(fromLocal)
	if !ok || existing.ToRemote == toRemote {
		return nil
	}

	resolved, err := conn.resolveRemotePath(ctx, toRemote)
	if err == nil && existing.ToRemote != resolved {
		return otherDestinationError(fromLocal, existing.ToRemote, resolved)
	}

	return err
}

// recordNewSync records a sync whose primary session is established, and
// establishes its .git replica if it has one.
func (conn *Connection) recordNewSync(
	ctx context.Context,
	syncManager *synchronization.Manager,
	syncIntent SynchronizationIntent,
	sessionID string,
) error {
	// Record the primary session before attempting the replica so a replica
	// failure cannot leave the entry pointing at a terminated prior session;
	// the reconcile loop heals the missing replica via applyGitReplicaFlip.
	entry := activeSync{
		destination:          syncIntent.ToRemote,
		closeFunc:            pauseSessionFunc(syncManager, sessionID),
		defaultFileMode:      syncIntent.DefaultFileMode,
		defaultDirectoryMode: syncIntent.DefaultDirectoryMode,
		syncInclude:          syncIntent.SyncInclude,
	}
	if err := conn.recordSync(syncIntent.FromLocal, entry); err != nil || !syncIntent.SyncGit {
		return err
	}

	gitCloseFunc, err := conn.establishGitReplica(ctx, syncManager, syncIntent)
	if err != nil {
		return err
	}

	entry.syncGit = true
	entry.gitCloseFunc = gitCloseFunc

	return conn.recordSync(syncIntent.FromLocal, entry)
}

// syncContext returns a context for connecting a sync, which goes on using it, and two funcs of which one has to be called.
// The first ends the context. The second makes it last until the connection closes, and no longer end with ctx, which can
// be that of a request.
func (conn *Connection) syncContext(ctx context.Context) (context.Context, func(), func()) {
	syncCtx, end := contextUntil(context.WithoutCancel(ctx), conn.closing)
	unfollow := context.AfterFunc(ctx, end)

	return syncCtx, func() {
		unfollow()
		end()
	}, func() { unfollow() }
}

// applyGitReplicaFlip handles an intent whose endpoints match an active sync
// but whose SyncGit flag differs: only the .git replica session is
// established or wound down; the primary session is untouched.
func (conn *Connection) applyGitReplicaFlip(
	ctx context.Context,
	syncManager *synchronization.Manager,
	syncIntent SynchronizationIntent,
	existing activeSync,
) error {
	if syncIntent.SyncGit {
		if _, err := conn.lockedDaemon().lockedRemoteClientConn(); err != nil {
			return errors.New("connection is not available")
		}

		gitCloseFunc, err := conn.establishGitReplica(ctx, syncManager, syncIntent)
		if err != nil {
			return err
		}

		existing.gitCloseFunc = gitCloseFunc
	} else {
		if existing.gitCloseFunc != nil {
			existing.gitCloseFunc()
		}

		// The orphan reaper terminates the now-unexpected replica session.
		existing.gitCloseFunc = nil
	}

	existing.syncGit = syncIntent.SyncGit

	return conn.recordSync(syncIntent.FromLocal, existing)
}

// syncSnapshot returns the local root and a copy of the active syncs. Callers
// hold syncMu, which keeps both stable until they record their result.
func (conn *Connection) syncSnapshot() (string, map[string]activeSync) {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	return conn.localRoot, maps.Clone(conn.synchronizations)
}

var errConnectionClosedDuringSync = errors.NewBare("connection closed while establishing synchronization")

// recordSync stores an established sync. Close may have run while the sync
// was being set up (it does not wait on syncMu); its sessions are then paused
// here since Close never saw them.
func (conn *Connection) recordSync(fromLocal string, entry activeSync) error {
	conn.mu.Lock()
	closed := conn.closed

	if !closed {
		conn.synchronizations[fromLocal] = entry
		conn.awaitedSync = nil
		clear(conn.failedSyncs) // reconcile lists again what it still can not set up
	}

	conn.mu.Unlock()

	if closed {
		if entry.closeFunc != nil {
			entry.closeFunc()
		}

		if entry.gitCloseFunc != nil {
			entry.gitCloseFunc()
		}

		return errors.Wrap(errConnectionClosedDuringSync)
	}

	return nil
}

// noteFailedSync makes graft status show a sync that could not be set up. One that the user asked for by hand has said so
// already, and nothing sets it up later, so it only counts if graft connect announced it.
func (conn *Connection) noteFailedSync(intent SynchronizationIntent, err error, byHand bool) {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	if _, active := conn.synchronizations[intent.FromLocal]; active || byHand && conn.awaitedSync == nil {
		return
	}

	conn.failedSyncs[intent.FromLocal] = &graftv1.SyncStatus{
		FromLocal: intent.FromLocal, ToRemote: intent.ToRemote, SyncInclude: intent.SyncInclude,
		Status: "Not set up", LastError: reasonText(err.Error()),
	}
}

// failedSyncStatuses returns the synchronizations that could not be set up.
func (conn *Connection) failedSyncStatuses() []*graftv1.SyncStatus {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	return slices.Collect(maps.Values(conn.failedSyncs))
}

// forgetSync pauses the sync of the given local directory, if there is one, and
// makes reconcile establish it again.
func (conn *Connection) forgetSync(fromLocal string) {
	conn.mu.Lock()
	active, ok := conn.synchronizations[fromLocal]

	if ok {
		// commands still have to know where the directory is
		conn.savedSyncs = append(slices.DeleteFunc(conn.savedSyncs, func(saved SynchronizationIntentConfig) bool {
			return saved.FromLocal == fromLocal
		}), active.intent(fromLocal).AsConfig())
		delete(conn.synchronizations, fromLocal)
	}

	conn.mu.Unlock()

	if active.closeFunc != nil {
		active.closeFunc()
	}

	if active.gitCloseFunc != nil {
		active.gitCloseFunc()
	}
}

// establishGitReplica sets up the one-way .git replica session for the
// intent, giving the remote a read-only git view: remote writes to .git are
// reverted on the next flush rather than syncing back. Returns a pause func
// for the session; when the replica is skipped because FromLocal has no
// .git directory, the returned func is a no-op.
func (conn *Connection) establishGitReplica(
	ctx context.Context,
	syncManager *synchronization.Manager,
	syncIntent SynchronizationIntent,
) (func(), error) {
	gitIntent := gitReplicaIntent(syncIntent)

	// A missing .git means FromLocal isn't a repository root; a .git file is
	// a worktree/submodule gitdir pointer whose target is local-only, so
	// replicating it would produce a dangling repository on the remote.
	if info, statErr := os.Stat(gitIntent.FromLocal); statErr != nil || !info.IsDir() {
		slog.WarnContext(ctx, "skipping git replica sync; local .git is not a directory",
			"path", gitIntent.FromLocal)

		return func() {}, nil //nolint:nilerr // a non-directory .git skips the replica by design
	}

	replicaBetaConfig, betaErr := gitReplicaBetaConfiguration(syncIntent)
	if betaErr != nil {
		return nil, errors.WrapPrefix(betaErr, "invalid sync permission modes")
	}

	// An unset replica directory mode means mutagen's private 0700 default;
	// the graft-created replica root must match rather than inherit the
	// remote umask.
	replicaDirMode := replicaBetaConfig.GetDefaultDirectoryMode()
	if replicaDirMode == 0 {
		replicaDirMode = 0o700
	}

	if mkdirErr := conn.makeSyncRoot(ctx, gitIntent.ToRemote, replicaDirMode); mkdirErr != nil {
		return nil, mkdirErr
	}

	sessionID, err := conn.establishSession(ctx, syncManager,
		syncSessionName(conn.Name(), gitIntent),
		gitIntent.FromLocal, gitIntent.ToRemote,
		&synchronization.Configuration{
			SynchronizationMode: core.SynchronizationMode_SynchronizationModeOneWayReplica,
			IgnoreSyntax:        ignore.Syntax_SyntaxMutagen,
			// The session root is itself a VCS directory; ignoring VCS
			// content would ignore everything.
			IgnoreVCSMode: ignore.IgnoreVCSMode_IgnoreVCSModePropagate,
			Ignores:       gitReplicaIgnores,
		},
		replicaBetaConfig,
	)
	if err != nil {
		return nil, err
	}

	return pauseSessionFunc(syncManager, sessionID), nil
}

// makeSyncRoot makes a remote directory with the given mode unless it exists.
func (conn *Connection) makeSyncRoot(ctx context.Context, remotePath string, mode uint32) error {
	_, err := quickCommands{conn.lockedDaemon()}.RunOneShotCommand(ctx, makeSyncRootCommand(remotePath, mode))
	if err != nil {
		return errors.WrapPrefix(err, fmt.Sprintf(
			"nothing is synced, because the remote directory %s can not be made; if a file is there now, move it away", remotePath))
	}

	return nil
}

// establishSession resumes a paused session matching sessionName, or creates
// a fresh one from alphaPath to betaPath with the given session and beta
// endpoint configurations. Resuming keeps the ancestor archive, which is what
// stops locally-deleted files from coming back on the next sync.
func (conn *Connection) establishSession(
	ctx context.Context,
	syncManager *synchronization.Manager,
	sessionName string,
	alphaPath, betaPath string,
	config *synchronization.Configuration,
	betaConfig *synchronization.Configuration,
) (string, error) {
	existing, lookupErr := findExistingSessionByName(ctx, syncManager, sessionName)
	if lookupErr != nil {
		return "", errors.WrapPrefix(lookupErr, "error looking up existing sync session")
	}

	// Defense in depth: mutagen validates local URLs only when they're built
	// via urlpkg.Parse, which graft bypasses below. A relative path here would
	// resolve against the daemon's cwd (typically /) inside the local
	// endpoint, and a session persisted with one fails to load on the next
	// daemon start ("local URL with relative path"), becoming invisible to
	// lookup and the orphan reaper while duplicates pile up.
	if !filepath.IsAbs(alphaPath) {
		return "", errors.Errorf("sync alpha path %q is not absolute; refusing to create session", alphaPath)
	}

	hostKind, host := syncHostLabel(conn.lockedDaemon().Connector())

	// The history of another host would make mutagen delete the local files
	// that this one lacks, and replace those of which it has an older version.
	if isOtherSyncHost(existing.GetLabels(), hostKind, host) {
		slog.WarnContext(ctx, "connection has another host; discarding sync history", "name", sessionName)

		if termErr := syncManager.Terminate(
			ctx, &selection.Selection{Specifications: []string{existing.GetIdentifier()}}, "",
		); termErr != nil {
			return "", errors.WrapPrefix(termErr, "error terminating sync session of another host")
		}

		existing = nil
	}

	if existing != nil && existing.GetLabels()[hostKind] == host &&
		!syncSessionConfigStale(existing.GetConfiguration(), existing.GetConfigurationBeta(), config, betaConfig) {
		if existing.GetPaused() {
			if resumeErr := resumeSession(ctx, syncManager, existing.GetIdentifier()); resumeErr != nil {
				return "", errors.WrapPrefix(resumeErr, "error resuming existing sync")
			}
		}

		return existing.GetIdentifier(), nil
	}

	labels := map[string]string{}
	maps.Copy(labels, existing.GetLabels())

	if host != "" {
		labels[hostKind] = host
	}

	sessionID, err := syncManager.Create(
		ctx,
		&urlpkg.URL{
			Protocol: urlpkg.Protocol_Local,
			Path:     alphaPath,
		},
		&urlpkg.URL{
			Protocol: urlpkg.Protocol(syncProtoNum),
			Host:     conn.Name(),
			Path:     betaPath,
		},
		config,
		&synchronization.Configuration{},
		betaConfig,
		sessionName,
		labels,
		existing != nil,
		"huh????",
	)
	if err != nil {
		return "", errors.Wrap(err)
	}

	if existing != nil {
		slog.InfoContext(ctx, "session configuration changed; moving sync history to a new session",
			"session_id", existing.GetIdentifier(), "new_session_id", sessionID, "name", sessionName)

		if err := replaceSyncSession(ctx, syncManager, existing.GetIdentifier(), sessionID); err != nil {
			return "", err
		}
	}

	return sessionID, nil
}

// replaceSyncSession moves the history of a session to a new paused one, and
// runs that in its place. A session's configuration is fixed at creation
// (mutagen has no reconfigure API). If the history can not be moved, the new
// session is removed again.
func replaceSyncSession(ctx context.Context, syncManager *synchronization.Manager, oldID, newID string) error {
	oldSelection := &selection.Selection{Specifications: []string{oldID}}
	newSelection := &selection.Selection{Specifications: []string{newID}}

	err := errors.Wrap(syncManager.Pause(ctx, oldSelection, ""))
	if err == nil {
		err = copySyncHistory(oldID, newID)
	}

	if err != nil {
		return errors.Join(errors.WrapPrefix(err, "error moving sync history"), syncManager.Terminate(ctx, newSelection, ""))
	}

	if err := syncManager.Terminate(ctx, oldSelection, ""); err != nil {
		return errors.WrapPrefix(err, "error terminating sync session with stale configuration")
	}

	return errors.WrapPrefix(resumeSession(ctx, syncManager, newID), "error starting sync")
}

// resumeSession connects the given paused session, and pauses it again if that
// fails. Otherwise mutagen would connect it to a later host of the same name.
func resumeSession(ctx context.Context, syncManager *synchronization.Manager, sessionID string) error {
	err := syncManager.Resume(ctx, &selection.Selection{Specifications: []string{sessionID}}, "")
	if err != nil {
		pauseSessionFunc(syncManager, sessionID)()
	}

	return errors.Wrap(err)
}

// resetSession pauses the session of the given name, if there is one, and discards its history. It does nothing without
// discardHistory.
func resetSession(ctx context.Context, syncManager *synchronization.Manager, sessionName string, discardHistory bool) error {
	if !discardHistory {
		return nil
	}

	existing, err := findExistingSessionByName(ctx, syncManager, sessionName)
	if err != nil || existing == nil {
		return err
	}

	selected := &selection.Selection{Specifications: []string{existing.GetIdentifier()}}
	if err := syncManager.Pause(ctx, selected, ""); err != nil {
		return errors.WrapPrefix(err, "error pausing sync")
	}

	return errors.WrapPrefix(syncManager.Reset(ctx, selected, ""), "error discarding sync history")
}

// pauseSessionFunc returns a func that pauses the given session. Pause, not
// Terminate: the ancestor archive stays on disk. Termination only happens in
// the orphan reaper.
func pauseSessionFunc(syncManager *synchronization.Manager, sessionID string) func() {
	return func() {
		if err := syncManager.Pause(context.Background(), &selection.Selection{Specifications: []string{sessionID}}, ""); err != nil {
			slog.Error("error pausing sync", "session_id", sessionID, "error", err)
		}
	}
}

// announcedSync is a synchronization that will follow once the connection is up.
type announcedSync struct {
	// fromLocal is the absolute local directory it will synchronize, or empty if the client did not tell.
	fromLocal string
}

// mayCover returns whether the synchronization can give the local directory a counterpart on the remote. Other
// spellings of the synchronized directory, such as through a symlink, count.
func (s *announcedSync) mayCover(dir string) bool {
	if s.fromLocal == "" {
		return true
	}

	_, inside := hasPathPrefix(comparablePath(dir), comparablePath(s.fromLocal))

	return inside
}

// comparablePath returns path without symlinks, as far as it can be resolved, and in lower case.
func comparablePath(path string) string {
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		path = resolved
	}

	return strings.ToLower(filepath.Clean(path))
}

// awaitSync makes RemoteCWD refuse the directories that the sync may cover until a synchronization is
// established. Without one it refuses none.
func (conn *Connection) awaitSync(announced *announcedSync) {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	conn.awaitedSync = announced
}

var errAwaitingFirstSync = errors.NewBare("connection has not synchronized its files yet")

// RemoteCWD returns the remote directory in which a command from a local directory runs. It is empty, which means
// the home directory, if the local directory has no counterpart. It returns errAwaitingFirstSync while the first
// sync may still give the local directory one.
func (conn *Connection) RemoteCWD(from string) (string, error) {
	conn.mu.Lock()
	remote, ok := conn.matchCWDLocked(from)
	awaited := conn.awaitedSync
	conn.mu.Unlock()

	if !ok && awaited != nil && awaited.mayCover(from) {
		return "", errors.WrapSuffix(errAwaitingFirstSync, fmt.Sprintf(
			"the remote directory for '%s' is not known, so the command did not run: "+
				"wait for graft connect to finish, or run graft sync --to %s if it failed", from, conn.name))
	}

	return remote, nil
}

// MatchCWD transforms a local directory into a remote directory.
func (conn *Connection) MatchCWD(from string) (string, bool) {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	return conn.matchCWDLocked(from)
}

// matchCWDLocked is MatchCWD with mu held.
func (conn *Connection) matchCWDLocked(from string) (string, bool) {
	localRoot := conn.localRoot
	remoteRoot := conn.remoteRoot

	if localRoot != "" && remoteRoot != "" {
		if after, ok := hasPathPrefix(from, localRoot); ok {
			return filepath.Join(remoteRoot, after), true
		}
	}

	for candFrom, activeSync := range conn.synchronizations {
		if after, ok := hasPathPrefix(from, candFrom); ok {
			return filepath.Join(activeSync.destination, after), true
		}
	}

	for _, saved := range conn.savedSyncs {
		if after, ok := hasPathPrefix(from, saved.FromLocal); ok {
			return filepath.Join(saved.ToRemote, after), true
		}
	}

	slog.Debug("no cwd match found", "directory", from)

	return "", false
}

// remoteConnToGRPCClientConn returns a gRPC connection from a pre-established net.Conn.
func remoteConnToGRPCClientConn(remoteConn net.Conn) (*grpc.ClientConn, error) {
	client, err := grpc.NewClient("passthrough://zzz",
		grpc.WithContextDialer(func(_ context.Context, _ string) (net.Conn, error) {
			return remoteConn, nil
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, errors.WrapPrefix(err, "unlikely")
	}

	return client, nil
}

// discardSyncHistory terminates the sync sessions, and makes graft establish
// the synchronizations anew. Until then they still tell where a directory is.
// It waits for a sync that is being set up, which would else be recorded with a
// session that is gone.
func (conn *Connection) discardSyncHistory(ctx context.Context, syncManager *synchronization.Manager) error {
	if err := conn.syncMu.LockContext(ctx); err != nil {
		return err
	}
	defer conn.syncMu.Unlock()

	conn.mu.Lock()
	closed := conn.closed
	conn.mu.Unlock()

	// Another connection can have the name and its sessions by now.
	if closed {
		return nil
	}

	_, synchronizations := conn.syncSnapshot()
	for fromLocal := range synchronizations {
		conn.forgetSync(fromLocal)
	}

	sessions, err := syncSessionsOf(ctx, syncManager, conn.Name())
	if err != nil {
		return err
	}

	for _, session := range sessions {
		slog.InfoContext(ctx, "host is new; discarding sync history", "session_id", session.GetIdentifier())

		if err := syncManager.Terminate(
			ctx, &selection.Selection{Specifications: []string{session.GetIdentifier()}}, "",
		); err != nil {
			return errors.WrapPrefix(err, "error discarding the sync history of another host")
		}
	}

	return nil
}

// Close terminates any active synchronizations and marks this connection
// as closed. The daemon is NOT closed here; the ConnectionManager handles
// daemon lifecycle via reference counting.
func (conn *Connection) Close() error {
	conn.close(errors.Wrap(errConnectionClosed))

	conn.mu.Lock()
	syncs := conn.synchronizations
	conn.synchronizations = nil
	conn.closed = true
	conn.mu.Unlock()

	for _, s := range syncs {
		s.closeFunc()

		if s.gitCloseFunc != nil {
			s.gitCloseFunc()
		}
	}

	return nil
}

// Destroy closes the connection. Daemon destruction is handled by ConnectionManager.
func (conn *Connection) Destroy(_ context.Context) error {
	return conn.Close()
}

// Hash returns a hash representing the current connection status.
func (conn *Connection) Hash(resp *graftv1.StatusResponse) (uint32, bool) {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	d := conn.lockedDaemon()
	state, _ := d.State()

	hasher := fnv.New32()

	enc := gob.NewEncoder(hasher)
	if err := enc.Encode(state); err != nil {
		panic(err)
	}

	if resp != nil {
		if err := enc.Encode(resp.GetHealthy()); err != nil {
			panic(err)
		}

		if err := enc.Encode(resp.GetVersionInfo()); err != nil {
			panic(err)
		}

		for _, log := range resp.GetRecentLogs() {
			if err := enc.Encode(log); err != nil {
				panic(err)
			}
		}
	}

	newHash := hasher.Sum32()
	changed := newHash != conn.stateHash
	conn.stateHash = newHash

	return newHash, changed
}

func (conn *Connection) StateFields() []any {
	return conn.lockedDaemon().StateFields()
}

// daemonBinName returns the architecture specific daemon name to use for a connection.
func daemonBinName(os, arch string) string {
	return BinaryName(os, arch)
}

// daemonBinPath returns the architecture specific daemon file path to use for a connection.
// For release builds with embedded binaries, it extracts the binary to a temp file.
// For development builds, it compiles the binary locally.
func daemonBinPath(ctx context.Context, osName, archName string) (string, error) {
	// Try embedded binary first (release builds)
	binName := BinaryName(osName, archName)

	binData, err := embedded.GetBinary(binName)
	if err != nil {
		// Distinguish between "not embedded" (expected, fall back) and real errors (fail)
		var notEmbedded embedded.NotEmbeddedError
		if !errors.As(err, &notEmbedded) {
			return "", errors.WrapPrefix(err, "error getting embedded binary")
		}
		// NotEmbeddedError: fall through to local compilation
	}

	if binData != nil {
		slog.DebugContext(ctx, "extracting embedded binary", "os", osName, "arch", archName)

		return extractEmbeddedBinary(osName, archName, binData)
	}

	// Fall back to local compilation (development builds)
	slog.DebugContext(ctx, "building binary locally", "os", osName, "arch", archName)

	return buildLocalBinary(ctx, osName, archName)
}

// extractEmbeddedBinary writes the embedded binary data to a version-specific cache directory and returns its path.
// Binaries are cached at ~/.cache/graft/binaries/{version}/graft-{os}-{arch} to avoid re-extracting on each connection.
func extractEmbeddedBinary(osName, archName string, binData []byte) (string, error) {
	cacheDir, err := DaemonCacheDir()
	if err != nil {
		return "", errors.WrapPrefix(err, "error getting cache directory")
	}

	// Use version string for cache directory to ensure correct binary per version
	version := VersionString()
	versionedCacheDir := filepath.Join(cacheDir, version)

	binName := daemonBinName(osName, archName)
	binPath := filepath.Join(versionedCacheDir, binName)

	// Check if already extracted (existence is sufficient since path includes version)
	if _, statErr := os.Stat(binPath); statErr == nil {
		return binPath, nil
	}

	if err = os.MkdirAll(versionedCacheDir, DirPerms); err != nil {
		return "", errors.WrapPrefix(err, "error creating cache directory")
	}

	// other connections may be extracting the same binary
	tmpDir, err := os.MkdirTemp(versionedCacheDir, binName+".tmp.")
	if err != nil {
		return "", errors.WrapPrefix(err, "error creating temporary directory")
	}
	defer os.RemoveAll(tmpDir)

	tmpPath := filepath.Join(tmpDir, binName)
	if err := os.WriteFile(tmpPath, binData, ExecFilePerms); err != nil {
		return "", errors.WrapPrefix(err, "error writing binary")
	}

	if err := os.Rename(tmpPath, binPath); err != nil {
		return "", errors.WrapPrefix(err, "error renaming binary")
	}

	return binPath, nil
}

// buildLocalBinary is compileLocalBinary. A variable so tests can compile each binary only once.
var buildLocalBinary = compileLocalBinary

// compileLocalBinary compiles the daemon binary for the given OS/arch (development only).
func compileLocalBinary(ctx context.Context, osName, archName string) (string, error) {
	if !VersionIsInSourceTree() {
		return "", errors.New("no embedded binary available and not in source tree")
	}

	graftBinName := daemonBinName(osName, archName)
	//nolint:dogsled
	_, connFilePath, _, _ := runtime.Caller(0)

	connFileDirPath, err := filepath.Abs(filepath.Dir(connFilePath))
	if err != nil {
		return "", errors.Wrap(err)
	}

	repoRoot := filepath.Join(connFileDirPath, "..")
	binPath := filepath.Join(repoRoot, "bin", graftBinName)

	cmd := exec.CommandContext(ctx, "go", "build", "-o", binPath, "./cmd/graft")
	cmd.Dir = repoRoot
	cmd.Env = slices.DeleteFunc(os.Environ(), func(v string) bool {
		return strings.HasPrefix(v, "CGO_ENABLED=") || strings.HasPrefix(v, "GOOS=") || strings.HasPrefix(v, "GOARCH=")
	})
	cmd.Env = append(cmd.Env,
		"CGO_ENABLED=0",
		"GOOS="+osName,
		"GOARCH="+archName,
	)

	if err := cmd.Run(); err != nil {
		return "", errors.Wrap(err)
	}

	return binPath, nil
}

// AvailableCommands returns the paths of the commands on the remote, one per command name. As in a shell with
// the environment of the remote root loaded, a command from that environment hides one from the PATH.
func (conn *Connection) AvailableCommands() []string {
	global, byDir := conn.lockedDaemon().AvailableCommands()
	seen := map[string]bool{}

	var commands []string

	for _, command := range slices.Concat(byDir[conn.RemoteRoot()], global) {
		if name := filepath.Base(command); !seen[name] {
			seen[name] = true

			commands = append(commands, command)
		}
	}

	return commands
}
