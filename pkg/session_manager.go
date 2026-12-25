package graft

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

const sudoCommandName = "sudo"

// Files in the folder of a session, next to its shims.
const (
	currentConnectionFileName = "current_connection"
	cwdFileName               = "cwd"
	pinnedConnectionFileName  = "pinned_connection"
	processStartFileName      = "process_start"
	// activatedFileName is created by the activation script each time a shell activates graft.
	activatedFileName = "activated"
)

// The SessionManager is responsible for the lifetime of [Session]s. It is essentially a controller
// that periodically brings the state of local user sessions in line with their configuration, specifically
// for command shimming and running shimmed/direct commands.
type SessionManager struct {
	sessions  map[uint64]*Session
	connMgr   *ConnectionManager
	rootPath  string
	sessMgrMu sync.Mutex
}

// NewSessionManager returns a non-started SessionManager that has access to the [ConnectionManager].
func NewSessionManager(connMgr *ConnectionManager) (*SessionManager, error) {
	rootPath, err := SessionsRoot()
	if err != nil {
		return nil, err
	}

	return &SessionManager{
		sessions: map[uint64]*Session{},
		connMgr:  connMgr,
		rootPath: rootPath,
	}, nil
}

// Run handles the controller logic for SessionManager until runCtx is canceled.
func (mgr *SessionManager) Run(runCtx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	var lastSum uint64

	for {
		select {
		case <-ticker.C:
		case <-runCtx.Done():
			err := context.Cause(runCtx)
			if err != nil {
				if errors.Is(err, ErrShuttingDown) {
					slog.DebugContext(runCtx, "stopping session manager")
				} else {
					slog.ErrorContext(runCtx, "stopping session manager", "error", context.Cause(runCtx))
				}
			}

			return
		}

		lastSum = mgr.tick(runCtx, lastSum)
	}
}

func (mgr *SessionManager) tick(runCtx context.Context, lastSum uint64) uint64 {
	mgr.sessMgrMu.Lock()
	defer mgr.sessMgrMu.Unlock()

	var newSum uint64
	for pid := range mgr.sessions {
		newSum += pid
	}

	if newSum != lastSum {
		slog.DebugContext(runCtx, "sessions", "count", len(mgr.sessions))
	}

	mgr.tickPruneSessions(runCtx)

	for _, sess := range mgr.sessions {
		mgr.tickReconcileSession(runCtx, sess)
	}

	return newSum
}

// tickPruneSessions makes the sessions in memory match the folders of live shells. It loads the folders that
// are not in memory, which shells and earlier daemons created, and removes the folders left behind by shells
// that are gone.
func (mgr *SessionManager) tickPruneSessions(runCtx context.Context) {
	sessDirs, err := os.ReadDir(mgr.rootPath)
	if err != nil && !os.IsNotExist(err) {
		slog.DebugContext(runCtx, "error reading sessions directory", "error", err)

		return
	}

	found := make(map[uint64]bool, len(sessDirs))

	for _, dir := range sessDirs {
		fullPath := SessionPathFromRoot(mgr.rootPath, dir.Name())

		sessPID, parseErr := strconv.ParseUint(dir.Name(), 10, 31)
		if parseErr != nil || sessPID == 0 || !processExists(int(sessPID)) || isLeftBehind(sessPID, fullPath) {
			slog.DebugContext(runCtx, "removing session", "pid", dir.Name())
			mgr.removeSession(sessPID, fullPath)

			continue
		}

		if _, getErr := mgr.getOrCreateSession(sessPID); getErr != nil {
			slog.ErrorContext(runCtx, "error establishing existing session", "error", getErr)
		}

		// The session now belongs to the shell that activated graft last.
		if removeErr := os.Remove(filepath.Join(fullPath, activatedFileName)); removeErr != nil && !os.IsNotExist(removeErr) {
			slog.DebugContext(runCtx, "error removing activation marker", "error", removeErr)
		}

		found[sessPID] = true
	}

	for sessPID := range mgr.sessions {
		if !found[sessPID] {
			delete(mgr.sessions, sessPID)
		}
	}
}

// isLeftBehind returns whether the session folder is from a shell that is gone, though another process has
// its PID by now, and that process is not a shell that activated graft.
func isLeftBehind(sessPID uint64, sessPath string) bool {
	if !isFromEarlierProcess(sessPath, currentProcessStart(sessPID)) {
		return false
	}

	_, err := os.Stat(filepath.Join(sessPath, activatedFileName))

	return os.IsNotExist(err)
}

// currentProcessStart returns the [processStartTime] of the process with the given PID, or "" if unknown.
func currentProcessStart(pid uint64) string {
	started, err := processStartTime(int(pid)) //nolint:gosec // a PID that overflows has no process
	if err != nil {
		slog.Debug("error getting start time of process", "pid", pid, "error", err)
	}

	return started
}

// isFromEarlierProcess returns whether the session folder records a process other than the one that started
// at processStart. It returns false if either is unknown.
func isFromEarlierProcess(sessPath, processStart string) bool {
	recorded := readSessionFile(sessPath, processStartFileName)

	return recorded != "" && processStart != "" && recorded != processStart
}

// tickReconcileSession makes the shims of the session match the commands it forwards (see
// [SessionManager.forwardedCommands]), and tells the shell prompt which connection the session uses. Shims
// that stay are not rewritten, so that a running shell never misses one.
func (mgr *SessionManager) tickReconcileSession(runCtx context.Context, sess *Session) {
	cwd := sess.CWD()
	forwarded := mgr.forwardedCommands(runCtx, sess, cwd)
	shimPath := sess.ShimPath()

	entries, err := os.ReadDir(shimPath)
	if err != nil {
		slog.DebugContext(runCtx, "error reading session directory", "error", err)
	}

	for _, entry := range entries {
		if _, ok := forwarded[entry.Name()]; ok || entry.Name() == sudoCommandName {
			continue
		}

		slog.DebugContext(runCtx, "removing shim", "shim_path", shimPath, "cmd", entry.Name())

		if err := os.Remove(filepath.Join(shimPath, entry.Name())); err != nil {
			slog.ErrorContext(runCtx, "error removing shim", "error", err)
		}
	}

	for localName := range forwarded {
		shimCommand(runCtx, shimPath, localName)
	}

	shimCommand(runCtx, shimPath, sudoCommandName)

	connName := ""
	if conn, _ := mgr.connectionsForSession(runCtx, sess, cwd); conn != nil {
		connName = conn.Name()
	}

	writeSessionFile(sess.dir, currentConnectionFileName, connName)
}

// writeSessionFile makes content the contents of a file in the session folder. A failure is only logged, as
// it costs no more than the prompt or what a daemon restart would have kept.
func writeSessionFile(sessPath, name, content string) {
	filePath := filepath.Join(sessPath, name)

	if readSessionFile(sessPath, name) == content {
		return
	}

	if err := replaceFile(filePath, []byte(content), false); err != nil {
		slog.Error("error writing session file", "file", name, "error", err)
	}
}

// readSessionFile returns the contents of a file in the session folder, or "" if there is none.
func readSessionFile(sessPath, name string) string {
	content, err := os.ReadFile(filepath.Join(sessPath, name))
	if err != nil && !os.IsNotExist(err) {
		slog.Error("error reading session file", "file", name, "error", err)
	}

	return string(content)
}

// shimCommand shims a command if it is not already shimmed with the shim wrapper contents.
func shimCommand(runCtx context.Context, shimPath string, cmdName string) {
	cmdShim := shimmedCmd
	if cmdName == sudoCommandName {
		cmdShim = shimmedSudoCmd
	}

	fileName := filepath.Join(shimPath, cmdName)

	var rewriteFile bool
	if _, err := os.Stat(fileName); err != nil {
		rewriteFile = true
	} else {
		currentVal, err := os.ReadFile(fileName)
		if err != nil || !bytes.Equal(currentVal, cmdShim) {
			rewriteFile = true
		}
	}

	if !rewriteFile {
		return
	}

	slog.DebugContext(runCtx, "adding shim", "shim_path", shimPath, "cmd", cmdName)

	filePerm := fs.FileMode(ExecFilePerms)
	if err := os.WriteFile(fileName, cmdShim, filePerm); err != nil {
		slog.ErrorContext(runCtx, "error writing shim", "for", cmdName, "error", err)

		return
	}

	if err := os.Chmod(fileName, filePerm); err != nil {
		slog.ErrorContext(runCtx, "error changing mode on shim", "for", cmdName, "error", err)

		return
	}
}

// removeSession removes a session and its shimmings for the given session. This doesn't affect running
// commands.
func (mgr *SessionManager) removeSession(sessPid uint64, fullPath string) {
	delete(mgr.sessions, sessPid)

	err := os.RemoveAll(fullPath)
	if err != nil {
		slog.Error("error removing session", "error", err)
	}
}

// getOrCreateSession returns the session of the process with the given PID, loading it from its folder or
// making a new one there if it is not in memory. A folder that an earlier process with the same PID left is
// taken over without its state.
//
// Assumes lock is held for duration of call.
func (mgr *SessionManager) getOrCreateSession(sessionPID uint64) (*Session, error) {
	sessPath := SessionPathFromRoot(mgr.rootPath, strconv.FormatUint(sessionPID, 10))
	processStart := currentProcessStart(sessionPID)
	reused := isFromEarlierProcess(sessPath, processStart)

	if sess, ok := mgr.sessions[sessionPID]; ok && !reused {
		return sess, nil
	}

	shimPath := filepath.Join(sessPath, "shims")
	if err := os.MkdirAll(shimPath, DirPerms); err != nil {
		return nil, errors.Wrap(err)
	}

	if reused {
		writeSessionFile(sessPath, cwdFileName, "")
		writeSessionFile(sessPath, pinnedConnectionFileName, "")
	}

	if processStart != "" {
		writeSessionFile(sessPath, processStartFileName, processStart)
	}

	sess := &Session{
		dir:      sessPath,
		shimPath: shimPath,
		// Shells only report changes of directory, so a restarted daemon has to remember the last one.
		cwd:              readSessionFile(sessPath, cwdFileName),
		pinnedConnection: readSessionFile(sessPath, pinnedConnectionFileName),
	}
	mgr.sessions[sessionPID] = sess

	return sess, nil
}

// UpdateSessionCWD is used to update the last known cwd of a session identified by its PID.
// On a change it immediately reconciles shims so that the shell picks up changes in the
// same prompt cycle. Reporting an unchanged cwd is a no-op since the periodic ticker
// reconciles independent of cwd reports.
func (mgr *SessionManager) UpdateSessionCWD(ctx context.Context, sessionPID uint64, cwd string) error {
	mgr.sessMgrMu.Lock()
	defer mgr.sessMgrMu.Unlock()

	sess, err := mgr.getOrCreateSession(sessionPID)
	if err != nil {
		return err
	}

	if sess.CWD() == cwd {
		return nil
	}

	sess.setCWD(cwd)
	writeSessionFile(sess.dir, cwdFileName, cwd)

	mgr.tickReconcileSession(ctx, sess)

	return nil
}

// PinConnection pins a connection to a session, overriding CWD-based auto-selection.
// An empty connName clears the pin.
func (mgr *SessionManager) PinConnection(ctx context.Context, sessionPID uint64, connName string) (string, error) {
	if connName != "" {
		if _, err := mgr.connMgr.Connection(connName); err != nil {
			return "", err
		}
	}

	mgr.sessMgrMu.Lock()
	defer mgr.sessMgrMu.Unlock()

	sess, err := mgr.getOrCreateSession(sessionPID)
	if err != nil {
		return "", err
	}

	sess.SetPinnedConnection(connName)
	writeSessionFile(sess.dir, pinnedConnectionFileName, connName)

	mgr.tickReconcileSession(ctx, sess)

	return connName, nil
}

// Close does nothing.
func (mgr *SessionManager) Close() {
}

// SessionByPID returns a session by its PID.
func (mgr *SessionManager) SessionByPID(sessionPID uint64) (*Session, error) {
	mgr.sessMgrMu.Lock()
	sess, err := mgr.getOrCreateSession(sessionPID)
	mgr.sessMgrMu.Unlock()

	if err != nil {
		return nil, err
	}

	return sess, nil
}

// selectConnection figures out which connection to use based on the current state of the system.
// The selection hierarchy is:
// 1. Explicit connection name, which has to be connected
// 2. Session-pinned connection (via `graft use`), in any state
// 3. CWD-based auto-selection, in any state.
func (mgr *SessionManager) selectConnection(ctx context.Context, sess *Session, connName string, cwd string) (*Connection, error) {
	if connName != "" {
		return mgr.connMgr.Connection(connName)
	}

	conn, matches := mgr.connectionsForSession(ctx, sess, cwd)
	if conn != nil {
		return conn, nil
	}

	if len(matches) > 1 {
		return nil, ambiguousDirectoryError(cwd, matches)
	}

	// the user likely meant to use the background connection here
	if len(mgr.connMgr.Connections()) == 1 {
		if background, ok := mgr.connMgr.connectionByCWD(ctx, cwd, true); ok {
			statusWithDetails, err := status.New(codes.InvalidArgument, "failed to find an eligible connection").
				WithDetails(&errdetails.ErrorInfo{
					Metadata: map[string]string{
						errors.ErrorMetadataFieldConnectionNameHint: background.Name(),
					},
				})
			if err != nil {
				return nil, errors.Wrap(err)
			}

			return nil, errors.Wrap(statusWithDetails.Err())
		}
	}

	return nil, errors.New("failed to find an eligible connection")
}

func (mgr *SessionManager) selectConnectionForCommand(
	ctx context.Context, sess *Session, connName, command, cwd string,
) (ForwardedCommand, error) {
	conn, selectErr := mgr.selectConnection(ctx, sess, connName, cwd)
	if selectErr != nil {
		return ForwardedCommand{}, selectErr
	}

	// we want to select the command we found from the PATH, if possible
	path, ok := remoteCommandPaths(conn)[command]
	if !ok {
		path = command
	}

	return ForwardedCommand{conn: conn, name: command, path: path}, nil
}

// plainShellPath matches the paths that no shell changes, without quotes.
var plainShellPath = regexp.MustCompile(`^[A-Za-z0-9_./][A-Za-z0-9_./+@:,-]*$`)

var errConnectionNotConnected = errors.NewBare("connection not connected")

// notConnectedError says that a command, or a shell if it is empty, did not run because its connection is in
// the given state.
func notConnectedError(connName, command string, state ConnectionState, reason string) error {
	if state == ConnectionStateNew {
		state = ConnectionStateInitializing
	}

	return errors.WrapSuffix(errConnectionNotConnected, fmt.Sprintf("%s (%s), so %s did not run; see 'graft status'",
		connName, stateWithReason(state, reason), cmp.Or(command, "the shell")))
}

// stateWithReason returns the text of a connection state and the reason for it, if there is one.
func stateWithReason(state ConnectionState, reason string) string {
	if reason == "" {
		return state.String()
	}

	return state.String() + ": " + reason
}

// firstConnectWait is how long a command waits for a connection that the daemon makes when it starts.
const firstConnectWait = 10 * time.Second

// waitForFirstConnect waits until the first attempt to connect has ended, at most for firstConnectWait.
func waitForFirstConnect(ctx context.Context, conn *Connection) {
	ctx, cancel := context.WithTimeout(ctx, firstConnectWait)
	defer cancel()

	for ctx.Err() == nil {
		if state, _ := conn.State(); state != ConnectionStateNew && state != ConnectionStateInitializing {
			return
		}

		select {
		case <-ctx.Done():
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// RunCommand runs what a session asks for on a connection. The session is the one of the process start names,
// or none if its PID is zero.
//
// A shell or an exact command runs on the connection start names, or else on the one the session selects. Any
// other command comes from a shim and runs on the connection that forwards it. Both follow the working
// directory in start and not the one the session reported last, which another command may have changed.
func (mgr *SessionManager) RunCommand(runCtx context.Context, start *graftv1.StartCommand) (RunningCommand, error) {
	command := start.GetCommand()
	if start.GetShell() == (command != "") {
		return nil, errors.New("can either start a shell or run a command")
	}

	sess := &Session{}

	if start.GetPid() != 0 {
		var err error
		if sess, err = mgr.SessionByPID(start.GetPid()); err != nil {
			return nil, err
		}
	}

	var (
		resolvedFwdCmd ForwardedCommand
		err            error
	)

	if conn, lookupErr := mgr.connMgr.LookupConnection(start.GetConnectionName()); lookupErr == nil {
		waitForFirstConnect(runCtx, conn)
	}

	if start.GetExactCommand() || start.GetShell() {
		resolvedFwdCmd, err = mgr.selectConnectionForCommand(runCtx, sess, start.GetConnectionName(), command, start.GetCwd())
	} else {
		resolvedFwdCmd, err = mgr.Which(runCtx, sess, command, start.GetCwd())
	}

	if err != nil {
		return nil, err
	}

	waitForFirstConnect(runCtx, resolvedFwdCmd.conn)

	if state, reason := resolvedFwdCmd.conn.State(); state != ConnectionStateConnected {
		return nil, notConnectedError(resolvedFwdCmd.conn.Name(), command, state, reason)
	}

	cwd, err := resolvedFwdCmd.conn.RemoteCWD(start.GetCwd())
	if err != nil {
		return nil, err
	}

	if rootErr := checkRemoteRoot(cwd); rootErr != nil {
		return nil, rootErr
	}

	// The remote daemon runs the command as shell code. What the user typed may be just that, but a path
	// found on the remote is only a path. graft ps shows the result, so a plain path stays as it is.
	shellCommand := resolvedFwdCmd.path
	if shellCommand != command && !plainShellPath.MatchString(shellCommand) {
		shellCommand = QuotePathForShell(shellCommand)
	}

	slog.DebugContext(runCtx, "run command",
		"shell", start.GetShell(),
		"sudo", start.GetSudo(),
		"allocatePty", start.GetAllocatePty(),
		"redirectStdout", start.GetRedirectStdout(),
		"redirectStderr", start.GetRedirectStderr(),
		"requested_command", command,
		"actual_command", resolvedFwdCmd.path,
		"cwd", cwd,
		"arguments", start.GetArguments())

	runningCmd, err := resolvedFwdCmd.conn.RunCommand(
		runCtx,
		cwd,
		start.GetShell(),
		shellCommand,
		start.GetArguments(),
		start.GetExtraEnv(),
		start.GetSudo(),
		start.GetAllocatePty(),
		start.GetRedirectStdout(),
		start.GetRedirectStderr(),
		start.GetPersistence(),
		start.GetName(),
		start.GetWindow(),
	)
	if err != nil {
		return nil, errors.Wrap(err)
	}

	return runningCmd, nil
}
