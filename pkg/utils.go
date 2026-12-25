package graft

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"

	"github.com/google/uuid"
	"golang.org/x/term"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
)

const (
	// DirPerms are the standard directory permissions to use when creating directories. (rwx-rx-).
	DirPerms = 0o750
	// FilePerms are the standard directory permissions to use when creating non-executable files. (rw--).
	FilePerms = 0o600
	// ExecFilePerms are the standard directory permissions to use when creating executable files. (rwx-rwx-).
	ExecFilePerms = 0o770

	// initializeTimeout is the default timeout to use for long-running initialization operations.
	initializeTimeout = 5 * time.Minute

	// daemonSocketName is the name of the socket that a daemon listens on.
	daemonSocketName = "graftd.sock"
	// daemonPIDFileName is the name of the file next to the socket that has the PID of the daemon.
	daemonPIDFileName = "graftd.pid"

	// graftDirName is the directory name used for Graft's config, state, and runtime directories.
	graftDirName = "graft"
)

// listenUnixSocket creates a unix domain socket listener at path and chmods
// it to FilePerms (0o600). Linux and macOS both enforce the write bit on
// connect(2), so this restricts the socket to its owning user even when the
// parent directory allows traversal or the process umask is unusually
// permissive.
func listenUnixSocket(path string) (net.Listener, error) {
	listener, err := net.Listen("unix", path) //nolint:noctx
	if err != nil {
		return nil, errors.Wrap(err)
	}

	if err := os.Chmod(path, FilePerms); err != nil {
		_ = listener.Close()

		return nil, errors.Wrap(err)
	}

	return listener, nil
}

// replaceFile gives the file at path new content in one step. A reader never sees part of it, and the old content stays if
// that fails or the process ends, and with sync also if the machine does. The file keeps its owner, and its mode
// without the rights of others, and a symbolic link stays one. If there is no file, one is made with FilePerms.
func replaceFile(path string, content []byte, sync bool) error {
	// It must be writable, even though replacing it would not need that.
	old, err := os.OpenFile(path, os.O_WRONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return errors.Wrap(os.WriteFile(path, content, FilePerms))
	}

	if err != nil {
		return errors.Wrap(err)
	}

	defer old.Close()

	info, err := old.Stat()
	if err != nil {
		return errors.Wrap(err)
	}

	err = writeAndRename(path, content, info, sync)
	if errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.EBUSY) || errors.Is(err, syscall.EROFS) {
		// The directory or the owner do not allow another file, or this one is mounted by itself.
		return errors.Wrap(os.WriteFile(path, content, FilePerms))
	}

	return err
}

// writeAndRename writes content to a new file next to the one at path, with the owner that info has and its mode without the
// rights of others, and renames it to that.
func writeAndRename(path string, content []byte, info os.FileInfo, sync bool) error {
	path, err := filepath.EvalSymlinks(path)
	if err != nil {
		return errors.Wrap(err)
	}

	prefix := "." + filepath.Base(path) + "."
	removeLeftovers(filepath.Dir(path), prefix)

	file, err := os.CreateTemp(filepath.Dir(path), prefix+"*")
	if err != nil {
		return errors.Wrap(err)
	}
	defer os.Remove(file.Name())
	defer file.Close()

	if stat, ok := info.Sys().(*syscall.Stat_t); ok {
		if err := file.Chown(int(stat.Uid), int(stat.Gid)); err != nil {
			return errors.Wrap(err)
		}
	}

	if err := file.Chmod(info.Mode().Perm() &^ 0o077); err != nil {
		return errors.Wrap(err)
	}

	if _, err := file.Write(content); err != nil {
		return errors.Wrap(err)
	}

	if sync {
		if err := file.Sync(); err != nil {
			return errors.Wrap(err)
		}
	}

	if err := file.Close(); err != nil {
		return errors.Wrap(err)
	}

	return errors.Wrap(os.Rename(file.Name(), path))
}

// removeLeftovers removes the files in dir that [os.CreateTemp] made with prefix, and that nobody has written to for an hour
// because their process was killed.
func removeLeftovers(dir, prefix string) {
	entries, _ := os.ReadDir(dir) //nolint:errcheck // making a new file fails then too

	for _, entry := range entries {
		number, ok := strings.CutPrefix(entry.Name(), prefix)
		if _, err := strconv.ParseUint(number, 10, 32); !ok || err != nil || !entry.Type().IsRegular() {
			continue
		}

		if info, err := entry.Info(); err == nil && time.Since(info.ModTime()) > time.Hour {
			errors.Unchecked(os.Remove(filepath.Join(dir, entry.Name())))
		}
	}
}

// hasPathPrefix checks whether path has the given prefix on a directory boundary.
// It returns the remaining suffix and true if the prefix matches.
// For example, hasPathPrefix("/home/user/proj", "/home/user") returns ("/proj", true)
// but hasPathPrefix("/home/user/project", "/home/user/proj") returns ("", false).
func hasPathPrefix(path, prefix string) (string, bool) {
	after, ok := strings.CutPrefix(path, prefix)
	if !ok {
		return "", false
	}

	if after != "" && after[0] != filepath.Separator {
		return "", false
	}

	return after, true
}

// Printable returns text with a question mark for each character that does not print, such as those that control a
// terminal. It keeps line breaks and tabs.
func Printable(text string) string {
	return strings.Map(func(char rune) rune {
		if char == '\n' || char == '\t' || unicode.IsPrint(char) {
			return char
		}

		return '?'
	}, text)
}

// PrintableLine is Printable with each run of whitespace replaced by a space, so that text that takes up part of
// a line cannot start another.
func PrintableLine(text string) string {
	return Printable(strings.Join(strings.Fields(text), " "))
}

// BinaryName returns the graft binary name for the given OS and architecture (e.g. "graft-linux-amd64").
func BinaryName(osName, archName string) string {
	return "graft-" + osName + "-" + archName
}

// BufferedLineWriter retains the last N (MaxLines) lines written to it.
type BufferedLineWriter struct {
	MaxLines int

	mu    sync.Mutex
	lines []string
}

func (blw *BufferedLineWriter) Write(data []byte) (int, error) {
	blw.mu.Lock()
	defer blw.mu.Unlock()

	// I'm just hoping that loggers write one line at a time :)
	if len(blw.lines)+1 > blw.MaxLines {
		// trim
		blw.lines = blw.lines[1:]
	}

	blw.lines = append(blw.lines, string(data))

	return len(data), nil
}

func (blw *BufferedLineWriter) Lines() []string {
	blw.mu.Lock()
	defer blw.mu.Unlock()

	return slices.Clone(blw.lines)
}

// IsCanceledError returns if the given error is some type of "cancelation" error, be it from
// the stdlib or gRPC.
func IsCanceledError(err error) bool {
	return errors.Is(err, context.Canceled) || status.Convert(err).Code() == codes.Canceled
}

// contextMutex is a mutex that a caller can stop waiting for. It has to be made with newContextMutex.
type contextMutex chan struct{}

func newContextMutex() contextMutex { return make(contextMutex, 1) }

func (mu contextMutex) Lock() { mu <- struct{}{} }

func (mu contextMutex) Unlock() { <-mu }

// LockContext is Lock, but returns the cause of the end of ctx if that comes first.
func (mu contextMutex) LockContext(ctx context.Context) error {
	select {
	case mu <- struct{}{}:
		return nil
	case <-ctx.Done():
		return errors.Wrap(context.Cause(ctx))
	}
}

// TryLock returns whether it could lock the mutex without waiting.
func (mu contextMutex) TryLock() bool {
	select {
	case mu <- struct{}{}:
		return true
	default:
		return false
	}
}

// contextUntil returns ctx, which also ends when other does, with the cause of that.
func contextUntil(ctx, other context.Context) (context.Context, func()) {
	joined, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(other, func() { cancel(context.Cause(other)) })

	return joined, func() {
		stop()
		cancel(nil)
	}
}

// SSHPath returns the ssh configuration path for the current user. OpenSSH compiles in the .ssh name,
// so there is no setting to look up.
func SSHPath() (string, error) {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return "", errors.Wrap(err)
	}

	return filepath.Join(homeDir, ".ssh"), nil
}

// graftConfigHome returns the config directory for Graft (~/.config/graft).
// Checks GRAFT_CONFIG_HOME first, then XDG_CONFIG_HOME/graft, then ~/.config/graft.
func graftConfigHome(homeDir string) string {
	if val := os.Getenv("GRAFT_CONFIG_HOME"); val != "" {
		return val
	}

	if val := os.Getenv("XDG_CONFIG_HOME"); val != "" {
		return filepath.Join(val, graftDirName)
	}

	return filepath.Join(homeDir, ".config", graftDirName)
}

// graftStateHome returns the state directory for Graft (~/.local/state/graft).
// Checks GRAFT_STATE_HOME first, then XDG_STATE_HOME/graft, then ~/.local/state/graft.
// Only valid for local paths; for remote-host paths use graftStateHomeRemote.
// The env vars consulted here don't transit through SSH.
func graftStateHome(homeDir string) string {
	if val := os.Getenv("GRAFT_STATE_HOME"); val != "" {
		return val
	}

	if val := os.Getenv("XDG_STATE_HOME"); val != "" {
		return filepath.Join(val, graftDirName)
	}

	return filepath.Join(homeDir, ".local", "state", graftDirName)
}

// graftStateHomeRemote returns the state directory for Graft on a remote host.
// Doesn't consult local env vars; those don't transit through SSH/docker, so
// the remote daemon always falls back to ~/.local/state/graft on its own
// filesystem and the local side has to match.
func graftStateHomeRemote(remoteHomeDir string) string {
	return filepath.Join(remoteHomeDir, ".local", "state", graftDirName)
}

// graftConfigHomeRemote is the config-dir counterpart to graftStateHomeRemote.
func graftConfigHomeRemote(remoteHomeDir string) string {
	return filepath.Join(remoteHomeDir, ".config", graftDirName)
}

// graftCacheHome returns the cache directory for Graft (~/.cache/graft).
// Checks GRAFT_CACHE_HOME first, then XDG_CACHE_HOME/graft, then ~/.cache/graft.
func graftCacheHome(homeDir string) string {
	if val := os.Getenv("GRAFT_CACHE_HOME"); val != "" {
		return val
	}

	if val := os.Getenv("XDG_CACHE_HOME"); val != "" {
		return filepath.Join(val, graftDirName)
	}

	return filepath.Join(homeDir, ".cache", graftDirName)
}

// DataDirectories outline where graft stores data.
type DataDirectories struct {
	Config string
	State  string
}

// ResolvedGraftDirs returns the resolved config and state directories for Graft.
func ResolvedGraftDirs() (DataDirectories, error) {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return DataDirectories{}, errors.Wrap(err)
	}

	return DataDirectories{Config: graftConfigHome(homeDir), State: graftStateHome(homeDir)}, nil
}

// DaemonCacheDir returns the cache directory for daemon binaries.
// Uses GRAFT_CACHE_HOME or XDG_CACHE_HOME, falling back to ~/.cache/graft/binaries.
func DaemonCacheDir() (string, error) {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return "", errors.Wrap(err)
	}

	return filepath.Join(graftCacheHome(homeDir), "binaries"), nil
}

// graftSyncDir returns the mutagen state directory for a daemon with the given
// role and identity. Mirrors daemonSocketPath's layout so two remote daemons
// sharing a host (different identities) get isolated session/cache/staging
// dirs instead of colliding under ~/.mutagen.
func graftSyncDir(homeDir string, role ServerRole, identity string) (string, error) {
	roleDir, err := roleSubdir(role)
	if err != nil {
		return "", err
	}

	parts := []string{graftStateHome(homeDir), roleDir}
	if identity != "" {
		parts = append(parts, identity)
	}

	parts = append(parts, "sync")

	return filepath.Join(parts...), nil
}

func daemonSocketPath(stateHome string, role ServerRole, identity string) (string, error) {
	roleDir, err := roleSubdir(role)
	if err != nil {
		return "", err
	}

	if identity != "" {
		return filepath.Join(stateHome, roleDir, identity, daemonSocketName), nil
	}

	return filepath.Join(stateHome, roleDir, daemonSocketName), nil
}

// DaemonSocketPathForCurrentHost returns the expected graft daemon socket path for the current user.
// Socket is stored in the state directory: $GRAFT_STATE_HOME/{local,remote}/graftd.sock.
func DaemonSocketPathForCurrentHost(role ServerRole) (string, error) {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return "", errors.Wrap(err)
	}

	return daemonSocketPath(graftStateHome(homeDir), role, "")
}

// DaemonSocketPathForRemote returns the expected graft daemon socket path for a remote user.
// Socket is stored in the state directory: ~/.local/state/graft/remote/graftd.sock.
// If identity is provided, the socket is namespaced under that identity.
//
// Ignores local env vars; see graftStateHomeRemote.
func DaemonSocketPathForRemote(homeDir, identity string) (string, error) {
	return daemonSocketPath(graftStateHomeRemote(homeDir), ServerRoleRemote, identity)
}

func rootConfigPath(configHome string, role ServerRole) (string, error) {
	roleDir, err := roleSubdir(role)
	if err != nil {
		return "", err
	}

	return filepath.Join(configHome, roleDir, "config.yml"), nil
}

// RootConfigPathForCurrentHost returns the expected graft config path for the current user.
// Uses GRAFT_CONFIG_HOME or XDG_CONFIG_HOME, falling back to ~/.config/graft/{local,remote}/config.yml.
func RootConfigPathForCurrentHost(role ServerRole) (string, error) {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return "", errors.Wrap(err)
	}

	return rootConfigPath(graftConfigHome(homeDir), role)
}

// RootConfigPathForRemote returns the expected graft config path for a remote user.
// Ignores local env vars; see graftStateHomeRemote.
func RootConfigPathForRemote(homeDir string) (string, error) {
	return rootConfigPath(graftConfigHomeRemote(homeDir), ServerRoleRemote)
}

func daemonLogsPath(stateHome string, role ServerRole) (string, error) {
	roleDir, err := roleSubdir(role)
	if err != nil {
		return "", err
	}

	return filepath.Join(stateHome, roleDir, "logs"), nil
}

// DaemonLogsPathForCurrentHost returns the expected graft daemon logs path for the current user.
// Uses GRAFT_STATE_HOME or XDG_STATE_HOME, falling back to ~/.local/state/graft/{local,remote}/logs.
func DaemonLogsPathForCurrentHost(role ServerRole) (string, error) {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return "", errors.Wrap(err)
	}

	return daemonLogsPath(graftStateHome(homeDir), role)
}

// DaemonLogsPathForRemote returns the expected graft daemon logs path for a remote user.
// Ignores local env vars; see graftStateHomeRemote.
func DaemonLogsPathForRemote(homeDir string) (string, error) {
	return daemonLogsPath(graftStateHomeRemote(homeDir), ServerRoleRemote)
}

// SessionsRoot returns the expected graft sessions path for the current user.
// Uses GRAFT_STATE_HOME or XDG_STATE_HOME, falling back to ~/.local/state/graft/local/sessions.
func SessionsRoot() (string, error) {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return "", errors.Wrap(err)
	}

	roleDir, err := roleSubdir(ServerRoleLocal)
	if err != nil {
		return "", err
	}

	return filepath.Join(graftStateHome(homeDir), roleDir, "sessions"), nil
}

// roleSubdir returns the subdirectory name for the given server role.
func roleSubdir(role ServerRole) (string, error) {
	switch role {
	case ServerRoleLocal:
		return "local", nil
	case ServerRoleRemote:
		return "remote", nil
	default:
		return "", errors.Errorf("unknown role %s", role)
	}
}

// SessionPath returns the expected session path for the given session PID of the current user.
func SessionPath(sessionPID uint64) (string, error) {
	sessionsRoot, err := SessionsRoot()
	if err != nil {
		return "", err
	}

	return SessionPathFromRoot(sessionsRoot, strconv.FormatUint(sessionPID, 10)), nil
}

// SessionPathFromRoot returns the session path for the given session root and pid. The session manager
// uses it with the root it was created with, which need not be the current user's.
func SessionPathFromRoot(sessionsRoot, sessionPID string) string {
	return filepath.Join(sessionsRoot, sessionPID)
}

// ParseDestination parses a URI, or an SSH URI without its scheme such as user@host:22.
func ParseDestination(destination string) (*url.URL, error) {
	if !strings.Contains(destination, "://") {
		destination = "ssh://" + destination
	}

	destURL, err := url.Parse(destination)
	if err != nil {
		return nil, errors.Wrap(err)
	}

	// A container has no ID yet when graft saves its creation ID.
	if destURL.Host == "" && (destURL.Scheme != dockerSchemeName || !destURL.Query().Has(creationIDParam)) {
		return nil, errors.Errorf("destination %q has no host", destination)
	}

	return destURL, nil
}

// rawForwarderACK is the acknowledgement sent by "graftd raw" once it has connected
// to the daemon's Unix socket and is ready to forward traffic.
const rawForwarderACK = "ACK"

// readRawForwarderACK reads the ACK from a raw forwarder's stdout.
// Returns nil if the ACK was received, or an error otherwise.
func readRawForwarderACK(stdout io.Reader) error {
	var buf [len(rawForwarderACK)]byte

	if _, err := io.ReadFull(stdout, buf[:]); err != nil {
		return errors.WrapPrefix(err, "error reading ACK from raw forwarder")
	}

	if string(buf[:]) != rawForwarderACK {
		return errors.Errorf("unexpected response from raw forwarder: %q", string(buf[:]))
	}

	return nil
}

// connIOPipe is a simple read/write forwarder (really a io.ReadWriteCloser) across two streams.
type connIOPipe struct {
	reader io.Reader
	writer io.WriteCloser
}

func (conn connIOPipe) Read(b []byte) (int, error) {
	n, err := conn.reader.Read(b)
	if err != nil {
		return n, errors.Wrap(err)
	}

	return n, nil
}

func (conn connIOPipe) Write(b []byte) (int, error) {
	n, err := conn.writer.Write(b)
	if err != nil {
		return n, errors.Wrap(err)
	}

	return n, nil
}

func (conn connIOPipe) Close() error {
	// we will let this close via the command stop. hopefully that's okay!
	return nil
}

func (conn connIOPipe) LocalAddr() net.Addr {
	return &net.IPAddr{}
}

func (conn connIOPipe) RemoteAddr() net.Addr {
	return &net.IPAddr{}
}

func (conn connIOPipe) SetDeadline(_ time.Time) error {
	return nil
}

func (conn connIOPipe) SetReadDeadline(_ time.Time) error {
	return nil
}

func (conn connIOPipe) SetWriteDeadline(_ time.Time) error {
	return nil
}

// ResolveConnectionName constructs a connection name from a possible set name and os name. If neither
// are set, a random name such as "brisk-otter-3f9a" is used.
func ResolveConnectionName(name, os string) string {
	if name == "" {
		name = os
	}

	if name == "" {
		name = randomConnectionName()
	}

	return name
}

// randomConnectionName returns a name that is easy to type and valid as a container name. The hex suffix
// keeps two of them from colliding.
func randomConnectionName() string {
	adjectives := []string{
		"amber", "bold", "brisk", "calm", "clever", "eager", "gentle", "happy",
		"keen", "lucky", "mellow", "nimble", "quiet", "sunny", "swift", "witty",
	}
	nouns := []string{
		"badger", "falcon", "finch", "fox", "heron", "lynx", "maple", "marten",
		"orchid", "otter", "panda", "raven", "robin", "spruce", "walnut", "willow",
	}
	random := uuid.New()

	return fmt.Sprintf("%s-%s-%x",
		adjectives[int(random[0])%len(adjectives)], nouns[int(random[1])%len(nouns)], random[2:4])
}

// flushingWriter wraps a writer and tracks how many visual terminal rows
// have been consumed, accounting for line wrapping based on terminal width.
type flushingWriter struct {
	w         io.Writer
	termWidth int
	rows      int
	col       int
}

func newFlushingWriter(w io.Writer) *flushingWriter {
	termWidth, _, err := term.GetSize(int(os.Stderr.Fd()))
	if err != nil {
		termWidth = 0
	}

	return &flushingWriter{w: w, termWidth: termWidth}
}

// Write writes s to the underlying writer and tracks the visual rows consumed.
func (fw *flushingWriter) Write(s string) {
	for _, b := range []byte(s) {
		switch b {
		case '\n':
			fw.rows++
			fw.col = 0
		case '\r':
			fw.col = 0
		default:
			fw.col++
			if fw.termWidth > 0 && fw.col >= fw.termWidth {
				fw.rows++
				fw.col = 0
			}
		}
	}

	fmt.Fprint(fw.w, s)
}

// Flush moves the cursor up to the start of the previously written output and clears it.
func (fw *flushingWriter) Flush() {
	if fw.rows > 0 {
		fmt.Fprintf(fw.w, "\033[%dA\033[J", fw.rows)
	}

	fw.rows = 0
	fw.col = 0
}
