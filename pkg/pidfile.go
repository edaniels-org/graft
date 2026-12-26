package graft

import (
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/edaniels/graft/errors"
)

// replaceSIGTERMWait is how long --replace waits for the old daemon to exit
// after SIGTERM before escalating to SIGKILL. The window covers the old
// daemon's worst-case orderly shutdown: terminating its managed commands
// (kill grace + drain grace, both bounded) plus slack. Escalating too early
// would SIGKILL it mid-cleanup and leave that work to the new daemon's
// stale-command reconciliation. The wait polls, so a healthy daemon exits
// well before the deadline. A variable for tests.
var replaceSIGTERMWait = defaultKillGrace + defaultDrainGrace + 5*time.Second

// processSignal is syscall.Kill; a variable so tests can simulate process
// death racing signal delivery.
var processSignal = syscall.Kill

// daemonNamePrefix is what the names of the processes of all daemons start with; a variable so that tests can have others
// stand in for one.
var daemonNamePrefix = "graft"

// isSecondaryThread returns whether pid is the ID of a Linux thread that is not the main thread of
// its process. Signals to such an ID reach the process, but a PID file never has one.
func isSecondaryThread(pid int) bool {
	status, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/status")

	return err == nil && !strings.Contains(string(status), "\nTgid:\t"+strconv.Itoa(pid)+"\n")
}

// isSocketServed returns whether a process listens on the unix socket at path. A daemon that was killed leaves its socket.
func isSocketServed(path string) bool {
	conn, err := net.Dial("unix", path) //nolint:noctx // it does not wait for the other side
	if err == nil {
		conn.Close()

		return true
	}

	// The last two are for a path that is too long, and on macOS for a file that is no socket.
	return !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ECONNREFUSED) &&
		!errors.Is(err, syscall.EINVAL) && !errors.Is(err, syscall.ENOTSOCK)
}

// checkNoDaemon returns an error if a daemon runs on the socket at path.
func checkNoDaemon(path string) error {
	if !isSocketServed(path) {
		// macOS also refuses connections to a daemon that hangs, once too many wait.
		pid, err := runningDaemon(filepath.Join(filepath.Dir(path), daemonPIDFileName))
		if pid == 0 {
			return err
		}
	}

	replaceArgs := slices.DeleteFunc(slices.Clone(os.Args), func(arg string) bool {
		return strings.HasPrefix(arg, "--is-daemonized") || strings.HasPrefix(arg, "--is-restart")
	})

	return errors.Errorf("daemon already running on %s (use %s --replace if needed)", path, strings.Join(replaceArgs, " "))
}

// listenDaemonSocket listens on the unix socket at path, also if a daemon that is gone left it there. An error is returned if
// another daemon runs.
func listenDaemonSocket(path string) (net.Listener, error) {
	// Of two daemons that start at once, one must not remove the new socket of the other.
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return nil, errors.Wrap(err)
	}
	defer dir.Close()

	if err := syscall.Flock(int(dir.Fd()), syscall.LOCK_EX); err != nil {
		slog.Debug("error locking directory of daemon socket", "error", err)
	}

	if err := checkNoDaemon(path); err != nil {
		return nil, err
	}

	if info, err := os.Lstat(path); err == nil && info.Mode().Type() == os.ModeSocket {
		if err = os.Remove(path); err != nil {
			return nil, errors.Wrap(err)
		}
	} else if err == nil && (info.Mode().IsRegular() || info.IsDir()) {
		return nil, errors.Errorf("%s is not a socket, and graft needs that path for one: move it away and start the daemon again", path)
	}

	return listenUnixSocket(path)
}

// wrotePIDFile returns whether the running process with the PID in the file is the daemon that wrote it. Another process can
// have got the PID if the daemon had no chance to remove the file, as after a power loss.
func wrotePIDFile(pid int, pidPath string) bool {
	info, err := os.Stat(pidPath)
	if err != nil || !strings.HasPrefix(processName(pid), daemonNamePrefix) {
		return false
	}

	started, err := startOfProcess(pid)

	// Some file systems keep only whole seconds.
	return err == nil && !started.After(info.ModTime().Add(time.Second))
}

// socketOwner returns the PID of the process that listens on the unix socket at path, or 0 if there is none.
func socketOwner(path string) int {
	conn, err := net.Dial("unix", path) //nolint:noctx // it does not wait for the other side
	if err != nil {
		return 0
	}
	defer conn.Close()

	unixConn, ok := conn.(*net.UnixConn)
	if !ok {
		return 0
	}

	raw, err := unixConn.SyscallConn()
	if err != nil {
		return 0
	}

	var pid int

	if err := raw.Control(func(fd uintptr) { pid = peerPID(int(fd)) }); err != nil {
		return 0
	}

	return pid
}

// runningDaemon returns the PID of the daemon that has the PID file, or 0 if none runs. The process that listens on the
// daemon's socket is the daemon, whatever the file says. An error is returned if the file can not be read.
func runningDaemon(pidPath string) (int, error) {
	if owner := socketOwner(filepath.Join(filepath.Dir(pidPath), daemonSocketName)); owner != 0 && owner != os.Getpid() {
		return owner, nil
	}

	data, err := os.ReadFile(pidPath)
	if os.IsNotExist(err) {
		return 0, nil
	}

	if err != nil {
		return 0, errors.WrapPrefix(err, "error reading PID file "+pidPath)
	}

	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		slog.Warn("invalid PID file content", "path", pidPath, "content", string(data))

		return 0, nil //nolint:nilerr // no daemon wrote that
	}

	// After a pid namespace starts over, as when a container restarts, the recorded pid can
	// belong to this daemon, to the process starting it, or to a thread of either. None is a
	// previous daemon, and signalling any of them would kill the start in progress.
	if pid <= 0 || pid == os.Getpid() || pid == os.Getppid() || isSecondaryThread(pid) {
		return 0, nil
	}

	if processSignal(pid, 0) != nil || !wrotePIDFile(pid, pidPath) {
		return 0, nil //nolint:nilerr // the probe error here means the process is gone
	}

	return pid, nil
}

// removePIDFile removes the PID file unless it is that of another daemon than pid, which has started meanwhile.
func removePIDFile(pidPath string, pid int) {
	if data, err := os.ReadFile(pidPath); err == nil && string(data) == strconv.Itoa(pid) {
		os.Remove(pidPath)
	}
}

// killDaemonByPIDFile ends the daemon that has the PID file and removes the file. It is used during --replace to terminate a
// previous daemon before taking over. A nil error means no old daemon
// survives (it may never have existed); any failure to kill a live process is
// returned so the caller can abort instead of starting a second daemon over a
// live one.
func killDaemonByPIDFile(pidPath string) error {
	pid, err := runningDaemon(pidPath)
	if pid == 0 {
		return err
	}

	defer removePIDFile(pidPath, pid)

	slog.Info("killing previous daemon", "pid", pid)

	// Try graceful shutdown with SIGTERM first.
	if err := processSignal(pid, syscall.SIGTERM); err != nil {
		// The process died between the liveness probe and the signal; ESRCH
		// means it is gone, which is exactly what --replace wants.
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}

		return errors.WrapPrefix(err, "error sending SIGTERM to old daemon (pid "+strconv.Itoa(pid)+")")
	}

	if waitForProcessDeath(pid, replaceSIGTERMWait) {
		return nil
	}

	// Still alive after SIGTERM wait; escalate to SIGKILL.
	slog.Warn("old daemon did not exit after SIGTERM, sending SIGKILL", "pid", pid)

	if err := processSignal(pid, syscall.SIGKILL); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}

		return errors.WrapPrefix(err, "error sending SIGKILL to old daemon (pid "+strconv.Itoa(pid)+")")
	}

	if !waitForProcessDeath(pid, 2*time.Second) {
		return errors.New("old daemon (pid " + strconv.Itoa(pid) + ") still alive after SIGKILL")
	}

	return nil
}

// waitForProcessDeath polls kill(pid, 0) until the process is dead or the
// timeout expires. Returns true if the process died.
func waitForProcessDeath(pid int, timeout time.Duration) bool {
	const pollInterval = 50 * time.Millisecond

	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if err := processSignal(pid, 0); err != nil {
			return true
		}

		time.Sleep(pollInterval)
	}

	return false
}
