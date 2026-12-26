package graft

import (
	"cmp"
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"go.viam.com/test"
)

// standInForDaemon lets a program with the given name pass for a daemon in the test.
func standInForDaemon(t *testing.T, name string) {
	t.Helper()

	old := daemonNamePrefix
	daemonNamePrefix = name

	t.Cleanup(func() { daemonNamePrefix = old })
}

func TestKillDaemonByPIDFileNoPIDFile(t *testing.T) {
	dir := t.TempDir()
	pidPath := filepath.Join(dir, daemonPIDFileName)

	// Should be a no-op when the file doesn't exist.
	test.That(t, killDaemonByPIDFile(pidPath), test.ShouldBeNil)
}

func TestKillDaemonByPIDFileUnreadable(t *testing.T) {
	dir := t.TempDir()
	pidPath := filepath.Join(dir, daemonPIDFileName)

	// A directory where the PID file should be cannot be read; the old daemon
	// is then unidentifiable and must be treated as unkillable so the caller
	// can abort instead of starting a second daemon over it.
	test.That(t, os.Mkdir(pidPath, 0o700), test.ShouldBeNil)

	err := killDaemonByPIDFile(pidPath)
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, "error reading PID file")
}

func TestKillDaemonByPIDFileInvalidContent(t *testing.T) {
	dir := t.TempDir()
	pidPath := filepath.Join(dir, daemonPIDFileName)

	test.That(t, os.WriteFile(pidPath, []byte("garbage"), 0o600), test.ShouldBeNil)

	test.That(t, killDaemonByPIDFile(pidPath), test.ShouldBeNil)
}

func TestKillDaemonByPIDFileStalePID(t *testing.T) {
	// Start a process and wait for it to exit so we have a dead PID.
	cmd := exec.CommandContext(context.Background(), "true")
	test.That(t, cmd.Start(), test.ShouldBeNil)
	test.That(t, cmd.Wait(), test.ShouldBeNil)

	deadPID := cmd.Process.Pid

	dir := t.TempDir()
	pidPath := filepath.Join(dir, daemonPIDFileName)

	test.That(t, os.WriteFile(pidPath, []byte(strconv.Itoa(deadPID)), 0o600), test.ShouldBeNil)

	test.That(t, killDaemonByPIDFile(pidPath), test.ShouldBeNil)
}

func TestKillDaemonByPIDFileLiveProcess(t *testing.T) {
	standInForDaemon(t, "sleep")

	// Start a sleep process that we can kill.
	cmd := exec.CommandContext(context.Background(), "sleep", "60")
	test.That(t, cmd.Start(), test.ShouldBeNil)

	pid := cmd.Process.Pid

	// Reap in background so zombie doesn't linger after kill.
	waitDone := make(chan struct{})

	go func() {
		cmd.Wait() //nolint:errcheck
		close(waitDone)
	}()

	dir := t.TempDir()
	pidPath := filepath.Join(dir, daemonPIDFileName)

	test.That(t, os.WriteFile(pidPath, []byte(strconv.Itoa(pid)), 0o600), test.ShouldBeNil)

	test.That(t, killDaemonByPIDFile(pidPath), test.ShouldBeNil)

	// Wait for reaping to complete.
	<-waitDone

	// Process should be dead.
	err := syscall.Kill(pid, 0)
	test.That(t, err, test.ShouldNotBeNil)

	// PID file should be removed.
	_, err = os.Stat(pidPath)
	test.That(t, os.IsNotExist(err), test.ShouldBeTrue)
}

// startListener starts a process that listens on a unix socket at path and never accepts a connection. It returns its PID,
// and a channel that is closed once it has ended.
func startListener(t *testing.T, path string) (int, <-chan struct{}) {
	t.Helper()

	cmd := exec.CommandContext(t.Context(), os.Args[0]) //nolint:gosec // this test binary

	cmd.Env = append(os.Environ(), listenForTestEnv+"="+path)

	ready, err := cmd.StdoutPipe()
	test.That(t, err, test.ShouldBeNil)
	test.That(t, cmd.Start(), test.ShouldBeNil)

	_, err = ready.Read(make([]byte, 1))
	test.That(t, err, test.ShouldBeNil)

	ended := make(chan struct{})

	go func() {
		defer close(ended)

		cmd.Wait() //nolint:errcheck // it is killed
	}()

	t.Cleanup(func() {
		cmd.Process.Kill() //nolint:errcheck // it can have ended
		<-ended
	})

	return cmd.Process.Pid, ended
}

func TestKillDaemonByPIDFileOnlyIfItIsTheDaemon(t *testing.T) {
	for _, tc := range []struct {
		name     string
		listenOn string
		age      time.Duration // of the PID file
		program  string        // the name that a daemon has, or empty if this one has it
		content  string        // of the PID file, if it is not the PID of the process
		isDaemon bool
	}{
		{name: "a process that got the PID later stays", listenOn: "other.sock", age: time.Hour},
		// The file can be younger than the process if it was copied.
		{name: "another program stays", listenOn: "other.sock", program: "graft"},
		// Its start is later than the file if the clock was set forward since.
		{name: "a process that has the daemon's socket is the daemon", listenOn: daemonSocketName, age: time.Hour, isDaemon: true},
		{name: "also if the file names another", listenOn: daemonSocketName, content: "1", isDaemon: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := mkShortTempDir(t, "pid-")
			pidPath := filepath.Join(dir, daemonPIDFileName)
			pid, _ := startListener(t, filepath.Join(dir, tc.listenOn))

			test.That(t, os.WriteFile(pidPath, []byte(cmp.Or(tc.content, strconv.Itoa(pid))), 0o600), test.ShouldBeNil)
			standInForDaemon(t, tc.program)

			written := time.Now().Add(-tc.age)
			test.That(t, os.Chtimes(pidPath, written, written), test.ShouldBeNil)
			test.That(t, killDaemonByPIDFile(pidPath), test.ShouldBeNil)
			test.That(t, syscall.Kill(pid, 0) == nil, test.ShouldEqual, !tc.isDaemon)
		})
	}
}

func TestNoDaemonStartsBesideOneThatHangs(t *testing.T) {
	standInForDaemon(t, "") // the test binary

	dir := mkShortTempDir(t, "pid-")
	path := filepath.Join(dir, daemonSocketName)
	pid, ended := startListener(t, path)

	test.That(t, os.WriteFile(filepath.Join(dir, daemonPIDFileName), []byte(strconv.Itoa(pid)), 0o600), test.ShouldBeNil)

	// Clients that gave up still wait in the queue, until it is full.
	for range 5000 {
		conn, err := net.Dial("unix", path) //nolint:noctx // it does not wait
		if err != nil {
			break
		}

		conn.Close()
	}

	_, err := listenDaemonSocket(path)
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, "daemon already running")
	test.That(t, killDaemonByPIDFile(filepath.Join(dir, daemonPIDFileName)), test.ShouldBeNil)
	<-ended

	listener, err := listenDaemonSocket(path)
	test.That(t, err, test.ShouldBeNil)
	listener.Close()
}

func TestListenDaemonSocketOnPlainFile(t *testing.T) {
	path := filepath.Join(mkShortTempDir(t, "pid-"), daemonSocketName)
	test.That(t, os.WriteFile(path, []byte("mine"), 0o600), test.ShouldBeNil)

	_, err := listenDaemonSocket(path)
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, path+" is not a socket")
	test.That(t, localPathExists(path), test.ShouldBeTrue)
}

func TestKillDaemonByPIDFileStartingProcess(t *testing.T) {
	threadID := os.Getpid()

	// Only Linux lists threads here.
	threads, _ := os.ReadDir("/proc/self/task") //nolint:errcheck
	for _, thread := range threads {
		if id, err := strconv.Atoi(thread.Name()); err == nil && id != os.Getpid() {
			threadID = id
		}
	}

	for _, tc := range []struct {
		name string
		pid  int
	}{
		{name: "the starting daemon itself", pid: os.Getpid()},
		{name: "the process starting the daemon", pid: os.Getppid()},
		{name: "a thread of the starting daemon", pid: threadID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := processSignal

			t.Cleanup(func() { processSignal = old })

			var signalled []int

			processSignal = func(pid int, _ syscall.Signal) error {
				signalled = append(signalled, pid)

				return nil
			}

			pidPath := filepath.Join(t.TempDir(), daemonPIDFileName)
			test.That(t, os.WriteFile(pidPath, []byte(strconv.Itoa(tc.pid)), 0o600), test.ShouldBeNil)

			test.That(t, killDaemonByPIDFile(pidPath), test.ShouldBeNil)
			test.That(t, signalled, test.ShouldBeEmpty)
		})
	}
}

func TestKillDaemonByPIDFileESRCHRaces(t *testing.T) {
	t.Run("daemon dies between liveness probe and SIGTERM", func(t *testing.T) {
		standInForDaemon(t, "sleep")

		old := processSignal

		t.Cleanup(func() { processSignal = old })

		processSignal = func(pid int, sig syscall.Signal) error {
			if sig == syscall.SIGTERM {
				// Process already gone: SIGTERM races its exit.
				return syscall.ESRCH
			}

			return syscall.Kill(pid, sig)
		}

		// A live process so the initial liveness probe succeeds.
		cmd := exec.CommandContext(context.Background(), "sleep", "60")
		test.That(t, cmd.Start(), test.ShouldBeNil)

		waitDone := make(chan struct{})

		go func() {
			cmd.Wait() //nolint:errcheck
			close(waitDone)
		}()

		pid := cmd.Process.Pid

		t.Cleanup(func() {
			cmd.Process.Kill() //nolint:errcheck // best effort cleanup
			<-waitDone
		})

		dir := t.TempDir()
		pidPath := filepath.Join(dir, daemonPIDFileName)
		test.That(t, os.WriteFile(pidPath, []byte(strconv.Itoa(pid)), 0o600), test.ShouldBeNil)

		// ESRCH means the old daemon is gone, which is exactly what --replace
		// wants; it must not abort.
		test.That(t, killDaemonByPIDFile(pidPath), test.ShouldBeNil)

		_, err := os.Stat(pidPath)
		test.That(t, os.IsNotExist(err), test.ShouldBeTrue)
	})

	t.Run("daemon dies between SIGTERM wait and SIGKILL", func(t *testing.T) {
		standInForDaemon(t, "") // it becomes the sleep at its end

		old := processSignal

		t.Cleanup(func() { processSignal = old })

		oldWait := replaceSIGTERMWait
		replaceSIGTERMWait = 100 * time.Millisecond

		t.Cleanup(func() { replaceSIGTERMWait = oldWait })

		processSignal = func(pid int, sig syscall.Signal) error {
			if sig == syscall.SIGKILL {
				return syscall.ESRCH
			}

			return syscall.Kill(pid, sig)
		}

		// SIGTERM-resistant (trapped) but SIGKILLable live process.
		dir := t.TempDir()
		readyPath := filepath.Join(dir, "ready")

		trapCmd := "trap '' TERM; touch " + readyPath + "; sleep 60"
		cmd := exec.CommandContext(context.Background(), "bash", "-c", trapCmd)
		test.That(t, cmd.Start(), test.ShouldBeNil)

		waitDone := make(chan struct{})

		go func() {
			cmd.Wait() //nolint:errcheck
			close(waitDone)
		}()

		pid := cmd.Process.Pid

		t.Cleanup(func() {
			cmd.Process.Kill() //nolint:errcheck // best effort cleanup
			<-waitDone
		})

		deadline := time.Now().Add(5 * time.Second)

		for {
			if _, err := os.Stat(readyPath); err == nil {
				break
			}

			if time.Now().After(deadline) {
				test.That(t, "trapped process never signaled readiness", test.ShouldBeEmpty)
			}

			time.Sleep(10 * time.Millisecond)
		}

		pidPath := filepath.Join(dir, daemonPIDFileName)
		test.That(t, os.WriteFile(pidPath, []byte(strconv.Itoa(pid)), 0o600), test.ShouldBeNil)

		test.That(t, killDaemonByPIDFile(pidPath), test.ShouldBeNil)

		_, err := os.Stat(pidPath)
		test.That(t, os.IsNotExist(err), test.ShouldBeTrue)
	})
}

func TestKillDaemonByPIDFileSIGTERMResistant(t *testing.T) {
	standInForDaemon(t, "") // it becomes the sleep at its end

	// The production SIGTERM window is generous (it covers a daemon
	// gracefully terminating its managed commands); shorten it so the test
	// exercises the SIGKILL escalation quickly.
	oldWait := replaceSIGTERMWait
	replaceSIGTERMWait = 500 * time.Millisecond

	t.Cleanup(func() { replaceSIGTERMWait = oldWait })

	dir := t.TempDir()
	readyPath := filepath.Join(dir, "ready")

	// Start a bash process that traps SIGTERM, signals readiness, then sleeps.
	cmd := exec.CommandContext(context.Background(), "bash", "-c", "trap '' TERM; touch "+readyPath+"; sleep 60") //nolint:gosec // test helper
	test.That(t, cmd.Start(), test.ShouldBeNil)

	pid := cmd.Process.Pid

	// Reap in background so zombie doesn't linger after kill.
	waitDone := make(chan struct{})

	go func() {
		cmd.Wait() //nolint:errcheck
		close(waitDone)
	}()

	// Wait for the trap to be set up.
	for {
		if _, err := os.Stat(readyPath); err == nil {
			break
		}

		time.Sleep(10 * time.Millisecond)
	}

	pidPath := filepath.Join(dir, daemonPIDFileName)

	test.That(t, os.WriteFile(pidPath, []byte(strconv.Itoa(pid)), 0o600), test.ShouldBeNil)

	killErr := make(chan error, 1)

	go func() { killErr <- killDaemonByPIDFile(pidPath) }()

	// Should complete within a reasonable time (SIGTERM wait + SIGKILL wait + buffer).
	select {
	case err := <-killErr:
		test.That(t, err, test.ShouldBeNil)
	case <-time.After(10 * time.Second):
		test.That(t, "killDaemonByPIDFile did not complete in time", test.ShouldBeEmpty)
	}

	// Wait for reaping to complete.
	<-waitDone

	// Process should be dead after SIGKILL.
	err := syscall.Kill(pid, 0)
	test.That(t, err, test.ShouldNotBeNil)

	// PID file should be removed.
	_, err = os.Stat(pidPath)
	test.That(t, os.IsNotExist(err), test.ShouldBeTrue)
}
