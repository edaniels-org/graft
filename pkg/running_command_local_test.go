package graft

import (
	"bufio"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.viam.com/test"
)

// waitForProcessGone polls until the pid no longer exists, or fails the test
// after a deadline.
func waitForProcessGone(t *testing.T, pid int) {
	t.Helper()

	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()

	deadline := time.After(5 * time.Second)

	for {
		if killErr := syscall.Kill(pid, syscall.Signal(0)); killErr != nil {
			return
		}

		select {
		case <-ticker.C:
		case <-deadline:
			t.Fatalf("process %d still alive", pid)
		}
	}
}

func TestExecuteLocalCommandNonPtyGetsOwnProcessGroup(t *testing.T) {
	cmd, err := ExecuteLocalCommand(
		t.Context(),
		[]string{"sh", "-c", "read line"},
		nil,   // no pty
		false, // no redirect stdout
		false, // no redirect stderr
	)
	test.That(t, err, test.ShouldBeNil)

	pgid, err := syscall.Getpgid(cmd.PID())
	test.That(t, err, test.ShouldBeNil)
	test.That(t, pgid, test.ShouldEqual, cmd.PID())
	test.That(t, pgid, test.ShouldNotEqual, syscall.Getpgrp())

	test.That(t, cmd.Stdin().Close(), test.ShouldBeNil)

	_, waitErr := cmd.Wait()
	cmd.Release()
	test.That(t, waitErr, test.ShouldBeNil)
}

func TestLocalCommandSignalReachesGrandchildren(t *testing.T) {
	// The shell prints the pid of a backgrounded sleep (a grandchild of the
	// daemon) and then waits. Signaling the command must terminate the whole
	// process group, grandchild included.
	cmd, err := ExecuteLocalCommand(
		t.Context(),
		[]string{"sh", "-c", "sleep 300 & echo $!; wait"},
		nil,   // no pty
		false, // no redirect stdout
		false, // no redirect stderr
	)
	test.That(t, err, test.ShouldBeNil)

	line, err := bufio.NewReader(cmd.Stdout()).ReadString('\n')
	test.That(t, err, test.ShouldBeNil)

	grandchildPID, err := strconv.Atoi(strings.TrimSpace(line))
	test.That(t, err, test.ShouldBeNil)

	test.That(t, cmd.Signal(SignalTerminate), test.ShouldBeNil)

	_, waitErr := cmd.Wait()
	test.That(t, waitErr, test.ShouldBeNil)
	cmd.Release()

	waitForProcessGone(t, grandchildPID)
	waitForProcessGone(t, cmd.PID())
}

func TestLocalCommandSignalKill(t *testing.T) {
	cmd, err := ExecuteLocalCommand(
		t.Context(),
		[]string{"sh", "-c", "trap '' TERM; read line"},
		nil,   // no pty
		false, // no redirect stdout
		false, // no redirect stderr
	)
	test.That(t, err, test.ShouldBeNil)

	test.That(t, cmd.Signal(SignalKill), test.ShouldBeNil)

	_, waitErr := cmd.Wait()
	test.That(t, waitErr, test.ShouldBeNil)
	cmd.Release()

	waitForProcessGone(t, cmd.PID())
}

// A command that is paused has not ended.
func TestLocalCommandWaitsWhilePaused(t *testing.T) {
	cmd, err := ExecuteLocalCommand(t.Context(), []string{"sh", "-c", "read line; exit 7"}, nil, false, false)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, cmd.Signal("STOP"), test.ShouldBeNil)

	ended := make(chan int, 1)

	go func() {
		exitStatus, _ := cmd.Wait() //nolint:errcheck // the status is -1 then
		ended <- exitStatus
	}()

	select {
	case exitStatus := <-ended:
		t.Fatalf("a paused command counts as ended with status %d", exitStatus)
	case <-time.After(300 * time.Millisecond):
	}

	_, err = cmd.Stdin().Write([]byte("\n"))
	test.That(t, err, test.ShouldBeNil)
	test.That(t, cmd.Signal("CONT"), test.ShouldBeNil)
	test.That(t, <-ended, test.ShouldEqual, 7)
	cmd.Release()
}

func TestCommandRunsOnlyInItsDirectory(t *testing.T) {
	for _, shellPath := range findShellPaths(t, "sh", "bash", "zsh") {
		for _, tc := range []struct{ cwd, script, want string }{
			{"/", "true & pwd", "/\n"},
			{"/nonexistent", "echo a; echo b", ""},
		} {
			argv := makeCommandWrappedInShell(shellPath, tc.cwd, tc.script, nil, false, "")
			output, err := exec.CommandContext(t.Context(), argv[0], argv[1:]...).Output() //nolint:gosec // test command
			test.That(t, string(output), test.ShouldEqual, tc.want)
			test.That(t, err == nil, test.ShouldEqual, tc.want != "")
		}
	}
}

func TestLocalCommandClosesItsPipes(t *testing.T) {
	cmd, err := ExecuteLocalCommand(t.Context(), []string{"true"}, nil, false, false)
	test.That(t, err, test.ShouldBeNil)

	_, err = cmd.Wait()
	test.That(t, err, test.ShouldBeNil)

	cmd.Release()

	_, err = cmd.Stdin().Write([]byte("x"))
	test.That(t, err, test.ShouldWrap, os.ErrClosed)

	for _, output := range []io.Reader{cmd.Stdout(), cmd.Stderr()} {
		_, err = output.Read(make([]byte, 1))
		test.That(t, err, test.ShouldWrap, os.ErrClosed)
	}
}

func TestExecuteLocalCommandRedirectStdoutCompletes(t *testing.T) {
	// This test verifies that a command with redirected stdout
	// properly delivers output and exits without hanging. Previously,
	// io.Pipe was used for the redirect which caused a deadlock:
	// the pipe writer was only closed in Release() which ran after
	// waiting for readers, but readers blocked waiting for EOF from
	// the never-closed pipe writer.
	cmd, err := ExecuteLocalCommand(
		t.Context(),
		[]string{"echo", "hello"},
		nil,   // no pty
		true,  // redirect stdout
		false, // no redirect stderr
	)
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(cmd.Release)

	done := make(chan struct{})

	var (
		stdout  []byte
		readErr error
	)

	go func() {
		defer close(done)

		stdout, readErr = io.ReadAll(cmd.Stdout())
	}()

	waitStatus, waitErr := cmd.Wait()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stdout reader to finish")
	}

	test.That(t, readErr, test.ShouldBeNil)
	test.That(t, waitErr, test.ShouldBeNil)
	test.That(t, waitStatus, test.ShouldEqual, 0)
	test.That(t, string(stdout), test.ShouldEqual, "hello\n")
}

func TestExecuteLocalCommandRedirectStderrCompletes(t *testing.T) {
	cmd, err := ExecuteLocalCommand(
		t.Context(),
		[]string{"sh", "-c", "echo err >&2"},
		nil,   // no pty
		false, // no redirect stdout
		true,  // redirect stderr
	)
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(cmd.Release)

	done := make(chan struct{})

	var (
		stderr  []byte
		readErr error
	)

	go func() {
		defer close(done)

		stderr, readErr = io.ReadAll(cmd.Stderr())
	}()

	waitStatus, waitErr := cmd.Wait()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stderr reader to finish")
	}

	test.That(t, readErr, test.ShouldBeNil)
	test.That(t, waitErr, test.ShouldBeNil)
	test.That(t, waitStatus, test.ShouldEqual, 0)
	test.That(t, string(stderr), test.ShouldEqual, "err\n")
}

func TestExecuteLocalCommandPtyWithBothOutputsRedirected(t *testing.T) {
	cmd, err := ExecuteLocalCommand(t.Context(),
		[]string{"sh", "-c", "read line; echo out $line; echo err >&2; exit 3"}, terminalSize(true, 0, 0), true, true)
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(cmd.Release)

	// The terminal echoes this, and on macOS the command cannot exit while that echo is unread.
	_, err = cmd.Stdin().Write([]byte("hi\n"))
	test.That(t, err, test.ShouldBeNil)

	stdout, err := io.ReadAll(cmd.Stdout())
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(stdout), test.ShouldEqual, "out hi\n")

	stderr, err := io.ReadAll(cmd.Stderr())
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(stderr), test.ShouldEqual, "err\n")

	exitStatus, err := cmd.Wait()
	test.That(t, err, test.ShouldBeNil)
	test.That(t, exitStatus, test.ShouldEqual, 3)
}

func TestSignalFromNameAliases(t *testing.T) {
	for _, name := range []string{"SIGTERM", "TERM", "term", "sigterm"} {
		sig, err := signalFromName(name)
		test.That(t, err, test.ShouldBeNil)
		test.That(t, sig, test.ShouldEqual, syscall.SIGTERM)
	}

	sig, err := signalFromName("usr1")
	test.That(t, err, test.ShouldBeNil)
	test.That(t, sig, test.ShouldEqual, syscall.SIGUSR1)

	_, err = signalFromName("NOTASIGNAL")
	test.That(t, err, test.ShouldNotBeNil)
}
