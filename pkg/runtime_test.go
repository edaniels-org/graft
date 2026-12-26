package graft

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.viam.com/test"

	"github.com/edaniels/graft/errors"
)

func TestCollectCommandsFromPATH(t *testing.T) {
	// The profile PATH refresh is exercised by its own tests; disable it here
	// so this test can exercise collectCommandsFromPATH with a deliberately
	// constructed PATH without interference from bash -ic capturing a different
	// one from the test runner's shell profile.
	t.Cleanup(resetFreshPATHCacheForTest)
	disablePATHRefresh(t)

	tempDirGlobal := t.TempDir()
	tempDirByDir1 := t.TempDir()
	tempDirByDir2 := t.TempDir()

	exec1, err := os.Create(filepath.Join(tempDirGlobal, "exec1"))
	test.That(t, err, test.ShouldBeNil)

	exec2, err := os.Create(filepath.Join(tempDirGlobal, "exec2"))
	test.That(t, err, test.ShouldBeNil)

	exec3, err := os.Create(filepath.Join(tempDirByDir1, "exec3"))
	test.That(t, err, test.ShouldBeNil)
	exec4, err := os.Create(filepath.Join(tempDirByDir1, "exec4"))
	test.That(t, err, test.ShouldBeNil)

	exec5, err := os.Create(filepath.Join(tempDirByDir2, "exec5"))
	test.That(t, err, test.ShouldBeNil)
	exec6, err := os.Create(filepath.Join(tempDirByDir2, "exec6"))
	test.That(t, err, test.ShouldBeNil)

	newPath := tempDirGlobal

	curPath := os.Getenv("PATH")
	if curPath != "" {
		newPath = newPath + ":" + curPath
	}

	t.Setenv("PATH", newPath)

	// A daemon that an earlier test stopped may still have captured the previous $PATH.
	freshPATHMu.Lock()

	shellPATHNext = time.Time{}

	freshPATHMu.Unlock()

	collected, byDir := collectCommandsFromPATH(nil)
	test.That(t, collected, test.ShouldNotContain, exec1.Name())
	test.That(t, collected, test.ShouldNotContain, exec2.Name())
	test.That(t, byDir, test.ShouldBeEmpty)

	test.That(t, exec1.Chmod(0o777), test.ShouldBeNil)
	test.That(t, exec2.Chmod(0o777), test.ShouldBeNil)
	test.That(t, exec3.Chmod(0o777), test.ShouldBeNil)
	test.That(t, exec4.Chmod(0o777), test.ShouldBeNil)
	test.That(t, exec5.Chmod(0o777), test.ShouldBeNil)
	test.That(t, exec6.Chmod(0o777), test.ShouldBeNil)

	collected, byDir = collectCommandsFromPATH(map[string][]string{
		"prov1": {tempDirByDir1, tempDirByDir2},
		"prov2": {tempDirByDir2},
	})
	test.That(t, collected, test.ShouldContain, exec1.Name())
	test.That(t, collected, test.ShouldContain, exec2.Name())
	test.That(t, byDir, test.ShouldResemble, map[string][]string{
		"prov1": {exec3.Name(), exec4.Name(), exec5.Name(), exec6.Name()},
		"prov2": {exec5.Name(), exec6.Name()},
	})
}

// TestRefreshPATHFromShellInit exercises the whole refresh pipeline; marker
// parsing, dedupe, $PATH rewrite, shell gating, error handling, TTL; through
// the public entrypoint. Helper-level tests would be redundant.
func TestRefreshPATHFromShellInit(t *testing.T) {
	waitForCommandDiscovery(t)

	prevRunner := refreshPATHShellRunner

	t.Cleanup(func() {
		refreshPATHShellRunner = prevRunner

		resetFreshPATHCacheForTest()
	})

	t.Run("bash: sources rc + profile files, markers isolate PATH, dedup applies", func(t *testing.T) {
		resetFreshPATHCacheForTest()
		t.Setenv("SHELL", "/bin/bash")
		t.Setenv("PATH", "/original:/bin")

		calls := 0
		refreshPATHShellRunner = func(_ context.Context, shell string, args ...string) ([]byte, error) {
			calls++

			test.That(t, shell, test.ShouldEqual, "/bin/bash")
			test.That(t, args[0], test.ShouldEqual, "-ic")
			// `-i` already sources ~/.bashrc; the script must additionally source
			// the user-level profile files so installer-modified .profile etc.
			// take effect, but never /etc/profile (which would clobber).
			script := args[1]
			test.That(t, script, test.ShouldContainSubstring, "~/.profile")
			test.That(t, script, test.ShouldContainSubstring, "~/.bash_profile")
			test.That(t, script, test.ShouldNotContainSubstring, "/etc/profile")

			return []byte("Welcome!\n__GRAFT_PATH_START__\n/new/bin:/original:/bin:/new/bin\n__GRAFT_PATH_END__\n"), nil
		}

		refreshPATHFromShellInit()
		// Second call inside the TTL window must not re-exec.
		refreshPATHFromShellInit()

		test.That(t, calls, test.ShouldEqual, 1)
		test.That(t, os.Getenv("PATH"), test.ShouldEqual, "/new/bin:/original:/bin")
	})

	t.Run("zsh: sources zprofile and zlogin, never /etc/profile", func(t *testing.T) {
		resetFreshPATHCacheForTest()
		t.Setenv("SHELL", "/bin/zsh")
		t.Setenv("PATH", "/orig")

		refreshPATHShellRunner = func(_ context.Context, shell string, args ...string) ([]byte, error) {
			test.That(t, shell, test.ShouldEqual, "/bin/zsh")

			script := args[1]
			test.That(t, script, test.ShouldContainSubstring, "~/.zprofile")
			test.That(t, script, test.ShouldContainSubstring, "~/.zlogin")
			test.That(t, script, test.ShouldNotContainSubstring, "/etc/profile")

			return []byte("__GRAFT_PATH_START__\n/zsh/bin:/orig\n__GRAFT_PATH_END__\n"), nil
		}

		refreshPATHFromShellInit()
		test.That(t, os.Getenv("PATH"), test.ShouldEqual, "/zsh/bin:/orig")
	})

	t.Run("unsupported shell is a no-op", func(t *testing.T) {
		resetFreshPATHCacheForTest()
		t.Setenv("SHELL", "/usr/bin/fish")
		t.Setenv("PATH", "/sentinel")

		refreshPATHShellRunner = func(context.Context, string, ...string) ([]byte, error) {
			t.Fatalf("runner should not be invoked for unsupported shell")

			return nil, nil
		}

		refreshPATHFromShellInit()
		test.That(t, os.Getenv("PATH"), test.ShouldEqual, "/sentinel")
	})

	t.Run("exec error leaves PATH unchanged and respects TTL", func(t *testing.T) {
		resetFreshPATHCacheForTest()
		t.Setenv("SHELL", "/bin/bash")
		t.Setenv("PATH", "/untouched")

		calls := 0
		refreshPATHShellRunner = func(context.Context, string, ...string) ([]byte, error) {
			calls++

			return nil, os.ErrInvalid
		}

		refreshPATHFromShellInit()
		refreshPATHFromShellInit()

		test.That(t, calls, test.ShouldEqual, 1) // second call cache-hits on the advanced TTL timestamp
		test.That(t, os.Getenv("PATH"), test.ShouldEqual, "/untouched")
	})

	t.Run("missing markers leaves PATH unchanged", func(t *testing.T) {
		resetFreshPATHCacheForTest()
		t.Setenv("SHELL", "/bin/bash")
		t.Setenv("PATH", "/keep")

		refreshPATHShellRunner = func(context.Context, string, ...string) ([]byte, error) {
			return []byte("some unrelated output\n"), nil
		}

		refreshPATHFromShellInit()
		test.That(t, os.Getenv("PATH"), test.ShouldEqual, "/keep")
	})
}

// TestCollectCommandsFromPATHWithBackgroundProcess checks that a process that the shell's
// startup file leaves running does not block discovery, and makes the shell run less often.
func TestCollectCommandsFromPATHWithBackgroundProcess(t *testing.T) {
	for _, shellPath := range findShellPaths(t, "bash", "zsh") {
		t.Run(filepath.Base(shellPath), func(t *testing.T) {
			t.Cleanup(resetFreshPATHCacheForTest)

			home := t.TempDir()
			tool := filepath.Join(home, "tool")
			test.That(t, os.WriteFile(tool, nil, 0o700), test.ShouldBeNil) //nolint:gosec // tool must be executable

			// Both the interactive and the non-interactive shell read one of these.
			startup := []byte(leaveProcessScript + "\nexport PATH=" + home + ":/usr/bin:/bin\n")
			for _, name := range []string{".bashrc", ".zshenv"} {
				test.That(t, os.WriteFile(filepath.Join(home, name), startup, 0o600), test.ShouldBeNil)
			}

			t.Setenv("HOME", home)
			t.Setenv("ZDOTDIR", home)
			t.Setenv("BASH_ENV", filepath.Join(home, ".bashrc"))
			t.Setenv("SHELL", shellPath)
			t.Setenv("PATH", "/usr/bin:/bin")

			countLeft := trackLeftProcesses(t)

			resetFreshPATHCacheForTest()

			commands, _ := collectCommandsFromPATH(nil)

			test.That(t, countLeft(), test.ShouldEqual, 2)
			test.That(t, commands, test.ShouldContain, tool)
			test.That(t, time.Until(freshPATHNext), test.ShouldBeGreaterThan, leftProcessInterval/2)
			test.That(t, time.Until(shellPATHNext), test.ShouldBeGreaterThan, leftProcessInterval/2)
		})
	}
}

// TestCaptureThatHangsLeavesNothing checks that a startup file that starts a process and then hangs does
// not leave that process behind each time it is run again.
func TestCaptureThatHangsLeavesNothing(t *testing.T) {
	countLeft := trackLeftProcesses(t)
	pidsPath := os.Getenv("LEFT_PIDS")

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)

	go func() {
		_, err := defaultRefreshPATHShellRunner(ctx, "/bin/bash", "-c", leaveProcessScript+"; /bin/sleep 300; true")
		done <- err
	}()

	var pid int

	test.That(t, waitFor(t, func() bool {
		data, err := os.ReadFile(pidsPath)
		if err != nil || !strings.HasSuffix(string(data), "\n") {
			return false
		}

		pid, err = strconv.Atoi(strings.TrimSpace(string(data)))

		return err == nil
	}), test.ShouldBeNil)

	cancel()
	test.That(t, <-done, test.ShouldNotBeNil)
	waitForProcessGone(t, pid)
	test.That(t, countLeft(), test.ShouldEqual, 1)
}

// lookUpPATHForTestEnv makes this test binary only look up the PATH.
const lookUpPATHForTestEnv = "GRAFT_TEST_LOOK_UP_PATH"

func TestCaptureKeepsExportedFunctions(t *testing.T) {
	t.Setenv("BASH_FUNC_module%%", "() { echo loaded; }")

	output, err := defaultRefreshPATHShellRunner(t.Context(), "/bin/bash", "-c", "module")
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(output), test.ShouldEqual, "loaded\n")
}

// TestCaptureEndsWithoutDaemon checks that a startup file that hangs ends once the daemon is gone.
func TestCaptureEndsWithoutDaemon(t *testing.T) {
	for _, shellPath := range findShellPaths(t, "bash", "zsh") {
		t.Run(filepath.Base(shellPath), func(t *testing.T) {
			home := t.TempDir()

			startup := []byte("echo $$ > ~/pid; exec sleep 300")
			for _, name := range []string{".bashrc", ".zshrc"} {
				test.That(t, os.WriteFile(filepath.Join(home, name), startup, 0o600), test.ShouldBeNil)
			}

			daemon := exec.CommandContext(t.Context(), os.Args[0]) //nolint:gosec // this test

			daemon.Env = append(os.Environ(), lookUpPATHForTestEnv+"=1", "HOME="+home, "ZDOTDIR="+home, "SHELL="+shellPath)
			test.That(t, daemon.Start(), test.ShouldBeNil)

			var pid int

			test.That(t, waitFor(t, func() bool {
				data, err := os.ReadFile(filepath.Join(home, "pid"))
				if err != nil || !strings.HasSuffix(string(data), "\n") {
					return false
				}

				pid, err = strconv.Atoi(strings.TrimSpace(string(data)))

				return err == nil
			}), test.ShouldBeNil)
			t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) }) //nolint:errcheck // it has ended if the test passed

			test.That(t, daemon.Process.Kill(), test.ShouldBeNil)
			test.That(t, daemon.Wait(), test.ShouldNotBeNil)
			waitForProcessGone(t, pid)
		})
	}
}

// TestCollectCommandsFromPATHAfterFailure checks that a failed capture keeps the last list,
// or uses the daemon's $PATH if there is none, while a successful one that finds nothing
// clears it.
func TestCollectCommandsFromPATHAfterFailure(t *testing.T) {
	resetFreshPATHCacheForTest()
	t.Cleanup(resetFreshPATHCacheForTest)
	disablePATHRefresh(t)

	daemonTool := filepath.Join(t.TempDir(), "daemon-tool")
	tool := filepath.Join(t.TempDir(), "tool")

	for _, path := range []string{daemonTool, tool} {
		test.That(t, os.WriteFile(path, nil, 0o700), test.ShouldBeNil) //nolint:gosec // tool must be executable
	}

	t.Setenv("PATH", filepath.Dir(daemonTool))

	prevRunner := refreshPATHShellRunner

	t.Cleanup(func() { refreshPATHShellRunner = prevRunner })

	for _, step := range []struct {
		path     string
		err      error
		expected []string
	}{
		{"", context.DeadlineExceeded, []string{daemonTool}},
		{filepath.Dir(tool), nil, []string{tool}},
		{"", context.DeadlineExceeded, []string{tool}},
		{t.TempDir(), nil, nil},
	} {
		refreshPATHShellRunner = func(context.Context, string, ...string) ([]byte, error) {
			return []byte(step.path), step.err
		}
		shellPATHNext = time.Time{}
		commands, _ := collectCommandsFromPATH(nil)
		test.That(t, commands, test.ShouldResemble, step.expected)
		test.That(t, time.Until(shellPATHNext), test.ShouldBeBetween, 0, time.Minute)
	}
}

// leaveProcessScript starts a process that outlives the shell and holds its output open.
const leaveProcessScript = `(/bin/sleep 30 & echo $! >>"$LEFT_PIDS")`

// trackLeftProcesses returns a function that kills the processes started by
// leaveProcessScript and returns their number. It fails the test if they were waited for.
func trackLeftProcesses(t *testing.T) func() int {
	t.Helper()

	pidsPath := filepath.Join(t.TempDir(), "pids")
	t.Setenv("LEFT_PIDS", pidsPath)

	setDelay := func(delay time.Duration) {
		freshPATHMu.Lock()
		defer freshPATHMu.Unlock()

		backgroundOutputDelay = delay
	}
	prevDelay := backgroundOutputDelay

	setDelay(500 * time.Millisecond)
	t.Cleanup(func() { setDelay(prevDelay) })

	start := time.Now()

	return func() int {
		elapsed := time.Since(start)
		data, err := os.ReadFile(pidsPath)
		test.That(t, err, test.ShouldBeNil)

		pids := strings.Fields(string(data))
		for _, field := range pids {
			pid, err := strconv.Atoi(field)
			test.That(t, err, test.ShouldBeNil)
			errors.Unchecked(syscall.Kill(pid, syscall.SIGKILL))
		}

		test.That(t, elapsed, test.ShouldBeLessThan, 20*time.Second)

		return len(pids)
	}
}

// waitForCommandDiscovery waits until no daemon looks for commands. One that an earlier test stopped can still do so.
func waitForCommandDiscovery(t *testing.T) {
	t.Helper()

	stacks := make([]byte, 1<<22)

	test.That(t, waitFor(t, func() bool {
		return !strings.Contains(string(stacks[:runtime.Stack(stacks, true)]), "graft/pkg.(*Server).DiscoverCommands(")
	}), test.ShouldBeNil)
}

// disablePATHRefresh forces refreshPATHFromShellInit to be a cache hit
// for the duration of the test so it doesn't perturb $PATH while the test is
// exercising an unrelated PATH-scanning code path.
func disablePATHRefresh(t *testing.T) {
	t.Helper()
	waitForCommandDiscovery(t)

	freshPATHMu.Lock()

	prev := freshPATHNext
	freshPATHNext = time.Now().Add(24 * time.Hour)

	freshPATHMu.Unlock()

	t.Cleanup(func() {
		freshPATHMu.Lock()

		freshPATHNext = prev

		freshPATHMu.Unlock()
	})
}

func resetFreshPATHCacheForTest() {
	freshPATHMu.Lock()
	defer freshPATHMu.Unlock()

	freshPATHValue = ""
	freshPATHNext = time.Time{}
	shellPATHValue = ""
	shellPATHNext = time.Time{}
}
