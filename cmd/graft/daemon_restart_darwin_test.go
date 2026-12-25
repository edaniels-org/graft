//go:build darwin && cgo

package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mutagen-io/mutagen/pkg/filesystem/watching"
	"go.viam.com/test"

	"github.com/edaniels/graft/errors"
)

const (
	restartTestEnv = "GRAFT_TEST_RESTART"

	afterWatchingFiles = "after-watching-files"
	whileSignaled      = "while-signaled"
)

// init makes this test binary the process that the tests below restart, and also the one that it restarts as.
func init() {
	restarts := map[string]func(dir string) error{
		afterWatchingFiles: watchFilesAndRestart,
		whileSignaled:      restartWhileSignaled,
	}

	run, ok := restarts[os.Getenv(restartTestEnv)]
	if !ok {
		return
	}

	processMain = func() {
		if slices.Contains(os.Args, "--is-restart") {
			// Go gives its children the limit on open files that it was started with.
			limit, err := exec.CommandContext(context.Background(), "/bin/sh", "-c", "ulimit -Sn").Output()
			if err != nil {
				panic(err)
			}

			os.Stdout.WriteString(restartedMessage(os.Getpid(), strings.TrimSpace(string(limit))))

			return
		}

		dir, err := os.Getwd()
		if err != nil {
			panic(err)
		}

		panic(run(dir))
	}
}

func restartedMessage(pid int, openFilesLimit string) string {
	return fmt.Sprintf("restarted as pid %d with at most %s open files\n", pid, openFilesLimit)
}

// watchFilesAndRestart collects garbage while the callbacks of several file watchers run, as in a daemon with
// several syncs, and then restarts. It only returns if that fails.
func watchFilesAndRestart(dir string) error {
	watchers := make([]watching.RecursiveWatcher, 8)

	for i := range watchers {
		watcher, err := watching.NewRecursiveWatcher(dir)
		if err != nil {
			return errors.Wrap(err)
		}

		watchers[i] = watcher

		go func() {
			for range watcher.Events() { //nolint:revive // only the callbacks matter
			}
		}()
	}

	for start := time.Now(); time.Since(start) < time.Second; {
		for i := range 50 {
			if err := os.WriteFile(filepath.Join(dir, strconv.Itoa(i)), nil, 0o600); err != nil {
				return errors.Wrap(err)
			}
		}

		runtime.GC()
	}

	for _, watcher := range watchers {
		if err := watcher.Terminate(); err != nil {
			return errors.Wrap(err)
		}
	}

	return restart(context.Background(), os.Args, os.Environ())
}

// restartWhileSignaled restarts while this process gets signals all the time, as one does whose children end or whose
// goroutines are preempted. It only returns if that fails.
func restartWhileSignaled(string) error {
	for _, sig := range []syscall.Signal{syscall.SIGCHLD, syscall.SIGURG} {
		received := make(chan os.Signal, 1)
		signal.Notify(received, sig)

		go func() {
			for {
				errors.Unchecked(syscall.Kill(os.Getpid(), sig))
			}
		}()

		<-received
	}

	return restart(context.Background(), os.Args, os.Environ())
}

// testRestart starts this test binary to restart as the given value of restartTestEnv says.
func testRestart(t *testing.T, how string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", `ulimit -Sn 200 && exec "$0"`, os.Args[0]) //nolint:gosec // this test binary

	cmd.Dir = t.TempDir()

	cmd.Env = append(os.Environ(), restartTestEnv+"="+how)
	output, err := cmd.CombinedOutput()

	test.That(t, context.Cause(ctx), test.ShouldBeNil)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(output), test.ShouldContainSubstring, restartedMessage(cmd.Process.Pid, "200"))
}

func TestRestartAfterWatchingFiles(t *testing.T) {
	testRestart(t, afterWatchingFiles)
}

func TestRestartWhileSignaled(t *testing.T) {
	// A signal ends only some of the restarts that do not guard against it.
	for range 10 {
		testRestart(t, whileSignaled)
	}
}
