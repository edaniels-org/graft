//go:build darwin && cgo

package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/mutagen-io/mutagen/pkg/filesystem/watching"
	"go.viam.com/test"

	"github.com/edaniels/graft/errors"
)

const restartTestDirEnv = "GRAFT_TEST_RESTART_DIR"

// init makes this test binary the process that TestRestartAfterWatchingFiles starts, and also the one that
// process restarts as.
func init() {
	dir := os.Getenv(restartTestDirEnv)
	if dir == "" {
		return
	}

	processMain = func() {
		if slices.Contains(os.Args, "--is-restart") {
			os.Stdout.WriteString(restartedMessage(os.Getpid()))

			return
		}

		panic(watchFilesAndRestart(dir))
	}
}

func restartedMessage(pid int) string {
	return fmt.Sprintf("restarted as pid %d\n", pid)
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

func TestRestartAfterWatchingFiles(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, os.Args[0]) //nolint:gosec // this test binary

	cmd.Env = append(os.Environ(), restartTestDirEnv+"="+t.TempDir())
	output, err := cmd.CombinedOutput()

	test.That(t, context.Cause(ctx), test.ShouldBeNil)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(output), test.ShouldContainSubstring, restartedMessage(cmd.Process.Pid))
}
