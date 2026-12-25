package graft

import (
	"context"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"

	"go.viam.com/test"
)

// localSockDirForTest returns the socket directory NewServer will use for a
// local daemon under the test's GRAFT_STATE_HOME.
func localSockDirForTest(t *testing.T) string {
	t.Helper()

	homeDir, err := os.UserHomeDir()
	test.That(t, err, test.ShouldBeNil)

	sockPath, err := daemonSocketPath(graftStateHome(homeDir), ServerRoleLocal, "")
	test.That(t, err, test.ShouldBeNil)

	return filepath.Dir(sockPath)
}

func TestNewServerReplaceKillsExistingDaemon(t *testing.T) {
	stateDir := mkShortTempDir(t, "ste-")
	t.Setenv("GRAFT_STATE_HOME", stateDir)
	standInForDaemon(t, "sleep")

	// A live process standing in for the old daemon.
	cmd := exec.CommandContext(context.Background(), "sleep", "60")
	test.That(t, cmd.Start(), test.ShouldBeNil)

	pid := cmd.Process.Pid

	waitDone := make(chan struct{})

	go func() {
		cmd.Wait() //nolint:errcheck
		close(waitDone)
	}()

	t.Cleanup(func() {
		cmd.Process.Kill() //nolint:errcheck // best effort cleanup
		<-waitDone
	})

	sockDir := localSockDirForTest(t)
	test.That(t, os.MkdirAll(sockDir, DirPerms), test.ShouldBeNil)

	// The old daemon's socket and PID file exist.
	sockPath := filepath.Join(sockDir, daemonSocketName)
	leaveSocket(t, sockPath)

	pidPath := filepath.Join(sockDir, "graftd.pid")
	test.That(t, os.WriteFile(pidPath, []byte(strconv.Itoa(pid)), 0o600), test.ShouldBeNil)

	srv, err := NewServer(&RootConfig{}, ServerRoleLocal, "", true, &BufferedLineWriter{MaxLines: 100}, "", slog.LevelDebug)
	test.That(t, err, test.ShouldBeNil)

	// The stand-in daemon was killed during startup, and the new one can take its socket.
	<-waitDone
	test.That(t, syscall.Kill(pid, 0), test.ShouldNotBeNil)

	_, statErr := os.Stat(pidPath)
	test.That(t, os.IsNotExist(statErr), test.ShouldBeTrue)

	runCtx, stop := context.WithCancel(t.Context())
	test.That(t, srv.Run(runCtx), test.ShouldBeNil)
	test.That(t, WaitForDaemon(t.Context(), sockPath), test.ShouldBeNil)
	stop()
	srv.Close()
}

func TestDaemonStartsOverSocketOfKilledDaemon(t *testing.T) {
	useTestStateHome(t)

	sockDir := filepath.Join(os.Getenv("GRAFT_STATE_HOME"), "remote")
	pidPath := filepath.Join(sockDir, "graftd.pid")

	test.That(t, os.MkdirAll(sockDir, DirPerms), test.ShouldBeNil)
	leaveSocket(t, filepath.Join(sockDir, daemonSocketName))

	newServer := func() (*Server, error) {
		return NewServer(&RootConfig{}, ServerRoleRemote, "", false, &BufferedLineWriter{MaxLines: 10}, "", slog.LevelDebug)
	}

	srv, err := newServer()
	test.That(t, err, test.ShouldBeNil)

	other, err := newServer()
	test.That(t, err, test.ShouldBeNil)

	runCtx, stop := context.WithCancel(t.Context())
	defer stop()

	test.That(t, srv.Run(runCtx), test.ShouldBeNil)

	// Of two daemons that start at the same time, the later one gives up and leaves the first alone.
	test.That(t, other.Run(runCtx), test.ShouldNotBeNil)
	test.That(t, WaitForDaemon(t.Context(), srv.sockPath), test.ShouldBeNil)

	_, err = newServer()
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, "daemon already running")

	// A daemon that starts while this one is ending has its own PID file by the time this one is done.
	test.That(t, os.WriteFile(pidPath, []byte("1"), 0o600), test.ShouldBeNil)
	stop()
	srv.Close()

	pid, err := os.ReadFile(pidPath)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(pid), test.ShouldEqual, "1")
	test.That(t, isSocketServed(srv.sockPath), test.ShouldBeFalse)
}

func TestNewServerReplaceFailsWhenOldDaemonUnkillable(t *testing.T) {
	stateDir := mkShortTempDir(t, "ste-")
	t.Setenv("GRAFT_STATE_HOME", stateDir)

	sockDir := localSockDirForTest(t)
	test.That(t, os.MkdirAll(sockDir, DirPerms), test.ShouldBeNil)

	// A PID "file" that is a directory cannot be read, so the old daemon can
	// neither be identified nor killed. Replacement must fail clearly here
	// rather than proceed to load sessions and then die confusingly on the
	// socket bind while the old daemon lives on.
	pidPath := filepath.Join(sockDir, "graftd.pid")
	test.That(t, os.Mkdir(pidPath, DirPerms), test.ShouldBeNil)

	_, err := NewServer(&RootConfig{}, ServerRoleLocal, "", true, &BufferedLineWriter{MaxLines: 100}, "", slog.LevelDebug)
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, "replacing existing daemon")
}
