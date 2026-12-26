package graft

import (
	"context"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go.viam.com/test"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

func TestConnectAndCheckSocketMissing(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "nonexistent.sock")

	conn, svc, ver, err := ConnectAndCheck(t.Context(), sockPath)
	test.That(t, errors.Is(err, ErrDaemonNotRunning), test.ShouldBeTrue)
	test.That(t, conn, test.ShouldBeNil)
	test.That(t, svc, test.ShouldBeNil)
	test.That(t, ver, test.ShouldBeNil)
}

// leaveSocket leaves a unix socket at path on which nothing listens, as a daemon does that was killed.
func leaveSocket(t *testing.T, path string) {
	t.Helper()

	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	test.That(t, err, test.ShouldBeNil)
	listener.SetUnlinkOnClose(false)
	test.That(t, listener.Close(), test.ShouldBeNil)
}

func TestConnectAndCheckStaleSocket(t *testing.T) {
	sockPath := testSocketPath(t, "stale.sock")
	leaveSocket(t, sockPath)

	conn, svc, ver, err := ConnectAndCheck(t.Context(), sockPath)
	test.That(t, errors.Is(err, ErrDaemonNotRunning), test.ShouldBeTrue)
	test.That(t, conn, test.ShouldBeNil)
	test.That(t, svc, test.ShouldBeNil)
	test.That(t, ver, test.ShouldBeNil)
}

func TestNewLocalClientDaemonNotRunning(t *testing.T) {
	// Use a temp dir for state so we don't interfere with real daemon.
	t.Setenv("GRAFT_STATE_HOME", t.TempDir())

	_, _, err := NewLocalClient(t.Context(), os.Stdout, os.Stderr, nil, false, nil)
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, errors.Is(err, ErrDaemonNotRunning), test.ShouldBeTrue)
}

type minimalStatusServer struct {
	graftv1.UnimplementedGraftServiceServer

	started    time.Time
	restarting chan struct{} // closed by a request to restart
	delay      atomic.Int64  // how many nanoseconds an answer takes to arrive
	end        func()        // ends the server before it answers a request to restart or shut down, if set
}

func (s *minimalStatusServer) Status(
	_ context.Context, _ *graftv1.StatusRequest,
) (*graftv1.StatusResponse, error) {
	resp := &graftv1.StatusResponse{Healthy: true, Uptime: durationpb.New(time.Since(s.started))}

	<-time.After(time.Duration(s.delay.Load()))

	return resp, nil
}

// Restart answers like a daemon that goes on for a while before another one replaces it.
func (s *minimalStatusServer) Restart(ctx context.Context, _ *graftv1.RestartRequest) (*graftv1.RestartResponse, error) {
	close(s.restarting)

	if s.end != nil {
		go s.end()

		<-ctx.Done()
	}

	return &graftv1.RestartResponse{}, nil
}

func (s *minimalStatusServer) Shutdown(ctx context.Context, _ *graftv1.ShutdownRequest) (*graftv1.ShutdownResponse, error) {
	go s.end()

	<-ctx.Done()

	return &graftv1.ShutdownResponse{}, nil
}

// serveMinimalStatus serves a daemon that has just started on the socket at path.
func serveMinimalStatus(t *testing.T, path string) (*minimalStatusServer, *grpc.Server) {
	t.Helper()

	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
	test.That(t, err, test.ShouldBeNil)

	daemon := &minimalStatusServer{started: time.Now(), restarting: make(chan struct{})}
	grpcServer := grpc.NewServer()
	graftv1.RegisterGraftServiceServer(grpcServer, daemon)

	go grpcServer.Serve(lis) //nolint:errcheck

	t.Cleanup(grpcServer.Stop)

	return daemon, grpcServer
}

func TestRestartWaitsForNewDaemon(t *testing.T) {
	useTestStateHome(t)

	sockPath, err := DaemonSocketPathForCurrentHost(ServerRoleLocal)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, os.MkdirAll(filepath.Dir(sockPath), DirPerms), test.ShouldBeNil)

	old, oldServer := serveMinimalStatus(t, sockPath)

	client, ctx, err := NewLocalClient(t.Context(), os.Stdout, os.Stderr, nil, false, slog.Default())
	test.That(t, err, test.ShouldBeNil)

	defer client.Close()

	restarted := make(chan error, 1)

	go func() { restarted <- client.Restart(ctx) }()

	<-old.restarting

	// The old daemon still answers, and then there is none for a moment.
	select {
	case err := <-restarted:
		t.Fatalf("restart returned before the new daemon started: %v", err)
	case <-time.After(300 * time.Millisecond):
	}

	oldServer.Stop()
	serveMinimalStatus(t, sockPath)
	test.That(t, <-restarted, test.ShouldBeNil)
}

func TestDaemonEndsBeforeItAnswers(t *testing.T) {
	useTestStateHome(t)

	sockPath, err := DaemonSocketPathForCurrentHost(ServerRoleLocal)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, os.MkdirAll(filepath.Dir(sockPath), DirPerms), test.ShouldBeNil)

	connect := func(end func(*grpc.Server)) (*LocalClient, context.Context) {
		daemon, grpcServer := serveMinimalStatus(t, sockPath)
		daemon.end = func() { end(grpcServer) }

		client, ctx, err := NewLocalClient(t.Context(), os.Stdout, os.Stderr, nil, false, slog.Default())
		test.That(t, err, test.ShouldBeNil)
		t.Cleanup(client.Close)

		return client, ctx
	}

	client, ctx := connect((*grpc.Server).Stop)
	test.That(t, client.Shutdown(ctx), test.ShouldBeNil)

	stopped := make(chan struct{})
	client, ctx = connect(func(grpcServer *grpc.Server) {
		grpcServer.Stop()
		close(stopped)
	})

	restarted := make(chan error, 1)

	go func() { restarted <- client.Restart(ctx) }()

	<-stopped
	serveMinimalStatus(t, sockPath)
	test.That(t, <-restarted, test.ShouldBeNil)
}

func TestStartedSinceWithSlowAnswer(t *testing.T) {
	sockPath := testSocketPath(t, "slow.sock")
	before := time.Now().Add(-time.Second)
	daemon, _ := serveMinimalStatus(t, sockPath)
	after := time.Now()

	daemon.delay.Store(int64(200 * time.Millisecond))

	test.That(t, startedSince(t.Context(), sockPath, after), test.ShouldBeFalse)
	test.That(t, startedSince(t.Context(), sockPath, before), test.ShouldBeTrue)
}

func TestWaitForDaemonTimeout(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "nonexistent.sock")

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	err := WaitForDaemon(ctx, sockPath)
	test.That(t, err, test.ShouldNotBeNil)
}

func testSocketPath(t *testing.T, name string) string {
	t.Helper()
	// macOS limits unix socket paths to 104 characters, so we cannot use
	// t.TempDir() (whose paths are too long). Use /tmp directly instead.
	dir, err := os.MkdirTemp("/tmp", "graft-test-") //nolint:usetesting
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(func() { os.RemoveAll(dir) })

	return filepath.Join(dir, name)
}

func TestWaitForDaemonAlreadyRunning(t *testing.T) {
	sockPath := testSocketPath(t, "test.sock")

	serveMinimalStatus(t, sockPath)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	test.That(t, WaitForDaemon(ctx, sockPath), test.ShouldBeNil)
}

func TestVersionMismatchDetection(t *testing.T) {
	tests := []struct {
		name          string
		clientVersion *graftv1.VersionInfo
		daemonVersion *graftv1.VersionInfo
		shouldRestart bool
	}{
		{
			"same tagged version",
			&graftv1.VersionInfo{Version: new("v1.0.0")},
			&graftv1.VersionInfo{Version: new("v1.0.0")},
			false,
		},
		{
			"different tagged versions",
			&graftv1.VersionInfo{Version: new("v1.0.0")},
			&graftv1.VersionInfo{Version: new("v2.0.0")},
			true,
		},
		{
			"same dev revision",
			&graftv1.VersionInfo{Version: new("(devel)"), VcsRevision: new("abc1234")},
			&graftv1.VersionInfo{Version: new("(devel)"), VcsRevision: new("abc1234")},
			false,
		},
		{
			"different dev revisions",
			&graftv1.VersionInfo{Version: new("(devel)"), VcsRevision: new("abc1234")},
			&graftv1.VersionInfo{Version: new("(devel)"), VcsRevision: new("def5678")},
			true,
		},
		{
			"same dev revision one dirty",
			&graftv1.VersionInfo{Version: new("(devel)"), VcsRevision: new("abc1234"), VcsModified: new(true)},
			&graftv1.VersionInfo{Version: new("(devel)"), VcsRevision: new("abc1234"), VcsModified: new(false)},
			true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clientVer := versionString(tc.clientVersion)
			daemonVer := versionString(tc.daemonVersion)

			mismatch := clientVer != daemonVer
			test.That(t, mismatch, test.ShouldEqual, tc.shouldRestart)
		})
	}
}
