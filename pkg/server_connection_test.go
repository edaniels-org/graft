package graft

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"go.viam.com/test"

	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// newTestLocalServer returns a local server that is not running and saves its config to the returned path.
func newTestLocalServer(t *testing.T, config *RootConfig) (*Server, string) {
	t.Helper()

	useTestStateHome(t)

	configPath := filepath.Join(t.TempDir(), "config.yml")

	srv, err := NewServer(config, ServerRoleLocal, configPath, false, &BufferedLineWriter{MaxLines: 10}, "", slog.LevelDebug)
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(srv.synchronizationManager.Shutdown)
	t.Cleanup(srv.connMgr.Close)

	return srv, configPath
}

// slowRemovalConnector takes some time to remove its remote.
type slowRemovalConnector struct {
	*mockReconnectConnector

	removal time.Duration
}

func (c slowRemovalConnector) DeinitializeRemote(ctx context.Context) error {
	select {
	case <-time.After(c.removal):
	case <-ctx.Done():
	}

	return nil
}

// The name of a container is free again once it is removed, so connecting right after disconnecting works.
func TestDisconnectWaitsForRemoval(t *testing.T) {
	for _, tc := range []struct{ removal, want time.Duration }{
		{removal: 3 * time.Second, want: 3 * time.Second},
		{removal: time.Hour, want: remoteRemovalWait},
	} {
		synctest.Test(t, func(t *testing.T) {
			srv, _ := newTestLocalServer(t, &RootConfig{})
			daemon := newTestDaemon(t, slowRemovalConnector{&mockReconnectConnector{}, tc.removal})
			daemon.refCount = 1
			_, err := srv.connMgr.createConnection("box", "", "", daemon, false)
			test.That(t, err, test.ShouldBeNil)

			start := time.Now()

			go func() {
				<-time.After(time.Second)
				test.That(t, srv.serverMu.TryLock(), test.ShouldBeTrue)
				srv.serverMu.Unlock()
			}()

			_, err = srv.RemoveConnection(t.Context(), &graftv1.RemoveConnectionRequest{Name: "box"})
			test.That(t, err, test.ShouldBeNil)
			test.That(t, time.Since(start), test.ShouldEqual, tc.want)
		})
	}
}

// graft makes another container if a saved one was removed outside graft. It has to find that one after a restart.
func TestReplacedContainerIsSaved(t *testing.T) {
	const lost, replacement = "docker://old?imageTag=i", "docker://new?imageTag=i"

	srv, configPath := newTestLocalServer(t, &RootConfig{Connections: []ConnectionConfig{
		{Name: "box", Destination: lost}, {Name: "other", Destination: "ssh://alias"},
	}})

	for _, conf := range srv.connectionConfigsSnapshot() {
		daemon := newTestDaemon(t, &mockReconnectConnector{destination: replacement})
		conn, err := srv.connMgr.createConnection(conf.Name, "", "", daemon, false)
		test.That(t, err, test.ShouldBeNil)
		srv.applyConnectionSpec(t.Context(), conn, conf)
	}

	var saved RootConfig
	test.That(t, saved.Reload(configPath), test.ShouldBeNil)
	test.That(t, saved.Connections[0].Destination, test.ShouldEqual, replacement)
	test.That(t, saved.Connections[1].Destination, test.ShouldEqual, "ssh://alias")
}
