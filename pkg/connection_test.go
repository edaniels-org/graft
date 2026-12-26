package graft

import (
	"bytes"
	"context"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.viam.com/test"

	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

func newTestConnectionWithRoots(localRoot, remoteRoot string) *Connection {
	daemon := newRemoteDaemon(&noopConnector{}, slog.LevelDebug)

	return newConnection(daemon, "test", localRoot, remoteRoot, false)
}

func TestMatchCWD(t *testing.T) {
	t.Run("with LocalRoot and RemoteRoot", func(t *testing.T) {
		conn := newTestConnectionWithRoots("/home/user/proj", "/remote/proj")

		// Exact match
		result, ok := conn.MatchCWD("/home/user/proj")
		test.That(t, ok, test.ShouldBeTrue)
		test.That(t, result, test.ShouldEqual, "/remote/proj")

		// Subdirectory
		result, ok = conn.MatchCWD("/home/user/proj/src/main")
		test.That(t, ok, test.ShouldBeTrue)
		test.That(t, result, test.ShouldEqual, "/remote/proj/src/main")

		// No match
		_, ok = conn.MatchCWD("/other/path")
		test.That(t, ok, test.ShouldBeFalse)

		// No match on partial directory name (proj vs project)
		_, ok = conn.MatchCWD("/home/user/project")
		test.That(t, ok, test.ShouldBeFalse)
	})

	t.Run("without RemoteRoot falls back to sync", func(t *testing.T) {
		conn := newTestConnectionWithRoots("/home/user/proj", "")

		// No match since no RemoteRoot and no syncs
		_, ok := conn.MatchCWD("/home/user/proj/src")
		test.That(t, ok, test.ShouldBeFalse)
	})

	t.Run("without LocalRoot or RemoteRoot", func(t *testing.T) {
		conn := newTestConnectionWithRoots("", "")

		_, ok := conn.MatchCWD("/any/path")
		test.That(t, ok, test.ShouldBeFalse)
	})
}

func TestMatchCWDWithSyncFallback(t *testing.T) {
	t.Run("CWD inside project dir matches via localRoot/remoteRoot", func(t *testing.T) {
		conn := newTestConnectionWithRoots("/home/user/arc/infra/anvil/cluster", "~/arc/infra/anvil/cluster")
		conn.synchronizations["/home/user/arc"] = activeSync{destination: "~/arc"}

		result, ok := conn.MatchCWD("/home/user/arc/infra/anvil/cluster/src")
		test.That(t, ok, test.ShouldBeTrue)
		test.That(t, result, test.ShouldEqual, "~/arc/infra/anvil/cluster/src")
	})

	t.Run("CWD inside workspace but outside project matches via sync entry", func(t *testing.T) {
		conn := newTestConnectionWithRoots("/home/user/arc/infra/anvil/cluster", "~/arc/infra/anvil/cluster")
		conn.synchronizations["/home/user/arc"] = activeSync{destination: "~/arc"}

		result, ok := conn.MatchCWD("/home/user/arc/other/subdir")
		test.That(t, ok, test.ShouldBeTrue)
		test.That(t, result, test.ShouldEqual, "~/arc/other/subdir")
	})

	t.Run("CWD outside workspace gives no match", func(t *testing.T) {
		conn := newTestConnectionWithRoots("/home/user/arc/infra/anvil/cluster", "~/arc/infra/anvil/cluster")
		conn.synchronizations["/home/user/arc"] = activeSync{destination: "~/arc"}

		_, ok := conn.MatchCWD("/home/user/other-project")
		test.That(t, ok, test.ShouldBeFalse)
	})
}

func TestSetRoots(t *testing.T) {
	t.Run("sets roots on connection without existing roots", func(t *testing.T) {
		conn := newTestConnectionWithRoots("", "")

		err := conn.SetRoots("/local/dir", "/remote/dir")
		test.That(t, err, test.ShouldBeNil)
		test.That(t, conn.LocalRoot(), test.ShouldEqual, "/local/dir")
		test.That(t, conn.RemoteRoot(), test.ShouldEqual, "/remote/dir")
	})

	t.Run("sets only local root", func(t *testing.T) {
		conn := newTestConnectionWithRoots("", "")

		err := conn.SetRoots("/local/dir", "")
		test.That(t, err, test.ShouldBeNil)
		test.That(t, conn.LocalRoot(), test.ShouldEqual, "/local/dir")
		test.That(t, conn.RemoteRoot(), test.ShouldEqual, "")
	})

	t.Run("updates roots when no syncs active", func(t *testing.T) {
		conn := newTestConnectionWithRoots("/old/local", "/old/remote")

		err := conn.SetRoots("/new/local", "/new/remote")
		test.That(t, err, test.ShouldBeNil)
		test.That(t, conn.LocalRoot(), test.ShouldEqual, "/new/local")
		test.That(t, conn.RemoteRoot(), test.ShouldEqual, "/new/remote")
	})

	t.Run("rejects update when syncs active", func(t *testing.T) {
		conn := newTestConnectionWithRoots("/old/local", "/old/remote")
		conn.synchronizations["/old/local"] = activeSync{destination: "/old/remote"}

		err := conn.SetRoots("/new/local", "/new/remote")
		test.That(t, err, test.ShouldNotBeNil)
		test.That(t, err.Error(), test.ShouldContainSubstring, "active synchronization")
		// Roots unchanged
		test.That(t, conn.LocalRoot(), test.ShouldEqual, "/old/local")
		test.That(t, conn.RemoteRoot(), test.ShouldEqual, "/old/remote")
	})

	t.Run("rejects setting roots when syncs active even without prior roots", func(t *testing.T) {
		conn := newTestConnectionWithRoots("", "")
		conn.synchronizations["/some/path"] = activeSync{destination: "/remote/path"}

		err := conn.SetRoots("/local/dir", "/remote/dir")
		test.That(t, err, test.ShouldNotBeNil)
		test.That(t, err.Error(), test.ShouldContainSubstring, "active synchronization")
	})
}

func TestEstablishSynchronizationIdempotent(t *testing.T) {
	t.Run("skip when exact intent already active", func(t *testing.T) {
		conn := newTestConnectionWithRoots("/local", "/remote")
		conn.synchronizations["/local/sub"] = activeSync{destination: "/remote/sub"}

		intent := SynchronizationIntent{FromLocal: "/local/sub", ToRemote: "/remote/sub"}

		// Passing nil syncManager: if the fast-path skip works, we never dereference it.
		_, err := conn.EstablishSynchronization(t.Context(), intent, nil)
		test.That(t, err, test.ShouldBeNil)
		// The active sync is unchanged.
		test.That(t, conn.synchronizations["/local/sub"].destination, test.ShouldEqual, "/remote/sub")
	})

	t.Run("rejects when same FromLocal but different destination", func(t *testing.T) {
		conn := newTestConnectionWithRoots("/local", "/remote")
		conn.synchronizations["/local/sub"] = activeSync{destination: "/remote/sub"}

		intent := SynchronizationIntent{FromLocal: "/local/sub", ToRemote: "/remote/different"}

		_, err := conn.EstablishSynchronization(t.Context(), intent, nil)
		test.That(t, err, test.ShouldNotBeNil)
		test.That(t, err.Error(), test.ShouldContainSubstring, "already exists")
	})
}

func TestRemoveForwardCommands(t *testing.T) {
	t.Run("removes matching commands", func(t *testing.T) {
		conn := newTestConnectionWithRoots("/local", "/remote")
		conn.UpdateForwardCommands([]ForwardCommandIntent{
			{Name: "go", Prefix: false},
			{Name: "python", Prefix: false},
			{Name: "node", Prefix: false},
		})

		conn.RemoveForwardCommands([]string{"python"})

		intents := conn.ForwardIntents()
		test.That(t, len(intents), test.ShouldEqual, 2)
		test.That(t, intents[0].Name, test.ShouldEqual, "go")
		test.That(t, intents[1].Name, test.ShouldEqual, "node")
	})

	t.Run("removes multiple commands at once", func(t *testing.T) {
		conn := newTestConnectionWithRoots("/local", "/remote")
		conn.UpdateForwardCommands([]ForwardCommandIntent{
			{Name: "go", Prefix: false},
			{Name: "python", Prefix: false},
			{Name: "node", Prefix: false},
		})

		conn.RemoveForwardCommands([]string{"go", "node"})

		intents := conn.ForwardIntents()
		test.That(t, len(intents), test.ShouldEqual, 1)
		test.That(t, intents[0].Name, test.ShouldEqual, "python")
	})

	t.Run("removing nonexistent command is a no-op", func(t *testing.T) {
		conn := newTestConnectionWithRoots("/local", "/remote")
		conn.UpdateForwardCommands([]ForwardCommandIntent{
			{Name: "go", Prefix: false},
		})

		conn.RemoveForwardCommands([]string{"nonexistent"})

		intents := conn.ForwardIntents()
		test.That(t, len(intents), test.ShouldEqual, 1)
		test.That(t, intents[0].Name, test.ShouldEqual, "go")
	})

	t.Run("removing from empty list is a no-op", func(t *testing.T) {
		conn := newTestConnectionWithRoots("/local", "/remote")

		conn.RemoveForwardCommands([]string{"go"})

		intents := conn.ForwardIntents()
		test.That(t, intents, test.ShouldBeEmpty)
	})

	t.Run("removes only exact name matches preserving prefix variants", func(t *testing.T) {
		conn := newTestConnectionWithRoots("/local", "/remote")
		conn.UpdateForwardCommands([]ForwardCommandIntent{
			{Name: "python", Prefix: false},
			{Name: "python", Prefix: true},
		})

		conn.RemoveForwardCommands([]string{"python"})

		intents := conn.ForwardIntents()
		test.That(t, intents, test.ShouldBeEmpty)
	})
}

func TestDaemonKey(t *testing.T) {
	tests := []struct {
		name     string
		url      string
		identity string
		wantKey  string
	}{
		{
			"basic ssh",
			"ssh://user@host",
			"id1",
			"user@host::id1",
		},
		{
			"ssh with default port stripped",
			"ssh://user@host:22",
			"id1",
			"user@host::id1",
		},
		{
			"ssh with non-default port kept",
			"ssh://user@host:2222",
			"id1",
			"user@host:2222::id1",
		},
		{
			"same host different users are different daemons",
			"ssh://other@host",
			"id1",
			"other@host::id1",
		},
		{
			"same host different identities are different daemons",
			"ssh://user@host",
			"id2",
			"user@host::id2",
		},
		{
			"no user",
			"ssh://host",
			"id1",
			"host::id1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u, err := url.Parse(tt.url)
			test.That(t, err, test.ShouldBeNil)
			test.That(t, daemonKey(u, tt.identity), test.ShouldEqual, tt.wantKey)
		})
	}
}

// slowStartServer is a daemon that takes its time to say the id of a command.
type slowStartServer struct {
	oldRunServer

	requested, answer chan struct{}
	killed            chan string
	persistence       graftv1.CommandPersistence
}

func (s *slowStartServer) RunCommand(stream graftv1.GraftService_RunCommandServer) error {
	if _, err := stream.Recv(); err != nil {
		return err //nolint:wrapcheck // a gRPC stream error
	}

	close(s.requested)
	<-s.answer

	if err := stream.Send(&graftv1.RunCommandResponse{Data: &graftv1.RunCommandResponse_Started{Started: &graftv1.CommandStarted{
		CommandId: "abcd1234", Persistence: s.persistence,
	}}}); err != nil {
		return err //nolint:wrapcheck // a gRPC stream error
	}

	<-stream.Context().Done()

	return nil
}

func (s *slowStartServer) KillCommand(_ context.Context, req *graftv1.KillCommandRequest) (*graftv1.KillCommandResponse, error) {
	s.killed <- req.GetCommandId()

	return &graftv1.KillCommandResponse{}, nil
}

func TestCommandEndsIfItsClientLeavesWhileItStarts(t *testing.T) {
	for _, persistence := range []graftv1.CommandPersistence{
		graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL,
		graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP,
	} {
		remote := &slowStartServer{
			requested: make(chan struct{}), answer: make(chan struct{}), killed: make(chan string, 1), persistence: persistence,
		}
		conn := newTestConnection("conn1", t.TempDir())
		conn.lockedDaemon().remoteConn = connectToTestDaemon(t, serveTestDaemon(t, remote))

		ctx, leave := context.WithCancel(t.Context())
		started := make(chan error, 1)

		go func() {
			_, err := conn.RunCommand(ctx, "", false, "sleep", []string{"300"}, nil, false, false, true, true, persistence, "", nil)
			started <- err
		}()

		<-remote.requested
		leave()
		close(remote.answer)

		test.That(t, <-started, test.ShouldBeNil)

		select {
		case id := <-remote.killed:
			test.That(t, id, test.ShouldEqual, "abcd1234")
		case <-time.After(10 * time.Second):
			t.Fatalf("the command goes on with %s", persistence)
		}
	}
}

func TestConnectionsExtractTheSameBinaryAtOnce(t *testing.T) {
	t.Setenv("GRAFT_CACHE_HOME", t.TempDir())

	const callers = 32

	binData := bytes.Repeat([]byte("graft"), 1<<18)
	start := make(chan struct{})
	paths := make([]string, callers)
	contents := make([][]byte, callers)
	errs := make([]error, callers)

	var wg sync.WaitGroup
	for idx := range callers {
		wg.Go(func() {
			<-start

			paths[idx], errs[idx] = extractEmbeddedBinary("linux", "arm64", binData)
			if errs[idx] == nil {
				// a caller uploads the file as soon as it has the path
				contents[idx], errs[idx] = os.ReadFile(paths[idx])
			}
		})
	}

	close(start)
	wg.Wait()

	for idx := range callers {
		test.That(t, errs[idx], test.ShouldBeNil)
		test.That(t, paths[idx], test.ShouldEqual, paths[0])
		test.That(t, bytes.Equal(contents[idx], binData), test.ShouldBeTrue)
	}

	info, err := os.Stat(paths[0])
	test.That(t, err, test.ShouldBeNil)
	test.That(t, info.Mode().Perm()&0o100, test.ShouldNotEqual, 0)

	entries, err := os.ReadDir(filepath.Dir(paths[0]))
	test.That(t, err, test.ShouldBeNil)
	test.That(t, len(entries), test.ShouldEqual, 1)
}
