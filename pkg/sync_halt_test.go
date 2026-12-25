package graft

import (
	"cmp"
	"context"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mutagen-io/mutagen/pkg/filesystem"
	"github.com/mutagen-io/mutagen/pkg/selection"
	"github.com/mutagen-io/mutagen/pkg/synchronization"
	urlpkg "github.com/mutagen-io/mutagen/pkg/url"
	"go.viam.com/test"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// testContainerConnector is a docker connector with this host as its container.
type testContainerConnector struct {
	*localHostConnector

	id string
	// hostKind is the kind of the HostID, or docker. The ID is always id.
	hostKind string
	// nextID is the ID of the container that the next InitializeRemote makes, if set.
	nextID string
}

func (c *testContainerConnector) Destination() string { return "docker://" + c.id + "?imageTag=i" }

func (c *testContainerConnector) HostID() (string, string) {
	return cmp.Or(c.hostKind, dockerSchemeName), c.id
}

func (c *testContainerConnector) InitializeRemote(context.Context) (bool, error) {
	if c.nextID == "" {
		return true, nil
	}

	c.id, c.nextID = c.nextID, ""

	return false, nil
}

// syncTest is a saved connection to a container that syncs localDir with remoteDir.
type syncTest struct {
	srv                 *Server
	connector           *testContainerConnector
	localDir, remoteDir string
}

// newSyncTest returns a syncTest whose files, by path, are on both sides.
func newSyncTest(t *testing.T, files map[string]string) *syncTest {
	t.Helper()
	useTestStateHome(t)

	savedBuildVersion, savedOurVersion := buildVersion, ourVersion

	t.Cleanup(func() { buildVersion, ourVersion = savedBuildVersion, savedOurVersion })

	buildVersion = "v1.0.0-test"
	ourVersion = BuildVersion()

	host := newLocalHostConnector(t)
	_, _, host.stopDaemon = runTestRemoteDaemon(t)
	writeTestBinary(workingBinary, 0o700)(t, host.binaryPath())

	// The local server comes last because the one that was made last handles the sync protocol. It finds its state where
	// the remote one has its own.
	srv, err := NewServer(&RootConfig{Connections: []ConnectionConfig{{Name: "box", Destination: "docker://old?imageTag=i"}}},
		ServerRoleLocal, filepath.Join(t.TempDir(), "config.yml"), false, &BufferedLineWriter{MaxLines: 10}, "", slog.LevelDebug)
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(srv.synchronizationManager.Shutdown)
	t.Cleanup(srv.connMgr.Close)

	connector := &testContainerConnector{localHostConnector: host, id: "old"}
	st := &syncTest{srv, connector, t.TempDir(), filepath.Join(host.home, "synced")}
	srv.connMgr.RegisterConnectorFactory(dockerSchemeName, &fakeConnectorFactory{connector: st.connector})

	writeFiles(t, st.localDir, files)
	st.connect(t)
	test.That(t, st.sync(t, false), test.ShouldBeNil)
	st.waitForFiles(t, files)

	return st
}

// connect connects the way a daemon does when it starts.
func (st *syncTest) connect(t *testing.T) {
	t.Helper()

	st.srv.connectSavedConnections(t.Context(), st.srv.registerSavedConnections(t.Context()))
}

func (st *syncTest) disconnect(t *testing.T) {
	t.Helper()
	test.That(t, st.srv.connMgr.Remove(t.Context(), "box"), test.ShouldBeNil)
}

// sync does what graft sync does.
func (st *syncTest) sync(t *testing.T, discardHistory bool) error {
	t.Helper()

	_, err := st.srv.SyncFilesToConnection(t.Context(), &graftv1.SyncFilesToConnectionRequest{
		ToConnectionName: "box", SourceDir: st.localDir, DestDir: st.remoteDir, DiscardHistory: discardHistory,
	})

	return err
}

// waitForFiles waits until both sides have exactly these files, by path, and the cycle that made them has ended. The history
// does not have them before.
func (st *syncTest) waitForFiles(t *testing.T, want map[string]string) {
	t.Helper()

	for _, dir := range []string{st.localDir, st.remoteDir} {
		if err := waitFor(t, func() bool { return maps.Equal(readFiles(t, dir), want) }); err != nil {
			t.Fatalf("%v: %s has %v, not %v", err, dir, readFiles(t, dir), want)
		}
	}

	test.That(t, waitFor(t, func() bool {
		_, states, err := st.srv.synchronizationManager.List(t.Context(), &selection.Selection{All: true}, 0)
		test.That(t, err, test.ShouldBeNil)

		return !slices.ContainsFunc(states, func(state *synchronization.State) bool {
			return state.GetStatus() != synchronization.Status_Watching
		})
	}), test.ShouldBeNil)
}

func writeFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()

	for path, content := range files {
		path = filepath.Join(dir, path)
		test.That(t, os.MkdirAll(filepath.Dir(path), 0o700), test.ShouldBeNil)
		test.That(t, os.WriteFile(path, []byte(content), 0o600), test.ShouldBeNil)
	}
}

// readFiles returns the files below dir, by path.
func readFiles(t *testing.T, dir string) map[string]string {
	t.Helper()

	files := map[string]string{}

	test.That(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return nil //nolint:nilerr // files come and go while a sync runs
		}

		content, err := os.ReadFile(path)
		if err == nil {
			files[strings.TrimPrefix(path, dir+"/")] = string(content)
		}

		return nil
	}), test.ShouldBeNil)

	return files
}

func TestLocalFilesWinInNewContainer(t *testing.T) {
	for _, files := range []map[string]string{{"a": "local"}, {"a": "local", "b": "local", "c/d": "local"}} {
		st := newSyncTest(t, files)

		st.disconnect(t)
		test.That(t, os.RemoveAll(st.remoteDir), test.ShouldBeNil)
		writeFiles(t, st.remoteDir, map[string]string{"a": "image", "README": "image"})
		st.connector.nextID = "new"
		st.connect(t)

		files["README"] = "image"
		st.waitForFiles(t, files)

		// The container is not new any more, so a file that is deleted while disconnected stays deleted.
		st.disconnect(t)
		test.That(t, os.Remove(filepath.Join(st.localDir, "README")), test.ShouldBeNil)
		st.connect(t)
		delete(files, "README")
		st.waitForFiles(t, files)
	}
}

func TestSyncWithoutDestinationUsesTheConfiguredOne(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})

	_, err := st.srv.SyncFilesToConnection(t.Context(), &graftv1.SyncFilesToConnectionRequest{
		ToConnectionName: "box", SourceDir: st.localDir,
	})
	test.That(t, err, test.ShouldBeNil)
}

// Another request changes the config meanwhile. Only the race detector notices if graft sync reads it without the lock.
func TestSyncLocksConfig(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})
	synced := make(chan error, 1)

	st.srv.serverMu.Lock()

	go func() { synced <- st.sync(t, false) }()

	st.srv.rootConfig.Connections = slices.Clone(st.srv.rootConfig.Connections)
	st.srv.serverMu.Unlock()

	test.That(t, <-synced, test.ShouldBeNil)
}

func TestChangedIgnoresKeepHistory(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1", "b": "1", "c": "1", "log": "1"})

	st.disconnect(t)
	writeFiles(t, st.localDir, map[string]string{".gitignore": "log\n", "log": "local"})
	writeFiles(t, st.remoteDir, map[string]string{"a": "remote"})
	test.That(t, os.Remove(filepath.Join(st.localDir, "b")), test.ShouldBeNil)
	test.That(t, os.Remove(filepath.Join(st.remoteDir, "c")), test.ShouldBeNil)
	st.connect(t)

	want := map[string]string{".gitignore": "log\n", "a": "remote"}

	test.That(t, waitFor(t, func() bool {
		local, remote := readFiles(t, st.localDir), readFiles(t, st.remoteDir)
		test.That(t, local["log"], test.ShouldEqual, "local")
		test.That(t, remote["log"], test.ShouldEqual, "1")
		delete(local, "log")
		delete(remote, "log")

		return maps.Equal(local, want) && maps.Equal(remote, want)
	}), test.ShouldBeNil)
	test.That(t, sessionNames(t, st.srv.synchronizationManager), test.ShouldHaveLength, 1)
}

func TestHistoryIsForOneHost(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1", "b": "1"})

	// The name was for a container before, whose history does not count. An SSH server has a key of each type and shows any
	// of them.
	for _, key := range []struct{ kind, id, edit, want string }{{"rsa", "r", "2", "1"}, {"ed25519", "e", "3", "3"}, {"rsa", "r", "4", "4"}} {
		st.disconnect(t)
		st.connector.hostKind, st.connector.id = key.kind, key.id
		writeFiles(t, st.remoteDir, map[string]string{"a": key.edit})
		st.connect(t)
		st.waitForFiles(t, map[string]string{"a": key.want, "b": "1"})
	}

	// The name is for another host now, which has an old copy without b.
	st.disconnect(t)
	st.connector.hostKind, st.connector.id = "ed25519", "other"
	writeFiles(t, st.remoteDir, map[string]string{"a": "old"})
	test.That(t, os.Remove(filepath.Join(st.remoteDir, "b")), test.ShouldBeNil)
	st.connect(t)
	st.waitForFiles(t, map[string]string{"a": "4", "b": "1"})
}

func TestReconnectToAnotherHostDiscardsHistory(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1", "b": "1"})
	conn, err := st.srv.connMgr.Connection("box")
	test.That(t, err, test.ShouldBeNil)

	// The sync does not see the other files while it still runs with the old host.
	test.That(t, st.srv.synchronizationManager.Pause(t.Context(), &selection.Selection{All: true}, ""), test.ShouldBeNil)
	writeFiles(t, st.remoteDir, map[string]string{"a": "old"})
	test.That(t, os.Remove(filepath.Join(st.remoteDir, "b")), test.ShouldBeNil)

	st.connector.nextID = "new"

	conn.lockedDaemon().setStateWithReason(ConnectionStateReconnecting, "")
	test.That(t, conn.lockedDaemon().retry(t.Context()), test.ShouldBeNil)
	st.srv.reconcileConnections(t.Context())
	st.waitForFiles(t, map[string]string{"a": "1", "b": "1"})
}

func TestSyncGoesOnAfterFailedResume(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "0"})
	st.disconnect(t)

	handler, ok := synchronization.ProtocolHandlers[urlpkg.Protocol(syncProtoNum)].(*mutagenSyncProtocolHandler)
	test.That(t, ok, test.ShouldBeTrue)

	var down atomic.Bool

	resolveConn := handler.resolveConn
	handler.resolveConn = func(name string) (*grpc.ClientConn, error) {
		if down.Load() {
			return nil, errors.New("host is lost")
		}

		return resolveConn(name)
	}

	// checks that a remote edit arrives without the user doing anything
	recovers := func(edit string) {
		test.That(t, st.onlySession(t).GetPaused(), test.ShouldBeTrue)
		down.Store(false)
		writeFiles(t, st.remoteDir, map[string]string{"a": edit})
		st.srv.reconcileConnections(t.Context())
		st.waitForFiles(t, map[string]string{"a": edit})
	}

	down.Store(true)
	st.connect(t)
	recovers("1")

	down.Store(true)

	_, err := st.srv.SyncFilesToConnection(t.Context(), &graftv1.SyncFilesToConnectionRequest{
		ToConnectionName: "box", SourceDir: st.localDir, DestDir: st.remoteDir, DefaultFileMode: "600",
	})
	test.That(t, err, test.ShouldNotBeNil)
	recovers("2")

	// this one is known to the connection, so mutagen may retry
	down.Store(true)
	test.That(t, st.sync(t, true), test.ShouldNotBeNil)
	test.That(t, st.onlySession(t).GetPaused(), test.ShouldBeFalse)
}

// The host changes right after graft sync has set a new sync up, and before that is saved.
func TestSyncIsSavedIfHostChangesMeanwhile(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})
	conn, err := st.srv.connMgr.Connection("box")
	test.That(t, err, test.ShouldBeNil)

	intent := SynchronizationIntent{FromLocal: t.TempDir(), ToRemote: st.remoteDir + " 2", DefaultFileMode: "600"}
	_, err = conn.EstablishSynchronization(t.Context(), intent, st.srv.synchronizationManager)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, conn.discardSyncHistory(t.Context(), st.srv.synchronizationManager), test.ShouldBeNil)

	test.That(t, st.srv.UpdateSynchronization(conn, intent.FromLocal), test.ShouldBeNil)
	test.That(t, st.srv.rootConfig.Connections[0].Synchronizations, test.ShouldContain, intent.AsConfig())
	test.That(t, errors.Is(conn.checkSyncRuns(t.Context(), st.srv.synchronizationManager, intent.FromLocal, time.Now(), false),
		errSyncStartsAgain), test.ShouldBeTrue)

	writeFiles(t, intent.FromLocal, map[string]string{"b": "1"})
	st.srv.reconcileConnections(t.Context())
	test.That(t, waitFor(t, func() bool { return readFiles(t, intent.ToRemote)["b"] == "1" }), test.ShouldBeNil)
}

// A setup of the same sync failed while graft sync waited to restart it. A disconnect would not pause the session.
func TestForgottenSyncIsNotRestarted(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})
	conn, err := st.srv.connMgr.Connection("box")
	test.That(t, err, test.ShouldBeNil)

	conn.forgetSync(st.localDir)
	test.That(t, conn.savedSyncs, test.ShouldHaveLength, 1)
	st.srv.reconcileConnections(t.Context())
	conn.forgetSync(st.localDir)
	test.That(t, conn.savedSyncs, test.ShouldHaveLength, 1)

	err = conn.restartSync(t.Context(), st.srv.synchronizationManager, st.onlySession(t), st.localDir, false)
	test.That(t, errors.Is(err, errSyncStartsAgain), test.ShouldBeTrue)
	test.That(t, st.onlySession(t).GetPaused(), test.ShouldBeTrue)
}

// The request of graft sync ends as soon as the sync runs, and with it its context.
func TestRestartedSyncOutlivesItsRequest(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})
	conn, err := st.srv.connMgr.Connection("box")
	test.That(t, err, test.ShouldBeNil)

	handler, ok := synchronization.ProtocolHandlers[urlpkg.Protocol(syncProtoNum)].(*mutagenSyncProtocolHandler)
	test.That(t, ok, test.ShouldBeTrue)

	var connects atomic.Int32

	resolveConn := handler.resolveConn
	handler.resolveConn = func(name string) (*grpc.ClientConn, error) {
		connects.Add(1)

		return resolveConn(name)
	}

	ctx, cancel := context.WithCancel(t.Context())
	test.That(t, conn.restartSync(ctx, st.srv.synchronizationManager, st.onlySession(t), st.localDir, false), test.ShouldBeNil)
	cancel()

	writeFiles(t, st.remoteDir, map[string]string{"a": "2"})
	st.waitForFiles(t, map[string]string{"a": "2"})
	test.That(t, connects.Load(), test.ShouldEqual, 1)
}

// An attempt to connect has a limit, also while a sync that hangs is being set up.
func TestNewHostDoesNotWaitForeverForSync(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})
	conn, err := st.srv.connMgr.Connection("box")
	test.That(t, err, test.ShouldBeNil)

	conn.syncMu.Lock()
	defer conn.syncMu.Unlock()

	ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	defer cancel()

	test.That(t, errors.Is(conn.discardSyncHistory(ctx, st.srv.synchronizationManager), context.DeadlineExceeded), test.ShouldBeTrue)
}

// The check for left-over sessions runs before graft sync has saved a new sync.
func TestNewSyncIsNoOrphan(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})
	conn, err := st.srv.connMgr.Connection("box")
	test.That(t, err, test.ShouldBeNil)

	saved := st.srv.rootConfig.Connections[0].Synchronizations
	st.srv.rootConfig.Connections[0].Synchronizations = nil

	st.srv.reapOrphanSyncs(t.Context())
	test.That(t, sessionNames(t, st.srv.synchronizationManager), test.ShouldHaveLength, 1)

	// The connection does not know the session until it is set up.
	conn.forgetSync(st.localDir)
	conn.syncMu.Lock()
	st.srv.reapOrphanSyncs(t.Context())
	conn.syncMu.Unlock()
	test.That(t, sessionNames(t, st.srv.synchronizationManager), test.ShouldHaveLength, 1)

	st.srv.rootConfig.Connections[0].Synchronizations = saved
	st.srv.reapOrphanSyncs(t.Context())
	test.That(t, sessionNames(t, st.srv.synchronizationManager), test.ShouldHaveLength, 1)

	st.srv.rootConfig.Connections[0].Synchronizations = nil
	st.srv.reapOrphanSyncs(t.Context())
	test.That(t, sessionNames(t, st.srv.synchronizationManager), test.ShouldBeEmpty)
}

func TestGraftSyncTellsWhetherSyncIsConnected(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})
	conn, err := st.srv.connMgr.Connection("box")
	test.That(t, err, test.ShouldBeNil)

	// The host is lost, and graft does not know yet.
	daemon := conn.lockedDaemon()
	test.That(t, daemon.RemoteClientConn().Close(), test.ShouldBeNil)
	test.That(t, waitFor(t, func() bool {
		_, states, listErr := st.srv.synchronizationManager.List(t.Context(), &selection.Selection{All: true}, 0)
		test.That(t, listErr, test.ShouldBeNil)

		return !states[0].GetBetaState().GetConnected()
	}), test.ShouldBeNil)
	err = st.sync(t, false)
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, status.Code(err), test.ShouldEqual, codes.Unknown) // others would be of the local daemon

	// It is back, and mutagen would wait up to 15 seconds.
	daemon.setStateWithReason(ConnectionStateReconnecting, "")
	test.That(t, errors.Is(st.sync(t, false), errCannotUseConnectionInState), test.ShouldBeTrue)
	test.That(t, daemon.retry(t.Context()), test.ShouldBeNil)

	start := time.Now()

	writeFiles(t, st.remoteDir, map[string]string{"a": "2"})
	test.That(t, st.sync(t, false), test.ShouldBeNil)
	st.waitForFiles(t, map[string]string{"a": "2"})
	test.That(t, time.Since(start), test.ShouldBeLessThan, 10*time.Second)
}

func TestSyncGoesOnAfterFailedRestart(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})
	conn, err := st.srv.connMgr.Connection("box")
	test.That(t, err, test.ShouldBeNil)

	// Mutagen can not save that the session is paused, as with a full disk.
	sessions, err := filesystem.Mutagen(false, filesystem.MutagenSynchronizationSessionsDirectoryName)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, os.Chmod(sessions, 0o500), test.ShouldBeNil)
	err = conn.restartSync(t.Context(), st.srv.synchronizationManager, st.onlySession(t), st.localDir, false)
	test.That(t, os.Chmod(sessions, 0o700), test.ShouldBeNil)
	test.That(t, err, test.ShouldNotBeNil)

	writeFiles(t, st.localDir, map[string]string{"a": "2"})
	st.waitForFiles(t, map[string]string{"a": "2"})
}

// The .git session is paused then, and only ended some time later.
func TestGraftSyncDoesNotWaitForGitThatIsTurnedOff(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})
	writeFiles(t, st.localDir, map[string]string{".git/HEAD": "1"})

	for _, syncGit := range []bool{true, false} {
		start := time.Now()
		_, err := st.srv.SyncFilesToConnection(t.Context(), &graftv1.SyncFilesToConnectionRequest{
			ToConnectionName: "box", SourceDir: st.localDir, DestDir: st.remoteDir, SyncGit: syncGit,
		})
		test.That(t, err, test.ShouldBeNil)
		test.That(t, time.Since(start), test.ShouldBeLessThan, firstCycleTimeout)
	}

	sessions, err := syncSessionsOf(t.Context(), st.srv.synchronizationManager, "box")
	test.That(t, err, test.ShouldBeNil)
	test.That(t, sessions, test.ShouldHaveLength, 2)

	for _, session := range sessions {
		test.That(t, session.GetPaused(), test.ShouldEqual, filepath.Base(session.GetAlpha().GetPath()) == ".git")
	}
}

func TestSyncStartsWithoutDiscardedHistory(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1", "b": "1"})
	st.disconnect(t)

	handler, ok := synchronization.ProtocolHandlers[urlpkg.Protocol(syncProtoNum)].(*mutagenSyncProtocolHandler)
	test.That(t, ok, test.ShouldBeTrue)

	archives, err := filesystem.Mutagen(false, filesystem.MutagenSynchronizationArchivesDirectoryName)
	test.That(t, err, test.ShouldBeNil)

	var usedHistory atomic.Bool

	archive := filepath.Join(archives, st.onlySession(t).GetIdentifier())
	resolveConn := handler.resolveConn
	handler.resolveConn = func(name string) (*grpc.ClientConn, error) {
		if history, err := os.ReadFile(archive); err != nil || len(history) > 0 {
			usedHistory.Store(true)
		}

		return resolveConn(name)
	}

	writeFiles(t, st.remoteDir, map[string]string{"a": "2"})
	test.That(t, os.Remove(filepath.Join(st.remoteDir, "b")), test.ShouldBeNil)

	// The connection is up, and its sync is not.
	for _, saved := range st.srv.registerSavedConnections(t.Context()) {
		test.That(t, st.srv.connMgr.Connect(t.Context(), saved.conn, saved.destURL, st.srv.identity), test.ShouldBeNil)
	}

	test.That(t, st.sync(t, true), test.ShouldBeNil)
	test.That(t, usedHistory.Load(), test.ShouldBeFalse)
	st.waitForFiles(t, map[string]string{"a": "1", "b": "1"})
}

func TestSyncGoesOnIfHistoryCanNotBeDiscarded(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})

	archives, err := filesystem.Mutagen(false, filesystem.MutagenSynchronizationArchivesDirectoryName)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, os.Chmod(archives, 0o500), test.ShouldBeNil)
	t.Cleanup(func() { test.That(t, os.Chmod(archives, 0o700), test.ShouldBeNil) })

	// The other mode makes graft set the sync up again.
	_, err = st.srv.SyncFilesToConnection(t.Context(), &graftv1.SyncFilesToConnectionRequest{
		ToConnectionName: "box", SourceDir: st.localDir, DestDir: st.remoteDir, DefaultFileMode: "600", DiscardHistory: true,
	})
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, "error discarding sync history")
	test.That(t, os.Chmod(archives, 0o700), test.ShouldBeNil)

	writeFiles(t, st.remoteDir, map[string]string{"a": "2"})
	st.srv.reconcileConnections(t.Context())
	st.waitForFiles(t, map[string]string{"a": "2"})
}

func TestSyncOfKilledDaemonWaitsForItsHost(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1", "b": "1"})

	// Mutagen runs the session of a killed daemon by itself when the next one starts.
	runWithoutConnection := func() {
		selected := &selection.Selection{Specifications: []string{st.onlySession(t).GetIdentifier()}}
		test.That(t, st.srv.synchronizationManager.Resume(t.Context(), selected, ""), test.ShouldNotBeNil)
		test.That(t, st.onlySession(t).GetPaused(), test.ShouldBeFalse)
	}

	st.disconnect(t)
	runWithoutConnection()

	saved := st.srv.registerSavedConnections(t.Context())
	test.That(t, st.onlySession(t).GetPaused(), test.ShouldBeTrue)

	writeFiles(t, st.remoteDir, map[string]string{"a": "2"})
	st.srv.connectSavedConnections(t.Context(), saved)
	st.waitForFiles(t, map[string]string{"a": "2", "b": "1"})

	// The name goes to another host, and the user does not sync with it.
	test.That(t, disconnect(t.Context(), st.srv, "box"), test.ShouldBeNil)
	runWithoutConnection()

	st.connector.id = "other"
	_, err := st.srv.InitializeContainerConnection(t.Context(), &graftv1.InitializeContainerConnectionRequest{Name: "box", ImageTag: "i"})
	test.That(t, err, test.ShouldBeNil)
	test.That(t, st.onlySession(t).GetPaused(), test.ShouldBeTrue)
}

func TestOldestSyncSessionIsKept(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1", "b": "1"})
	st.disconnect(t)

	// graft was killed right after it made the session for changed ignores
	session := st.onlySession(t)
	_, err := st.srv.synchronizationManager.Create(t.Context(), session.GetAlpha(), session.GetBeta(), session.GetConfiguration(),
		session.GetConfigurationAlpha(), session.GetConfigurationBeta(), session.GetName(), session.GetLabels(), true, "")
	test.That(t, err, test.ShouldBeNil)

	writeFiles(t, st.remoteDir, map[string]string{"a": "2"})
	test.That(t, os.Remove(filepath.Join(st.localDir, "b")), test.ShouldBeNil)
	st.connect(t)
	st.waitForFiles(t, map[string]string{"a": "2"})
	test.That(t, st.onlySession(t).GetIdentifier(), test.ShouldEqual, session.GetIdentifier())
}

func TestSyncHaltsWhenRemoteLosesFiles(t *testing.T) {
	for _, tc := range []struct {
		name       string
		files      map[string]string
		left       map[string]string // what the remote directory has instead
		leftIsFile bool
		leftIsLink bool
		connected  bool // while the files get lost
		wantErr    string
	}{
		{name: "one file", files: map[string]string{"a": "1"}, wantErr: "has none of the files that were synced"},
		{name: "several", files: map[string]string{"a": "1", "b": "1"}, wantErr: "has none of the files that were synced"},
		{
			name: "ignored files left", files: map[string]string{"a": "1", "b": "1"}, left: map[string]string{".git/HEAD": ""},
			wantErr: "has none of the files that were synced",
		},
		{
			name: "another file instead", files: map[string]string{"a": "1", "b": "1"}, left: map[string]string{"build.log": ""},
			wantErr: "has none of the files that were synced",
		},
		{name: "directory gone while connected", files: map[string]string{"a": "1", "b": "1"}, connected: true, wantErr: "is missing"},
		{name: "file instead", files: map[string]string{"a": "1"}, leftIsFile: true, wantErr: "if a file is there now, move it away"},
		{
			name: "file instead while connected", files: map[string]string{"a": "1"}, leftIsFile: true, connected: true,
			wantErr: "is not a directory any more",
		},
		{
			name: "link instead", files: map[string]string{"a": "1"}, leftIsLink: true,
			wantErr: "too many levels of symbolic links",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := newSyncTest(t, tc.files)
			aside := st.remoteDir + " aside"

			lose := func() {
				test.That(t, os.Rename(st.remoteDir, aside), test.ShouldBeNil)

				switch {
				case tc.leftIsFile:
					test.That(t, os.WriteFile(st.remoteDir, nil, 0o600), test.ShouldBeNil)
				case tc.leftIsLink:
					test.That(t, os.Symlink(t.TempDir(), st.remoteDir), test.ShouldBeNil)
				default:
					writeFiles(t, st.remoteDir, tc.left)
				}
			}

			if tc.connected {
				lose()
				test.That(t, waitFor(t, func() bool {
					_, states, err := st.srv.synchronizationManager.List(t.Context(), &selection.Selection{All: true}, 0)
					test.That(t, err, test.ShouldBeNil)

					return haltReason(states[0]) != ""
				}), test.ShouldBeNil)
			} else {
				st.disconnect(t)
				lose()
				st.connect(t)
			}

			err := st.sync(t, false)
			test.That(t, err, test.ShouldNotBeNil)
			test.That(t, err.Error(), test.ShouldContainSubstring, tc.wantErr)
			test.That(t, err.Error(), test.ShouldContainSubstring, "remote directory "+st.remoteDir)
			test.That(t, readFiles(t, st.localDir), test.ShouldResemble, tc.files)

			// The files are back and one was edited there. That edit is newer than the local file.
			test.That(t, os.RemoveAll(st.remoteDir), test.ShouldBeNil)
			test.That(t, os.Rename(aside, st.remoteDir), test.ShouldBeNil)
			writeFiles(t, st.remoteDir, map[string]string{"a": "2"})
			test.That(t, st.sync(t, false), test.ShouldBeNil)

			tc.files["a"] = "2"
			st.waitForFiles(t, tc.files)

			// They are lost for good.
			st.disconnect(t)
			lose()
			st.connect(t)

			if tc.leftIsFile || tc.leftIsLink {
				test.That(t, st.sync(t, true), test.ShouldNotBeNil)
				test.That(t, os.Remove(st.remoteDir), test.ShouldBeNil)
			}

			test.That(t, st.sync(t, true), test.ShouldBeNil)
			test.That(t, waitFor(t, func() bool { return readFiles(t, st.remoteDir)["a"] == "2" }), test.ShouldBeNil)

			local := readFiles(t, st.localDir)
			delete(local, "build.log") // may have been copied from the remote by now
			test.That(t, local, test.ShouldResemble, tc.files)
		})
	}
}
