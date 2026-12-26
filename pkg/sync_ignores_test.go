package graft

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/mutagen-io/mutagen/pkg/synchronization/core/ignore"
	mutagenignore "github.com/mutagen-io/mutagen/pkg/synchronization/core/ignore/mutagen"
	"go.viam.com/test"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// syncWarnings does what graft sync does, with or without --reset-ignores, and returns its warnings.
func (st *syncTest) syncWarnings(t *testing.T, resetIgnores bool) []string {
	t.Helper()

	resp, err := st.srv.SyncFilesToConnection(t.Context(), &graftv1.SyncFilesToConnectionRequest{
		ToConnectionName: "box", SourceDir: st.localDir, DestDir: st.remoteDir, ResetIgnores: resetIgnores,
	})
	test.That(t, err, test.ShouldBeNil)

	return resp.GetWarnings()
}

// reconnect connects again, which applies a changed .gitignore.
func (st *syncTest) reconnect(t *testing.T) {
	t.Helper()
	st.disconnect(t)
	st.connect(t)
}

// endSession ends the session of a sync that is disconnected, as graft does if the sync is not saved any more.
func (st *syncTest) endSession(t *testing.T) {
	t.Helper()

	conf := &st.srv.rootConfig.Connections[0]
	saved := conf.Synchronizations
	conf.Synchronizations = nil

	st.srv.reapOrphanSyncs(t.Context())
	test.That(t, sessionNames(t, st.srv.synchronizationManager), test.ShouldBeEmpty)

	conf.Synchronizations = saved
}

// waitForRemote waits until a new local file is on the remote, and returns the files there.
func (st *syncTest) waitForRemote(t *testing.T, name string) map[string]string {
	t.Helper()
	writeFiles(t, st.localDir, map[string]string{name: "1"})
	test.That(t, waitFor(t, func() bool { return readFiles(t, st.remoteDir)[name] == "1" }), test.ShouldBeNil)

	return readFiles(t, st.remoteDir)
}

func TestIgnoresOnlyGetStricterByThemselves(t *testing.T) {
	for name, gitignore := range map[string]string{"rule removed": "log\n", "exception added": ".env\n!.env\nlog\n"} {
		t.Run(name, func(t *testing.T) {
			st := newSyncTest(t, map[string]string{".gitignore": ".env\n"})
			writeFiles(t, st.localDir, map[string]string{".env": "mine", "log": "mine"})
			test.That(t, st.waitForRemote(t, "a"), test.ShouldContainKey, "log")
			test.That(t, st.syncWarnings(t, false), test.ShouldBeEmpty)

			writeFiles(t, st.remoteDir, map[string]string{".gitignore": gitignore})
			test.That(t, waitFor(t, func() bool { return readFiles(t, st.localDir)[".gitignore"] == gitignore }), test.ShouldBeNil)
			test.That(t, st.syncWarnings(t, false), test.ShouldResemble, ignoresNotes(st.localDir))

			// The new rule applies next to the old one.
			st.reconnect(t)
			writeFiles(t, st.localDir, map[string]string{"log": "changed"})

			remote := st.waitForRemote(t, "b")
			test.That(t, remote, test.ShouldNotContainKey, ".env")
			test.That(t, remote["log"], test.ShouldEqual, "mine")

			st.disconnect(t)
			st.endSession(t)
			st.connect(t)
			test.That(t, st.waitForRemote(t, "c"), test.ShouldNotContainKey, ".env")
			test.That(t, st.syncWarnings(t, false), test.ShouldHaveLength, 1)

			test.That(t, st.syncWarnings(t, true), test.ShouldBeEmpty)
			test.That(t, waitFor(t, func() bool { return readFiles(t, st.remoteDir)[".env"] == "mine" }), test.ShouldBeNil)
			test.That(t, sessionNames(t, st.srv.synchronizationManager), test.ShouldHaveLength, 1)
		})
	}
}

func TestIgnoresOfAnEarlierVersionStay(t *testing.T) {
	st := newSyncTest(t, map[string]string{".gitignore": ".env\n"})
	writeFiles(t, st.localDir, map[string]string{".env": "mine", ".gitignore": ""})

	// Earlier versions have them only in the session.
	test.That(t, os.Remove(syncIgnoresPath(st.localDir)), test.ShouldBeNil)
	st.reconnect(t)
	test.That(t, st.waitForRemote(t, "a"), test.ShouldNotContainKey, ".env")
	test.That(t, st.syncWarnings(t, false), test.ShouldHaveLength, 1)
}

func TestGitignoreThatIsAwayOrUnusable(t *testing.T) {
	const gitignore = "dist/*\n!dist/keep\n"

	st := newSyncTest(t, map[string]string{".gitignore": gitignore, "dist/keep": "1"})
	writeFiles(t, st.localDir, map[string]string{"dist/other": "mine"})

	path := filepath.Join(st.localDir, ".gitignore")
	for name, change := range map[string]func(){
		"missing":   func() {},
		"directory": func() { writeFiles(t, path, map[string]string{"file": ""}) },
		"link":      func() { test.That(t, os.Symlink("dist/other", path), test.ShouldBeNil) },
		"pipe":      func() { test.That(t, syscall.Mkfifo(path, 0o600), test.ShouldBeNil) },
	} {
		test.That(t, os.RemoveAll(path), test.ShouldBeNil)
		change()
		st.reconnect(t)
		test.That(t, st.waitForRemote(t, name), test.ShouldNotContainKey, "dist/other")
		test.That(t, st.syncWarnings(t, false), test.ShouldHaveLength, 1)
		test.That(t, resetSyncIgnores(st.localDir) == nil, test.ShouldEqual, name == "missing")
		test.That(t, saveSyncIgnores(st.localDir, []string{"dist/*", "!dist/keep"}), test.ShouldBeNil)
	}

	// Once it is back, all is as before.
	test.That(t, os.RemoveAll(path), test.ShouldBeNil)
	writeFiles(t, st.localDir, map[string]string{".gitignore": gitignore, "dist/keep": "2"})
	st.reconnect(t)
	test.That(t, st.syncWarnings(t, false), test.ShouldBeEmpty)
	test.That(t, waitFor(t, func() bool { return readFiles(t, st.remoteDir)["dist/keep"] == "2" }), test.ShouldBeNil)
	test.That(t, st.waitForRemote(t, "a"), test.ShouldNotContainKey, "dist/other")

	// Without saved rules or a session, one that can not be read stops the sync.
	test.That(t, os.RemoveAll(path), test.ShouldBeNil)
	test.That(t, os.Symlink("dist/other", path), test.ShouldBeNil)
	st.disconnect(t)
	st.endSession(t)

	test.That(t, os.Remove(syncIgnoresPath(st.localDir)), test.ShouldBeNil)
	st.connect(t)

	err := st.sync(t, false)
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, path)
}

func TestSyncGoesOnAfterAllWasIgnored(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})

	writeFiles(t, st.remoteDir, map[string]string{".gitignore": "*\n"})
	st.waitForFiles(t, map[string]string{"a": "1", ".gitignore": "*\n"})
	st.reconnect(t)
	test.That(t, waitFor(t, func() bool { return st.sync(t, false) != nil }), test.ShouldBeNil)

	writeFiles(t, st.localDir, map[string]string{".gitignore": ""})
	writeFiles(t, st.remoteDir, map[string]string{"a": "2"})
	st.syncWarnings(t, true)
	st.waitForFiles(t, map[string]string{"a": "2", ".gitignore": ""})
}

func TestIgnoresBelongToTheDirectory(t *testing.T) {
	t.Setenv("MUTAGEN_DATA_DIRECTORY", t.TempDir())

	top := t.TempDir()
	dir, link := filepath.Join(top, "home", "p"), filepath.Join(top, "link")
	test.That(t, os.MkdirAll(dir, 0o700), test.ShouldBeNil)
	test.That(t, os.Symlink("home", link), test.ShouldBeNil)
	test.That(t, syncIgnoresPath(filepath.Join(link, "p")), test.ShouldEqual, syncIgnoresPath(dir))
	test.That(t, syncIgnoresPath(top), test.ShouldNotEqual, syncIgnoresPath(dir))

	otherSpelling := filepath.Join(top, "home", "P")
	if _, err := os.Stat(otherSpelling); err == nil {
		test.That(t, syncIgnoresPath(otherSpelling), test.ShouldEqual, syncIgnoresPath(dir))
	}

	test.That(t, syncIgnoresPath(filepath.Join(top, "gone")), test.ShouldBeEmpty)
}

// TestIgnoresLess goes through all pairs of short lists of patterns.
func TestIgnoresLess(t *testing.T) {
	lists := [][]string{nil}

	for start, length := 0, 0; length < 3; length++ {
		end := len(lists)
		for _, list := range lists[start:end] {
			for _, pattern := range []string{"a", "b", "a*", "!a", "!*b"} {
				lists = append(lists, append(list[:len(list):len(list)], pattern))
			}
		}

		start = end
	}

	ignored := make([][3]bool, len(lists))

	for i, list := range lists {
		ignorer, err := mutagenignore.NewIgnorer(list)
		test.That(t, err, test.ShouldBeNil)

		for j, path := range []string{"a", "b", "ab"} {
			status, _ := ignorer.Ignore(path, false)
			ignored[i][j] = status == ignore.IgnoreStatusIgnored
		}
	}

	for i, before := range lists {
		for j, patterns := range lists {
			for path := range 3 {
				if ignored[i][path] && !ignored[j][path] && !ignoresLess(patterns, before) {
					t.Fatalf("%q ignores less than %q", patterns, before)
				}
			}
		}

		test.That(t, ignoresLess(before, before), test.ShouldBeFalse)
		test.That(t, ignoresLess(append(before[:len(before):len(before)], "c"), before), test.ShouldBeFalse)
	}

	test.That(t, ignoresLess([]string{"b", "a"}, []string{"a", "b", "!c"}), test.ShouldBeFalse)
}

// A status is asked for often, and the daemon keeps few log lines.
func TestIgnoresNotesLogNothing(t *testing.T) {
	useTestStateHome(t)

	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{".gitignore": "a/../b\n"})

	var logs bytes.Buffer

	previous := slog.Default()

	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	test.That(t, resetSyncIgnores(dir), test.ShouldBeNil)
	test.That(t, logs.String(), test.ShouldContainSubstring, "skipped .gitignore lines")
	logs.Reset()
	test.That(t, ignoresNotes(dir), test.ShouldBeEmpty)
	test.That(t, logs.String(), test.ShouldBeEmpty)
}

func TestStatusShowsSyncThatIsNotSetUp(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})
	st.disconnect(t)
	st.endSession(t)

	gitignore := filepath.Join(st.localDir, ".gitignore")
	test.That(t, os.Remove(syncIgnoresPath(st.localDir)), test.ShouldBeNil)
	test.That(t, os.Symlink("a", gitignore), test.ShouldBeNil)
	st.connect(t)

	syncs := func() []*graftv1.SyncStatus {
		resp, err := st.srv.ListConnections(t.Context(), &graftv1.ListConnectionsRequest{})
		test.That(t, err, test.ShouldBeNil)

		return resp.GetConnections()["box"].GetSyncStatuses()
	}

	test.That(t, syncs(), test.ShouldHaveLength, 1)
	test.That(t, syncs()[0].GetFromLocal(), test.ShouldEqual, st.localDir)
	test.That(t, syncs()[0].GetStatus(), test.ShouldEqual, "Not set up")
	test.That(t, syncs()[0].GetLastError(), test.ShouldContainSubstring, gitignore+" is a link")

	test.That(t, os.Remove(gitignore), test.ShouldBeNil)
	st.srv.reconcileConnections(t.Context())
	test.That(t, syncs(), test.ShouldHaveLength, 1)
	test.That(t, syncs()[0].GetLastError(), test.ShouldBeEmpty)

	// Someone who tries another directory by hand sees the error at once.
	other := t.TempDir()
	test.That(t, os.Symlink("a", filepath.Join(other, ".gitignore")), test.ShouldBeNil)

	_, err := st.srv.SyncFilesToConnection(t.Context(), &graftv1.SyncFilesToConnectionRequest{ToConnectionName: "box", SourceDir: other})
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, syncs(), test.ShouldHaveLength, 1)

	// The status can be sent whatever the remote prints.
	conn, err := st.srv.connMgr.Connection("box")
	test.That(t, err, test.ShouldBeNil)
	conn.noteFailedSync(SynchronizationIntent{FromLocal: other}, errors.New("f\374r\x1b[31m"), false)
	test.That(t, syncs(), test.ShouldHaveLength, 2)
	test.That(t, syncs()[1].GetLastError(), test.ShouldEqual, "f\uFFFDr?[31m")

	// Nobody tries a sync again that failed by hand, so the next one that works replaces it.
	test.That(t, conn.recordSync(st.localDir, conn.synchronizations[st.localDir]), test.ShouldBeNil)
	test.That(t, syncs(), test.ShouldHaveLength, 1)
}

func TestResetIgnoresKeepsDestination(t *testing.T) {
	st := newSyncTest(t, map[string]string{".gitignore": ".env\n", "a": "1"})
	writeFiles(t, st.localDir, map[string]string{".env": "mine", ".gitignore": ""})

	sync := func(destDir string) error {
		_, err := st.srv.SyncFilesToConnection(t.Context(), &graftv1.SyncFilesToConnectionRequest{
			ToConnectionName: "box", SourceDir: st.localDir, DestDir: destDir, ResetIgnores: true,
		})

		return err
	}

	err := sync(filepath.Join(st.connector.home, "elsewhere"))
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, "already exists with destination")
	test.That(t, savedSyncIgnores(st.localDir), test.ShouldResemble, []string{".env"})
	test.That(t, st.waitForRemote(t, "b"), test.ShouldNotContainKey, ".env")

	test.That(t, sync(st.remoteDir), test.ShouldBeNil)
	test.That(t, st.waitForRemote(t, "c")[".env"], test.ShouldEqual, "mine")
}
