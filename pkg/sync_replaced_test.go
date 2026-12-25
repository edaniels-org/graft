package graft

import (
	"context"
	"crypto/sha1" //nolint:gosec // the one that mutagen uses
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/mutagen-io/mutagen/pkg/selection"
	"github.com/mutagen-io/mutagen/pkg/synchronization"
	"github.com/mutagen-io/mutagen/pkg/synchronization/core"
	"github.com/mutagen-io/mutagen/pkg/synchronization/rsync"
	"go.viam.com/test"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// keptFiles returns the kept files of one side of the sync, by path. A path that was kept more than once fails the test.
func (st *syncTest) keptFiles(t *testing.T, subfolder string) map[string]string {
	t.Helper()

	kept := map[string]string{}

	for _, folder := range replacedFilesFolders(st.srv.replacedFilesDir) {
		for path, content := range readFiles(t, filepath.Join(st.srv.replacedFilesDir, folder, subfolder)) {
			test.That(t, kept[path], test.ShouldBeEmpty)
			kept[path] = content
		}
	}

	return kept
}

func (st *syncTest) keptLocalFiles(t *testing.T) map[string]string {
	t.Helper()

	return st.keptFiles(t, "local"+st.localDir)
}

func (st *syncTest) keptRemoteFiles(t *testing.T) map[string]string {
	t.Helper()

	return st.keptFiles(t, "remote-box"+st.remoteDir)
}

func TestSyncWithoutHistoryKeepsRemoteFiles(t *testing.T) {
	st := newSyncTest(t, map[string]string{"same": "1", "a": "1", "d/x": "1", "was dir": "1", "link": "1"})

	// A connect would start to sync with the history before it is discarded.
	test.That(t, st.srv.synchronizationManager.Pause(t.Context(), &selection.Selection{All: true}, ""), test.ShouldBeNil)
	writeFiles(t, st.localDir, map[string]string{"a": "local"})
	test.That(t, os.RemoveAll(st.remoteDir), test.ShouldBeNil)
	writeFiles(t, st.remoteDir, map[string]string{
		"same": "1", "a": "remote", "d/x": "remote", "was dir/y/z": "remote", "only remote": "remote",
	})
	test.That(t, os.Chmod(filepath.Join(st.remoteDir, "d/x"), 0o700), test.ShouldBeNil)
	test.That(t, os.Symlink("same", filepath.Join(st.remoteDir, "link")), test.ShouldBeNil)
	test.That(t, st.sync(t, true), test.ShouldBeNil)

	st.waitForFiles(t, map[string]string{
		"same": "1", "a": "local", "d/x": "1", "was dir": "1", "link": "1", "only remote": "remote",
	})
	test.That(t, st.keptRemoteFiles(t), test.ShouldResemble, map[string]string{
		"a": "remote", "d/x": "remote", "was dir/y/z": "remote", "link": "same",
	})

	folders := replacedFilesFolders(st.srv.replacedFilesDir)
	newest := filepath.Join(st.srv.replacedFilesDir, folders[len(folders)-1], "remote-box", st.remoteDir)
	info, err := os.Stat(filepath.Join(newest, "d/x"))
	test.That(t, err, test.ShouldBeNil)
	test.That(t, info.Mode().Perm(), test.ShouldEqual, 0o700)

	resp, err := st.srv.SyncFilesToConnection(t.Context(), &graftv1.SyncFilesToConnectionRequest{
		ToConnectionName: "box", SourceDir: st.localDir, DestDir: st.remoteDir,
	})
	test.That(t, err, test.ShouldBeNil)
	test.That(t, resp.GetWarnings(), test.ShouldResemble, []string{
		"files that this sync replaced or deleted are kept for 7 days: 4, the newest in " + newest,
	})
}

// The remote has an old copy when graft connects again, as after a restore from a snapshot.
func TestFirstCycleKeepsLocalFiles(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "new", "b": "new", "c": "1"})

	st.disconnect(t)
	writeFiles(t, st.remoteDir, map[string]string{"a": "old"})
	test.That(t, os.Remove(filepath.Join(st.remoteDir, "b")), test.ShouldBeNil)
	st.connect(t)
	st.waitForFiles(t, map[string]string{"a": "old", "c": "1"})
	test.That(t, st.sync(t, false), test.ShouldBeNil)
	test.That(t, st.keptLocalFiles(t), test.ShouldResemble, map[string]string{"a": "new", "b": "new"})

	// Edits that arrive while connected are ordinary.
	writeFiles(t, st.remoteDir, map[string]string{"a": "newer", "c": "2"})
	st.waitForFiles(t, map[string]string{"a": "newer", "c": "2"})
	test.That(t, st.keptLocalFiles(t), test.ShouldResemble, map[string]string{"a": "new", "b": "new"})
	test.That(t, st.keptRemoteFiles(t), test.ShouldBeEmpty)
}

func TestSyncKeepsRemoteSideOfConflict(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1", "b": "1", "c": "1"})

	st.disconnect(t)
	writeFiles(t, st.localDir, map[string]string{"a": "local", "b": "local"})
	test.That(t, os.Remove(filepath.Join(st.localDir, "c")), test.ShouldBeNil)
	writeFiles(t, st.remoteDir, map[string]string{"a": "remote"})
	st.connect(t)
	st.waitForFiles(t, map[string]string{"a": "local", "b": "local"})

	// The remote b and c were on both sides before, and the user replaced and deleted them.
	test.That(t, st.keptRemoteFiles(t), test.ShouldResemble, map[string]string{"a": "remote"})
	test.That(t, st.keptLocalFiles(t), test.ShouldBeEmpty)
}

// One entry at the top is too few for a halt. The files go all at once, as with a disk that is unmounted.
func TestSyncKeepsAllFilesOfEmptiedDirectory(t *testing.T) {
	st := newSyncTest(t, map[string]string{"src/a": "1", "src/b": "1"})
	test.That(t, st.sync(t, false), test.ShouldBeNil)

	test.That(t, os.Rename(filepath.Join(st.remoteDir, "src"), filepath.Join(t.TempDir(), "src")), test.ShouldBeNil)
	st.waitForFiles(t, map[string]string{})
	test.That(t, st.keptLocalFiles(t), test.ShouldResemble, map[string]string{"src/a": "1", "src/b": "1"})

	writeFiles(t, st.remoteDir, map[string]string{"src/c": "1"})
	st.waitForFiles(t, map[string]string{"src/c": "1"})
	test.That(t, st.sync(t, false), test.ShouldBeNil)

	test.That(t, os.Rename(filepath.Join(st.localDir, "src"), filepath.Join(t.TempDir(), "src")), test.ShouldBeNil)
	st.waitForFiles(t, map[string]string{})
	test.That(t, st.keptRemoteFiles(t), test.ShouldResemble, map[string]string{"src/c": "1"})
}

func TestSyncLeavesOutFilesThatCanNotBeKept(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})

	st.disconnect(t)
	test.That(t, os.RemoveAll(st.srv.replacedFilesDir), test.ShouldBeNil)
	test.That(t, os.WriteFile(st.srv.replacedFilesDir, nil, 0o600), test.ShouldBeNil)
	writeFiles(t, st.remoteDir, map[string]string{"a": "2", "new": "1"})
	st.connect(t)

	resp, err := st.srv.SyncFilesToConnection(t.Context(), &graftv1.SyncFilesToConnectionRequest{
		ToConnectionName: "box", SourceDir: st.localDir, DestDir: st.remoteDir,
	})
	test.That(t, err, test.ShouldBeNil)
	test.That(t, resp.GetWarnings(), test.ShouldHaveLength, 1)
	test.That(t, resp.GetWarnings()[0], test.ShouldContainSubstring, "a is not synced, because the version that it replaces can not be kept")
	test.That(t, readFiles(t, st.localDir), test.ShouldResemble, map[string]string{"a": "1", "new": "1"})
}

func TestGitReplicaKeepsForeignRepository(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})
	syncGit := func() {
		_, err := st.srv.SyncFilesToConnection(t.Context(), &graftv1.SyncFilesToConnectionRequest{
			ToConnectionName: "box", SourceDir: st.localDir, DestDir: st.remoteDir, SyncGit: true,
		})
		test.That(t, err, test.ShouldBeNil)
	}

	writeFiles(t, st.localDir, map[string]string{".git/HEAD": "local", ".git/config": "1"})
	writeFiles(t, st.remoteDir, map[string]string{".git/HEAD": "remote", ".git/objects/x": "remote", ".git/config": "1"})
	syncGit()

	want := map[string]string{"a": "1", ".git/HEAD": "local", ".git/config": "1"}
	st.waitForFiles(t, want)

	foreign := map[string]string{".git/HEAD": "remote", ".git/objects/x": "remote"}
	test.That(t, st.keptRemoteFiles(t), test.ShouldResemble, foreign)

	// The remote is read-only while graft is connected.
	syncGit()
	writeFiles(t, st.remoteDir, map[string]string{".git/index": "2"})
	st.waitForFiles(t, want)
	test.That(t, st.keptRemoteFiles(t), test.ShouldResemble, foreign)

	// After a connect it can be another repository, or one that was not copied completely.
	st.disconnect(t)
	writeFiles(t, st.remoteDir, map[string]string{".git/objects/y": "2"})
	st.connect(t)
	st.waitForFiles(t, want)

	foreign[".git/objects/y"] = "2"
	test.That(t, st.keptRemoteFiles(t), test.ShouldResemble, foreign)
}

func TestStateFolderIsNotSynced(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a": "1"})
	home, link := t.TempDir(), filepath.Join(t.TempDir(), "home")
	test.That(t, os.Symlink(home, link), test.ShouldBeNil)
	t.Setenv("GRAFT_STATE_HOME", filepath.Join(link, "[state]", "graft"))

	writeFiles(t, home, map[string]string{"b": "1", "[state]/graft/kept": "local", "[state]/other": "1"})
	writeFiles(t, st.connector.home, map[string]string{".local/state/graft/kept": "remote", ".local/state/other": "1"})

	_, err := st.srv.SyncFilesToConnection(t.Context(), &graftv1.SyncFilesToConnectionRequest{
		ToConnectionName: "box", SourceDir: home, DestDir: st.connector.home, SyncInclude: []string{"kept"},
	})
	test.That(t, err, test.ShouldBeNil)

	local, remote := readFiles(t, home), readFiles(t, st.connector.home)
	test.That(t, local[".local/state/other"], test.ShouldEqual, "1")
	test.That(t, local[".local/state/graft/kept"], test.ShouldBeEmpty)
	test.That(t, remote["b"]+remote["[state]/other"], test.ShouldEqual, "11")
	test.That(t, remote["[state]/graft/kept"], test.ShouldBeEmpty)

	// That is no rule of the user.
	test.That(t, os.Remove(syncIgnoresPath(home)), test.ShouldBeNil)
	st.reconnect(t)
	test.That(t, savedSyncIgnores(home), test.ShouldBeEmpty)
	test.That(t, ignoresNotes(home), test.ShouldBeEmpty)
}

func TestOldReplacedFilesAreRemoved(t *testing.T) {
	folder := t.TempDir()
	recent := time.Now().AddDate(0, 0, -6).Format(replacedFilesTimeFormat) + "-1"
	old := time.Now().AddDate(0, 0, -8).Format(replacedFilesTimeFormat) + "-1"
	writeFiles(t, folder, map[string]string{recent + "/local/a": "1", old + "/local/a": "1", old + ".part/local/a": "1", "2001 mine/a": "1"})

	removeOldReplacedFiles(folder)
	test.That(t, readFiles(t, folder), test.ShouldResemble, map[string]string{recent + "/local/a": "1", "2001 mine/a": "1"})
}

// supplyingEndpoint supplies files, and records the changes it is asked for.
type supplyingEndpoint struct {
	stubEndpoint

	files    map[string]string
	made     []*core.Change // in the last cycle
	problems []*core.Problem
}

func (e *supplyingEndpoint) Supply(paths []string, _ []*rsync.Signature, receiver rsync.Receiver) error {
	for _, path := range paths {
		if content := e.files[path]; content != "" {
			if err := receiver.Receive(&rsync.Transmission{Operation: &rsync.Operation{Data: []byte(content)}}); err != nil {
				return errors.Wrap(err)
			}
		}

		if err := receiver.Receive(&rsync.Transmission{Done: true}); err != nil {
			return errors.Wrap(err)
		}
	}

	return nil
}

func (e *supplyingEndpoint) Transition(_ context.Context, made []*core.Change) ([]*core.Entry, []*core.Problem, bool, error) {
	e.made = made

	return make([]*core.Entry, len(made)), e.problems, false, nil
}

func TestKeepingSyncEndpoint(t *testing.T) {
	remote := &supplyingEndpoint{}
	// The remote tells the path of its directory. It must not choose where files go with it, or control the terminal.
	test.That(t, replacedRemoteFiles("../a", "/../../r"), test.ShouldEqual, "remote-..%2Fa/r")

	folder := t.TempDir()
	writeFiles(t, folder, map[string]string{"20200101-000000-1/remote-box/r\x1b/a": "1"})
	test.That(t, describeReplacedFiles(folder, "box", "/l", "/r\x1b"), test.ShouldEndWith, "/remote-box/r?")

	endpoint := newKeepingSyncEndpoint(
		remote, t.TempDir(), replacedRemoteFiles("box", "/r"), synchronization.DefaultVersion, nil)
	file := func(content string) *core.Entry {
		digest := sha1.Sum([]byte(content)) //nolint:gosec // the one that mutagen uses

		return &core.Entry{Kind: core.EntryKind_File, Digest: digest[:]}
	}
	synced := file("synced")
	endpoint.ancestor = &core.Entry{Contents: map[string]*core.Entry{"busy": synced}}
	changes := []*core.Change{{Path: "busy", Old: file("scanned")}, {Path: "d", Old: &core.Entry{
		Contents: map[string]*core.Entry{"gone": file("scanned"), "ok": file("ok")},
	}}, {Path: "e", Old: file("ok")}}

	// Two files are not what they were when they were scanned. Only the changes that lose one of them are left out, and
	// what both sides had in common stays, so that they are still in conflict in the next cycle.
	remote.files = map[string]string{"busy": "changed", "d/ok": "ok", "e": "ok"}

	results, problems, _, err := endpoint.Transition(t.Context(), changes)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, remote.made, test.ShouldResemble, changes[2:])
	test.That(t, results, test.ShouldResemble, []*core.Entry{synced, nil, nil})
	test.That(t, problems, test.ShouldHaveLength, 2)
	test.That(t, problems[0].GetPath(), test.ShouldEqual, "busy")
	test.That(t, problems[1].GetPath(), test.ShouldEqual, "d/gone")
	test.That(t, len(readFiles(t, endpoint.folder)), test.ShouldEqual, 2)

	// They are tried again after a while, and not in each cycle. A change that fails in each cycle is kept once.
	remote.files = map[string]string{"busy": "scanned", "d/ok": "ok", "d/gone": "scanned", "e": "ok"}
	remote.problems = []*core.Problem{{}}

	for _, wait := range []bool{false, true, true} {
		if wait {
			endpoint.retryAt = time.Time{}
		}

		//nolint:errcheck // the stub can not scan
		endpoint.Scan(t.Context(), endpoint.ancestor, false)

		_, _, _, err = endpoint.Transition(t.Context(), changes)
		test.That(t, err, test.ShouldBeNil)

		if wait {
			test.That(t, remote.made, test.ShouldResemble, changes)
			test.That(t, len(readFiles(t, endpoint.folder)), test.ShouldEqual, 4)
		} else {
			test.That(t, remote.made, test.ShouldResemble, changes[2:])
		}
	}

	// Another edit of the same file is another loss.
	remote.files["e"] = "edited"

	results, _, _, err = endpoint.Transition(t.Context(), []*core.Change{{Path: "e", Old: file("edited")}})
	test.That(t, err, test.ShouldBeNil)
	test.That(t, results, test.ShouldHaveLength, 1)
	test.That(t, len(readFiles(t, endpoint.folder)), test.ShouldEqual, 5)
}

func TestLocalFilesAreKeptUntilFirstCycleIsComplete(t *testing.T) {
	inner := &supplyingEndpoint{}
	endpoint := newKeepingSyncEndpoint(inner, t.TempDir(), "local", synchronization.DefaultVersion, nil)
	endpoint.isLocal = true

	digest := sha1.Sum(nil) //nolint:gosec // the one that mutagen uses

	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	// The changes of the first cycle are only complete after the third one. One change fails, and then a file can not be
	// kept.
	for cycle, want := range []int{1, 1, 2, 2} {
		inner.problems = nil
		inner.files = nil

		path := strconv.Itoa(cycle)

		switch cycle {
		case 0:
			inner.problems = []*core.Problem{{}}
		case 1:
			inner.files = map[string]string{path: "not what was scanned"}
		default:
		}

		_, _, _, err := endpoint.Transition(t.Context(), []*core.Change{{
			Path: path, Old: &core.Entry{Kind: core.EntryKind_File, Digest: digest[:]},
		}})
		test.That(t, err, test.ShouldBeNil)
		test.That(t, len(readFiles(t, endpoint.folder)), test.ShouldEqual, want)
		test.That(t, endpoint.Poll(canceled), test.ShouldBeNil)
	}

	// The last file goes, and an older version of it was kept in the first cycle.
	digest = sha1.Sum([]byte("2")) //nolint:gosec // as above
	file := &core.Entry{Kind: core.EntryKind_File, Digest: digest[:]}
	endpoint.ancestor = &core.Entry{Contents: map[string]*core.Entry{"0": file}}

	inner.files = map[string]string{"0": "2"}

	_, problems, _, err := endpoint.Transition(t.Context(), []*core.Change{{Path: "0", Old: file}})
	test.That(t, err, test.ShouldBeNil)
	test.That(t, problems, test.ShouldBeEmpty)
	test.That(t, len(readFiles(t, endpoint.folder)), test.ShouldEqual, 3)
}

// All files of a side go at once and can not be kept. They still have to be kept when the side is not empty any more.
func TestLeftOutFilesAreKeptBeforeTheyGo(t *testing.T) {
	inner := &supplyingEndpoint{files: map[string]string{"src/a": "1"}}
	endpoint := newKeepingSyncEndpoint(inner, t.TempDir(), "local", synchronization.DefaultVersion, nil)
	endpoint.isLocal = true

	file := func(content string) *core.Entry {
		digest := sha1.Sum([]byte(content)) //nolint:gosec // the one that mutagen uses

		return &core.Entry{Kind: core.EntryKind_File, Digest: digest[:]}
	}
	transition := func(changes ...*core.Change) {
		_, _, _, err := endpoint.Transition(t.Context(), changes)
		test.That(t, err, test.ShouldBeNil)
	}

	// An older version of the file is kept in the first cycle.
	transition(&core.Change{Path: "src/a", Old: file("1"), New: file("2")})

	endpoint.settled = true
	source := &core.Entry{Contents: map[string]*core.Entry{"a": file("2")}}
	endpoint.ancestor = &core.Entry{Contents: map[string]*core.Entry{"src": source}}
	gone, added := &core.Change{Path: "src", Old: source}, &core.Change{Path: "new", New: file("1")}

	transition(gone)
	test.That(t, inner.made, test.ShouldBeEmpty)
	transition(gone, added)
	test.That(t, inner.made, test.ShouldResemble, []*core.Change{added})

	clear(endpoint.notKept)

	inner.files = map[string]string{"src/a": "2"}

	transition(gone, added)
	test.That(t, inner.made, test.ShouldResemble, []*core.Change{gone, added})
	test.That(t, slices.Sorted(maps.Values(readFiles(t, endpoint.folder))), test.ShouldResemble, []string{"1", "2"})
}

// Two names that differ only in case are one file in the folder on a Mac. Both have to be kept before one is lost.
func TestFilesThatDifferInCaseAreKept(t *testing.T) {
	remote := &supplyingEndpoint{files: map[string]string{"d/README": "1", "d/readme": "2"}}
	endpoint := newKeepingSyncEndpoint(remote, t.TempDir(), "remote-box/r", synchronization.DefaultVersion, nil)
	contents := map[string]*core.Entry{}

	for path, content := range remote.files {
		digest := sha1.Sum([]byte(content)) //nolint:gosec // the one that mutagen uses
		contents[filepath.Base(path)] = &core.Entry{Kind: core.EntryKind_File, Digest: digest[:]}
	}

	for range 2 {
		_, _, _, err := endpoint.Transition(t.Context(), []*core.Change{{Path: "d", Old: &core.Entry{Contents: contents}}})
		test.That(t, err, test.ShouldBeNil)

		if len(remote.made) > 0 {
			break
		}

		clear(endpoint.notKept)
	}

	test.That(t, remote.made, test.ShouldHaveLength, 1)

	test.That(t, slices.Sorted(maps.Values(readFiles(t, endpoint.folder))), test.ShouldResemble, []string{"1", "2"})
}
