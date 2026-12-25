package graft

import (
	"maps"
	"os"
	"path/filepath"
	"testing"

	"go.viam.com/test"
)

func TestProjectFilesChangeOnlyOnThisMachine(t *testing.T) {
	st := newSyncTest(t, map[string]string{"graft.yaml": "1", "a": "1", "old/graft.yaml": "1", "old/b": "1", "old/c/d": "1"})
	waitForLocal := func(want map[string]string) {
		t.Helper()
		test.That(t, waitFor(t, func() bool { return maps.Equal(readFiles(t, st.localDir), want) }), test.ShouldBeNil)
	}

	// What comes and goes with them is synced, also when the first cycle after a connect finds it.
	writeFiles(t, st.remoteDir, map[string]string{"graft.yaml": "remote", "a": "2", "new/GRAFT.yaml": "remote", "new/b": "1"})
	test.That(t, os.RemoveAll(filepath.Join(st.remoteDir, "old")), test.ShouldBeNil)
	waitForLocal(map[string]string{"graft.yaml": "1", "a": "2", "new/b": "1", "old/graft.yaml": "1"})

	st.disconnect(t)
	st.connect(t)

	warnings := st.syncWarnings(t, false)
	test.That(t, warnings, test.ShouldHaveLength, 3)

	for _, name := range []string{"graft.yaml", "new/GRAFT.yaml", "old/graft.yaml"} {
		test.That(t, warnings, test.ShouldContain, name+" is "+projectFileProblem)
	}

	// The first cycle still counts as complete, so that no local files are kept for a later edit.
	writeFiles(t, st.remoteDir, map[string]string{"a": "3"})
	waitForLocal(map[string]string{"graft.yaml": "1", "a": "3", "new/b": "1", "old/graft.yaml": "1"})
	test.That(t, st.keptLocalFiles(t), test.ShouldBeEmpty)

	// The remote file stays too, until both are the same again.
	test.That(t, readFiles(t, st.remoteDir)["graft.yaml"], test.ShouldEqual, "remote")
	writeFiles(t, st.remoteDir, map[string]string{"graft.yaml": "1", "old/graft.yaml": "1"})
	writeFiles(t, st.localDir, map[string]string{"new/GRAFT.yaml": "remote"})
	st.waitForFiles(t, map[string]string{"graft.yaml": "1", "a": "3", "new/GRAFT.yaml": "remote", "new/b": "1", "old/graft.yaml": "1"})
	test.That(t, waitFor(t, func() bool { return len(st.syncWarnings(t, false)) == 0 }), test.ShouldBeNil)

	// A local change is sent.
	writeFiles(t, st.localDir, map[string]string{"graft.yaml": "2"})
	test.That(t, waitFor(t, func() bool { return readFiles(t, st.remoteDir)["graft.yaml"] == "2" }), test.ShouldBeNil)
}

func TestGitFilesChangeOnlyOnThisMachine(t *testing.T) {
	st := newSyncTest(t, map[string]string{".git": "gitdir: a", "sub/.git": "gitdir: b", "a": "1"})

	test.That(t, os.RemoveAll(filepath.Join(st.remoteDir, "sub")), test.ShouldBeNil)
	writeFiles(t, st.remoteDir, map[string]string{".git": "gitdir: r", "new/.gIt/config": "1", "hfs/.g\u200cit": "gitdir: r", "a": "2"})
	test.That(t, os.Mkdir(filepath.Join(st.remoteDir, "link"), 0o700), test.ShouldBeNil)
	test.That(t, os.Symlink("../r", filepath.Join(st.remoteDir, "link", ".git")), test.ShouldBeNil)
	writeFiles(t, st.remoteDir, map[string]string{"new/last": "1"})

	want := map[string]string{".git": "gitdir: a", "sub/.git": "gitdir: b", "a": "2", "new/last": "1"}
	refused := []string{".git", "sub/.git", "new/.gIt", "hfs/.g\u200cit", "link/.git"}

	test.That(t, waitFor(t, func() bool {
		return maps.Equal(readFiles(t, st.localDir), want) && len(st.syncWarnings(t, false)) == len(refused)
	}), test.ShouldBeNil)

	for _, name := range refused {
		test.That(t, st.syncWarnings(t, false), test.ShouldContain, PrintableLine(name+" is "+projectFileProblem))
	}

	_, err := os.Lstat(filepath.Join(st.localDir, "link", ".git"))
	test.That(t, os.IsNotExist(err), test.ShouldBeTrue)

	// A local change is sent.
	writeFiles(t, st.localDir, map[string]string{".git": "gitdir: c"})
	test.That(t, waitFor(t, func() bool { return readFiles(t, st.remoteDir)[".git"] == "gitdir: c" }), test.ShouldBeNil)
}

// A remote disk that is gone can show other files in its place. The local files that go then are kept.
func TestEmptiedDirectoryWithProjectFile(t *testing.T) {
	st := newSyncTest(t, map[string]string{".gitignore": "log\n", "graft.yaml": "1", "a": "1", "b/c": "1"})

	writeFiles(t, st.remoteDir, map[string]string{"log": "1"})

	for _, name := range []string{".gitignore", "graft.yaml", "a", "b"} {
		test.That(t, os.RemoveAll(filepath.Join(st.remoteDir, name)), test.ShouldBeNil)
	}

	test.That(t, waitFor(t, func() bool {
		return maps.Equal(readFiles(t, st.localDir), map[string]string{"graft.yaml": "1"})
	}), test.ShouldBeNil)
	test.That(t, st.keptLocalFiles(t), test.ShouldResemble, map[string]string{".gitignore": "log\n", "a": "1", "b/c": "1"})
}
