package graft

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/mutagen-io/mutagen/pkg/synchronization/core/ignore"
	mutagenignore "github.com/mutagen-io/mutagen/pkg/synchronization/core/ignore/mutagen"
	"go.viam.com/test"
)

// syncedFiles returns the files that the .gitignore files in dir leave.
func syncedFiles(t *testing.T, dir string) []string {
	t.Helper()

	ignorer, err := mutagenignore.NewIgnorer(parseGitignoreIn(t, dir))
	test.That(t, err, test.ShouldBeNil)

	return slices.DeleteFunc(slices.Sorted(maps.Keys(readFiles(t, dir))), func(name string) bool {
		parts := strings.Split(name, "/")
		for i := range parts {
			if status, _ := ignorer.Ignore(strings.Join(parts[:i+1], "/"), i+1 < len(parts)); status == ignore.IgnoreStatusIgnored {
				return true
			}
		}

		return filepath.Base(name) == ".gitignore"
	})
}

func TestGitignoresInSubdirectories(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{
		".gitignore": "*.log\n/out/\n",
		"env":        "", "a.log": "",

		"sub/.gitignore": "env\n/top\nx/y\n!keep.log\n", // each only counts below sub
		"sub/env":        "", "sub/deep/env": "", "sub/top": "", "sub/deep/top": "", "sub/x/y": "", "sub/deep/x/y": "",
		"sub/keep.log": "", "sub/deep/a.log": "",

		"sub/deep/.gitignore": "!env\n", // the deepest file wins
		"all/.gitignore":      "**\n!kept\n/\n",
		"all/a":               "", "all/kept": "",

		"[a]*/.gitignore": "env\n",
		"[a]*/env":        "", "ab/env": "",

		"out/.gitignore": "!*\n", // git does not look into a directory that is ignored
		"out/a":          "",
	})

	test.That(t, syncedFiles(t, dir), test.ShouldResemble, []string{
		"ab/env", "all/kept", "env", "sub/deep/env", "sub/deep/top", "sub/deep/x/y", "sub/keep.log",
	})
}

// Rules of files in ignored directories would be in the list, although they change nothing.
func TestIgnoredDirectoriesAreNotRead(t *testing.T) {
	useTestStateHome(t)

	dir := t.TempDir()
	t.Setenv("GRAFT_STATE_HOME", filepath.Join(dir, "state"))
	writeFiles(t, dir, map[string]string{
		".gitignore": "modules/\n", "modules/a/.gitignore": "x\n", ".git/.gitignore": "x\n", "state/replaced/.gitignore": "x\n",
		"linked/.gitignore": "y\n",
	})
	test.That(t, os.Symlink("modules", filepath.Join(dir, "link")), test.ShouldBeNil)
	test.That(t, parseGitignoreIn(t, dir), test.ShouldResemble, []string{"modules/", "/linked/**/y"})
}

// statusNotes returns what graft status says about the ignores.
func (st *syncTest) statusNotes() []string {
	return savedSyncNotes(st.localDir, ignoresNote, leftOutNote)
}

// Earlier versions read only the .gitignore at the top.
func TestSubdirectoryIgnoresAfterUpdate(t *testing.T) {
	st := newSyncTest(t, map[string]string{".gitignore": "*.log\n", "sub/gen": "1", "sub/more/gen": "1", "sub/init": "1"})
	writeFiles(t, st.localDir, map[string]string{"sub/.gitignore": "*\n!init\n!.gitignore\n"})
	test.That(t, waitFor(t, func() bool { return readFiles(t, st.remoteDir)["sub/.gitignore"] != "" }), test.ShouldBeNil)
	test.That(t, st.statusNotes(), test.ShouldBeEmpty)

	st.reconnect(t)
	writeFiles(t, st.localDir, map[string]string{"sub/gen": "local", "sub/init": "2"})
	writeFiles(t, st.remoteDir, map[string]string{"sub/gen": "remote"})

	// Both sides keep the file that is no longer synced, and no old rule stands against the new exception.
	remote := st.waitForRemote(t, "a")
	test.That(t, remote["sub/gen"], test.ShouldEqual, "remote")
	test.That(t, waitFor(t, func() bool { return readFiles(t, st.remoteDir)["sub/init"] == "2" }), test.ShouldBeNil)
	test.That(t, readFiles(t, st.localDir)["sub/gen"], test.ShouldEqual, "local")

	// Another rule does not lose the note, and graft sync shows it once.
	writeFiles(t, st.localDir, map[string]string{"other/.gitignore": "nothing\n"})
	st.reconnect(t)
	notes := st.statusNotes()
	test.That(t, notes, test.ShouldHaveLength, 1)
	test.That(t, notes[0], test.ShouldContainSubstring, `ignored now: 2, such as ["sub/gen" "sub/more/gen"]. `)
	test.That(t, st.syncWarnings(t, false), test.ShouldResemble, notes)
	test.That(t, st.syncWarnings(t, false), test.ShouldBeEmpty)
	st.reconnect(t)
	test.That(t, st.statusNotes(), test.ShouldBeEmpty)
}

func TestSubdirectoryIgnoresOnlyGetStricterByThemselves(t *testing.T) {
	st := newSyncTest(t, map[string]string{"sub/.gitignore": "env\n", ".gitignore": "*.log\n"})
	writeFiles(t, st.localDir, map[string]string{
		"sub/env": "mine", "sub/.gitignore": "", "other/.gitignore": "env\n", "other/env": "mine",
		".gitignore": "*.log\n!new.log\n", "new.log": "1",
	})
	st.reconnect(t)

	// The rules of the other files count.
	writeFiles(t, st.localDir, map[string]string{"other/later/env": "mine"})
	remote := st.waitForRemote(t, "a")
	test.That(t, remote, test.ShouldNotContainKey, "sub/env")
	test.That(t, remote, test.ShouldNotContainKey, "new.log")
	test.That(t, remote, test.ShouldNotContainKey, "other/later/env")
	test.That(t, st.statusNotes(), test.ShouldResemble, []string{oldIgnoresNote})
	test.That(t, st.syncWarnings(t, false), test.ShouldResemble, []string{oldIgnoresNote})

	test.That(t, st.syncWarnings(t, true), test.ShouldBeEmpty)
	test.That(t, waitFor(t, func() bool { return readFiles(t, st.remoteDir)["sub/env"] == "mine" }), test.ShouldBeNil)
	test.That(t, st.statusNotes(), test.ShouldBeEmpty)
}

func TestUnreadableIgnoresInSubdirectory(t *testing.T) {
	st := newSyncTest(t, nil)
	st.disconnect(t)
	st.endSession(t)
	test.That(t, os.Remove(syncIgnoresPath(st.localDir)), test.ShouldBeNil)

	// This is the first sync of the directory.
	writeFiles(t, st.localDir, map[string]string{"sub/env": "mine", "sub/deep/a": "1", "sub/deep/.gitignore": "!*\n", "rules": "env\n"})
	link := filepath.Join(st.localDir, "sub/.gitignore")
	test.That(t, os.Symlink("../rules", link), test.ShouldBeNil)
	st.connect(t)

	remote := st.waitForRemote(t, "a")
	test.That(t, slices.Sorted(maps.Keys(remote)), test.ShouldResemble, []string{"a", "rules"})
	test.That(t, st.statusNotes(), test.ShouldHaveLength, 1)
	test.That(t, st.statusNotes()[0], test.ShouldContainSubstring, link)
	test.That(t, st.syncWarnings(t, true), test.ShouldResemble, st.statusNotes())

	test.That(t, os.Remove(link), test.ShouldBeNil)
	writeFiles(t, st.localDir, map[string]string{"sub/.gitignore": "env\n"})
	st.reconnect(t)
	test.That(t, waitFor(t, func() bool { return readFiles(t, st.remoteDir)["sub/deep/a"] == "1" }), test.ShouldBeNil)
	test.That(t, readFiles(t, st.remoteDir), test.ShouldNotContainKey, "sub/env")
	test.That(t, st.statusNotes(), test.ShouldBeEmpty)
}

// settleIgnores returns the ignores and notes that a connect would have.
func settleIgnores(t *testing.T, dir string) ([]string, []string) {
	t.Helper()

	ignores, notes := parseGitignoreToMutagenIgnores(dir).settle(savedSyncIgnores(dir))
	test.That(t, saveSyncIgnores(dir, ignores), test.ShouldBeNil)

	return ignores, notes
}

// A file can be away at one connect, for example on another branch.
func TestIgnoresOfAFileThatIsAway(t *testing.T) {
	t.Setenv("MUTAGEN_DATA_DIRECTORY", t.TempDir())

	for _, tc := range []struct {
		away     string
		expected []string // while it is away
		notes    []string
	}{
		{"sub", []string{"*.log", "!keep.log", "/new/a*", "!/new/ab", "/sub/**/*", "!/sub/**/keep"}, nil},
		{"sub/.gitignore", []string{"*.log", "!keep.log", "/sub/**/*", "!/sub/**/keep", "/new/a*", "!/new/ab"}, []string{oldIgnoresNote}},
		{".gitignore", []string{"*.log", "!keep.log", "/sub/**/*", "!/sub/**/keep", "/new/a*", "!/new/ab"}, []string{oldIgnoresNote}},
	} {
		t.Run(tc.away, func(t *testing.T) {
			dir := t.TempDir()
			files := map[string]string{".gitignore": "*.log\n!keep.log\n", "sub/.gitignore": "*\n!keep\n"}
			writeFiles(t, dir, files)
			test.That(t, resetSyncIgnores(dir), test.ShouldBeNil)

			test.That(t, os.RemoveAll(filepath.Join(dir, tc.away)), test.ShouldBeNil)
			writeFiles(t, dir, map[string]string{"new/.gitignore": "/a*\n!/ab\n"})

			for range 2 {
				ignores, notes := settleIgnores(t, dir)
				test.That(t, ignores, test.ShouldResemble, tc.expected)
				test.That(t, notes, test.ShouldResemble, tc.notes)
			}

			// Once it is back, all is as if it had never been away.
			writeFiles(t, dir, files)

			ignores, notes := settleIgnores(t, dir)
			test.That(t, ignores, test.ShouldResemble, []string{"*.log", "!keep.log", "/new/a*", "!/new/ab", "/sub/**/*", "!/sub/**/keep"})
			test.That(t, notes, test.ShouldBeEmpty)
		})
	}
}

func TestRemovedPatterns(t *testing.T) {
	t.Setenv("MUTAGEN_DATA_DIRECTORY", t.TempDir())

	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{".gitignore": "*.pem\n!/certs/dev.pem\n!dev.pem\n/dist/\n", "sub/.gitignore": "tmp\n"})
	test.That(t, resetSyncIgnores(dir), test.ShouldBeNil)

	// No directory certs exists. The exception for it must not win over a rule that is in the file.
	writeFiles(t, dir, map[string]string{".gitignore": "*.pem\n!dev.pem\n/dist/\n"})

	ignores, notes := settleIgnores(t, dir)
	test.That(t, ignores, test.ShouldResemble, []string{"*.pem", "!dev.pem", "/dist/", "/sub/**/tmp"})
	test.That(t, notes, test.ShouldBeEmpty)

	// The same if a rule is gone too, and no directory dist exists.
	writeFiles(t, dir, map[string]string{".gitignore": "*.pem\n"})

	ignores, notes = settleIgnores(t, dir)
	test.That(t, ignores, test.ShouldResemble, []string{"!dev.pem", "/dist/", "/sub/**/tmp", "*.pem"})
	test.That(t, notes, test.ShouldResemble, []string{oldIgnoresNote})
}

func TestTooManyIgnores(t *testing.T) {
	t.Setenv("MUTAGEN_DATA_DIRECTORY", t.TempDir())

	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{".gitignore": "*.log\n!prod.log\n"})
	test.That(t, resetSyncIgnores(dir), test.ShouldBeNil)

	// A short file is long with the path of its directory in front of each line.
	deep := strings.Repeat(strings.Repeat("d", 200)+"/", 3)
	lines := func(prefix string) string {
		var file strings.Builder
		for i := range 3000 {
			fmt.Fprintf(&file, "%s%d\n", prefix, i)
		}

		return file.String()
	}
	writeFiles(t, dir, map[string]string{
		".gitignore": "*.log\n.env\n", deep + "a/.gitignore": lines("a"), deep + "b/.gitignore": lines("b"),
	})

	// The file at the top counts all the same.
	ignores, notes := settleIgnores(t, dir)
	test.That(t, ignores, test.ShouldResemble, []string{"!prod.log", "*.log", ".env"})
	test.That(t, notes, test.ShouldHaveLength, 1)
	test.That(t, resetSyncIgnores(dir), test.ShouldBeError, errTooManyIgnores)

	// Each of them alone is not too much, but as old and new rules they are.
	test.That(t, os.RemoveAll(filepath.Join(dir, deep, "b")), test.ShouldBeNil)

	ignores, notes = settleIgnores(t, dir)
	test.That(t, ignores, test.ShouldHaveLength, 3002)
	test.That(t, notes, test.ShouldBeEmpty)

	for i := range 3 {
		writeFiles(t, dir, map[string]string{
			".gitignore": fmt.Sprintf("*.log\n.env\ntop%d\n", i), deep + "a/.gitignore": lines(fmt.Sprint("c", i)),
		})

		ignores, notes = settleIgnores(t, dir)
	}

	test.That(t, len(ignores), test.ShouldBeLessThan, 9000)
	test.That(t, notes, test.ShouldHaveLength, 1)
	test.That(t, notes[0], test.ShouldContainSubstring, errTooManyIgnores.Error())
	test.That(t, ignores, test.ShouldContain, "top2")
	test.That(t, resetSyncIgnores(dir), test.ShouldBeNil)

	ignores, notes = settleIgnores(t, dir)
	test.That(t, ignores, test.ShouldHaveLength, 3003)
	test.That(t, notes, test.ShouldBeEmpty)
}

// A remote can write exceptions that take long to compare with all rules.
func TestTooManyExceptionsAreRefused(t *testing.T) {
	rules, exceptions := make([]string, 30_000), make([]string, 30_000)
	for i := range rules {
		rules[i], exceptions[i] = fmt.Sprint("r", i), fmt.Sprint("!e", i)
	}

	patterns := slices.Concat(rules, exceptions)
	test.That(t, ignoresLess(patterns, rules), test.ShouldBeTrue)
	test.That(t, ignoresLess(patterns, patterns), test.ShouldBeFalse)

	merged := mergeIgnores(patterns, slices.Concat(exceptions, rules, []string{"new"}))
	test.That(t, merged, test.ShouldHaveLength, 60_001)
	test.That(t, merged[60_000], test.ShouldEqual, "new")
	test.That(t, mergeIgnores(rules, patterns), test.ShouldNotContain, "!e29999")
}

// Graft tries again each second, so that must not read a large directory.
func TestIgnoresAreNotReadForASyncThatFails(t *testing.T) {
	st := newSyncTest(t, nil)
	st.disconnect(t)
	test.That(t, os.RemoveAll(st.remoteDir), test.ShouldBeNil)
	test.That(t, os.WriteFile(st.remoteDir, nil, 0o600), test.ShouldBeNil)
	writeFiles(t, st.localDir, map[string]string{".gitignore": "a\n"})
	st.connect(t)
	test.That(t, st.sync(t, false), test.ShouldNotBeNil)
	test.That(t, savedSyncIgnores(st.localDir), test.ShouldBeEmpty)
}
