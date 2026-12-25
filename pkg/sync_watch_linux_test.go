package graft

import (
	"bytes"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/mutagen-io/mutagen/pkg/filesystem"
	"github.com/mutagen-io/mutagen/pkg/filesystem/watching"
	"github.com/mutagen-io/mutagen/pkg/logging"
	"github.com/mutagen-io/mutagen/pkg/selection"
	"github.com/mutagen-io/mutagen/pkg/synchronization"
	urlpkg "github.com/mutagen-io/mutagen/pkg/url"
	"go.viam.com/test"
	"golang.org/x/sys/unix"

	"github.com/edaniels/graft/errors"
)

// waitForWatchers waits until both sides watch their directory. The watches of this process are in its table of open files.
func waitForWatchers(t *testing.T) {
	t.Helper()

	test.That(t, waitFor(t, func() bool {
		infos, err := filepath.Glob("/proc/self/fdinfo/*")
		test.That(t, err, test.ShouldBeNil)

		watchers := 0

		for _, info := range infos {
			if content, err := os.ReadFile(info); err == nil && strings.Contains(string(content), "inotify wd:") {
				watchers++
			}
		}

		return watchers == 2
	}), test.ShouldBeNil)
}

// TestSyncAfterDirectoryIsReplaced replaces a synced directory, or its parent, with a copy while connected. Edits in the
// copy must still arrive. Both daemons run in this process, so a crash of either ends the test.
func TestSyncAfterDirectoryIsReplaced(t *testing.T) {
	files := map[string]string{"a": "1", "b/c": "1"}

	for _, tc := range []struct {
		name            string
		local           bool
		replaced, inner string // the replaced directory, relative to the synced one, and the way back
	}{
		{name: "remote", replaced: ".", inner: "."},
		{name: "local", local: true, replaced: ".", inner: "."},
		{name: "parent of remote", replaced: "..", inner: "synced"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := newSyncTest(t, files)
			waitForWatchers(t)

			dir := st.remoteDir
			if tc.local {
				dir = st.localDir
			}

			copied := t.TempDir()
			writeFiles(t, filepath.Join(copied, tc.inner), files)

			// The exchange is atomic, so the sync never sees that the directory is missing, which would halt it.
			test.That(t, unix.Renameat2(unix.AT_FDCWD, copied, unix.AT_FDCWD, filepath.Join(dir, tc.replaced), unix.RENAME_EXCHANGE),
				test.ShouldBeNil)

			for _, content := range []string{"2", "3"} {
				edited := map[string]string{"a": content, "b/c": content, "new/" + content: content}
				writeFiles(t, dir, edited)

				for _, side := range []string{st.localDir, st.remoteDir} {
					test.That(t, waitFor(t, func() bool {
						got := readFiles(t, side)

						return got["a"] == content && got["b/c"] == content && got["new/"+content] == content
					}), test.ShouldBeNil)
				}
			}
		})
	}
}

// TestSyncChangesWithoutWrites swaps two directories with equal subdirectories, and makes a file executable.
func TestSyncChangesWithoutWrites(t *testing.T) {
	st := newSyncTest(t, map[string]string{"a/sub/f": "a", "b/sub/f": "b"})

	test.That(t, unix.Renameat2(unix.AT_FDCWD, filepath.Join(st.remoteDir, "a"), unix.AT_FDCWD, filepath.Join(st.remoteDir, "b"),
		unix.RENAME_EXCHANGE), test.ShouldBeNil)
	st.waitForFiles(t, map[string]string{"a/sub/f": "b", "b/sub/f": "a"})

	test.That(t, os.Chmod(filepath.Join(st.remoteDir, "b/sub/f"), 0o700), test.ShouldBeNil)
	test.That(t, waitFor(t, func() bool {
		info, err := os.Stat(filepath.Join(st.localDir, "b/sub/f"))

		return err == nil && info.Mode()&0o100 != 0
	}), test.ShouldBeNil)
}

// TestSyncBelowSymlink has both synced directories below a symbolic link to a directory.
func TestSyncBelowSymlink(t *testing.T) {
	link := filepath.Join(t.TempDir(), "l")
	test.That(t, os.Symlink(t.TempDir(), link), test.ShouldBeNil)
	t.Setenv("TMPDIR", link)

	// Only a test that has made no temporary directory yet makes them below the link.
	t.Run("sync", func(t *testing.T) {
		st := newSyncTest(t, map[string]string{"a": "1", "b/c": "1"})
		test.That(t, st.remoteDir, test.ShouldStartWith, link)

		for _, content := range []string{"2", "3"} {
			files := map[string]string{"a": content, "b/c": content}
			writeFiles(t, st.remoteDir, files)
			st.waitForFiles(t, files)
		}
	})
}

// TestWatcherKeepsEventsWhileNobodyReads edits many files before it reads the first event, as happens during a scan. The
// watch is on a symbolic link, which must not show in the paths.
func TestWatcherKeepsEventsWhileNobodyReads(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "l")
	test.That(t, os.Symlink(t.TempDir(), dir), test.ShouldBeNil)

	unseen := map[string]string{}

	for i := range 500 {
		unseen[fmt.Sprintf("%d/%d", i%5, i)] = "1"
	}

	writeFiles(t, dir, unseen)

	watcher, err := watching.NewRecursiveWatcher(dir)
	test.That(t, err, test.ShouldBeNil)

	defer func() { test.That(t, watcher.Terminate(), test.ShouldBeNil) }()

	writeFiles(t, dir, unseen)

	for len(unseen) > 0 {
		delete(unseen, <-watcher.Events())
	}
}

// TestWatcherStartsAfterFailure watches a path that is a file, which fails, and then the directory that replaces it.
func TestWatcherStartsAfterFailure(t *testing.T) {
	target := filepath.Join(t.TempDir(), "synced")
	test.That(t, os.WriteFile(target, nil, 0o600), test.ShouldBeNil)

	_, err := watching.NewRecursiveWatcher(target)
	test.That(t, err, test.ShouldNotBeNil)

	test.That(t, os.Remove(target), test.ShouldBeNil)
	test.That(t, os.Mkdir(target, 0o700), test.ShouldBeNil)

	watcher, err := watching.NewRecursiveWatcher(target)
	test.That(t, err, test.ShouldBeNil)

	defer func() { test.That(t, watcher.Terminate(), test.ShouldBeNil) }()

	writeFiles(t, target, map[string]string{"a": "1"})
	test.That(t, <-watcher.Events(), test.ShouldEqual, "a")
}

// waitForEdit edits a file, by path below dir, until the watcher reports it.
func waitForEdit(t *testing.T, watcher watching.RecursiveWatcher, dir, path string) {
	t.Helper()

	test.That(t, waitFor(t, func() bool {
		writeFiles(t, dir, map[string]string{path: "1"})

		for {
			select {
			case event := <-watcher.Events():
				if event == path {
					return true
				}
			default:
				return false
			}
		}
	}), test.ShouldBeNil)
}

// TestWatcherSkipsUnreadableDirectory has directories before and after one that only root can enter, until that changes.
func TestWatcherSkipsUnreadableDirectory(t *testing.T) {
	for _, mode := range []os.FileMode{0, 0o400} {
		dir := t.TempDir()
		closed := filepath.Join(dir, "b")

		writeFiles(t, dir, map[string]string{"a/a/f": "1", "b/b/f": "1", "c/c/f": "1"})
		test.That(t, os.Chmod(closed, mode), test.ShouldBeNil)
		t.Cleanup(func() { test.That(t, os.Chmod(closed, 0o700), test.ShouldBeNil) })

		watcher, err := watching.NewRecursiveWatcher(dir)
		test.That(t, err, test.ShouldBeNil)

		waitForEdit(t, watcher, dir, "a/a/f")
		waitForEdit(t, watcher, dir, "c/c/f")

		test.That(t, os.Chmod(closed, 0o700), test.ShouldBeNil)
		waitForEdit(t, watcher, dir, "b/b/f")
		test.That(t, watcher.Terminate(), test.ShouldBeNil)
	}
}

// TestWatcherLooksIntoReopenedDirectory closes a directory before the watcher gets to a new one below it.
func TestWatcherLooksIntoReopenedDirectory(t *testing.T) {
	dir := t.TempDir()
	closed := filepath.Join(dir, "a")

	writeFiles(t, dir, map[string]string{"a/b/f": "1"})

	watcher, err := watching.NewRecursiveWatcher(dir)
	test.That(t, err, test.ShouldBeNil)

	defer func() { test.That(t, watcher.Terminate(), test.ShouldBeNil) }()

	// Nobody reads the first event yet, so the watcher handles the others only after the directory is closed.
	writeFiles(t, dir, map[string]string{"first": "1"})
	writeFiles(t, dir, map[string]string{"a/b/new/f": "1"})
	test.That(t, os.Chmod(closed, 0), test.ShouldBeNil)

	for event := ""; event != "a/b/new"; {
		event = <-watcher.Events()
	}

	test.That(t, os.Chmod(closed, 0o700), test.ShouldBeNil)
	waitForEdit(t, watcher, dir, "a/b/new/f")
}

// TestWatcherFailsIfRootIsClosed closes the watched directory, or its parent, before the watcher gets to a new one below it.
// The watcher can not tell when the parent is open again, so it must fail, for its caller to watch and scan again.
func TestWatcherFailsIfRootIsClosed(t *testing.T) {
	for _, closed := range []string{".", ".."} {
		dir := filepath.Join(t.TempDir(), "synced")
		writeFiles(t, dir, map[string]string{"a/f": "1"})

		watcher, err := watching.NewRecursiveWatcher(dir)
		test.That(t, err, test.ShouldBeNil)

		// Nobody reads the first event yet, so the watcher handles the others only after the directory is closed.
		writeFiles(t, dir, map[string]string{"first": "1"})
		writeFiles(t, dir, map[string]string{"a/new/f": "1"})

		closed = filepath.Join(dir, closed)
		test.That(t, os.Chmod(closed, 0), test.ShouldBeNil)
		t.Cleanup(func() { test.That(t, os.Chmod(closed, 0o700), test.ShouldBeNil) })

		test.That(t, waitForWatcherError(t, watcher), test.ShouldNotBeNil)
		test.That(t, watcher.Terminate(), test.ShouldBeNil)
	}
}

// TestWatcherFailsIfRootChangesAroundUnwatched changes the permissions of the watched directory while one in it is not
// watched. They can be the reason for that, so the watcher must fail, for its caller to watch and scan again.
func TestWatcherFailsIfRootChangesAroundUnwatched(t *testing.T) {
	dir := t.TempDir()
	closed := filepath.Join(dir, "closed")

	test.That(t, os.Mkdir(closed, 0), test.ShouldBeNil)
	t.Cleanup(func() { test.That(t, os.Chmod(closed, 0o700), test.ShouldBeNil) })

	watcher, err := watching.NewRecursiveWatcher(dir)
	test.That(t, err, test.ShouldBeNil)

	test.That(t, os.Chmod(dir, 0o750), test.ShouldBeNil)
	test.That(t, waitForWatcherError(t, watcher), test.ShouldNotBeNil)
	test.That(t, watcher.Terminate(), test.ShouldBeNil)
}

// waitForWatcherError reads events until the watcher fails, and returns the error.
func waitForWatcherError(t *testing.T, watcher watching.RecursiveWatcher) error {
	t.Helper()

	for {
		select {
		case <-watcher.Events():
		case err := <-watcher.Errors():
			return err
		}
	}
}

// TestWatcherFollowsMovedDirectory moves a directory away, adds a subdirectory there, and moves it back.
func TestWatcherFollowsMovedDirectory(t *testing.T) {
	dir, away := t.TempDir(), filepath.Join(t.TempDir(), "away")
	writeFiles(t, dir, map[string]string{"a/f": "1"})

	watcher, err := watching.NewRecursiveWatcher(dir)
	test.That(t, err, test.ShouldBeNil)

	defer func() { test.That(t, watcher.Terminate(), test.ShouldBeNil) }()

	test.That(t, os.Rename(filepath.Join(dir, "a"), away), test.ShouldBeNil)
	writeFiles(t, away, map[string]string{"new/f": "1"})
	waitForEdit(t, watcher, dir, "f") // comes after everything about the move
	test.That(t, os.Rename(away, filepath.Join(dir, "a")), test.ShouldBeNil)

	// Without an event for the subdirectory, a scan would not look into it.
	for event := ""; event != "a/new"; {
		event = <-watcher.Events()
	}

	waitForEdit(t, watcher, dir, "a/new/f")
}

// TestWatcherDoesNotFollowLinks replaces a directory with a link to another one before the watcher has read the events.
func TestWatcherDoesNotFollowLinks(t *testing.T) {
	dir := t.TempDir()
	replaced := filepath.Join(dir, "a")

	writeFiles(t, dir, map[string]string{"d/x/f": "1", "a/f": "1"})

	watcher, err := watching.NewRecursiveWatcher(dir)
	test.That(t, err, test.ShouldBeNil)

	defer func() { test.That(t, watcher.Terminate(), test.ShouldBeNil) }()

	// Nobody reads the first event yet, so the watcher handles the others only after the link is there.
	writeFiles(t, dir, map[string]string{"first": "1"})
	writeFiles(t, dir, map[string]string{"a/x/f": "1"})
	test.That(t, os.RemoveAll(replaced), test.ShouldBeNil)
	test.That(t, os.Symlink("d", replaced), test.ShouldBeNil)

	waitForEdit(t, watcher, dir, "linked")
	writeFiles(t, dir, map[string]string{"d/x/f": "2"})
	writeFiles(t, dir, map[string]string{"last": "1"})

	reported := map[string]bool{}
	for !reported["last"] {
		reported[<-watcher.Events()] = true
	}

	test.That(t, reported["d/x/f"], test.ShouldBeTrue)
	test.That(t, reported["a/x/f"], test.ShouldBeFalse)
}

// makeLongPath makes nested directories in dir until their path below it has more than length bytes. It returns the last one
// and its path, with a slash at the end.
func makeLongPath(t *testing.T, dir string, length int) (*os.Root, string) {
	t.Helper()

	path := ""

	deepest, err := os.OpenRoot(dir)
	test.That(t, err, test.ShouldBeNil)

	for name := strings.Repeat("d", 20); len(path) <= length; path += name + "/" {
		test.That(t, deepest.Mkdir(name, 0o700), test.ShouldBeNil)

		parent := deepest
		deepest, err = parent.OpenRoot(name)
		test.That(t, err, test.ShouldBeNil)
		test.That(t, parent.Close(), test.ShouldBeNil)
	}

	t.Cleanup(func() { deepest.Close() })

	return deepest, path
}

// TestSyncStopsAtTooLongPath renames a directory so that the path of one below it gets too long. The other side must keep its
// files, and the sync must go on once the path is shorter.
func TestSyncStopsAtTooLongPath(t *testing.T) {
	for name, isLocal := range map[string]bool{"local side": true, "remote side": false} {
		t.Run(name, func(t *testing.T) {
			st := newSyncTest(t, map[string]string{"a": "1"})
			dir, other := st.localDir, st.remoteDir

			if !isLocal {
				dir, other = other, dir
			}

			deepest, path := makeLongPath(t, dir, filesystem.MaximumPathLength-100)
			test.That(t, deepest.WriteFile("f", []byte("1"), 0o600), test.ShouldBeNil)

			top, below, _ := strings.Cut(path, "/")

			otherRoot, err := os.OpenRoot(other)
			test.That(t, err, test.ShouldBeNil)

			defer otherRoot.Close()

			waitForDeepFile := func(top string) {
				test.That(t, waitFor(t, func() bool {
					content, err := otherRoot.ReadFile(top + "/" + below + "f")

					return err == nil && string(content) == "1"
				}), test.ShouldBeNil)
			}
			waitForDeepFile(top)

			longer, shorter := strings.Repeat("e", unix.NAME_MAX), "s"
			test.That(t, os.Rename(filepath.Join(dir, top), filepath.Join(dir, longer)), test.ShouldBeNil)
			test.That(t, waitFor(t, func() bool {
				_, states, err := st.srv.synchronizationManager.List(t.Context(), &selection.Selection{All: true}, 0)
				test.That(t, err, test.ShouldBeNil)

				return states[0].GetStatus() == synchronization.Status_WaitingForRescan &&
					strings.Contains(states[0].GetLastError(), "longer than 4096 bytes, shorten or remove it: eee")
			}), test.ShouldBeNil)

			waitForDeepFile(top)
			writeFiles(t, other, map[string]string{"a": "2"})

			test.That(t, os.Rename(filepath.Join(dir, longer), filepath.Join(dir, shorter)), test.ShouldBeNil)
			waitForDeepFile(shorter)
			test.That(t, waitFor(t, func() bool { return readFiles(t, dir)["a"] == "2" }), test.ShouldBeNil)
		})
	}
}

// TestWatcherLeavesOutTooLongPaths edits a file in a directory with a too long path, and then another one.
func TestWatcherLeavesOutTooLongPaths(t *testing.T) {
	dir := t.TempDir()
	deepest, _ := makeLongPath(t, dir, filesystem.MaximumPathLength)

	watcher, err := watching.NewRecursiveWatcher(dir)
	test.That(t, err, test.ShouldBeNil)

	defer func() { test.That(t, watcher.Terminate(), test.ShouldBeNil) }()

	test.That(t, deepest.WriteFile("f", nil, 0o600), test.ShouldBeNil)
	writeFiles(t, dir, map[string]string{"a": "1"})
	test.That(t, <-watcher.Events(), test.ShouldEqual, "a")
}

// TestWatcherReachesLongPaths has a directory whose whole path is longer than the kernel accepts in one piece.
func TestWatcherReachesLongPaths(t *testing.T) {
	dir := t.TempDir()
	deepest, path := makeLongPath(t, dir, unix.PathMax-len(dir))

	watcher, err := watching.NewRecursiveWatcher(dir)
	test.That(t, err, test.ShouldBeNil)

	defer func() { test.That(t, watcher.Terminate(), test.ShouldBeNil) }()

	test.That(t, deepest.Mkdir("new", 0o700), test.ShouldBeNil)
	test.That(t, <-watcher.Events(), test.ShouldEqual, path+"new")
	test.That(t, deepest.WriteFile("new/f", nil, 0o600), test.ShouldBeNil)
	test.That(t, <-watcher.Events(), test.ShouldEqual, path+"new/f")
}

const namespaceEnv = "GRAFT_TEST_NAMESPACE"

// inNamespace returns whether the test runs in a user namespace, in which it can mount and set limits. If not, it runs the
// test again in one.
func inNamespace(t *testing.T) bool {
	t.Helper()

	if os.Getenv(namespaceEnv) != "" {
		return true
	}

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.v", "-test.run=^"+t.Name()+"$") //nolint:gosec // this test binary

	cmd.Env = append(os.Environ(), namespaceEnv+"=1")
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
		UidMappings: []syscall.SysProcIDMap{{HostID: os.Getuid(), Size: 1}},
		GidMappings: []syscall.SysProcIDMap{{HostID: os.Getgid(), Size: 1}},
	}

	out, err := cmd.CombinedOutput()
	if errors.Is(err, fs.ErrPermission) || strings.Contains(string(out), namespaceEnv+" is not enough") {
		t.Skip("this host does not let a test do this in a user namespace")
	}

	test.That(t, string(out), test.ShouldContainSubstring, "--- PASS")
	test.That(t, err, test.ShouldBeNil)

	return false
}

// skipIfDenied skips the test if the namespace does not allow what gave the error.
func skipIfDenied(t *testing.T, err error) {
	t.Helper()

	if err != nil {
		t.Skip(namespaceEnv, "is not enough:", err)
	}
}

// TestWatcherReportsWatchLimit has more directories than the limit allows watches.
func TestWatcherReportsWatchLimit(t *testing.T) {
	if !inNamespace(t) {
		return
	}

	skipIfDenied(t, os.WriteFile("/proc/sys/user/max_inotify_watches", []byte("10"), 0))

	dir := t.TempDir()

	watcher, err := watching.NewRecursiveWatcher(dir)
	test.That(t, err, test.ShouldBeNil)

	for i := range 20 {
		test.That(t, os.Mkdir(filepath.Join(dir, strconv.Itoa(i)), 0o700), test.ShouldBeNil)
	}

	test.That(t, errors.Is(waitForWatcherError(t, watcher), watching.ErrWatchLimitReached), test.ShouldBeTrue)
	test.That(t, watcher.Terminate(), test.ShouldBeNil)

	_, err = watching.NewRecursiveWatcher(dir)
	test.That(t, errors.Is(err, watching.ErrWatchLimitReached), test.ShouldBeTrue)

	// The failures must have left no watches behind.
	for i := range 11 {
		test.That(t, os.Remove(filepath.Join(dir, strconv.Itoa(i))), test.ShouldBeNil)
	}

	watcher, err = watching.NewRecursiveWatcher(dir)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, watcher.Terminate(), test.ShouldBeNil)
}

// TestSyncEndpointWithoutWatches has more directories than the limit allows watches. Edits must still be found, at the polling
// interval, and the log must say so once.
func TestSyncEndpointWithoutWatches(t *testing.T) {
	if !inNamespace(t) {
		return
	}

	skipIfDenied(t, os.WriteFile("/proc/sys/user/max_inotify_watches", []byte("1"), 0))
	t.Setenv("MUTAGEN_DATA_DIRECTORY", t.TempDir())

	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"f": "", "d/f": ""})

	var log bytes.Buffer

	endpoint, err := (&localSyncProtocolHandler{t.TempDir()}).Connect(
		t.Context(),
		logging.NewLoggerOnSlogger(slog.New(slog.NewTextHandler(&log, nil))),
		&urlpkg.URL{Protocol: urlpkg.Protocol_Local, Path: dir},
		"",
		"session-id",
		synchronization.DefaultVersion,
		&synchronization.Configuration{WatchPollingInterval: 1},
		true,
	)
	test.That(t, err, test.ShouldBeNil)

	var last []byte

	for _, content := range []string{"1", "22", "333"} {
		writeFiles(t, dir, map[string]string{"f": content})
		test.That(t, endpoint.Poll(t.Context()), test.ShouldBeNil)

		snapshot, err, _ := endpoint.Scan(t.Context(), nil, false)
		test.That(t, err, test.ShouldBeNil)

		digest := snapshot.GetContent().GetContents()["f"].GetDigest()
		test.That(t, digest, test.ShouldNotResemble, last)
		last = digest
	}

	test.That(t, endpoint.Shutdown(), test.ShouldBeNil)
	test.That(t, strings.Count(log.String(), "for changes only every 1s"), test.ShouldEqual, 1)
}

// TestWatcherWithoutProc has no /proc. The error must not look like the one for a missing directory, which is not logged.
func TestWatcherWithoutProc(t *testing.T) {
	if !inNamespace(t) {
		return
	}

	skipIfDenied(t, unix.Mount("none", "/proc", "tmpfs", 0, ""))

	_, err := watching.NewRecursiveWatcher(t.TempDir())
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, errors.Is(err, fs.ErrNotExist), test.ShouldBeFalse)
}

// TestWatcherReportsLostEvents makes more events than the kernel keeps before it reads the first one.
func TestWatcherReportsLostEvents(t *testing.T) {
	limit, err := os.ReadFile("/proc/sys/fs/inotify/max_queued_events")
	test.That(t, err, test.ShouldBeNil)

	limitCount, err := strconv.Atoi(strings.TrimSpace(string(limit)))
	test.That(t, err, test.ShouldBeNil)

	dir := t.TempDir()

	watcher, err := watching.NewRecursiveWatcher(dir)
	test.That(t, err, test.ShouldBeNil)

	defer func() { test.That(t, watcher.Terminate(), test.ShouldBeNil) }()

	var files [2]*os.File
	for i := range files {
		files[i], err = os.Create(filepath.Join(dir, strconv.Itoa(i)))
		test.That(t, err, test.ShouldBeNil)

		defer files[i].Close()
	}

	// The kernel merges equal events in a row, so the files take turns.
	for i := range 2 * limitCount {
		_, err = files[i%2].WriteString("1")
		test.That(t, err, test.ShouldBeNil)
	}

	test.That(t, waitForWatcherError(t, watcher), test.ShouldEqual, watching.ErrWatchInternalOverflow)
}
