//go:build linux

package watching

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/mutagen-io/mutagen/pkg/filesystem"
)

const (
	// RecursiveWatchingSupported indicates whether or not the current platform
	// supports native recursive watching.
	RecursiveWatchingSupported = true

	// watchRootPollingInterval is the interval at which the watch root is
	// checked for having been replaced.
	watchRootPollingInterval = 5 * time.Second

	// inotifyBufferSize is the size of the buffer into which events are read.
	inotifyBufferSize = 64 * 1024

	// openFlags are the flags with which directories are opened.
	openFlags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC

	// inotifyMask is the set of events for each watched directory.
	inotifyMask = unix.IN_CREATE | unix.IN_DELETE | unix.IN_MODIFY | unix.IN_ATTRIB |
		unix.IN_MOVED_FROM | unix.IN_MOVED_TO | unix.IN_MOVE_SELF
)

// errWatchRootReplaced indicates that the watches are on a directory that is
// not the one at the watch target path.
var errWatchRootReplaced = errors.New("watch root removed or replaced")

// errWatchRootReopened indicates that directories that weren't accessible may
// be now.
var errWatchRootReopened = errors.New("watch root permissions changed")

// LinuxRecursiveWatcher implements RecursiveWatcher using inotify, with one
// watch for each directory.
type LinuxRecursiveWatcher struct {
	// target is the path of the watch root.
	target string
	// rootInfo identifies the directory that was at target at the start.
	rootInfo os.FileInfo
	// descriptor is the inotify file descriptor. It is owned by file.
	descriptor int
	// file is used to read from the inotify file descriptor.
	file *os.File
	// paths maps watch descriptors to target-relative paths. The kernel has one
	// watch for each directory, so one that is mounted at two places has two.
	paths map[int32][]string
	// inaccessible contains the target-relative paths of directories that aren't
	// watched because of permissions, and of all directories above them, any of
	// which can be the one whose permissions don't allow it.
	inaccessible map[string]bool
	// events is the event delivery channel.
	events chan string
	// errors is the error delivery channel.
	errors chan error
	// cancel is the run loop cancellation function.
	cancel context.CancelFunc
	// done is the run loop completion signaling mechanism.
	done sync.WaitGroup
}

// NewRecursiveWatcher creates a new inotify-based recursive watcher using the
// specified target path. The error is ErrWatchLimitReached if inotify has no
// room for all directories.
func NewRecursiveWatcher(target string) (RecursiveWatcher, error) {
	// Identify the watch root before watching it, so that a replacement in
	// between is noticed.
	rootInfo, err := os.Stat(target)
	if err != nil {
		return nil, fmt.Errorf("unable to query watch root metadata: %w", err)
	}

	// Create the inotify instance. It has to be non-blocking for deadlines to
	// work on the file.
	descriptor, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	if errors.Is(err, unix.EMFILE) {
		return nil, fmt.Errorf("%w (fs.inotify.max_user_instances or open files)", ErrWatchLimitReached)
	} else if err != nil {
		return nil, fmt.Errorf("unable to initialize inotify: %w", err)
	}

	// Create the watcher.
	ctx, cancel := context.WithCancel(context.Background())
	watcher := &LinuxRecursiveWatcher{
		target:       target,
		rootInfo:     rootInfo,
		descriptor:   descriptor,
		file:         os.NewFile(uintptr(descriptor), "inotify"),
		paths:        make(map[int32][]string),
		inaccessible: make(map[string]bool),
		events:       make(chan string),
		errors:       make(chan error, 1),
		cancel:       cancel,
	}

	// Watch everything that exists.
	if err := watcher.watchTree("", watcher.addPath, func(string) error { return nil }); err != nil {
		cancel()
		watcher.file.Close()
		return nil, err
	}

	// Start the run loop.
	watcher.done.Add(1)
	go func() {
		watcher.errors <- watcher.run(ctx)
		watcher.done.Done()
	}()

	// Success.
	return watcher, nil
}

// addPath adds a path to a watch. It returns whether the path is new to it.
func (w *LinuxRecursiveWatcher) addPath(watch int32, path string) bool {
	if slices.Contains(w.paths[watch], path) {
		return false
	}
	w.paths[watch] = append(w.paths[watch], path)
	return true
}

// setPath makes a path the only one of a watch. It always returns true.
func (w *LinuxRecursiveWatcher) setPath(watch int32, path string) bool {
	w.paths[watch] = []string{path}
	return true
}

// watchTree watches the directory at a target-relative path and all directories
// below it. It calls record for each watch and only continues below a directory
// if that returns true. It then calls visit, so that a scan that follows sees
// everything that no event is sent for. Directories that are gone or that can't
// be read are visited, but not watched.
func (w *LinuxRecursiveWatcher) watchTree(path string, record func(int32, string) bool, visit func(string) error) error {
	directory, err := w.open(path)
	if err != nil {
		return w.visitUnwatched(path, err, visit)
	}
	defer directory.Close()
	return w.watchDirectory(directory, path, record, visit)
}

// visitUnwatched calls visit for a directory that could not be opened, if the
// error means that it is gone or can't be read. It returns other errors.
func (w *LinuxRecursiveWatcher) visitUnwatched(path string, err error, visit func(string) error) error {
	if !isUnwatchable(err) {
		return fmt.Errorf("unable to open directory: %w", err)
	}
	if errors.Is(err, unix.EACCES) {
		for closed := path; closed != ""; closed = closed[:max(strings.LastIndexByte(closed, '/'), 0)] {
			w.inaccessible[closed] = true
		}
	}
	return visit(path)
}

// open opens the directory at a target-relative path. It goes there one step at
// a time, because a directory on the way can have been replaced by a symbolic
// link to another one, and because the whole path can be too long for the
// kernel.
func (w *LinuxRecursiveWatcher) open(path string) (*os.File, error) {
	var directory *os.File
	descriptor, err := unix.Open(w.target+"/", openFlags, 0)
	if err == nil {
		directory, err = newDirectory(descriptor)
	}
	if err != nil {
		// Don't wrap the error, because the watcher has to fail. No event tells
		// when a directory above the root can be entered again.
		return nil, fmt.Errorf("watch root: %v", err)
	} else if path == "" {
		return directory, nil
	}

	// One step is enough if the kernel can refuse links on the whole way. Linux
	// has that since 5.6.
	how := &unix.OpenHow{Flags: openFlags, Resolve: unix.RESOLVE_NO_SYMLINKS}
	if descriptor, err := unix.Openat2(int(directory.Fd()), path, how); err == nil {
		directory.Close()
		return newDirectory(descriptor)
	}
	for _, name := range strings.Split(path, "/") {
		next, err := openIn(directory, name)
		directory.Close()
		if err != nil {
			return nil, err
		}
		directory = next
	}
	return directory, nil
}

// openIn opens a directory in another one, unless it is a symbolic link.
func openIn(directory *os.File, name string) (*os.File, error) {
	descriptor, err := unix.Openat(int(directory.Fd()), name, openFlags|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	return newDirectory(descriptor)
}

// newDirectory wraps the descriptor of a directory. The name of the file is a
// path at which the kernel finds the directory wherever it is. It fails if the
// entries of the directory can't be accessed, which opening it doesn't check.
func newDirectory(descriptor int) (*os.File, error) {
	if err := unix.Fstatat(descriptor, ".", new(unix.Stat_t), 0); err != nil {
		unix.Close(descriptor)
		return nil, err
	}
	return os.NewFile(uintptr(descriptor), "/proc/self/fd/"+strconv.Itoa(descriptor)), nil
}

// watchDirectory does what watchTree does for a directory that is open.
func (w *LinuxRecursiveWatcher) watchDirectory(
	directory *os.File, path string, record func(int32, string) bool, visit func(string) error,
) error {
	// Scans fail at such a directory, so they need no events from below it.
	if len(path) > filesystem.MaximumPathLength {
		return visit(path)
	}

	watch, err := unix.InotifyAddWatch(w.descriptor, directory.Name(), inotifyMask)
	if errors.Is(err, unix.ENOSPC) {
		return fmt.Errorf("%w (fs.inotify.max_user_watches)", ErrWatchLimitReached)
	} else if err != nil {
		// Don't wrap the error. If /proc isn't mounted, then it says that the
		// path doesn't exist, which callers would take for a missing target.
		return fmt.Errorf("unable to watch directory: %v", err)
	}
	if !record(int32(watch), path) {
		return nil
	}
	if err := visit(path); err != nil {
		return err
	}

	// Watch the subdirectories. A directory that was removed since it was
	// opened can't be read.
	entries, err := directory.ReadDir(-1)
	if err != nil && !isUnwatchable(err) {
		return fmt.Errorf("unable to read directory: %w", err)
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		subpath := joinRelative(path, entry.Name())
		subdirectory, err := openIn(directory, entry.Name())
		if err != nil {
			err = w.visitUnwatched(subpath, err, visit)
		} else {
			err = w.watchDirectory(subdirectory, subpath, record, visit)
			subdirectory.Close()
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// isUnwatchable returns whether an error from opening a directory means that it
// is gone or can't be read.
func isUnwatchable(err error) bool {
	return errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) ||
		errors.Is(err, unix.ELOOP) || errors.Is(err, unix.EACCES)
}

// joinRelative joins a target-relative directory path and a name in it.
func joinRelative(directory, name string) string {
	if directory == "" {
		return name
	}
	return directory + "/" + name
}

// run forwards events until cancellation or until events may be missing.
func (w *LinuxRecursiveWatcher) run(ctx context.Context) error {
	send := func(path string) error {
		select {
		case w.events <- path:
			return nil
		case <-ctx.Done():
			return ErrWatchTerminated
		}
	}

	buffer := make([]byte, inotifyBufferSize)
	w.file.SetReadDeadline(time.Now().Add(watchRootPollingInterval))
	for {
		// Terminate cancels the context before it moves the deadline, so either
		// this check or the read notices it.
		if ctx.Err() != nil {
			return ErrWatchTerminated
		}

		// Read events. Whenever the deadline expires, check the identity of the
		// root, because inotify reports neither that a parent directory was
		// replaced, nor that the root was removed while a process still uses it.
		count, err := w.file.Read(buffer)
		if errors.Is(err, os.ErrDeadlineExceeded) {
			if info, err := os.Stat(w.target); err != nil || !os.SameFile(info, w.rootInfo) {
				return errWatchRootReplaced
			}
			w.file.SetReadDeadline(time.Now().Add(watchRootPollingInterval))
			continue
		} else if err != nil {
			return fmt.Errorf("unable to read events: %w", err)
		}

		// Process the events. Each is a struct inotify_event, whose fields are
		// the watch descriptor, the mask, a cookie, and the length of the name
		// that follows, which is padded with null bytes.
		for remaining := buffer[:count]; len(remaining) > 0; {
			watch := int32(binary.NativeEndian.Uint32(remaining))
			mask := binary.NativeEndian.Uint32(remaining[4:])
			end := unix.SizeofInotifyEvent + binary.NativeEndian.Uint32(remaining[12:])
			name := string(bytes.TrimRight(remaining[unix.SizeofInotifyEvent:end], "\x00"))
			remaining = remaining[end:]
			if err := w.process(watch, mask, name, send); err != nil {
				return err
			}
		}
	}
}

// process handles a single event. It calls send with the paths to check.
func (w *LinuxRecursiveWatcher) process(watch int32, mask uint32, name string, send func(string) error) error {
	// Watch for events that would invalidate our watch.
	if mask&unix.IN_Q_OVERFLOW != 0 {
		return ErrWatchInternalOverflow
	} else if mask&unix.IN_UNMOUNT != 0 {
		return errors.New("volume unmounted under watch root")
	}

	// The kernel ignores a watch once its directory was removed. The event for
	// the path of that directory comes from the watch of its parent.
	directories := w.paths[watch]
	if mask&(unix.IN_IGNORED|unix.IN_MOVE_SELF) != 0 && slices.Contains(directories, "") {
		return errWatchRootReplaced
	} else if mask&unix.IN_IGNORED != 0 {
		delete(w.paths, watch)
		return nil
	}

	for _, directory := range directories {
		// Events for the directory itself have no name.
		if name == "" {
			// The permissions of the root can have kept any directory from being
			// watched.
			if directory == "" && mask&unix.IN_ATTRIB != 0 && len(w.inaccessible) > 0 {
				return errWatchRootReopened
			}
			if err := send(directory); err != nil {
				return err
			}
			continue
		}
		path := joinRelative(directory, name)

		// Follow changes to the directory tree. When a directory was moved
		// away, whatever takes its place has an event of its own, also after an
		// exchange. A change of permissions only matters if they were in the way.
		var err error
		if mask&unix.IN_ISDIR == 0 || mask&(unix.IN_DELETE|unix.IN_MOVED_FROM) != 0 ||
			mask&unix.IN_ATTRIB != 0 && !w.inaccessible[path] {
			err = send(path)
		} else if mask&(unix.IN_MOVED_TO|unix.IN_ATTRIB) != 0 {
			delete(w.inaccessible, path)
			err = w.watchTree(path, w.setPath, send)
		} else {
			err = w.watchTree(path, w.addPath, send)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Events implements RecursiveWatcher.Events.
func (w *LinuxRecursiveWatcher) Events() <-chan string {
	return w.events
}

// Errors implements RecursiveWatcher.Errors.
func (w *LinuxRecursiveWatcher) Errors() <-chan error {
	return w.errors
}

// Terminate implements RecursiveWatcher.Terminate.
func (w *LinuxRecursiveWatcher) Terminate() error {
	// Signal termination, interrupt a read, and wait for the run loop to exit.
	w.cancel()
	w.file.SetReadDeadline(time.Now())
	w.done.Wait()

	// Close the inotify instance, which removes the watches.
	return w.file.Close()
}
