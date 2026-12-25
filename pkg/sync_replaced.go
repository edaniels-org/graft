package graft

import (
	"bytes"
	"context"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/mutagen-io/mutagen/pkg/logging"
	"github.com/mutagen-io/mutagen/pkg/selection"
	"github.com/mutagen-io/mutagen/pkg/synchronization"
	"github.com/mutagen-io/mutagen/pkg/synchronization/core"
	"github.com/mutagen-io/mutagen/pkg/synchronization/endpoint/local"
	"github.com/mutagen-io/mutagen/pkg/synchronization/rsync"
	urlpkg "github.com/mutagen-io/mutagen/pkg/url"

	"github.com/edaniels/graft/errors"
)

const (
	// replacedFilesDays is how many days files that a sync replaced or deleted are kept.
	replacedFilesDays = 7
	// replacedFilesTimeFormat is the start of the name of a folder with such files.
	replacedFilesTimeFormat = "20060102-150405"
	// firstCycleTimeout is how long graft sync waits for the first cycle, to tell which files it replaced.
	firstCycleTimeout = 3 * time.Second
	// minKeepRetryInterval is how long a sync waits at least before it tries again to keep files that it could not keep.
	minKeepRetryInterval = 5 * time.Second
	// keepRetryFactor is how many times longer it waits than the copy took, since a large file can fail each time.
	keepRetryFactor = 10
	// maxNotSyncedWarnings is how many files that are left out graft sync names.
	maxNotSyncedWarnings = 5
	// notSyncedProblem is the start of the problem of a change that graft leaves out.
	notSyncedProblem = "not synced"
	// notKeptProblem is the start of the problem of a change that is not made for a file that can not be kept.
	notKeptProblem = notSyncedProblem + ", because the version that it replaces can not be kept"
)

// replacedFilesFolderPattern matches the names of the folders that keepingSyncEndpoint makes. A copy that is not
// complete ends in .part.
var replacedFilesFolderPattern = regexp.MustCompile(`^\d{8}-\d{6}-\d+(\.part)?$`)

// replacedLocalFiles returns where files of the local directory root are in a folder with replaced files.
func replacedLocalFiles(root string) string {
	return filepath.Join("local", root)
}

// replacedRemoteFiles does the same for a remote directory. Its path comes from the remote, so .. must not lead out.
func replacedRemoteFiles(connName, root string) string {
	return filepath.Join("remote-"+url.PathEscape(connName), filepath.Join("/", root))
}

// keepingSyncEndpoint is one side of a sync session. Before the sync replaces or deletes a file there, it copies the file
// to a folder on the local machine if the other side may never have had it, or may have lost it.
//
// On the remote side these are the files that differ from what both sides last had in common. The local version wins over
// them. On the local side these are all files that the first cycle after a connect replaces or deletes. Mutagen takes what
// the remote has then for newer, but it can also be an old copy or another machine. On both sides these are also all files
// if none is left, since the other side can be a disk that is not mounted any more.
type keepingSyncEndpoint struct {
	synchronization.Endpoint

	// Files are kept in folder/<time>/subfolder/<path>.
	folder, subfolder string
	newHash           func() hash.Hash
	isLocal           bool
	// isReplica is set for a .git replica, whose remote side is read-only while graft is connected.
	isReplica bool

	ancestor *core.Entry // of the last scan
	// settled is set once a cycle has made all its changes, and unfinished while the last one has not.
	settled, unfinished bool
	// isEmptied is set while the changes delete all that both sides had in common.
	isEmptied bool
	// kept has what was kept since the connect, so that a change that fails in each cycle is kept once.
	kept map[string]bool
	// notKept has the reasons why files could not be kept. They are tried again after retryAt.
	notKept map[string]error
	retryAt time.Time
	// owed has the paths that were ever in notKept and are not kept yet. They are kept whatever else changes.
	owed map[string]bool
}

// Scan remembers what both sides had in common, which decides the changes that follow.
//
//nolint:revive // mutagen's Endpoint interface puts error before the retry flag
func (e *keepingSyncEndpoint) Scan(ctx context.Context, ancestor *core.Entry, full bool) (*core.Snapshot, error, bool) {
	e.ancestor = ancestor

	if time.Now().After(e.retryAt) {
		clear(e.notKept)
	}

	snapshot, err, tryAgain := e.Endpoint.Scan(ctx, ancestor, full)

	return snapshot, errors.Wrap(err), tryAgain
}

// Poll is called between cycles, but not before one that repeats a failed scan. It ends early, which starts a cycle, if a
// file has to be tried again.
func (e *keepingSyncEndpoint) Poll(ctx context.Context) error {
	e.settled = e.settled || !e.unfinished

	if len(e.notKept) > 0 {
		var cancel context.CancelFunc

		ctx, cancel = context.WithDeadline(ctx, e.retryAt)
		defer cancel()
	}

	return errors.Wrap(e.Endpoint.Poll(ctx))
}

// Transition leaves a change out, and reports it as a problem, if it can not keep a file for it.
func (e *keepingSyncEndpoint) Transition(
	ctx context.Context, transitions []*core.Change,
) ([]*core.Entry, []*core.Problem, bool, error) {
	files, filesOf := map[string]*core.Entry{}, make([]map[string]*core.Entry, len(transitions))
	results := make([]*core.Entry, len(transitions))

	e.isEmptied = len(transitions) == len(e.ancestor.GetContents()) && !slices.ContainsFunc(transitions, func(change *core.Change) bool {
		return change.GetNew() != nil || strings.Contains(change.GetPath(), "/")
	})

	for i, change := range transitions {
		results[i] = entryAt(e.ancestor, change.GetPath())

		filesOf[i] = map[string]*core.Entry{}
		e.collectReplaced(filesOf[i], change.GetPath(), change.GetOld(), change.GetNew(), results[i])
		maps.Copy(files, filesOf[i])
	}

	if err := e.keep(ctx, files); err != nil {
		return nil, nil, false, err
	}

	var (
		made    []*core.Change
		indices []int
	)

	problems := []*core.Problem{}

	for i, change := range transitions {
		notKept := slices.DeleteFunc(slices.Sorted(maps.Keys(filesOf[i])), func(path string) bool { return e.notKept[path] == nil })
		if len(notKept) == 0 {
			made, indices = append(made, change), append(indices, i)

			continue
		}

		// The result stays what both sides had in common, so that the next cycle finds the same conflict.
		reason := fmt.Sprintf("%s: %v", notKeptProblem, e.notKept[notKept[0]])
		problems = append(problems, &core.Problem{Path: notKept[0], Error: reason})
	}

	madeResults, madeProblems, missingFiles, err := e.Endpoint.Transition(ctx, made)
	if err != nil {
		return nil, nil, false, errors.Wrap(err)
	}

	for i, result := range madeResults {
		results[indices[i]] = result
	}

	problems = append(problems, madeProblems...)
	e.unfinished = missingFiles || slices.ContainsFunc(problems, func(problem *core.Problem) bool {
		return !strings.HasPrefix(problem.GetError(), projectFileProblem) // stays until the user does something
	})

	return results, problems, missingFiles, nil
}

// entryAt returns what root has at a path, or nil.
func entryAt(root *core.Entry, path string) *core.Entry {
	if path == "" {
		return root
	}

	for name := range strings.SplitSeq(path, "/") {
		root = root.GetContents()[name]
	}

	return root
}

// collectReplaced adds the files and links of before, by path, that have to be kept when after takes its place.
func (e *keepingSyncEndpoint) collectReplaced(files map[string]*core.Entry, path string, before, after, ancestor *core.Entry) {
	for name, entry := range before.GetContents() {
		e.collectReplaced(files, filepath.Join(path, name), entry, after.GetContents()[name], ancestor.GetContents()[name])
	}

	if before.GetKind() == core.EntryKind_Directory || sameContent(before, after) || e.isLocal && isProjectFile(path) {
		return
	}

	inDoubt := !sameContent(before, ancestor) && (!e.isReplica || !e.settled)

	if e.isLocal {
		inDoubt = !e.settled
	}

	if (inDoubt || e.isEmptied || e.owed[path]) && !e.kept[e.keptKey(path, before)] {
		files[path] = before
	}
}

func (e *keepingSyncEndpoint) keptKey(path string, entry *core.Entry) string {
	if e.isLocal && !e.isEmptied && !e.owed[path] {
		return path // later versions are not from before the connect
	}

	return path + string(entry.GetDigest()) + entry.GetTarget()
}

// sameContent returns whether both are files with the same bytes, or both links with the same target.
func sameContent(a, b *core.Entry) bool {
	return a.GetKind() == b.GetKind() && bytes.Equal(a.GetDigest(), b.GetDigest()) && a.GetTarget() == b.GetTarget()
}

// keep copies files to a new folder, the way a sync does, and puts those that it can not copy into notKept. It returns an
// error only if the connection fails.
func (e *keepingSyncEndpoint) keep(ctx context.Context, files map[string]*core.Entry) error {
	maps.DeleteFunc(files, func(path string, _ *core.Entry) bool { return e.notKept[path] != nil })

	if len(files) == 0 {
		return nil
	}

	if len(e.notKept) == 0 {
		began := time.Now()

		defer func() { e.retryAt = time.Now().Add(max(minKeepRetryInterval, keepRetryFactor*time.Since(began))) }()
	}

	err := os.MkdirAll(e.folder, 0o700)
	folder := ""

	if err == nil {
		folder, err = os.MkdirTemp(e.folder, time.Now().Format(replacedFilesTimeFormat)+"-*.part")
	}

	if err != nil {
		for path := range files {
			e.notKept[path], e.owed[path] = err, true
		}

		return nil
	}

	sink := &replacedFilesSink{directory: filepath.Join(folder, e.subfolder), files: files, created: map[string]bool{}}
	if err := e.copyFiles(ctx, sink); err != nil {
		return errors.Join(err, os.RemoveAll(folder))
	}

	for path, entry := range files {
		if err := sink.check(path, e.newHash()); err != nil {
			e.notKept[path], e.owed[path] = err, true
			delete(files, path)

			if sink.created[path] {
				os.Remove(filepath.Join(sink.directory, path))
			}
		} else {
			e.kept[e.keptKey(path, entry)] = true
			delete(e.owed, path)
		}
	}

	if len(files) == 0 {
		return errors.Wrap(os.RemoveAll(folder))
	}

	complete := strings.TrimSuffix(folder, ".part")

	slog.WarnContext(ctx, "sync replaces or deletes files, and keeps them", "count", len(files), "folder", complete)

	return errors.Wrap(os.Rename(folder, complete))
}

func (e *keepingSyncEndpoint) copyFiles(ctx context.Context, sink *replacedFilesSink) error {
	paths := slices.Sorted(maps.Keys(sink.files))
	signatures := make([]*rsync.Signature, len(paths))

	for i := range signatures {
		signatures[i] = &rsync.Signature{} // asks for the whole file
	}

	receiver, err := rsync.NewReceiver(sink.directory, paths, signatures, sink)
	if err != nil {
		return errors.Wrap(err)
	}

	return errors.Wrap(e.Supply(paths, signatures, rsync.NewPreemptableReceiver(ctx, receiver)))
}

// replacedFilesSink writes received files into a directory.
type replacedFilesSink struct {
	directory string
	files     map[string]*core.Entry
	// created has the paths that got a file of their own. Two paths can differ only in case and be one in the directory.
	created map[string]bool
}

// Sink implements [rsync.Sinker].
func (s *replacedFilesSink) Sink(path string) (io.WriteCloser, error) {
	target := filepath.Join(s.directory, path)
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		return nil, errors.Wrap(err)
	}

	mode := fs.FileMode(0o600)
	if s.files[path].GetExecutable() {
		mode = 0o700
	}

	file, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	s.created[path] = err == nil

	return file, errors.Wrap(err)
}

// check returns an error if a received file has not the expected digest. No side supplies a link, so check writes a file
// with its target instead. A link from the remote could lead anywhere.
func (s *replacedFilesSink) check(path string, digest hash.Hash) error {
	if !s.created[path] {
		return errors.New("there is no room for it in the folder with replaced files")
	}

	target := filepath.Join(s.directory, path)
	if link := s.files[path].GetTarget(); link != "" {
		return errors.Wrap(os.WriteFile(target, []byte(link), 0o600))
	}

	file, err := os.Open(target)
	if err != nil {
		return errors.Wrap(err)
	}
	defer file.Close()

	if _, err := io.Copy(digest, file); err != nil {
		return errors.Wrap(err)
	}

	if !bytes.Equal(digest.Sum(nil), s.files[path].GetDigest()) {
		return errors.Errorf("%s changed or can not be copied", path)
	}

	return nil
}

// newKeepingSyncEndpoint wraps one side of a sync session.
func newKeepingSyncEndpoint(
	endpoint synchronization.Endpoint, folder, subfolder string, version synchronization.Version, config *synchronization.Configuration,
) *keepingSyncEndpoint {
	return &keepingSyncEndpoint{
		Endpoint: endpoint, folder: folder, subfolder: subfolder,
		newHash:   version.DefaultHashingAlgorithm().Factory(),
		isReplica: config.GetSynchronizationMode() == core.SynchronizationMode_SynchronizationModeOneWayReplica,
		kept:      map[string]bool{},
		notKept:   map[string]error{},
		owed:      map[string]bool{},
	}
}

// removeOldReplacedFiles removes files that were kept long enough.
func removeOldReplacedFiles(folder string) {
	oldest := time.Now().AddDate(0, 0, -replacedFilesDays).Format(replacedFilesTimeFormat)

	for _, name := range replacedFilesFolders(folder) {
		if name < oldest {
			if err := os.RemoveAll(filepath.Join(folder, name)); err != nil {
				slog.Warn("error removing old files that a sync replaced", "error", err)
			}
		}
	}
}

// replacedFilesFolders returns the names of the folders with kept files, the oldest first.
func replacedFilesFolders(folder string) []string {
	entries, err := os.ReadDir(folder)
	if err != nil && !os.IsNotExist(err) {
		slog.Warn("error reading the files that a sync replaced", "error", err)
	}

	var names []string

	for _, entry := range entries {
		if replacedFilesFolderPattern.MatchString(entry.Name()) {
			names = append(names, entry.Name())
		}
	}

	return names
}

// describeReplacedFiles tells how many files of a sync are kept in folder and where, or returns an empty string.
func describeReplacedFiles(folder, connName, fromLocal, toRemote string) string {
	count, newest := 0, ""

	for _, name := range replacedFilesFolders(folder) {
		for _, subfolder := range []string{replacedLocalFiles(fromLocal), replacedRemoteFiles(connName, toRemote)} {
			directory := filepath.Join(folder, name, subfolder)

			//nolint:errcheck // a side without kept files has no directory
			filepath.WalkDir(directory, func(_ string, entry fs.DirEntry, err error) error {
				if err == nil && !entry.IsDir() && !strings.HasSuffix(name, ".part") {
					count++
					newest = directory
				}

				return nil
			})
		}
	}

	if count == 0 {
		return ""
	}

	return fmt.Sprintf("files that this sync replaced or deleted are kept for %[2]d days: %[1]d, the newest in %[3]s",
		count, replacedFilesDays, PrintableLine(newest))
}

// replacedFilesWarnings waits until the sync of a local directory has run a whole cycle, and returns what the user should
// know about replaced files and those that are left out. It waits up to firstCycleTimeout, since the first files can
// take long to transfer.
func (conn *Connection) replacedFilesWarnings(
	ctx context.Context, syncManager *synchronization.Manager, fromLocal, folder string,
) []string {
	_, synchronizations := conn.syncSnapshot()
	intent := synchronizations[fromLocal].intent(fromLocal)
	names := conn.sessionNames(intent)

	ctx, cancel := context.WithTimeout(ctx, firstCycleTimeout)
	defer cancel()

	var (
		index  uint64
		states []*synchronization.State
	)

	for {
		changedIndex, all, err := syncManager.List(ctx, &selection.Selection{All: true}, index)
		if err != nil {
			break
		}

		index = changedIndex
		states = slices.DeleteFunc(all, func(state *synchronization.State) bool {
			return !slices.Contains(names, state.GetSession().GetName())
		})

		if !slices.ContainsFunc(states, func(state *synchronization.State) bool { return state.GetSuccessfulCycles() == 0 }) {
			break
		}
	}

	var warnings, notSynced []string

	if replaced := describeReplacedFiles(folder, conn.Name(), fromLocal, intent.ToRemote); replaced != "" {
		warnings = append(warnings, replaced)
	}

	for _, state := range states {
		// A new sync says so only here.
		if scanFails(state) && state.GetSuccessfulCycles() == 0 {
			warnings = append(warnings, PrintableLine("nothing is synced yet, see graft status: "+state.GetLastError()))
		}

		for _, problem := range slices.Concat(state.GetAlphaState().GetTransitionProblems(), state.GetBetaState().GetTransitionProblems()) {
			if strings.HasPrefix(problem.GetError(), notSyncedProblem) {
				notSynced = append(notSynced, PrintableLine(problem.GetPath()+" is "+problem.GetError()))
			}
		}
	}

	if hidden := len(notSynced) - maxNotSyncedWarnings; hidden > 0 {
		notSynced = append(notSynced[:maxNotSyncedWarnings], fmt.Sprintf("%d more files are not synced, see graft status", hidden))
	}

	return append(warnings, notSynced...)
}

// localSyncProtocolHandler connects the local side of sync sessions.
type localSyncProtocolHandler struct {
	replacedFilesDir string
}

// Connect implements [synchronization.ProtocolHandler].
func (handler *localSyncProtocolHandler) Connect(
	_ context.Context, logger *logging.Logger, address *urlpkg.URL, _, session string,
	version synchronization.Version, configuration *synchronization.Configuration, alpha bool,
) (synchronization.Endpoint, error) {
	endpoint, err := local.NewEndpoint(logger, address.GetPath(), session, version, configuration, alpha)
	if err != nil {
		return nil, errors.Wrap(err)
	}

	endpoint = &projectFilesSyncEndpoint{Endpoint: endpoint}
	keeping := newKeepingSyncEndpoint(endpoint, handler.replacedFilesDir, replacedLocalFiles(address.GetPath()), version, configuration)
	keeping.isLocal = true

	return keeping, nil
}
