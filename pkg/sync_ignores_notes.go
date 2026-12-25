package graft

import (
	"cmp"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"

	"github.com/mutagen-io/mutagen/pkg/encoding"
	"github.com/mutagen-io/mutagen/pkg/filesystem"
	"github.com/mutagen-io/mutagen/pkg/synchronization/core"
	"github.com/mutagen-io/mutagen/pkg/synchronization/core/ignore"
	mutagenignore "github.com/mutagen-io/mutagen/pkg/synchronization/core/ignore/mutagen"

	"github.com/edaniels/graft/errors"
)

const (
	// ignoresNote is about the rules in use since a sync was last set up.
	ignoresNote = ".note"
	// leftOutNote is about files that stopped being synced. It goes away once graft sync has shown it.
	leftOutNote = ".left-out"
)

// saveSyncNote saves a note about the ignores of a synced directory next to them.
func saveSyncNote(fromLocal, kind, note string) error {
	saved := syncIgnoresPath(fromLocal)
	if saved == "" {
		return nil
	}

	return errors.Wrap(filesystem.WriteFileAtomic(saved+kind, []byte(note), 0o600))
}

// savedSyncNotes returns the notes of the given kinds that a synced directory has.
func savedSyncNotes(fromLocal string, kinds ...string) []string {
	var notes []string

	saved := syncIgnoresPath(fromLocal)
	for _, kind := range kinds {
		if note, err := os.ReadFile(saved + kind); err == nil && saved != "" && len(note) > 0 {
			notes = append(notes, string(note))
		}
	}

	return notes
}

// noteLeftOutFiles saves a note about the files that a session has synced and that the given patterns ignore.
func noteLeftOutFiles(sessionID, fromLocal string, patterns []string) error {
	archives, err := filesystem.Mutagen(false, filesystem.MutagenSynchronizationArchivesDirectoryName)
	history := &core.Archive{}
	ignorer, ignorerErr := mutagenignore.NewIgnorer(patterns)

	if err = cmp.Or(err, ignorerErr, encoding.LoadAndUnmarshalProtobuf(filepath.Join(archives, sessionID), history)); err != nil {
		return errors.Wrap(err)
	}

	names := ignoredFiles(ignorer, "", history.GetContent(), false)
	if len(names) == 0 {
		return nil // an earlier note stays
	}

	return saveSyncNote(fromLocal, leftOutNote, fmt.Sprintf("files that were synced and are ignored now: %d, such as %.100q. "+
		"Both sides keep their copy. To go on syncing them, pass a pattern for them to graft sync --include-ignored",
		len(names), names[:min(len(names), 3)]))
}

// ignoredFiles returns the files at and below an entry that are ignored, or all of them if a directory above it is.
func ignoredFiles(ignorer ignore.Ignorer, name string, entry *core.Entry, isIgnored bool) []string {
	isDirectory := entry.GetKind() == core.EntryKind_Directory

	if name != "" && !isIgnored {
		status, _ := ignorer.Ignore(name, isDirectory)
		isIgnored = status == ignore.IgnoreStatusIgnored
	}

	if !isDirectory && isIgnored {
		return []string{name}
	}

	var names []string
	for _, child := range slices.Sorted(maps.Keys(entry.GetContents())) {
		names = append(names, ignoredFiles(ignorer, path.Join(name, child), entry.GetContents()[child], isIgnored)...)
	}

	return names
}
