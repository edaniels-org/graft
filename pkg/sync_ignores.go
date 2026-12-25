package graft

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"

	"github.com/mutagen-io/mutagen/pkg/filesystem"
	"github.com/mutagen-io/mutagen/pkg/synchronization"
	"golang.org/x/text/unicode/norm"

	"github.com/edaniels/graft/errors"
)

const oldIgnoresNote = "the .gitignore files ignore less than before, so the old rules stay too. " +
	"graft sync --reset-ignores takes the files as they are now"

// syncIgnoresLocks has a mutex for each synced directory. It is held from reading the .gitignore files until what follows from
// them is saved, since connections share that.
var syncIgnoresLocks sync.Map

// lockSyncIgnores returns the func that unlocks.
func lockSyncIgnores(fromLocal string) func() {
	lock, _ := syncIgnoresLocks.LoadOrStore(syncIgnoresPath(fromLocal), &sync.Mutex{})
	lock.(*sync.Mutex).Lock() //nolint:forcetypeassert

	return lock.(*sync.Mutex).Unlock //nolint:forcetypeassert
}

// settleSyncIgnores returns the ignore patterns for a synced directory, and saves them. They follow from its .gitignore files and
// the saved ones, or those of the session if none are saved. The session also has the given patterns of graft itself.
func settleSyncIgnores(
	ctx context.Context, syncManager *synchronization.Manager, sessionName, fromLocal string, ownPatterns []string,
) ([]string, error) {
	defer lockSyncIgnores(fromLocal)()

	tree := parseGitignoreToMutagenIgnores(fromLocal)

	before := savedSyncIgnores(fromLocal)
	if before == nil {
		session, err := findExistingSessionByName(ctx, syncManager, sessionName)
		if session == nil && err == nil {
			err = tree.err
		}

		if err != nil {
			return nil, err
		}

		before = slices.DeleteFunc(slices.Clone(session.GetConfiguration().GetIgnores()), func(pattern string) bool {
			return slices.Contains(ownPatterns, pattern)
		})
	}

	ignores, notes := tree.settle(before)

	if err := errors.Join(saveSyncIgnores(fromLocal, ignores), saveSyncNote(fromLocal, ignoresNote, strings.Join(notes, "\n"))); err != nil {
		slog.WarnContext(ctx, "error saving ignore rules, which now last only as long as the sync", "dir", fromLocal, "error", err)
	}

	// These are not saved, so that they end once the files can be read.
	return slices.Concat(ignores, tree.blocked), nil
}

// resetSyncIgnores makes the .gitignore files of a synced directory count as they are now.
func resetSyncIgnores(fromLocal string) error {
	defer lockSyncIgnores(fromLocal)()

	tree := parseGitignoreToMutagenIgnores(fromLocal)
	if tree.err != nil {
		return tree.err
	}

	return errors.Join(saveSyncIgnores(fromLocal, tree.patterns), saveSyncNote(fromLocal, leftOutNote, ""))
}

// ignoresNotes returns what the user should know about the .gitignore files as they are now.
func ignoresNotes(fromLocal string) []string {
	_, notes := parseGitignoreToMutagenIgnores(fromLocal).settle(savedSyncIgnores(fromLocal))

	return notes
}

// settle returns the patterns to use after those of before, and what the user should know. A file is left out if a .gitignore
// ignores it now, or before does. It can also be left out if that is not certain.
func (tree *gitignoreTree) settle(before []string) ([]string, []string) {
	if tree.err != nil {
		tree.patterns = tree.patterns[:tree.top]
	}

	var old, waiting, notes []string

	at, left := lastPositions(tree.patterns), comparisons(maxComparisons)
	for i, pattern := range before {
		if at[pattern] > 0 || !tree.isGone(pattern) {
			old = append(old, pattern)
		} else if !isException(pattern) ||
			!left.isExceptionTo(pattern, tree.patterns) && !left.isExceptionTo(pattern, before[i+1:]) {
			waiting = append(waiting, pattern) // for the return of its directory, without a note
		}
	}

	ignores := tree.patterns
	if tree.err != nil || ignoresLess(ignores, old) {
		ignores = mergeIgnores(old, ignores)
		notes = []string{oldIgnoresNote}
	}

	ignores = slices.Concat(ignores, waiting)
	if tree.err == nil && ignoresSize(ignores) > ignoresSize(tree.patterns)+maxIgnoresSize {
		tree.err = errTooManyIgnores

		return tree.settle(before)
	}

	if tree.err != nil {
		notes = []string{fmt.Sprintf("the old ignore rules stay: %.300q", tree.err)}
	}

	if len(tree.blocked) > 0 {
		notes = append(notes, fmt.Sprintf("directories that are left out from the last or the next connect on, "+
			"since their .gitignore can not be read: %d, the first because of %.300q", len(tree.blocked), tree.blockedErr))
	}

	return ignores, notes
}

// isGone returns whether a pattern only matches in a directory that does not exist.
func (tree *gitignoreTree) isGone(pattern string) bool {
	_, err := os.Stat(filepath.Join(tree.root, path.Dir(literalStart(strings.TrimSuffix(pattern, "/")))))

	return errors.Is(err, fs.ErrNotExist)
}

// ignoresLess returns whether a file that before ignores may not be ignored by patterns. That is so if a rule is gone, or an
// exception is now below a rule that it was not below. The last pattern that matches a path decides.
func ignoresLess(patterns, before []string) bool {
	at, beforeAt, left := lastPositions(patterns), lastPositions(before), comparisons(maxComparisons)
	lowestRule := 0

	for i, pattern := range patterns {
		if isLast := at[pattern] == i+1; isLast && !isException(pattern) {
			lowestRule = max(lowestRule, beforeAt[pattern])
		} else if isLast && beforeAt[pattern] < lowestRule && left.contains(patterns[:i], func(rule string) bool {
			return !isException(rule) && beforeAt[rule] > beforeAt[pattern] && canMatchSame(rule, pattern)
		}) {
			return true
		}
	}

	return slices.ContainsFunc(before, func(pattern string) bool { return at[pattern] == 0 && !isException(pattern) })
}

// mergeIgnores returns patterns that ignore each file that old or patterns ignore. All of old stays. After it come the rules of
// patterns that are new, or that have an exception below them only in old, and the new exceptions that can not match the same
// file as a rule of old. So no exception comes after a rule that decides in old or in patterns.
func mergeIgnores(old, patterns []string) []string {
	oldAt, at, left := lastPositions(old), lastPositions(patterns), comparisons(maxComparisons)
	oldExceptions := slices.DeleteFunc(slices.Clone(old), func(pattern string) bool { return !isException(pattern) })
	merged := slices.Clone(old)

	for i, pattern := range patterns {
		isNeeded := oldAt[pattern] == 0

		if isException(pattern) {
			isNeeded = isNeeded && !left.isExceptionTo(pattern, old)
		} else {
			isNeeded = isNeeded || left.contains(oldExceptions, func(exception string) bool {
				return oldAt[exception] > oldAt[pattern] && at[exception] < at[pattern] && canMatchSame(pattern, exception)
			})
		}

		if isNeeded && at[pattern] == i+1 {
			merged = append(merged, pattern)
		}
	}

	// Only the last of the same patterns counts, and without the others the result stays the same at the next connect.
	last, position := lastPositions(merged), 0

	return slices.DeleteFunc(merged, func(pattern string) bool {
		position++

		return last[pattern] != position
	})
}

// comparisons is how many patterns can still be compared. A remote can write files for which that takes hours.
type comparisons int

const maxComparisons = 5_000_000

// contains returns whether one of patterns matches, or true if there are too many. Its callers ignore more then.
func (left *comparisons) contains(patterns []string, matches func(string) bool) bool {
	*left -= comparisons(len(patterns))

	return *left < 0 || slices.ContainsFunc(patterns, matches)
}

// isExceptionTo returns whether an exception can match the same file as one of the rules in patterns.
func (left *comparisons) isExceptionTo(exception string, patterns []string) bool {
	return left.contains(patterns, func(rule string) bool { return !isException(rule) && canMatchSame(rule, exception) })
}

func isException(pattern string) bool {
	return strings.HasPrefix(pattern, "!")
}

// canMatchSame returns false if the start or the last part of a rule and an exception shows that no file matches both.
func canMatchSame(rule, exception string) bool {
	ruleStart, exceptionStart := literalStart(rule), literalStart(exception)
	if !strings.HasPrefix(ruleStart, exceptionStart) && !strings.HasPrefix(exceptionStart, ruleStart) {
		return false
	}

	ruleName, name := path.Base(rule), path.Base(strings.TrimPrefix(exception, "!"))
	matches, err := path.Match(ruleName, name)

	return matches || err != nil || strings.ContainsAny(ruleName, `[]{}\`) || strings.ContainsAny(name, specialInPattern)
}

// specialInPattern are the characters of a pattern that do not stand for themselves.
const specialInPattern = `*?[]{}\`

// literalStart returns the path that all matches of a pattern start with, or nothing if it matches in any directory.
func literalStart(pattern string) string {
	pattern = strings.TrimPrefix(pattern, "!")
	if !strings.Contains(strings.TrimSuffix(pattern, "/"), "/") {
		return ""
	}

	pattern = strings.TrimPrefix(pattern, "/")
	if i := strings.IndexAny(pattern, specialInPattern); i >= 0 {
		pattern = pattern[:i]
	}

	return pattern
}

// lastPositions returns where each pattern is last, counted from 1.
func lastPositions(patterns []string) map[string]int {
	positions := map[string]int{}
	for i, pattern := range patterns {
		positions[pattern] = i + 1
	}

	return positions
}

func savedSyncIgnores(fromLocal string) []string {
	saved, err := os.ReadFile(syncIgnoresPath(fromLocal))
	if err != nil {
		return nil
	}

	return strings.FieldsFunc(string(saved), func(char rune) bool { return char == '\n' })
}

func saveSyncIgnores(fromLocal string, patterns []string) error {
	return errors.Wrap(filesystem.WriteFileAtomic(syncIgnoresPath(fromLocal), []byte(strings.Join(patterns, "\n")), 0o600))
}

// syncIgnoresPath returns the same file for all names of a directory, or "" if there is none. Its device number can change.
func syncIgnoresPath(fromLocal string) string {
	resolved, linkErr := filepath.EvalSymlinks(fromLocal)
	info, err := os.Stat(resolved)
	folder, folderErr := filesystem.Mutagen(true, "graft-ignores")

	if linkErr != nil || err != nil || folderErr != nil {
		return ""
	}

	return filepath.Join(folder, fmt.Sprintf("%x", sha256.Sum256(fmt.Append(nil,
		info.Sys().(*syscall.Stat_t).Ino, "/", norm.NFC.String(strings.ToLower(info.Name())))))) //nolint:forcetypeassert
}
