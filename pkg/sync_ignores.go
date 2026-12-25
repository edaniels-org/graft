package graft

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/mutagen-io/mutagen/pkg/filesystem"
	"github.com/mutagen-io/mutagen/pkg/synchronization"
	"golang.org/x/text/unicode/norm"

	"github.com/edaniels/graft/errors"
)

// settleSyncIgnores returns the ignore patterns for a synced directory, and saves them. If .gitignore ignores less than the
// saved ones, or those of the session if none are saved, these stay, and its new rules follow. The session also has the given
// patterns of graft itself.
func settleSyncIgnores(
	ctx context.Context, syncManager *synchronization.Manager, sessionName, fromLocal string, ownPatterns []string,
) ([]string, error) {
	ignores, readErr := parseGitignoreToMutagenIgnores(fromLocal)

	before := savedSyncIgnores(fromLocal)
	if before == nil {
		session, err := findExistingSessionByName(ctx, syncManager, sessionName)
		if session == nil && err == nil {
			err = readErr
		}

		if err != nil {
			return nil, err
		}

		before = slices.DeleteFunc(slices.Clone(session.GetConfiguration().GetIgnores()), func(pattern string) bool {
			return slices.Contains(ownPatterns, pattern)
		})
	}

	beforeAt := lastPositions(before)

	if ignoresLess(ignores, before) {
		ignores = slices.Concat(before, slices.DeleteFunc(ignores, func(pattern string) bool {
			return beforeAt[pattern] > 0 || strings.HasPrefix(pattern, "!")
		}))
	}

	if err := saveSyncIgnores(fromLocal, ignores); err != nil {
		slog.WarnContext(ctx, "error saving ignore rules, which now last only as long as the sync", "dir", fromLocal, "error", err)
	}

	return ignores, nil
}

// resetSyncIgnores makes the .gitignore of a synced directory count as it is now.
func resetSyncIgnores(fromLocal string) error {
	ignores, err := parseGitignoreToMutagenIgnores(fromLocal)
	if err != nil {
		return err
	}

	return saveSyncIgnores(fromLocal, ignores)
}

// ignoresNotes returns what the user should know if .gitignore ignores less than the saved patterns.
func ignoresNotes(fromLocal string) []string {
	ignores, _ := parseGitignoreToMutagenIgnores(fromLocal) //nolint:errcheck // one that can not be read has no rules
	if !ignoresLess(ignores, savedSyncIgnores(fromLocal)) {
		return nil
	}

	return []string{".gitignore ignores less than before, so the old rules stay too. graft sync --reset-ignores takes the file as it is now"}
}

// ignoresLess returns whether a rule of before is gone, or an exception is now below a rule that it was not below. The
// last pattern that matches a path decides.
func ignoresLess(patterns, before []string) bool {
	at, beforeAt := lastPositions(patterns), lastPositions(before)
	lowestRule := 0

	for i, pattern := range patterns {
		if isLast := at[pattern] == i+1; isLast && !strings.HasPrefix(pattern, "!") {
			lowestRule = max(lowestRule, beforeAt[pattern])
		} else if isLast && beforeAt[pattern] < lowestRule {
			return true
		}
	}

	return slices.ContainsFunc(before, func(pattern string) bool { return at[pattern] == 0 && !strings.HasPrefix(pattern, "!") })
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
