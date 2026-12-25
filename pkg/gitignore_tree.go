package graft

import (
	"cmp"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/mutagen-io/mutagen/pkg/synchronization/core/ignore"
	mutagenignore "github.com/mutagen-io/mutagen/pkg/synchronization/core/ignore/mutagen"

	"github.com/edaniels/graft/errors"
)

// maxIgnoresSize is the most that the files below the top, or old rules, may add, see ignoresSize. That is up to about 20,000
// patterns, which have the path of their directory in front.
const maxIgnoresSize = 1 << 22

var errTooManyIgnores = errors.NewBare("too many rules from subdirectories, so new ones there do not count. " +
	"Delete some of these .gitignore files and run graft sync --reset-ignores")

// gitignoreTree collects the patterns of all .gitignore files of a synced directory. Those of deeper files come later, so that
// they win as in git.
type gitignoreTree struct {
	root        string
	stateFolder string // graft's own, which is not synced
	patterns    []string
	top         int // how many patterns are from the file at the top
	braceCost   int
	size        int   // of the patterns from below the top
	err         error // of the file at the top, or errTooManyIgnores. Nothing is read after it

	// blocked has patterns for all that is in directories whose file can not be read, and blockedErr says why for the first.
	blocked    []string
	blockedErr error
}

// readFrom reads the files in dir and below it, but not in directories that ignorer ignores. It has the patterns above dir, and
// is nil if there are none.
func (tree *gitignoreTree) readFrom(dir string, ignorer ignore.Ignorer) {
	if tree.err != nil {
		return
	}

	entries, err := os.ReadDir(filepath.Join(tree.root, dir))
	if errors.Is(err, fs.ErrNotExist) || dir != "" && errors.Is(err, fs.ErrPermission) {
		return // the sync can not read it either
	}

	tree.fail(dir, errors.Wrap(err))

	hasFile := slices.ContainsFunc(entries, func(entry fs.DirEntry) bool { return strings.EqualFold(entry.Name(), ".gitignore") })
	if hasFile || ignorer == nil {
		patterns, parseErr := tree.parse(dir)
		tree.fail(dir, parseErr)
		tree.patterns = append(tree.patterns, patterns...)

		if dir == "" {
			tree.top = len(patterns)
		}

		own, err := mutagenignore.NewIgnorer(patterns)
		if err != nil {
			tree.fail(dir, errors.Wrap(err))

			return
		}

		ignorer = ignore.IgnoreVCS(&nestedIgnorer{own, ignorer})
	}

	for _, entry := range entries {
		name := path.Join(dir, entry.Name())
		if !entry.IsDir() || filepath.Join(tree.root, name) == tree.stateFolder {
			continue
		}

		if status, _ := ignorer.Ignore(name, true); status != ignore.IgnoreStatusIgnored {
			tree.readFrom(name, ignorer)
		}
	}
}

// nestedIgnorer goes by the patterns of one file, and by those above it, if there are any, for what these do not match.
type nestedIgnorer struct {
	own, above ignore.Ignorer
}

// Ignore implements [ignore.Ignorer].
func (ignorer *nestedIgnorer) Ignore(name string, isDirectory bool) (ignore.IgnoreStatus, bool) {
	status, _ := ignorer.own.Ignore(name, isDirectory)
	if status == ignore.IgnoreStatusNominal && ignorer.above != nil {
		return ignorer.above.Ignore(name, isDirectory)
	}

	return status, false
}

func (tree *gitignoreTree) fail(dir string, err error) {
	if err != nil && dir == "" {
		tree.err = err
	} else if err != nil {
		tree.blocked = append(tree.blocked, gitignorePatternFrom(dir, "*"))
		tree.blockedErr = cmp.Or(tree.blockedErr, err)
		tree.isTooLargeWith(tree.blocked[len(tree.blocked)-1])
	}
}

// isTooLargeWith counts a pattern from below the top, and returns whether that is too much.
func (tree *gitignoreTree) isTooLargeWith(pattern string) bool {
	if tree.size += ignoresSize([]string{pattern}); tree.size > maxIgnoresSize {
		tree.err = errTooManyIgnores
	}

	return tree.err != nil
}

// ignoresSize returns about how many bytes patterns take in memory.
func ignoresSize(patterns []string) int {
	return len(strings.Join(patterns, "")) + 200*len(patterns)
}

// pathPatternEscaper makes a path a pattern that matches it. Saved patterns can not have a line break.
var pathPatternEscaper = strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`, `{`, `\{`, "\n", "?")

// gitignorePatternFrom returns a pattern of the .gitignore in dir as one for the synced directory.
func gitignorePatternFrom(dir, pattern string) string {
	name := strings.TrimPrefix(pattern, "!")
	if dir == "" || strings.Trim(name, "/") == "" {
		return pattern
	}

	prefix := pattern[:len(pattern)-len(name)] + "/" + pathPatternEscaper.Replace(string([]rune(dir))) + "/"
	if !strings.Contains(strings.TrimSuffix(name, "/"), "/") {
		prefix += "**/"
	}

	return prefix + strings.TrimPrefix(name, "/")
}
