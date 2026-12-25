package graft

import (
	"cmp"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"

	"github.com/mutagen-io/mutagen/pkg/synchronization/core/ignore"
	mutagenignore "github.com/mutagen-io/mutagen/pkg/synchronization/core/ignore/mutagen"

	"github.com/edaniels/graft/errors"
)

// The most that the braces of one line and of all .gitignore files may cost, see gitignoreBraceCost.
const (
	maxLineBraceCost = 1 << 20
	maxFileBraceCost = 1 << 26
)

// parseGitignoreToMutagenIgnores reads the .gitignore files in dir and below it, and converts their
// patterns into Mutagen-syntax ignore patterns. Returns nil when no
// .gitignore exists. The result has an error if the one in dir cannot be read. Lines that match no file in git,
// and that Mutagen refuses or reads as another path, are skipped and logged. Braces hold alternatives
// as in Mutagen, unless they cost too much. Then they are plain characters
// as in git.
//
// Git and Mutagen ignore syntaxes are close but not identical: Mutagen's
// doublestar matching lets a trailing "/**" match the directory itself
// (i.e. zero further components), while git's trailing "/**" matches only
// the directory's contents. Left untranslated, a pattern like "dir/**"
// ignores "dir" itself, Mutagen then never descends into it, and negated
// re-includes (e.g. "!dir/*.proto") inside can never apply; files git
// would sync silently vanish from the remote. See
// gitignorePatternToMutagen for the rewrite that compensates.
//
// Ignores only take effect when a sync session is created (mutagen has no
// reconfigure API); EstablishSynchronization terminates and recreates a
// session when its recorded ignores no longer match the patterns returned
// here.
func parseGitignoreToMutagenIgnores(dir string) *gitignoreTree {
	tree := &gitignoreTree{root: withoutLinks(dir)}
	if home, err := os.UserHomeDir(); err == nil {
		tree.stateFolder = withoutLinks(graftStateHome(home))
	}

	tree.readFrom("", nil)

	return tree
}

// parse returns the patterns of the .gitignore in dir.
func (tree *gitignoreTree) parse(dir string) ([]string, error) {
	rd, err := readGitignore(filepath.Join(tree.root, dir))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}

		return nil, err
	}

	// Going through runes replaces invalid UTF-8, which a session can not store.
	content := strings.TrimPrefix(string([]rune(string(rd))), "\uFEFF")
	lines := strings.Split(content, "\n")
	ignores := make([]string, 0, len(lines))

	var skippedLines []int

	for i, line := range lines {
		pattern := trimGitignoreLine(line)
		if pattern == "" || strings.HasPrefix(pattern, "#") {
			continue
		}

		pattern = gitignorePatternToMutagen(gitignorePatternFrom(dir, pattern))
		braceCost := gitignoreBraceCost(pattern)

		if braceCost > maxLineBraceCost || tree.braceCost+braceCost > maxFileBraceCost ||
			mutagenignore.EnsurePatternValid(pattern) != nil {
			pattern = escapeGitignorePattern(pattern)
		} else {
			tree.braceCost += braceCost
		}

		// Mutagen refuses the whole list for one pattern that is not valid.
		if !gitignorePathIsClean(pattern) || mutagenignore.EnsurePatternValid(pattern) != nil {
			skippedLines = append(skippedLines, i+1)

			continue
		}

		ignores = append(ignores, pattern)

		if dir != "" && tree.isTooLargeWith(pattern) {
			break
		}
	}

	if len(skippedLines) > 0 {
		slog.Warn("skipped .gitignore lines that match no file", "dir", dir,
			"count", len(skippedLines), "first_lines", skippedLines[:min(5, len(skippedLines))])
	}

	return ignores, nil
}

// readGitignore reads dir's .gitignore. Like git it does not follow a link, which can come from the remote and name a file
// that is not synced.
func readGitignore(dir string) ([]byte, error) {
	path := filepath.Join(dir, ".gitignore")

	// Opening a named pipe would wait for a writer without O_NONBLOCK.
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, syscall.ELOOP) {
		return nil, errors.Errorf("%s is a link, which graft does not follow, so replace it with a file", path)
	} else if err != nil {
		return nil, errors.Wrap(err)
	}
	defer file.Close()

	if info, statErr := file.Stat(); statErr != nil || !info.Mode().IsRegular() {
		return nil, errors.Join(errors.Errorf("%s is not a file", path), statErr)
	}

	content, err := io.ReadAll(file)

	return content, errors.Wrap(err)
}

// gitignoreBraceCost returns about how many bytes Mutagen reads to match pattern once, or 0 if it has no braces.
// Mutagen copies the pattern for each combination of alternatives. The result is only exact enough to compare it with
// the limits, and can be too high.
func gitignoreBraceCost(pattern string) int {
	groups := strings.Split(pattern, "{")[1:]
	if len(groups) == 0 {
		return 0
	}

	// A copy costs about as much as reading 256 bytes even if the pattern is short.
	cost := len(pattern) + 256

	for _, group := range groups {
		cost *= max(2, strings.Count(group, ",")+1)
		if cost > maxLineBraceCost {
			break
		}
	}

	return cost
}

// escapeGitignorePattern returns pattern with a backslash before each character that is a plain one in git but not in
// Mutagen. These are braces, and brackets inside a bracket expression, where a closing one is plain if it comes first.
func escapeGitignorePattern(pattern string) string {
	var escaped strings.Builder

	inBrackets, isFirst := false, false

	for i := 0; i < len(pattern); i++ {
		char := pattern[i]

		switch {
		case char == '\\' && i+1 < len(pattern):
			escaped.WriteByte(char)

			i++
		case char == '{', char == '}', inBrackets && (char == '[' || char == ']' && isFirst):
			escaped.WriteByte('\\')
		case char == '[':
			inBrackets, isFirst = true, true

			escaped.WriteByte(char)

			if i+1 == len(pattern) || pattern[i+1] != '!' && pattern[i+1] != '^' {
				continue
			}

			i++
			escaped.WriteByte(pattern[i])

			continue
		case char == ']':
			inBrackets = false
		}

		isFirst = false

		escaped.WriteByte(pattern[i])
	}

	return escaped.String()
}

// gitignorePathIsClean returns whether a pattern names a path without "." and ".." parts and doubled slashes. Git matches
// no file with others, and Mutagen those of the path that is left without these parts.
func gitignorePathIsClean(pattern string) bool {
	name := "/" + strings.TrimPrefix(strings.TrimPrefix(pattern, "!"), "/")

	return path.Clean(name) == strings.TrimSuffix(name, "/")
}

// characterClasses has the POSIX classes as ranges for a bracket expression. None has a slash, which git never matches with
// brackets, or starts with a character that means something else there.
var characterClasses = map[string]string{
	"alnum":  "a-zA-Z0-9",
	"alpha":  "a-zA-Z",
	"blank":  " \t",
	"cntrl":  "\x01-\x1f\x7f",
	"digit":  "0-9",
	"graph":  "0-~!-.",
	"lower":  "a-z",
	"print":  "0-~ -.",
	"punct":  `:-@\[-\` + "`" + `\{-~!-.`,
	"space":  " \t\r",
	"upper":  "A-Z",
	"xdigit": "0-9a-fA-F",
}

var (
	// Both also match an escaped character, so that a bracket after a backslash starts nothing.
	bracketExpression  = regexp.MustCompile(`\\.|\[[!^]?\]?(?:\[:[a-z]+:\]|\\.|[^\]\\])*\]`)
	characterClassName = regexp.MustCompile(`\\.|\[:[a-z]+:\]`)
)

// expandCharacterClasses returns pattern with ranges in place of classes such as [:alpha:], which Mutagen does not know.
func expandCharacterClasses(pattern string) string {
	return bracketExpression.ReplaceAllStringFunc(pattern, func(expression string) string {
		return expression[:1] + characterClassName.ReplaceAllStringFunc(expression[1:], func(class string) string {
			return cmp.Or(characterClasses[strings.Trim(class, "[:]")], class)
		})
	})
}

// trimGitignoreLine returns line without the carriage return and spaces at its end, and without what follows a NUL. A
// space that is escaped with a backslash stays.
func trimGitignoreLine(line string) string {
	line, _, _ = strings.Cut(strings.TrimSuffix(line, "\r"), "\x00")
	trimmed := strings.TrimRight(line, " ")

	backslashes := len(trimmed) - len(strings.TrimRight(trimmed, "\\"))
	if backslashes%2 == 1 && len(trimmed) < len(line) {
		return line[:len(trimmed)+1]
	}

	return trimmed
}

// applySyncIncludes appends graft's syncInclude override patterns to the
// gitignore-derived Mutagen ignore list. Each include is translated to
// Mutagen syntax and appended as a trailing "!" negation so it wins under
// Mutagen's last-match-wins evaluation, re-including files the .gitignore
// (and thus the sync) would otherwise skip. This is how a path stays
// gitignored for git yet still synced by graft.
//
// A negation only re-includes content whose parent directories the scan still
// traverses: Mutagen (like git) prunes any directory it ignores outright and
// never descends to evaluate negations beneath it. Includes therefore take
// effect against contents-form ignores ("dir/**") and leaf globs ("*_pb2.py"),
// but not against a whole-directory ignore ("dir/"); see shadowedSyncIncludes,
// which flags the latter so it never fails silently.
func applySyncIncludes(ignores, includes []string) []string {
	if len(includes) == 0 {
		return ignores
	}

	out := slices.Clone(ignores)

	for _, inc := range includes {
		// syncInclude entries are include patterns, not raw ignore syntax; a
		// leading "!" would double-negate into a plain ignore, so strip it.
		inc = strings.TrimPrefix(inc, "!")

		// Skip empties (including a bare "!"): "!" alone is a negated-empty
		// pattern mutagen rejects, which would fail session creation opaquely.
		if inc == "" {
			continue
		}

		out = append(out, gitignorePatternToMutagen("!"+inc))
	}

	return out
}

// shadowedSyncIncludes returns the subset of includes that cannot take effect
// against the assembled ignore list because a whole-directory ignore prunes
// one of their static ancestor directories. Mutagen (like git) never descends
// into an ignored directory, so a "!dir/leaf" negation beneath it is never
// evaluated; the file silently fails to sync. Callers warn on the result and
// advise ignoring the directory's contents ("dir/**") instead.
//
// Detection is best-effort: it only reasons about the glob-free leading path
// of each include (see staticAncestorDirs), so an include with no static
// prefix (e.g. "**/*_pb2.py") is never flagged even if a deep ignored
// directory would shadow it. That case is documented, not detected.
func shadowedSyncIncludes(ignores, includes []string) []string {
	if len(includes) == 0 {
		return nil
	}

	ignorer, err := mutagenignore.NewIgnorer(ignores)
	if err != nil {
		// A malformed list surfaces as a session-creation error elsewhere;
		// don't second-guess it here.
		return nil
	}

	var shadowed []string

	for _, inc := range includes {
		for _, dir := range staticAncestorDirs(inc) {
			if status, _ := ignorer.Ignore(dir, true); status == ignore.IgnoreStatusIgnored {
				shadowed = append(shadowed, inc)

				break
			}
		}
	}

	return shadowed
}

// staticAncestorDirs returns the glob-free ancestor directory paths that must
// be traversed to reach the content an include pattern targets. It stops at
// the first path segment containing a glob metacharacter; a pattern whose
// first segment is a glob (e.g. "**/*_pb2.py") has no static ancestors. A
// leading "!" and anchoring "/" are ignored, as is a trailing "/".
func staticAncestorDirs(pattern string) []string {
	p := strings.TrimPrefix(pattern, "!")
	p = strings.TrimPrefix(p, "/")
	p = strings.TrimSuffix(p, "/")

	if p == "" {
		return nil
	}

	segs := strings.Split(p, "/")

	limit := len(segs)

	for i, s := range segs {
		if strings.ContainsAny(s, "*?[{") {
			limit = i

			break
		}
	}

	// With no glob segment the final segment is the target content itself, so
	// its ancestors stop one short.
	if limit == len(segs) {
		limit--
	}

	var dirs []string
	for i := 1; i <= limit; i++ {
		dirs = append(dirs, strings.Join(segs[:i], "/"))
	}

	return dirs
}

// gitignorePatternToMutagen rewrites a single gitignore pattern into a
// Mutagen-syntax pattern with equivalent matching behavior. A trailing
// "/**" (or its directory-only form "/**/") is rewritten to "/**/*"
// ("/**/*/") so that it matches only the directory's contents, as in git,
// rather than the directory itself. Leading "**/" and interior "/**/"
// already behave the same under both syntaxes and pass through untouched,
// as do negation ("!") and anchor ("/") prefixes. More than two stars in a
// row mean the same as two in git, and POSIX character classes become ranges.
func gitignorePatternToMutagen(pattern string) string {
	pattern = expandCharacterClasses(pattern)

	for strings.Contains(pattern, "***") {
		pattern = strings.ReplaceAll(pattern, "***", "**")
	}

	switch {
	case strings.HasSuffix(pattern, "/**"):
		return pattern + "/*"
	case strings.HasSuffix(pattern, "/**/"):
		return pattern + "*/"
	}

	return pattern
}
