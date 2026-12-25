package graft

import (
	"bytes"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mutagen-io/mutagen/pkg/synchronization/core/ignore"
	mutagenignore "github.com/mutagen-io/mutagen/pkg/synchronization/core/ignore/mutagen"
	"go.viam.com/test"
)

func TestGitignorePatternToMutagen(t *testing.T) {
	for _, tc := range []struct {
		in, out string
	}{
		{"/server/**/*proto/**", "/server/**/*proto/**/*"},
		{"!/server/**/*proto/**", "!/server/**/*proto/**/*"},
		{"build/**/", "build/**/*/"},
		{"build/*****", "build/**/*"},
		{"node_modules", "node_modules"},
		{"*.pb.go", "*.pb.go"},
		{"/target", "/target"},
		{"**/build/", "**/build/"},
		{"/go/**/bin/", "/go/**/bin/"},
		{"!/client/py/example_proto/__init__.py", "!/client/py/example_proto/__init__.py"},
	} {
		t.Run(tc.in, func(t *testing.T) {
			test.That(t, gitignorePatternToMutagen(tc.in), test.ShouldEqual, tc.out)
		})
	}
}

func parseGitignoreIn(t *testing.T, dir string) []string {
	t.Helper()

	tree := parseGitignoreToMutagenIgnores(dir)
	test.That(t, tree.err, test.ShouldBeNil)

	return tree.patterns
}

func TestParseGitignoreToMutagenIgnores(t *testing.T) {
	t.Run("missing file", func(t *testing.T) {
		test.That(t, parseGitignoreIn(t, t.TempDir()), test.ShouldBeNil)
	})

	t.Run("patterns parsed and translated", func(t *testing.T) {
		dir := t.TempDir()
		gitignore := `# generated protobufs
/server/**/*proto/**
!/server/**/*proto/*.proto

*.log
`
		test.That(t, os.WriteFile(filepath.Join(dir, ".gitignore"), []byte(gitignore), 0o600), test.ShouldBeNil)

		ignores := parseGitignoreIn(t, dir)
		test.That(t, ignores, test.ShouldResemble, []string{
			"/server/**/*proto/**/*",
			"!/server/**/*proto/*.proto",
			"*.log",
		})
	})

	t.Run("lines that name no file are skipped and logged", func(t *testing.T) {
		defer log.SetOutput(log.Writer())

		for _, line := range []string{
			"/", "!/", "/ ", "//", "!//", "/.", "!", "[", "a[", "a[]", "{[!]", `a\`, "a**[",
			"./a", "a/../b", "a//b", "//a", "a//",
		} {
			dir := t.TempDir()
			gitignore := "*.log\n" + line + "\n.env\n"
			test.That(t, os.WriteFile(filepath.Join(dir, ".gitignore"), []byte(gitignore), 0o600), test.ShouldBeNil)

			var logged bytes.Buffer

			log.SetOutput(&logged)

			test.That(t, parseGitignoreIn(t, dir), test.ShouldResemble, []string{"*.log", ".env"})
			test.That(t, logged.String(), test.ShouldContainSubstring, "count=1 first_lines=[2]")
		}
	})

	t.Run("line endings, blanks at the end and unusual characters", func(t *testing.T) {
		dir := t.TempDir()
		gitignore := "\uFEFFa.txt\r\n  \n#comment\n\\#name\ntrailing  \ntab\t\n!negated  \nescaped\\ \n" +
			"backslash\\\\ \nin side\nsecret**\nnul\x00 more\nbytes\xff\xfe\nlast"
		test.That(t, os.WriteFile(filepath.Join(dir, ".gitignore"), []byte(gitignore), 0o600), test.ShouldBeNil)

		test.That(t, parseGitignoreIn(t, dir), test.ShouldResemble, []string{
			"a.txt", "\\#name", "trailing", "tab\t", "!negated", "escaped\\ ",
			"backslash\\\\", "in side", "secret**", "nul", "bytes\uFFFD\uFFFD", "last",
		})
	})
}

func TestGitignoreLinesWithBracesAndBrackets(t *testing.T) {
	for _, tc := range []struct {
		line, ignored, synced string
	}{
		{"a{b", "a{b", "ab"},
		{"a}b", "a}b", "ab"},
		{"{**", "{x", "x"},
		{"a[]b]", "a]", "ax"},
		{"a[!]b]", "ax", "a]"},
		{`{[]\]]`, "{]", "{x"},
		{"[^a{[]", "x", "a"},
		{"[[:alpha:]]ecret", "secret", "1ecret"},
		{"{[[:alpha:]]", "{a", "{1"},
		{"x[^[:digit:][:upper:]_]", "xa", "x_"},
		{"[[:punct:]]", "[", "a"},
		{"[^[:punct:]]", "a", "!"},
		{"[[:graph:]]b", "!b", " b"},
		{`\[[:alpha:]]`, "[a]", "[b]"},
		{`[\[:alpha:]x`, ":x", "zx"},
		{"[:alpha:]", "p", "z"},
	} {
		t.Run(tc.line, func(t *testing.T) {
			dir := t.TempDir()
			test.That(t, os.WriteFile(filepath.Join(dir, ".gitignore"), []byte(tc.line), 0o600), test.ShouldBeNil)

			ignorer, err := mutagenignore.NewIgnorer(parseGitignoreIn(t, dir))
			test.That(t, err, test.ShouldBeNil)

			status, _ := ignorer.Ignore(tc.ignored, false)
			test.That(t, status, test.ShouldEqual, ignore.IgnoreStatusIgnored)

			status, _ = ignorer.Ignore(tc.synced, false)
			test.That(t, status, test.ShouldNotEqual, ignore.IgnoreStatusIgnored)
		})
	}
}

func TestGitignoreBracesAreAlternativesUpToALimit(t *testing.T) {
	const (
		common = "/{src,lib,test}/**/{gen,out}/*.{jpg,jpeg,png,gif,svg,webp}"
		large  = "{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}"
	)

	tooManyGroups := strings.Repeat("{,}", 100) + "b"
	tooManyAlternatives := strings.Repeat("{"+strings.Repeat(",", 1000)+"}", 10) + "b"
	lines := append([]string{common, tooManyGroups, tooManyAlternatives}, slices.Repeat([]string{large}, 100_000)...)

	dir := t.TempDir()
	test.That(t, os.WriteFile(filepath.Join(dir, ".gitignore"), []byte(strings.Join(lines, "\n")), 0o600), test.ShouldBeNil)

	parsed := make(chan []string, 1)

	go func() { parsed <- parseGitignoreIn(t, dir) }()

	select {
	case ignores := <-parsed:
		test.That(t, len(ignores), test.ShouldEqual, len(lines))
		test.That(t, ignores[0], test.ShouldEqual, common)
		test.That(t, ignores[1], test.ShouldEqual, escapeGitignorePattern(tooManyGroups))
		test.That(t, ignores[2], test.ShouldEqual, escapeGitignorePattern(tooManyAlternatives))
		test.That(t, ignores[3], test.ShouldEqual, large)
		test.That(t, ignores[len(ignores)-1], test.ShouldEqual, escapeGitignorePattern(large))
	case <-time.After(time.Minute):
		test.That(t, "still reading .gitignore after a minute", test.ShouldBeEmpty)
	}
}

func TestApplySyncIncludes(t *testing.T) {
	t.Run("no includes returns input unchanged", func(t *testing.T) {
		in := []string{"*.log"}
		test.That(t, applySyncIncludes(in, nil), test.ShouldResemble, in)
	})

	t.Run("appends negations translated to mutagen syntax", func(t *testing.T) {
		got := applySyncIncludes([]string{"*_pb2.py", "gen/**/*"}, []string{"**/*_pb2.py", "gen/**"})
		test.That(t, got, test.ShouldResemble, []string{
			"*_pb2.py", "gen/**/*", "!**/*_pb2.py", "!gen/**/*",
		})
	})

	t.Run("strips a redundant leading bang so includes never double-negate", func(t *testing.T) {
		test.That(t, applySyncIncludes(nil, []string{"!keep.txt"}), test.ShouldResemble, []string{"!keep.txt"})
	})

	t.Run("skips empty entries", func(t *testing.T) {
		test.That(t, applySyncIncludes([]string{"a"}, []string{"", "b"}), test.ShouldResemble, []string{"a", "!b"})
	})

	t.Run("skips a bare bang that would be a negated-empty pattern", func(t *testing.T) {
		test.That(t, applySyncIncludes([]string{"a"}, []string{"!", "b"}), test.ShouldResemble, []string{"a", "!b"})
	})

	t.Run("does not mutate the input slice", func(t *testing.T) {
		in := []string{"*.log"}
		applySyncIncludes(in, []string{"keep.txt"})
		test.That(t, in, test.ShouldResemble, []string{"*.log"})
	})
}

// TestSyncIncludeReincludesGitignoredFile feeds an assembled ignore list
// through mutagen's real ignorer and asserts that a syncInclude override
// re-includes a gitignored generated file for sync while leaving unrelated
// ignores in force. This is the core promise of syncInclude: gitignored for
// git, still synced by graft.
func TestSyncIncludeReincludesGitignoredFile(t *testing.T) {
	ignores := applySyncIncludes([]string{"*_pb2.py", "*.log"}, []string{"**/*_pb2.py"})

	ignorer, err := mutagenignore.NewIgnorer(ignores)
	test.That(t, err, test.ShouldBeNil)

	for _, tc := range []struct {
		path      string
		directory bool
		ignored   bool
	}{
		// Generated protobuf re-included by the override: synced despite .gitignore.
		{"pkg/api/service_pb2.py", false, false},
		{"service_pb2.py", false, false},
		// An unrelated ignore is untouched.
		{"debug.log", false, true},
	} {
		t.Run(tc.path, func(t *testing.T) {
			status, _ := ignorer.Ignore(tc.path, tc.directory)
			test.That(t, status == ignore.IgnoreStatusIgnored, test.ShouldEqual, tc.ignored)
		})
	}
}

func TestStaticAncestorDirs(t *testing.T) {
	for _, tc := range []struct {
		in  string
		out []string
	}{
		{"gen/api/foo_pb2.py", []string{"gen", "gen/api"}},
		{"/gen/foo_pb2.py", []string{"gen"}},
		{"gen/**/*.pb.go", []string{"gen"}},
		{"gen/api/*.pb.go", []string{"gen", "gen/api"}},
		{"**/*_pb2.py", nil},
		{"keep.txt", nil},
		{"!/gen/foo_pb2.py", []string{"gen"}},
	} {
		t.Run(tc.in, func(t *testing.T) {
			test.That(t, staticAncestorDirs(tc.in), test.ShouldResemble, tc.out)
		})
	}
}

// TestShadowedSyncIncludes verifies detection of includes that cannot take
// effect because an ignore prunes an ancestor directory: Mutagen never
// descends into an ignored directory, so the negation beneath it is never
// evaluated. This mirrors git's own "cannot re-include under an excluded
// directory" rule.
func TestShadowedSyncIncludes(t *testing.T) {
	t.Run("direct child under contents-form ignore is not shadowed", func(t *testing.T) {
		// "gen" stays traversable under "gen/**/*", so a direct child re-includes.
		ignores := applySyncIncludes([]string{"gen/**/*"}, []string{"gen/foo_pb2.py"})
		test.That(t, shadowedSyncIncludes(ignores, []string{"gen/foo_pb2.py"}), test.ShouldBeEmpty)
	})

	t.Run("deeply-nested include under contents-form ignore is shadowed", func(t *testing.T) {
		// "gen/**/*" prunes the intermediate "gen/api" directory, so a file
		// two levels down can never be reached.
		ignores := applySyncIncludes([]string{"gen/**/*"}, []string{"gen/api/foo_pb2.py"})
		test.That(t, shadowedSyncIncludes(ignores, []string{"gen/api/foo_pb2.py"}),
			test.ShouldResemble, []string{"gen/api/foo_pb2.py"})
	})

	t.Run("directory-form ignore shadows the include", func(t *testing.T) {
		ignores := applySyncIncludes([]string{"/gen/"}, []string{"/gen/foo_pb2.py"})
		test.That(t, shadowedSyncIncludes(ignores, []string{"/gen/foo_pb2.py"}),
			test.ShouldResemble, []string{"/gen/foo_pb2.py"})
	})

	t.Run("leaf-glob ignore prunes nothing, so no shadow at any depth", func(t *testing.T) {
		ignores := applySyncIncludes([]string{"*_pb2.py"}, []string{"**/*_pb2.py"})
		test.That(t, shadowedSyncIncludes(ignores, []string{"**/*_pb2.py"}), test.ShouldBeEmpty)
	})
}

// TestGitignoreTranslationMatchesGitSemantics feeds translated patterns
// through mutagen's actual ignorer and asserts git-equivalent decisions.
// The patterns are the "generated protobufs" block of a typical .gitignore:
// untranslated, mutagen ignores the *proto directories themselves, never
// descends into them, and the negated re-includes can never apply.
func TestGitignoreTranslationMatchesGitSemantics(t *testing.T) {
	gitignorePatterns := []string{
		"/server/**/*proto/**",
		"!/server/**/*proto/*.proto",
		"!/server/**/*proto/BUILD.bazel",
	}

	translated := make([]string, len(gitignorePatterns))
	for i, p := range gitignorePatterns {
		translated[i] = gitignorePatternToMutagen(p)
	}

	ignorer, err := mutagenignore.NewIgnorer(translated)
	test.That(t, err, test.ShouldBeNil)

	for _, tc := range []struct {
		path      string
		directory bool
		ignored   bool
	}{
		// The directory itself must not be ignored, or mutagen prunes the
		// subtree before the re-includes are consulted.
		{"server/example_server/proto", true, false},
		// Sources re-included by the negations.
		{"server/example_server/proto/internal_api.proto", false, false},
		{"server/example_server/proto/BUILD.bazel", false, false},
		// Generated outputs stay ignored.
		{"server/example_server/proto/internal_api_pb2.py", false, true},
		{"server/example_server/proto/generated", true, true},
		// "*proto" matches neither the "protos" directory nor a "*.proto"
		// leaf file, so nothing under this tree is ignored (matches git).
		{"server/example_server/authzed/protos", true, false},
		{"server/example_server/authzed/protos/BUILD.bazel", false, false},
		{"server/example_server/authzed/protos/authzed/api/v1", true, false},
		{"server/example_server/authzed/protos/authzed/api/v1/core.proto", false, false},
	} {
		t.Run(tc.path, func(t *testing.T) {
			status, _ := ignorer.Ignore(tc.path, tc.directory)
			test.That(t, status == ignore.IgnoreStatusIgnored, test.ShouldEqual, tc.ignored)
		})
	}
}
