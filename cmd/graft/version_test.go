package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.viam.com/test"
)

func TestVersionBinaryOutput(t *testing.T) {
	if gitPath, err := os.Stat(filepath.Join("..", "..", ".git")); err == nil && !gitPath.IsDir() {
		t.Skip("go build records no revision in a git worktree")
	}

	// Run graft --version; urfave/cli prints "graft version <ver>\n" to stdout.
	out, err := exec.CommandContext(t.Context(), testGraftBinary, "--version").CombinedOutput()
	test.That(t, err, test.ShouldBeNil)

	line := strings.TrimSpace(string(out))
	test.That(t, line, test.ShouldContainSubstring, "version")

	ver := strings.TrimSpace(strings.SplitN(line, "version", 2)[1])

	// versionString() has two paths depending on whether `go build` embeds a real
	// tagged version or "(devel)":
	//   - Tagged build:   "v0.1.4" or "v0.1.4+dirty"  (version returned as-is)
	//   - Untagged build: "dev-<7-char-hash>[-dirty]"  (VCS revision fallback)
	isDevBuild := strings.HasPrefix(ver, "dev-")
	if !isDevBuild {
		test.That(t, ver, test.ShouldStartWith, "v")
	}

	if _, lookupErr := exec.LookPath("git"); lookupErr != nil {
		t.Log("git not available, skipping commit hash and dirty assertions")

		return
	}

	revOut, err := exec.CommandContext(t.Context(), "git", "rev-parse", "HEAD").Output()
	test.That(t, err, test.ShouldBeNil)

	rev := strings.TrimSpace(string(revOut))
	if isDevBuild {
		if len(rev) > 7 {
			rev = rev[:7]
		}

		test.That(t, ver, test.ShouldContainSubstring, rev)
	}

	// Check dirty state matches.
	diffOut, diffErr := exec.CommandContext(t.Context(), "git", "status", "--porcelain").Output()
	_ = diffErr
	dirty := len(strings.TrimSpace(string(diffOut))) > 0

	dirtySuffix := "+dirty"
	if isDevBuild {
		dirtySuffix = "-dirty"
	}

	if dirty {
		test.That(t, ver, test.ShouldEndWith, dirtySuffix)
	} else {
		test.That(t, ver, test.ShouldNotEndWith, dirtySuffix)
	}
}
