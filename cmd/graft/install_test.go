package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	"go.viam.com/test"
)

// fakeCurl serves the files of the folder $RELEASE by their names.
const fakeCurl = `#!/bin/sh
out=/dev/stdout
while [ $# -gt 0 ]; do
  case "$1" in -o) out="$2"; shift ;; *) url="$1" ;; esac
  shift
done
exec cat "$RELEASE/${url##*/}" > "$out"
`

// runInstallScript runs install.sh with a fake release in the given directory, and returns its output.
func runInstallScript(t *testing.T, shellPath, dir string, args ...string) string {
	t.Helper()

	platform := runtime.GOOS + "-" + runtime.GOARCH
	if platform == "darwin-amd64" {
		t.Skip("there are no releases for this platform")
	}

	release, binDir := t.TempDir(), t.TempDir()
	binary := []byte("#!/bin/sh\necho this is graft\n")
	checksums := fmt.Sprintf("%x  graft-%s\n", sha256.Sum256(binary), platform)

	test.That(t, os.WriteFile(filepath.Join(release, "graft-"+platform), binary, 0o600), test.ShouldBeNil)
	test.That(t, os.WriteFile(filepath.Join(release, "checksums.txt"), []byte(checksums), 0o600), test.ShouldBeNil)
	test.That(t, os.WriteFile(filepath.Join(release, "version.txt"), []byte("v1.0.0\n"), 0o600), test.ShouldBeNil)
	//nolint:gosec // must be executable
	test.That(t, os.WriteFile(filepath.Join(binDir, "curl"), []byte(fakeCurl), 0o755), test.ShouldBeNil)

	script, err := filepath.Abs("../../scripts/install.sh")
	test.That(t, err, test.ShouldBeNil)

	cmd := exec.CommandContext(t.Context(), shellPath, append([]string{script}, args...)...) //nolint:gosec // our script
	cmd.Dir = dir
	cmd.Env = []string{"HOME=" + dir, "PATH=" + binDir + ":/usr/bin:/bin:/usr/sbin:/sbin", "SHELL=/bin/zsh", "RELEASE=" + release}
	output, err := cmd.CombinedOutput()
	test.That(t, err, test.ShouldBeNil)

	return string(output)
}

func TestInstallScript(t *testing.T) {
	for _, shell := range []string{"sh", "dash", shellBash, shellZsh} {
		t.Run(shell, func(t *testing.T) {
			shellPath, err := exec.LookPath(shell)
			if err != nil {
				t.Skipf("%s not available on this system", shell)
			}

			dir, err := filepath.EvalSymlinks(t.TempDir())
			test.That(t, err, test.ShouldBeNil)

			grPath := filepath.Join(dir, "my bin", "gr")

			output := runInstallScript(t, shellPath, dir, "--install-dir", "./my bin")
			test.That(t, output, test.ShouldContainSubstring, `export PATH="$HOME/my bin:$PATH"`)

			grOutput, err := exec.CommandContext(t.Context(), grPath).Output()
			test.That(t, err, test.ShouldBeNil)
			test.That(t, string(grOutput), test.ShouldEqual, "this is graft\n")

			// A gr of the user stays.
			test.That(t, os.Remove(grPath), test.ShouldBeNil)
			test.That(t, os.WriteFile(grPath, []byte("mine"), 0o600), test.ShouldBeNil)

			output = runInstallScript(t, shellPath, dir, "--install-dir", "./my bin")
			test.That(t, output, test.ShouldContainSubstring, "Not linking gr to graft")

			content, err := os.ReadFile(grPath)
			test.That(t, err, test.ShouldBeNil)
			test.That(t, string(content), test.ShouldEqual, "mine")
		})
	}
}
