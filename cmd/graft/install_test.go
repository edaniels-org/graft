package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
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
cat "$RELEASE/${url##*/}" > "$out"
`

// installScriptCmd returns the command that runs install.sh in the given directory, with a fake release and the given curl.
func installScriptCmd(t *testing.T, shellPath, dir, curl string, args ...string) *exec.Cmd {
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
	test.That(t, os.WriteFile(filepath.Join(binDir, "curl"), []byte(curl), 0o755), test.ShouldBeNil)

	script, err := filepath.Abs("../../scripts/install.sh")
	test.That(t, err, test.ShouldBeNil)

	cmd := exec.CommandContext(t.Context(), shellPath, append([]string{script}, args...)...) //nolint:gosec // our script
	cmd.Dir = dir
	cmd.Env = []string{"HOME=" + dir, "PATH=" + binDir + ":/usr/bin:/bin:/usr/sbin:/sbin", "SHELL=/bin/zsh", "RELEASE=" + release}

	return cmd
}

// runInstallScript runs install.sh with a fake release in the given directory, and returns its output.
func runInstallScript(t *testing.T, shellPath, dir string, args ...string) string {
	t.Helper()

	output, err := installScriptCmd(t, shellPath, dir, fakeCurl, args...).CombinedOutput()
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

func TestInterruptedInstallLeavesNoDownload(t *testing.T) {
	shellPath, err := exec.LookPath("dash")
	if err != nil {
		t.Skip("dash not available on this system")
	}

	dir := t.TempDir()

	// The signal goes to the whole process group of the script, as from a terminal.
	cmd := installScriptCmd(t, shellPath, dir,
		fakeCurl+"case \"$url\" in */graft-*) printf %s \"$out\" > \"$HOME/download\"; kill -TERM 0 ;; esac\n")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	output, err := cmd.CombinedOutput()
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, string(output), test.ShouldContainSubstring, "Downloading graft-")
	test.That(t, string(output), test.ShouldNotContainSubstring, "Verifying")

	// A script that called it only stops on Ctrl-C if the signal ended this one.
	status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
	test.That(t, ok, test.ShouldBeTrue)
	test.That(t, status.Signal(), test.ShouldEqual, syscall.SIGTERM)

	download, err := os.ReadFile(filepath.Join(dir, "download"))
	test.That(t, err, test.ShouldBeNil)

	_, err = os.Stat(filepath.Dir(string(download)))
	test.That(t, os.IsNotExist(err), test.ShouldBeTrue)
}
