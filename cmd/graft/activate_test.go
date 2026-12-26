package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.viam.com/test"
)

const (
	shellZsh  = "zsh"
	shellBash = "bash"
	shellFish = "fish"
)

var testGraftBinary string

// processMain, if a test process sets it in an init function, runs instead of the tests.
var processMain func()

func TestMain(m *testing.M) {
	if processMain != nil {
		processMain()

		return
	}

	dir, err := os.MkdirTemp("", "graft-test-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to create temp dir: %v\n", err)
		os.Exit(1)
	}

	testGraftBinary = filepath.Join(dir, "graft")

	// The shells under test keep their state below a HOME of their own.
	os.Unsetenv("GRAFT_STATE_HOME")
	os.Unsetenv("XDG_STATE_HOME")

	cmd := exec.CommandContext(context.Background(), "go", "build", "-o", testGraftBinary, ".")

	output, err := cmd.CombinedOutput()
	if err != nil {
		os.RemoveAll(dir)
		fmt.Fprintf(os.Stderr, "failed to build graft: %v\n%s\n", err, output)
		os.Exit(1)
	}

	code := m.Run()

	os.RemoveAll(dir)
	os.Exit(code)
}

func shellAvailable(shell string) bool {
	_, err := exec.LookPath(shell)

	return err == nil
}

func TestActivateZsh(t *testing.T) {
	if !shellAvailable("zsh") {
		t.Skip("zsh not available on this system")
	}

	tmpHome := t.TempDir()

	script := fmt.Sprintf(`
autoload -Uz compinit && compinit -u
eval "$(%s activate zsh)"
_graft_precmd

# gr must be an alias for graft
[[ "$(whence -w gr)" == "gr: alias" ]] || { echo "FAIL: gr is not an alias: $(whence -w gr)"; exit 1; }

# completions must be registered for both graft and gr
[[ "${_comps[graft]}" == "_graft" ]] || { echo "FAIL: graft completion not registered, got: ${_comps[graft]}"; exit 2; }
[[ "${_comps[gr]}" == "_graft" ]] || { echo "FAIL: gr completion not registered, got: ${_comps[gr]}"; exit 3; }
`, testGraftBinary)

	cmd := exec.CommandContext(context.Background(), "zsh", "-f", "-c", script)

	cmd.Env = append(os.Environ(), "HOME="+tmpHome)

	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Logf("zsh test output:\n%s", string(output))
	}

	test.That(t, err, test.ShouldBeNil)
}

func TestActivateBash(t *testing.T) {
	if !shellAvailable("bash") {
		t.Skip("bash not available on this system")
	}

	tmpHome := t.TempDir()

	script := fmt.Sprintf(`
eval "$(%s activate bash)"

# gr must be an alias for graft
alias gr &>/dev/null || { echo "FAIL: gr alias not defined"; exit 1; }

# completions must be registered for both graft and gr
complete -p graft 2>/dev/null | grep -q _graft_complete || { echo "FAIL: graft completion not registered"; exit 2; }
complete -p gr 2>/dev/null | grep -q _graft_complete || { echo "FAIL: gr completion not registered"; exit 3; }
`, testGraftBinary)

	cmd := exec.CommandContext(context.Background(), "bash", "--norc", "--noprofile", "-c", script)

	cmd.Env = append(os.Environ(), "HOME="+tmpHome)

	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Logf("bash test output:\n%s", string(output))
	}

	test.That(t, err, test.ShouldBeNil)
}

func TestActivateFish(t *testing.T) {
	if !shellAvailable("fish") {
		t.Skip("fish not available on this system")
	}

	tmpHome := t.TempDir()

	script := fmt.Sprintf(`
%s activate fish | source 2>/dev/null

# gr must be a function wrapping graft
functions -q gr; or begin; echo "FAIL: gr function not defined"; exit 1; end

# completions for gr must wrap graft
complete --command gr | grep -q graft; or begin; echo "FAIL: gr completion not wrapping graft"; exit 2; end
`, testGraftBinary)

	cmd := exec.CommandContext(context.Background(), "fish", "--no-config", "-c", script)

	cmd.Env = append(os.Environ(), "HOME="+tmpHome)

	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Logf("fish test output:\n%s", string(output))
	}

	test.That(t, err, test.ShouldBeNil)
}

func TestActivateUnknownShell(t *testing.T) {
	_, err := generateActivateScript("powershell", "/usr/local/bin/graft")
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, "unknown shell")
}

func TestActivateScriptConnectionPrompt(t *testing.T) {
	exePath := "/usr/local/bin/graft"

	for _, shell := range []string{"zsh", "bash", "fish"} {
		t.Run(shell, func(t *testing.T) {
			script, err := generateActivateScript(shell, exePath)
			test.That(t, err, test.ShouldBeNil)

			// Script reads per-session current_connection file (written by daemon, respects pins + CWD)
			test.That(t, script, test.ShouldContainSubstring, "current_connection")

			// Script should NOT duplicate CWD matching; the daemon handles that
			test.That(t, script, test.ShouldNotContainSubstring, "connection_roots")

			// Script sets GRAFT_CONNECTION env var
			test.That(t, script, test.ShouldContainSubstring, "GRAFT_CONNECTION")

			// Script respects GRAFT_PROMPT_DISABLE opt-out
			test.That(t, script, test.ShouldContainSubstring, "GRAFT_PROMPT_DISABLE")
		})
	}
}

func setupSessionConnFile(t *testing.T, connName string) string {
	t.Helper()

	tmpHome := t.TempDir()
	stateDir := filepath.Join(tmpHome, ".local", "state", "graft", "local", "sessions", "12345")
	test.That(t, os.MkdirAll(filepath.Join(stateDir, "shims"), 0o755), test.ShouldBeNil)
	test.That(t, os.WriteFile(filepath.Join(stateDir, "current_connection"), []byte(connName), 0o600), test.ShouldBeNil)

	return tmpHome
}

func TestActivatePromptReadsCurrentConnectionFile(t *testing.T) {
	for _, shell := range []string{shellZsh, "bash"} {
		t.Run(shell, func(t *testing.T) {
			if !shellAvailable(shell) {
				t.Skipf("%s not available on this system", shell)
			}

			tmpHome := setupSessionConnFile(t, "labos")

			script := fmt.Sprintf(`
eval "$(%s activate %s)"
export GRAFT_SESSION=12345
_graft_resolve_connection
echo "CONNECTION=$GRAFT_CONNECTION"
`, testGraftBinary, shell)

			args := []string{"--norc", "--noprofile", "-c", script}
			if shell == shellZsh {
				args = []string{"-f", "-c", script}
			}

			cmd := exec.CommandContext(context.Background(), shell, args...)

			cmd.Env = append(os.Environ(), "HOME="+tmpHome)

			output, err := cmd.CombinedOutput()
			if err != nil {
				t.Logf("%s test output:\n%s", shell, string(output))
			}

			test.That(t, err, test.ShouldBeNil)
			test.That(t, string(output), test.ShouldContainSubstring, "CONNECTION=labos")
		})
	}

	t.Run("fish", func(t *testing.T) {
		if !shellAvailable("fish") {
			t.Skip("fish not available on this system")
		}

		tmpHome := setupSessionConnFile(t, "labos")

		script := fmt.Sprintf(`
%s activate fish | source 2>/dev/null
set -gx GRAFT_SESSION 12345
function cat; echo "cat: no such file on the remote"; end # as if it was forwarded
_graft_update_connection
echo "CONNECTION=$GRAFT_CONNECTION"
`, testGraftBinary)

		cmd := exec.CommandContext(context.Background(), "fish", "--no-config", "-c", script)

		cmd.Env = append(os.Environ(), "HOME="+tmpHome)

		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Logf("fish test output:\n%s", string(output))
		}

		test.That(t, err, test.ShouldBeNil)
		test.That(t, string(output), test.ShouldContainSubstring, "CONNECTION=labos")
	})
}

func TestActivateScriptConnectionPromptPrefix(t *testing.T) {
	exePath := "/usr/local/bin/graft"

	for _, shell := range []string{"zsh", "bash"} {
		t.Run(shell, func(t *testing.T) {
			script, err := generateActivateScript(shell, exePath)
			test.That(t, err, test.ShouldBeNil)

			// Prompt prefix uses [connection] format
			test.That(t, script, test.ShouldContainSubstring, "GRAFT_CONNECTION")
			test.That(t, script, test.ShouldContainSubstring, "[")
		})
	}

	t.Run("fish", func(t *testing.T) {
		script, err := generateActivateScript("fish", exePath)
		test.That(t, err, test.ShouldBeNil)

		// Fish wraps fish_prompt and outputs [connection] prefix
		test.That(t, script, test.ShouldContainSubstring, "fish_prompt")
		test.That(t, script, test.ShouldContainSubstring, "[$GRAFT_CONNECTION]")
	})
}

func TestActivateScriptWithInstallDirectoryNames(t *testing.T) {
	for _, shell := range []string{shellBash, shellZsh, shellFish} {
		for _, name := range []string{"plain", "with space", "it's", "$(touch pwned)", "; touch pwned"} {
			t.Run(shell+" "+name, func(t *testing.T) {
				shellPath, err := exec.LookPath(shell)
				if err != nil {
					t.Skipf("%s not available on this system", shell)
				}

				dir := t.TempDir()
				installDir := filepath.Join(dir, name)
				script, err := generateActivateScript(shell, filepath.Join(installDir, "graft"))
				test.That(t, err, test.ShouldBeNil)

				cmd := exec.CommandContext(t.Context(), shellPath, "-c", script+"\nprintenv _GC_LOCAL_PATH")
				cmd.Dir = dir
				cmd.Env = append(os.Environ(), "HOME="+dir)
				output, err := cmd.Output()
				test.That(t, err, test.ShouldBeNil)
				test.That(t, string(output), test.ShouldStartWith, installDir+":")

				_, err = os.Stat(filepath.Join(dir, "pwned"))
				test.That(t, os.IsNotExist(err), test.ShouldBeTrue)
			})
		}
	}
}

// activateFakeGraft returns a script that activates a fake graft in shell and defines two commands to run in
// the activated shell. "tool" stands for a command that is local, and that the directory project forwards.
func activateFakeGraft(t *testing.T, shell, home string) string {
	t.Helper()

	binDir := filepath.Join(home, "bin")
	test.That(t, os.MkdirAll(filepath.Join(home, "project"), 0o755), test.ShouldBeNil)
	test.That(t, os.MkdirAll(binDir, 0o755), test.ShouldBeNil)

	// The shell calls graft only if the socket of a daemon exists.
	localDir := filepath.Join(home, "state", "graft", "local")
	test.That(t, os.MkdirAll(localDir, 0o700), test.ShouldBeNil)
	test.That(t, os.WriteFile(filepath.Join(localDir, "graftd.sock"), nil, 0o600), test.ShouldBeNil)

	for name, content := range map[string]string{
		"tool": "echo local",
		"sudo": "echo real sudo",
		// Reconciles the shims like the daemon does. The arguments are report-cwd --pid=<pid> <cwd>.
		"graft": `[ -e "$HOME/silent" ] && exit 1
shims="$HOME/state/graft/local/sessions/${2#--pid=}/shims"
rm -f "$shims/tool"
case "$3" in */project) printf '#!/bin/sh\necho remote\n' > "$shims/tool"; chmod +x "$shims/tool" ;; esac`,
	} {
		path := filepath.Join(binDir, name)
		test.That(t, os.WriteFile(path, []byte("#!/bin/sh\n"+content+"\n"), 0o755), test.ShouldBeNil) //nolint:gosec // must be executable
	}

	script, err := generateActivateScript(shell, filepath.Join(binDir, "graft"))
	test.That(t, err, test.ShouldBeNil)

	scriptPath := filepath.Join(home, "activate")
	test.That(t, os.WriteFile(scriptPath, []byte(script), 0o600), test.ShouldBeNil)

	return ". " + scriptPath
}

func TestActivateCreatesPrivateStateDirectories(t *testing.T) {
	for _, shell := range []string{shellBash, shellZsh, shellFish} {
		t.Run(shell, func(t *testing.T) {
			home := t.TempDir()
			output := runActivatedShell(t, shell, home, "umask 022\n"+activateFakeGraft(t, shell, home)+"\numask")
			test.That(t, strings.TrimSpace(output), test.ShouldEndWith, "022") // the shell keeps its own umask

			info, err := os.Stat(filepath.Join(home, "state", "graft", "local", "sessions"))
			test.That(t, err, test.ShouldBeNil)
			test.That(t, info.Mode().Perm(), test.ShouldEqual, os.FileMode(0o700))
		})
	}
}

func runActivatedShell(t *testing.T, shell, home, script string) string {
	t.Helper()

	shellPath, err := exec.LookPath(shell)
	if err != nil {
		t.Skipf("%s not available on this system", shell)
	}

	cmd := exec.CommandContext(t.Context(), shellPath, "-c", script)
	cmd.Dir = home
	cmd.Env = []string{
		"HOME=" + home, "XDG_STATE_HOME=" + home + "/state", "PATH=" + home + "/bin:/usr/bin:/bin", "INNER_SHELL=" + shellPath, "TERM=dumb",
	}
	output, err := cmd.Output()
	test.That(t, err, test.ShouldBeNil)

	return string(output)
}

func TestActivatedShellUsesShimsOfNewDirectoryAtOnce(t *testing.T) {
	for _, shell := range []string{shellBash, shellZsh, shellFish} {
		t.Run(shell, func(t *testing.T) {
			home := t.TempDir()
			activate := activateFakeGraft(t, shell, home)

			output := runActivatedShell(t, shell, home, activate+"\ntool; cd project && tool; cd .. && tool")
			test.That(t, output, test.ShouldEqual, "local\nremote\nlocal\n")

			output = runActivatedShell(t, shell, home, "cd project\n"+activate+"; tool")
			test.That(t, output, test.ShouldEqual, "remote\n")
		})
	}
}

func TestActivatedShellReportsAgainWithoutAnswer(t *testing.T) {
	for _, shell := range []string{shellBash, shellZsh, shellFish} {
		t.Run(shell, func(t *testing.T) {
			home := t.TempDir()
			activate := activateFakeGraft(t, shell, home)

			// The daemon learns of the home directory after the shell stopped waiting, so going back has to be reported too.
			output := runActivatedShell(t, shell, home, activate+`
cd project && tool
touch ~/silent
cd ..
rm ~/silent
graft report-cwd --pid=$GRAFT_SESSION ~
cd project && tool`)
			test.That(t, output, test.ShouldEqual, "remote\nremote\n")
		})
	}
}

func TestActivatedShellInsideActivatedShell(t *testing.T) {
	for _, shell := range []string{shellBash, shellZsh, shellFish} {
		t.Run(shell, func(t *testing.T) {
			home := t.TempDir()
			activate := activateFakeGraft(t, shell, home)

			// The local commands of the inner shell do not include the shims of the outer one.
			output := runActivatedShell(t, shell, home, activate+`
cd project && tool
$INNER_SHELL -c '`+activate+`
cd .. && tool; printenv _GC_LOCAL_PATH'
true`)
			// The startup files of a system can add more to the PATH.
			test.That(t, output, test.ShouldStartWith, "remote\nlocal\n"+home+"/bin:/usr/bin:/bin")
			test.That(t, strings.Count(output, home), test.ShouldEqual, 1)

			// The daemon learns from each activation that the folder is in use.
			markers, err := filepath.Glob(filepath.Join(home, "state/graft/local/sessions/*/activated"))
			test.That(t, err, test.ShouldBeNil)
			test.That(t, len(markers), test.ShouldEqual, 2)
		})
	}
}

func TestActivationRunsNoForwardedCommands(t *testing.T) {
	for _, shell := range []string{shellBash, shellZsh, shellFish} {
		t.Run(shell, func(t *testing.T) {
			home := t.TempDir()
			activate := activateFakeGraft(t, shell, home)

			forwarded := filepath.Join(home, "forwarded")
			test.That(t, os.Mkdir(forwarded, 0o700), test.ShouldBeNil)

			for _, name := range []string{"printenv", "mkdir", "touch", "sh"} {
				script := "#!/bin/sh\necho ${0##*/} >> ~/ran\n"
				test.That(t, os.WriteFile(filepath.Join(forwarded, name), []byte(script), 0o700), test.ShouldBeNil) //nolint:gosec
			}

			output := runActivatedShell(t, shell, home, activate+`
cp ~/forwarded/* $_GC_SHIMS_PATH
$INNER_SHELL -c '`+activate+`
cat ~/ran; test -e $_GC_SHIMS_PATH/../activated && echo activated'`)
			test.That(t, output, test.ShouldEqual, "activated\n")
		})
	}
}
