package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.viam.com/test"
)

const (
	activateZsh  = `eval "$(graft activate zsh)"` + "\n"
	activateBash = `eval "$(graft activate bash)"` + "\n"
)

// runInteractiveShell starts an interactive shell with the given startup file and types input into it. It returns
// what the shell and its commands print, prompts included. The command show prints the variables that graft run
// would pass on, and conn sets the connection of the shell.
func runInteractiveShell(t *testing.T, shell, startupFile, input string) string {
	t.Helper()

	shellPath, err := exec.LookPath(shell)
	if err != nil {
		t.Skipf("%s not available on this system", shell)
	}

	home := t.TempDir()
	binDir := filepath.Join(home, "bin")
	test.That(t, os.Mkdir(binDir, 0o755), test.ShouldBeNil)
	test.That(t, os.Symlink(testGraftBinary, filepath.Join(binDir, "graft")), test.ShouldBeNil)

	for name, content := range map[string]string{
		"show": `echo "inline=[$__INLINE_VARS]"`,
		"conn": `printf %s "$1" > "$HOME/.local/state/graft/local/sessions/$GRAFT_SESSION/current_connection"`,
	} {
		//nolint:gosec // must be executable
		test.That(t, os.WriteFile(filepath.Join(binDir, name), []byte("#!/bin/sh\n"+content+"\n"), 0o755), test.ShouldBeNil)
	}

	test.That(t, os.WriteFile(filepath.Join(home, "."+shell+"rc"), []byte(startupFile), 0o600), test.ShouldBeNil)

	args := []string{"-i"}
	if shell == shellZsh {
		args = append(args, "-d") // the startup files of some systems load compinit
	}

	cmd := exec.CommandContext(t.Context(), shellPath, args...)
	cmd.Dir = home
	cmd.Env = []string{"HOME=" + home, "PATH=" + binDir + ":/usr/bin:/bin", "TERM=dumb", "BASH_SILENCE_DEPRECATION_WARNING=1"}
	cmd.Stdin = strings.NewReader(input)

	output, err := cmd.CombinedOutput()
	test.That(t, err, test.ShouldBeNil)

	return string(output)
}

func TestActivateLeavesStateBetweenCommandsAlone(t *testing.T) {
	commands := `sh -c 'exit 7'
echo alpha beta
echo "last=[$_]"
`

	t.Run(shellBash, func(t *testing.T) {
		output := runInteractiveShell(t, shellBash, `PROMPT_COMMAND='echo "hook=$?"'
trap 'echo failed' ERR
`+activateBash, commands+`[[ abc =~ b(c) ]]
A=1 true
echo "match=[${BASH_REMATCH[1]}]"
`)
		test.That(t, output, test.ShouldContainSubstring, "hook=7")
		test.That(t, output, test.ShouldContainSubstring, "last=[beta]")
		test.That(t, output, test.ShouldContainSubstring, "match=[c]")
		test.That(t, strings.Count(output, "\nfailed\n"), test.ShouldEqual, 1)
	})

	t.Run(shellZsh, func(t *testing.T) {
		output := runInteractiveShell(t, shellZsh, `precmd() { echo "hook=$?" }
`+activateZsh, commands+`[[ abc =~ "b(c)" ]]
A=1 true
echo "match=[$match[1]]"
`)
		test.That(t, output, test.ShouldContainSubstring, "hook=7")
		test.That(t, output, test.ShouldContainSubstring, "last=[beta]")
		test.That(t, output, test.ShouldContainSubstring, "match=[c]")
	})

	t.Run(shellFish, func(t *testing.T) {
		home := t.TempDir()
		output := runActivatedShell(t, shellFish, home, `function fish_prompt; echo "hook=$pipestatus"; end
`+activateFakeGraft(t, shellFish, home)+`
false | true | sh -c 'exit 7'
fish_prompt`)
		test.That(t, output, test.ShouldEqual, "hook=1 0 7\n")
	})
}

// With extdebug, bash skips a command if the DEBUG trap returns an error.
func TestActivateKeepsDebugTrap(t *testing.T) {
	output := runInteractiveShell(t, shellBash, `shopt -s extdebug
refuse() { [[ "$BASH_COMMAND" != "echo refused" ]]; }
trap refuse DEBUG
`+activateBash, "false\necho refused\nfalse\necho allowed\n")
	test.That(t, output, test.ShouldNotContainSubstring, "\nrefused\n")
	test.That(t, output, test.ShouldContainSubstring, "allowed\n")
}

func TestInlineVariablesOfTypedCommands(t *testing.T) {
	commands := `A=1 show
echo; show
A="1 2" B='3 4' show C=5
true; D=1 show
true && E=1 show
 F=1 show
`
	want := []string{"[A]", "[]", "[A,B]", "[D]", "[E]", "[F]"}

	check := func(t *testing.T, output string) {
		t.Helper()

		var got []string

		for line := range strings.Lines(output) {
			if _, vars, ok := strings.Cut(line, "inline=["); ok {
				got = append(got, "["+strings.TrimSpace(vars))
			}
		}

		test.That(t, got, test.ShouldResemble, want)
	}

	t.Run(shellBash, func(t *testing.T) {
		check(t, runInteractiveShell(t, shellBash, "HISTCONTROL=ignoreboth\nPROMPT_COMMAND=true\n"+activateBash, commands))
	})

	t.Run(shellZsh, func(t *testing.T) {
		check(t, runInteractiveShell(t, shellZsh, activateZsh, commands))
	})

	t.Run(shellFish, func(t *testing.T) {
		home := t.TempDir()

		var script strings.Builder
		script.WriteString(activateFakeGraft(t, shellFish, home) + "\n")

		for line := range strings.Lines(commands) {
			script.WriteString("emit fish_preexec '" + strings.ReplaceAll(strings.TrimRight(line, "\n"), "'", `\'`) + "'\n" +
				`echo "inline=[$__INLINE_VARS]"` + "\n")
		}

		check(t, runActivatedShell(t, shellFish, home, script.String()))
	})
}

func TestActivatedBashKeepsRememberedCommands(t *testing.T) {
	output := runInteractiveShell(t, shellBash, activateBash, "hash -p /bin/echo remembered; remembered found\n")
	test.That(t, output, test.ShouldContainSubstring, "\nfound\n")
}

// Tools such as bash-preexec install themselves from PROMPT_COMMAND, and treat it as one string from then on.
func TestActivateKeepsPromptCommandInOnePiece(t *testing.T) {
	output := runInteractiveShell(t, shellBash, "PROMPT_COMMAND='echo first'\n"+activateBash+
		"PROMPT_COMMAND=\"$PROMPT_COMMAND; echo last\"\n", "true\n")
	test.That(t, output, test.ShouldContainSubstring, "first\nlast\n")
	test.That(t, output, test.ShouldNotContainSubstring, "last\nfirst")
}

// Pasted tokens and certificates are long, and a value is read in pieces of 2000 characters.
func TestLongInlineValuesInBash(t *testing.T) {
	long := strings.Repeat("x", 1999) + `\ ` + strings.Repeat("y", 50_000)

	output := runInteractiveShell(t, shellBash, activateBash,
		"A="+long+" B='"+strings.Repeat("z ", 1200)+"' C=$(echo a b) show\n")
	test.That(t, output, test.ShouldContainSubstring, "\ninline=[A,B,C]\n")
}

// The input activates twice, and puts text in front of the prompt as a Python environment does.
func TestActivatedPromptShowsConnectionOnce(t *testing.T) {
	const name = "a%m$(echo b)`echo c`"

	commands := `conn 'a%m$(echo b)` + "`echo c`" + `'
PS1="(venv) $PS1"
conn other
true
echo "path=[$PATH]"
`

	check := func(t *testing.T, output string) {
		t.Helper()

		test.That(t, output, test.ShouldContainSubstring, "["+name+"] P> ")
		test.That(t, output, test.ShouldContainSubstring, "(venv) ["+name+"] P> ")
		test.That(t, output, test.ShouldContainSubstring, "(venv) [other] P> ")
		test.That(t, output, test.ShouldNotContainSubstring, "] [")
		test.That(t, output, test.ShouldNotContainSubstring, "] (venv)")
		test.That(t, output, test.ShouldNotContainSubstring, "GRAFT_CONNECTION")
		test.That(t, strings.Count(output, "/bin:/usr/bin:/bin]"), test.ShouldEqual, 1)
		test.That(t, output, test.ShouldNotContainSubstring, "graft-test")
	}

	for description, options := range map[string]string{
		"plain zsh":             "",
		"zsh with prompt_subst": "setopt prompt_subst\n",
		// This option is set after graft's hook and before the prompt.
		"zsh with a late prompt_subst": "late() { setopt prompt_subst; }; precmd_functions+=(late)\n",
	} {
		t.Run(description, func(t *testing.T) {
			check(t, runInteractiveShell(t, shellZsh, "PS1='P> '\n"+activateZsh+activateZsh+options, commands))
		})
	}

	t.Run(shellBash, func(t *testing.T) {
		check(t, runInteractiveShell(t, shellBash, "PS1='P> '\n"+activateBash+activateBash, commands))
	})

	t.Run(shellFish, func(t *testing.T) {
		home := t.TempDir()
		activate := activateFakeGraft(t, shellFish, home)
		output := runActivatedShell(t, shellFish, home, `function fish_prompt; printf 'P> '; end
`+activate+`
set -gx GRAFT_CONNECTION dev
functions -c fish_prompt _old_fish_prompt
function fish_prompt; printf '(venv) '; _old_fish_prompt; end
fish_prompt; echo
`+activate+`
set -gx GRAFT_CONNECTION dev
fish_prompt`)
		test.That(t, output, test.ShouldEqual, "(venv) [dev] P> \n[dev] P> ")
	})
}

func TestCompletionInShellWithoutCompletionSetup(t *testing.T) {
	t.Run(shellZsh, func(t *testing.T) {
		output := runInteractiveShell(t, shellZsh, activateZsh, "compctl\n")
		test.That(t, output, test.ShouldNotContainSubstring, "not found")
		test.That(t, output, test.ShouldContainSubstring, "gr -K _graft_compctl")
	})

	t.Run(shellBash, func(t *testing.T) {
		output := runInteractiveShell(t, shellBash, activateBash, `COMP_LINE='graft sta'; COMP_POINT=9; COMP_TYPE=9
_graft_complete
echo "completed=[${COMPREPLY[*]}]"
`)
		test.That(t, output, test.ShouldContainSubstring, "completed=[status]")
	})
}

func TestCompletionRunsNothingOfTheLine(t *testing.T) {
	// Each of these would make a file. The end of the first two is still completed, and the start of the value in the third
	// goes another way.
	const lines = `
complete_line 'graft sync "$(touch made1)" ` + "`touch made2`" + ` >made3 <(touch made4) --dest'
complete_line '$HOME/bin/graft sync {made5,made6} --dest'
complete_line 'graft sync --dest-dir=$(:>made7)='
`

	for shell, startupFile := range map[string]string{
		shellBash: activateBash + `complete_line() { COMP_LINE="$1"; COMP_POINT=${#COMP_LINE}; COMP_TYPE=9
_graft_complete; echo "completed=[${COMPREPLY[*]}]"; }
`,
		shellZsh: activateZsh + `autoload -Uz compinit; compinit -u -D
_describe () { echo "completed=[$completions]"; }
complete_line() { words=(${(z)1}); CURRENT=$#words; _graft; }
`,
	} {
		t.Run(shell, func(t *testing.T) {
			output := runInteractiveShell(t, shell, startupFile+lines, "ls\n")
			test.That(t, strings.Count(output, "completed=[--dest-dir"), test.ShouldEqual, 2)
			test.That(t, output, test.ShouldNotContainSubstring, "made")
		})
	}

	test.That(t, generateCompletion(shellFish, "graft"), test.ShouldNotContainSubstring, "(eval")

	t.Run(shellFish, func(t *testing.T) {
		home := t.TempDir()
		output := runActivatedShell(t, shellFish, home, testGraftBinary+` activate fish | source
function env; end # as if it was forwarded
function complete_line; echo "completed=["(complete -C $argv[1] | string replace -r '\t.*' '')"]"; end
`+lines)
		test.That(t, strings.Count(output, "completed=[--dest-dir]"), test.ShouldEqual, 2)

		made, err := filepath.Glob(filepath.Join(home, "made*"))
		test.That(t, err, test.ShouldBeNil)
		test.That(t, made, test.ShouldBeEmpty)
	})
}

func TestActivateKeepsAnotherGr(t *testing.T) {
	for shell, activate := range map[string]string{shellBash: activateBash, shellZsh: activateZsh} {
		t.Run(shell, func(t *testing.T) {
			output := runInteractiveShell(t, shell, "alias gr='echo mine'\n"+activate, "gr remote\n")
			test.That(t, output, test.ShouldContainSubstring, "mine remote")
		})
	}
}
