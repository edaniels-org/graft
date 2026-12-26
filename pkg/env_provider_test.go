package graft

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.viam.com/test"
)

const testMisePath = "/usr/bin/mise"

type mockEnvProvider struct {
	detected   bool
	cfgFiles   []string
	captureEnv func(ctx context.Context, dir string) ([]string, error)
	captures   int
}

func (m *mockEnvProvider) Detect() bool          { return m.detected }
func (m *mockEnvProvider) ConfigFiles() []string { return m.cfgFiles }

func (m *mockEnvProvider) CaptureEnv(ctx context.Context, dir string) ([]string, error) {
	m.captures++

	if m.captureEnv != nil {
		return m.captureEnv(ctx, dir)
	}

	return nil, nil
}

func TestParseMiseOutput(t *testing.T) {
	t.Run("standard output", func(t *testing.T) {
		output := `export FOO=bar
export PATH=/mise/bin:/usr/bin
export BAZ="hello world"
`
		env := parseMiseOutput(output)
		test.That(t, len(env), test.ShouldEqual, 3)
		test.That(t, env[0], test.ShouldEqual, "FOO=bar")
		test.That(t, env[1], test.ShouldEqual, "PATH=/mise/bin:/usr/bin")
		test.That(t, env[2], test.ShouldEqual, "BAZ=hello world")
	})

	t.Run("empty output", func(t *testing.T) {
		test.That(t, parseMiseOutput(""), test.ShouldBeNil)
	})

	t.Run("non-export lines ignored", func(t *testing.T) {
		output := "# comment\nexport FOO=bar\nsome other line\n"
		env := parseMiseOutput(output)
		test.That(t, len(env), test.ShouldEqual, 1)
		test.That(t, env[0], test.ShouldEqual, "FOO=bar")
	})

	t.Run("quoted values", func(t *testing.T) {
		env := parseMiseOutput("export A='bar baz'\nexport B=\"bar'baz\"\n")
		test.That(t, len(env), test.ShouldEqual, 2)
		test.That(t, env[0], test.ShouldEqual, "A=bar baz")
		test.That(t, env[1], test.ShouldEqual, "B=bar'baz")
	})

	t.Run("value containing equals", func(t *testing.T) {
		env := parseMiseOutput("export URL=postgres://host/db?opt=val\n")
		test.That(t, len(env), test.ShouldEqual, 1)
		test.That(t, env[0], test.ShouldEqual, "URL=postgres://host/db?opt=val")
	})

	t.Run("mismatched quotes not stripped", func(t *testing.T) {
		env := parseMiseOutput("export FOO=\"bar'\n")
		test.That(t, env[0], test.ShouldEqual, "FOO=\"bar'")
	})
}

func TestMiseEnvProvider_Detect(t *testing.T) {
	notInstalled := &miseEnvProvider{
		lookPath: func(string) (string, error) {
			return "", &os.PathError{Op: "lookpath", Path: "mise", Err: os.ErrNotExist}
		},
	}
	test.That(t, notInstalled.Detect(), test.ShouldBeFalse)

	installed := &miseEnvProvider{
		lookPath: func(string) (string, error) { return testMisePath, nil },
	}
	test.That(t, installed.Detect(), test.ShouldBeTrue)
}

func TestMiseEnvProviderWithBackgroundProcess(t *testing.T) {
	binDir := t.TempDir()
	script := "#!/bin/sh\n" + leaveProcessScript + "\necho export PATH=/mise/bin\n"
	test.That(t, os.WriteFile(filepath.Join(binDir, "mise"), []byte(script), 0o700), test.ShouldBeNil) //nolint:gosec // executable
	t.Setenv("PATH", binDir)

	countLeft := trackLeftProcesses(t)
	eps := NewEnvProviderSetWithProviders(&miseEnvProvider{})
	discovered := eps.DiscoverExtraSearchPaths(t.Context(), []string{binDir})

	test.That(t, countLeft(), test.ShouldEqual, 1)
	test.That(t, discovered[binDir], test.ShouldResemble, []string{"/mise/bin"})
	test.That(t, time.Until(eps.cache[binDir].next), test.ShouldBeGreaterThan, leftProcessInterval/2)
}

func TestExtractPATHDirs(t *testing.T) {
	dirs := extractPATHDirs([]string{"FOO=bar", "PATH=/a:/b:/c", "BAZ=qux"})
	test.That(t, len(dirs), test.ShouldEqual, 3)
	test.That(t, dirs[0], test.ShouldEqual, "/a")
	test.That(t, dirs[1], test.ShouldEqual, "/b")
	test.That(t, dirs[2], test.ShouldEqual, "/c")

	test.That(t, extractPATHDirs([]string{"FOO=bar"}), test.ShouldBeNil)
	test.That(t, extractPATHDirs(nil), test.ShouldBeNil)
}

func TestEnvProviderSet_NoProviders(t *testing.T) {
	eps := NewEnvProviderSetWithProviders()

	discovered := eps.DiscoverExtraSearchPaths(context.Background(), []string{"/some/dir"})
	test.That(t, discovered, test.ShouldBeEmpty)
	test.That(t, eps.ShellHookPrefix("/bin/bash"), test.ShouldEqual, "")
	test.That(t, eps.TrustEnv(), test.ShouldBeNil)
}

func TestEnvProviderSet_UndetectedProviders(t *testing.T) {
	eps := NewEnvProviderSetWithProviders(&mockEnvProvider{detected: false, cfgFiles: []string{".mockrc"}})
	test.That(t, len(eps.providers), test.ShouldEqual, 0)
}

func TestEnvProviderSet_RefreshRecapturesOnMtimeChange(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, ".mockrc")
	test.That(t, os.WriteFile(cfgPath, []byte("config"), 0o600), test.ShouldBeNil)

	callCount := 0
	mock := &mockEnvProvider{
		detected: true,
		cfgFiles: []string{".mockrc"},
		captureEnv: func(_ context.Context, _ string) ([]string, error) {
			callCount++

			if callCount == 3 {
				return nil, context.DeadlineExceeded
			}

			return []string{"PATH=" + fmt.Sprintf("FOO_%d:BAR", callCount)}, nil
		},
	}

	eps := NewEnvProviderSetWithProviders(mock)
	ctx := context.Background()

	_ = eps.DiscoverExtraSearchPaths(ctx, []string{tmpDir})

	test.That(t, mock.captures, test.ShouldEqual, 1)

	// Same mtime - skipped.
	_ = eps.DiscoverExtraSearchPaths(ctx, []string{tmpDir})

	test.That(t, mock.captures, test.ShouldEqual, 1)

	// Touch config - recaptures.
	test.That(t, os.Chtimes(cfgPath, time.Now().Add(time.Second), time.Now().Add(time.Second)), test.ShouldBeNil)

	discovered := eps.DiscoverExtraSearchPaths(ctx, []string{tmpDir})

	test.That(t, mock.captures, test.ShouldEqual, 2)

	test.That(t, discovered, test.ShouldResemble, map[string][]string{
		tmpDir: {"FOO_2", "BAR"},
	})

	// A failed capture keeps the last result and is retried without another change.
	test.That(t, os.Chtimes(cfgPath, time.Now().Add(time.Minute), time.Now().Add(time.Minute)), test.ShouldBeNil)
	test.That(t, eps.DiscoverExtraSearchPaths(ctx, []string{tmpDir}), test.ShouldResemble, discovered)
	test.That(t, time.Until(eps.cache[tmpDir].next), test.ShouldBeBetween, 0, time.Minute)

	eps.cache[tmpDir].next = time.Now()

	test.That(t, eps.DiscoverExtraSearchPaths(ctx, []string{tmpDir})[tmpDir], test.ShouldResemble, []string{"FOO_4", "BAR"})
}

func TestEnvProviderSet_RefreshRemovesDeletedConfig(t *testing.T) {
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, ".mockrc")
	test.That(t, os.WriteFile(cfgPath, []byte("config"), 0o600), test.ShouldBeNil)

	mock := &mockEnvProvider{
		detected: true,
		cfgFiles: []string{".mockrc"},
		captureEnv: func(_ context.Context, _ string) ([]string, error) {
			return []string{"PATH=FOO"}, nil
		},
	}

	eps := NewEnvProviderSetWithProviders(mock)
	ctx := context.Background()

	discovered := eps.DiscoverExtraSearchPaths(ctx, []string{tmpDir})
	test.That(t, discovered[tmpDir], test.ShouldHaveLength, 1)

	test.That(t, os.Remove(cfgPath), test.ShouldBeNil)

	discovered = eps.DiscoverExtraSearchPaths(ctx, []string{tmpDir})

	mock.captureEnv = func(_ context.Context, _ string) ([]string, error) { return nil, nil }

	test.That(t, discovered[tmpDir], test.ShouldHaveLength, 0)
}

func TestShellHookPrefix(t *testing.T) {
	provider := &miseEnvProvider{
		lookPath: func(string) (string, error) { return testMisePath, nil },
	}

	eps := NewEnvProviderSetWithProviders(provider)
	prefix := eps.ShellHookPrefix("/bin/bash")
	test.That(t, prefix, test.ShouldContainSubstring, "trap")
	test.That(t, prefix, test.ShouldContainSubstring, "DEBUG")
	test.That(t, prefix, test.ShouldContainSubstring, `mise hook-env -s bash`)

	// Fish does not run a command that has the hook of another shell in front.
	test.That(t, eps.ShellHookPrefix("/usr/bin/fish"), test.ShouldBeEmpty)

	// With trusted roots.
	eps.DiscoverExtraSearchPaths(t.Context(), []string{"/project/root"})
	prefix = eps.ShellHookPrefix("/bin/bash")
	test.That(t, prefix, test.ShouldContainSubstring, "MISE_TRUSTED_CONFIG_PATHS=/project/root")
}

// A signal goes to the whole process group of a command, and the command then ends like the same script does in its shell
// without graft.
func TestCommandExitStatusAfterSignal(t *testing.T) {
	binDir := t.TempDir()
	test.That(t, os.WriteFile(filepath.Join(binDir, "mise"), []byte("#!/bin/sh\necho \"export HOOK_DIR=$PWD\"\n"), ExecFilePerms),
		test.ShouldBeNil)
	// Perl can handle a SIGINT that is ignored when it starts, as it is for a program in the background. The server waits for
	// the lock of its file before it ends.
	serverPath := filepath.Join(binDir, "server")
	test.That(t, os.WriteFile(serverPath, []byte(`#!/usr/bin/perl
$| = 1;
sub signaled { open(my $server, "<", $0) or die "open: $!"; flock($server, 1) or die "lock: $!" }
$SIG{INT} = $SIG{TERM} = sub {
	signaled();
	if ($ARGV[0] eq "INT") { $SIG{INT} = "DEFAULT"; kill INT => $$; return }
	print "x" x $ARGV[1] if $ARGV[1];
	exit $ARGV[0];
};
$SIG{USR1} = sub { signaled(); exit 9 };
print STDERR "up\n";
sleep 1 while 1;
`), ExecFilePerms), test.ShouldBeNil)

	server, err := os.Open(serverPath)
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(func() { server.Close() })

	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	for _, shellPath := range slices.Compact(append(findShellPaths(t, "bash", "zsh"), "/bin/bash")) {
		for _, hook := range slices.Compact([]string{"", NewEnvProviderSet().ShellHookPrefix(shellPath)}) {
			for _, tc := range []struct {
				name, script string
				// signals are sent one after the other, each once the script has printed "up" to stderr again.
				signals    []string
				output     string
				exitStatus int
			}{
				{"killed half-way", "server 0; echo second", []string{SignalTerminate}, "", 143},
				{"program with a status of its own", "server 42; echo second", []string{SignalTerminate}, "", 143},
				{"last program", "server 42", []string{SignalTerminate}, "", 42},
				{"program that ends from SIGINT", "server INT; echo second", []string{SignalInterrupt}, "", 130},
				{"waiting builtin", "echo up >&2; read line", []string{SignalTerminate}, "", 143},
				{"background program", "server 0 & wait", []string{SignalTerminate}, "", 143},
				{"output read by the shell", "out=$(server 0 200000); echo second", []string{SignalTerminate}, "", 143},
				{"TERM trap", "trap 'echo cleanup; exit 5' TERM; server 42", []string{SignalTerminate}, "cleanup\n", 5},
				{"TERM trap, background", "trap 'kill -9 $!; echo cleanup; exit 5' TERM; server 0 & wait", []string{SignalTerminate}, "cleanup\n", 5},
				{"EXIT trap", "trap 'echo cleanup' EXIT; echo up >&2; read line", []string{SignalTerminate}, "cleanup\n", 143},
				{"USR1 trap", "trap 'echo reload' USR1; server 0; echo second", []string{SignalUser1}, "reload\nsecond\n", 0},
				{"USR1 trap in the background", "trap 'echo reload' USR1; server 0 & wait; echo second", []string{SignalUser1}, "reload\nsecond\n", 0},
				{
					"second signal", "trap : TERM; server 0; trap - TERM; echo next; server 0; echo second",
					[]string{SignalTerminate, SignalTerminate},
					"next\n", 143,
				},
			} {
				if strings.HasSuffix(shellPath, "zsh") && tc.name == "EXIT trap" {
					continue // zsh does not run it after a signal
				}

				t.Run(fmt.Sprintf("%s hook=%t %s", shellPath, hook != "", tc.name), func(t *testing.T) {
					cmd, err := ExecuteLocalCommand(t.Context(),
						makeCommandWrappedInShell(shellPath, "/", tc.script, nil, false, hook), nil, true, true)
					test.That(t, err, test.ShouldBeNil)
					t.Cleanup(cmd.Release)

					for _, signal := range tc.signals {
						_, err = io.ReadFull(cmd.Stderr(), make([]byte, len("up\n")))
						test.That(t, err, test.ShouldBeNil)
						waitForSleepingShell(t, cmd.PID(), tc.name == "waiting builtin" || tc.name == "EXIT trap")
						logGroup(t, cmd.PID(), "before "+signal)

						// macOS signals the processes of a group one after the other, so the shell could see the server end
						// before it gets the signal itself. Linux signals them all at once.
						if runtime.GOOS == osDarwin {
							test.That(t, syscall.Flock(int(server.Fd()), syscall.LOCK_EX), test.ShouldBeNil)
						}

						err = cmd.Signal(signal)

						if runtime.GOOS == osDarwin {
							test.That(t, syscall.Flock(int(server.Fd()), syscall.LOCK_UN), test.ShouldBeNil)
						}

						test.That(t, err, test.ShouldBeNil)
						logGroup(t, cmd.PID(), "after "+signal)
					}

					output, err := io.ReadAll(cmd.Stdout())
					test.That(t, err, test.ShouldBeNil)
					logGroup(t, cmd.PID(), fmt.Sprintf("after the output %q", output))
					test.That(t, string(output), test.ShouldEqual, tc.output)

					exitStatus, err := cmd.Wait()
					test.That(t, err, test.ShouldBeNil)
					test.That(t, exitStatus, test.ShouldEqual, tc.exitStatus)
				})
			}
		}
	}
}

// logGroup logs the processes of a group for a test that fails, with the signals that each has blocked, ignores or handles.
func logGroup(t *testing.T, pgid int, when string) {
	t.Helper()

	output, err := exec.CommandContext(t.Context(), "ps", "-A", "-o", "pgid=", "-o", "pid=", "-o", "ppid=", "-o", "stat=",
		"-o", "args=").CombinedOutput()

	var group strings.Builder

	for line := range strings.Lines(string(output)) {
		if fields := strings.Fields(line); len(fields) > 1 && fields[0] == strconv.Itoa(pgid) {
			pid, _ := strconv.Atoi(fields[1]) //nolint:errcheck // ps prints numbers
			group.WriteString(line + "\t" + signalMasks(pid) + "\n")
		}
	}

	t.Logf("%s %s (error %v), group, pid, parent, state, command:\n%s",
		time.Now().Format("15:04:05.000000"), when, err, group.String())
}

// waitForSleepingShell waits until the process that leads a group waits for something, and with alone until it is also the
// only one in the group.
func waitForSleepingShell(t *testing.T, pgid int, alone bool) {
	t.Helper()

	test.That(t, waitFor(t, func() bool {
		output, err := exec.CommandContext(t.Context(), "ps", "-A", "-o", "pgid=", "-o", "pid=", "-o", "stat=").Output()
		test.That(t, err, test.ShouldBeNil)

		var sleeps bool

		others := 0

		for line := range strings.Lines(string(output)) {
			fields := strings.Fields(line)
			if len(fields) != 3 || fields[0] != strconv.Itoa(pgid) {
				continue
			}

			if fields[1] == fields[0] {
				sleeps = strings.HasPrefix(fields[2], "S")
			} else {
				others++
			}
		}

		return sleeps && (!alone || others == 0)
	}), test.ShouldBeNil)
}

// Bash runs mise before each command. A signal that arrives meanwhile has to end the command as if it had started.
func TestSignalWhileMiseHookRuns(t *testing.T) {
	binDir := t.TempDir()
	test.That(t, os.WriteFile(filepath.Join(binDir, "mise"),
		[]byte("#!/bin/sh\n[ -z \"$READY\" ] || { echo > \"$READY\"; exec sleep 300; }\n"), ExecFilePerms), test.ShouldBeNil)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	ready := filepath.Join(binDir, "ready")
	test.That(t, syscall.Mkfifo(ready, 0o600), test.ShouldBeNil)

	for _, shellPath := range slices.Compact(append(findShellPaths(t, "bash"), "/bin/bash")) {
		for _, command := range []string{"sleep 300", "read line"} {
			cmd, err := ExecuteLocalCommand(t.Context(), makeCommandWrappedInShell(shellPath, "", "export READY="+ready+"; "+command,
				nil, false, NewEnvProviderSet().ShellHookPrefix(shellPath)), nil, true, true)
			test.That(t, err, test.ShouldBeNil)
			t.Cleanup(cmd.Release)

			// Returns once the hook that runs before the command has written.
			_, err = os.ReadFile(ready)
			test.That(t, err, test.ShouldBeNil)
			test.That(t, cmd.Signal(SignalTerminate), test.ShouldBeNil)

			exitStatus, err := cmd.Wait()
			test.That(t, err, test.ShouldBeNil)
			test.That(t, exitStatus, test.ShouldEqual, 143)
		}
	}
}

// The kernel tells only the daemon's own child that the daemon died, so that has to be the command.
func TestBashReplacesItselfWithCommand(t *testing.T) {
	for _, shellPath := range slices.Compact(append(findShellPaths(t, "bash"), "/bin/bash")) {
		cmd, err := ExecuteLocalCommand(t.Context(),
			makeCommandWrappedInShell(shellPath, "/", "sh -c 'echo $$'", nil, false, ""), nil, true, true)
		test.That(t, err, test.ShouldBeNil)
		t.Cleanup(cmd.Release)

		output, err := io.ReadAll(cmd.Stdout())
		test.That(t, err, test.ShouldBeNil)
		test.That(t, strings.TrimSpace(string(output)), test.ShouldEqual, strconv.Itoa(cmd.PID()))

		_, err = cmd.Wait()
		test.That(t, err, test.ShouldBeNil)
	}
}

func TestShellHookPrefixRunsAfterCD(t *testing.T) {
	binDir := t.TempDir()
	test.That(t, os.WriteFile(filepath.Join(binDir, "mise"),
		[]byte("#!/bin/sh\necho \"export HOOK_DIR=$PWD\"\n"), ExecFilePerms), test.ShouldBeNil)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	for _, shellPath := range findShellPaths(t, "bash", "zsh") {
		argv := makeCommandWrappedInShell(shellPath, "/", "echo $HOOK_DIR", nil, false, NewEnvProviderSet().ShellHookPrefix(shellPath))
		output, err := exec.CommandContext(t.Context(), argv[0], argv[1:]...).Output() //nolint:gosec // test command
		test.That(t, err, test.ShouldBeNil)
		test.That(t, string(output), test.ShouldEqual, "/\n")
	}
}

// The hook must not show in what a script prints, nor in the exit status of a pipeline.
func TestShellHookPrefixIsHidden(t *testing.T) {
	binDir := t.TempDir()
	test.That(t, os.WriteFile(filepath.Join(binDir, "mise"),
		[]byte("#!/bin/sh\necho \"export HOOK_DIR=$PWD\"\n[ \"$1\" != fail ]\n"), ExecFilePerms), test.ShouldBeNil)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	for _, shellPath := range slices.Compact(append(findShellPaths(t, "bash", "dash"), "/bin/bash")) {
		for _, script := range []string{
			"set -x; A=1; echo $A; ls /", "echo a b; echo $_", "false; echo $?",
			"set -o pipefail; false | true; echo $?; mise fail | cat; echo $?; false | mise | cat; echo $?",
		} {
			if strings.Contains(script, "pipefail") && filepath.Base(shellPath) == "dash" {
				continue // older versions do not have it
			}

			want, err := exec.CommandContext(t.Context(), shellPath, "-c", script).CombinedOutput()
			test.That(t, err, test.ShouldBeNil)

			argv := makeCommandWrappedInShell(shellPath, "", script, nil, false, NewEnvProviderSet().ShellHookPrefix(shellPath))
			got, err := exec.CommandContext(t.Context(), argv[0], argv[1:]...).CombinedOutput() //nolint:gosec // test command
			test.That(t, err, test.ShouldBeNil)
			test.That(t, string(got), test.ShouldEqual, string(want))
		}
	}
}

func TestShellHookPrefixRefreshes(t *testing.T) {
	// The fake mise exports the version in ./version, and "mise use" writes it like the real one does.
	binDir := t.TempDir()
	test.That(t, os.WriteFile(filepath.Join(binDir, "mise"), []byte(`#!/bin/sh
case "$1" in
use) echo "$2" > version ;;
hook-env) echo "export VERSION=$(cat version)" ;;
*) exit 3 ;;
esac
`), ExecFilePerms), test.ShouldBeNil)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	for _, tc := range []struct{ name, startup, script, want string }{
		{name: "start", script: "echo $VERSION", want: "1\n"},
		{name: "mise use", script: "mise use 2; echo $VERSION", want: "2\n"},
		{name: "cd", script: "cd sub && echo $VERSION", want: "sub\n"},
		{name: "mise exit status", script: "mise fail; echo $?", want: "3\n"},
		{name: "mise in a condition", script: "set -e; if mise fail; then echo yes; else echo no; fi", want: "no\n"},
		{
			name: "a mise function in the script stays", script: "mise() { echo script mise; }; mise use 2; mise use 3",
			want: "script mise\nscript mise\n",
		},
		{
			name: "the user's functions stay", startup: "mine() { echo user chpwd; }; chpwd_functions=(mine); mise() { echo user mise; }",
			script: "cd sub && echo $VERSION && mise use 2", want: "user chpwd\nsub\nuser mise\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, shellPath := range append(findShellPaths(t, "zsh", "bash"), "/bin/bash") {
				if tc.startup != "" && !strings.HasSuffix(shellPath, "zsh") {
					continue // others have no startup file here
				}

				dir := t.TempDir()
				test.That(t, os.WriteFile(filepath.Join(dir, "version"), []byte("1"), 0o600), test.ShouldBeNil)
				test.That(t, os.Mkdir(filepath.Join(dir, "sub"), 0o700), test.ShouldBeNil)
				test.That(t, os.WriteFile(filepath.Join(dir, "sub", "version"), []byte("sub"), 0o600), test.ShouldBeNil)

				startupDir := t.TempDir()
				test.That(t, os.WriteFile(filepath.Join(startupDir, ".zshenv"), []byte(tc.startup), 0o600), test.ShouldBeNil)

				// Bash before 5.1 evaluates mise less often with pipefail.
				script := NewEnvProviderSet().ShellHookPrefix(shellPath) + "set -o pipefail; " + tc.script
				cmd := exec.CommandContext(t.Context(), shellPath, "-c", script)
				cmd.Dir = dir

				cmd.Env = append(os.Environ(), "ZDOTDIR="+startupDir)
				output, err := cmd.CombinedOutput()
				test.That(t, err, test.ShouldBeNil)
				test.That(t, string(output), test.ShouldEqual, tc.want)
			}
		})
	}
}
