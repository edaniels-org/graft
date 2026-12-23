package graft

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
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

	// With trusted roots.
	eps.DiscoverExtraSearchPaths(t.Context(), []string{"/project/root"})
	prefix = eps.ShellHookPrefix("/bin/bash")
	test.That(t, prefix, test.ShouldContainSubstring, "MISE_TRUSTED_CONFIG_PATHS=/project/root")
}

func TestShellHookPrefixOnInterrupt(t *testing.T) {
	binDir := t.TempDir()
	test.That(t, os.WriteFile(filepath.Join(binDir, "mise"),
		[]byte("#!/bin/sh\necho \"export HOOK_DIR=$PWD\"\n"), ExecFilePerms), test.ShouldBeNil)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	for _, shellPath := range findShellPaths(t, "bash", "zsh") {
		for name, tc := range map[string]struct {
			script, output string
			exitStatus     int // not checked if zero, when the SIGINT ends the shell itself
		}{
			// The outer shell expands HOOK_DIR, so it shows the hook ran after the cd.
			"keeps the exit status": {
				`cd / && sh -c "trap 'exit 42' INT; sleep 10 >/dev/null 2>&1 & echo $HOOK_DIR; wait"`, "/\n", 42,
			},
			"stops a list": {"sh -c 'echo up; exec sleep 300'; echo second", "up\n", 0},
		} {
			t.Run(filepath.Base(shellPath)+" "+name, func(t *testing.T) {
				cmd, err := ExecuteLocalCommand(t.Context(),
					makeCommandWrappedInShell(shellPath, "", tc.script, nil, false, NewEnvProviderSet().ShellHookPrefix(shellPath)),
					false, false, false)
				test.That(t, err, test.ShouldBeNil)
				t.Cleanup(cmd.Release)

				first := make([]byte, len(tc.output))
				_, err = io.ReadFull(cmd.Stdout(), first)
				test.That(t, err, test.ShouldBeNil)
				test.That(t, cmd.Signal(SignalInterrupt), test.ShouldBeNil)

				rest, err := io.ReadAll(cmd.Stdout())
				test.That(t, err, test.ShouldBeNil)
				test.That(t, string(first)+string(rest), test.ShouldEqual, tc.output)

				exitStatus, err := cmd.Wait()
				test.That(t, err, test.ShouldBeNil)

				if tc.exitStatus != 0 {
					test.That(t, exitStatus, test.ShouldEqual, tc.exitStatus)
				}
			})
		}
	}
}

func TestShellHookPrefixRefreshesInZsh(t *testing.T) {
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

	prefix := NewEnvProviderSet().ShellHookPrefix("zsh")

	for _, tc := range []struct{ name, startup, script, want string }{
		{name: "start", script: "echo $VERSION", want: "1\n"},
		{name: "mise use", script: "mise use 2; echo $VERSION", want: "2\n"},
		{name: "cd", script: "cd sub && echo $VERSION", want: "sub\n"},
		{name: "mise exit status", script: "mise fail; echo $?", want: "3\n"},
		{
			name: "the user's functions stay", startup: "mine() { echo user chpwd; }; chpwd_functions=(mine); mise() { echo user mise; }",
			script: "cd sub && echo $VERSION && mise use 2", want: "user chpwd\nsub\nuser mise\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, shellPath := range findShellPaths(t, "zsh") {
				dir := t.TempDir()
				test.That(t, os.WriteFile(filepath.Join(dir, "version"), []byte("1"), 0o600), test.ShouldBeNil)
				test.That(t, os.Mkdir(filepath.Join(dir, "sub"), 0o700), test.ShouldBeNil)
				test.That(t, os.WriteFile(filepath.Join(dir, "sub", "version"), []byte("sub"), 0o600), test.ShouldBeNil)

				startupDir := t.TempDir()
				test.That(t, os.WriteFile(filepath.Join(startupDir, ".zshenv"), []byte(tc.startup), 0o600), test.ShouldBeNil)

				cmd := exec.CommandContext(t.Context(), shellPath, "-c", prefix+tc.script)
				cmd.Dir = dir

				cmd.Env = append(os.Environ(), "ZDOTDIR="+startupDir)
				output, err := cmd.CombinedOutput()
				test.That(t, err, test.ShouldBeNil)
				test.That(t, string(output), test.ShouldEqual, tc.want)
			}
		})
	}
}
