package graft

import (
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.viam.com/test"

	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// directoryNames are names a directory may have. The hostile ones create a file called pwned if a shell
// runs any part of them.
var directoryNames = []string{
	"plain", "with space", "  two  spaces ",
	"it's", `say "hi"`, "$HOME", "*", "~", "-dash", "+1", `a\new\table`, `end\`,
	"$(touch pwned)", "`touch pwned`", "; touch pwned", `'; touch pwned; '`, `"; touch pwned; "`, `\'; touch pwned; \'`,
}

// testDirectory is a path from the current directory and the directory that it means.
type testDirectory struct{ path, resolved string }

// makeTestDirectories makes a new home, which becomes HOME and the current directory, with a directory for each of
// directoryNames. It returns the home, and the directories with their path absolute, below ~/ and relative. The test
// fails if any part of a name has run by its end.
func makeTestDirectories(t *testing.T) (string, []testDirectory) {
	t.Helper()

	home, err := filepath.EvalSymlinks(t.TempDir())
	test.That(t, err, test.ShouldBeNil)
	t.Setenv("HOME", home)
	t.Chdir(home)

	directories := make([]testDirectory, 0, 3*len(directoryNames))

	for _, name := range directoryNames {
		resolved := home + "/" + name
		test.That(t, os.Mkdir(resolved, 0o700), test.ShouldBeNil)

		directories = append(directories, testDirectory{resolved, resolved}, testDirectory{"~/" + name, resolved})

		if name != "~" { // means the home directory
			directories = append(directories, testDirectory{name, resolved})
		}
	}

	t.Cleanup(func() {
		pwned, err := filepath.Glob(home + "/*/pwned")
		test.That(t, err, test.ShouldBeNil)
		test.That(t, pwned, test.ShouldBeEmpty)
		test.That(t, localPathExists(home+"/pwned"), test.ShouldBeFalse)
	})

	return home, directories
}

func TestCommandStartsInDirectory(t *testing.T) {
	home, directories := makeTestDirectories(t)
	shellPaths := findShellPaths(t, "sh", "dash", "bash", "zsh", "fish")

	// Each shell runs the commands for all directories one after another.
	for _, shellPath := range shellPaths {
		var script, want strings.Builder

		for _, directory := range directories {
			argv := makeCommandWrappedInShell(shellPath, directory.path, "/bin/pwd", nil, false, "")
			script.WriteString("cd " + home + "\n" + argv[2] + "\n")
			want.WriteString(directory.resolved + "\n")
		}

		output, err := exec.CommandContext(t.Context(), shellPath, "-c", script.String()).CombinedOutput()
		test.That(t, err, test.ShouldBeNil)
		test.That(t, string(output), test.ShouldEqual, want.String())
	}

	// A shell is a program of its own, so the shells take turns with some of the directories.
	for idx := 0; idx < len(directories); idx += 4 {
		argv := makeShellCommand(shellPaths[idx/4%len(shellPaths)], directories[idx].path)
		shell := exec.CommandContext(t.Context(), argv[0], argv[1:]...) //nolint:gosec // test commands
		shell.Stdin = strings.NewReader("/bin/pwd\n")
		output, err := shell.CombinedOutput()
		test.That(t, err, test.ShouldBeNil)
		test.That(t, string(output), test.ShouldEqual, directories[idx].resolved+"\n")
	}
}

func TestSyncRootCommandsWithDirectoryNames(t *testing.T) {
	_, directories := makeTestDirectories(t)

	runLines := func(lines []string) string {
		output, err := exec.CommandContext(t.Context(), "sh", "-c", strings.Join(lines, "\n")).CombinedOutput() //nolint:gosec // test commands
		test.That(t, err, test.ShouldBeNil)

		return string(output)
	}

	resolve, create := make([]string, 0, len(directories)), make([]string, 0, len(directories))
	for _, directory := range directories {
		resolve = append(resolve, resolveRemotePathCommand(directory.path))
	}

	// Resolving expands only a leading ~/, and the resolved path is what the root is created from.
	for idx, line := range strings.Split(trimResolvedPath(runLines(resolve)), "\n") {
		create = append(create, makeSyncRootCommand(fmt.Sprintf("%s/new root %d", line, idx), 0o750))
	}

	test.That(t, runLines(create), test.ShouldBeEmpty)

	for idx, directory := range directories {
		info, err := os.Stat(fmt.Sprintf("%s/new root %d", directory.resolved, idx))
		test.That(t, err, test.ShouldBeNil)
		test.That(t, info.Mode().Perm(), test.ShouldEqual, os.FileMode(0o750))
	}
}

func TestCommandTrustsDirectoryName(t *testing.T) {
	t.Setenv("SHELL", findShellPaths(t, "bash")[0])

	dir := "/it's $(touch pwned) home"
	srv := &Server{envProviders: NewEnvProviderSetWithProviders(&miseEnvProvider{
		lookPath: func(string) (string, error) { return testMisePath, nil },
	})}
	srv.envProviders.DiscoverExtraSearchPaths(t.Context(), []string{dir})

	// The command's environment has the variable too, so only the shell code is run here.
	argv, _, err := srv.localCommandLine(&graftv1.StartCommand{Command: "printenv", Arguments: []string{"MISE_TRUSTED_CONFIG_PATHS"}})
	test.That(t, err, test.ShouldBeNil)

	cmd := exec.CommandContext(t.Context(), argv[0], argv[1:]...) //nolint:gosec // test command
	cmd.Dir = t.TempDir()
	output, err := cmd.Output()
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(output), test.ShouldEqual, dir+"\n")
}

func TestSessionCommandToolPath(t *testing.T) {
	remoteConn := connectToTestDaemon(t, startTestRemoteDaemon(t))

	for _, name := range []string{"plain", "it's $(touch pwned)"} {
		t.Run(name, func(t *testing.T) {
			remoteRoot, err := filepath.EvalSymlinks(t.TempDir())
			test.That(t, err, test.ShouldBeNil)

			remoteRoot = filepath.Join(remoteRoot, name)
			toolPath := filepath.Join(remoteRoot, "tool")
			test.That(t, os.Mkdir(remoteRoot, 0o700), test.ShouldBeNil)
			test.That(t, os.WriteFile(toolPath, []byte("#!/bin/sh\n/bin/pwd\ncat\n"), ExecFilePerms), test.ShouldBeNil)

			localRoot := t.TempDir()
			conn := newTestConnection("conn1", localRoot)
			conn.remoteRoot = remoteRoot
			conn.lockedDaemon().remoteConn = remoteConn
			conn.lockedDaemon().availableCommands.Store(&[]string{toolPath})
			conn.lockedDaemon().availableCommandsByDirectory.Store(&map[string][]string{})

			sessMgr, _ := newTestSessionManager(t, map[string]*Connection{"conn1": conn})
			cmd, err := sessMgr.RunCommand(t.Context(), &graftv1.StartCommand{
				Pid: 99999, Cwd: localRoot, ConnectionName: "conn1", ExactCommand: true, Command: "tool",
				Persistence: graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL,
			})
			test.That(t, err, test.ShouldBeNil)

			// graft ps shows the path without quotes if it needs none.
			display := toolPath
			if name != "plain" {
				display = QuotePathForShell(toolPath)
			}

			var displays []string
			for _, info := range listCommandsOnDaemon(t, graftv1.NewGraftServiceClient(remoteConn.ClientConn())) {
				displays = append(displays, info.GetCommand())
			}

			test.That(t, displays, test.ShouldContain, display)

			test.That(t, cmd.Stdin().Close(), test.ShouldBeNil)
			output, err := io.ReadAll(cmd.Stdout())
			test.That(t, err, test.ShouldBeNil)
			test.That(t, string(output), test.ShouldEqual, remoteRoot+"\n")
		})
	}
}

func TestRemoteRootWithVariableIsRefused(t *testing.T) {
	const root = "$HOME/proj"

	refused := func(err error) {
		t.Helper()
		test.That(t, err, test.ShouldNotBeNil)
		test.That(t, err.Error(), test.ShouldContainSubstring, `"$HOME/proj" starts with a shell variable`)
	}

	mgr := NewConnectionManager(slog.LevelDebug)
	defer mgr.Close()

	mgr.RegisterConnectorFactory(sshSchemeName, &fakeConnectorFactory{connector: &noopConnector{}})

	_, err := mgr.Initialize(t.Context(), "new", &url.URL{Scheme: sshSchemeName, Host: "h"}, "", root, "", false, &announcedSync{})
	refused(err)

	localRoot := t.TempDir()
	conn := newTestConnection("conn1", localRoot)
	refused(conn.SetRoots("", root))

	_, err = conn.EstablishSynchronization(t.Context(), SynchronizationIntent{FromLocal: localRoot, ToRemote: root}, nil)
	refused(err)

	// A connection saved with such a root still exists, and its commands say what is wrong.
	conn.remoteRoot = root
	sessMgr, _ := newTestSessionManager(t, map[string]*Connection{"conn1": conn})
	_, err = sessMgr.RunCommand(t.Context(), &graftv1.StartCommand{Pid: 99998, Cwd: localRoot, ConnectionName: "conn1", Shell: true})
	refused(err)
}
