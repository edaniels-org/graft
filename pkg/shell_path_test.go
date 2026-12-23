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

// forEachDirectory runs check in a subtest for every directory name, absolute, below ~/ and relative to
// the home directory, with HOME and the current directory set to a new home that has that directory.
func forEachDirectory(t *testing.T, check func(t *testing.T, path, resolved string)) {
	t.Helper()

	for _, name := range directoryNames {
		for _, form := range []string{"absolute", "tilde", "relative"} {
			if form == "relative" && name == "~" {
				continue // means the home directory
			}

			t.Run(form+" "+strings.ReplaceAll(name, "/", "_"), func(t *testing.T) {
				home, err := filepath.EvalSymlinks(t.TempDir())
				test.That(t, err, test.ShouldBeNil)

				resolved := home + "/" + name
				test.That(t, os.Mkdir(resolved, 0o700), test.ShouldBeNil)
				t.Setenv("HOME", home)
				t.Chdir(home)

				path := map[string]string{"absolute": resolved, "tilde": "~/" + name, "relative": name}[form]
				check(t, path, resolved)

				_, err = os.Stat(filepath.Join(home, "pwned"))
				test.That(t, os.IsNotExist(err), test.ShouldBeTrue)
				_, err = os.Stat(filepath.Join(resolved, "pwned"))
				test.That(t, os.IsNotExist(err), test.ShouldBeTrue)
			})
		}
	}
}

func TestCommandStartsInDirectory(t *testing.T) {
	for _, shellPath := range findShellPaths(t, "sh", "dash", "bash", "zsh", "fish") {
		t.Run(filepath.Base(shellPath), func(t *testing.T) {
			forEachDirectory(t, func(t *testing.T, path, resolved string) {
				t.Helper()

				argv := makeCommandWrappedInShell(shellPath, path, "/bin/pwd", nil, false, "")
				output, err := exec.CommandContext(t.Context(), argv[0], argv[1:]...).CombinedOutput() //nolint:gosec // test commands
				test.That(t, err, test.ShouldBeNil)
				test.That(t, string(output), test.ShouldEqual, resolved+"\n")

				argv = makeShellCommand(shellPath, path)
				shell := exec.CommandContext(t.Context(), argv[0], argv[1:]...) //nolint:gosec // test commands
				shell.Stdin = strings.NewReader("/bin/pwd\n")
				output, err = shell.CombinedOutput()
				test.That(t, err, test.ShouldBeNil)
				test.That(t, string(output), test.ShouldEqual, resolved+"\n")
			})
		})
	}
}

func TestSyncRootCommandsWithDirectoryNames(t *testing.T) {
	// Docker wraps a one-shot command in more shell code than SSH does. The PID it prints first is cut off.
	runOneShot := func(t *testing.T, command string) string {
		t.Helper()

		wrapped := "{ " + fmt.Sprintf(dockerWrapper, strings.Join(dockerOneShotArgv(command), " ")) + "} | sed 1d"
		output, err := exec.CommandContext(t.Context(), "sh", "-c", wrapped).CombinedOutput()
		test.That(t, err, test.ShouldBeNil)

		return string(output)
	}

	forEachDirectory(t, func(t *testing.T, path, resolved string) {
		t.Helper()

		// Resolving expands only a leading ~/, and the resolved path is what the root is created from.
		remotePath := trimResolvedPath(runOneShot(t, resolveRemotePathCommand(path)))
		runOneShot(t, makeSyncRootCommand(remotePath+"/new root", 0o750))

		info, err := os.Stat(resolved + "/new root")
		test.That(t, err, test.ShouldBeNil)
		test.That(t, info.Mode().Perm(), test.ShouldEqual, os.FileMode(0o750))
	})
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
			test.That(t, sessMgr.UpdateSessionCWD(t.Context(), 99999, localRoot), test.ShouldBeNil)

			cmd, err := sessMgr.RunCommand(t.Context(), 99999, "conn1", false, true, "tool", nil, nil, false, false, false, false,
				graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL)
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

	_, err := mgr.Initialize(t.Context(), "new", &url.URL{Scheme: sshSchemeName, Host: "h"}, "", root, "", false, true)
	refused(err)

	localRoot := t.TempDir()
	conn := newTestConnection("conn1", localRoot)
	refused(conn.SetRoots("", root))

	_, err = conn.EstablishSynchronization(t.Context(), SynchronizationIntent{FromLocal: localRoot, ToRemote: root}, nil)
	refused(err)

	// A connection saved with such a root still exists, and its commands say what is wrong.
	conn.remoteRoot = root
	sessMgr, _ := newTestSessionManager(t, map[string]*Connection{"conn1": conn})
	test.That(t, sessMgr.UpdateSessionCWD(t.Context(), 99998, localRoot), test.ShouldBeNil)

	_, err = sessMgr.RunCommand(t.Context(), 99998, "conn1", true, false, "", nil, nil, false, false, false, false,
		graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL)
	refused(err)
}
