package graft

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.viam.com/test"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// argRecorderScript is a fake executable that writes each of its arguments to $ARGS_FILE, each followed
// by a NUL byte.
const argRecorderScript = `#!/bin/sh
for arg in "$@"; do
	printf '%s\0' "$arg"
done > "$ARGS_FILE"
`

// shimTestEnv holds the directories and files a shim test runs with.
type shimTestEnv struct {
	shimDir  string
	fakeDir  string
	argsFile string
}

// makeShimTestEnv writes the shim for cmdName and fake graft and sudo executables into directories whose
// paths contain spaces, and returns their locations.
func makeShimTestEnv(t *testing.T, cmdName string) shimTestEnv {
	t.Helper()

	root := filepath.Join(t.TempDir(), "dir with spaces")
	env := shimTestEnv{
		shimDir:  filepath.Join(root, "shims"),
		fakeDir:  filepath.Join(root, "fakes"),
		argsFile: filepath.Join(root, "args"),
	}
	test.That(t, os.MkdirAll(env.shimDir, 0o755), test.ShouldBeNil)
	test.That(t, os.MkdirAll(env.fakeDir, 0o755), test.ShouldBeNil)

	for _, fakeName := range []string{"graft", sudoCommandName} {
		fakePath := filepath.Join(env.fakeDir, fakeName)
		test.That(t, os.WriteFile(fakePath, []byte(argRecorderScript), 0o755), test.ShouldBeNil) //nolint:gosec // fake must be executable
	}

	shimCommand(t.Context(), env.shimDir, cmdName)

	return env
}

// runShim runs the shim for cmdName under shellPath from workDir with args, and returns the arguments the fake
// target received.
func runShim(t *testing.T, env shimTestEnv, shellPath, cmdName, workDir string, args ...string) []string {
	t.Helper()

	shimArgs := append([]string{filepath.Join(env.shimDir, cmdName)}, args...)
	cmd := exec.CommandContext(t.Context(), shellPath, shimArgs...)
	cmd.Dir = workDir
	cmd.Env = []string{
		"_GC_LOCAL_PATH=" + env.fakeDir + ":/usr/bin:/bin",
		"GRAFT_SESSION=1234",
		"ARGS_FILE=" + env.argsFile,
	}
	output, err := cmd.CombinedOutput()
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(output), test.ShouldBeEmpty)

	return readRecordedArgs(t, env.argsFile)
}

// readRecordedArgs returns the arguments argRecorderScript wrote to argsFile.
func readRecordedArgs(t *testing.T, argsFile string) []string {
	t.Helper()

	recorded, err := os.ReadFile(argsFile)
	test.That(t, err, test.ShouldBeNil)

	return strings.Split(strings.TrimSuffix(string(recorded), "\x00"), "\x00")
}

// Without the variable, an empty PATH would make the shell look for programs in the current directory.
func TestShimOutsideActivatedShellRunsNothing(t *testing.T) {
	for _, cmdName := range []string{"tool", sudoCommandName} {
		env := makeShimTestEnv(t, cmdName)

		marker := filepath.Join(env.fakeDir, "ran")
		for _, name := range []string{"basename", "graft"} {
			//nolint:gosec // fake must be executable
			test.That(t, os.WriteFile(filepath.Join(env.fakeDir, name), []byte("#!/bin/sh\n: > '"+marker+"'\n"), 0o755), test.ShouldBeNil)
		}

		cmd := exec.CommandContext(t.Context(), filepath.Join(env.shimDir, cmdName), "x") //nolint:gosec // test helper
		cmd.Dir = env.fakeDir
		cmd.Env = []string{"PATH=/usr/bin:/bin"}
		output, err := cmd.CombinedOutput()
		test.That(t, err, test.ShouldNotBeNil)
		test.That(t, string(output), test.ShouldContainSubstring, "graft is not activated in this shell")

		_, err = os.Stat(marker)
		test.That(t, os.IsNotExist(err), test.ShouldBeTrue)
	}
}

// findShellPaths returns the paths of the named shells that are installed, logging each one that is not.
func findShellPaths(t *testing.T, names ...string) []string {
	t.Helper()

	paths := make([]string, 0, len(names))

	for _, name := range names {
		path, err := exec.LookPath(name)
		if err != nil {
			t.Logf("shell %s is not installed and is not tested", name)

			continue
		}

		paths = append(paths, path)
	}

	return paths
}

// fakeRunCommandServer is a graft service with the connection conn1 that records the StartCommand of each RunCommand stream and then
// fails the stream.
type fakeRunCommandServer struct {
	graftv1.UnimplementedGraftServiceServer

	startCommands chan *graftv1.StartCommand
}

func (s *fakeRunCommandServer) ListConnections(
	context.Context, *graftv1.ListConnectionsRequest,
) (*graftv1.ListConnectionsResponse, error) {
	return &graftv1.ListConnectionsResponse{Connections: map[string]*graftv1.ConnectionStatus{"conn1": {}}}, nil
}

func (s *fakeRunCommandServer) RunCommand(stream graftv1.GraftService_RunCommandServer) error {
	req, err := stream.Recv()
	if err != nil {
		return errors.Wrap(err)
	}

	s.startCommands <- req.GetStart()

	return errors.Wrap(status.Error(codes.Unavailable, "fake server only records commands"))
}

// sendShimmedArguments sends shimmedArgs through RunShimmedCommand and returns the arguments the daemon
// receives.
func sendShimmedArguments(t *testing.T, shimmedArgs []string) []string {
	t.Helper()

	server := &fakeRunCommandServer{startCommands: make(chan *graftv1.StartCommand, 1)}
	client, _ := newTestLocalClient(t, server)

	_, err := client.RunShimmedCommand(t.Context(), "remote-tool", shimmedArgs, 1234, "/", false)
	test.That(t, status.Code(err), test.ShouldEqual, codes.Unavailable)

	return (<-server.startCommands).GetArguments()
}

// runRemoteCommand runs recorderPath with the arguments RunShimmedCommand sends for shimmedArgs in
// remoteShellPath the way the remote daemon does, and returns the arguments recorderPath received.
func runRemoteCommand(t *testing.T, remoteShellPath, recorderPath string, shimmedArgs []string) []string {
	t.Helper()

	argsFile := filepath.Join(t.TempDir(), "remote-args")
	daemonArgs := sendShimmedArguments(t, shimmedArgs)
	wrappedCmd := makeCommandWrappedInShell(remoteShellPath, "", recorderPath, daemonArgs, false, "")
	cmd := exec.CommandContext(t.Context(), wrappedCmd[0], wrappedCmd[1:]...) //nolint:gosec // test helper
	cmd.Env = []string{"PATH=/usr/bin:/bin", "ARGS_FILE=" + argsFile}
	output, err := cmd.CombinedOutput()
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(output), test.ShouldBeEmpty)

	return readRecordedArgs(t, argsFile)
}

func TestShimmedCmdPreservesArgumentsThroughRemoteShell(t *testing.T) {
	recorderPath := filepath.Join(t.TempDir(), "recorder")
	test.That(t, os.WriteFile(recorderPath, []byte(argRecorderScript), 0o755), test.ShouldBeNil) //nolint:gosec // fake must be executable

	args := slices.Concat(
		[]string{"-n", "--flag=x y", "--", "-h", "--help", "--pid=1"},
		[]string{"a", "b", "a b", "  leading and double  spaces ", "it's", `say "hi"`},
		[]string{"$HOME", "`id`", "$(id)", "a;b", "a|b", "a&b", "<in", ">out", "#c", "!x", " ; touch pwned ; "},
		[]string{"*", "?", "[ab]", "{a,b}", "~", "^x", "=ls", "a=b"},
		[]string{`a\b`, `\`, `\\n`, `\`},
		[]string{"a\tb", "a\nb", "a\rb", "a\vb", "a\fb", "\n", "\t\n\r", "a\n\n\tb", "\xff\xfe\t'x\n"},
		[]string{"héllo wörld", "naïve €5"},
		[]string{"a\xc2\xa0b", "$HOME\xc2\xa0x", "\xc2\xa0`id`", "a\xe2\x80\xa8b", "a\xe3\x80\x80b", "a\xc2\x85b"},
		[]string{"\xff", "a\xc3", "\xe2\x82 b"}, // not UTF-8
		[]string{strings.Repeat("a b'\"$`\\\t", 500)},
		[]string{"", "a", ""},
	)

	// Other arguments are the first and the last one in the reversed order.
	reversed := slices.Clone(args)
	slices.Reverse(reversed)

	shimShellPaths, remoteShellPaths := findShellPaths(t, "sh", "dash", "bash", "zsh"), findShellPaths(t, "bash", "zsh")
	test.That(t, shimShellPaths, test.ShouldNotBeEmpty)
	test.That(t, remoteShellPaths, test.ShouldNotBeEmpty)

	for _, sent := range [][]string{args, reversed} {
		// The local shell passes the arguments on as they are, so that it does not matter which remote shell follows.
		for _, shimShellPath := range shimShellPaths {
			for cmdName, leadingArgs := range map[string][]string{"remote-tool": nil, sudoCommandName: {"remote-tool"}} {
				env := makeShimTestEnv(t, cmdName)
				shimCommand(t.Context(), env.shimDir, "remote-tool")

				recorded := runShim(t, env, shimShellPath, cmdName, env.fakeDir, slices.Concat(leadingArgs, sent)...)
				test.That(t, recorded[slices.Index(recorded, "--")+1:], test.ShouldResemble, sent)
			}
		}

		for _, remoteShellPath := range remoteShellPaths {
			test.That(t, runRemoteCommand(t, remoteShellPath, recorderPath, sent), test.ShouldResemble, sent)
		}
	}
}

func TestShimmedCmdPassesCwdWithSpaces(t *testing.T) {
	env := makeShimTestEnv(t, "remote-tool")
	workDir := filepath.Join(env.shimDir, "..", "work dir")
	test.That(t, os.MkdirAll(workDir, 0o755), test.ShouldBeNil)
	resolvedWorkDir, err := filepath.EvalSymlinks(workDir)
	test.That(t, err, test.ShouldBeNil)

	recorded := runShim(t, env, "/bin/sh", "remote-tool", workDir)

	test.That(t, recorded, test.ShouldResemble, []string{
		"run-shimmed-argv",
		"--pid=1234",
		"--cwd=" + resolvedWorkDir,
		"--cmd=remote-tool",
		"--",
	})
}

func TestShimmedSudoCmdPassesThroughUnshimmedCommands(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "no arguments", args: nil},
		{name: "argument with spaces", args: []string{"echo", "a b"}},
		{name: "leading flag", args: []string{"-u", "root", "echo", "a b"}},
		{name: "empty command", args: []string{""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := makeShimTestEnv(t, sudoCommandName)

			recorded := runShim(t, env, "/bin/sh", sudoCommandName, env.fakeDir, tc.args...)

			expected := tc.args
			if expected == nil {
				expected = []string{""}
			}

			test.That(t, recorded, test.ShouldResemble, expected)
		})
	}
}

func TestRunCommandArgumentsInRemoteShell(t *testing.T) {
	recorderPath := filepath.Join(t.TempDir(), "recorder")
	test.That(t, os.WriteFile(recorderPath, []byte(argRecorderScript), 0o755), test.ShouldBeNil) //nolint:gosec // fake must be executable

	server := &fakeRunCommandServer{startCommands: make(chan *graftv1.StartCommand, 1)}
	client, _ := newTestLocalClient(t, server)

	sent := []string{
		"", "plain", "a  b", "a\nb", "tab\there", "\r\n", `back\slash and "quotes"`, `end\ `, "it's a", "a\u00a0b", "\x1b[1m bold", "",
		"$VALUE", "in $VALUE\n", "one;", "echo", "ran",
	}
	want := slices.Concat(sent[:12], []string{"value", "in value\n", "one"})

	_, err := client.RunCommand(t.Context(), recorderPath, sent, "conn1")
	test.That(t, status.Code(err), test.ShouldEqual, codes.Unavailable)

	arguments := (<-server.startCommands).GetArguments()

	for _, shellPath := range findShellPaths(t, "sh", "dash", "bash", "zsh", "fish") {
		argsFile := filepath.Join(t.TempDir(), "args")
		wrappedCmd := makeCommandWrappedInShell(shellPath, "", recorderPath, arguments, false, "")
		cmd := exec.CommandContext(t.Context(), wrappedCmd[0], wrappedCmd[1:]...) //nolint:gosec // test helper
		cmd.Env = []string{"PATH=/usr/bin:/bin", "HOME=" + t.TempDir(), "VALUE=value", "ARGS_FILE=" + argsFile}
		output, err := cmd.CombinedOutput()
		test.That(t, err, test.ShouldBeNil)
		test.That(t, string(output), test.ShouldEqual, "ran\n")
		test.That(t, readRecordedArgs(t, argsFile), test.ShouldResemble, want)
	}
}

func TestRunCommandWithInvalidUTF8(t *testing.T) {
	server := &fakeRunCommandServer{startCommands: make(chan *graftv1.StartCommand, 1)}
	client, _ := newTestLocalClient(t, server)
	errOutput := &strings.Builder{}
	client.errWriter = nopWriteCloser{errOutput}

	t.Setenv("__INLINE_VARS", "GOOD,BAD")
	t.Setenv("GOOD", "caf\u00e9")
	t.Setenv("BAD", "caf\xe9")

	_, err := client.RunCommand(t.Context(), "true", nil, "conn1")
	test.That(t, status.Code(err), test.ShouldEqual, codes.Unavailable)
	test.That(t, (<-server.startCommands).GetExtraEnv(), test.ShouldResemble, []string{"GOOD=caf\u00e9"})
	test.That(t, errOutput.String(), test.ShouldContainSubstring, `"BAD"`)

	_, err = client.RunCommand(t.Context(), "echo", []string{"ok", "caf\xe9"}, "conn1")
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, `"caf\xe9"`)
}
