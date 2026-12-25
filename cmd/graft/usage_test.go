package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"go.viam.com/test"
)

// runGraft runs graft without a daemon in the given directory, and returns its output and exit status.
func runGraft(t *testing.T, dir string, args ...string) (string, int) {
	t.Helper()

	// The limit ends a graft that starts to serve instead of refusing its arguments.
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	home := t.TempDir()
	cmd := exec.CommandContext(ctx, testGraftBinary, args...)
	cmd.Dir = dir
	cmd.Env = []string{"HOME=" + home, "PATH=" + home + ":/usr/bin:/bin"}

	output, err := cmd.CombinedOutput()
	if err != nil {
		var exitErr *exec.ExitError
		test.That(t, err, test.ShouldHaveSameTypeAs, exitErr)
	}

	test.That(t, ctx.Err(), test.ShouldBeNil)

	return string(output), cmd.ProcessState.ExitCode()
}

func TestUnknownWordsAreRefused(t *testing.T) {
	for _, args := range [][]string{
		{"daemon", "stauts"},
		{"daemon", "service", "stauts"},
		{"env", "bogus"},
		{"update", "v0.12.1"},
	} {
		t.Run(args[len(args)-2], func(t *testing.T) {
			output, code := runGraft(t, t.TempDir(), args...)
			test.That(t, code, test.ShouldEqual, 1)
			test.That(t, output, test.ShouldContainSubstring, "unknown command")
		})
	}

	output, code := runGraft(t, t.TempDir(), "use", "--clear", "dev")
	test.That(t, code, test.ShouldEqual, 1)
	test.That(t, output, test.ShouldContainSubstring, "--clear does not take a connection name")
}

func TestConnectRefusesFlagsWithProjectConfig(t *testing.T) {
	dir := t.TempDir()
	test.That(t, os.WriteFile(filepath.Join(dir, "graft.yaml"),
		[]byte("version: v1\ndestinations:\n  dev:\n    host: localhost\n"), 0o600), test.ShouldBeNil)

	output, code := runGraft(t, dir, "connect", "--name", "other", "--sync", "--background")
	test.That(t, code, test.ShouldEqual, 1)
	test.That(t, output, test.ShouldContainSubstring, "--name, --sync: the settings come from graft.yaml")

	// The file can not say this one.
	output, _ = runGraft(t, dir, "connect", "--background")
	test.That(t, output, test.ShouldContainSubstring, "daemon is not running")
}

// Without a daemon, graft lsp runs the local server.
func TestLSPPassesArgumentsOn(t *testing.T) {
	dir := t.TempDir()
	server := filepath.Join(dir, "server")
	//nolint:gosec // must be executable
	test.That(t, os.WriteFile(server, []byte("#!/bin/sh\nprintf '<%s>' \"$@\"\n"), 0o755), test.ShouldBeNil)

	output, code := runGraft(t, dir, "lsp", server, "--stdio", "--to", "a b")
	test.That(t, code, test.ShouldEqual, 0)
	test.That(t, output, test.ShouldEqual, "<--stdio><--to><a b>")
}
