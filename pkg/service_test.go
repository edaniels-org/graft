package graft

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"go.viam.com/test"
)

// A line break would end the setting in a systemd unit, and the rest would be another one.
func TestServiceEnvironmentHasNoLineBreaks(t *testing.T) {
	t.Setenv("PATH", "/usr/bin:/odd\ndir")
	t.Setenv("DOCKER_HOST", "tcp://h\nExecStart=other")
	t.Setenv("DOCKER_CONTEXT", "mine")

	environment := fmt.Sprintf("%q", serviceEnvironment(t.TempDir(), "/bin"))
	test.That(t, environment, test.ShouldNotContainSubstring, `\n`)
	test.That(t, environment, test.ShouldContainSubstring, `"/usr/bin:/bin:`)
	test.That(t, environment, test.ShouldContainSubstring, `{"DOCKER_CONTEXT" "mine"}`)
}

func TestServiceErrorsSayWhy(t *testing.T) {
	home, binDir := t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("GRAFT_STATE_HOME", home)
	t.Setenv("PATH", binDir)

	for _, name := range []string{"systemctl", "launchctl"} {
		//nolint:gosec // must be executable
		err := os.WriteFile(filepath.Join(binDir, name), []byte("#!/bin/sh\necho No connection >&2; exit 1\n"), 0o755)
		test.That(t, err, test.ShouldBeNil)
	}

	mgr, err := NewServiceManager()
	test.That(t, err, test.ShouldBeNil)

	err = mgr.Install("/usr/local/bin/graft")
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldEndWith, "failed: exit status 1: No connection")
}
