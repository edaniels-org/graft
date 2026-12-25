package graft

import (
	"fmt"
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
