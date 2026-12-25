package main

import (
	"bytes"
	"testing"
	"time"

	"go.viam.com/test"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
	graft "github.com/edaniels/graft/pkg"
)

// The remote writes the errors, and main prints the last one.
func TestForEachGoesOnAfterAnError(t *testing.T) {
	var (
		stderr bytes.Buffer
		done   []string
	)

	err := forEach([]string{"a", "b", "c"}, &stderr, func(arg string) error {
		done = append(done, arg)
		if arg == "c" {
			return nil
		}

		return errors.New("no " + arg + "\x1b[2J")
	})

	test.That(t, done, test.ShouldResemble, []string{"a", "b", "c"})
	test.That(t, stderr.String(), test.ShouldEqual, "no a?[2J\n")
	test.That(t, err.Error(), test.ShouldContainSubstring, "no b")
}

func TestWaitRefusesNegativeTimeout(t *testing.T) {
	waitTimeout = -time.Second

	defer func() { waitTimeout = 0 }()

	var exitErr *exitCodeError

	test.That(t, errors.As(waitCmd.RunE(waitCmd, []string{"build"}), &exitErr), test.ShouldBeTrue)
	test.That(t, exitErr.code, test.ShouldEqual, graft.WaitFailedExitCode)
	test.That(t, exitErr.msg, test.ShouldContainSubstring, "negative")
}

// Bash puts the start that several candidates share on the command line without quotes.
func TestCommandCompletionsAreSafe(t *testing.T) {
	completions := commandCompletions([]*graftv1.CommandInfo{
		{CommandId: "abcd1234", Name: "build", Command: "make\tall\x1b[2J\n$(touch pwned)"},
		{CommandId: "x; touch pwned #1", Command: "make"},
		{CommandId: "x; touch pwned #2", Command: "make"},
		{CommandId: "0000ffff", Command: "; touch pwned"},
		{CommandId: "0000ffff", Command: "; touch pwned"},
	})
	test.That(t, completions, test.ShouldResemble, []string{"abcd1234\tbuild make all?[2J $(touch pwned)"})
}

func TestConnectionCompletionsAreSafe(t *testing.T) {
	connections := map[string]*graftv1.ConnectionStatus{}
	for _, name := range []string{
		"user@host.example:22", "[::1]:22", "my_box-2", "$(touch pwned)", "`id`", "a b", "a;id", "a\nid", "~root", "a*", "-t", "a'b", "a\\b", "",
	} {
		connections[name] = nil
	}

	test.That(t, connectionCompletions(connections), test.ShouldResemble, []string{"[::1]:22", "my_box-2", "user@host.example:22"})
}
