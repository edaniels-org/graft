package main

import (
	"testing"

	"go.viam.com/test"

	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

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
