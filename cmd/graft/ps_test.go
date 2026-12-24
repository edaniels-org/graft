package main

import (
	"testing"

	"go.viam.com/test"

	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

func TestConnectionCompletionsAreSafe(t *testing.T) {
	connections := map[string]*graftv1.ConnectionStatus{}
	for _, name := range []string{
		"user@host.example:22", "[::1]:22", "my_box-2", "$(touch pwned)", "`id`", "a b", "a;id", "a\nid", "~root", "a*", "-t", "a'b", "a\\b", "",
	} {
		connections[name] = nil
	}

	test.That(t, connectionCompletions(connections), test.ShouldResemble, []string{"[::1]:22", "my_box-2", "user@host.example:22"})
}
