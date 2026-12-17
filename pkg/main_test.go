package graft

import (
	"os"
	"testing"
)

// TestMain lets the test binary act as a command holder, since daemons under test
// spawn holders with commandHolderArgv, which runs this same binary.
func TestMain(m *testing.M) {
	if len(os.Args) >= 2 && os.Args[1] == CommandHolderSubcommand {
		os.Exit(CommandHolderMain(os.Args[2:]))
	}

	os.Exit(m.Run())
}
