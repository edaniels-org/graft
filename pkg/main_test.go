package graft

import (
	"context"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/edaniels/graft/errors"
)

// listenForTestEnv has the path of the unix socket on which the test binary listens instead of running tests.
const listenForTestEnv = "GRAFT_TEST_LISTEN"

// TestMain lets the test binary act as a command holder, since daemons under test
// spawn holders with commandHolderArgv, which runs this same binary.
func TestMain(m *testing.M) {
	if path := os.Getenv(listenForTestEnv); path != "" {
		if _, err := net.Listen("unix", path); err != nil { //nolint:noctx // until the process ends
			panic(err)
		}

		os.Stdout.WriteString("listening")

		select {}
	}

	if os.Getenv(lookUpPATHForTestEnv) != "" {
		refreshPATHFromShellInit()

		return
	}

	if len(os.Args) >= 2 && os.Args[1] == CommandHolderSubcommand {
		os.Exit(CommandHolderMain(os.Args[2:]))
	}

	keepGoCaches()
	compileBinariesOnce()

	// Closing a ConnectionManager removes a file there, which must not be the one of a daemon of the user.
	stateHome, err := os.MkdirTemp("/tmp", "st-")
	if err != nil {
		panic(err)
	}

	os.Setenv("GRAFT_STATE_HOME", stateHome)

	code := m.Run()

	os.RemoveAll(stateHome)
	os.Exit(code)
}

// keepGoCaches makes Go use the same caches after a test changes HOME. In an empty one it would download all modules,
// as read-only files that the test cannot delete. Without Go there is nothing to keep.
func keepGoCaches() {
	for _, name := range []string{"GOCACHE", "GOMODCACHE", "GOPATH"} {
		if dir, err := exec.CommandContext(context.Background(), "go", "env", name).Output(); err == nil {
			os.Setenv(name, strings.TrimSpace(string(dir)))
		}
	}
}

// compileBinariesOnce makes all tests share the daemon binaries that connections compile. Other test processes wait, and
// then find them up to date.
func compileBinariesOnce() {
	pkgDir, err := os.Open(".")
	if err != nil {
		panic(err)
	}

	var builds sync.Map // from OS and architecture to a func that returns the path

	buildLocalBinary = func(_ context.Context, osName, archName string) (string, error) {
		build, _ := builds.LoadOrStore(osName+"/"+archName, sync.OnceValues(func() (string, error) {
			if err := syscall.Flock(int(pkgDir.Fd()), syscall.LOCK_EX); err != nil {
				return "", errors.Wrap(err)
			}
			defer syscall.Flock(int(pkgDir.Fd()), syscall.LOCK_UN) //nolint:errcheck // the end of the process unlocks it too

			return compileLocalBinary(context.Background(), osName, archName)
		}))

		return build.(func() (string, error))() //nolint:forcetypeassert // it has no other values
	}
}
