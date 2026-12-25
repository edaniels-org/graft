package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.viam.com/test"
)

func TestReportCwdToSilentDaemon(t *testing.T) {
	// The path of a socket has to be short.
	stateHome, err := os.MkdirTemp("/tmp", "graft-") //nolint:usetesting // see above
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(func() { os.RemoveAll(stateHome) })
	t.Setenv("GRAFT_STATE_HOME", stateHome)

	unanswered := filepath.Join(stateHome, "local", "sessions", "12345", "unanswered")
	test.That(t, os.MkdirAll(filepath.Dir(unanswered), 0o700), test.ShouldBeNil)

	var lc net.ListenConfig

	listener, err := lc.Listen(t.Context(), "unix", filepath.Join(stateHome, "local", "graftd.sock"))
	test.That(t, err, test.ShouldBeNil)

	defer listener.Close()

	clients := make(chan net.Conn, 3)

	go func() {
		for {
			client, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			clients <- client
		}
	}()

	// The check of a daemon takes 3 seconds elsewhere.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	test.That(t, reportCwd(ctx, 12345, "/"), test.ShouldNotBeNil)
	test.That(t, ctx.Err(), test.ShouldBeNil)

	// It connects once to see whether a daemon listens, and then to ask.
	(<-clients).Close()
	(<-clients).Close()

	// The next prompts do not ask, for a while.
	test.That(t, reportCwd(t.Context(), 12345, "/"), test.ShouldNotBeNil)
	test.That(t, clients, test.ShouldBeEmpty)

	past := time.Now().Add(-reportCwdPause)
	test.That(t, os.Chtimes(unanswered, past, past), test.ShouldBeNil)
	test.That(t, reportCwd(t.Context(), 12345, "/"), test.ShouldNotBeNil)
	(<-clients).Close()
}
