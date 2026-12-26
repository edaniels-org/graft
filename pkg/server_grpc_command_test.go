package graft

import (
	"bytes"
	"context"
	"io"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.viam.com/test"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// startCommandOnDaemon opens a RunCommand stream on its own cancelable
// context and starts the given shell script, returning the stream, the
// started command id, and a cancel func simulating abrupt client death.
func startCommandOnDaemon(
	t *testing.T,
	client graftv1.GraftServiceClient,
	script string,
	persistence graftv1.CommandPersistence,
) (graftv1.GraftService_RunCommandClient, string, context.CancelFunc) {
	t.Helper()

	return startCommandRequestOnDaemon(t, client, &graftv1.StartCommand{
		Command:     "sh",
		Arguments:   []string{"-c", script},
		Persistence: persistence,
	})
}

// startCommandRequestOnDaemon is startCommandOnDaemon for any start request.
func startCommandRequestOnDaemon(
	t *testing.T,
	client graftv1.GraftServiceClient,
	start *graftv1.StartCommand,
) (graftv1.GraftService_RunCommandClient, string, context.CancelFunc) {
	t.Helper()

	streamCtx, cancel := context.WithCancel(t.Context())

	runClient, err := client.RunCommand(streamCtx)
	test.That(t, err, test.ShouldBeNil)

	err = runClient.Send(&graftv1.RunCommandRequest{
		Data: &graftv1.RunCommandRequest_Start{Start: start},
	})
	test.That(t, err, test.ShouldBeNil)

	resp, err := runClient.Recv()
	test.That(t, err, test.ShouldBeNil)

	started, ok := resp.GetData().(*graftv1.RunCommandResponse_Started)
	test.That(t, ok, test.ShouldBeTrue)
	test.That(t, started.Started.GetCommandId(), test.ShouldNotBeEmpty)

	return runClient, started.Started.GetCommandId(), cancel
}

// recvUntilStdoutContains accumulates stdout from the stream until it
// contains want.
func recvUntilStdoutContains(t *testing.T, runClient graftv1.GraftService_RunCommandClient, want string) {
	t.Helper()

	var out strings.Builder

	for !strings.Contains(out.String(), want) {
		resp, err := runClient.Recv()
		test.That(t, err, test.ShouldBeNil)

		if data, ok := resp.GetData().(*graftv1.RunCommandResponse_Stdout); ok {
			out.Write(data.Stdout)
		}
	}
}

// listCommandsOnDaemon fetches the daemon's managed commands.
func listCommandsOnDaemon(t *testing.T, client graftv1.GraftServiceClient) []*graftv1.CommandInfo {
	t.Helper()

	resp, err := client.ListCommands(t.Context(), &graftv1.ListCommandsRequest{})
	test.That(t, err, test.ShouldBeNil)

	return resp.GetCommands()
}

// waitForCommandState polls the daemon's command list until check passes.
func waitForCommandState(t *testing.T, client graftv1.GraftServiceClient, check func([]*graftv1.CommandInfo) bool) {
	t.Helper()

	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	deadline := time.After(10 * time.Second)

	for {
		if check(listCommandsOnDaemon(t, client)) {
			return
		}

		select {
		case <-ticker.C:
		case <-deadline:
			t.Fatalf("timed out waiting for command state; have: %v", listCommandsOnDaemon(t, client))
		}
	}
}

func TestRunCommandKeepPolicySurvivesDetachAndReattaches(t *testing.T) {
	sockPath := startTestRemoteDaemon(t)
	client := graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())

	runClient, commandID, cancel := startCommandOnDaemon(t, client,
		"echo one && read line && echo two && exit 5",
		graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP,
	)

	recvUntilStdoutContains(t, runClient, "one\n")

	// Abrupt client death: the command must keep running, detached.
	cancel()

	waitForCommandState(t, client, func(infos []*graftv1.CommandInfo) bool {
		return len(infos) == 1 && infos[0].GetRunning() && !infos[0].GetAttached() &&
			infos[0].GetCommandId() == commandID
	})

	// Re-attach from offset zero: buffered output replays, stdin works, and
	// the exit status is delivered.
	attachClient, err := client.RunCommand(t.Context())
	test.That(t, err, test.ShouldBeNil)

	err = attachClient.Send(&graftv1.RunCommandRequest{
		Data: &graftv1.RunCommandRequest_Attach{
			Attach: &graftv1.AttachCommand{CommandId: commandID},
		},
	})
	test.That(t, err, test.ShouldBeNil)

	resp, err := attachClient.Recv()
	test.That(t, err, test.ShouldBeNil)

	attached, ok := resp.GetData().(*graftv1.RunCommandResponse_Attached)
	test.That(t, ok, test.ShouldBeTrue)
	test.That(t, attached.Attached.GetRunning(), test.ShouldBeTrue)
	test.That(t, attached.Attached.GetStdoutReplayOffset(), test.ShouldEqual, 0)

	recvUntilStdoutContains(t, attachClient, "one\n")

	err = attachClient.Send(&graftv1.RunCommandRequest{
		Data: &graftv1.RunCommandRequest_Stdin{Stdin: []byte("x\n")},
	})
	test.That(t, err, test.ShouldBeNil)

	recvUntilStdoutContains(t, attachClient, "two\n")

	for {
		resp, recvErr := attachClient.Recv()
		test.That(t, recvErr, test.ShouldBeNil)

		if data, ok := resp.GetData().(*graftv1.RunCommandResponse_ExitStatus); ok {
			test.That(t, data.ExitStatus, test.ShouldEqual, 5)

			break
		}
	}

	// A command that ran without its client stays listed.
	infos := listCommandsOnDaemon(t, client)
	test.That(t, len(infos), test.ShouldEqual, 1)
	test.That(t, infos[0].GetRunning(), test.ShouldBeFalse)
	test.That(t, infos[0].GetExitStatus(), test.ShouldEqual, 5)
}

// TestRunCommandForgetsDeliveredExit covers what is not to pile up in graft ps, a command whose client stayed.
// One started detached stays even if it exits before its client has left.
func TestRunCommandForgetsDeliveredExit(t *testing.T) {
	sockPath := startTestRemoteDaemon(t)
	client := graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())

	runClient, _, _ := startCommandRequestOnDaemon(t, client, &graftv1.StartCommand{
		Command: "true", AllocatePty: true, // kept, like any interactive command
	})
	test.That(t, recvExitStatus(t, runClient), test.ShouldEqual, 0)

	detachedClient, detachedID, _ := startCommandOnDaemon(t, client, "exit 3", graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP)
	test.That(t, recvExitStatus(t, detachedClient), test.ShouldEqual, 3)

	// The stream ends after the daemon has decided what to forget.
	for _, stream := range []graftv1.GraftService_RunCommandClient{runClient, detachedClient} {
		_, err := stream.Recv()
		test.That(t, err, test.ShouldEqual, io.EOF)
	}

	infos := listCommandsOnDaemon(t, client)
	test.That(t, len(infos), test.ShouldEqual, 1)
	test.That(t, infos[0].GetCommandId(), test.ShouldEqual, detachedID)
}

func TestRunCommandKillPolicyDiesOnDetach(t *testing.T) {
	sockPath, srv := startTestRemoteDaemonWithServer(t)
	srv.cmdRegistry.detachKillDelay = 100 * time.Millisecond
	client := graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())

	runClient, _, cancel := startCommandOnDaemon(t, client,
		"echo ready && read line",
		graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL,
	)

	recvUntilStdoutContains(t, runClient, "ready\n")

	cancel()

	// The kill policy terminates the command and forgets it.
	waitForCommandState(t, client, func(infos []*graftv1.CommandInfo) bool {
		return len(infos) == 0
	})
}

func TestRunCommandAttachNotFound(t *testing.T) {
	sockPath := startTestRemoteDaemon(t)
	client := graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())

	attachClient, err := client.RunCommand(t.Context())
	test.That(t, err, test.ShouldBeNil)

	err = attachClient.Send(&graftv1.RunCommandRequest{
		Data: &graftv1.RunCommandRequest_Attach{
			Attach: &graftv1.AttachCommand{CommandId: "nope"},
		},
	})
	test.That(t, err, test.ShouldBeNil)

	_, err = attachClient.Recv()
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, status.Code(err), test.ShouldEqual, codes.NotFound)
}

func TestKillCommandRPC(t *testing.T) {
	sockPath := startTestRemoteDaemon(t)
	client := graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())

	runClient, commandID, cancel := startCommandOnDaemon(t, client,
		"echo up && read line",
		graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP,
	)

	recvUntilStdoutContains(t, runClient, "up\n")

	// Detach first so the exit status has no attached stream to deliver to.
	cancel()

	waitForCommandState(t, client, func(infos []*graftv1.CommandInfo) bool {
		return len(infos) == 1 && !infos[0].GetAttached()
	})

	_, err := client.KillCommand(t.Context(), &graftv1.KillCommandRequest{CommandId: commandID})
	test.That(t, err, test.ShouldBeNil)

	// The keep-policy command stays listed as exited (status undelivered)...
	waitForCommandState(t, client, func(infos []*graftv1.CommandInfo) bool {
		return len(infos) == 1 && !infos[0].GetRunning()
	})

	// ...and killing it again only says so.
	resp, err := client.KillCommand(t.Context(), &graftv1.KillCommandRequest{CommandId: commandID})
	test.That(t, err, test.ShouldBeNil)
	test.That(t, resp.GetWasExited(), test.ShouldBeTrue)
	test.That(t, len(listCommandsOnDaemon(t, client)), test.ShouldEqual, 1)

	_, err = client.KillCommand(t.Context(), &graftv1.KillCommandRequest{CommandId: "nope"})
	test.That(t, status.Code(err), test.ShouldEqual, codes.NotFound)
}

func TestAttachSaysHowMuchOutputIsMissing(t *testing.T) {
	sockPath, srv := startTestRemoteDaemonWithServer(t)
	managed := startManagedCommand(t, srv.cmdRegistry, []string{"echo", "0123456789"},
		ManagedCommandSpec{Persistence: persistenceKeep, StdoutCapacity: 4})
	waitDone(t, managed)

	var notes bytes.Buffer

	client := &LocalClient{
		GraftServiceClient: graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn()),
		errWriter:          nopWriteCloser{&notes},
	}
	exitCode, err := client.AttachManagedCommand(t.Context(), managed.ID(), "")
	test.That(t, err, test.ShouldBeNil)
	test.That(t, exitCode, test.ShouldEqual, 0)
	test.That(t, notes.String(), test.ShouldStartWith, "graft: the first 7 B of stdout are missing")
}

func TestSignalBeforeAttachLeavesTheCommand(t *testing.T) {
	sockPath, srv := startTestRemoteDaemonWithServer(t)
	managed := startManagedCommand(t, srv.cmdRegistry, []string{"sleep", "300"}, ManagedCommandSpec{Persistence: persistenceKeep})

	ctx, interrupt := context.WithCancel(t.Context())
	interrupt()

	client := &LocalClient{GraftServiceClient: graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())}
	exitCode, err := client.AttachManagedCommand(ctx, managed.ID(), "")
	test.That(t, err, test.ShouldBeNil)
	test.That(t, exitCode, test.ShouldEqual, 130)

	select {
	case <-managed.Done():
		test.That(t, "the command", test.ShouldEqual, "still running")
	default:
	}
}

func TestDetachCommandRPC(t *testing.T) {
	sockPath, srv := startTestRemoteDaemonWithServer(t)
	srv.cmdRegistry.detachKillDelay = 100 * time.Millisecond
	client := graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())

	runClient, commandID, cancel := startCommandOnDaemon(t, client,
		"echo up && read line",
		graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL,
	)
	defer cancel()

	recvUntilStdoutContains(t, runClient, "up\n")

	resp, err := client.DetachCommand(t.Context(), &graftv1.DetachCommandRequest{CommandId: commandID})
	test.That(t, err, test.ShouldBeNil)
	test.That(t, resp.GetWasAttached(), test.ShouldBeTrue)

	// The booted client's stream ends with Aborted.
	for {
		_, recvErr := runClient.Recv()
		if recvErr != nil {
			test.That(t, status.Code(recvErr), test.ShouldEqual, codes.Aborted)

			break
		}
	}

	// Well past the old kill-policy delay the command still runs: an explicit
	// detach flips it to keep.
	waitForCommandState(t, client, func(infos []*graftv1.CommandInfo) bool {
		return len(infos) == 1 && infos[0].GetRunning() && !infos[0].GetAttached() &&
			infos[0].GetPersistence() == graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP
	})

	select {
	case <-t.Context().Done():
		return
	case <-time.After(400 * time.Millisecond):
	}

	infos := listCommandsOnDaemon(t, client)
	test.That(t, len(infos), test.ShouldEqual, 1)
	test.That(t, infos[0].GetRunning(), test.ShouldBeTrue)

	// Cleanup.
	_, err = client.KillCommand(t.Context(), &graftv1.KillCommandRequest{CommandId: commandID, Signal: "SIGKILL"})
	test.That(t, err, test.ShouldBeNil)
}

// TestGroupConnectionsByDaemonDedupesSharedDaemon covers connections
// restored under two different names (e.g. two SSH aliases resolving to the
// same host) that end up sharing a single underlying remoteDaemon. They must
// collapse into one group so `graft ps` doesn't list the same command twice.
func TestGroupConnectionsByDaemonDedupesSharedDaemon(t *testing.T) {
	sharedDaemon := &remoteDaemon{}
	otherDaemon := &remoteDaemon{}

	conns := map[string]*Connection{
		"dev-a":   newConnection(sharedDaemon, "dev-a", "", "", false),
		"dev-b":   newConnection(sharedDaemon, "dev-b", "", "", false),
		"staging": newConnection(otherDaemon, "staging", "", "", false),
	}

	groups := groupConnectionsByDaemon(conns, "")
	test.That(t, len(groups), test.ShouldEqual, 2)

	byNames := map[string][]string{}
	for _, g := range groups {
		byNames[strings.Join(g.names, ",")] = g.names
	}

	test.That(t, byNames["dev-a,dev-b"], test.ShouldResemble, []string{"dev-a", "dev-b"})
	test.That(t, byNames["staging"], test.ShouldResemble, []string{"staging"})
}

// TestGroupConnectionsByDaemonFiltersByName covers the --to case: only the
// named connection's group should come back, even if it shares a daemon with
// others.
func TestGroupConnectionsByDaemonFiltersByName(t *testing.T) {
	sharedDaemon := &remoteDaemon{}

	conns := map[string]*Connection{
		"dev-a": newConnection(sharedDaemon, "dev-a", "", "", false),
		"dev-b": newConnection(sharedDaemon, "dev-b", "", "", false),
	}

	groups := groupConnectionsByDaemon(conns, "dev-b")
	test.That(t, len(groups), test.ShouldEqual, 1)
	test.That(t, groups[0].names, test.ShouldResemble, []string{"dev-b"})
}

// openRunningCommand sends the first request of a RunCommand stream and returns the daemon's answer
// with the running command wrapped around the stream. The stream cannot resume if it breaks.
func openRunningCommand(
	t *testing.T,
	client graftv1.GraftServiceClient,
	open *graftv1.RunCommandRequest,
) (*graftv1.RunCommandResponse, *RemoteRunningCommand) {
	t.Helper()

	stream, err := client.RunCommand(t.Context())
	test.That(t, err, test.ShouldBeNil)
	test.That(t, stream.Send(open), test.ShouldBeNil)

	resp, err := stream.Recv()
	test.That(t, err, test.ShouldBeNil)

	acceptsStdinEOF := resp.GetStarted().GetAcceptsStdinEof() || resp.GetAttached().GetAcceptsStdinEof()

	return resp, newResumableRemoteRunningCommand(t.Context(), stream, acceptsStdinEOF, "cmd1", "conn1",
		func(context.Context, uint64, uint64) (runCommandStreamClient, *graftv1.CommandAttached, error) {
			return nil, nil, status.Error(codes.NotFound, "the stream must not need to resume")
		}, 0, 0, nil, 0)
}

// startShellRequest starts the shell script on connection "conn1" of a local daemon, or on the daemon
// itself if it is a remote one.
func startShellRequest(script, connName string) *graftv1.RunCommandRequest {
	return &graftv1.RunCommandRequest{Data: &graftv1.RunCommandRequest_Start{Start: &graftv1.StartCommand{
		ConnectionName: connName,
		Command:        "/bin/sh",
		Arguments:      []string{"-c", script},
		ExactCommand:   true,
		Persistence:    graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL,
	}}}
}

// connectToTestLocalDaemon returns a client of a local daemon whose connection "conn1" leads to the
// remote daemon at remoteSockPath.
func connectToTestLocalDaemon(t *testing.T, remoteSockPath string) graftv1.GraftServiceClient {
	t.Helper()

	conn := newTestConnection("conn1", t.TempDir())
	conn.lockedDaemon().remoteConn = connectToTestDaemon(t, remoteSockPath)

	sessMgr, _ := newTestSessionManager(t, map[string]*Connection{"conn1": conn})
	client, _ := newTestLocalClient(t, &Server{role: ServerRoleLocal, sessMgr: sessMgr, connMgr: sessMgr.connMgr})

	return client.GraftServiceClient
}

func TestRunCommandSignalAfterStdinEOF(t *testing.T) {
	// cat returning proves the EOF arrived before the signal is sent.
	const script = "trap 'exit 42' INT; cat; sleep 10 >/dev/null 2>&1 & echo eof; wait"

	// The login shell runs the command, and some hide its exit status after a SIGINT.
	t.Setenv("SHELL", "/bin/bash")

	signalAfterEOF := func(t *testing.T, rc *RemoteRunningCommand) {
		t.Helper()

		test.That(t, rc.Stdin().Close(), test.ShouldBeNil)

		buf := make([]byte, 4)
		_, err := io.ReadFull(rc.Stdout(), buf)
		test.That(t, err, test.ShouldBeNil)
		test.That(t, string(buf), test.ShouldEqual, "eof\n")

		test.That(t, rc.Signal(SignalInterrupt), test.ShouldBeNil)

		exitStatus, err := rc.Wait()
		test.That(t, err, test.ShouldBeNil)
		test.That(t, exitStatus, test.ShouldEqual, 42)
	}

	t.Run("started without a local daemon", func(t *testing.T) {
		client := graftv1.NewGraftServiceClient(connectToTestDaemon(t, startTestRemoteDaemon(t)).ClientConn())
		_, rc := openRunningCommand(t, client, startShellRequest(script, ""))
		signalAfterEOF(t, rc)
	})

	t.Run("started", func(t *testing.T) {
		_, rc := openRunningCommand(t, connectToTestLocalDaemon(t, startTestRemoteDaemon(t)), startShellRequest(script, "conn1"))
		signalAfterEOF(t, rc)
	})

	t.Run("attached", func(t *testing.T) {
		client := connectToTestLocalDaemon(t, startTestRemoteDaemon(t))
		started, _ := openRunningCommand(t, client, startShellRequest(script, "conn1"))
		_, rc := openRunningCommand(t, client, &graftv1.RunCommandRequest{
			Data: &graftv1.RunCommandRequest_Attach{Attach: &graftv1.AttachCommand{
				CommandId:      started.GetStarted().GetCommandId(),
				ConnectionName: "conn1",
			}},
		})
		signalAfterEOF(t, rc)
	})
}

// TestCommandSignalerPassesUnreadStdin checks that a signal reaches a command that does not read its stdin
// while more stdin is waiting than the streams on the way can hold.
func TestCommandSignalerPassesUnreadStdin(t *testing.T) {
	t.Setenv("SHELL", "/bin/bash")

	daemon := connectToTestLocalDaemon(t, startTestRemoteDaemon(t))
	resp, rc := openRunningCommand(t, daemon,
		startShellRequest("trap 'exit 42' INT; echo up; sleep 10 >/dev/null 2>&1 & wait", "conn1"))

	_, err := io.ReadFull(rc.Stdout(), make([]byte, len("up\n")))
	test.That(t, err, test.ShouldBeNil)

	// Each write returns once the previous one was sent, so one that does not return is a full stream.
	var written atomic.Int64

	go func() {
		for {
			if _, writeErr := rc.Stdin().Write(make([]byte, 64<<10)); writeErr != nil {
				return
			}

			written.Add(1)
		}
	}()

	last := int64(-1)

	test.That(t, waitFor(t, func() bool {
		full := written.Load() > 0 && written.Load() == last
		last = written.Load()

		return full
	}), test.ShouldBeNil)

	// The context has ended, as it has in a client that got a SIGINT.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	client := &LocalClient{GraftServiceClient: daemon}
	started := resp.GetStarted()
	signalCommand := client.commandSignaler(started.GetCommandId(), started.GetConnectionName(), rc)
	test.That(t, signalCommand(ctx, SignalInterrupt), test.ShouldBeNil)

	exitStatus, err := rc.Wait()
	test.That(t, err, test.ShouldBeNil)
	test.That(t, exitStatus, test.ShouldEqual, 42)
}

func TestTerminalHasItsSizeFromTheStart(t *testing.T) {
	daemon := connectToTestLocalDaemon(t, startTestRemoteDaemon(t))

	for _, persistence := range []graftv1.CommandPersistence{
		graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL,
		graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP,
	} {
		for want, window := range map[string]*graftv1.WindowChange{
			"37 111": {Height: 37, Width: 111},
			"40 80":  nil, // an older client
		} {
			req := startShellRequest("stty size", "conn1")
			req.GetStart().AllocatePty = true
			req.GetStart().Persistence = persistence
			req.GetStart().Window = window

			_, rc := openRunningCommand(t, daemon, req)
			output, err := io.ReadAll(rc.Stdout())
			test.That(t, err, test.ShouldBeNil)
			test.That(t, strings.TrimSpace(string(output)), test.ShouldEqual, want)
		}
	}
}

func TestTerminalHasALocale(t *testing.T) {
	t.Setenv("SHELL", "/bin/sh") // reads no startup files here

	names := []string{"LANG", "LC_ALL", "LC_CTYPE"}
	for _, name := range names {
		t.Setenv(name, "")
	}

	daemon := connectToTestLocalDaemon(t, startTestRemoteDaemon(t))
	locale := func(withTerminal bool, extraEnv ...string) string {
		req := startShellRequest(`echo "$LANG$LC_ALL$LC_CTYPE"`, "conn1")
		req.GetStart().AllocatePty = withTerminal
		req.GetStart().ExtraEnv = extraEnv

		_, rc := openRunningCommand(t, daemon, req)
		output, err := io.ReadAll(rc.Stdout())
		test.That(t, err, test.ShouldBeNil)

		return strings.TrimSpace(string(output))
	}

	want := "C.UTF-8"
	if runtime.GOOS == osDarwin {
		want = "en_US.UTF-8"
	}

	test.That(t, locale(true), test.ShouldEqual, want)
	test.That(t, locale(false), test.ShouldBeEmpty)

	for _, name := range names {
		test.That(t, locale(true, name+"=C"), test.ShouldEqual, "C")

		// The daemons run in this process, so this is the locale of the host.
		t.Setenv(name, "C")
		test.That(t, locale(true), test.ShouldEqual, "C")
		t.Setenv(name, "")
	}
}
