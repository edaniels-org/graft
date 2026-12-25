package graft

import (
	"bytes"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.viam.com/test"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// The program ignores the SIGTERM that ends the shell. It has to be in reach of graft also under the next daemon.
func TestKillCommandReachesWhatOutlivesTheShell(t *testing.T) {
	sockPath, srv := startTestRemoteDaemonWithServer(t)
	client := graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())

	runClient, commandID, detach := startCommandOnDaemon(t, client,
		"sh -c 'trap \"\" TERM; echo up; exec sleep 300 >/dev/null 2>&1' & wait", graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP)
	recvUntilStdoutContains(t, runClient, "up\n")
	detach()
	waitForCommandState(t, client, func(infos []*graftv1.CommandInfo) bool { return len(infos) == 1 && !infos[0].GetAttached() })

	managed, ok := srv.cmdRegistry.Get(commandID)
	test.That(t, ok, test.ShouldBeTrue)
	t.Cleanup(func() { _ = syscall.Kill(-managed.PID(), syscall.SIGKILL) }) //nolint:errcheck // best-effort test cleanup

	kill := func() string {
		var output bytes.Buffer

		cli := &LocalClient{GraftServiceClient: client, outWriter: nopWriteCloser{&output}}
		test.That(t, cli.KillManagedCommand(t.Context(), commandID, "", ""), test.ShouldBeNil)

		return output.String()
	}

	test.That(t, kill(), test.ShouldBeEmpty)
	<-managed.Done()
	test.That(t, kill(), test.ShouldEqual, "already exited (status 143); sent SIGTERM to the processes it left running\n")

	// A client that is gone does not end what an ended command left running.
	resp, err := client.KillCommand(t.Context(), &graftv1.KillCommandRequest{CommandId: commandID, Signal: SignalKill, Escalate: true})
	test.That(t, err, test.ShouldBeNil)
	test.That(t, resp.GetRestSignaled(), test.ShouldBeFalse)
	test.That(t, len(runningInGroup(managed.PID())), test.ShouldEqual, 1)

	next := NewCommandRegistry("")
	next.finishedDir = srv.cmdRegistry.finishedDir
	next.LoadFinished()

	loaded, ok := next.Get(commandID)
	test.That(t, ok, test.ShouldBeTrue)

	test.That(t, loaded.signalGroup(SignalKill), test.ShouldBeNil)
	test.That(t, waitFor(t, func() bool { return len(runningInGroup(managed.PID())) == 0 }), test.ShouldBeNil)

	test.That(t, kill(), test.ShouldEqual, "already exited (status 143)\n")
}

// Another group can have the id of a command's group once nothing is left of that one.
func TestSignalGroupSparesOtherGroups(t *testing.T) {
	other := exec.CommandContext(t.Context(), "sleep", "300")
	other.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	test.That(t, other.Start(), test.ShouldBeNil)

	pid := other.Process.Pid

	for _, tc := range []struct {
		name string
		rest []groupMember
		want codes.Code
	}{
		{"nothing was left", []groupMember{}, codes.Unknown},
		{"not known", nil, codes.FailedPrecondition},
		{"same PID, started at another time", []groupMember{{PID: pid, Started: "1"}}, codes.FailedPrecondition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mc := NewCommandRegistry("").newFinishedCommand("abcd1234", finishedCommand{PID: pid, Rest: tc.rest})
			test.That(t, status.Code(mc.signalGroup(SignalKill)), test.ShouldEqual, tc.want)
		})
	}

	// A holder of an older version reaps the shell before it reports the exit. The group is not its child then.
	t.Run("shell reaped by its holder", func(t *testing.T) {
		mc := NewCommandRegistry("").newFinishedCommand("abcd1234", finishedCommand{PID: pid})
		mc.exited = false
		mc.holder = &holderProcess{holderPID: pid}
		test.That(t, status.Code(mc.Signal(SignalKill)), test.ShouldEqual, codes.FailedPrecondition)
		mc.killGroupWithGrace(0)
	})

	// It is still there for this signal.
	test.That(t, other.Process.Signal(syscall.SIGTERM), test.ShouldBeNil)
	test.That(t, other.Wait(), test.ShouldNotBeNil)
	test.That(t, other.ProcessState.Sys().(syscall.WaitStatus).Signal(), test.ShouldEqual, syscall.SIGTERM) //nolint:forcetypeassert // Unix
}

// The shell ends at once, and a program in a group of its own holds the output. There is nothing to signal, which has to
// be the answer also before the command counts as exited.
func TestKillCommandWhileOnlyTheOutputIsOpen(t *testing.T) {
	sockPath, srv := startTestRemoteDaemonWithServer(t)
	client := graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())

	srv.cmdRegistry.drainGrace = 500 * time.Millisecond
	managed := startManagedCommand(t, srv.cmdRegistry, []string{"bash", "-c", "set -m; sleep 300 & echo $!; exit 3"},
		ManagedCommandSpec{Persistence: persistenceKeep})

	output, _, err := managed.outRing().ReadAt(0, nil)
	test.That(t, err, test.ShouldBeNil)

	program, err := strconv.Atoi(strings.TrimSpace(string(output)))
	test.That(t, err, test.ShouldBeNil)
	test.That(t, program, test.ShouldBeGreaterThan, 1)
	t.Cleanup(func() { _ = syscall.Kill(program, syscall.SIGKILL) }) //nolint:errcheck // best-effort test cleanup

	test.That(t, waitFor(t, func() bool { return len(runningInGroup(managed.PID())) == 0 }), test.ShouldBeNil)

	resp, err := client.KillCommand(t.Context(), &graftv1.KillCommandRequest{CommandId: managed.ID()})
	test.That(t, err, test.ShouldBeNil)
	test.That(t, resp.GetWasExited(), test.ShouldBeTrue)
	test.That(t, resp.GetExitStatus(), test.ShouldEqual, 3)
	test.That(t, resp.GetRestSignaled(), test.ShouldBeFalse)
	test.That(t, syscall.Kill(program, 0), test.ShouldBeNil)
}

// The shell of a kept command ends by itself, and a program still holds the output. A signal from the attached client has
// to reach it although the daemon does not know yet that the shell has ended.
func TestClientSignalAfterTheShellEnded(t *testing.T) {
	sockPath, srv := startTestRemoteDaemonWithServer(t)
	client := graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())

	runClient, commandID, _ := startCommandOnDaemon(t, client, "sh -c 'echo up; exec sleep 300' & exit 3",
		graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP)
	recvUntilStdoutContains(t, runClient, "up\n")

	managed, ok := srv.cmdRegistry.Get(commandID)
	test.That(t, ok, test.ShouldBeTrue)
	test.That(t, waitFor(t, func() bool { return !slices.Contains(runningInGroup(managed.PID()), managed.PID()) }), test.ShouldBeNil)

	err := runClient.Send(&graftv1.RunCommandRequest{Data: &graftv1.RunCommandRequest_Signal{Signal: SignalTerminate}})
	test.That(t, err, test.ShouldBeNil)
	test.That(t, waitFor(t, func() bool { return len(runningInGroup(managed.PID())) == 0 }), test.ShouldBeNil)
	test.That(t, recvExitStatus(t, runClient), test.ShouldEqual, 3)
}

// A process that has ended stays in its group until its parent takes the exit status. On macOS a signal to a group with
// no other process fails.
func TestRunningInGroup(t *testing.T) {
	child := exec.CommandContext(t.Context(), "sleep", "300")
	child.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	test.That(t, child.Start(), test.ShouldBeNil)
	test.That(t, runningInGroup(child.Process.Pid), test.ShouldResemble, []int{child.Process.Pid})

	test.That(t, child.Process.Kill(), test.ShouldBeNil)
	test.That(t, waitFor(t, func() bool { return len(runningInGroup(child.Process.Pid)) == 0 }), test.ShouldBeNil)
	test.That(t, child.Wait(), test.ShouldNotBeNil)

	// For kill these are not groups but all processes, or those of the caller's own group.
	test.That(t, runningInGroup(0), test.ShouldBeEmpty)
	test.That(t, runningInGroup(1), test.ShouldBeEmpty)
}

// A program that prints while it cleans up must not die from the closed output of its shell, also if the shell has a trap
// and an exit status of its own.
func TestOutputStaysOpenAfterSignal(t *testing.T) {
	// The holder has the default times, and the program needs longer than the output stays open without a signal.
	const slow = `sh -c 'trap "sleep 2.5; echo cleaned; exit" TERM; echo up; while :; do sleep 0.01; done' & wait`

	sockPath := startTestRemoteDaemon(t)
	client := graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())

	commands := []struct {
		script      string
		persistence graftv1.CommandPersistence
		wantStatus  int64
		runClient   graftv1.GraftService_RunCommandClient
	}{
		{slow, graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP, 143, nil},
		{"trap 'exit 0' TERM; " + slow, graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP, 0, nil},
		{"trap 'exit 5' TERM; " + slow, graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL, 5, nil},
	}

	// They clean up at the same time, which makes the test faster.
	for i, command := range commands {
		runClient, commandID, _ := startCommandOnDaemon(t, client, command.script, command.persistence)
		recvUntilStdoutContains(t, runClient, "up\n")

		_, err := client.KillCommand(t.Context(), &graftv1.KillCommandRequest{CommandId: commandID})
		test.That(t, err, test.ShouldBeNil)

		commands[i].runClient = runClient
	}

	for _, command := range commands {
		recvUntilStdoutContains(t, command.runClient, "cleaned\n")
		test.That(t, recvExitStatus(t, command.runClient), test.ShouldEqual, command.wantStatus)
	}
}
