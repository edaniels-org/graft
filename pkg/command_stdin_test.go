package graft

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.viam.com/test"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// numberedBytes returns count bytes in which each 4 are different.
func numberedBytes(count int) []byte {
	data := make([]byte, 0, count)
	for i := range uint32(count / 4) { //nolint:gosec // small
		data = binary.BigEndian.AppendUint32(data, i)
	}

	return data
}

// runBreakableCommand runs a shell script on the daemon. The returned func breaks the stream that the command uses, and it
// then attaches again.
func runBreakableCommand(
	t *testing.T,
	client graftv1.GraftServiceClient,
	script string,
	persistence graftv1.CommandPersistence,
) (*RemoteRunningCommand, func()) {
	t.Helper()

	streams := make(chan context.CancelFunc, 1)

	open := func(ctx context.Context, req *graftv1.RunCommandRequest) (runCommandStreamClient, *graftv1.RunCommandResponse, error) {
		streamCtx, breakStream := context.WithCancel(ctx)

		stream, err := client.RunCommand(streamCtx)
		if err != nil {
			breakStream()

			return nil, nil, errors.Wrap(err)
		}

		if sendErr := stream.Send(req); sendErr != nil {
			breakStream()

			return nil, nil, errors.Wrap(sendErr)
		}

		resp, err := stream.Recv()
		if err != nil {
			breakStream()

			return nil, nil, errors.Wrap(err)
		}

		streams <- breakStream

		return stream, resp, nil
	}

	req := startShellRequest(script, "")
	req.GetStart().Persistence = persistence

	stream, resp, err := open(t.Context(), req)
	test.That(t, err, test.ShouldBeNil)

	started := resp.GetStarted()

	return newResumableRemoteRunningCommand(t.Context(), stream, true, started.GetCommandId(), "conn1",
		func(ctx context.Context, stdoutOffset, stderrOffset uint64) (runCommandStreamClient, *graftv1.CommandAttached, error) {
			stream, resp, err := open(ctx, &graftv1.RunCommandRequest{Data: &graftv1.RunCommandRequest_Attach{
				Attach: &graftv1.AttachCommand{
					CommandId: started.GetCommandId(), StdoutOffset: stdoutOffset, StderrOffset: stderrOffset,
				},
			}})

			return stream, resp.GetAttached(), err
		}, 0, 0, nil, started.GetStdinOffset()), func() { (<-streams)() }
}

func TestStdinIsCompleteAcrossBrokenStreams(t *testing.T) {
	rc, breakStream := runBreakableCommand(t, graftv1.NewGraftServiceClient(connectToTestDaemon(t, startTestRemoteDaemon(t)).ClientConn()),
		"cat", graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL)

	input := numberedBytes(8 << 20)

	go func() {
		defer rc.Stdin().Close()

		// An odd size makes the streams break inside of chunks.
		for start := 0; start < len(input); start += 777_777 {
			if _, err := rc.Stdin().Write(input[start:min(start+777_777, len(input))]); err != nil {
				return
			}

			breakStream()
		}
	}()

	output, err := io.ReadAll(rc.Stdout())
	test.That(t, err, test.ShouldBeNil)
	test.That(t, len(output), test.ShouldEqual, len(input))
	test.That(t, bytes.Equal(output, input), test.ShouldBeTrue)

	exitStatus, err := rc.Wait()
	test.That(t, err, test.ShouldBeNil)
	test.That(t, exitStatus, test.ShouldEqual, 0)
}

// TestUnreadStdinDoesNotBlockOutput has a command that waits with its output until the client confirms some, and only then
// reads on.
func TestUnreadStdinDoesNotBlockOutput(t *testing.T) {
	rc, _ := runBreakableCommand(t, graftv1.NewGraftServiceClient(connectToTestDaemon(t, startTestRemoteDaemon(t)).ClientConn()),
		"cat", graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL)

	input := numberedBytes(16 << 20)
	accepted := make(chan struct{}, len(input))

	go func() {
		defer close(accepted)
		defer rc.Stdin().Close()

		for chunk := input; len(chunk) > 0; chunk = chunk[1<<10:] {
			if _, err := rc.Stdin().Write(chunk[:1<<10]); err != nil {
				return
			}

			accepted <- struct{}{}
		}
	}()

	// Nothing reads the output, so at some point the command stops reading.
	for full := false; !full; {
		select {
		case <-accepted:
		case <-time.After(time.Second):
			full = true
		}
	}

	output := make(chan []byte, 1)

	go func() {
		data, _ := io.ReadAll(rc.Stdout()) //nolint:errcheck // checked by its content
		output <- data
	}()

	select {
	case data := <-output:
		test.That(t, bytes.Equal(data, input), test.ShouldBeTrue)
	case <-time.After(30 * time.Second):
		t.Fatal("the command is stuck")
	}
}

func TestStdinAfterAttachToDaemonThatLostCount(t *testing.T) {
	for name, tc := range map[string]struct {
		before   uint64
		attached *graftv1.CommandAttached
		sent     string
		resumes  bool
	}{
		"older daemon":                     {0, &graftv1.CommandAttached{Running: true}, "ab", false},
		"older daemon after a newer one":   {5, &graftv1.CommandAttached{Running: true}, "ab", false},
		"another count":                    {5, &graftv1.CommandAttached{Running: true, StdinOffset: 9}, "ab", false},
		"newer daemon after an older one":  {0, &graftv1.CommandAttached{Running: true, StdinOffset: 9}, "ab", false},
		"nothing was sent":                 {0, &graftv1.CommandAttached{Running: true}, "", true},
		"nothing was sent, another count":  {5, &graftv1.CommandAttached{Running: true, StdinOffset: 9}, "", true},
		"terminal":                         {0, &graftv1.CommandAttached{Running: true, Pty: true}, "ab", true},
		"the command has exited meanwhile": {0, &graftv1.CommandAttached{}, "ab", true},
	} {
		t.Run(name, func(t *testing.T) {
			sent := make(chan string, 4)
			send := func(req *graftv1.RunCommandRequest) error {
				if data := req.GetStdin(); data != nil {
					sent <- string(data)
				}

				return nil
			}
			stream1, stream2, stream3 := newFakeRunStream(t.Context(), send), newFakeRunStream(t.Context(), send),
				newFakeRunStream(t.Context(), send)
			attaches := 0
			ended := make(chan struct{})

			rc := newResumableRemoteRunningCommand(t.Context(), stream1, true, "cmd1", "conn1",
				func(context.Context, uint64, uint64) (runCommandStreamClient, *graftv1.CommandAttached, error) {
					if attaches++; attaches == 1 {
						return stream2, tc.attached, nil
					}

					// The daemon has taken "more" since.
					return stream3, &graftv1.CommandAttached{Running: true, StdinOffset: tc.attached.GetStdinOffset() + 4}, nil
				}, 0, 0, func() { close(ended) }, tc.before)

			if tc.sent != "" {
				_, err := rc.Stdin().Write([]byte(tc.sent))
				test.That(t, err, test.ShouldBeNil)
				test.That(t, <-sent, test.ShouldEqual, tc.sent)
			}

			stream1.recvCh <- fakeRecvItem{err: status.Error(codes.Unavailable, "transport broke")}

			if !tc.resumes {
				_, err := rc.Wait()
				test.That(t, err, test.ShouldNotBeNil)
				test.That(t, err.Error(), test.ShouldContainSubstring, "can not tell how much of the input")
				<-ended

				return
			}

			// Output of the new stream proves that it replaced the broken one.
			stream2.recvCh <- stdoutResp("x")

			_, err := io.ReadFull(rc.Stdout(), make([]byte, 1))
			test.That(t, err, test.ShouldBeNil)

			_, err = rc.Stdin().Write([]byte("more"))
			test.That(t, err, test.ShouldBeNil)
			// Nothing is sent again.
			test.That(t, <-sent, test.ShouldEqual, "more")

			last := stream2

			if tc.attached.GetStdinOffset() != 0 {
				stream2.recvCh <- stdoutResp("x")

				stream2.recvCh <- fakeRecvItem{err: status.Error(codes.Unavailable, "transport broke")}

				last = stream3
				last.recvCh <- stdoutResp("x")

				_, err = io.ReadFull(rc.Stdout(), make([]byte, 2))
				test.That(t, err, test.ShouldBeNil)

				_, err = rc.Stdin().Write([]byte("again"))
				test.That(t, err, test.ShouldBeNil)
				test.That(t, <-sent, test.ShouldEqual, "again")
			}

			last.recvCh <- exitResp(0)

			_, err = rc.Wait()
			test.That(t, err, test.ShouldBeNil)
		})
	}
}

func TestStdinOfReplacedClientIsNotTaken(t *testing.T) {
	reg := NewCommandRegistry("")
	managed := startManagedCommand(t, reg, []string{"sh", "-c", "sleep 0.5; cat | wc -c"},
		ManagedCommandSpec{Display: "count", Persistence: persistenceKill})

	first := managed.attach()
	firstDone := make(chan struct{})

	go func() {
		defer close(firstDone)

		// An older client sends more than there is room for.
		managed.writeStdin(first, make([]byte, 3*stdinWindow))
	}()

	test.That(t, waitFor(t, func() bool { return managed.stdin.ring.EndOffset() > first.stdinOffset }), test.ShouldBeNil)

	second := managed.attach()
	taken := second.stdinOffset - first.stdinOffset
	test.That(t, taken, test.ShouldBeBetweenOrEqual, uint64(1), uint64(3*stdinWindow))
	<-firstDone
	managed.writeStdin(first, []byte("late"))
	managed.writeStdin(second, []byte("next"))
	test.That(t, managed.CloseStdinFromClient(), test.ShouldBeNil)
	waitDone(t, managed)

	output, _ := managed.outRing().retained()
	test.That(t, strings.TrimSpace(string(output)), test.ShouldEqual, strconv.FormatUint(taken+4, 10))

	terminal := startManagedCommand(t, reg, []string{"true"}, ManagedCommandSpec{Display: "true", Pty: true})
	test.That(t, terminal.attach().stdinOffset, test.ShouldEqual, uint64(0))
	waitDone(t, terminal)
}

func TestStdinFollowsUnreadStdinOfReplacedClient(t *testing.T) {
	sockPath, srv := startTestRemoteDaemonWithServer(t)
	client := graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())
	goOn := filepath.Join(t.TempDir(), "go on")
	first, _ := runBreakableCommand(t, client, "until [ -e '"+goOn+"' ]; do sleep 0.05; done; cat",
		graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL)

	// The second client sends more than fits before a confirmation.
	input := numberedBytes(8 << 20)
	unread := input[:1<<20]
	_, err := first.Stdin().Write(unread)
	test.That(t, err, test.ShouldBeNil)

	managed, ok := srv.cmdRegistry.Get(first.CommandID())
	test.That(t, ok, test.ShouldBeTrue)
	test.That(t, waitFor(t, func() bool {
		return managed.stdin.ring.EndOffset() == managed.stdin.start+uint64(len(unread))
	}), test.ShouldBeNil)

	stream, err := client.RunCommand(t.Context())
	test.That(t, err, test.ShouldBeNil)
	test.That(t, stream.Send(&graftv1.RunCommandRequest{Data: &graftv1.RunCommandRequest_Attach{
		Attach: &graftv1.AttachCommand{CommandId: first.CommandID()},
	}}), test.ShouldBeNil)

	resp, err := stream.Recv()
	test.That(t, err, test.ShouldBeNil)

	second := newResumableRemoteRunningCommand(t.Context(), stream, true, first.CommandID(), "conn1",
		func(context.Context, uint64, uint64) (runCommandStreamClient, *graftv1.CommandAttached, error) {
			return nil, nil, status.Error(codes.NotFound, "the stream must not need to resume")
		}, 0, 0, nil, resp.GetAttached().GetStdinOffset())

	go func() {
		defer second.Stdin().Close()

		//nolint:errcheck // checked by the output
		second.Stdin().Write(input[len(unread):])
	}()

	test.That(t, os.WriteFile(goOn, nil, 0o600), test.ShouldBeNil)

	output := make(chan []byte, 1)

	go func() {
		data, _ := io.ReadAll(second.Stdout()) //nolint:errcheck // checked by its content
		output <- data
	}()

	select {
	case data := <-output:
		test.That(t, len(data), test.ShouldEqual, len(input))
		test.That(t, bytes.Equal(data, input), test.ShouldBeTrue)
	case <-time.After(30 * time.Second):
		t.Fatal("the command is stuck")
	}
}

func TestStdinReachesWhatTheCommandLeft(t *testing.T) {
	managed := startManagedCommand(t, NewCommandRegistry(""), []string{"sh", "-c", "exec 3<&0; cat <&3 &"},
		ManagedCommandSpec{Display: "cat", Persistence: persistenceKill})
	handle := managed.attach()

	test.That(t, waitFor(t, func() bool {
		running := runningInGroup(managed.PID())

		return len(running) == 1 && running[0] != managed.PID()
	}), test.ShouldBeNil)

	managed.writeStdin(handle, []byte("late"))
	test.That(t, managed.CloseStdinFromClient(), test.ShouldBeNil)
	waitDone(t, managed)

	output, _ := managed.outRing().retained()
	test.That(t, string(output), test.ShouldEqual, "late")
}

func TestStdinOfEndedCommandEnds(t *testing.T) {
	reg := NewCommandRegistry("")
	managed := startManagedCommand(t, reg, []string{"true"}, ManagedCommandSpec{Display: "true"})
	waitDone(t, managed)

	timeout, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	_, _, err := managed.stdin.ring.ReadAt(managed.stdin.start, timeout.Done())
	test.That(t, err, test.ShouldEqual, io.EOF)

	// A count can not be taken for that of an earlier daemon.
	later := startManagedCommand(t, reg, []string{"true"}, ManagedCommandSpec{Display: "true"})
	test.That(t, later.stdin.start, test.ShouldBeGreaterThan, managed.stdin.start)
	waitDone(t, later)
}
