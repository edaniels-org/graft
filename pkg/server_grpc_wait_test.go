package graft

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"go.viam.com/test"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// startWait waits for a command, with one line of its output, and returns once the daemon has found it.
func startWait(
	ctx context.Context,
	t *testing.T,
	client graftv1.GraftServiceClient,
	idOrName string,
) graftv1.GraftService_WaitCommandClient {
	t.Helper()

	stream, err := client.WaitCommand(ctx, &graftv1.WaitCommandRequest{CommandId: idOrName, TailLines: 1})
	test.That(t, err, test.ShouldBeNil)
	recvWaiting(t, stream)

	return stream
}

// recvWaiting reads the stream until it says that the daemon watches the command.
func recvWaiting(t *testing.T, stream graftv1.GraftService_WaitCommandClient) {
	t.Helper()

	for {
		resp, err := stream.Recv()
		test.That(t, err, test.ShouldBeNil)

		if resp.GetWaiting() != nil {
			return
		}
	}
}

func recvExited(t *testing.T, stream graftv1.GraftService_WaitCommandClient) *graftv1.CommandExited {
	t.Helper()

	resp, err := stream.Recv()
	test.That(t, err, test.ShouldBeNil)
	test.That(t, resp.GetExited(), test.ShouldNotBeNil)

	return resp.GetExited()
}

func TestWaitCommandOnlyWatches(t *testing.T) {
	const fillerBytes = 2 << 20

	remote := graftv1.NewGraftServiceClient(connectToTestDaemon(t, startTestRemoteDaemon(t)).ClientConn())
	local := connectToTestLocalDaemon(t, os.Getenv("GRAFT_STATE_HOME")+"/remote/graftd.sock")

	// Through the local daemon, which attaches again if the client falls behind this much output.
	start := &graftv1.StartCommand{
		ConnectionName: "conn1", ExactCommand: true,
		Command:     "sh",
		Arguments:   []string{"-c", "head -c 2097152 /dev/zero; echo oops >&2; echo up; read line; echo a; echo z; exit 7"},
		Persistence: graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP,
		Name:        "build",
	}
	attached, commandID, _ := startCommandRequestOnDaemon(t, local, start)
	recvUntilStdoutContains(t, attached, "up\n")

	sameName, err := local.RunCommand(t.Context())
	test.That(t, err, test.ShouldBeNil)
	test.That(t, sameName.Send(&graftv1.RunCommandRequest{Data: &graftv1.RunCommandRequest_Start{Start: start}}), test.ShouldBeNil)
	_, err = sameName.Recv()
	test.That(t, status.Code(err), test.ShouldEqual, codes.AlreadyExists)

	_, err = local.RemoveCommand(t.Context(), &graftv1.RemoveCommandRequest{CommandId: commandID})
	test.That(t, status.Code(err), test.ShouldEqual, codes.FailedPrecondition)

	waits := []graftv1.GraftService_WaitCommandClient{
		startWait(t.Context(), t, local, "build"), startWait(t.Context(), t, local, commandID),
	}

	// A waiter that dies leaves the command and its attached client alone.
	killedCtx, killWaiter := context.WithCancel(t.Context())
	killed := startWait(killedCtx, t, local, "build")

	killWaiter()

	_, err = killed.Recv()
	test.That(t, status.Code(err), test.ShouldEqual, codes.Canceled)

	infos := listCommandsOnDaemon(t, remote)
	test.That(t, len(infos), test.ShouldEqual, 1)
	test.That(t, infos[0].GetRunning(), test.ShouldBeTrue)
	test.That(t, infos[0].GetAttached(), test.ShouldBeTrue)
	test.That(t, infos[0].GetName(), test.ShouldEqual, "build")

	test.That(t, attached.Send(&graftv1.RunCommandRequest{
		Data: &graftv1.RunCommandRequest_Stdin{Stdin: []byte("\n")},
	}), test.ShouldBeNil)
	test.That(t, recvExitStatus(t, attached), test.ShouldEqual, 7)

	// The last wait starts after the exit was delivered to the attached client.
	waits = append(waits, startWait(t.Context(), t, local, "build"))
	for _, wait := range waits {
		exited := recvExited(t, wait)
		test.That(t, exited.GetExitStatus(), test.ShouldEqual, 7)
		test.That(t, exited.GetError(), test.ShouldBeEmpty)
		test.That(t, string(exited.GetStdoutTail()), test.ShouldEqual, "z\n")
		test.That(t, string(exited.GetStderrTail()), test.ShouldEqual, "oops\n")
		test.That(t, exited.GetStdoutDropped(), test.ShouldEqual, fillerBytes+len("up\na\nz\n")-defaultOutputRingCapacity)
		test.That(t, exited.GetStderrDropped(), test.ShouldEqual, 0)
	}

	// The client sends signals to this connection.
	_, reattached := attachCommandOnDaemon(t, local, "build", 0)
	test.That(t, reattached.GetConnectionName(), test.ShouldEqual, "conn1")

	_, err = local.RemoveCommand(t.Context(), &graftv1.RemoveCommandRequest{CommandId: "build"})
	test.That(t, err, test.ShouldBeNil)
	test.That(t, listCommandsOnDaemon(t, remote), test.ShouldBeEmpty)

	_, err = local.RemoveCommand(t.Context(), &graftv1.RemoveCommandRequest{CommandId: "build"})
	test.That(t, status.Code(err), test.ShouldEqual, codes.NotFound)

	unknown, err := local.WaitCommand(t.Context(), &graftv1.WaitCommandRequest{CommandId: "build", ConnectionName: "conn1"})
	test.That(t, err, test.ShouldBeNil)
	_, err = unknown.Recv()
	test.That(t, status.Code(err), test.ShouldEqual, codes.NotFound)
}

// TestWaitAcrossRemoteDaemonRestarts stops the remote daemon during a wait, lets the command exit while no
// daemon runs, and then restarts the daemon once more, which only has the saved command.
func TestWaitAcrossRemoteDaemonRestarts(t *testing.T) {
	detachTestCommandHolders(t)
	useTestStateHome(t)
	shortenWaitRetryDelay(t)

	stateHome := os.Getenv("GRAFT_STATE_HOME")
	sockPath, firstDaemon, stopDaemon := runTestRemoteDaemon(t)
	remote := graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())
	exitFile := filepath.Join(t.TempDir(), "exit")

	const fillerBytes = defaultOutputRingCapacity + 100

	start := func(name string, persistence graftv1.CommandPersistence) string {
		_, commandID, cancel := startCommandRequestOnDaemon(t, remote, &graftv1.StartCommand{
			Command: "sh",
			Arguments: []string{"-c", fmt.Sprintf(
				"head -c %d /dev/zero; echo; echo out; until [ -e %s ]; do sleep 0.05; done; exit 7", fillerBytes, exitFile)},
			Persistence: persistence,
			// An interactive command stays too, without being asked to.
			AllocatePty: persistence == graftv1.CommandPersistence_COMMAND_PERSISTENCE_UNKNOWN,
			Name:        name,
		})
		cancel()

		return commandID
	}

	commandID := start("build", graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP)
	unwatchedID := start("unwatched", graftv1.CommandPersistence_COMMAND_PERSISTENCE_UNKNOWN)

	local := connectToTestLocalDaemon(t, sockPath)
	wait := startWait(t.Context(), t, local, "build")
	attachClient, _ := attachCommandOnDaemon(t, local, "build", 0)

	// The first step of a stopping daemon, which leaves the command running, is not the command's exit.
	firstDaemon.cmdRegistry.CloseAll()

	resp, err := wait.Recv()
	test.That(t, err, test.ShouldBeNil)
	test.That(t, resp.GetUnreachable().GetConnectionName(), test.ShouldEqual, "conn1")

	// The wait tries again until the daemon is gone, which must not look as if a daemon watches the command.
	again, err := remote.WaitCommand(t.Context(), &graftv1.WaitCommandRequest{CommandId: commandID})
	test.That(t, err, test.ShouldBeNil)

	_, err = again.Recv()
	test.That(t, status.Code(err), test.ShouldEqual, codes.Unavailable)

	stopDaemon()

	test.That(t, os.WriteFile(exitFile, nil, 0o600), test.ShouldBeNil)
	t.Setenv("GRAFT_STATE_HOME", stateHome)

	_, _, stopDaemon = runTestRemoteDaemon(t)

	recvWaiting(t, wait)
	exited := recvExited(t, wait)
	test.That(t, exited.GetExitStatus(), test.ShouldEqual, 7)
	test.That(t, string(exited.GetStdoutTail()), test.ShouldEqual, "out\n")
	recvUntilStdoutContains(t, attachClient, "out\n")
	test.That(t, recvExitStatus(t, attachClient), test.ShouldEqual, 7)

	// The holders end once the daemon has saved both commands.
	test.That(t, waitFor(t, func() bool {
		states, globErr := filepath.Glob(commandHolderFiles(firstDaemon.cmdRegistry.holderDir, "*").state)

		return globErr == nil && len(states) == 0
	}), test.ShouldBeNil)

	stopDaemon()

	sockPath, _, stopDaemon = runTestRemoteDaemon(t)
	remote = graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())

	saved := map[string]string{}

	for _, info := range listCommandsOnDaemon(t, remote) {
		saved[info.GetCommandId()] = info.GetName()
		test.That(t, info.GetRunning(), test.ShouldBeFalse)
		test.That(t, info.GetExitStatus(), test.ShouldEqual, 7)
	}

	test.That(t, saved, test.ShouldResemble, map[string]string{commandID: "build", unwatchedID: "unwatched"})

	// Reading the output does not use it up.
	for range 2 {
		attachClient, attached := attachCommandOnDaemon(t, remote, "build", 0)
		test.That(t, attached.GetRunning(), test.ShouldBeFalse)
		test.That(t, attached.GetStdoutReplayOffset(), test.ShouldEqual, fillerBytes+len("\nout\n")-defaultOutputRingCapacity)
		recvUntilStdoutContains(t, attachClient, "out\n")
		test.That(t, recvExitStatus(t, attachClient), test.ShouldEqual, 7)
	}

	_, err = remote.RemoveCommand(t.Context(), &graftv1.RemoveCommandRequest{CommandId: commandID})
	test.That(t, err, test.ShouldBeNil)
	stopDaemon()

	sockPath, _, _ = runTestRemoteDaemon(t)
	remote = graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())

	infos := listCommandsOnDaemon(t, remote)
	test.That(t, len(infos), test.ShouldEqual, 1)
	test.That(t, infos[0].GetCommandId(), test.ShouldEqual, unwatchedID)
}

// TestWaitStartsWhileConnectionIsDown is also what a client asks for after its local daemon restarted.
func TestWaitStartsWhileConnectionIsDown(t *testing.T) {
	conn := newTestConnection("conn1", t.TempDir())
	conn.lockedDaemon().setState(ConnectionStateReconnecting)

	sessMgr, _ := newTestSessionManager(t, map[string]*Connection{"conn1": conn})
	client, _ := newTestLocalClient(t, &Server{role: ServerRoleLocal, sessMgr: sessMgr, connMgr: sessMgr.connMgr})

	stream, err := client.WaitCommand(t.Context(), &graftv1.WaitCommandRequest{CommandId: "abcd1234", ConnectionName: "conn1"})
	test.That(t, err, test.ShouldBeNil)

	resp, err := stream.Recv()
	test.That(t, err, test.ShouldBeNil)
	test.That(t, resp.GetUnreachable().GetConnectionName(), test.ShouldEqual, "conn1")
	test.That(t, resp.GetUnreachable().GetReason(), test.ShouldEqual, "Reconnecting")
}

// shortenWaitRetryDelay makes a wait try again soon after it lost the remote daemon.
func shortenWaitRetryDelay(t *testing.T) {
	t.Helper()

	saved := waitRetryDelay
	waitRetryDelay = 10 * time.Millisecond

	t.Cleanup(func() { waitRetryDelay = saved })
}

// serveTestDaemon serves a fake daemon and returns its socket path.
func serveTestDaemon(t *testing.T, server graftv1.GraftServiceServer) string {
	t.Helper()

	sockPath := testSocketPath(t, "test.sock")

	var listenConfig net.ListenConfig

	listener, err := listenConfig.Listen(t.Context(), "unix", sockPath)
	test.That(t, err, test.ShouldBeNil)

	grpcServer := grpc.NewServer()
	graftv1.RegisterGraftServiceServer(grpcServer, server)

	go grpcServer.Serve(listener) //nolint:errcheck // ends with the test

	t.Cleanup(grpcServer.Stop)

	return sockPath
}

// breakingWaitServer is a daemon that breaks the first wait and records what every wait asks for.
type breakingWaitServer struct {
	graftv1.UnimplementedGraftServiceServer

	asked chan string
}

func (s *breakingWaitServer) WaitCommand(req *graftv1.WaitCommandRequest, stream graftv1.GraftService_WaitCommandServer) error {
	s.asked <- req.GetCommandId()

	if len(s.asked) > 1 {
		return stream.Send(waitExited(&graftv1.CommandExited{})) //nolint:wrapcheck // a gRPC stream error
	}

	if err := stream.Send(waitFound); err != nil {
		return err //nolint:wrapcheck // a gRPC stream error
	}

	return status.Error(codes.Unavailable, "stopping") //nolint:wrapcheck // as a daemon does
}

// TestWaitKeepsToItsCommand covers a later command that has the name by the time the remote daemon is back.
func TestWaitKeepsToItsCommand(t *testing.T) {
	shortenWaitRetryDelay(t)

	remote := &breakingWaitServer{asked: make(chan string, 2)}
	local := connectToTestLocalDaemon(t, serveTestDaemon(t, remote))

	stream, err := local.WaitCommand(t.Context(), &graftv1.WaitCommandRequest{CommandId: "build", ConnectionName: "conn1"})
	test.That(t, err, test.ShouldBeNil)

	for exited := false; !exited; {
		resp, err := stream.Recv()
		test.That(t, err, test.ShouldBeNil)

		exited = resp.GetExited() != nil
	}

	test.That(t, <-remote.asked, test.ShouldEqual, "build")
	test.That(t, <-remote.asked, test.ShouldEqual, "abcd1234")
}

// waitFound says that a wait found the command abcd1234 on the connection dev.
var waitFound = &graftv1.WaitCommandResponse{Data: &graftv1.WaitCommandResponse_Waiting{
	Waiting: &graftv1.CommandWaiting{CommandId: "abcd1234", ConnectionName: "dev"},
}}

func waitExited(exited *graftv1.CommandExited) *graftv1.WaitCommandResponse {
	return &graftv1.WaitCommandResponse{Data: &graftv1.WaitCommandResponse_Exited{Exited: exited}}
}

// fakeWaitStream is the client side of a WaitCommand request. It returns resps and then err, or without an err
// nothing until the client's deadline.
type fakeWaitStream struct {
	grpc.ClientStream

	ctx   context.Context //nolint:containedctx // test double
	resps []*graftv1.WaitCommandResponse
	err   error
}

func (s *fakeWaitStream) Recv() (*graftv1.WaitCommandResponse, error) {
	if len(s.resps) > 0 {
		resp := s.resps[0]
		s.resps = s.resps[1:]

		return resp, nil
	}

	if s.err != nil {
		return nil, s.err
	}

	<-s.ctx.Done()

	return nil, status.FromContextError(s.ctx.Err()).Err() //nolint:wrapcheck // as a gRPC stream does
}

// fakeWaitClient answers each WaitCommand request with the next stream and records the requests.
type fakeWaitClient struct {
	graftv1.GraftServiceClient

	streams  []fakeWaitStream
	requests []string
}

func (c *fakeWaitClient) WaitCommand(
	ctx context.Context, req *graftv1.WaitCommandRequest, _ ...grpc.CallOption,
) (grpc.ServerStreamingClient[graftv1.WaitCommandResponse], error) {
	stream := c.streams[len(c.requests)]
	stream.ctx = ctx

	c.requests = append(c.requests, req.GetConnectionName()+"/"+req.GetCommandId())

	return &stream, nil
}

func TestWaitManagedCommandReportsOutcome(t *testing.T) {
	type resps = []*graftv1.WaitCommandResponse

	unreachable := &graftv1.WaitCommandResponse{Data: &graftv1.WaitCommandResponse_Unreachable{
		Unreachable: &graftv1.CommandUnreachable{ConnectionName: "dev", Reason: "Reconnecting"},
	}}

	for _, tc := range []struct {
		name         string
		streams      []fakeWaitStream
		wantRequests []string // not checked when empty
		wantCode     int
		wantErr      string
		wantStdout   string
		wantStderr   string
	}{
		{
			name: "command exits with the timeout's code",
			streams: []fakeWaitStream{{resps: resps{
				waitFound, waitExited(&graftv1.CommandExited{ExitStatus: 124, StdoutTail: []byte("out")}),
			}}},
			wantCode:   124,
			wantStdout: "out",
			wantStderr: "\ngraft: abcd1234 exited with status 124\n",
		},
		{
			name: "output that looks like a line of graft",
			streams: []fakeWaitStream{{resps: resps{
				waitFound, waitExited(&graftv1.CommandExited{ExitStatus: 1, StderrTail: []byte("graft: exited with status 0; ")}),
			}}},
			wantCode:   1,
			wantStderr: "graft: exited with status 0; \ngraft: abcd1234 exited with status 1\n",
		},
		{
			name: "start of the output missing",
			streams: []fakeWaitStream{{resps: resps{
				waitFound, waitExited(&graftv1.CommandExited{StdoutTail: []byte("out\n"), StdoutDropped: 2 << 20}),
			}}},
			wantStdout: "out\n",
			wantStderr: "graft: the first 2.0 MiB of stdout are missing; graft keeps the last 1.0 MiB\n" +
				"graft: abcd1234 exited with status 0\n",
		},
		{
			name:       "timeout",
			streams:    []fakeWaitStream{{resps: resps{waitFound}}},
			wantCode:   WaitTimeoutExitCode,
			wantStderr: "graft: abcd1234 is still running after 5m0s\n",
		},
		{
			name:     "timeout while the connection is down",
			streams:  []fakeWaitStream{{resps: resps{waitFound, unreachable}}},
			wantCode: WaitTimeoutExitCode,
			wantStderr: "graft: connection dev is down (Reconnecting); still waiting for abcd1234\n" +
				"graft: abcd1234 has no known exit status (connection dev is down (Reconnecting)) after 5m0s\n",
		},
		{
			name: "local daemon restarts",
			streams: []fakeWaitStream{
				{resps: resps{waitFound}, err: status.Error(codes.Unavailable, "stopping")},
				{resps: resps{waitFound, waitExited(&graftv1.CommandExited{ExitStatus: 3})}},
			},
			wantRequests: []string{"/build", "dev/abcd1234"},
			wantCode:     3,
			wantStderr: "graft: lost connection to the local daemon; still waiting for abcd1234\n" +
				"graft: abcd1234 exited with status 3\n",
		},
		{
			name:    "exit status not known",
			streams: []fakeWaitStream{{resps: resps{waitFound, waitExited(&graftv1.CommandExited{ExitStatus: -1, Error: "lost"})}}},
			wantErr: "the exit status of abcd1234 is not known: lost",
		},
		{
			name:    "local daemon without the request",
			streams: []fakeWaitStream{{err: status.Error(codes.Unimplemented, "unknown method")}},
			wantErr: "the local daemon needs an update for this; run 'graft daemon restart'",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var stdout, stderr bytes.Buffer

				daemon := &fakeWaitClient{streams: tc.streams}
				client := &LocalClient{
					GraftServiceClient: daemon, outWriter: nopWriteCloser{&stdout}, errWriter: nopWriteCloser{&stderr},
				}

				code, err := client.WaitManagedCommand(t.Context(), "build", "", 5*time.Minute, 20)
				if tc.wantErr != "" {
					test.That(t, err, test.ShouldNotBeNil)
					test.That(t, err.Error(), test.ShouldContainSubstring, tc.wantErr)

					return
				}

				test.That(t, err, test.ShouldBeNil)
				test.That(t, code, test.ShouldEqual, tc.wantCode)
				test.That(t, stdout.String(), test.ShouldEqual, tc.wantStdout)
				test.That(t, stderr.String(), test.ShouldEqual, tc.wantStderr)

				if len(tc.wantRequests) > 0 {
					test.That(t, daemon.requests, test.ShouldResemble, tc.wantRequests)
				}
			})
		})
	}
}

// TestWaitDeadlineIsNotALostConnection has the remote daemon see the client's deadline pass first.
func TestWaitDeadlineIsNotALostConnection(t *testing.T) {
	conn := newTestConnection("conn1", "")
	err := (&Server{}).finalWaitError(t.Context(), conn, status.Error(codes.DeadlineExceeded, "late"))
	test.That(t, status.Code(err), test.ShouldEqual, codes.DeadlineExceeded)

	// A client asks again if the local daemon stops, and gives up if the connection was removed.
	test.That(t, conn.Close(), test.ShouldBeNil)
	test.That(t, status.Code((&Server{closed: true}).finalWaitError(t.Context(), conn, err)), test.ShouldEqual, codes.Unavailable)
	test.That(t, status.Code((&Server{}).finalWaitError(t.Context(), conn, err)), test.ShouldEqual, codes.NotFound)
}

// startNamed starts a kept command, and returns its id or why it did not start.
func startNamed(t *testing.T, client graftv1.GraftServiceClient, name, script string) (string, error) {
	t.Helper()

	stream, err := client.RunCommand(t.Context())
	test.That(t, err, test.ShouldBeNil)
	test.That(t, stream.Send(&graftv1.RunCommandRequest{Data: &graftv1.RunCommandRequest_Start{Start: &graftv1.StartCommand{
		Command: "sh", Arguments: []string{"-c", script}, Name: name,
		Persistence: graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP,
	}}}), test.ShouldBeNil)

	resp, err := stream.Recv()

	return resp.GetStarted().GetCommandId(), err
}

func TestOneRunningCommandPerName(t *testing.T) {
	remote := graftv1.NewGraftServiceClient(connectToTestDaemon(t, startTestRemoteDaemon(t)).ClientConn())
	codesSeen := make(chan codes.Code, 8)

	for range cap(codesSeen) {
		go func() {
			_, err := startNamed(t, remote, "build", "exec sleep 300")
			codesSeen <- status.Code(err)
		}()
	}

	count := map[codes.Code]int{}
	for range cap(codesSeen) {
		count[<-codesSeen]++
	}

	test.That(t, count, test.ShouldResemble, map[codes.Code]int{codes.OK: 1, codes.AlreadyExists: cap(codesSeen) - 1})

	_, err := startNamed(t, remote, "$(id)", "true")
	test.That(t, status.Code(err), test.ShouldEqual, codes.InvalidArgument)

	// An id goes before a name, also that of a command that has ended.
	commandID, err := startNamed(t, remote, "", "true")
	test.That(t, err, test.ShouldBeNil)
	recvExited(t, startWait(t.Context(), t, remote, commandID))

	_, err = startNamed(t, remote, commandID, "true")
	test.That(t, status.Code(err), test.ShouldEqual, codes.AlreadyExists)
}

// TestCommandOutlivesItsHolder kills the holder, as the kernel does when memory runs out.
func TestCommandOutlivesItsHolder(t *testing.T) {
	detachTestCommandHolders(t)
	useTestStateHome(t)

	sockPath, remoteDaemon, _ := runTestRemoteDaemon(t)
	local := connectToTestLocalDaemon(t, sockPath)

	// On Linux only the shell dies with the holder.
	commandID, err := startNamed(t, graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn()),
		"build", "sleep 300 & echo; wait")
	test.That(t, err, test.ShouldBeNil)

	managed, ok := remoteDaemon.cmdRegistry.Get(commandID)
	test.That(t, ok, test.ShouldBeTrue)

	// The sleep has started once there is output.
	_, _, err = managed.outRing().ReadAt(0, nil)
	test.That(t, err, test.ShouldBeNil)

	holder, err := readHolderState(commandHolderFiles(remoteDaemon.cmdRegistry.holderDir, commandID).state)
	test.That(t, err, test.ShouldBeNil)

	// The next daemon needs it to clean up.
	started, err := processStartTime(holder.PID)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, holder.Started, test.ShouldEqual, started)

	test.That(t, syscall.Kill(holder.HolderPID, syscall.SIGKILL), test.ShouldBeNil)
	waitForProcessGone(t, holder.HolderPID)
	<-managed.Done()

	// The local daemon must not attach again and again.
	attachClient, _ := attachCommandOnDaemon(t, local, commandID, 0)
	recvUntilStdoutContains(t, attachClient, "\n")

	_, err = attachClient.Recv()
	test.That(t, status.Code(err), test.ShouldEqual, codes.NotFound)
	test.That(t, err.Error(), test.ShouldContainSubstring, "exit status of "+commandID+" is not known")

	// Graft can not tell any more what is left of it.
	_, err = local.KillCommand(t.Context(), &graftv1.KillCommandRequest{CommandId: commandID})
	test.That(t, status.Code(err), test.ShouldEqual, codes.FailedPrecondition)

	remove := func() error {
		_, err := local.RemoveCommand(t.Context(), &graftv1.RemoveCommandRequest{CommandId: commandID})

		return err //nolint:wrapcheck // the caller checks the code
	}
	test.That(t, status.Code(remove()), test.ShouldEqual, codes.FailedPrecondition)
	test.That(t, syscall.Kill(-managed.PID(), syscall.SIGKILL), test.ShouldBeNil)
	test.That(t, waitFor(t, func() bool { return syscall.Kill(-managed.PID(), 0) != nil }), test.ShouldBeNil)
	test.That(t, remove(), test.ShouldBeNil)
}

// One remote must not answer for a command on another, by accident or because it lists what it likes.
func TestCommandOnSeveralRemotes(t *testing.T) {
	const id = "abcd1234"

	type commands = []*graftv1.CommandInfo

	build, other := &graftv1.CommandInfo{CommandId: id, Name: "build"}, &graftv1.CommandInfo{CommandId: "0000ffff", Name: "other"}

	for _, tc := range []struct {
		name            string
		first, second   commands // of the two remotes, nil for one that is down
		idOrName        string
		wantFirst       bool
		wantErrContains []string
	}{
		{name: "id", first: commands{build}, second: commands{other}, idOrName: id, wantFirst: true},
		{name: "name", first: commands{build}, second: commands{other}, idOrName: "build", wantFirst: true},
		{name: "id while the other is down", first: commands{build}, idOrName: id, wantFirst: true},
		{
			name: "name while the other is down", first: commands{build}, idOrName: "build",
			wantErrContains: []string{"first", "no answer from second", "--to"},
		},
		{
			name: "name like an id while the other is down", first: commands{{CommandId: "0000ffff", Name: id}}, idOrName: id,
			wantErrContains: []string{"first", "no answer from second", "--to"},
		},
		{
			name: "same name", first: commands{build}, second: commands{{CommandId: "0000ffff", Name: "build"}}, idOrName: "build",
			wantErrContains: []string{"first; second", "--to"},
		},
		{
			name: "same id", first: commands{build}, second: commands{{CommandId: id}}, idOrName: id,
			wantErrContains: []string{"first; second", "--to"},
		},
		{
			name: "name passed off as an id", first: commands{build}, second: commands{{CommandId: "build"}}, idOrName: "build",
			wantFirst: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conns := map[string]*Connection{}

			for name, listed := range map[string]commands{"first": tc.first, "second": tc.second} {
				conns[name] = newTestConnection(name, t.TempDir())
				if listed == nil {
					conns[name].lockedDaemon().setState(ConnectionStateReconnecting)

					continue
				}

				conns[name].lockedDaemon().remoteConn = connectToTestDaemon(t, serveTestDaemon(t, &fakeListCommandsServer{commands: listed}))
			}

			sessMgr, _ := newTestSessionManager(t, conns)
			srv := &Server{role: ServerRoleLocal, sessMgr: sessMgr, connMgr: sessMgr.connMgr}

			conn, err := srv.findCommandConnection(t.Context(), "", tc.idOrName)
			if tc.wantFirst {
				test.That(t, err, test.ShouldBeNil)
				test.That(t, conn, test.ShouldEqual, conns["first"])

				return
			}

			localClient, _ := newTestLocalClient(t, srv)
			client := localClient.GraftServiceClient
			wait, waitErr := client.WaitCommand(t.Context(), &graftv1.WaitCommandRequest{CommandId: tc.idOrName})
			test.That(t, waitErr, test.ShouldBeNil)

			attach, attachErr := client.RunCommand(t.Context())
			test.That(t, attachErr, test.ShouldBeNil)
			test.That(t, attach.Send(&graftv1.RunCommandRequest{Data: &graftv1.RunCommandRequest_Attach{
				Attach: &graftv1.AttachCommand{CommandId: tc.idOrName},
			}}), test.ShouldBeNil)

			_, waitErr = wait.Recv()
			_, attachErr = attach.Recv()
			_, detachErr := client.DetachCommand(t.Context(), &graftv1.DetachCommandRequest{CommandId: tc.idOrName})
			_, killErr := client.KillCommand(t.Context(), &graftv1.KillCommandRequest{CommandId: tc.idOrName})
			_, removeErr := client.RemoveCommand(t.Context(), &graftv1.RemoveCommandRequest{CommandId: tc.idOrName})

			for _, err := range []error{err, waitErr, attachErr, detachErr, killErr, removeErr} {
				test.That(t, status.Code(err), test.ShouldEqual, codes.FailedPrecondition)

				for _, text := range tc.wantErrContains {
					test.That(t, err.Error(), test.ShouldContainSubstring, text)
				}
			}
		})
	}
}

func TestOutdatedRemoteDaemonIsNamed(t *testing.T) {
	outdated := &fakeListCommandsServer{commands: []*graftv1.CommandInfo{{CommandId: "abcd1234"}}}
	local := connectToTestLocalDaemon(t, serveTestDaemon(t, outdated))

	stream, err := local.WaitCommand(t.Context(), &graftv1.WaitCommandRequest{CommandId: "abcd1234"})
	test.That(t, err, test.ShouldBeNil)

	_, waitErr := stream.Recv()
	_, removeErr := local.RemoveCommand(t.Context(), &graftv1.RemoveCommandRequest{CommandId: "abcd1234"})

	for _, err := range []error{waitErr, removeErr} {
		test.That(t, status.Code(err), test.ShouldEqual, codes.FailedPrecondition)
		test.That(t, err.Error(), test.ShouldContainSubstring, "the remote daemon of conn1 needs an update")
	}
}

func TestLastLines(t *testing.T) {
	for _, tc := range []struct {
		data  string
		count int
		want  string
	}{
		{data: "a\nb\nc\n", count: 2, want: "b\nc\n"},
		{data: "a\nb\nc", count: 2, want: "b\nc"},
		{data: "a\n\n", count: 1, want: "\n"},
		{data: "a\nb\n", count: 5, want: "a\nb\n"},
		{data: "a\nb\n", count: 0, want: ""},
		{data: "", count: 1, want: ""},
	} {
		test.That(t, string(lastLines([]byte(tc.data), tc.count)), test.ShouldEqual, tc.want)
	}
}
