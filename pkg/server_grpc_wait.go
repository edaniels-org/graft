package graft

import (
	"context"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// WaitCommand sends a managed command's exit status and the end of its output once it exits. A remote daemon
// watches its own command, and a local daemon relays the wait to the connection that has the command.
func (srv *Server) WaitCommand(req *graftv1.WaitCommandRequest, stream graftv1.GraftService_WaitCommandServer) error {
	if srv.role == ServerRoleRemote {
		return srv.waitManagedCommand(req, stream)
	}

	return srv.forwardWaitCommand(req, stream)
}

// waitManagedCommand waits for a command of this daemon. It returns NotFound for an unknown command, and
// Unavailable if this daemon lost a command that still runs, which the next daemon adopts.
func (srv *Server) waitManagedCommand(
	req *graftv1.WaitCommandRequest,
	stream graftv1.GraftService_WaitCommandServer,
) error {
	managed, ok := srv.cmdRegistry.Get(req.GetCommandId())
	if !ok {
		return errors.Wrap(status.Error(codes.NotFound, "no such command: "+req.GetCommandId()))
	}

	// A waiter that loses its connection comes back for the exit status.
	managed.retain()

	errStopping := errors.Wrap(status.Error(codes.Unavailable, "the remote daemon is stopping"))
	if srv.cmdRegistry.leftToNextDaemon(managed) {
		return errStopping
	}

	if err := stream.Send(&graftv1.WaitCommandResponse{Data: &graftv1.WaitCommandResponse_Waiting{
		Waiting: &graftv1.CommandWaiting{CommandId: managed.ID()},
	}}); err != nil {
		return errors.Wrap(err)
	}

	select {
	case <-managed.Done():
	case <-stream.Context().Done():
		return errors.Wrap(status.FromContextError(stream.Context().Err()).Err())
	}

	if srv.cmdRegistry.leftToNextDaemon(managed) {
		return errStopping
	}

	exitStatus, _, exitErr := managed.ExitStatus()

	exited := &graftv1.CommandExited{ExitStatus: int64(exitStatus)}
	if exitErr != nil {
		exited.Error = exitErr.Error()
	}

	stdout, stdoutDropped := managed.outRing().retained()
	stderr, stderrDropped := managed.errRing().retained()
	exited.StdoutTail, exited.StdoutDropped = lastLines(stdout, int(req.GetTailLines())), stdoutDropped
	exited.StderrTail, exited.StderrDropped = lastLines(stderr, int(req.GetTailLines())), stderrDropped

	return errors.Wrap(stream.Send(&graftv1.WaitCommandResponse{
		Data: &graftv1.WaitCommandResponse_Exited{Exited: exited},
	}))
}

// waitRetryDelay is the first delay before a wait tries again to reach a remote daemon. A variable for tests.
var waitRetryDelay = reattachInitialBackoff

// forwardWaitCommand waits for a command on a connection. While the remote daemon cannot be reached it tells
// the client and tries again, until the client leaves or the connection is removed.
func (srv *Server) forwardWaitCommand(
	req *graftv1.WaitCommandRequest,
	stream graftv1.GraftService_WaitCommandServer,
) error {
	ctx := stream.Context()

	var (
		conn *Connection
		err  error
	)

	if req.GetConnectionName() != "" {
		// It may be down, which the wait outlasts.
		conn, err = srv.connMgr.LookupConnection(req.GetConnectionName())
	} else {
		conn, err = srv.findCommandConnection(ctx, "", req.GetCommandId())
	}

	if err != nil {
		return err
	}

	remoteReq := &graftv1.WaitCommandRequest{CommandId: req.GetCommandId(), TailLines: req.GetTailLines()}
	firstDelay := waitRetryDelay
	backoff := firstDelay

	onWaiting := func(waiting *graftv1.CommandWaiting) error {
		// A later command can take over the name.
		remoteReq.CommandId = waiting.GetCommandId()
		waiting.ConnectionName = conn.Name()
		backoff = firstDelay

		return errors.Wrap(stream.Send(&graftv1.WaitCommandResponse{
			Data: &graftv1.WaitCommandResponse_Waiting{Waiting: waiting},
		}))
	}

	for {
		exited, waitErr := waitOnConnection(ctx, conn, remoteReq, onWaiting)
		if waitErr == nil {
			return errors.Wrap(stream.Send(&graftv1.WaitCommandResponse{
				Data: &graftv1.WaitCommandResponse_Exited{Exited: exited},
			}))
		}

		if finalErr := srv.finalWaitError(ctx, conn, waitErr); finalErr != nil {
			return finalErr
		}

		reason := status.Convert(waitErr).Message()
		if state, stateReason := conn.State(); state != ConnectionStateConnected {
			reason = stateWithReason(state, stateReason)
		}

		if sendErr := stream.Send(&graftv1.WaitCommandResponse{Data: &graftv1.WaitCommandResponse_Unreachable{
			Unreachable: &graftv1.CommandUnreachable{ConnectionName: conn.Name(), Reason: reason},
		}}); sendErr != nil {
			return errors.Wrap(sendErr)
		}

		select {
		case <-ctx.Done():
			return errors.Wrap(status.FromContextError(ctx.Err()).Err())
		case <-time.After(backoff):
			backoff = min(backoff*2, reattachMaxBackoff) //nolint:mnd // exponential backoff doubling
		}
	}
}

// waitOnConnection waits for a command on the connection's remote daemon and returns how it exited, or an
// error once the stream breaks. It calls onWaiting when the daemon has found the command.
func waitOnConnection(
	ctx context.Context,
	conn *Connection,
	req *graftv1.WaitCommandRequest,
	onWaiting func(*graftv1.CommandWaiting) error,
) (*graftv1.CommandExited, error) {
	remClient, err := conn.remoteServiceClient()
	if err != nil {
		return nil, err
	}

	// Ends the stream on every return.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	remStream, err := remClient.WaitCommand(ctx, req)
	if err != nil {
		return nil, errors.Wrap(err)
	}

	for {
		resp, err := remStream.Recv()
		if err != nil {
			return nil, errors.Wrap(err)
		}

		if exited := resp.GetExited(); exited != nil {
			return exited, nil
		}

		if waiting := resp.GetWaiting(); waiting != nil {
			if err := onWaiting(waiting); err != nil {
				return nil, err
			}
		}
	}
}

// finalWaitError returns the error to end a wait with after waitErr, or nil if the wait is worth another try.
func (srv *Server) finalWaitError(ctx context.Context, conn *Connection, waitErr error) error {
	if ctx.Err() != nil {
		return errors.Wrap(status.FromContextError(ctx.Err()).Err())
	}

	if state, _ := conn.State(); state == ConnectionStateClosed {
		srv.serverMu.Lock()
		defer srv.serverMu.Unlock()

		if srv.closed {
			return errors.Wrap(status.Error(codes.Unavailable, "the local daemon is stopping"))
		}

		return errors.Wrap(status.Error(codes.NotFound, "connection closed: "+conn.Name()))
	}

	switch status.Code(waitErr) { //nolint:exhaustive // all others are worth another try
	case codes.NotFound, codes.DeadlineExceeded:
		// The only deadline is the client's, and the remote daemon can be the first to see it pass.
		return waitErr
	case codes.Unimplemented:
		return outdatedRemoteError(conn)
	default:
		return nil
	}
}

// outdatedRemoteError is the error for a request that the connection's remote daemon does not know.
func outdatedRemoteError(conn *Connection) error {
	return errors.Wrap(status.Errorf(codes.FailedPrecondition,
		"the remote daemon of %s needs an update for this; 'graft daemon restart' reconnects and updates it", conn.Name()))
}

// RemoveCommand forgets a managed command that has exited. It returns NotFound for an unknown command and
// FailedPrecondition for a running one.
func (srv *Server) RemoveCommand(
	ctx context.Context,
	req *graftv1.RemoveCommandRequest,
) (*graftv1.RemoveCommandResponse, error) {
	if srv.role == ServerRoleRemote {
		managed, ok := srv.cmdRegistry.Get(req.GetCommandId())
		if !ok {
			return nil, errors.Wrap(status.Error(codes.NotFound, "no such command: "+req.GetCommandId()))
		}

		_, exited, exitErr := managed.ExitStatus()
		if !exited {
			return nil, errors.Wrap(status.Errorf(codes.FailedPrecondition,
				"command %s is running; end it with 'graft kill' first", req.GetCommandId()))
		}

		if errors.Is(exitErr, errCommandHolderLost) && syscall.Kill(-managed.PID(), 0) == nil {
			return nil, errors.Wrap(status.Errorf(codes.FailedPrecondition,
				"command %s still runs without graft, in process group %d; end it with 'kill -- -%d' on its host first",
				req.GetCommandId(), managed.PID(), managed.PID()))
		}

		srv.cmdRegistry.Remove(managed.ID())

		return &graftv1.RemoveCommandResponse{}, nil
	}

	conn, err := srv.findCommandConnection(ctx, req.GetConnectionName(), req.GetCommandId())
	if err != nil {
		return nil, err
	}

	remClient, err := conn.remoteServiceClient()
	if err != nil {
		return nil, err
	}

	resp, err := remClient.RemoveCommand(ctx, &graftv1.RemoveCommandRequest{CommandId: req.GetCommandId()})
	if status.Code(err) == codes.Unimplemented {
		return nil, outdatedRemoteError(conn)
	}

	return resp, errors.Wrap(err)
}
