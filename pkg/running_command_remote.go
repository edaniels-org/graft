package graft

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/dustin/go-humanize"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// runCommandStreamClient is the client side of a RunCommand stream.
type runCommandStreamClient = grpc.BidiStreamingClient[graftv1.RunCommandRequest, graftv1.RunCommandResponse]

// reattachFunc opens a fresh RunCommand stream attached to a managed command,
// resuming output from the given absolute offsets. Each call is a single
// attempt; callers retry with backoff.
type reattachFunc func(ctx context.Context, stdoutOffset, stderrOffset uint64) (
	runCommandStreamClient, *graftv1.CommandAttached, error,
)

const (
	reattachInitialBackoff = time.Second
	reattachMaxBackoff     = 15 * time.Second

	// commandAckEveryBytes is how much newly delivered output accrues before
	// the daemon is sent a consumption ack. It must stay well under the
	// daemon's output ring capacity or lossless (kill-policy) commands would
	// stall waiting for confirmation.
	commandAckEveryBytes = 128 << 10
)

// A RemoteRunningCommand is a command running over gRPC that started by a client's request.
// Each input/output stream is reflected by gRPC sends/recvs. Out-of-band gRPC messages are used
// for signals and window changes.
//
// When constructed with a reattach function and command ID, the command is
// resumable: a broken transport does not end it. Instead, output offsets are
// tracked and the stream is re-established against the daemon's managed
// command, replaying anything missed, until the consumer's context ends or
// the daemon reports the command gone.
type RemoteRunningCommand struct {
	commandID string
	name      string // the name the daemon gave the command, if any
	connName  string
	reattach  reattachFunc

	// onDeliberateDetach fires when the consumer's context ends while the
	// command still runs: the client left on purpose (as opposed to a
	// transport break), which for kill-policy commands means "clean me up
	// now" rather than waiting out the daemon's re-attach window.
	onDeliberateDetach func()

	//nolint:containedctx // governs resumability; when it ends, so do reattach attempts
	streamCtx context.Context

	stdinPipeR  *io.PipeReader
	stdinPipeW  *io.PipeWriter
	stdoutPipeR *io.PipeReader
	stdoutPipeW *io.PipeWriter
	stderrPipeR *io.PipeReader
	stderrPipeW *io.PipeWriter

	// stdin has what the consumer wrote until the daemon confirms it, or only until it is sent if the daemon does not
	// count stdin. A goroutine per stream sends it.
	stdin *outputRing

	// stateMu guards the current client, queued OOB messages, and last known window size.
	stateMu   sync.Mutex
	runClient runCommandStreamClient
	pending   []*graftv1.RunCommandRequest
	lastWinH  int
	lastWinW  int

	// sendMu serializes all Sends on the current stream (gRPC forbids
	// concurrent SendMsg on one stream).
	sendMu sync.Mutex

	// stdoutOffset/stderrOffset count bytes delivered to the consumer,
	// lastAckedTotal tracks how much of that has been confirmed back to the
	// daemon, attachCancel tears down the stream of the current re-attach
	// attempt, and attachedAt is how much was delivered before it; only the
	// process goroutine touches them.
	stdoutOffset   uint64
	stderrOffset   uint64
	lastAckedTotal uint64
	attachCancel   context.CancelFunc
	attachedAt     uint64

	// These are the process goroutine's too. It lets the goroutine that sends stdin use them until stdinStopped is closed.
	acceptsStdinEOF bool   // whether the first daemon accepts StdinEOF
	stdinCounted    bool   // whether the daemon confirms stdin
	stdinBase       uint64 // the daemon's offset of the first byte in stdin
	stdinNext       uint64 // where in stdin a new stream starts
	stdinSent       bool   // whether any stdin was sent
	stopStdin       context.CancelFunc
	stdinStopped    chan struct{}
	stdinErr        error // why stdin can not go on after an attach

	cmdDone    chan commandDoneStatus
	finished   chan struct{} // closed when processing ends
	ended      bool          // whether the command ended, or is not this consumer's any more; read it after finished
	processing sync.WaitGroup
}

type commandDoneStatus struct {
	ExitStatus int
	Err        error
}

// NewRemoteRunningCommand returns and starts processing a non-resumable
// running command originating from a gRPC client request stream.
//
// acceptsStdinEOF is what the daemon reported when the stream started or attached.
func NewRemoteRunningCommand(
	runClient runCommandStreamClient,
	acceptsStdinEOF bool,
) *RemoteRunningCommand {
	return newRemoteRunningCommand(context.Background(), runClient, acceptsStdinEOF, "", "", nil, 0, 0, nil, 0)
}

// newResumableRemoteRunningCommand returns and starts processing a running
// command that survives transport breaks by re-attaching to the daemon's
// managed command. The initial offsets say how much output the consumer has
// already seen (non-zero when the stream itself began as an attach), and the
// stdin offset is what the daemon reported.
func newResumableRemoteRunningCommand(
	ctx context.Context,
	runClient runCommandStreamClient,
	acceptsStdinEOF bool,
	commandID string,
	connName string,
	reattach reattachFunc,
	stdoutOffset, stderrOffset uint64,
	onDeliberateDetach func(),
	stdinOffset uint64,
) *RemoteRunningCommand {
	return newRemoteRunningCommand(
		ctx, runClient, acceptsStdinEOF, commandID, connName, reattach, stdoutOffset, stderrOffset, onDeliberateDetach,
		stdinOffset)
}

func newRemoteRunningCommand(
	ctx context.Context,
	runClient runCommandStreamClient,
	acceptsStdinEOF bool,
	commandID string,
	connName string,
	reattach reattachFunc,
	stdoutOffset, stderrOffset uint64,
	onDeliberateDetach func(),
	stdinOffset uint64,
) *RemoteRunningCommand {
	// establish pipes - we have a read/write side for each since this command is forwarding
	// from a client (the on the terminal) and a server (the one running the process)

	// stdin:
	// consumer - writes to write side
	// client - consumes read side
	// server - receives sends from client's reads
	stdinPipeR, stdinPipeW := io.Pipe()
	// stdout:
	// consumer - reads from read side
	// client - receives from server and writes to write side
	// server - sends to client's receive side
	stdoutPipeR, stdoutPipeW := io.Pipe()
	// stderr:
	// consumer - reads from read side
	// client - receives from server and writes to write side
	// server - sends to client's receive side
	stderrPipeR, stderrPipeW := io.Pipe()

	stdinCapacity := stdinChunkBytes
	if stdinOffset != 0 {
		stdinCapacity = stdinWindow
	}

	stdin := newOutputRing(stdinCapacity)
	stdin.setLossless()

	cmd := &RemoteRunningCommand{
		commandID:          commandID,
		connName:           connName,
		reattach:           reattach,
		onDeliberateDetach: onDeliberateDetach,
		streamCtx:          ctx,
		runClient:          runClient,
		acceptsStdinEOF:    acceptsStdinEOF,
		stdin:              stdin,
		stdinCounted:       stdinOffset != 0,
		stdinBase:          stdinOffset,
		stdinPipeR:         stdinPipeR,
		stdinPipeW:         stdinPipeW,
		stdoutPipeR:        stdoutPipeR,
		stdoutPipeW:        stdoutPipeW,
		stderrPipeR:        stderrPipeR,
		stderrPipeW:        stderrPipeW,
		stdoutOffset:       stdoutOffset,
		stderrOffset:       stderrOffset,
		// Buffered so process() can park the exit status and run its deferred
		// pipe closes without a Wait()er already present: consumers that
		// drain output to EOF before calling Wait would otherwise deadlock
		// (EOF needs the deferred close, the close needs this send, the send
		// would need Wait). It also lets process() exit when the command is
		// abandoned without Wait ever being called.
		cmdDone:  make(chan commandDoneStatus, 1),
		finished: make(chan struct{}),
	}

	// If the consumer's context can end, tear the pipes down when it does: a
	// consumer that stopped reading would otherwise leave process() wedged in
	// a pipe write forever (and its stream handler with it).
	if ctx.Done() != nil {
		go func() {
			select {
			case <-ctx.Done():
			case <-cmd.finished:
				if ctx.Err() == nil {
					return
				}
			}

			// The end of the one soon ends the other, so both can be ready whichever was first.
			select {
			case <-cmd.finished:
				if cmd.ended {
					return
				}
			default:
			}

			cause := context.Cause(ctx)
			cmd.stdoutPipeW.CloseWithError(cause)
			cmd.stderrPipeW.CloseWithError(cause)
			cmd.stdinPipeW.Close()

			if cmd.onDeliberateDetach != nil {
				cmd.onDeliberateDetach()
			}
		}()
	}

	cmd.processing.Go(cmd.process)

	return cmd
}

// CommandID returns the daemon-side managed command identifier (empty for
// commands that predate registries).
func (rc *RemoteRunningCommand) CommandID() string {
	return rc.commandID
}

// ConnectionName returns the connection this command runs over.
func (rc *RemoteRunningCommand) ConnectionName() string {
	return rc.connName
}

func (rc *RemoteRunningCommand) Stdin() io.WriteCloser {
	return rc.stdinPipeW
}

func (rc *RemoteRunningCommand) Stdout() io.Reader {
	return rc.stdoutPipeR
}

func (rc *RemoteRunningCommand) Stderr() io.Reader {
	return rc.stderrPipeR
}

// currentClient returns the active stream.
func (rc *RemoteRunningCommand) currentClient() runCommandStreamClient {
	rc.stateMu.Lock()
	defer rc.stateMu.Unlock()

	return rc.runClient
}

// resumable reports whether the command may try to reattach at all.
func (rc *RemoteRunningCommand) resumable() bool {
	return rc.reattach != nil && rc.commandID != ""
}

// send serializes a Send on the current stream.
func (rc *RemoteRunningCommand) send(client runCommandStreamClient, req *graftv1.RunCommandRequest) error {
	rc.sendMu.Lock()
	defer rc.sendMu.Unlock()

	//nolint:wrapcheck // callers decide how to handle/queue
	return client.Send(req)
}

// sendOOB sends an out-of-band message. For resumable commands, a failed send
// during a transport gap is queued and flushed after the next reattach rather
// than surfaced: the caller's stream to us is healthy, ours to the daemon is
// what broke.
func (rc *RemoteRunningCommand) sendOOB(req *graftv1.RunCommandRequest) error {
	for {
		client := rc.currentClient()

		err := rc.send(client, req)
		if err == nil {
			return nil
		}

		if !rc.resumable() {
			return errors.Wrap(err)
		}

		rc.stateMu.Lock()

		if rc.runClient == client {
			// Still the broken stream: park the message for the reattach
			// flush. Queuing is only correct while the failed stream is
			// current - otherwise the flush already ran and would never pick
			// this message up.
			rc.pending = append(rc.pending, req)
			rc.stateMu.Unlock()

			return nil
		}

		rc.stateMu.Unlock()
		// A reattach swapped the stream while we were sending; retry on the
		// fresh one.
	}
}

func (rc *RemoteRunningCommand) Signal(sig string) error {
	if err := rc.sendOOB(&graftv1.RunCommandRequest{
		Data: &graftv1.RunCommandRequest_Signal{
			Signal: sig,
		},
	}); err != nil {
		return errors.WrapPrefix(err, "error sending signal over gRPC")
	}

	return nil
}

// Wait simply blocks on the underlying processing to finish and returns either the exit status
// or an unexpected error.
func (rc *RemoteRunningCommand) Wait() (int, error) {
	defer rc.processing.Wait()

	doneStatus := <-rc.cmdDone
	if doneStatus.Err != nil {
		return -1, doneStatus.Err
	}

	return doneStatus.ExitStatus, nil
}

// Release does nothing to cleanup resources since it is handled in process.
func (rc *RemoteRunningCommand) Release() {
}

func (rc *RemoteRunningCommand) NotifyWindowChange(h, w int) error {
	rc.stateMu.Lock()
	rc.lastWinH, rc.lastWinW = h, w
	rc.stateMu.Unlock()

	if err := rc.sendOOB(&graftv1.RunCommandRequest{
		Data: &graftv1.RunCommandRequest_WindowChange{
			WindowChange: &graftv1.WindowChange{
				Height: int64(h),
				Width:  int64(w),
			},
		},
	}); err != nil {
		return errors.WrapPrefix(err, "error notifying window change over gRPC")
	}

	return nil
}

// setClient installs a freshly attached stream: the last known window size is
// re-synced, out-of-band messages queued during the gap are flushed, and stdin
// goes on where resumeStdin said.
func (rc *RemoteRunningCommand) setClient(client runCommandStreamClient, acceptsStdinEOF bool) {
	rc.stateMu.Lock()
	rc.runClient = client
	pending := rc.pending
	rc.pending = nil
	winH, winW := rc.lastWinH, rc.lastWinW
	rc.stateMu.Unlock()

	if winH > 0 && winW > 0 {
		resync := &graftv1.RunCommandRequest{
			Data: &graftv1.RunCommandRequest_WindowChange{
				WindowChange: &graftv1.WindowChange{Height: int64(winH), Width: int64(winW)},
			},
		}
		if err := rc.send(client, resync); err != nil {
			slog.Debug("error re-syncing window size after reattach", "error", err)
		}
	}

	var failed []*graftv1.RunCommandRequest

	for _, req := range pending {
		if err := rc.send(client, req); err != nil {
			slog.Debug("error flushing queued message after reattach", "error", err)

			failed = append(failed, req)
		}
	}

	if len(failed) > 0 {
		// The fresh stream broke already; keep the messages for the next one,
		// ahead of anything queued in the meantime.
		rc.stateMu.Lock()
		rc.pending = append(failed, rc.pending...)
		rc.stateMu.Unlock()
	}

	rc.startStdin(client, acceptsStdinEOF)
}

// sendStdinEOF tells the daemon behind client that stdin has ended. A daemon that does not accept
// StdinEOF ignores it and would wait for more input forever, so it gets a CloseSend, even though gRPC
// then fails the whole stream on any later send, such as a signal or an ack.
func (rc *RemoteRunningCommand) sendStdinEOF(client runCommandStreamClient, acceptsStdinEOF bool) error {
	if acceptsStdinEOF {
		return rc.send(client, &graftv1.RunCommandRequest{
			Data: &graftv1.RunCommandRequest_StdinEof{StdinEof: &graftv1.StdinEOF{}},
		})
	}

	rc.sendMu.Lock()
	defer rc.sendMu.Unlock()

	return errors.Wrap(client.CloseSend())
}

// startStdin starts sending stdin from stdinNext on, and its end, to the daemon behind client.
func (rc *RemoteRunningCommand) startStdin(client runCommandStreamClient, acceptsStdinEOF bool) {
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	rc.stopStdin, rc.stdinStopped = cancel, stopped

	rc.processing.Go(func() {
		defer close(stopped)

		err := copyFromRing(rc.stdin, rc.stdinNext, ctx.Done(), func(chunk []byte, end uint64) error {
			if err := rc.send(client, &graftv1.RunCommandRequest{
				Data: &graftv1.RunCommandRequest_Stdin{Stdin: chunk},
			}); err != nil {
				return err
			}

			rc.stdinSent = true

			if !rc.stdinCounted {
				rc.stdin.discard(end)
			}

			return nil
		})
		if errors.Is(err, io.EOF) && ctx.Err() == nil {
			err = rc.sendStdinEOF(client, acceptsStdinEOF)
		}

		if err != nil {
			slog.Debug("stopped sending stdin", "error", err)
		}
	})
}

// resumeStdin finds out from an attach where stdin goes on. It sets stdinErr and returns false if the daemon can not tell
// how much of it has arrived, unless that makes no difference to the command. A terminal goes on with the first bytes that
// were not sent.
func (rc *RemoteRunningCommand) resumeStdin(attached *graftv1.CommandAttached) bool {
	rc.stopStdin()
	<-rc.stdinStopped

	confirmed, end := rc.stdin.releasedOffset(), rc.stdin.EndOffset()
	rc.stdinNext = confirmed

	if rc.stdinSent && attached.GetRunning() && !attached.GetPty() {
		rc.stdinNext = attached.GetStdinOffset() - rc.stdinBase

		if attached.GetStdinOffset() == 0 || !rc.stdinCounted || rc.stdinNext < confirmed || rc.stdinNext > end {
			state := "still runs"

			if rc.onDeliberateDetach != nil {
				// It would wait for the rest of its input.
				rc.onDeliberateDetach()

				state = "is being ended"
			}

			rc.stdinErr = errors.Errorf("the connection to %s broke, and its graft daemon can not tell how much of the input "+
				"has arrived; command %s %s", rc.connName, rc.commandID, state)

			return false
		}
	}

	rc.stdinCounted = attached.GetStdinOffset() != 0
	rc.stdinBase = attached.GetStdinOffset() - rc.stdinNext

	return true
}

// process reads from stdout/err into the pipes and writes to gRPC for stdin and out-of-band
// messages until the process exits (which may be encouraged by stdin closing but not always).
func (rc *RemoteRunningCommand) process() {
	defer close(rc.finished)
	defer rc.stdoutPipeW.Close()
	defer rc.stderrPipeW.Close()
	defer rc.cancelAttachStream()

	rc.processing.Go(func() {
		defer rc.stdin.Close()

		_, _ = io.Copy(rc.stdin, rc.stdinPipeR) //nolint:errcheck // the command ended
	})
	rc.startStdin(rc.currentClient(), rc.acceptsStdinEOF)

	// unblock the above which may leave some data in the stdin buffer
	defer rc.stdinPipeW.Close()
	defer rc.stdin.Close()
	defer func() { rc.stopStdin() }()

	for {
		client := rc.currentClient()

		resp, err := client.Recv()
		if err != nil {
			if rc.tryResume(err) {
				continue
			}

			code := status.Code(err)
			rc.ended = rc.streamCtx.Err() == nil || code == codes.NotFound || code == codes.Aborted

			if rc.stdinErr != nil {
				err = rc.stdinErr
			}

			rc.cmdDone <- commandDoneStatus{Err: err}

			return
		}

		switch data := resp.GetData().(type) {
		case *graftv1.RunCommandResponse_Stdout:
			if _, writeErr := rc.stdoutPipeW.Write(data.Stdout); writeErr != nil {
				rc.cmdDone <- commandDoneStatus{Err: writeErr}

				return
			}

			rc.stdoutOffset += uint64(len(data.Stdout))
			rc.maybeAck()
		case *graftv1.RunCommandResponse_Stderr:
			if _, writeErr := rc.stderrPipeW.Write(data.Stderr); writeErr != nil {
				rc.cmdDone <- commandDoneStatus{Err: writeErr}

				return
			}

			rc.stderrOffset += uint64(len(data.Stderr))
			rc.maybeAck()
		case *graftv1.RunCommandResponse_StdinAck:
			// The first ones can be for the input of a client before this one.
			if offset := data.StdinAck.GetOffset(); offset > rc.stdinBase {
				rc.stdin.discard(min(offset-rc.stdinBase, rc.stdin.EndOffset()))
			}
		case *graftv1.RunCommandResponse_ExitStatus:
			rc.ended = true
			rc.cmdDone <- commandDoneStatus{ExitStatus: int(data.ExitStatus)}

			return
		case *graftv1.RunCommandResponse_Started, *graftv1.RunCommandResponse_Attached:
			// Safety net: handshake messages are consumed before process()
			// runs (and by reattach for resumed streams); ignore stragglers.
			continue
		}
	}
}

// cancelAttachStream releases the previous re-attached stream's context, if
// any. Only called from the process goroutine.
func (rc *RemoteRunningCommand) cancelAttachStream() {
	if rc.attachCancel != nil {
		rc.attachCancel()
		rc.attachCancel = nil
	}
}

// noteReplayGap warns when the daemon can only replay from a later offset
// than the consumer has seen: that many bytes were evicted from the bounded
// replay buffer during the disconnect. The consumer gets the warning on the
// command's stderr.
func (rc *RemoteRunningCommand) noteReplayGap(stream string, replayOffset, seenOffset uint64) {
	if replayOffset > seenOffset {
		// The carriage return is for a terminal in raw mode. A consumer that is gone needs no warning.
		errors.UncheckedValue(fmt.Fprintf(rc.stderrPipeW, "\r\ngraft: %s of %s missing here\r\n",
			humanize.IBytes(replayOffset-seenOffset), stream))
		slog.WarnContext(rc.streamCtx, "output lost during disconnect (evicted from replay buffer)",
			"command_id", rc.commandID, "stream", stream, "bytes", replayOffset-seenOffset)
	}
}

// maybeAck confirms delivered output back to the daemon once enough has
// accrued. The pipe writes above complete only after the consumer read them,
// so the offsets are true consumption, not just receipt. Only called from the
// process goroutine. A failed send is retried implicitly: a reattach
// handshake carries the same offsets.
func (rc *RemoteRunningCommand) maybeAck() {
	if !rc.resumable() {
		return
	}

	total := rc.stdoutOffset + rc.stderrOffset
	if total-rc.lastAckedTotal < commandAckEveryBytes {
		return
	}

	client := rc.currentClient()

	if err := rc.send(client, &graftv1.RunCommandRequest{
		Data: &graftv1.RunCommandRequest_Ack{
			Ack: &graftv1.CommandAck{
				StdoutOffset: rc.stdoutOffset,
				StderrOffset: rc.stderrOffset,
			},
		},
	}); err == nil {
		rc.lastAckedTotal = total
	}
}

// tryResume attempts to re-establish the command stream after a transport
// failure, retrying with backoff. It reports false when resuming is
// impossible (not resumable, consumer gone, or the daemon says the command is
// gone/stolen), in which case the causing error ends the command.
func (rc *RemoteRunningCommand) tryResume(cause error) bool {
	if !rc.resumable() {
		return false
	}

	// The consumer's own stream ending is a deliberate disconnect, not a
	// transport failure; let the daemon-side persistence policy take it from
	// here.
	if rc.streamCtx.Err() != nil {
		return false
	}

	// NotFound means the command is gone; Aborted means another client
	// deliberately took it over. Neither is resumable.
	if code := status.Code(cause); code == codes.NotFound || code == codes.Aborted {
		return false
	}

	slog.InfoContext(rc.streamCtx, "command stream broke; re-attaching",
		"command_id", rc.commandID, "connection", rc.connName, "error", cause)

	backoff := reattachInitialBackoff
	pause := func() bool {
		select {
		case <-rc.streamCtx.Done():
			return false
		case <-time.After(backoff):
			backoff = min(backoff*2, reattachMaxBackoff) //nolint:mnd // exponential backoff doubling

			return true
		}
	}

	// A daemon that is stopping lets clients attach, and ends their streams at once.
	if rc.attachCancel != nil && rc.attachedAt == rc.stdoutOffset+rc.stderrOffset && !pause() {
		return false
	}

	for {
		// Each attempt gets its own cancelable context so a stream that was
		// opened but failed mid-handshake (or is later replaced) is torn down
		// rather than leaking until the consumer's context ends.
		attemptCtx, attemptCancel := context.WithCancel(rc.streamCtx)

		client, attached, err := rc.reattach(attemptCtx, rc.stdoutOffset, rc.stderrOffset)
		if err == nil && !rc.resumeStdin(attached) {
			attemptCancel()

			return false
		}

		if err == nil {
			rc.noteReplayGap("stdout", attached.GetStdoutReplayOffset(), rc.stdoutOffset)
			rc.noteReplayGap("stderr", attached.GetStderrReplayOffset(), rc.stderrOffset)

			rc.stdoutOffset = max(rc.stdoutOffset, attached.GetStdoutReplayOffset())
			rc.stderrOffset = max(rc.stderrOffset, attached.GetStderrReplayOffset())

			rc.cancelAttachStream()
			rc.attachCancel = attemptCancel
			rc.attachedAt = rc.stdoutOffset + rc.stderrOffset
			rc.setClient(client, attached.GetAcceptsStdinEof())

			slog.InfoContext(rc.streamCtx, "re-attached to command",
				"command_id", rc.commandID, "connection", rc.connName)

			return true
		}

		attemptCancel()

		if status.Code(err) == codes.NotFound {
			slog.WarnContext(rc.streamCtx, "command no longer exists; giving up re-attach",
				"command_id", rc.commandID)

			return false
		}

		slog.DebugContext(rc.streamCtx, "re-attach attempt failed; retrying",
			"command_id", rc.commandID, "backoff", backoff, "error", err)

		if !pause() {
			return false
		}
	}
}
