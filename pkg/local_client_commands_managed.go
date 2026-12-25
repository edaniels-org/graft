package graft

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/dustin/go-humanize"
	"golang.org/x/term"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// ListManagedCommands returns managed commands across all connections, or a
// single one when connectionName is set.
func (client *LocalClient) ListManagedCommands(
	ctx context.Context,
	connectionName string,
) ([]*graftv1.CommandInfo, error) {
	resp, err := client.ListCommands(ctx, &graftv1.ListCommandsRequest{
		ConnectionName: connectionName,
	})
	if err != nil {
		return nil, client.handleError(err)
	}

	return resp.GetCommands(), nil
}

// PrintManagedCommands renders the `graft ps` table.
func (client *LocalClient) PrintManagedCommands(ctx context.Context, connectionName string) error {
	commands, err := client.ListManagedCommands(ctx, connectionName)
	if err != nil {
		return err
	}

	if len(commands) == 0 {
		fmt.Fprintln(client.outWriter, "No managed commands 😎")

		return nil
	}

	slices.SortFunc(commands, func(a, b *graftv1.CommandInfo) int {
		if c := strings.Compare(a.GetConnectionName(), b.GetConnectionName()); c != 0 {
			return c
		}

		if a.GetStartedAtUnix() != b.GetStartedAtUnix() {
			return int(a.GetStartedAtUnix() - b.GetStartedAtUnix())
		}

		return strings.Compare(a.GetCommandId(), b.GetCommandId())
	})

	writer := tabwriter.NewWriter(client.outWriter, 2, 0, 2, ' ', 0)
	fmt.Fprintln(writer, "ID\tNAME\tCONNECTION\tSTATE\tSTARTED\tCOMMAND")

	for _, info := range commands {
		state := "detached"

		switch {
		case !info.GetRunning():
			state = "exited(" + exitStatusText(info.GetExitStatus()) + ")"
		case info.GetAttached():
			state = "attached"
		}

		started := time.Unix(info.GetStartedAtUnix(), 0).Format(time.DateTime)

		fmt.Fprintf(writer, "%s\t%s\t%s\t%s\t%s\t%s\n",
			PrintableLine(info.GetCommandId()), PrintableLine(cmp.Or(info.GetName(), "-")), info.GetConnectionName(), state, started,
			PrintableLine(info.GetCommand()))
	}

	return errors.Wrap(writer.Flush())
}

// exitStatusText returns the exit status of a command, or "unknown" for one that graft did not see end.
func exitStatusText(exitStatus int64) string {
	if exitStatus < 0 {
		return "unknown"
	}

	return strconv.FormatInt(exitStatus, 10)
}

// KillManagedCommand signals a managed command's process group, or what is
// left of it if the command has exited. An empty signal means SIGTERM; an
// empty connectionName searches all connections.
func (client *LocalClient) KillManagedCommand(ctx context.Context, commandID, connectionName, signal string) error {
	resp, err := client.KillCommand(ctx, &graftv1.KillCommandRequest{
		CommandId:      commandID,
		ConnectionName: connectionName,
		Signal:         signal,
	})
	if err != nil {
		return client.handleError(err)
	}

	if resp.GetWasExited() {
		var rest string
		if resp.GetRestSignaled() {
			rest = "; sent SIG" + strings.TrimPrefix(strings.ToUpper(cmp.Or(signal, SignalTerminate)), "SIG") +
				" to the processes it left running"
		}

		fmt.Fprintf(client.outWriter, "already exited (status %s)%s\n", exitStatusText(resp.GetExitStatus()), rest)
	}

	return nil
}

// AttachManagedCommand re-attaches the terminal to a managed command,
// replaying its buffered output, and streams it until the command exits or
// the attachment ends (`graft detach`, or another client attaching). Signals
// received while attached are forwarded to the command.
func (client *LocalClient) AttachManagedCommand(
	ctx context.Context,
	commandID, connectionName string,
) (int, error) {
	// The stream must not die on Ctrl-C: SIGINT is forwarded to the attached
	// command (see Handle), so the CLI's signal-canceled context cannot be
	// the stream's lifetime.
	runClient, err := client.GraftServiceClient.RunCommand(context.WithoutCancel(ctx))
	if err != nil {
		return 0, client.handleError(err)
	}

	if sendErr := runClient.Send(&graftv1.RunCommandRequest{
		Data: &graftv1.RunCommandRequest_Attach{
			Attach: &graftv1.AttachCommand{
				CommandId:      commandID,
				ConnectionName: connectionName,
			},
		},
	}); sendErr != nil {
		return 0, errors.Wrap(sendErr)
	}

	resp, err := runClient.Recv()
	if err != nil {
		return 0, client.handleError(err)
	}

	attached, ok := resp.GetData().(*graftv1.RunCommandResponse_Attached)
	if !ok {
		return 0, errors.New("expected CommandAttached response from server")
	}

	// A Ctrl-C before this is for graft attach and not for the command.
	if ctx.Err() != nil {
		return InterruptedExitCode(ctx), nil
	}

	client.reportDroppedOutput(attached.Attached.GetStdoutReplayOffset(), attached.Attached.GetStderrReplayOffset())

	// Signals go to the connection that was attached to. The remote chose the id, which could be of a command elsewhere.
	connectionName = cmp.Or(attached.Attached.GetConnectionName(), connectionName)
	runningCmd := NewRemoteRunningCommand(runClient, attached.Attached.GetAcceptsStdinEof())

	interactive := attached.Attached.GetPty() && term.IsTerminal(int(os.Stdin.Fd()))
	if interactive {
		stdinFd := int(os.Stdin.Fd())

		oldState, rawErr := term.MakeRaw(stdinFd)
		if rawErr != nil {
			return 0, errors.WrapPrefix(rawErr, "error entering raw mode")
		}

		defer func() {
			if restoreErr := term.Restore(stdinFd, oldState); restoreErr != nil {
				slog.ErrorContext(ctx, "error restoring terminal state", "error", restoreErr)
			}
		}()
	}

	handler := RunCommandGRPCClientHandler{
		stdin:         os.Stdin,
		stdout:        os.Stdout,
		stderr:        os.Stderr,
		runningCmd:    runningCmd,
		detachKey:     interactive,
		signalCommand: client.commandSignaler(attached.Attached.GetCommandId(), connectionName, runningCmd),
	}

	code, handleErr := handler.Handle(ctx)
	if handleErr != nil && status.Code(handleErr) == codes.Aborted {
		// The attachment was taken away (graft detach, or another client
		// attached); the command itself keeps running. Raw mode may still be
		// active, hence \r\n.
		fmt.Fprint(os.Stderr, "\r\n[detached]\r\n")

		return 0, nil
	}

	return code, handleErr
}

// DetachManagedCommand disconnects whatever client is attached to a managed
// command, leaving the command running and re-attachable.
func (client *LocalClient) DetachManagedCommand(ctx context.Context, commandID, connectionName string) error {
	resp, err := client.DetachCommand(ctx, &graftv1.DetachCommandRequest{
		CommandId:      commandID,
		ConnectionName: connectionName,
	})
	if err != nil {
		return client.handleError(err)
	}

	if !resp.GetWasAttached() {
		fmt.Fprintln(client.errWriter, "no client attached")
	}

	return nil
}

const (
	// WaitTimeoutExitCode is what `graft wait` exits with at its timeout, like timeout(1).
	WaitTimeoutExitCode = 124
	// WaitFailedExitCode is what `graft wait` exits with when it fails itself, like timeout(1).
	WaitFailedExitCode = 125
)

// WaitManagedCommand watches a managed command until it exits, prints the last lines of its output, and
// returns its exit status. After the timeout, unless it is zero, it returns WaitTimeoutExitCode. The last line
// on stderr says which of the two it was. It keeps waiting while the connection or the local daemon is down.
func (client *LocalClient) WaitManagedCommand(
	ctx context.Context,
	commandID, connectionName string,
	timeout time.Duration,
	lines int,
) (int, error) {
	if timeout > 0 {
		var cancel context.CancelFunc

		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	req := &graftv1.WaitCommandRequest{
		CommandId:      commandID,
		ConnectionName: connectionName,
		TailLines:      int64(lines),
	}

	// Why the state of the command is not known now, empty while a daemon watches it.
	unknown := "not found yet"

	setUnknown := func(reason string) {
		if unknown != reason {
			fmt.Fprintf(client.errWriter, "graft: %s; still waiting for %s\n", reason, PrintableLine(req.GetCommandId()))
		}

		unknown = reason
	}

	for {
		exited, err := client.waitUntilExited(ctx, req, func(waiting *graftv1.CommandWaiting) {
			// A local daemon that restarted needs both, and a later command can take over the name.
			req.CommandId, req.ConnectionName = waiting.GetCommandId(), waiting.GetConnectionName()
			unknown = ""
		}, setUnknown)

		switch code := status.Code(err); {
		case err == nil:
			return client.reportExited(PrintableLine(req.GetCommandId()), exited)
		case timeout > 0 && (ctx.Err() != nil || code == codes.DeadlineExceeded):
			state := "is still running"
			if unknown != "" {
				state = "has no known exit status (" + unknown + ")"
			}

			fmt.Fprintf(client.errWriter, "graft: %s %s after %s\n", PrintableLine(req.GetCommandId()), state, timeout)

			return WaitTimeoutExitCode, nil
		case code == codes.Unimplemented:
			return 0, errors.New("the local daemon needs an update for this; run 'graft daemon restart'")
		case ctx.Err() != nil || (code != codes.Unavailable && code != codes.Canceled):
			return 0, err
		}

		setUnknown("lost connection to the local daemon")

		select {
		case <-ctx.Done():
		case <-time.After(reattachInitialBackoff):
		}
	}
}

// waitUntilExited makes one WaitCommand request and returns how the command exited. The request itself waits
// for the local daemon to run.
func (client *LocalClient) waitUntilExited(
	ctx context.Context,
	req *graftv1.WaitCommandRequest,
	onWaiting func(*graftv1.CommandWaiting),
	onUnreachable func(reason string),
) (*graftv1.CommandExited, error) {
	stream, err := client.WaitCommand(ctx, req, grpc.WaitForReady(true))
	if err != nil {
		return nil, errors.Wrap(err)
	}

	for {
		resp, err := stream.Recv()
		if err != nil {
			return nil, errors.Wrap(err)
		}

		switch data := resp.GetData().(type) {
		case *graftv1.WaitCommandResponse_Exited:
			return data.Exited, nil
		case *graftv1.WaitCommandResponse_Waiting:
			onWaiting(data.Waiting)
		case *graftv1.WaitCommandResponse_Unreachable:
			onUnreachable(fmt.Sprintf("connection %s is down (%s)",
				data.Unreachable.GetConnectionName(), PrintableLine(data.Unreachable.GetReason())))
		}
	}
}

// reportExited prints the end of a command's output and returns its exit status.
func (client *LocalClient) reportExited(commandID string, exited *graftv1.CommandExited) (int, error) {
	client.reportDroppedOutput(exited.GetStdoutDropped(), exited.GetStderrDropped())

	if _, err := client.outWriter.Write(exited.GetStdoutTail()); err != nil {
		return 0, errors.Wrap(err)
	}

	if _, err := client.errWriter.Write(exited.GetStderrTail()); err != nil {
		return 0, errors.Wrap(err)
	}

	// The line about the exit starts on a line of its own, also on a terminal that shows both streams.
	lastOutput := exited.GetStderrTail()
	if len(lastOutput) == 0 {
		lastOutput = exited.GetStdoutTail()
	}

	if len(lastOutput) > 0 && !bytes.HasSuffix(lastOutput, []byte("\n")) {
		fmt.Fprintln(client.errWriter)
	}

	if exited.GetError() != "" {
		return 0, errors.Errorf("the exit status of %s is not known: %s", commandID, PrintableLine(exited.GetError()))
	}

	fmt.Fprintf(client.errWriter, "graft: %s exited with status %d\n", commandID, exited.GetExitStatus())

	return int(exited.GetExitStatus()), nil
}

// reportDroppedOutput says on stderr how much of the start of a command's output is missing, if any is.
func (client *LocalClient) reportDroppedOutput(stdoutDropped, stderrDropped uint64) {
	report := func(stream string, dropped uint64) {
		if dropped > 0 {
			fmt.Fprintf(client.errWriter, "graft: the first %s of %s are missing; graft keeps the last %s\n",
				humanize.IBytes(dropped), stream, humanize.IBytes(defaultOutputRingCapacity))
		}
	}

	report("stdout", stdoutDropped)
	report("stderr", stderrDropped)
}

// RemoveManagedCommand forgets a managed command that has exited, with its output.
func (client *LocalClient) RemoveManagedCommand(ctx context.Context, commandID, connectionName string) error {
	if _, err := client.RemoveCommand(ctx, &graftv1.RemoveCommandRequest{
		CommandId:      commandID,
		ConnectionName: connectionName,
	}); err != nil {
		if status.Code(err) == codes.Unimplemented {
			return errors.New("the local daemon needs an update for this; run 'graft daemon restart'")
		}

		return client.handleError(err)
	}

	return nil
}
