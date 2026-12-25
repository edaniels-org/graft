package graft

import (
	"context"
	"io"
	"log/slog"
	"regexp"
	"strings"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

var errUnknownSignal = errors.NewBare("do not know how to handle signal")

// RunCommand runs the given command on the daemon (locally or forwarded to remote) and exposes std[in/out/err] streams to use.
//
// Additionally, the client can control tty information like terminal resizing.
//
// The stream must open with either a StartCommand (start a new command) or an
// AttachCommand (re-attach to a managed command, replaying buffered output).
func (srv *Server) RunCommand(server graftv1.GraftService_RunCommandServer) error {
	req, err := server.Recv()
	if err != nil {
		return errors.Wrap(err)
	}

	switch data := req.GetData().(type) {
	case *graftv1.RunCommandRequest_Start:
		return srv.runCommandFromStart(server, data.Start)
	case *graftv1.RunCommandRequest_Attach:
		return srv.attachCommand(server, data.Attach)
	default:
		return errors.New("first stage of RunCommand must be start or attach")
	}
}

func (srv *Server) runCommandFromStart(
	server graftv1.GraftService_RunCommandServer,
	startReqStart *graftv1.StartCommand,
) error {
	if startReqStart.GetShell() && startReqStart.GetCommand() != "" {
		return errors.New("can either start a shell or run a command")
	}

	runLocally := startReqStart.GetPid() == 0 && startReqStart.GetConnectionName() == ""

	if runLocally {
		if srv.role != ServerRoleRemote {
			return errors.New("not allowed to run a local command")
		}

		slog.DebugContext(server.Context(), "run local command", "req", startReqStart)

		return srv.runManagedLocalCommand(server, startReqStart)
	}

	runningCmd, err := srv.sessMgr.RunCommand(server.Context(), startReqStart)
	if err != nil {
		slog.InfoContext(server.Context(), "error running user command", "error", err)

		return err
	}

	started := &graftv1.CommandStarted{AcceptsStdinEof: true}
	if remoteCmd, ok := runningCmd.(*RemoteRunningCommand); ok {
		started.CommandId = remoteCmd.CommandID()
		started.ConnectionName = remoteCmd.ConnectionName()
		started.Name = remoteCmd.name
	}

	if sendErr := server.Send(&graftv1.RunCommandResponse{
		Data: &graftv1.RunCommandResponse_Started{
			Started: started,
		},
	}); sendErr != nil {
		runningCmd.Release()

		return errors.Wrap(sendErr)
	}

	slog.DebugContext(server.Context(), "handling running command")
	err = serveRunningCommand(runningCmd, server)
	slog.DebugContext(server.Context(), "handled running command", "error", err)

	return err
}

// runManagedLocalCommand is the remote daemon's start path: the spawned
// command is owned by the command registry (which drains its output and
// applies its disconnect policy) and this stream becomes its first attachment.
func (srv *Server) runManagedLocalCommand(
	server graftv1.GraftService_RunCommandServer,
	startReqStart *graftv1.StartCommand,
) error {
	spec := ManagedCommandSpec{
		Name: startReqStart.GetName(),
		// Only a client that is going to leave asks for this explicitly. A quick command can exit before
		// that client is gone, and must stay even so.
		Retained: startReqStart.GetPersistence() == graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP,
		Display:  commandDisplay(startReqStart),
		CWD:      startReqStart.GetCwd(),
		Pty:      startReqStart.GetAllocatePty(),
		Persistence: resolvePersistence(
			startReqStart.GetPersistence(),
			startReqStart.GetAllocatePty(),
			startReqStart.GetShell(),
		),
	}

	managed, err := srv.startManagedCommand(server.Context(), startReqStart, spec)
	if err != nil {
		return err
	}

	handle := managed.attach()

	if sendErr := server.Send(&graftv1.RunCommandResponse{
		Data: &graftv1.RunCommandResponse_Started{
			Started: &graftv1.CommandStarted{
				CommandId:       managed.ID(),
				Persistence:     managed.currentPersistence().proto(),
				AcceptsStdinEof: true,
				Name:            startReqStart.GetName(),
				StdinOffset:     handle.stdinOffset,
			},
		},
	}); sendErr != nil {
		managed.ClientGone(handle)

		return errors.Wrap(sendErr)
	}

	return srv.serveManagedCommand(server, managed, handle, 0, 0)
}

// commandNamePattern is what a command name may look like.
var commandNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// checkCommandName returns InvalidArgument for a malformed command name and AlreadyExists for one that a
// running command has, or that is the id of a command.
func (srv *Server) checkCommandName(name string) error {
	if !commandNamePattern.MatchString(name) {
		return errors.Wrap(status.Errorf(codes.InvalidArgument,
			"invalid command name %q: use up to 64 letters, digits, '.', '_' and '-', and start with a letter or digit", name))
	}

	if managed, ok := srv.cmdRegistry.Get(name); ok {
		if managed.ID() == name {
			return errors.Wrap(status.Errorf(codes.AlreadyExists, "invalid command name %q: it is the id of a command", name))
		}

		if _, exited, _ := managed.ExitStatus(); !exited { //nolint:errcheck // liveness peek only
			return errors.Wrap(status.Errorf(codes.AlreadyExists, "command %s is running with the name %q", managed.ID(), name))
		}
	}

	return nil
}

// startManagedCommand starts the requested command and registers it, unless checkCommandName refuses its name.
func (srv *Server) startManagedCommand(
	ctx context.Context,
	startReqStart *graftv1.StartCommand,
	spec ManagedCommandSpec,
) (*ManagedCommand, error) {
	if spec.Name != "" {
		// Another command cannot get the name until this one is registered with it.
		srv.namedStartMu.Lock()
		defer srv.namedStartMu.Unlock()

		if err := srv.checkCommandName(spec.Name); err != nil {
			return nil, err
		}
	}

	// Kept commands run under a command holder so they survive this daemon.
	// Kill-policy commands die with their client anyway and skip the extra
	// process.
	if spec.Persistence == persistenceKeep && srv.cmdRegistry.holderDir != "" {
		return srv.startHeldCommand(startReqStart, spec)
	}

	return srv.startOwnedCommand(ctx, startReqStart, spec)
}

// startOwnedCommand spawns the requested command as a child of this daemon
// and registers it.
func (srv *Server) startOwnedCommand(
	ctx context.Context,
	startReqStart *graftv1.StartCommand,
	spec ManagedCommandSpec,
) (*ManagedCommand, error) {
	runningCmd, err := srv.runLocalCommand(ctx, startReqStart)
	if err != nil {
		return nil, err
	}

	managed, err := srv.cmdRegistry.Register(runningCmd, spec)
	if err != nil {
		// The registry only refuses when shutting down; don't leak the process.
		if sigErr := runningCmd.Signal(SignalKill); sigErr != nil {
			slog.DebugContext(ctx, "error killing unregistered command", "error", sigErr)
		}

		_, _ = runningCmd.Wait() //nolint:errcheck // best-effort cleanup of an unregistered command
		runningCmd.Release()

		return nil, err
	}

	return managed, nil
}

// startHeldCommand starts the requested command under a new command holder
// and registers it.
func (srv *Server) startHeldCommand(
	startReqStart *graftv1.StartCommand,
	spec ManagedCommandSpec,
) (*ManagedCommand, error) {
	argv, extraEnv, err := srv.localCommandLine(startReqStart)
	if err != nil {
		return nil, err
	}

	return srv.cmdRegistry.StartHeld(holderLaunch{
		Argv:           argv,
		ExtraEnv:       extraEnv,
		Pty:            startReqStart.GetAllocatePty(),
		Rows:           startReqStart.GetWindow().GetHeight(),
		Cols:           startReqStart.GetWindow().GetWidth(),
		RedirectStdout: startReqStart.GetRedirectStdout(),
		RedirectStderr: startReqStart.GetRedirectStderr(),
	}, spec)
}

// commandDisplay renders a start request as a human-readable command line.
func commandDisplay(startReqStart *graftv1.StartCommand) string {
	if startReqStart.GetShell() {
		return "shell"
	}

	parts := append([]string{startReqStart.GetCommand()}, startReqStart.GetArguments()...)

	return strings.Join(parts, " ")
}

// attachCommand re-attaches a client to a managed command: directly from the
// registry on a remote daemon, forwarded over the resolved connection on a
// local daemon.
func (srv *Server) attachCommand(
	server graftv1.GraftService_RunCommandServer,
	attachReq *graftv1.AttachCommand,
) error {
	if srv.role == ServerRoleRemote {
		return srv.attachManagedCommand(server, attachReq)
	}

	return srv.forwardAttachCommand(server, attachReq)
}

func (srv *Server) attachManagedCommand(
	server graftv1.GraftService_RunCommandServer,
	attachReq *graftv1.AttachCommand,
) error {
	managed, ok := srv.cmdRegistry.Get(attachReq.GetCommandId())
	if !ok {
		return errors.Wrap(status.Error(codes.NotFound, "no such command: "+attachReq.GetCommandId()))
	}

	managed.retain()

	handle := managed.attach()

	// The requested offsets confirm everything below them was consumed;
	// lossless (kill-policy) writers may reuse that space.
	managed.AckOutput(attachReq.GetStdoutOffset(), attachReq.GetStderrOffset())

	// Replay can only start at data the ring still retains.
	stdoutOffset := max(attachReq.GetStdoutOffset(), managed.outRing().StartOffset())
	stderrOffset := max(attachReq.GetStderrOffset(), managed.errRing().StartOffset())
	_, exited, _ := managed.ExitStatus() //nolint:errcheck // liveness peek only

	if sendErr := server.Send(&graftv1.RunCommandResponse{
		Data: &graftv1.RunCommandResponse_Attached{
			Attached: &graftv1.CommandAttached{
				CommandId:          managed.ID(),
				Pty:                managed.Pty(),
				StdoutReplayOffset: stdoutOffset,
				StderrReplayOffset: stderrOffset,
				Running:            !exited,
				Persistence:        managed.currentPersistence().proto(),
				AcceptsStdinEof:    true,
				StdinOffset:        handle.stdinOffset,
			},
		},
	}); sendErr != nil {
		managed.ClientGone(handle)

		return errors.Wrap(sendErr)
	}

	return srv.serveManagedCommand(server, managed, handle, stdoutOffset, stderrOffset)
}

// forwardAttachCommand routes an attach from a local daemon to the connection
// owning the command.
func (srv *Server) forwardAttachCommand(
	server graftv1.GraftService_RunCommandServer,
	attachReq *graftv1.AttachCommand,
) error {
	conn, err := srv.findCommandConnection(server.Context(), attachReq.GetConnectionName(), attachReq.GetCommandId())
	if err != nil {
		return err
	}

	runningCmd, attached, err := conn.AttachCommand(
		server.Context(),
		attachReq.GetCommandId(),
		attachReq.GetStdoutOffset(),
		attachReq.GetStderrOffset(),
	)
	if err != nil {
		return err
	}

	// The client's stream ends at this daemon, whatever the remote daemon accepts.
	attached.AcceptsStdinEof = true
	attached.StdinOffset = 0
	attached.ConnectionName = conn.Name()

	if sendErr := server.Send(&graftv1.RunCommandResponse{
		Data: &graftv1.RunCommandResponse_Attached{Attached: attached},
	}); sendErr != nil {
		runningCmd.Release()

		return errors.Wrap(sendErr)
	}

	return serveRunningCommand(runningCmd, server)
}

// serveManagedCommand streams a managed command to one attached client:
// output is tailed from the command's rings starting at the given offsets,
// and stdin/out-of-band messages are forwarded in. It returns when the
// command exits (delivering the exit status), the client goes away (the
// command's persistence policy is applied), or another client steals the
// attachment.
func (srv *Server) serveManagedCommand(
	server graftv1.GraftService_RunCommandServer,
	managed *ManagedCommand,
	handle *commandAttachment,
	stdoutOffset, stderrOffset uint64,
) error {
	defer managed.ClientGone(handle)

	var acks sync.WaitGroup
	defer acks.Wait()

	stop := make(chan struct{})

	var stopOnce sync.Once

	closeStop := func() { stopOnce.Do(func() { close(stop) }) }
	defer closeStop()

	// Stop tailing when the client stream dies or the command is stolen.
	go func() {
		select {
		case <-server.Context().Done():
		case <-handle.Canceled():
		case <-stop:
		}

		closeStop()
	}()

	// Forward stdin and out-of-band messages into the command. Nothing waits for this goroutine, because
	// its Recv fails once this handler returns and ends the stream.
	go forwardManagedCommandInput(server, managed, handle, closeStop)

	var sendMu sync.Mutex

	sendResp := func(resp *graftv1.RunCommandResponse) error {
		sendMu.Lock()
		defer sendMu.Unlock()

		return server.Send(resp)
	}

	if managed.stdin != nil {
		acks.Go(func() { managed.stdin.sendAcks(sendResp, stop) })
	}

	tailManagedCommandOutput(managed, sendResp, stdoutOffset, stderrOffset, stop, closeStop)

	select {
	case <-stop:
		// The tail was interrupted before the command's output completed.
		select {
		case <-handle.Canceled():
			return errors.Wrap(status.Error(codes.Aborted, "command was attached from another client"))
		default:
			// The stream broke without a takeover: report the context cause
			// when there is one (client canceled) or a plain error when the
			// send side failed first.
			if cause := context.Cause(server.Context()); cause != nil {
				return errors.WrapPrefix(cause, "client stream closed")
			}

			return errors.New("client stream closed")
		}
	default:
	}

	// Both rings reached EOF: the command exited; wait for the exit record.
	<-managed.Done()

	exitStatus, _, exitErr := managed.ExitStatus()
	if srv.cmdRegistry.leftToNextDaemon(managed) {
		// The client attaches to the next daemon.
		return errors.Wrap(exitErr)
	}

	if exitErr != nil {
		srv.removeDelivered(managed)

		// The local daemon attaches again after any other code.
		return errors.Wrap(status.Errorf(codes.NotFound, "the exit status of %s is not known: %s", managed.ID(), exitErr))
	}

	if sendErr := sendResp(&graftv1.RunCommandResponse{
		Data: &graftv1.RunCommandResponse_ExitStatus{ExitStatus: int64(exitStatus)},
	}); sendErr != nil {
		// Undelivered exit status: keep the command listed for a later attach.
		return errors.Wrap(sendErr)
	}

	srv.removeDelivered(managed)

	return nil
}

// removeDelivered forgets a command whose client got its exit, unless it is retained.
func (srv *Server) removeDelivered(managed *ManagedCommand) {
	if !managed.isRetained() {
		srv.cmdRegistry.Remove(managed.ID())
	}
}

// forwardManagedCommandInput forwards a client's stdin and out-of-band
// messages into a managed command until the stream half-closes (graceful "no
// more input or messages"), breaks (client gone; stops the serve), or the
// attachment is stolen.
func forwardManagedCommandInput(
	server graftv1.GraftService_RunCommandServer,
	managed *ManagedCommand,
	handle *commandAttachment,
	closeStop func(),
) {
	// Whether the command's stdin actually closes is a policy question (keep
	// commands stay attachable with usable stdin).
	closeStdin := func() {
		if err := managed.CloseStdinFromClient(); err != nil {
			slog.DebugContext(server.Context(), "error closing stdin", "error", err)
		}
	}

	for {
		req, err := server.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				// Graceful half-close: keep serving output.
				closeStdin()

				return
			}

			closeStop()

			return
		}

		// A stolen attachment must not keep feeding input; its stale bytes
		// would interleave with the new client's.
		if !managed.currentIs(handle) {
			return
		}

		if ack := req.GetAck(); ack != nil {
			managed.AckOutput(ack.GetStdoutOffset(), ack.GetStderrOffset())

			continue
		}

		if stdin := req.GetStdin(); stdin != nil && managed.stdin != nil {
			managed.writeStdin(handle, stdin)

			continue
		}

		applyCommandInput(server.Context(), managed, closeStdin, req)
	}
}

// commandInput is the part of a command that a client's messages act on.
type commandInput interface {
	Stdin() io.WriteCloser
	Signal(sig string) error
	NotifyWindowChange(h, w int) error
}

// applyCommandInput applies one client message to a command. Input ends with closeStdin.
//
// Failures are only logged. They mean that the command has exited, has closed its stdin or has no
// terminal to resize, none of which changes its output or its exit status, and later messages, such as
// a signal, can still reach it.
func applyCommandInput(ctx context.Context, cmd commandInput, closeStdin func(), req *graftv1.RunCommandRequest) {
	switch data := req.GetData().(type) {
	case *graftv1.RunCommandRequest_Stdin:
		if _, err := cmd.Stdin().Write(data.Stdin); err != nil {
			slog.DebugContext(ctx, "error writing command stdin", "error", err)
		}
	case *graftv1.RunCommandRequest_StdinEof:
		closeStdin()
	case *graftv1.RunCommandRequest_Signal:
		if err := cmd.Signal(data.Signal); err != nil {
			slog.DebugContext(ctx, "error signaling command", "signal", data.Signal, "error", err)
		}
	case *graftv1.RunCommandRequest_WindowChange:
		if err := cmd.NotifyWindowChange(int(data.WindowChange.GetHeight()), int(data.WindowChange.GetWidth())); err != nil {
			slog.DebugContext(ctx, "error resizing command terminal", "error", err)
		}
	}
}

// tailManagedCommandOutput streams both ring buffers to the client from the
// given offsets, returning once both rings hit EOF (command exited and
// drained) or the tail is stopped.
func tailManagedCommandOutput(
	managed *ManagedCommand,
	sendResp func(*graftv1.RunCommandResponse) error,
	stdoutOffset, stderrOffset uint64,
	stop chan struct{},
	closeStop func(),
) {
	var pumps sync.WaitGroup

	pump := func(ring *outputRing, offset uint64, makeResp func([]byte) *graftv1.RunCommandResponse) {
		defer pumps.Done()

		for {
			data, gotOffset, err := ring.ReadAt(offset, stop)
			if err != nil {
				return
			}

			if gotOffset != offset {
				// The client fell so far behind that the ring evicted data it
				// had not seen. The stream cannot express that gap mid-flight,
				// so end it: a re-attach negotiates explicit replay offsets
				// (with the gap accounted for) instead of silently
				// misaligning the client's offset tracking.
				slog.Debug("attached client outrun by command output; ending stream for re-attach",
					"expected_offset", offset, "available_offset", gotOffset)
				closeStop()

				return
			}

			offset = gotOffset + uint64(len(data))

			if sendErr := sendResp(makeResp(data)); sendErr != nil {
				closeStop()

				return
			}
		}
	}

	pumps.Add(2)

	go pump(managed.outRing(), stdoutOffset, func(data []byte) *graftv1.RunCommandResponse {
		return &graftv1.RunCommandResponse{Data: &graftv1.RunCommandResponse_Stdout{Stdout: data}}
	})
	go pump(managed.errRing(), stderrOffset, func(data []byte) *graftv1.RunCommandResponse {
		return &graftv1.RunCommandResponse{Data: &graftv1.RunCommandResponse_Stderr{Stderr: data}}
	})

	pumps.Wait()
}

// serveRunningCommand forwards a command running on another daemon to one client, in both directions,
// until the command exits and the client has its output and exit status.
func serveRunningCommand(runningCmd RunningCommand, server graftv1.GraftService_RunCommandServer) error {
	defer runningCmd.Release()

	// Nothing waits for this goroutine, because its Recv fails once this handler returns and ends the stream.
	go forwardRunningCommandInput(server, runningCmd)

	var (
		sendMu  sync.Mutex
		outputs sync.WaitGroup
	)

	sendResp := func(resp *graftv1.RunCommandResponse) error {
		sendMu.Lock()
		defer sendMu.Unlock()

		return errors.Wrap(server.Send(resp))
	}

	outputs.Go(func() {
		forwardCommandOutput(runningCmd.Stdout(), func(data []byte) error {
			return sendResp(&graftv1.RunCommandResponse{Data: &graftv1.RunCommandResponse_Stdout{Stdout: data}})
		})
	})
	outputs.Go(func() {
		forwardCommandOutput(runningCmd.Stderr(), func(data []byte) error {
			return sendResp(&graftv1.RunCommandResponse{Data: &graftv1.RunCommandResponse_Stderr{Stderr: data}})
		})
	})

	waitStatus, waitErr := runningCmd.Wait()

	// Unblock a pending stdin write, then let the rest of the output through.
	runningCmd.Stdin().Close()
	outputs.Wait()

	if waitErr != nil {
		return errors.Wrap(waitErr)
	}

	return sendResp(&graftv1.RunCommandResponse{
		Data: &graftv1.RunCommandResponse_ExitStatus{ExitStatus: int64(waitStatus)},
	})
}

// forwardRunningCommandInput forwards a client's stdin and out-of-band messages into a command until the
// client's stream ends.
func forwardRunningCommandInput(server graftv1.GraftService_RunCommandServer, runningCmd RunningCommand) {
	closeStdin := func() {
		if err := runningCmd.Stdin().Close(); err != nil {
			slog.DebugContext(server.Context(), "error closing stdin", "error", err)
		}
	}
	defer closeStdin()

	for {
		req, err := server.Recv()
		if err != nil {
			return
		}

		applyCommandInput(server.Context(), runningCmd, closeStdin, req)
	}
}

// forwardCommandOutput sends a command's output stream until it ends. It ends early only when the
// client is gone.
func forwardCommandOutput(reader io.Reader, send func([]byte) error) {
	var buf [1024]byte

	for {
		n, err := reader.Read(buf[:])
		if err != nil {
			return
		}

		if err := send(buf[:n]); err != nil {
			return
		}
	}
}

// runLocalCommand is the last mile for running command. This should only ever run on the remote daemon. Given the request
// it will return a running command / shell. By the time this is run, it should be as if the command/shell is being run
// from a local tty.
func (srv *Server) runLocalCommand(ctx context.Context, cmdReq *graftv1.StartCommand) (*LocalRunningCommand, error) {
	cmd, extraEnv, err := srv.localCommandLine(cmdReq)
	if err != nil {
		return nil, err
	}

	return ExecuteLocalCommand(
		ctx,
		cmd,
		terminalSize(cmdReq.GetAllocatePty(), cmdReq.GetWindow().GetHeight(), cmdReq.GetWindow().GetWidth()),
		cmdReq.GetRedirectStdout(),
		cmdReq.GetRedirectStderr(),
		extraEnv...,
	)
}

// localCommandLine returns the argv and extra environment that run the
// requested command or shell on this host.
func (srv *Server) localCommandLine(cmdReq *graftv1.StartCommand) ([]string, []string, error) {
	shellPath, err := findShellPath()
	if err != nil {
		return nil, nil, err
	}

	// For non-shell commands, prepend a hook that re-evaluates env managers
	// (e.g. mise) as the command changes directory. This makes env activation
	// directory-aware even in compound commands like "cd / && which go"
	// without fragile command string parsing.
	var shellHookPrefix string
	if !cmdReq.GetShell() && srv.envProviders != nil {
		shellHookPrefix = srv.envProviders.ShellHookPrefix(shellPath)
	}

	var cmd []string
	if cmdReq.GetShell() {
		cmd = makeShellCommand(shellPath, cmdReq.GetCwd())
	} else {
		cmd = makeCommandWrappedInShell(shellPath, cmdReq.GetCwd(), cmdReq.GetCommand(), cmdReq.GetArguments(), cmdReq.GetSudo(), shellHookPrefix)
	}

	var extraEnv []string

	srv.serverMu.Lock()

	var sockPath string
	if fwd := srv.sshAuthSockPaths[cmdReq.GetOriginConnectionName()]; fwd != nil {
		sockPath = fwd.sockPath
	}

	srv.serverMu.Unlock()

	if sockPath != "" {
		extraEnv = append(extraEnv, "SSH_AUTH_SOCK="+sockPath)

		// With an agent forwarded, git reaches GitHub over SSH. The client's own environment is added
		// after this and wins, so GIT_CONFIG_COUNT=0 turns it off.
		extraEnv = append(extraEnv, `GIT_CONFIG_COUNT=1`)
		extraEnv = append(extraEnv, `GIT_CONFIG_KEY_0=url.ssh://git@github.com/.insteadOf`)
		extraEnv = append(extraEnv, `GIT_CONFIG_VALUE_0=https://github.com/`)
	}

	// Set trust env for all commands (including shells) so mise configs
	// in connection root directories are auto-trusted.
	if srv.envProviders != nil {
		extraEnv = append(extraEnv, srv.envProviders.TrustEnv()...)
	}

	extraEnv = append(extraEnv, cmdReq.GetExtraEnv()...)

	return cmd, extraEnv, nil
}
