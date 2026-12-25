package graft

import (
	"context"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// commandFanoutTimeout bounds how long a local daemon waits on any one
// connection while listing or locating commands.
const commandFanoutTimeout = 5 * time.Second

// ListCommands lists managed commands. On a remote daemon these are its own;
// on a local daemon results are gathered across (optionally one of) its
// connections.
func (srv *Server) ListCommands(
	ctx context.Context,
	req *graftv1.ListCommandsRequest,
) (*graftv1.ListCommandsResponse, error) {
	if srv.role == ServerRoleRemote {
		return &graftv1.ListCommandsResponse{Commands: srv.cmdRegistry.List()}, nil
	}

	if req.GetConnectionName() != "" {
		// Surface a bad --to instead of silently listing nothing.
		if _, err := srv.connMgr.Connection(req.GetConnectionName()); err != nil {
			return nil, err
		}
	}

	groups := groupConnectionsByDaemon(srv.connMgr.Connections(), req.GetConnectionName())

	var commands []*graftv1.CommandInfo

	for _, g := range groups {
		label := strings.Join(g.names, ", ")

		connCommands, err := listConnectionCommands(ctx, g.conn, label)
		if err != nil {
			if req.GetConnectionName() != "" {
				return nil, err
			}

			slog.DebugContext(ctx, "error listing commands for connection", "connection", label, "error", err)

			continue
		}

		commands = append(commands, connCommands...)
	}

	return &graftv1.ListCommandsResponse{Commands: commands}, nil
}

// commandListGroup is a connection representing an underlying remote daemon,
// plus every connection name that reaches it.
type commandListGroup struct {
	conn  *Connection
	names []string
}

// groupConnectionsByDaemon buckets connections that share an underlying
// remote daemon so callers query (and list) each daemon only once, even when
// multiple connection names resolve to the same daemon (e.g. two SSH aliases
// restored to the same host). If filterName is non-empty, only the
// connection with that name is included.
func groupConnectionsByDaemon(conns map[string]*Connection, filterName string) []commandListGroup {
	names := make([]string, 0, len(conns))
	for name := range conns {
		names = append(names, name)
	}

	slices.Sort(names)

	byDaemon := map[*remoteDaemon]int{}

	var groups []commandListGroup

	for _, name := range names {
		if filterName != "" && name != filterName {
			continue
		}

		conn := conns[name]
		d := conn.lockedDaemon()

		idx, ok := byDaemon[d]
		if !ok {
			idx = len(groups)
			groups = append(groups, commandListGroup{conn: conn})
			byDaemon[d] = idx
		}

		groups[idx].names = append(groups[idx].names, name)
	}

	return groups
}

// listConnectionCommands lists a single connection's managed commands,
// annotated with the given label (typically the connection name, or the
// joined names of every connection sharing that daemon).
func listConnectionCommands(ctx context.Context, conn *Connection, label string) ([]*graftv1.CommandInfo, error) {
	if state, _ := conn.State(); state != ConnectionStateConnected {
		return nil, errors.WrapSuffix(errConnectionNotConnected, conn.Name())
	}

	remClient, err := conn.remoteServiceClient()
	if err != nil {
		return nil, err
	}

	listCtx, cancel := context.WithTimeout(ctx, commandFanoutTimeout)
	defer cancel()

	resp, err := remClient.ListCommands(listCtx, &graftv1.ListCommandsRequest{})
	if err != nil {
		return nil, errors.Wrap(err)
	}

	commands := resp.GetCommands()
	for _, info := range commands {
		info.ConnectionName = label
	}

	return commands, nil
}

// KillCommand signals a managed command's process group, or what is left of it if the command has exited.
func (srv *Server) KillCommand(
	ctx context.Context,
	req *graftv1.KillCommandRequest,
) (*graftv1.KillCommandResponse, error) {
	sig := req.GetSignal()
	if sig == "" {
		sig = SignalTerminate
	}

	if srv.role == ServerRoleRemote {
		managed, ok := srv.cmdRegistry.Get(req.GetCommandId())
		if !ok {
			return nil, errors.Wrap(status.Error(codes.NotFound, "no such command: "+req.GetCommandId()))
		}

		if _, exited, _ := managed.ExitStatus(); !exited { //nolint:errcheck // liveness peek only
			if req.GetEscalate() {
				managed.KillWithEscalation()

				return &graftv1.KillCommandResponse{}, nil
			}

			err := managed.Signal(sig)
			if err == nil {
				return &graftv1.KillCommandResponse{}, nil
			}

			if !errors.Is(err, errCommandFinished) && status.Code(err) != codes.FailedPrecondition {
				return nil, err
			}

			// The shell is gone, and the command counts as exited once its output is closed, some seconds later.
			select {
			case <-managed.Done():
			case <-time.After(managed.reg.killGrace + managed.reg.drainGrace):
				return nil, err
			case <-ctx.Done():
				return nil, err
			}
		}

		exitStatus, _, exitErr := managed.ExitStatus()
		resp := &graftv1.KillCommandResponse{WasExited: true, ExitStatus: int64(exitStatus)}

		// Only a client that is gone asks for escalation. What the command left running then stays.
		if !req.GetEscalate() {
			err := managed.signalGroup(sig)
			if err != nil && !errors.Is(err, errCommandFinished) {
				return nil, err
			}

			resp.RestSignaled = err == nil
			// A daemon that is stopping has let go of a command that still runs.
			resp.WasExited = err != nil || !errors.Is(exitErr, errCommandHolderLost)
		}

		// Nobody is left to deliver a kill-policy command's exit to.
		srv.removeDelivered(managed)

		return resp, nil
	}

	conn, err := srv.findCommandConnection(ctx, req.GetConnectionName(), req.GetCommandId())
	if err != nil {
		return nil, err
	}

	remClient, err := conn.remoteServiceClient()
	if err != nil {
		return nil, err
	}

	resp, err := remClient.KillCommand(ctx, &graftv1.KillCommandRequest{
		CommandId: req.GetCommandId(),
		Signal:    sig,
		Escalate:  req.GetEscalate(),
	})
	if err != nil {
		return nil, errors.Wrap(err)
	}

	return resp, nil
}

// commandIDPattern is what newCommandID returns. A remote can claim any id, so other text is never taken for one.
var commandIDPattern = regexp.MustCompile(`^[0-9a-f]{8}$`)

// IsCommandID returns whether text looks like the id of a command.
func IsCommandID(text string) bool {
	return commandIDPattern.MatchString(text)
}

// findCommandConnection resolves which connection owns a command, given by id or name: directly by
// connection name when given, otherwise by asking every connection. It returns FailedPrecondition if several remotes
// have such a command, or if only the name matches and a remote that did not answer could have the name too.
func (srv *Server) findCommandConnection(
	ctx context.Context,
	connectionName, idOrName string,
) (*Connection, error) {
	if connectionName != "" {
		return srv.connMgr.Connection(connectionName)
	}

	var (
		found   *Connection
		foundID bool     // whether the id matches, and not only the name
		owners  []string // the remotes with such a command
		silent  []string // the remotes that could not be asked
	)

	for _, g := range groupConnectionsByDaemon(srv.connMgr.Connections(), "") {
		label := strings.Join(g.names, ", ")

		commands, err := listConnectionCommands(ctx, g.conn, label)
		if err != nil {
			slog.DebugContext(ctx, "error listing commands for connection", "connection", label, "error", err)

			silent = append(silent, label)

			continue
		}

		hasID := IsCommandID(idOrName) && slices.ContainsFunc(commands, func(info *graftv1.CommandInfo) bool {
			return info.GetCommandId() == idOrName
		})

		if hasID || slices.ContainsFunc(commands, func(info *graftv1.CommandInfo) bool { return info.GetName() == idOrName }) {
			owners = append(owners, label)
			found, foundID = g.conn, hasID
		}
	}

	switch {
	case len(owners) > 1:
		return nil, errors.Wrap(status.Errorf(codes.FailedPrecondition,
			"several connections have a command %s: %s; choose one with --to", idOrName, strings.Join(owners, "; ")))
	case found != nil && !foundID && len(silent) > 0:
		return nil, errors.Wrap(status.Errorf(codes.FailedPrecondition,
			"%s has a command named %s, but there is no answer from %s, which could have one too; choose one with --to",
			owners[0], idOrName, strings.Join(silent, "; ")))
	case found != nil:
		return found, nil
	case len(silent) > 0:
		return nil, errors.Wrap(status.Errorf(codes.NotFound,
			"no connection has command: %s (no answer from: %s)", idOrName, strings.Join(silent, "; ")))
	default:
		return nil, errors.Wrap(status.Error(codes.NotFound, "no connection has command: "+idOrName))
	}
}

// DetachCommand disconnects a managed command's attached client, leaving the
// command running (it is flipped to keep persistence: an explicit detach
// means "let it run").
func (srv *Server) DetachCommand(
	ctx context.Context,
	req *graftv1.DetachCommandRequest,
) (*graftv1.DetachCommandResponse, error) {
	if srv.role == ServerRoleRemote {
		managed, ok := srv.cmdRegistry.Get(req.GetCommandId())
		if !ok {
			return nil, errors.Wrap(status.Error(codes.NotFound, "no such command: "+req.GetCommandId()))
		}

		return &graftv1.DetachCommandResponse{WasAttached: managed.DetachAndKeep()}, nil
	}

	conn, err := srv.findCommandConnection(ctx, req.GetConnectionName(), req.GetCommandId())
	if err != nil {
		return nil, err
	}

	remClient, err := conn.remoteServiceClient()
	if err != nil {
		return nil, err
	}

	resp, err := remClient.DetachCommand(ctx, &graftv1.DetachCommandRequest{
		CommandId: req.GetCommandId(),
	})
	if err != nil {
		return nil, errors.Wrap(err)
	}

	return resp, nil
}
