package graft

import (
	"context"
	"slices"

	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// SessionReportCWD informs the daemon of a session's current working directory so that it can be mirrored on the remote.
func (srv *Server) SessionReportCWD(ctx context.Context, req *graftv1.SessionReportCWDRequest) (*graftv1.SessionReportCWDResponse, error) {
	err := srv.sessMgr.UpdateSessionCWD(ctx, req.GetPid(), req.GetCwd())
	if err != nil {
		return nil, err
	}

	return &graftv1.SessionReportCWDResponse{}, nil
}

// SessionWhich asks which connection can handle the given command.
func (srv *Server) SessionWhich(ctx context.Context, req *graftv1.SessionWhichRequest) (*graftv1.SessionWhichResponse, error) {
	sess, err := srv.sessMgr.SessionByPID(req.GetPid())
	if err != nil {
		return nil, err
	}

	cmd, err := srv.sessMgr.Which(ctx, sess, req.GetCommand(), sess.CWD())
	if err != nil {
		return nil, err
	}

	return &graftv1.SessionWhichResponse{ConnectionName: cmd.conn.Name(), RemotePath: cmd.path}, nil
}

// SessionSelectConnection returns the best connection for session in the directory of the request. The session stays in
// the one it reported, since zsh can run graft in a subshell whose parent process is still the shell.
func (srv *Server) SessionSelectConnection(
	ctx context.Context,
	req *graftv1.SessionSelectConnectionRequest,
) (*graftv1.SessionSelectConnectionResponse, error) {
	sess, err := srv.sessMgr.SessionByPID(req.GetPid())
	if err != nil {
		return nil, err
	}

	conn, err := srv.sessMgr.selectConnection(ctx, sess, "", req.GetCwd())
	if err != nil {
		return nil, err
	}

	resp := &graftv1.SessionSelectConnectionResponse{
		ConnectionName: conn.Name(),
	}

	// Include LocalRoot+RemoteRoot as a path remapping.
	if localRoot, remoteRoot := conn.Roots(); localRoot != "" && remoteRoot != "" {
		resp.PathRemappings = append(resp.PathRemappings, &graftv1.PathRemapping{
			FromPrefix: localRoot,
			ToPrefix:   remoteRoot,
		})
	}

	for _, syncIntent := range conn.Synchronizations() {
		// The roots of a connection are usually synced too.
		if slices.ContainsFunc(resp.GetPathRemappings(), func(have *graftv1.PathRemapping) bool {
			return have.GetFromPrefix() == syncIntent.FromLocal && have.GetToPrefix() == syncIntent.ToRemote
		}) {
			continue
		}

		resp.PathRemappings = append(resp.PathRemappings, &graftv1.PathRemapping{
			FromPrefix: syncIntent.FromLocal,
			ToPrefix:   syncIntent.ToRemote,
		})
	}

	return resp, nil
}

// SessionPinConnection pins a connection to a session, overriding CWD-based auto-selection.
func (srv *Server) SessionPinConnection(
	ctx context.Context,
	req *graftv1.SessionPinConnectionRequest,
) (*graftv1.SessionPinConnectionResponse, error) {
	connName, err := srv.sessMgr.PinConnection(ctx, req.GetPid(), req.GetConnectionName())
	if err != nil {
		return nil, err
	}

	return &graftv1.SessionPinConnectionResponse{ConnectionName: connName}, nil
}

// SessionShimmedCommands returns the commands that each connection forwards. A command is active if running
// its local name in the session, from the directory in the request, now reaches that connection.
func (srv *Server) SessionShimmedCommands(
	ctx context.Context,
	req *graftv1.SessionShimmedCommandsRequest,
) (*graftv1.SessionShimmedCommandsResponse, error) {
	sess, err := srv.sessMgr.SessionByPID(req.GetPid())
	if err != nil {
		return nil, err
	}

	cwd := req.GetCwd()
	if cwd == "" {
		cwd = sess.CWD()
	}

	forwarded := srv.sessMgr.forwardedCommands(ctx, sess, cwd)
	destCommands := map[string]*graftv1.CommandForwardings{}

	for _, conn := range srv.sessMgr.sortedConnections() {
		state, _ := conn.State()

		var commands []*graftv1.CommandForwarding

		for _, intent := range conn.ForwardIntents() {
			localName := intent.LocalName(conn.Name())
			command := forwarded[localName]
			commands = append(commands, &graftv1.CommandForwarding{
				Local:  localName,
				Remote: intent.Name,
				Active: state == ConnectionStateConnected && command.conn == conn && command.name == intent.Name,
			})
		}

		if len(commands) != 0 {
			destCommands[conn.Name()] = &graftv1.CommandForwardings{Commands: commands}
		}
	}

	return &graftv1.SessionShimmedCommandsResponse{
		DestinationCommands: destCommands,
	}, nil
}
