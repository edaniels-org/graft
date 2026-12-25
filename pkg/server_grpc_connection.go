package graft

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/dustin/go-humanize"
	"github.com/fatih/color"
	"github.com/mutagen-io/mutagen/pkg/logging"
	"github.com/mutagen-io/mutagen/pkg/selection"
	"github.com/mutagen-io/mutagen/pkg/synchronization"
	"github.com/mutagen-io/mutagen/pkg/synchronization/core"
	"github.com/mutagen-io/mutagen/pkg/synchronization/endpoint/remote"
	"github.com/mutagen-io/mutagen/pkg/synchronization/rsync"
	"golang.org/x/crypto/ssh/agent"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// ListConnections lists all connections this daemon is responsible for.
func (srv *Server) ListConnections(
	ctx context.Context,
	req *graftv1.ListConnectionsRequest,
) (*graftv1.ListConnectionsResponse, error) {
	connSnapshot := srv.connMgr.Connections()
	connections := make(map[string]*graftv1.ConnectionStatus, len(connSnapshot))

	var selectedConn *Connection

	if req.GetPid() != 0 {
		currSess, err := srv.sessMgr.SessionByPID(req.GetPid())
		if err != nil {
			return nil, err
		}

		selectedConn, _ = srv.sessMgr.connectionsForSession(ctx, currSess, currSess.CWD())
	}

	for _, conn := range connSnapshot {
		state, reason := conn.State()
		d := conn.lockedDaemon()
		status := &graftv1.ConnectionStatus{
			State:           state.Proto(),
			SafeDestination: d.SafeDestination(),
		}

		if conf, ok := srv.savedConfig(conn); ok && conf.ForwardAgent && state == ConnectionStateConnected {
			reason = cmp.Or(reason, sshAgentProblem(ctx))
		}

		if reason != "" {
			status.StateReason = &reason
		}

		if selectedConn == conn {
			status.Current = true
		}

		for _, syncIntent := range conn.Synchronizations() {
			status.SyncStatuses = append(status.SyncStatuses, &graftv1.SyncStatus{
				FromLocal:   syncIntent.FromLocal,
				ToRemote:    syncIntent.ToRemote,
				SyncInclude: syncIntent.SyncInclude,
			})

			// The .git replica is a separate session with its own state;
			// report it alongside its parent so staging progress and errors
			// are visible.
			if syncIntent.SyncGit {
				gitIntent := gitReplicaIntent(syncIntent)
				status.SyncStatuses = append(status.SyncStatuses, &graftv1.SyncStatus{
					FromLocal:  gitIntent.FromLocal,
					ToRemote:   gitIntent.ToRemote,
					GitReplica: true,
				})
			}
		}

		status.PortForwardStatuses = d.PortForwardStatuses()

		connections[conn.Name()] = status
	}

	// Build a lookup map: connectionName -> fromLocal -> *SyncStatus for matching with sync states.
	syncStatusLookup := make(map[string]map[string]*graftv1.SyncStatus)

	for connName, connStatus := range connections {
		for _, ss := range connStatus.GetSyncStatuses() {
			byLocal, ok := syncStatusLookup[connName]
			if !ok {
				byLocal = make(map[string]*graftv1.SyncStatus)
				syncStatusLookup[connName] = byLocal
			}

			byLocal[ss.GetFromLocal()] = ss
		}
	}

	_, syncStates, err := srv.synchronizationManager.List(ctx, &selection.Selection{All: true}, 0)
	if err != nil {
		slog.WarnContext(ctx, "failed to list sync states", "error", err)
	}

	for _, syncState := range syncStates {
		connName := syncState.GetSession().GetBeta().GetHost()

		localPath := syncState.GetSession().GetAlpha().GetPath()
		if byLocal, ok := syncStatusLookup[connName]; ok {
			if ss, ok := byLocal[localPath]; ok {
				populateSyncStatus(ss, syncState, srv.replacedFilesDir)
			}
		}
	}

	// These can have a session too, which does not say why.
	for _, conn := range connSnapshot {
		status := connections[conn.Name()]
		status.SyncStatuses = append(status.SyncStatuses, conn.failedSyncStatuses()...)
	}

	return &graftv1.ListConnectionsResponse{
		Connections: connections,
	}, nil
}

// populateSyncStatus fills in the detailed fields of a SyncStatus proto from a mutagen sync state.
// borrowed from mutagen (MIT code).
func populateSyncStatus(ss *graftv1.SyncStatus, state *synchronization.State, replacedFilesDir string) {
	ss.Paused = state.GetSession().GetPaused()
	ss.Status = state.GetStatus().Description()
	ss.LastError = state.GetLastError()

	if remoteLostFiles(state) {
		ss.Status = "Halted because the remote directory has none of the files that were synced"
		ss.LastError = ""
	}

	connName := state.GetSession().GetBeta().GetHost()
	if replaced := describeReplacedFiles(replacedFilesDir, connName, ss.GetFromLocal(), ss.GetToRemote()); replaced != "" {
		ss.Status += "\n" + replaced
	}

	for _, note := range ignoresNotes(ss.GetFromLocal()) {
		ss.Status += "\n" + note
	}

	// Populate structured conflicts.
	for _, c := range state.GetConflicts() {
		sc := &graftv1.SyncConflict{Path: formatPath(c.GetRoot())}
		for _, change := range c.GetAlphaChanges() {
			sc.LocalChanges = append(sc.LocalChanges, formatChange(change))
		}

		for _, change := range c.GetBetaChanges() {
			sc.RemoteChanges = append(sc.RemoteChanges, formatChange(change))
		}

		ss.Conflicts = append(ss.Conflicts, sc)
	}

	// Populate structured problems from both endpoints.
	appendProblems := func(problems []*core.Problem, source string) {
		for _, p := range problems {
			ss.Problems = append(ss.Problems, &graftv1.SyncProblem{
				Path:  formatPath(p.GetPath()),
				Error: p.GetError() + " (" + source + ")",
			})
		}
	}
	appendProblems(state.GetAlphaState().GetScanProblems(), "local scan")
	appendProblems(state.GetBetaState().GetScanProblems(), "remote scan")
	appendProblems(state.GetAlphaState().GetTransitionProblems(), "local transition")
	appendProblems(state.GetBetaState().GetTransitionProblems(), "remote transition")

	// Populate staging progress.
	var stagingProgress *rsync.ReceiverState

	switch state.GetStatus() { //nolint:exhaustive
	case synchronization.Status_StagingAlpha:
		stagingProgress = state.GetAlphaState().GetStagingProgress()
	case synchronization.Status_StagingBeta:
		stagingProgress = state.GetBetaState().GetStagingProgress()
	}

	if stagingProgress != nil {
		ss.StagingProgress = &graftv1.SyncStagingProgress{
			ReceivedFiles:       stagingProgress.GetReceivedFiles(),
			ExpectedFiles:       stagingProgress.GetExpectedFiles(),
			TotalReceivedSize:   stagingProgress.GetTotalReceivedSize(),
			CurrentPath:         stagingProgress.GetPath(),
			CurrentReceivedSize: stagingProgress.GetReceivedSize(),
			CurrentExpectedSize: stagingProgress.GetExpectedSize(),
		}
		if state.GetStatus() == synchronization.Status_StagingAlpha &&
			stagingProgress.GetExpectedFiles() == state.GetBetaState().GetFiles() {
			ss.StagingProgress.TotalExpectedSize = state.GetBetaState().GetTotalFileSize()
		} else if state.GetStatus() == synchronization.Status_StagingBeta &&
			stagingProgress.GetExpectedFiles() == state.GetAlphaState().GetFiles() {
			ss.StagingProgress.TotalExpectedSize = state.GetAlphaState().GetTotalFileSize()
		}
	}
}

// formatSyncStatusDescription builds a human-readable multi-line status description from the populated SyncStatus fields.
func formatSyncStatusDescription(ss *graftv1.SyncStatus) string {
	var b strings.Builder

	// Status line.
	if ss.GetPaused() {
		b.WriteString(color.YellowString("Status: Paused"))
	} else if sp := ss.GetStagingProgress(); sp != nil {
		stagingDir := "to remote"
		if strings.Contains(ss.GetStatus(), "alpha") {
			stagingDir = "to local"
		}

		b.WriteString(color.GreenString("Status: ") + "Staging files " + stagingDir)

		var pct float32
		if sp.GetTotalExpectedSize() > 0 {
			pct = float32(sp.GetTotalReceivedSize()) / float32(sp.GetTotalExpectedSize()) * 100
			b.WriteString(fmt.Sprintf("\n  Progress: %d/%d files (%s / %s) %.0f%%",
				sp.GetReceivedFiles(), sp.GetExpectedFiles(),
				humanize.Bytes(sp.GetTotalReceivedSize()), humanize.Bytes(sp.GetTotalExpectedSize()), pct))
		} else if sp.GetExpectedFiles() > 0 {
			pct = float32(sp.GetReceivedFiles()) / float32(sp.GetExpectedFiles()) * 100
			b.WriteString(fmt.Sprintf("\n  Progress: %d/%d files (%s) %.0f%%",
				sp.GetReceivedFiles(), sp.GetExpectedFiles(),
				humanize.Bytes(sp.GetTotalReceivedSize()), pct))
		}

		if sp.GetCurrentPath() != "" {
			b.WriteString(fmt.Sprintf("\n  Current file: %s (%s / %s)",
				PrintableLine(sp.GetCurrentPath()),
				humanize.Bytes(sp.GetCurrentReceivedSize()), humanize.Bytes(sp.GetCurrentExpectedSize())))
		}
	} else {
		b.WriteString(color.GreenString("Status: ") + ss.GetStatus())
	}

	// Conflicts.
	if len(ss.GetConflicts()) > 0 {
		b.WriteString(color.YellowString("\n\nConflicts:"))

		for _, c := range ss.GetConflicts() {
			b.WriteString("\n  " + PrintableLine(c.GetPath()))

			for _, lc := range c.GetLocalChanges() {
				b.WriteString("\n    Local:  " + PrintableLine(lc))
			}

			for _, rc := range c.GetRemoteChanges() {
				b.WriteString("\n    Remote: " + PrintableLine(rc))
			}
		}
	}

	// Last error.
	if ss.GetLastError() != "" {
		b.WriteString(color.RedString("\n\nLast error: ") + Printable(ss.GetLastError()))
	}

	// Problems.
	if len(ss.GetProblems()) > 0 {
		b.WriteString(color.RedString("\n\nProblems:"))

		for _, p := range ss.GetProblems() {
			b.WriteString(fmt.Sprintf("\n  %s: %s", PrintableLine(p.GetPath()), PrintableLine(p.GetError())))
		}
	}

	return b.String()
}

// formatEntry formats a mutagen filesystem entry for display.
func formatEntry(entry *core.Entry) string {
	if entry == nil {
		return "<non-existent>"
	}

	switch entry.GetKind() { //nolint:exhaustive
	case core.EntryKind_Directory:
		return "Directory"
	case core.EntryKind_File:
		if entry.GetExecutable() {
			return fmt.Sprintf("Executable File (%x)", entry.GetDigest())
		}

		return fmt.Sprintf("File (%x)", entry.GetDigest())
	case core.EntryKind_SymbolicLink:
		return fmt.Sprintf("Symbolic Link (%s)", entry.GetTarget())
	case core.EntryKind_Untracked:
		return "Untracked content"
	case core.EntryKind_Problematic:
		return fmt.Sprintf("Problematic content (%s)", entry.GetProblem())
	default:
		return "<unknown>"
	}
}

// formatChange formats a mutagen change (old -> new entry) for display.
func formatChange(change *core.Change) string {
	return formatEntry(change.GetOld()) + " -> " + formatEntry(change.GetNew())
}

// formatPath returns the display name for a sync path, using <root> for empty paths.
func formatPath(p string) string {
	if p == "" {
		return "<root>"
	}

	return p
}

// InitializeSSHConnection initializes an SSH based connection.
func (srv *Server) InitializeSSHConnection(
	ctx context.Context,
	req *graftv1.InitializeSSHConnectionRequest,
) (*graftv1.InitializeSSHConnectionResponse, error) {
	ctx, done := srv.contextUntilStopped(ctx)
	defer done()

	localRoot := req.GetLocalRoot()
	remoteRoot := req.GetRemoteRoot()

	destURL, err := ParseSSHConnectionRequest(req.GetName(), req.GetDestination(), req.GetUserName(), remoteRoot)
	if err != nil {
		return nil, err
	}

	requestedDestination := destURL.String()

	slog.InfoContext(ctx, "InitializeSSHConnection",
		"request", req,
		"dest", requestedDestination,
	)

	background := req.GetBackground()
	name := cmp.Or(req.GetName(), destURL.Host)

	unlock, err := srv.lockName(ctx, name)
	if err != nil {
		return nil, err
	}

	defer unlock()

	conn, err := srv.connMgr.Initialize(ctx, name, destURL, localRoot, remoteRoot, srv.identity, background,
		announcedSyncFromRequest(req.GetWillSync(), localRoot, req.GetSyncSourceDir()))
	if err != nil {
		return nil, err
	}

	srv.serverMu.Lock()
	srv.saveNewConnection(ConnectionConfig{
		Name:        conn.Name(),
		Destination: requestedDestination,
		LocalRoot:   localRoot,
		RemoteRoot:  conn.RemoteRoot(),
		Background:  background,
	})
	srv.serverMu.Unlock()

	note := srv.connMgr.unusedSettingsNote(ctx, conn, requestedDestination, srv.identity)
	if root := conn.LocalRoot(); localRoot != "" && root != localRoot {
		note = strings.TrimSpace(fmt.Sprintf("'%s' exists already and stays the connection of '%s', not of '%s'. "+
			"To have one for each, connect with another --name. %s", conn.Name(), root, localRoot, note))
	}

	return &graftv1.InitializeSSHConnectionResponse{Name: conn.Name(), Note: note}, nil
}

// InitializeContainerConnection initializations a docker based connection.
func (srv *Server) InitializeContainerConnection(
	ctx context.Context,
	req *graftv1.InitializeContainerConnectionRequest,
) (*graftv1.InitializeContainerConnectionResponse, error) {
	ctx, done := srv.contextUntilStopped(ctx)
	defer done()

	name := ResolveConnectionName(req.GetName(), req.GetOperatingSystem())
	if err := checkConnectionName(name); err != nil {
		return nil, err
	}

	// Host is the container id, to be filled in later. Without a path, the string of the URL has no slashes until then.
	destURL := url.URL{Scheme: dockerSchemeName, Path: "/"}
	query := destURL.Query()
	query.Add("containerName", name)
	query.Add("imageTag", req.GetImageTag())
	query.Add(creationIDParam, rand.Text())
	destURL.RawQuery = query.Encode()

	slog.InfoContext(ctx, "InitializeContainerConnection",
		"request", req,
		"dest", destURL.String(),
	)

	localRoot := req.GetLocalRoot()
	remoteRoot := req.GetRemoteRoot()

	background := req.GetBackground()

	unlock, err := srv.lockName(ctx, name)
	if err != nil {
		return nil, err
	}

	defer unlock()

	// This comes before the container, so that graft still finds that if it is killed before it knows the ID.
	srv.serverMu.Lock()
	added := srv.saveNewConnection(ConnectionConfig{
		Name:        name,
		Destination: destURL.String(),
		LocalRoot:   localRoot,
		RemoteRoot:  remoteRoot,
		Background:  background,
	})
	srv.serverMu.Unlock()

	conn, err := srv.connMgr.Initialize(ctx, name, &destURL, localRoot, remoteRoot, srv.identity, background,
		announcedSyncFromRequest(req.GetWillSync(), localRoot, req.GetSyncSourceDir()))
	if added {
		srv.serverMu.Lock()
		srv.finishNewContainerConnection(name, conn)
		srv.serverMu.Unlock()
	}

	if err != nil {
		return nil, err
	}

	return &graftv1.InitializeContainerConnectionResponse{Name: conn.Name()}, nil
}

// finishNewContainerConnection saves what connecting found out about a connection that was saved before, or forgets the
// connection if conn is nil because it failed. If it failed because the server stops, the container may still be there, so
// the connection stays saved and the next daemon goes on with it. Must be called with serverMu held.
func (srv *Server) finishNewContainerConnection(name string, conn *Connection) {
	idx := slices.IndexFunc(srv.rootConfig.Connections, func(saved ConnectionConfig) bool { return saved.Name == name })
	stopping := srv.runCtx != nil && srv.runCtx.Err() != nil

	switch {
	case conn != nil:
		srv.rootConfig.Connections[idx].Destination = conn.lockedDaemon().Destination()
		srv.rootConfig.Connections[idx].RemoteRoot = conn.RemoteRoot()
	case !stopping:
		srv.rootConfig.Connections = slices.Delete(srv.rootConfig.Connections, idx, idx+1)
	}

	srv.persistConfig()
}

// RemoveConnection tears down the specified connection.
func (srv *Server) RemoveConnection(
	ctx context.Context,
	req *graftv1.RemoveConnectionRequest,
) (*graftv1.RemoveConnectionResponse, error) {
	slog.InfoContext(ctx, "RemoveConnection", "request", req, "name", req.GetName())

	conn, err := srv.connMgr.LookupConnection(req.GetName())
	if err != nil {
		return nil, err
	}

	// This ends a connect that runs for the connection and has the name locked. From here on the connection has to be
	// removed, also if the client goes away.
	conn.close(errors.Wrap(errConnectionClosed))

	ctx = context.WithoutCancel(ctx)

	unlock, err := srv.lockName(ctx, req.GetName())
	if err != nil {
		return nil, err
	}

	defer unlock()

	// The connect or another disconnect can have removed it.
	if current, lookupErr := srv.connMgr.LookupConnection(req.GetName()); lookupErr != nil || current != conn {
		return &graftv1.RemoveConnectionResponse{}, nil
	}

	// This waits until its syncs have stopped, also one that is being set up. Sync sessions find their connection by name.
	conn.syncMu.Lock()
	errors.Unchecked(conn.Close())
	conn.syncMu.Unlock()

	remoteDone, err := srv.startRemovingConnection(ctx, conn)
	if err != nil {
		return nil, err
	}

	// Other requests go on meanwhile.
	waitForRemoteRemoval(ctx, remoteDone)

	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	return &graftv1.RemoveConnectionResponse{}, srv.configUnsaved
}

// startRemovingConnection is startRemoving of the connection manager, and also removes the connection from the config.
func (srv *Server) startRemovingConnection(ctx context.Context, conn *Connection) (<-chan struct{}, error) {
	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	var conf ConnectionConfig
	if saved := srv.configOf(conn); saved != nil {
		conf = cloneConnectionConfig(*saved)
	}

	remoteDone, err := srv.connMgr.startRemoving(ctx, conn.Name())
	if err != nil {
		return nil, err
	}

	srv.rootConfig.Connections = slices.DeleteFunc(srv.rootConfig.Connections, func(cc ConnectionConfig) bool {
		return cc.Name == conn.Name()
	})
	srv.persistConfig()
	srv.endForwards(conn, conf)

	return remoteDone, nil
}

// DiscoverCommands streams the commands that the user this daemon runs as can execute, and that the request's
// allow list has, if there is one.
func (srv *Server) DiscoverCommands(req *graftv1.DiscoverCommandsRequest, server graftv1.GraftService_DiscoverCommandsServer) error {
	var (
		knownCommands            []string
		knownCommandsByDirectory map[string][]string
	)

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		// Periodic refresh for known directories via env providers.
		var pathsFromEnvProviders map[string][]string
		if srv.envProviders != nil && len(req.GetDirectories()) > 0 {
			pathsFromEnvProviders = srv.envProviders.DiscoverExtraSearchPaths(server.Context(), req.GetDirectories())
		}

		commands, commandsByDirectory := collectCommandsFromPATH(pathsFromEnvProviders)

		if allowList := req.GetAllowList(); len(allowList) > 0 {
			commands = filterAllowedCommands(commands, allowList)
			for dir, dirCommands := range commandsByDirectory {
				commandsByDirectory[dir] = filterAllowedCommands(dirCommands, allowList)
			}
		}

		if !slices.Equal(knownCommands, commands) || !reflect.DeepEqual(knownCommandsByDirectory, commandsByDirectory) {
			knownCommands = commands
			knownCommandsByDirectory = commandsByDirectory

			resp := &graftv1.DiscoverCommandsResponse{
				Commands: commands,
			}
			if len(commandsByDirectory) != 0 {
				resp.CommandsByDirectory = make(map[string]*graftv1.DiscoveredCommands, len(commandsByDirectory))
				for dir, cmds := range commandsByDirectory {
					resp.CommandsByDirectory[dir] = &graftv1.DiscoveredCommands{
						Commands: cmds,
					}
				}
			}

			err := server.Send(resp)
			if err != nil {
				slog.DebugContext(server.Context(), "error sending response", "error", err)

				return errors.Wrap(err)
			}
		}

		select {
		case <-ticker.C:
		case <-server.Context().Done():
			return nil
		}
	}
}

// filterAllowedCommands returns the command paths whose command name is in allowList.
func filterAllowedCommands(commands, allowList []string) []string {
	return slices.DeleteFunc(commands, func(command string) bool {
		return !slices.Contains(allowList, filepath.Base(command))
	})
}

// announcedSyncFromRequest returns the synchronization that follows a request to connect, or nil if none does.
func announcedSyncFromRequest(willSync bool, localRoot, sourceDir string) *announcedSync {
	if !willSync {
		return nil
	}

	// Establishing the synchronization reports a directory that is not valid.
	fromLocal, err := canonicalizeSyncFromLocal(localRoot, sourceDir)
	if err != nil {
		return &announcedSync{}
	}

	return &announcedSync{fromLocal: fromLocal}
}

// UpdateConnectionRoots updates the local and/or remote root directories for a connection.
func (srv *Server) UpdateConnectionRoots(
	_ context.Context,
	req *graftv1.UpdateConnectionRootsRequest,
) (*graftv1.UpdateConnectionRootsResponse, error) {
	conn, err := srv.connMgr.Connection(req.GetConnectionName())
	if err != nil {
		return nil, err
	}

	// This waits for a sync that is being set up.
	if err := conn.SetRoots(req.GetLocalRoot(), req.GetRemoteRoot()); err != nil {
		return nil, errors.Wrap(err)
	}

	srv.serverMu.Lock()
	defer srv.serverMu.Unlock()

	conf := srv.configOf(conn)
	if conf == nil {
		return nil, errors.WrapSuffix(errConnectionNotFound, conn.Name())
	}

	srv.connMgr.RefreshConnectionRootsFile()
	srv.connMgr.refreshDaemonRemoteRoots(conn.lockedDaemon())

	conf.LocalRoot = cmp.Or(req.GetLocalRoot(), conf.LocalRoot)
	conf.RemoteRoot = cmp.Or(req.GetRemoteRoot(), conf.RemoteRoot)

	return &graftv1.UpdateConnectionRootsResponse{}, srv.saveConfig()
}

func (srv *Server) GetConnectionAvailableCommands(
	ctx context.Context,
	req *graftv1.GetConnectionAvailableCommandsRequest,
) (*graftv1.GetConnectionAvailableCommandsResponse, error) {
	sess, err := srv.sessMgr.SessionByPID(req.GetPid())
	if err != nil {
		return nil, err
	}

	conn, err := srv.sessMgr.selectConnection(ctx, sess, req.GetConnectionName(), req.GetCwd())
	if err != nil {
		return nil, err
	}

	waitForFirstConnect(ctx, conn)
	conn.lockedDaemon().waitForCommandList(ctx)

	commands := conn.AvailableCommands()
	if state, reason := conn.State(); len(commands) == 0 && state != ConnectionStateConnected {
		return nil, errors.WrapSuffix(errConnectionNotConnected, fmt.Sprintf("%s (%s)", conn.Name(), stateWithReason(state, reason)))
	}

	return &graftv1.GetConnectionAvailableCommandsResponse{Commands: commands}, nil
}

// UpdateConnectionForwardCommands adds the specified commands to be forwarded for a connection.
// Commands that are already forwarded stay forwarded. The shims of all sessions are up to date once it returns.
func (srv *Server) UpdateConnectionForwardCommands(
	ctx context.Context,
	req *graftv1.UpdateConnectionForwardCommandsRequest,
) (*graftv1.UpdateConnectionForwardCommandsResponse, error) {
	conn, err := srv.connMgr.Connection(req.GetConnectionName())
	if err != nil {
		return nil, err
	}

	fwdList := make([]ForwardCommandIntent, 0, len(req.GetCommands()))
	for _, cmd := range req.GetCommands() {
		fwdList = append(fwdList, ForwardCommandIntent{
			Name:       cmd,
			Prefix:     req.GetPrefixCommands(),
			Everywhere: req.GetPrefixCommands() && req.GetEverywhere(),
		})
	}

	if err := srv.UpdateForwardCommands(fwdList, conn.Name()); err != nil {
		return nil, err
	}

	srv.sessMgr.tick(ctx, 0)

	return &graftv1.UpdateConnectionForwardCommandsResponse{}, nil
}

// RemoveConnectionForwardCommands removes the specified commands from being forwarded for a connection. The shims of
// all sessions are up to date once it returns.
func (srv *Server) RemoveConnectionForwardCommands(
	ctx context.Context,
	req *graftv1.RemoveConnectionForwardCommandsRequest,
) (*graftv1.RemoveConnectionForwardCommandsResponse, error) {
	conn, err := srv.connMgr.LookupConnection(req.GetConnectionName())
	if err != nil {
		return nil, err
	}

	if err := srv.RemoveForwardCommands(req.GetCommands(), conn.Name()); err != nil {
		return nil, err
	}

	srv.sessMgr.tick(ctx, 0)

	return &graftv1.RemoveConnectionForwardCommandsResponse{}, nil
}

// UpdateConnectionEnvForward adds the specified env var names/patterns to be forwarded for a connection.
func (srv *Server) UpdateConnectionEnvForward(
	_ context.Context,
	req *graftv1.UpdateConnectionEnvForwardRequest,
) (*graftv1.UpdateConnectionEnvForwardResponse, error) {
	conn, err := srv.connMgr.Connection(req.GetConnectionName())
	if err != nil {
		return nil, err
	}

	if err := srv.UpdateEnvForward(req.GetNames(), conn.Name()); err != nil {
		return nil, err
	}

	return &graftv1.UpdateConnectionEnvForwardResponse{}, nil
}

// RemoveConnectionEnvForward removes the specified names/patterns from a connection's env forward list.
func (srv *Server) RemoveConnectionEnvForward(
	_ context.Context,
	req *graftv1.RemoveConnectionEnvForwardRequest,
) (*graftv1.RemoveConnectionEnvForwardResponse, error) {
	conn, err := srv.connMgr.Connection(req.GetConnectionName())
	if err != nil {
		return nil, err
	}

	if err := srv.RemoveEnvForward(req.GetNames(), conn.Name()); err != nil {
		return nil, err
	}

	return &graftv1.RemoveConnectionEnvForwardResponse{}, nil
}

// GetConnectionEnvForward returns the env var names/patterns configured to forward for a connection.
func (srv *Server) GetConnectionEnvForward(
	_ context.Context,
	req *graftv1.GetConnectionEnvForwardRequest,
) (*graftv1.GetConnectionEnvForwardResponse, error) {
	conn, err := srv.connMgr.Connection(req.GetConnectionName())
	if err != nil {
		return nil, err
	}

	return &graftv1.GetConnectionEnvForwardResponse{Names: conn.EnvForwardNames()}, nil
}

// SetConnectionForwardAgent enables or disables automatic SSH agent forwarding for a connection.
func (srv *Server) SetConnectionForwardAgent(
	_ context.Context,
	req *graftv1.SetConnectionForwardAgentRequest,
) (*graftv1.SetConnectionForwardAgentResponse, error) {
	conn, err := srv.connMgr.Connection(req.GetConnectionName())
	if err != nil {
		return nil, err
	}

	if err := srv.SetForwardAgent(req.GetEnabled(), conn.Name()); err != nil {
		return nil, err
	}

	return &graftv1.SetConnectionForwardAgentResponse{}, nil
}

// SyncFilesToConnection sets up a bidirectional synchronization between the local and remote daemons.
func (srv *Server) SyncFilesToConnection(
	ctx context.Context,
	req *graftv1.SyncFilesToConnectionRequest,
) (*graftv1.SyncFilesToConnectionResponse, error) {
	resp, err := srv.syncFilesToConnection(ctx, req)
	if err != nil && status.Code(err) != codes.Unknown {
		// The client would take the code of the remote daemon for that of the local one.
		return nil, errors.New(err.Error())
	}

	return resp, err
}

func (srv *Server) syncFilesToConnection(
	ctx context.Context,
	req *graftv1.SyncFilesToConnectionRequest,
) (*graftv1.SyncFilesToConnectionResponse, error) {
	conn, err := srv.connMgr.Connection(req.GetToConnectionName())
	if err != nil {
		return nil, err
	}

	// Resolve the source to its canonical absolute form up front (relative
	// paths resolve against the connection's local root, never the daemon's
	// cwd). All downstream uses - mode/include lookups, the default remote
	// path, and the session itself - then agree on one spelling.
	sourceDir, err := canonicalizeSyncFromLocal(conn.LocalRoot(), req.GetSourceDir())
	if err != nil {
		return nil, err
	}

	srv.serverMu.Lock()
	configured := srv.rootConfig.SyncConfigFor(req.GetToConnectionName(), sourceDir)
	srv.serverMu.Unlock()

	toRemote := cmp.Or(req.GetDestDir(), configured.ToRemote)
	if toRemote == "" {
		toRemote = defaultSyncRemotePath(conn.HomeDir(), srv.identity, sourceDir)
	}

	if err := validateSyncModes(req.GetDefaultFileMode(), req.GetDefaultDirectoryMode()); err != nil {
		return nil, err
	}

	// Empty request modes mean "no opinion": inherit any modes already
	// configured for this sync so a bare graft sync does not reset them
	// (e.g. right after a daemon restart, before reconcile has run).
	fileMode := cmp.Or(req.GetDefaultFileMode(), configured.DefaultFileMode)
	dirMode := cmp.Or(req.GetDefaultDirectoryMode(), configured.DefaultDirectoryMode)

	// Empty request includes mean "no opinion": inherit any configured for this
	// sync so a bare graft sync does not drop them (e.g. right after a daemon
	// restart, before reconcile has established the active entry). Mirrors the
	// mode inheritance above.
	syncInclude := req.GetSyncInclude()
	if len(syncInclude) == 0 {
		syncInclude = configured.SyncInclude
	}

	syncIntent := SynchronizationIntent{
		FromLocal:            sourceDir,
		ToRemote:             toRemote,
		SyncGit:              req.GetSyncGit(),
		SyncInclude:          syncInclude,
		DefaultFileMode:      fileMode,
		DefaultDirectoryMode: dirMode,
	}

	if req.GetResetIgnores() {
		if err := conn.checkSyncDestination(ctx, sourceDir, toRemote); err != nil {
			return nil, err
		}

		if resetErr := resetSyncIgnores(sourceDir); resetErr != nil {
			return nil, resetErr
		}

		conn.forgetSync(sourceDir) // the next line makes it anew
	}

	began := time.Now()

	shadowed, syncErr := conn.establishSynchronization(ctx, syncIntent, srv.synchronizationManager, req.GetDiscardHistory())
	if syncErr != nil {
		conn.noteFailedSync(syncIntent, syncErr, true)

		return nil, syncErr
	}

	if conn.adoptSyncRoot(sourceDir) {
		srv.connMgr.refreshDaemonRemoteRoots(conn.lockedDaemon())
	}

	if err := srv.UpdateSynchronization(conn, sourceDir); err != nil {
		return nil, err
	}

	if err := conn.checkSyncRuns(ctx, srv.synchronizationManager, sourceDir, began, req.GetDiscardHistory()); err != nil {
		return nil, err
	}

	replaced := conn.replacedFilesWarnings(ctx, srv.synchronizationManager, sourceDir, srv.replacedFilesDir)

	return &graftv1.SyncFilesToConnectionResponse{
		Warnings: slices.Concat(shadowedIncludeWarnings(shadowed), ignoresNotes(sourceDir), replaced), HistoryDiscarded: req.GetDiscardHistory(),
	}, nil
}

// shadowedIncludeWarnings turns shadowed syncInclude patterns into
// user-facing warning strings surfaced by the CLI. Returns nil when there are
// none.
func shadowedIncludeWarnings(shadowed []string) []string {
	if len(shadowed) == 0 {
		return nil
	}

	warnings := make([]string, 0, len(shadowed))
	for _, pattern := range shadowed {
		warnings = append(warnings, fmt.Sprintf(
			"syncInclude pattern %q is shadowed by a directory-level ignore and will not sync; "+
				"ignore the directory's contents (e.g. \"dir/**\") instead of the directory itself",
			pattern))
	}

	return warnings
}

// defaultSyncRemotePath computes a unique default remote sync directory when the user
// hasn't specified one. The path includes the local daemon identity (per-machine isolation)
// and a short hash of the source directory (per-project isolation) to prevent collisions
// when multiple machines or projects sync to the same remote host.
func defaultSyncRemotePath(homeDir, identity, sourceDir string) string {
	hash := sha256.Sum256([]byte(sourceDir))
	shortHash := hex.EncodeToString(hash[:])[:6]

	return filepath.Join(homeDir, ".graft", "sync", identity, filepath.Base(sourceDir)+"-"+shortHash)
}

// SyncFilesToConnectionProtocol is used for the underlying mutagen sync protocol that bypasses
// the mutagen daemon installation process. We do this bypass because:
// - we were curious how easy it was to do this given mutagen/graft are both written in go
// - it affords us one installation, making updates and maintenance a lot easier
// - allows us to move away from mutagen if needed
//
// The protocol is binary/opaque to us. It's a protobuf based protocol but not gRPC. We could actually
// implement the idea of local/remote endpoints but it's a lot easier to just pass it through.
func (srv *Server) SyncFilesToConnectionProtocol(server graftv1.GraftService_SyncFilesToConnectionProtocolServer) error {
	stream := newMutagenSyncStreamServerWrapper(server)

	if err := remote.ServeEndpoint(logging.NewLoggerOnSlogger(slog.Default()), stream); err != nil {
		return errors.Wrap(err)
	}

	return nil
}

func (srv *Server) DumpLogs(ctx context.Context, req *graftv1.DumpLogsRequest) (*graftv1.DumpLogsResponse, error) {
	conn, err := srv.connMgr.Connection(req.GetConnectionName())
	if err != nil {
		return nil, err
	}

	stdout, stderr, err := conn.DumpLogs(ctx)
	if err != nil {
		return nil, errors.WrapPrefix(err, "error dumping logs")
	}

	return &graftv1.DumpLogsResponse{
		Stdout: stdout,
		Stderr: stderr,
	}, nil
}

func (srv *Server) ForwardSSHAgent(server graftv1.GraftService_ForwardSSHAgentServer) error {
	// Peek at the first message to get the connection name, then forward it.
	// On both roles this message carries no agent-protocol Data (see
	// remoteDaemon.ForwardSSHAgent), so consuming it here doesn't lose any
	// bytes the wrapper below would otherwise need.
	firstMsg, err := server.Recv()
	if err != nil {
		return errors.Wrap(err)
	}

	connName := firstMsg.GetConnectionName()
	if connName == "" {
		return errors.New("ForwardSSHAgent: connection_name is required")
	}

	if srv.role != ServerRoleRemote {
		conn, connErr := srv.connMgr.Connection(connName)
		if connErr != nil {
			return connErr
		}

		return errors.Wrap(conn.lockedDaemon().ForwardSSHAgent(server.Context(), connName))
	}

	agentOverGRPCClient := agent.NewClient(newForwardSSHAgentStreamServerWrapper(server))

	// One stable path per origin connection in a private directory, so a
	// held command that outlives this daemon or this forward gets the agent
	// back when the next forward binds the same path, and no other user can
	// bind or reach it.
	sockDir := filepath.Join(filepath.Dir(srv.sockPath), "agent")
	if mkdirErr := mkdirPrivate(sockDir); mkdirErr != nil {
		return mkdirErr
	}

	connNameHash := sha256.Sum256([]byte(connName))
	sockPath := filepath.Join(sockDir, hex.EncodeToString(connNameHash[:8])+".sock")

	slog.DebugContext(server.Context(), "local ssh agent uds sock", "path", sockPath, "connection", connName)

	// Sockets are keyed per origin connection name so connections sharing
	// this remote daemon (same host+identity) can have independent
	// forwarding settings; see StartCommand.origin_connection_name and
	// runLocalCommand's matching lookup. The local daemon dedupes concurrent
	// forward requests per (daemon, connection) pair (see
	// remoteDaemon.tryBeginAgentForward), so an existing entry here means
	// the previous stream's cleanup never ran (its server-side context
	// outlived the local side). The old forward is then stale by definition:
	// close its listener so its Accept loop unwinds, and adopt the new
	// stream. (Rejecting the new stream instead sent the local side into a
	// hot retry loop - ~146k errors at ~120/min in production.)
	srv.serverMu.Lock()

	if srv.sshAuthSockPaths == nil {
		srv.sshAuthSockPaths = map[string]*sshAgentForward{}
	}

	if old, active := srv.sshAuthSockPaths[connName]; active {
		old.listener.Close()
	}

	// A crashed daemon may have left the socket file behind.
	if removeErr := os.Remove(sockPath); removeErr != nil && !os.IsNotExist(removeErr) {
		srv.serverMu.Unlock()

		return errors.Wrap(removeErr)
	}

	listener, err := listenUnixSocket(sockPath)
	if err != nil {
		srv.serverMu.Unlock()

		return errors.Wrap(err)
	}

	entry := &sshAgentForward{sockPath: sockPath, listener: listener}
	srv.sshAuthSockPaths[connName] = entry
	srv.serverMu.Unlock()

	defer func() {
		// Clean up only our own entry and socket. A newer forward may have
		// replaced it, at the same path, while this handler was parked in
		// Accept.
		srv.serverMu.Lock()
		defer srv.serverMu.Unlock()

		if srv.sshAuthSockPaths[connName] == entry {
			delete(srv.sshAuthSockPaths, connName)
			os.Remove(sockPath)
		}
	}()

	// listener.Accept() only unblocks on a new connection or a closed
	// listener; it has no idea about the gRPC stream's lifetime. Without
	// this, canceling the stream (e.g. stopAgentForward, reconnect, or
	// daemon Close) would leave this handler goroutine parked in Accept
	// forever, so the deferred map cleanup above would never run and this
	// connection's forward would be stuck "already active" until the remote
	// process is killed.
	watchCtx, cancelWatch := context.WithCancel(context.Background())
	defer cancelWatch()

	go func() {
		select {
		case <-server.Context().Done():
			listener.Close()
		case <-watchCtx.Done():
		}
	}()

	for {
		nextConn, err := listener.Accept()
		if err != nil {
			if server.Context().Err() != nil {
				return nil
			}

			return errors.Wrap(err)
		}

		go func() {
			defer func() {
				nextConn.Close()
				slog.Debug("done serving ssh agent connection")
			}()

			slog.Debug("serving ssh agent connection")

			if err := agent.ServeAgent(agentOverGRPCClient, nextConn); err != nil {
				slog.Error("error serving ssh agent", "error", err)
			}
		}()
	}
}
