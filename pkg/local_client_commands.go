package graft

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"os/signal"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/fatih/color"
	"golang.org/x/term"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// Shutdown tells the daemon to shutdown.
func (client *LocalClient) Shutdown(ctx context.Context) error {
	// the daemon can be gone before its answer is sent
	_, err := client.GraftServiceClient.Shutdown(ctx, &graftv1.ShutdownRequest{})
	if err != nil && grpcstatus.Code(err) != grpccodes.Unavailable {
		return client.handleError(err)
	}

	return nil
}

// daemonRestartTimeout is how long a daemon gets to end its connections and to start again.
const daemonRestartTimeout = 30 * time.Second

// Restart tells the daemon to restart and waits until the new one answers. An error is returned if it does not in time.
func (client *LocalClient) Restart(ctx context.Context) error {
	sockPath, err := DaemonSocketPathForCurrentHost(ServerRoleLocal)
	if err != nil {
		return err
	}

	asked := time.Now()

	// as in Shutdown, and the wait below shows if it restarted
	_, err = client.GraftServiceClient.Restart(ctx, &graftv1.RestartRequest{})
	if err != nil && grpcstatus.Code(err) != grpccodes.Unavailable {
		return client.handleError(err)
	}

	ctx, cancel := context.WithTimeout(ctx, daemonRestartTimeout)
	defer cancel()

	if err := waitForDaemonSince(ctx, sockPath, asked); err != nil {
		logsPath, _ := DaemonLogsPathForCurrentHost(ServerRoleLocal) //nolint:errcheck // only for the message

		return client.handleErrorMiddleware(errors.WrapPrefix(err,
			"the daemon has not come back after the restart, see "+path.Join(logsPath, "error.log")))
	}

	return nil
}

func (client *LocalClient) sessionPID() (uint64, bool) {
	sessStr, ok := os.LookupEnv("GRAFT_SESSION")
	if !ok {
		return 0, false
	}

	sessPID, err := strconv.ParseUint(sessStr, 10, 64)
	if err != nil {
		fmt.Fprintf(client.errWriter, "malformed GRAFT_SESSION='%s'\n", sessStr)
	}

	return sessPID, true
}

// GetStatus returns the formatted status string for each connection.
func (client *LocalClient) GetStatus(ctx context.Context) (string, error) {
	req := &graftv1.ListConnectionsRequest{}

	sessPID, sessPIDOk := client.sessionPID()
	if sessPIDOk {
		req.Pid = sessPID
	}

	resp, err := client.ListConnections(ctx, req)
	if err != nil {
		return "", client.handleError(err)
	}

	var buf strings.Builder

	if len(resp.GetConnections()) == 0 {
		buf.WriteString("No connections 😎\n")

		return buf.String(), nil
	}

	buf.WriteString("Connections:\n")

	connNames := make([]string, 0, len(resp.GetConnections()))
	for name := range resp.GetConnections() {
		connNames = append(connNames, name)
	}

	sortConnectionNames(connNames, resp.GetConnections())

	forwardings := client.sessionForwardings(ctx)

	for _, name := range connNames {
		status := resp.GetConnections()[name]
		fmt.Fprintf(&buf, "%s (%s)", name, status.GetSafeDestination())

		if reason := status.GetStateReason(); reason != "" {
			fmt.Fprintf(&buf, " (%s: %s)", connectionStateDisplayString(status.GetState()), reason)
		} else {
			fmt.Fprintf(&buf, " (%s)", connectionStateDisplayString(status.GetState()))
		}

		if status.GetCurrent() {
			buf.WriteString(" [current]")
		}

		hasSyncs := len(status.GetSyncStatuses()) != 0
		hasPorts := len(status.GetPortForwardStatuses()) != 0

		commandLines := formatForwardedCommands(forwardings[name], status.GetState())

		if hasSyncs || hasPorts || commandLines != "" {
			buf.WriteString(":")
		}

		buf.WriteString(commandLines)

		for _, syncStatus := range status.GetSyncStatuses() {
			if syncStatus.GetGitReplica() {
				fmt.Fprintf(&buf, "\n  Replicating %s -> %s (read-only git)",
					syncStatus.GetFromLocal(), PrintableLine(syncStatus.GetToRemote()))
			} else {
				fmt.Fprintf(&buf, "\n  Synchronizing %s -> %s", syncStatus.GetFromLocal(), PrintableLine(syncStatus.GetToRemote()))

				if includes := syncStatus.GetSyncInclude(); len(includes) != 0 {
					fmt.Fprintf(&buf, " (including: %s)", strings.Join(includes, ", "))
				}
			}

			indented := strings.ReplaceAll(formatSyncStatusDescription(syncStatus), "\n", "\n    ")
			fmt.Fprintf(&buf, "\n    %s", indented)
		}

		for _, pf := range status.GetPortForwardStatuses() {
			if pf.GetConflict() {
				fmt.Fprintf(&buf, "\n  %s %s %d: %s",
					color.RedString("CONFLICT"),
					pf.GetProtocol(),
					pf.GetRemotePort(),
					pf.GetConflictReason())
			} else {
				fmt.Fprintf(&buf, "\n  Forwarding %s localhost:%d -> remote:%d",
					pf.GetProtocol(),
					pf.GetLocalPort(),
					pf.GetRemotePort())
			}
		}

		buf.WriteString("\n")
	}

	return buf.String(), nil
}

// PrintStatus prints the status of each connection.
func (client *LocalClient) PrintStatus(ctx context.Context) error {
	s, err := client.GetStatus(ctx)
	if err != nil {
		return err
	}

	fmt.Fprint(client.outWriter, s)

	return nil
}

// GetStatusJSON returns the status of each connection as a JSON string.
func (client *LocalClient) GetStatusJSON(ctx context.Context) (string, error) {
	req := &graftv1.ListConnectionsRequest{}

	sessPID, sessPIDOk := client.sessionPID()
	if sessPIDOk {
		req.Pid = sessPID
	}

	resp, err := client.ListConnections(ctx, req)
	if err != nil {
		return "", client.handleError(err)
	}

	marshaler := protojson.MarshalOptions{
		UseProtoNames: true,
	}

	data, err := marshaler.Marshal(resp)
	if err != nil {
		return "", errors.WrapPrefix(err, "marshaling status to JSON")
	}

	return string(data) + "\n", nil
}

// PrintStatusJSON prints the status of each connection as JSON to stdout.
func (client *LocalClient) PrintStatusJSON(ctx context.Context) error {
	s, err := client.GetStatusJSON(ctx)
	if err != nil {
		return err
	}

	fmt.Fprint(client.outWriter, s)

	return nil
}

// PrintDaemonLogs prints recent daemon logs with colored rendering.
func (client *LocalClient) PrintDaemonLogs(ctx context.Context) error {
	resp, err := client.Status(ctx, &graftv1.StatusRequest{})
	if err != nil {
		return client.handleError(err)
	}

	logs := resp.GetRecentLogs()
	if len(logs) == 0 {
		fmt.Fprintln(client.outWriter, "No recent logs")

		return nil
	}

	for _, logLine := range logs {
		client.printLogLine(logLine)
	}

	return nil
}

var ansiStyle = regexp.MustCompile(`\x1b\[\d+m`)

// printLogLine prints a line of the daemon's log, with colors only where all other output has them.
func (client *LocalClient) printLogLine(line string) {
	var rendered strings.Builder

	RenderJSONLogLine(&rendered, line)

	text := rendered.String()
	if color.NoColor {
		text = ansiStyle.ReplaceAllString(text, "")
	}

	fmt.Fprint(client.outWriter, text)
}

// PrintDaemonStatus prints daemon health, version, and recent logs with colored rendering.
func (client *LocalClient) PrintDaemonStatus(ctx context.Context, connectionName string) error {
	req := &graftv1.StatusRequest{}
	if connectionName != "" {
		req.ConnectionName = new(connectionName)
	}

	resp, err := client.Status(ctx, req)
	if err != nil {
		return client.handleError(err)
	}

	w := client.outWriter

	healthy := color.GreenString("healthy")
	if !resp.GetHealthy() {
		healthy = color.RedString("unhealthy")
	}

	fmt.Fprintf(w, "Daemon:  %s\n", color.GreenString("running"))
	fmt.Fprintf(w, "Version: %s\n", PrintableLine(versionString(resp.GetVersionInfo())))
	fmt.Fprintf(w, "Health:  %s\n", healthy)
	fmt.Fprintf(w, "Uptime:  %s\n", resp.GetUptime().AsDuration().String())

	if logs := resp.GetRecentLogs(); len(logs) > 0 {
		fmt.Fprintln(w, "\nRecent logs:")

		for _, logLine := range logs {
			fmt.Fprint(w, "  ")
			client.printLogLine(logLine)
		}
	}

	return nil
}

// Watch polls getFn every second, overwriting any printed output until the context is cancelled.
func (client *LocalClient) Watch(ctx context.Context, getFn func(context.Context) (string, error)) error {
	fw := newFlushingWriter(client.outWriter)

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		s, err := getFn(ctx)
		if err != nil {
			if errors.Is(context.Cause(ctx), context.Canceled) {
				return nil
			}

			return err
		}

		fw.Flush()
		fw.Write(s)

		select {
		case <-ticker.C:
		case <-ctx.Done():
			return nil
		}
	}
}

// RemoveConnection removes and potenitally tears down the daemon bound to the given connection name.
func (client *LocalClient) RemoveConnection(ctx context.Context, name string) error {
	if _, err := client.GraftServiceClient.RemoveConnection(ctx, &graftv1.RemoveConnectionRequest{
		Name: name,
	}); err != nil {
		return client.handleError(err)
	}

	return nil
}

// PrintShimmedCommands prints a lis tof this session's commands being shimmed and where to.
func (client *LocalClient) PrintShimmedCommands(ctx context.Context) error {
	resp, err := client.SessionShimmedCommands(ctx, &graftv1.SessionShimmedCommandsRequest{
		Pid: client.ppid,
		Cwd: client.cwd,
	})
	if err != nil {
		return client.handleError(err)
	}

	for _, dest := range slices.Sorted(maps.Keys(resp.GetDestinationCommands())) {
		fmt.Fprintf(client.outWriter, "%s\n", dest)

		for _, cmd := range resp.GetDestinationCommands()[dest].GetCommands() {
			fmt.Fprintf(client.outWriter, "\t%s (%s) [active=%t]\n", cmd.GetLocal(), cmd.GetRemote(), cmd.GetActive())
		}
	}

	return nil
}

// Ping records RTT times to the local daemon this client is connected to.
func (client *LocalClient) Ping(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		beforePing := time.Now()

		pingResp, err := client.GraftServiceClient.Ping(ctx, &graftv1.PingRequest{
			LocalTimeUnixNanos: beforePing.UnixNano(),
		})
		if err != nil {
			if errors.Is(context.Cause(ctx), context.Canceled) {
				return nil
			}

			return client.handleError(err)
		}

		afterPing := time.Now()
		fmt.Fprintf(client.outWriter,
			"%s=%s rtt=%s \n",
			color.GreenString("remote->local"),
			afterPing.Sub(time.Unix(0, pingResp.GetLocalTimeUnixNanos())).String(),
			afterPing.Sub(beforePing).String())

		select {
		case <-ticker.C:
			if context.Cause(ctx) != nil {
				return nil
			}
		case <-ctx.Done():
			return nil
		}
	}
}

// ConnectParams bundles all parameters for establishing a connection.
type ConnectParams struct {
	Name       string
	LocalRoot  string
	RemoteRoot string

	// SSH-specific fields.
	Destination string
	Username    string

	// Docker-specific fields.
	ImageTag string
	OSName   string

	// Post-init options.
	ForwardCommands []string
	ForwardPrefix   bool
	// ForwardEverywhere makes prefixed commands exist in every shell. A graft.yaml cannot ask for that.
	ForwardEverywhere bool
	ForwardAgent      bool     // keep the local SSH agent forwarded to this connection
	PortForwards      []string // explicit port forward specs (e.g. "8080", "3000:8080/tcp")
	WithSync          bool

	// SyncSource/SyncDest override LocalRoot/RemoteRoot for sync when set.
	SyncSource string
	SyncDest   string

	// SyncGit additionally replicates the sync source's .git directory
	// one-way so the remote has a read-only git view.
	SyncGit bool

	// SyncInclude are gitignore-style patterns for content that must sync even
	// though .gitignore excludes it (e.g. generated protobufs).
	SyncInclude []string

	// SyncDefaultFileMode/SyncDefaultDirectoryMode are octal permission mode
	// strings (e.g. "644") applied to content the sync writes on the remote.
	// Empty means graft's defaults.
	SyncDefaultFileMode      string
	SyncDefaultDirectoryMode string

	// Background excludes this connection from CWD-based auto-selection.
	Background bool
}

// syncSource returns the local directory that connecting synchronizes, if WithSync is set.
func (params ConnectParams) syncSource() string {
	return cmp.Or(params.SyncSource, params.LocalRoot)
}

// InitializeRemoteConnection sets up an SSH based connection.
func (client *LocalClient) InitializeRemoteConnection(ctx context.Context, params ConnectParams) error {
	if params.LocalRoot != "" {
		info, err := os.Stat(params.LocalRoot)
		if err != nil {
			return errors.Wrap(err)
		}

		if !info.IsDir() {
			return errors.Errorf("'%s' is not a directory", params.LocalRoot)
		}
	}

	fmt.Fprintf(client.outWriter, "initializing %s\n", params.Destination)

	resp, err := client.initializeSSHAskingAboutHostKey(ctx, &graftv1.InitializeSSHConnectionRequest{
		Name:          params.Name,
		Destination:   params.Destination,
		UserName:      params.Username,
		Pid:           client.ppid,
		LocalRoot:     params.LocalRoot,
		RemoteRoot:    params.RemoteRoot,
		Background:    params.Background,
		WillSync:      params.WithSync,
		SyncSourceDir: params.syncSource(),
	})
	if err != nil {
		return client.handleError(err)
	}

	if note := resp.GetNote(); note != "" {
		fmt.Fprintf(client.errWriter, "note: %s\n", Printable(note))
	}

	return client.postInitConnection(ctx, resp.GetName(), params)
}

// initializeSSHAskingAboutHostKey initializes an SSH connection. If the server's host key is unknown and
// there is a terminal, it asks the user, saves an approved key and tries again. The second attempt only
// trusts the key that was saved.
func (client *LocalClient) initializeSSHAskingAboutHostKey(
	ctx context.Context, req *graftv1.InitializeSSHConnectionRequest,
) (*graftv1.InitializeSSHConnectionResponse, error) {
	resp, err := client.InitializeSSHConnection(ctx, req)

	unknown := unknownHostKeyFromError(err)
	if unknown == nil || !term.IsTerminal(int(os.Stdin.Fd())) {
		return resp, errors.Wrap(err)
	}

	stdin := bufio.NewReader(os.Stdin)

	if approveErr := unknown.approve(func(question string) (string, error) {
		fmt.Fprint(client.errWriter, question)

		return readLine(ctx, stdin)
	}); approveErr != nil {
		return nil, approveErr
	}

	resp, err = client.InitializeSSHConnection(ctx, req)

	return resp, errors.Wrap(err)
}

// readLine reads a line, or returns the context's error if ctx ends first.
func readLine(ctx context.Context, reader *bufio.Reader) (string, error) {
	type result struct {
		line string
		err  error
	}

	results := make(chan result, 1)

	go func() {
		line, err := reader.ReadString('\n')
		results <- result{line, err}
	}()

	select {
	case <-ctx.Done():
		return "", errors.Wrap(context.Cause(ctx))
	case read := <-results:
		return read.line, errors.Wrap(read.err)
	}
}

// InitializeDockerConnection sets up a docker based connection by creating a new container.
func (client *LocalClient) InitializeDockerConnection(ctx context.Context, params ConnectParams) error {
	initName := ResolveConnectionName(params.Name, params.OSName)

	fmt.Fprintf(client.outWriter, "initializing %s\n", initName)

	resp, err := client.InitializeContainerConnection(ctx, &graftv1.InitializeContainerConnectionRequest{
		Name:            initName,
		ImageTag:        params.ImageTag,
		OperatingSystem: params.OSName,
		LocalRoot:       params.LocalRoot,
		RemoteRoot:      params.RemoteRoot,
		Background:      params.Background,
		WillSync:        params.WithSync,
		SyncSourceDir:   params.syncSource(),
	})
	if err != nil {
		return client.handleError(err)
	}

	return client.postInitConnection(ctx, resp.GetName(), params)
}

// postInitConnection sets up what the user wants with a new connection. It goes on after an error and returns all of them, and
// says only once, at the end, that the daemon could not save the connection and its settings.
func (client *LocalClient) postInitConnection(
	ctx context.Context,
	resolvedConnectionName string,
	params ConnectParams,
) error {
	var failed []error

	// did returns whether a step worked, also if it is not saved.
	did := func(err error) bool {
		if err == nil || strings.Contains(err.Error(), configUnsavedMessage) {
			return true
		}

		failed = append(failed, err)

		return false
	}

	forwards := len(params.ForwardCommands) > 0 && did(client.ForwardCommands(ctx, params.ForwardCommands, resolvedConnectionName,
		params.ForwardPrefix, params.ForwardEverywhere))

	if len(params.PortForwards) > 0 {
		did(client.AddPortForwards(ctx, params.PortForwards, resolvedConnectionName))
	}

	if params.ForwardAgent {
		if err := client.SetForwardAgent(ctx, true, resolvedConnectionName); errors.Is(err, errNoAgentToForward) {
			fmt.Fprintf(client.errWriter, "note: %s\n", err)
		} else {
			did(err)
		}
	}

	synced := false

	if params.WithSync {
		syncDest := params.RemoteRoot

		if params.SyncDest != "" {
			syncDest = params.SyncDest
		}

		syncParams := SyncParams{
			SourceDir:            params.syncSource(),
			DestDir:              syncDest,
			ToConnectionName:     resolvedConnectionName,
			SyncGit:              params.SyncGit,
			SyncInclude:          params.SyncInclude,
			DefaultFileMode:      params.SyncDefaultFileMode,
			DefaultDirectoryMode: params.SyncDefaultDirectoryMode,
		}
		synced = did(client.Sync(ctx, syncParams))
	}

	client.printConnectSummary(resolvedConnectionName, params.LocalRoot, params.RemoteRoot, synced)

	if forwards {
		names := make([]string, 0, len(params.ForwardCommands))
		for _, command := range params.ForwardCommands {
			names = append(names, ForwardCommandIntent{Name: command, Prefix: params.ForwardPrefix}.LocalName(resolvedConnectionName))
		}

		fmt.Fprintf(client.outWriter, "  forwards:     %s\n", PrintableLine(strings.Join(names, ", ")))
	}

	// A change without content saves what is not saved yet, or says why the daemon can not.
	failed = append(failed, client.ForwardCommands(ctx, nil, resolvedConnectionName, false, false))

	if err := errors.Join(failed...); err != nil {
		return errors.New(err.Error())
	}

	return nil
}

func (client *LocalClient) printConnectSummary(name, localRoot, remoteRoot string, synced bool) {
	fmt.Fprintf(client.outWriter, "connected to %s\n", name)

	if localRoot != "" {
		fmt.Fprintf(client.outWriter, "  local root:   %s\n", localRoot)

		if remoteRoot != "" {
			fmt.Fprintf(client.outWriter, "  remote root:  %s\n", remoteRoot)
		}

		if synced {
			fmt.Fprintf(client.outWriter, "  sync:         enabled\n")
		}
	} else {
		fmt.Fprintf(client.outWriter, "\n")
		fmt.Fprintf(client.outWriter, "  Run commands:    graft run --to %s <command>\n", name)
		fmt.Fprintf(client.outWriter, "  Open a shell:    graft shell --to %s\n", name)
		fmt.Fprintf(client.outWriter, "  Set local root:  graft connection set-root %s <local_dir> [remote_dir]\n", name)
	}
}

// SyncParams bundles the parameters for setting up a file synchronization.
type SyncParams struct {
	SourceDir        string
	DestDir          string
	ToConnectionName string
	// SyncGit additionally replicates the source's .git directory one-way so
	// the remote has a read-only git view.
	SyncGit bool
	// SyncInclude are gitignore-style patterns for content that must sync even
	// though .gitignore excludes it (e.g. generated protobufs).
	SyncInclude []string
	// DefaultFileMode/DefaultDirectoryMode are octal permission mode strings
	// (e.g. "644") applied to content the sync writes on the remote. Empty
	// means graft's defaults, or the sync's already-configured modes when it
	// exists.
	DefaultFileMode      string
	DefaultDirectoryMode string
	// DiscardHistory makes the sync forget what both sides had in common, so
	// that each gets the files that only the other has.
	DiscardHistory bool
	ResetIgnores   bool // drops the old rules that .gitignore does not have any more
}

// Sync sets up bidi file sync between the source directory and a connection.
func (client *LocalClient) Sync(ctx context.Context, params SyncParams) error {
	params.SourceDir = resolveSyncSourceDir(client.cwd, params.SourceDir)

	resp, err := client.SyncFilesToConnection(ctx, &graftv1.SyncFilesToConnectionRequest{
		SourceDir:            params.SourceDir,
		DestDir:              params.DestDir,
		ToConnectionName:     params.ToConnectionName,
		SyncGit:              params.SyncGit,
		SyncInclude:          params.SyncInclude,
		DefaultFileMode:      params.DefaultFileMode,
		DefaultDirectoryMode: params.DefaultDirectoryMode,
		DiscardHistory:       params.DiscardHistory,
		ResetIgnores:         params.ResetIgnores,
	})
	if err != nil {
		return client.handleError(err)
	}

	if params.DiscardHistory && !resp.GetHistoryDiscarded() {
		return client.handleError(errors.New(
			"the history was not discarded, because the local daemon needs an update for this; run 'graft daemon restart'"))
	}

	for _, warning := range resp.GetWarnings() {
		fmt.Fprintf(client.errWriter, "warning: %s\n", warning)
	}

	return nil
}

// SetConnectionRoots updates the local and/or remote root directories for a connection.
func (client *LocalClient) SetConnectionRoots(ctx context.Context, connName, localRoot, remoteRoot string) error {
	if _, err := client.UpdateConnectionRoots(ctx, &graftv1.UpdateConnectionRootsRequest{
		ConnectionName: connName,
		LocalRoot:      localRoot,
		RemoteRoot:     remoteRoot,
	}); err != nil {
		return client.handleError(err)
	}

	fmt.Fprintf(client.outWriter, "updated %s\n", connName)
	fmt.Fprintf(client.outWriter, "  local root:   %s\n", localRoot)

	if remoteRoot != "" {
		fmt.Fprintf(client.outWriter, "  remote root:  %s\n", remoteRoot)
	}

	return nil
}

func (client *LocalClient) PrintConnectionAvailableCommands(ctx context.Context, connName string) error {
	resp, err := client.GetConnectionAvailableCommands(ctx,
		&graftv1.GetConnectionAvailableCommandsRequest{
			Pid:            client.ppid,
			Cwd:            client.cwd,
			ConnectionName: connName,
		})
	if err != nil {
		return client.handleError(err)
	}

	for _, cmd := range resp.GetCommands() {
		fmt.Fprintln(client.outWriter, PrintableLine(cmd))
	}

	return nil
}

// UpdateSessionCWD tells the daemon the current working directory of the session identified by pid.
func (client *LocalClient) UpdateSessionCWD(ctx context.Context, pid uint64, cwd string) error {
	if _, err := client.SessionReportCWD(ctx, &graftv1.SessionReportCWDRequest{
		Pid: pid,
		Cwd: cwd,
	}); err != nil {
		return client.handleError(err)
	}

	return nil
}

// RunCommandOptions are used to run any kind of command:
// - Shell (inferred/explicit)
// - Command (inferred/explicit).
type RunCommandOptions struct {
	CallerPID      uint64 // used to identify current session
	ConnectionName string // used to explicitly set desired connection name
	CWD            string // used to implicitly set desired connection name

	Command   string
	Arguments []string

	MakeShell bool // spawn a shell; ignore command

	ExactCommand bool   // Is this exact command to send to the inferred connection without prefix/forward matching?
	WithSudo     bool   // Run as sudo (root)
	Detach       bool   // Start the command kept-alive and return once started, printing its command ID
	ForcePty     bool   // Allocate a pty for a detached command (for later interactive attach)
	Name         string // Identifies a detached command like its ID does
}

// RunCommand runs an explicitly provided command (e.g. graft cmd blah).
func (client *LocalClient) RunCommand(
	ctx context.Context,
	command string,
	arguments []string,
	connectionName string,
) (int, error) {
	return client.runCommand(ctx, RunCommandOptions{
		ConnectionName: connectionName,
		CallerPID:      client.ppid,
		CWD:            client.cwd,
		Command:        command,
		Arguments:      quoteEmptyArguments(arguments),
		ExactCommand:   true,
	})
}

// quoteEmptyArguments returns the arguments with quotes for the empty ones, which the remote shell would not see otherwise.
func quoteEmptyArguments(arguments []string) []string {
	quoted := slices.Clone(arguments)

	for i, argument := range quoted {
		if argument == "" {
			quoted[i] = `""`
		}
	}

	return quoted
}

// RunCommandMultiTarget runs a command on all connections whose names match the given glob pattern.
// Each line of output is prefixed with [connection-name]. Stdin is broadcast to all.
// Returns the highest exit code across all connections.
func (client *LocalClient) RunCommandMultiTarget(
	ctx context.Context,
	command string,
	arguments []string,
	pattern string,
) (int, error) {
	resp, err := client.ListConnections(ctx, &graftv1.ListConnectionsRequest{})
	if err != nil {
		return 0, client.handleError(err)
	}

	var names []string

	for name := range resp.GetConnections() {
		matched, err := path.Match(pattern, name)
		if err != nil {
			return 0, errors.Errorf("invalid match pattern %q: %w", pattern, err)
		}

		if matched {
			names = append(names, name)
		}
	}

	slices.Sort(names)

	arguments = quoteEmptyArguments(arguments)

	if err := checkUTF8(append([]string{client.cwd, command}, arguments...)...); err != nil {
		return 0, err
	}

	if len(names) == 0 {
		return 0, errors.Errorf("no connections matched pattern %q", pattern)
	}

	var (
		writeMu      sync.Mutex
		mu           sync.Mutex
		maxExit      int
		wg           sync.WaitGroup
		stdinWriters = make([]*io.PipeWriter, 0, len(names))
	)

	for _, name := range names {
		pr, pw := io.Pipe()
		stdinWriters = append(stdinWriters, pw)
		variables := client.variablesForCommand(ctx, RunCommandOptions{ConnectionName: name})

		wg.Add(1)

		go func(connName string, stdin *io.PipeReader) {
			defer wg.Done()
			defer stdin.Close()

			code, err := client.runCommandOnTarget(ctx, connName, command, arguments, variables, stdin, &writeMu)
			if err != nil {
				writeMu.Lock()
				fmt.Fprintf(client.errWriter, "[%s] error: %s\n", connName, Printable(err.Error()))
				writeMu.Unlock()

				code = 1
			}

			mu.Lock()

			if code > maxExit {
				maxExit = code
			}

			mu.Unlock()
		}(name, pr)
	}

	go copyToAll(client.stdin, stdinWriters)

	wg.Wait()

	return maxExit, nil
}

// copyToAll copies from a reader to every pipe until its read side is closed, and closes the pipes at the end.
func copyToAll(from io.Reader, to []*io.PipeWriter) {
	defer func() {
		for _, pipe := range to {
			pipe.Close()
		}
	}()

	var buf [32 << 10]byte

	for len(to) > 0 {
		n, err := from.Read(buf[:])
		if n > 0 {
			to = slices.DeleteFunc(to, func(pipe *io.PipeWriter) bool {
				_, writeErr := pipe.Write(buf[:n])

				return writeErr != nil
			})
		}

		if err != nil {
			return
		}
	}
}

func (client *LocalClient) runCommandOnTarget(
	ctx context.Context,
	connectionName, command string,
	arguments, variables []string,
	stdin io.Reader,
	writeMu *sync.Mutex,
) (int, error) {
	runClient, err := client.GraftServiceClient.RunCommand(ctx)
	if err != nil {
		return 0, client.handleError(err)
	}

	err = runClient.Send(&graftv1.RunCommandRequest{
		Data: &graftv1.RunCommandRequest_Start{
			Start: &graftv1.StartCommand{
				ConnectionName: connectionName,
				Cwd:            client.cwd,
				Command:        command,
				Arguments:      arguments,
				ExtraEnv:       variables,
				ExactCommand:   true,
				Sudo:           os.Geteuid() == 0,
				RedirectStdout: true,
				RedirectStderr: true,
			},
		},
	})
	if err != nil {
		return 0, errors.Wrap(err)
	}

	resp, err := runClient.Recv()
	if err != nil {
		return 0, errors.Wrap(err)
	}

	started, ok := resp.GetData().(*graftv1.RunCommandResponse_Started)
	if !ok {
		return 0, errors.New("expected CommandStarted response from server")
	}

	runningCmd := NewRemoteRunningCommand(runClient, started.Started.GetAcceptsStdinEof())

	prefix := []byte("[" + connectionName + "] ")
	outW := &prefixWriter{prefix: prefix, w: client.outWriter, mu: writeMu}
	errW := &prefixWriter{prefix: prefix, w: client.errWriter, mu: writeMu}

	go func() {
		defer runningCmd.Stdin().Close()

		if _, err := io.Copy(runningCmd.Stdin(), stdin); err != nil && !errors.Is(err, io.ErrClosedPipe) {
			slog.ErrorContext(ctx, "error copying stdin", "connection", connectionName, "error", err)
		}
	}()

	var outputWg sync.WaitGroup

	outputWg.Go(func() {
		defer outW.finish()

		if _, err := io.Copy(outW, runningCmd.Stdout()); err != nil {
			slog.ErrorContext(ctx, "error copying stdout", "connection", connectionName, "error", err)
		}
	})

	outputWg.Go(func() {
		defer errW.finish()

		if _, err := io.Copy(errW, runningCmd.Stderr()); err != nil {
			slog.ErrorContext(ctx, "error copying stderr", "connection", connectionName, "error", err)
		}
	})

	waitStatus, waitErr := runningCmd.Wait()
	runningCmd.Stdin().Close()
	outputWg.Wait()

	if waitErr != nil {
		return -1, errors.Wrap(waitErr)
	}

	return waitStatus, nil
}

// maxHeldLine is how much of a line without an end a prefixWriter holds back.
const maxHeldLine = 64 << 10

// A prefixWriter puts a prefix before each line. It writes only whole lines, so that those of several writers do not mix.
type prefixWriter struct {
	prefix []byte
	w      io.Writer
	mu     *sync.Mutex // guards w
	held   []byte      // the start of a line that has not ended
}

func (pw *prefixWriter) Write(p []byte) (int, error) {
	pw.held = append(pw.held, p...)

	end := bytes.LastIndexByte(pw.held, '\n') + 1
	if err := pw.writeLines(pw.held[:end]); err != nil {
		return 0, err
	}

	pw.held = append(pw.held[:0], pw.held[end:]...)
	if len(pw.held) > maxHeldLine {
		pw.finish()
	}

	return len(p), nil
}

// finish writes what is held back as a line.
func (pw *prefixWriter) finish() {
	if len(pw.held) > 0 {
		errors.Unchecked(pw.writeLines(append(pw.held, '\n')))

		pw.held = nil
	}
}

func (pw *prefixWriter) writeLines(lines []byte) error {
	var prefixed []byte
	for line := range bytes.Lines(lines) {
		prefixed = append(append(prefixed, pw.prefix...), line...)
	}

	pw.mu.Lock()
	defer pw.mu.Unlock()

	_, err := pw.w.Write(prefixed)

	return errors.Wrap(err)
}

// RunCommandDetached starts a command that keeps running with no client
// attached and prints its command ID for later `graft attach`/`graft kill`.
func (client *LocalClient) RunCommandDetached(
	ctx context.Context,
	command string,
	arguments []string,
	connectionName string,
	forcePty bool,
	name string,
) error {
	_, err := client.runCommand(ctx, RunCommandOptions{
		ConnectionName: connectionName,
		CallerPID:      client.ppid,
		CWD:            client.cwd,
		Command:        command,
		Arguments:      quoteEmptyArguments(arguments),
		ExactCommand:   true,
		Detach:         true,
		ForcePty:       forcePty,
		Name:           name,
	})

	return err
}

// RunShimmedCommand runs a command caught by the shimming shell interface, quoting arguments so that the
// command receives them unchanged when the remote shell is bash or zsh.
func (client *LocalClient) RunShimmedCommand(
	ctx context.Context,
	command string,
	arguments []string,
	pid uint64,
	cwd string,
	withSudo bool,
) (int, error) {
	return client.runCommand(ctx, RunCommandOptions{
		CallerPID: pid,
		CWD:       cwd,
		Command:   command,
		Arguments: quoteArgumentsForRemoteShell(arguments),
		WithSudo:  withSudo,
	})
}

// RemoteShell spawns an interactive shell on a connection.
func (client *LocalClient) RemoteShell(
	ctx context.Context,
	connectionName string,
) (int, error) {
	callerPID := client.ppid
	if sessPID, ok := client.sessionPID(); ok {
		callerPID = sessPID
	}

	return client.runCommand(ctx, RunCommandOptions{
		CallerPID:      callerPID,
		CWD:            client.cwd,
		MakeShell:      true,
		ConnectionName: connectionName,
	})
}

// RunCommandGRPCClientHandler processes a running command on the client side of a RunCommand. That means
// the [RunningCommand] is coming from a remote daemon.
type RunCommandGRPCClientHandler struct {
	stdin         io.Reader
	stdout        io.Writer
	stderr        io.Writer
	runningCmd    RunningCommand
	outputWriters sync.WaitGroup
	// signalCommand sends the named signal to the command.
	signalCommand func(ctx context.Context, name string) error
	// detachKey makes the detach key (see [DetachKeyHelp]) in stdin end the attachment, as
	// closing the terminal does. Set only when stdin is a terminal in raw mode.
	detachKey bool
}

func (h *RunCommandGRPCClientHandler) Handle(ctx context.Context) (int, error) {
	sigWinChChan := make(chan os.Signal, 1)
	// Stop must precede close: a SIGWINCH delivered after close would panic
	// the signal dispatcher with a send on a closed channel.
	defer close(sigWinChChan)
	defer signal.Stop(sigWinChChan)

	signal.Notify(sigWinChChan, syscall.SIGWINCH)

	go func() {
		for range sigWinChChan {
			width, height, err := term.GetSize(int(os.Stdin.Fd()))
			if err != nil {
				return
			}

			if err := h.runningCmd.NotifyWindowChange(height, width); err != nil {
				return
			}
		}
	}()

	sigWinChChan <- syscall.SIGWINCH

	// Forward signals to the remote command instead of dying with a
	// half-finished stream: signaling an attached graft process should signal
	// the command, like a local foreground process. SIGTERM is forwarded but
	// also ends this handler so the CLI itself remains killable; SIGHUP (the
	// terminal went away) detaches without forwarding - hanging up a kept
	// command would defeat its persistence.
	terminated := make(chan int, 1)

	sigForwardChan := make(chan os.Signal, 4)
	defer close(sigForwardChan)
	defer signal.Stop(sigForwardChan)

	signal.Notify(sigForwardChan,
		syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP,
		syscall.SIGQUIT, syscall.SIGUSR1, syscall.SIGUSR2)

	// The CLI ends ctx on the first SIGINT or SIGTERM, which can come before the command has started.
	if ctx.Err() != nil && len(sigForwardChan) == 0 {
		sigForwardChan <- interruptSignal(ctx)
	}

	go forwardSignalsToCommand(ctx, h.signalCommand, sigForwardChan, terminated)

	stdin := h.stdin

	var detached <-chan struct{}

	if h.detachKey {
		detachReader := newDetachKeyReader(h.stdin)
		stdin, detached = detachReader, detachReader.detached
	}

	go func() {
		defer h.runningCmd.Stdin().Close()

		if _, err := io.Copy(h.runningCmd.Stdin(), stdin); err != nil && !errors.Is(err, io.ErrClosedPipe) {
			slog.ErrorContext(ctx, "error copying stdin", "error", err)
		}
	}()

	h.outputWriters.Go(func() {
		if _, err := io.Copy(h.stdout, h.runningCmd.Stdout()); err != nil {
			slog.ErrorContext(ctx, "error copying stdout", "error", err)
		}
	})
	h.outputWriters.Go(func() {
		if _, err := io.Copy(h.stderr, h.runningCmd.Stderr()); err != nil {
			slog.ErrorContext(ctx, "error copying stderr", "error", err)
		}
	})

	type waitResult struct {
		status int
		err    error
	}

	waitCh := make(chan waitResult, 1)

	go func() {
		status, waitErr := h.runningCmd.Wait()
		waitCh <- waitResult{status, waitErr}
	}()

	var res waitResult

	select {
	case res = <-waitCh:
	case code := <-terminated:
		// SIGTERM/SIGHUP: the client is going away; wait for neither the command nor its
		// output, which keeps streaming while the command runs.
		return code, nil
	case <-detached:
		// Leaving like a closed terminal does: the command's persistence decides what happens
		// to it. Callers report Aborted as a detach.
		return 0, errors.Wrap(grpcstatus.Error(grpccodes.Aborted, "detached"))
	}

	// unblock anything waiting on stdin
	h.runningCmd.Stdin().Close()

	// wait to process stdout/err
	h.outputWriters.Wait()

	if res.err != nil {
		return -1, errors.Wrap(res.err)
	}

	return res.status, nil
}

// forwardSignalsToCommand relays signals to the running command so that
// signaling an attached graft process behaves like signaling a local
// foreground process. Two signals additionally end the local wait (reported
// via terminated as an exit code): SIGTERM, so the CLI itself stays killable,
// and SIGHUP, which is never forwarded - the terminal going away is a detach,
// and hanging up a kept command would defeat its persistence.
func forwardSignalsToCommand(
	ctx context.Context,
	signalCommand func(ctx context.Context, name string) error,
	sigs <-chan os.Signal,
	terminated chan<- int,
) {
	notifyTerminated := func(code int) {
		select {
		case terminated <- code:
		default:
		}
	}

	forward := func(name string) {
		if err := signalCommand(ctx, name); err != nil {
			slog.DebugContext(ctx, "error forwarding signal", "signal", name, "error", err)
		}
	}

	for sig := range sigs {
		switch sig {
		case syscall.SIGINT:
			forward(SignalInterrupt)
		case syscall.SIGQUIT:
			forward(SignalQuit)
		case syscall.SIGUSR1:
			forward(SignalUser1)
		case syscall.SIGUSR2:
			forward(SignalUser2)
		case syscall.SIGTERM:
			forward(SignalTerminate)
			notifyTerminated(143) //nolint:mnd // conventional 128+SIGTERM
		case syscall.SIGHUP:
			notifyTerminated(129) //nolint:mnd // conventional 128+SIGHUP
		}
	}
}

// commandSignalTimeout bounds how long a signal may take to reach a command by a request of its own.
const commandSignalTimeout = 5 * time.Second

// commandSignaler returns a func that signals a command by a request of its own. On the command's stream
// a signal would wait behind stdin that the command does not read. The stream is the fallback, because
// it keeps the signal until a lost connection to the remote is back.
func (client *LocalClient) commandSignaler(
	commandID, connectionName string,
	runningCmd RunningCommand,
) func(ctx context.Context, name string) error {
	return func(ctx context.Context, name string) error {
		if commandID == "" {
			return errors.Wrap(runningCmd.Signal(name))
		}

		// The SIGINT being forwarded has already canceled ctx.
		killCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandSignalTimeout)
		defer cancel()

		if _, err := client.KillCommand(killCtx, &graftv1.KillCommandRequest{
			CommandId:      commandID,
			ConnectionName: connectionName,
			Signal:         name,
		}); err != nil {
			slog.DebugContext(ctx, "error signaling command; using its stream", "signal", name, "error", err)

			return errors.Wrap(runningCmd.Signal(name))
		}

		return nil
	}
}

// variablesForCommand returns the variables to run a command with. It leaves out those that are not valid UTF-8, which gRPC
// can not carry, and says so.
func (client *LocalClient) variablesForCommand(ctx context.Context, opts RunCommandOptions) []string {
	var envToPass []string
	// Security (see main.go): Export env vars directly input from the command line, not the environment
	if inlineVars := os.Getenv("__INLINE_VARS"); inlineVars != "" {
		inlineVars := strings.Split(inlineVars, ",")
		envToPass = slices.DeleteFunc(os.Environ(), func(keyVal string) bool {
			split := strings.SplitN(keyVal, "=", 2)
			if len(split) != 2 {
				return true
			}

			return !slices.Contains(inlineVars, split[0])
		})
	}

	// In addition to one-off inline vars above, forward any names/patterns
	// persistently configured for the target connection (see `graft env
	// forward`). Inline vars take precedence on conflict since they're a
	// more specific, on-demand override.
	if targetConn := client.resolveConnectionNameForEnvForward(ctx, opts); targetConn != "" {
		if names, envErr := client.EnvForwardList(ctx, targetConn); envErr == nil && len(names) > 0 {
			envToPass = mergeEnvKeepFirst(envToPass, resolveEnvForwardNames(names, os.Environ()))
		}
	}

	return slices.DeleteFunc(envToPass, func(keyVal string) bool {
		if utf8.ValidString(keyVal) {
			return false
		}

		name, _, _ := strings.Cut(keyVal, "=")
		fmt.Fprintf(client.errWriter, "graft: left out the variable %q, because it is not valid UTF-8\n", name)

		return true
	})
}

// checkUTF8 returns an error that names the first word that is not valid UTF-8, if there is one.
func checkUTF8(words ...string) error {
	for _, word := range words {
		if !utf8.ValidString(word) {
			return errors.Errorf("can not run a command with %q, because it is not valid UTF-8", word)
		}
	}

	return nil
}

func (client *LocalClient) runCommand(
	ctx context.Context,
	opts RunCommandOptions,
) (int, error) {
	if err := checkUTF8(append([]string{opts.CWD, opts.Command}, opts.Arguments...)...); err != nil {
		return 0, err
	}

	// The stream must not die on Ctrl-C once the command runs: SIGINT is
	// forwarded to it then (see Handle). Until it has started, which can take
	// as long as the daemon waits for the connection, Ctrl-C ends the stream.
	streamCtx, endStream := context.WithCancel(context.WithoutCancel(ctx))
	defer endStream()

	unfollow := context.AfterFunc(ctx, endStream)

	runClient, err := client.GraftServiceClient.RunCommand(streamCtx)
	if err != nil {
		return interruptedOr(ctx, client.handleError(err))
	}

	envToPass := client.variablesForCommand(ctx, opts)
	stdinIsTerminal := term.IsTerminal(int(os.Stdin.Fd()))
	stdoutIsTerminal := true

	if f, ok := client.outWriter.(*os.File); ok {
		stdoutIsTerminal = term.IsTerminal(int(f.Fd()))
	}

	// A client run as root runs the command as root, so that `sudo graft run yum install htop` works
	// when sudo is not shimmed.
	opts.WithSudo = opts.WithSudo || os.Geteuid() == 0

	// Only allocate a pty when both stdin and stdout are terminals.
	// When output is piped, a pty causes spurious echo/padding artifacts.
	allocatePty := stdinIsTerminal && stdoutIsTerminal

	persistence := graftv1.CommandPersistence_COMMAND_PERSISTENCE_UNKNOWN

	if opts.Detach {
		// Detached commands outlive this client by definition. They run
		// without a terminal unless one was explicitly requested for a later
		// interactive attach.
		allocatePty = opts.ForcePty
		persistence = graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP
	}

	startReq := &graftv1.RunCommandRequest_Start{
		Start: &graftv1.StartCommand{
			Pid:            opts.CallerPID,
			ConnectionName: opts.ConnectionName,
			Cwd:            opts.CWD,

			Command:      opts.Command,
			Arguments:    opts.Arguments,
			Sudo:         opts.WithSudo,
			ExactCommand: opts.ExactCommand,
			ExtraEnv:     envToPass,

			Shell: opts.MakeShell,

			AllocatePty:    allocatePty,
			RedirectStdout: true,
			RedirectStderr: true,
			Persistence:    persistence,
			Name:           opts.Name,
		},
	}
	runCmdReq := &graftv1.RunCommandRequest{
		Data: startReq,
	}

	// The program can ask for the size as soon as it starts.
	if width, height, sizeErr := term.GetSize(int(os.Stdin.Fd())); allocatePty && sizeErr == nil {
		startReq.Start.Window = &graftv1.WindowChange{Height: int64(height), Width: int64(width)}
	}

	if f, ok := client.outWriter.(*os.File); ok {
		startReq.Start.RedirectStdout = !term.IsTerminal(int(f.Fd()))
	}

	if f, ok := client.errWriter.(*os.File); ok {
		startReq.Start.RedirectStderr = !term.IsTerminal(int(f.Fd()))
	}

	sendErr := runClient.Send(runCmdReq)
	if sendErr != nil {
		return interruptedOr(ctx, errors.Wrap(sendErr))
	}

	// Wait for the server to confirm the command is running before entering raw mode.
	// While waiting, the terminal stays in cooked mode so Ctrl-C generates SIGINT normally.
	resp, err := runClient.Recv()
	if isInterrupted := !unfollow(); err != nil || isInterrupted {
		return interruptedOr(ctx, errors.Wrap(err))
	}

	started, ok := resp.GetData().(*graftv1.RunCommandResponse_Started)
	if !ok {
		return 0, errors.New("expected CommandStarted response from server")
	}

	if opts.Detach {
		return 0, client.reportDetached(started.Started, opts.Name)
	}

	runningCmd := NewRemoteRunningCommand(runClient, started.Started.GetAcceptsStdinEof())

	if stdinFd := int(os.Stdin.Fd()); allocatePty {
		oldState, err := term.MakeRaw(stdinFd)
		if err != nil {
			panic(client.handleError(err))
		}

		defer func() {
			err := term.Restore(int(os.Stdin.Fd()), oldState)
			if err != nil {
				slog.ErrorContext(ctx, "error restoring terminal state", "error", err)
			}
		}()
	}

	handler := RunCommandGRPCClientHandler{
		stdin:      os.Stdin,
		stdout:     os.Stdout,
		stderr:     os.Stderr,
		runningCmd: runningCmd,
		detachKey:  allocatePty,
		signalCommand: client.commandSignaler(
			started.Started.GetCommandId(), started.Started.GetConnectionName(), runningCmd),
	}

	code, handleErr := handler.Handle(ctx)
	if handleErr != nil && grpcstatus.Code(handleErr) == grpccodes.Aborted {
		// The attachment was taken away (graft detach, or another client
		// attached); the command itself keeps running. Raw mode may still be
		// active, hence \r\n.
		fmt.Fprint(os.Stderr, "\r\n[detached]\r\n")

		return 0, nil
	}

	return code, handleErr
}

// interruptedOr returns the exit code of a command that the user gave up on before it started, or err if ctx has not ended.
func interruptedOr(ctx context.Context, err error) (int, error) {
	if ctx.Err() != nil {
		return InterruptedExitCode(ctx), nil //nolint:nilerr // the exit code says it
	}

	return 0, err
}

// interruptSignal returns the signal that ended the context of the CLI.
func interruptSignal(ctx context.Context) syscall.Signal {
	if strings.HasPrefix(context.Cause(ctx).Error(), syscall.SIGTERM.String()) {
		return syscall.SIGTERM
	}

	return syscall.SIGINT
}

// InterruptedExitCode returns the exit code of a CLI whose context a signal ended, as a shell has it.
func InterruptedExitCode(ctx context.Context) int {
	return 128 + int(interruptSignal(ctx)) //nolint:mnd // conventional
}

// reportDetached prints the id of a command that was started detached, and says so if it did not get its name.
func (client *LocalClient) reportDetached(started *graftv1.CommandStarted, name string) error {
	if started.GetCommandId() == "" {
		return errors.New("daemon did not report a command id for the detached command")
	}

	if started.GetName() != name {
		fmt.Fprintf(client.errWriter, "graft: the command runs without the name %s, because a graft daemon "+
			"needs an update for names; use its id\n", name)
	}

	fmt.Fprintln(client.outWriter, PrintableLine(started.GetCommandId()))

	return nil
}

// ForwardCommands updates the commands to forward for the connection associated with the connection name. With
// withPrefix, everywhere makes them exist in every shell and not only where the connection is selected.
func (client *LocalClient) ForwardCommands(
	ctx context.Context, commands []string, connectionName string, withPrefix, everywhere bool,
) error {
	if _, err := client.UpdateConnectionForwardCommands(ctx, &graftv1.UpdateConnectionForwardCommandsRequest{
		ConnectionName: connectionName,
		Commands:       commands,
		PrefixCommands: withPrefix,
		Everywhere:     everywhere,
	}); err != nil {
		return client.handleError(err)
	}

	return nil
}

// RemoveForwardCommands removes the specified commands from being forwarded for a connection.
func (client *LocalClient) RemoveForwardCommands(ctx context.Context, commands []string, connectionName string) error {
	if _, err := client.RemoveConnectionForwardCommands(ctx, &graftv1.RemoveConnectionForwardCommandsRequest{
		ConnectionName: connectionName,
		Commands:       commands,
	}); err != nil {
		return client.handleError(err)
	}

	return nil
}

// resolveConnectionNameForEnvForward returns the connection name graft run
// would target, resolving from CWD when opts.ConnectionName wasn't given
// explicitly. Returns "" if it can't be resolved (env forwarding is then
// silently skipped rather than failing the command).
func (client *LocalClient) resolveConnectionNameForEnvForward(ctx context.Context, opts RunCommandOptions) string {
	if opts.ConnectionName != "" {
		return opts.ConnectionName
	}

	// A shim can run on another connection than the one of the directory, which must not get its variables.
	if !opts.ExactCommand && !opts.MakeShell {
		return client.connectionForShim(ctx, opts.CallerPID, opts.CWD, opts.Command)
	}

	selectResp, err := client.SelectConnectionForCWD(ctx)
	if err != nil {
		return ""
	}

	return selectResp.GetConnectionName()
}

// resolveEnvForwardNames expands patterns (exact names or globs like "FOO_*")
// against a live environment (as KEY=value pairs, e.g. os.Environ()),
// returning the KEY=value entries for every variable that's actually set
// locally and matches at least one pattern.
func resolveEnvForwardNames(patterns []string, environ []string) []string {
	if len(patterns) == 0 {
		return nil
	}

	var matched []string

	for _, keyVal := range environ {
		key, _, ok := strings.Cut(keyVal, "=")
		if !ok {
			continue
		}

		for _, pattern := range patterns {
			// An invalid pattern just never matches; it shouldn't block env
			// forwarding for other, validly-named entries.
			matches, _ := path.Match(pattern, key) //nolint:errcheck
			if matches {
				matched = append(matched, keyVal)

				break
			}
		}
	}

	return matched
}

// mergeEnvKeepFirst appends entries from add whose key isn't already present
// in base, so base's entries (e.g. an explicit inline override) win on conflict.
func mergeEnvKeepFirst(base, add []string) []string {
	seen := make(map[string]struct{}, len(base))

	for _, kv := range base {
		if key, _, ok := strings.Cut(kv, "="); ok {
			seen[key] = struct{}{}
		}
	}

	for _, kv := range add {
		key, _, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}

		if _, dup := seen[key]; dup {
			continue
		}

		seen[key] = struct{}{}

		base = append(base, kv)
	}

	return base
}

// EnvForward adds the given env var names/patterns to be forwarded for the connection.
func (client *LocalClient) EnvForward(ctx context.Context, names []string, connectionName string) error {
	if _, err := client.UpdateConnectionEnvForward(ctx, &graftv1.UpdateConnectionEnvForwardRequest{
		ConnectionName: connectionName,
		Names:          names,
	}); err != nil {
		return client.handleError(err)
	}

	return nil
}

// RemoveEnvForward removes the specified env var names/patterns from being forwarded for a connection.
func (client *LocalClient) RemoveEnvForward(ctx context.Context, names []string, connectionName string) error {
	if _, err := client.RemoveConnectionEnvForward(ctx, &graftv1.RemoveConnectionEnvForwardRequest{
		ConnectionName: connectionName,
		Names:          names,
	}); err != nil {
		return client.handleError(err)
	}

	return nil
}

// EnvForwardList returns the env var names/patterns configured to forward for a connection.
func (client *LocalClient) EnvForwardList(ctx context.Context, connectionName string) ([]string, error) {
	resp, err := client.GetConnectionEnvForward(ctx, &graftv1.GetConnectionEnvForwardRequest{
		ConnectionName: connectionName,
	})
	if err != nil {
		return nil, client.handleError(err)
	}

	return resp.GetNames(), nil
}

var errNoAgentToForward = errors.NewBare("the SSH agent will be forwarded once the graft daemon can reach one")

// SetForwardAgent enables or disables automatic SSH agent forwarding for a connection. It returns errNoAgentToForward if it is
// enabled now, but there is no agent.
func (client *LocalClient) SetForwardAgent(ctx context.Context, enabled bool, connectionName string) error {
	if _, err := client.SetConnectionForwardAgent(ctx, &graftv1.SetConnectionForwardAgentRequest{
		ConnectionName: connectionName,
		Enabled:        enabled,
	}); err != nil {
		return client.handleError(err)
	}

	if !enabled {
		return nil
	}

	resp, err := client.ListConnections(ctx, &graftv1.ListConnectionsRequest{})
	if err != nil {
		return client.handleError(err)
	}

	// A connection that is up has no other reason.
	conn := resp.GetConnections()[connectionName]
	if reason := conn.GetStateReason(); reason != "" && conn.GetState() == graftv1.ConnectionState_CONNECTION_STATE_CONNECTED {
		return errors.WrapSuffix(errNoAgentToForward, reason)
	}

	return nil
}

// AddPortForwards adds explicit port forwards to a connection.
func (client *LocalClient) AddPortForwards(ctx context.Context, portSpecs []string, connectionName string) error {
	specs, err := ParsePortSpecsToProto(portSpecs)
	if err != nil {
		return err
	}

	if _, err := client.GraftServiceClient.AddPortForwards(ctx, &graftv1.AddPortForwardsRequest{
		ConnectionName: connectionName,
		Ports:          specs,
	}); err != nil {
		return client.handleError(err)
	}

	return nil
}

// RemovePortForwards removes explicit port forwards from a connection.
// Returns the list of ports that were only auto-detected (not explicitly forwarded).
func (client *LocalClient) RemovePortForwards(ctx context.Context, portSpecs []string, connectionName string) ([]PortForwardSpec, error) {
	specs, err := ParsePortSpecsToProto(portSpecs)
	if err != nil {
		return nil, err
	}

	resp, err := client.GraftServiceClient.RemovePortForwards(ctx, &graftv1.RemovePortForwardsRequest{
		ConnectionName: connectionName,
		Ports:          specs,
	})
	if err != nil {
		return nil, client.handleError(err)
	}

	autoDetected := make([]PortForwardSpec, 0, len(resp.GetAutoDetectedPorts()))
	for _, p := range resp.GetAutoDetectedPorts() {
		autoDetected = append(autoDetected, PortForwardSpecFromProto(p))
	}

	return autoDetected, nil
}

// PrintPortForwards prints the port forwards, optionally filtered to a single connection.
func (client *LocalClient) PrintPortForwards(ctx context.Context, connectionName string) error {
	req := &graftv1.ListConnectionsRequest{}

	sessPID, sessPIDOk := client.sessionPID()
	if sessPIDOk {
		req.Pid = sessPID
	}

	resp, err := client.ListConnections(ctx, req)
	if err != nil {
		return client.handleError(err)
	}

	connNames := make([]string, 0, len(resp.GetConnections()))
	for name := range resp.GetConnections() {
		if connectionName != "" && name != connectionName {
			continue
		}

		connNames = append(connNames, name)
	}

	slices.Sort(connNames)

	for _, name := range connNames {
		status := resp.GetConnections()[name]
		ports := status.GetPortForwardStatuses()

		if len(ports) == 0 {
			continue
		}

		fmt.Fprintf(client.outWriter, "%s:\n", name)

		for _, pf := range ports {
			label := "auto"
			if pf.GetExplicit() {
				label = "explicit"
			}

			if pf.GetConflict() {
				fmt.Fprintf(client.outWriter, "  %s %s %d -> remote:%d [%s] %s\n",
					color.RedString("CONFLICT"),
					pf.GetProtocol(),
					pf.GetLocalPort(),
					pf.GetRemotePort(),
					label,
					pf.GetConflictReason(),
				)
			} else {
				fmt.Fprintf(client.outWriter, "  %s localhost:%d -> remote:%d [%s]\n",
					pf.GetProtocol(),
					pf.GetLocalPort(),
					pf.GetRemotePort(),
					label,
				)
			}
		}
	}

	return nil
}

// Which prints which connection a command is mapped to.
func (client *LocalClient) Which(ctx context.Context, cmd string) error {
	sessPID := client.sessionPIDOrParent()

	resp, err := client.SessionWhich(ctx, &graftv1.SessionWhichRequest{
		Pid:     sessPID,
		Command: cmd,
	})
	if err != nil {
		return client.handleError(err)
	}

	fmt.Fprintf(client.outWriter, "%s: %s\n", resp.GetConnectionName(), PrintableLine(resp.GetRemotePath()))

	shimResp, err := client.SessionShimmedCommands(ctx, &graftv1.SessionShimmedCommandsRequest{Pid: sessPID, Cwd: client.cwd})
	if err != nil {
		return client.handleError(err)
	}

	connResp, err := client.ListConnections(ctx, &graftv1.ListConnectionsRequest{})
	if err != nil {
		return client.handleError(err)
	}

	connName := resp.GetConnectionName()
	fmt.Fprint(client.errWriter,
		whichNotes(connName, cmd, connResp.GetConnections()[connName], shimResp.GetDestinationCommands()))

	return nil
}

// PinConnection pins a connection to the current session.
func (client *LocalClient) PinConnection(ctx context.Context, connName string) error {
	sessPID, ok := client.sessionPID()
	if !ok {
		sessPID = client.ppid
	}

	_, err := client.SessionPinConnection(ctx, &graftv1.SessionPinConnectionRequest{
		Pid:            sessPID,
		ConnectionName: connName,
	})
	if err != nil {
		return client.handleError(err)
	}

	return nil
}

// SelectConnectionForCWD returns the connection matching the current working directory.
func (client *LocalClient) SelectConnectionForCWD(ctx context.Context) (*graftv1.SessionSelectConnectionResponse, error) {
	return client.selectConnection(ctx)
}

func (client *LocalClient) selectConnection(ctx context.Context) (*graftv1.SessionSelectConnectionResponse, error) {
	resp, err := client.SessionSelectConnection(ctx, &graftv1.SessionSelectConnectionRequest{
		Pid: client.ppid,
		Cwd: client.cwd,
	})
	if err != nil {
		return nil, errors.Wrap(err)
	}

	return resp, nil
}

// SelectConnection prints the best connection for session.
func (client *LocalClient) SelectConnection(ctx context.Context) error {
	selectResp, err := client.selectConnection(ctx)
	if err != nil {
		return client.handleError(err)
	}

	// Very similar to status. Maybe better to reuse that proto
	fmt.Fprintf(client.outWriter, "%s", selectResp.GetConnectionName())

	if len(selectResp.GetPathRemappings()) != 0 {
		fmt.Fprint(client.outWriter, ":")
	}

	for _, remapping := range selectResp.GetPathRemappings() {
		fmt.Fprintf(client.outWriter, "\nRemapping %s->%s", remapping.GetFromPrefix(), PrintableLine(remapping.GetToPrefix()))
	}

	fmt.Fprintln(client.outWriter)

	return nil
}

// DumpLogs prints the logs of a connection.
func (client *LocalClient) DumpLogs(ctx context.Context, connectionName string) error {
	resp, err := client.GraftServiceClient.DumpLogs(ctx, &graftv1.DumpLogsRequest{
		ConnectionName: connectionName,
	})
	if err != nil {
		return client.handleError(err)
	}

	fmt.Fprintf(client.outWriter, "STDOUT:\n %s\n\n", Printable(resp.GetStdout()))
	fmt.Fprintf(client.outWriter, "STDERR:\n %s\n\n", Printable(resp.GetStderr()))

	return nil
}

// sortConnectionNames sorts connection names with the current connection first,
// then alphabetically.
func sortConnectionNames(names []string, connections map[string]*graftv1.ConnectionStatus) {
	slices.SortFunc(names, func(a, b string) int {
		aCurrent := connections[a].GetCurrent()

		bCurrent := connections[b].GetCurrent()
		if aCurrent != bCurrent {
			if aCurrent {
				return -1
			}

			return 1
		}

		return strings.Compare(a, b)
	})
}

func connectionStateDisplayString(state graftv1.ConnectionState) string {
	switch state { //nolint:exhaustive
	case graftv1.ConnectionState_CONNECTION_STATE_INITIALIZING:
		return color.YellowString("Initializing")
	case graftv1.ConnectionState_CONNECTION_STATE_CONNECTED:
		return color.GreenString("Connected")
	case graftv1.ConnectionState_CONNECTION_STATE_FAILED:
		return color.RedString("Failed")
	case graftv1.ConnectionState_CONNECTION_STATE_CLOSED:
		return color.HiBlackString("Closed")
	case graftv1.ConnectionState_CONNECTION_STATE_RECONNECTING:
		return color.YellowString("Reconnecting")
	default:
		return color.RedString("Unknown")
	}
}
