package graft

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/go-archive"
	"github.com/moby/go-archive/compression"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
	"github.com/moby/moby/client/pkg/jsonmessage"
	"google.golang.org/grpc"

	"github.com/edaniels/graft/errors"
)

const dockerSchemeName = "docker"

type dockerConnectorFactory struct {
	engine *dockerEngine
}

var errUnsupportedDockerPlatform = errors.NewBare("do not know how to start docker on platform")

// newDockerConnectorFactory returns a ConnectorFactory for docker connections. Nothing connects to or starts
// Docker until a connector's first InitializeRemote call.
func newDockerConnectorFactory() ConnectorFactory {
	return &dockerConnectorFactory{newDockerEngine(startDockerEngine)}
}

// dockerEngine is the docker engine that all docker connectors share.
type dockerEngine struct {
	// start starts the engine and waits until it answers the client.
	start func(ctx context.Context, dockerClient *client.Client) error

	// starting holds an element while a call to ensureRunning reaches or starts the engine.
	starting chan struct{}

	// running is the client of the engine once the engine has answered it.
	running atomic.Pointer[client.Client]
}

func newDockerEngine(start func(ctx context.Context, dockerClient *client.Client) error) *dockerEngine {
	return &dockerEngine{start: start, starting: make(chan struct{}, 1)}
}

// client returns the client of the running engine, or a new one if the engine has not answered yet. It does
// not connect to the engine.
func (e *dockerEngine) client() (*client.Client, error) {
	if dockerClient := e.running.Load(); dockerClient != nil {
		return dockerClient, nil
	}

	return newDockerClient()
}

// ensureRunning returns the client of the engine after checking that the engine answers, and starts the
// engine if it can not be reached. Once the engine has answered, later calls do not check again. After a
// failure they do.
func (e *dockerEngine) ensureRunning(ctx context.Context) (*client.Client, error) {
	select {
	case e.starting <- struct{}{}:
		defer func() { <-e.starting }()
	case <-ctx.Done():
		return nil, errors.Wrap(context.Cause(ctx))
	}

	dockerClient, err := e.client()
	if err != nil || e.running.Load() != nil {
		return dockerClient, err
	}

	if _, infoErr := dockerClient.Info(ctx, client.InfoOptions{}); infoErr != nil {
		if ctx.Err() != nil {
			return nil, errors.Wrap(context.Cause(ctx))
		}

		if !client.IsErrConnectionFailed(infoErr) {
			return nil, errors.Wrap(infoErr)
		}

		if err := e.start(ctx, dockerClient); err != nil {
			return nil, err
		}
	}

	e.running.Store(dockerClient)

	return dockerClient, nil
}

// newDockerClient returns a client for the engine DOCKER_HOST names, or else for the unix socket of the
// docker CLI's current context. A context that is not on a unix socket, such as a tcp:// or ssh:// one, is
// skipped with a warning and the default socket is used.
func newDockerClient() (*client.Client, error) {
	opts := []client.Opt{client.FromEnv}

	if os.Getenv(client.EnvOverrideHost) == "" {
		host, err := dockerContextHost()
		if err != nil {
			slog.Warn("error reading docker context; using the default docker socket", "error", err)
		}

		switch {
		case strings.HasPrefix(host, "unix://"):
			opts = append(opts, client.WithHost(host))
		case host != "":
			slog.Warn("only docker contexts on a unix socket are supported; using the default docker socket", "context_host", host)
		}
	}

	dockerClient, err := client.New(opts...)

	return dockerClient, errors.Wrap(err)
}

// dockerContextHost returns the engine address of the docker CLI's current context, or an empty string
// for the default context. Docker Desktop serves only its own context unless it is allowed to link the
// default socket.
func dockerContextHost() (string, error) {
	configDir := os.Getenv("DOCKER_CONFIG")
	if configDir == "" {
		homeDir, err := os.UserHomeDir()
		if err != nil {
			return "", errors.Wrap(err)
		}

		configDir = filepath.Join(homeDir, ".docker")
	}

	contextName := os.Getenv("DOCKER_CONTEXT")
	if contextName == "" {
		var config struct {
			CurrentContext string `json:"currentContext"`
		}

		err := readJSONFile(filepath.Join(configDir, "config.json"), &config)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", err
		}

		contextName = config.CurrentContext
	}

	if contextName == "" || contextName == "default" {
		return "", nil
	}

	var meta struct {
		Endpoints struct {
			Docker struct {
				Host string
			} `json:"docker"`
		}
	}

	// The docker CLI names a context's directory after the hash of the context's name.
	contextID := sha256.Sum256([]byte(contextName))
	if err := readJSONFile(
		filepath.Join(configDir, "contexts", "meta", hex.EncodeToString(contextID[:]), "meta.json"), &meta); err != nil {
		return "", err
	}

	return meta.Endpoints.Docker.Host, nil
}

func readJSONFile(path string, value any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return errors.Wrap(err)
	}

	return errors.Wrap(json.Unmarshal(data, value))
}

// startDockerEngine attempts to start the docker engine and waits for it to become reachable.
func startDockerEngine(ctx context.Context, dockerClient *client.Client) error {
	slog.InfoContext(ctx, "trying to start docker")

	switch runtime.GOOS {
	case osDarwin:
		return startDockerDarwin(ctx, dockerClient)
	default:
		return errors.WrapSuffix(errUnsupportedDockerPlatform, runtime.GOOS)
	}
}

func startDockerDarwin(ctx context.Context, dockerClient *client.Client) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		if context.Cause(ctx) != nil {
			return errors.Wrap(context.Cause(ctx))
		}

		output, err := exec.CommandContext(ctx, "open", "-j", "-g", "-a", "Docker").CombinedOutput()
		if err != nil {
			return errors.Wrap(err)
		}

		if len(output) != 0 {
			slog.DebugContext(ctx, "open Docker output", "output", string(output))
		}

		select {
		case <-ctx.Done():
			return errors.Wrap(context.Cause(ctx))
		case <-ticker.C:
		}

		if _, infoErr := dockerClient.Info(ctx, client.InfoOptions{}); infoErr == nil {
			return nil
		}

		slog.DebugContext(ctx, "cannot connect to docker yet")
	}
}

// CreateConnector sets up an uninitialized connector for docker without connecting to the engine. The
// intended image is not validated for existence at this stage. The container name is extracted from the
// destURL "containerName" query parameter.
func (s *dockerConnectorFactory) CreateConnector(
	_ context.Context, destURL *url.URL, identity string,
) (RemoteConnector, error) {
	return newDockerConnector(destURL, identity, s.engine)
}

const (
	// dockerCreationLabel is the label with the creation ID on a container that graft created.
	dockerCreationLabel = "graft.creation"

	// creationIDParam is the query param of a docker destination with the creation ID. That is a random value which
	// graft saves with the connection before it creates a container for it, so that it can recognize the container.
	creationIDParam = "creation"
)

var errNotOwnContainer = errors.NewBare("graft did not make the container for this connection")

type dockerConnector struct {
	identity      string
	engine        *dockerEngine
	containerName string
	imageTag      string
	creationID    string

	// mu guards the fields below. InitializeRemote sets the host of destURL to the ID of the container it creates.
	mu          sync.Mutex
	containerID string
	destURL     *url.URL
}

// newDockerConnector returns an uninitialized docker based [Connection]. The destURL must have
// an "imageTag" query param and optionally a "containerName" and a creationIDParam query param.
func newDockerConnector(
	destURL *url.URL,
	identity string,
	engine *dockerEngine,
) (RemoteConnector, error) {
	imageTag := destURL.Query().Get("imageTag")
	if imageTag == "" {
		return nil, errors.New("destination URL missing imageTag query param")
	}

	containerName := destURL.Query().Get("containerName")
	if containerName == "" {
		containerName = imageTag
	}

	creationID := destURL.Query().Get(creationIDParam)
	if creationID == "" {
		creationID = rand.Text()
	}

	ownURL := *destURL

	return &dockerConnector{
		identity:      identity,
		engine:        engine,
		containerName: containerName,
		imageTag:      imageTag,
		creationID:    creationID,
		containerID:   destURL.Host,
		destURL:       &ownURL,
	}, nil
}

func (conn *dockerConnector) Destination() string {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	return conn.destURL.String()
}

// HostID implements [hostIdentifier] with the ID of the container.
func (conn *dockerConnector) HostID() (string, string) {
	return dockerSchemeName, conn.currentContainerID()
}

func (conn *dockerConnector) SafeDestination() string {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	safeURL := *conn.destURL
	query := safeURL.Query()
	query.Del(creationIDParam)
	safeURL.RawQuery = query.Encode()

	return safeURL.String()
}

func (conn *dockerConnector) Identity() string {
	return conn.identity
}

// currentContainerID returns the ID of the container, or an empty string if there is none.
func (conn *dockerConnector) currentContainerID() string {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	return conn.containerID
}

// setContainerID records the container that the connector uses from now on.
func (conn *dockerConnector) setContainerID(containerID string) {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	conn.containerID = containerID
	conn.destURL.Host = containerID
	conn.destURL.Path = ""
}

// InitializeRemote starts the docker engine if it is not running, and then starts the container. If the ID of the
// container is not known, it pulls the image identified in the destination URL and creates one, or takes the one that
// has the name if graft created it for this connection. If the container is gone it returns an error, and the next call
// creates one. False is returned if the call may have created a container, even along with an error.
func (conn *dockerConnector) InitializeRemote(initCtx context.Context) (bool, error) {
	containerID := conn.currentContainerID()

	dockerClient, err := conn.engine.ensureRunning(initCtx)
	if err != nil {
		return containerID != "", err
	}

	if containerID != "" {
		inspectResp, inspectErr := dockerClient.ContainerInspect(initCtx, containerID, client.ContainerInspectOptions{})
		if inspectErr != nil {
			slog.ErrorContext(initCtx, "error inspecting container", "error", inspectErr)

			if cerrdefs.IsNotFound(inspectErr) {
				conn.forgetContainer(containerID)
			}

			return true, errors.Wrap(inspectErr)
		}

		if !inspectResp.Container.State.Running {
			if _, startErr := dockerClient.ContainerStart(initCtx, containerID, client.ContainerStartOptions{}); startErr != nil {
				return true, errors.Wrap(startErr)
			}
		}

		return true, nil
	}

	_, err = dockerClient.ImageInspect(initCtx, conn.imageTag)
	if err != nil && !cerrdefs.IsNotFound(err) {
		slog.ErrorContext(initCtx, "error inspecting image", "error", err)

		return false, errors.Wrap(err)
	}

	if err != nil {
		slog.DebugContext(initCtx, "need to pull image", "image", conn.imageTag)

		out, pullErr := dockerClient.ImagePull(initCtx, conn.imageTag, client.ImagePullOptions{})
		if pullErr != nil {
			slog.ErrorContext(initCtx, "error pulling image", "image", conn.imageTag, "error", pullErr)

			return false, errors.Wrap(pullErr)
		}

		defer out.Close()

		// The pull reports most of its failures in the stream.
		if pullErr := jsonmessage.DisplayJSONMessagesStream(out, OOBWriterFromContext(initCtx), 0, true, nil); pullErr != nil {
			return false, errors.WrapPrefix(pullErr, "error pulling image "+conn.imageTag)
		}
	} else {
		slog.DebugContext(initCtx, "already have image", "image", conn.imageTag)
	}

	createCtx, cancelCreate := contextToCreateContainer(initCtx)
	defer cancelCreate()

	createResp, err := dockerClient.ContainerCreate(createCtx, client.ContainerCreateOptions{
		Name: conn.containerName,
		Config: &container.Config{
			Image:  conn.imageTag,
			Tty:    true,
			Labels: map[string]string{dockerCreationLabel: conn.creationID},
			// The shell keeps the container running. Commands do not run in it.
			Cmd: []string{defaultShellPath, "-c", "command -v bash > /dev/null && exec bash; exec " + defaultShellPath},
		},
	})
	if cerrdefs.IsConflict(err) {
		ownID, ownErr := conn.ownContainerID(initCtx, dockerClient)
		if errors.Is(ownErr, errNotOwnContainer) {
			return false, errors.Errorf("the container name '%[1]s' is already in use by a container that graft did not make for "+
				"this connection. Connect with another name, or if nobody needs that container, remove it with: docker rm -f '%[1]s'",
				conn.containerName)
		}

		if ownErr != nil {
			return false, errors.WrapPrefix(ownErr, "error looking at the container that has the name")
		}

		slog.InfoContext(initCtx, "found the container of this connection", "container_id", ownID)
		conn.setContainerID(ownID)

		return conn.InitializeRemote(initCtx)
	}

	if err != nil {
		slog.ErrorContext(initCtx, "error creating container", "error", err)

		return false, errors.Wrap(err)
	}

	slog.DebugContext(initCtx, "created container", "container_id", createResp.ID, "response", createResp)
	containerID = createResp.ID

	// Record the containerID immediately so DeinitializeRemote can clean it up
	// if a subsequent step (e.g. ContainerStart) fails.
	conn.setContainerID(containerID)

	if _, err := dockerClient.ContainerStart(initCtx, containerID, client.ContainerStartOptions{}); err != nil {
		return false, errors.Wrap(err)
	}

	return false, nil
}

// contextToCreateContainer returns a context for the request to create a container, which gives the engine some time to
// answer after ctx is canceled. The engine can go on creating the container without the request, and then nobody would
// remove it. When graft stops, the context ends with ctx, since the next daemon finds the container.
func contextToCreateContainer(ctx context.Context) (context.Context, context.CancelFunc) {
	createCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))

	context.AfterFunc(ctx, func() {
		if !errors.Is(context.Cause(ctx), ErrShuttingDown) {
			select {
			case <-time.After(remoteRemovalWait):
			case <-createCtx.Done():
			}
		}

		cancel()
	})

	return createCtx, cancel
}

// ownContainerID returns the ID of the container that has the name if it has the creation ID of this connection, and
// otherwise errNotOwnContainer. Containers have the labels of their image too, so the creation ID proves nothing if the
// image has it, which one made with docker commit does.
func (conn *dockerConnector) ownContainerID(ctx context.Context, dockerClient *client.Client) (string, error) {
	named, err := dockerClient.ContainerInspect(ctx, conn.containerName, client.ContainerInspectOptions{})
	if err != nil {
		return "", errors.Wrap(err)
	}

	if named.Container.Config.Labels[dockerCreationLabel] != conn.creationID {
		return "", errors.Wrap(errNotOwnContainer)
	}

	image, err := dockerClient.ImageInspect(ctx, named.Container.Image)
	if cerrdefs.IsNotFound(err) {
		return "", errors.Errorf("the image of the container '%[1]s' is gone, so graft can't tell whether it made that container. "+
			"If nobody needs the container, remove it with: docker rm -f '%[1]s'", conn.containerName)
	}

	if err != nil {
		return "", errors.Wrap(err)
	}

	if image.Config != nil && image.Config.Labels[dockerCreationLabel] == conn.creationID {
		return "", errors.Wrap(errNotOwnContainer)
	}

	return named.Container.ID, nil
}

// forgetContainer makes the next InitializeRemote create a container, unless the connector uses another one by now.
func (conn *dockerConnector) forgetContainer(containerID string) {
	conn.mu.Lock()
	defer conn.mu.Unlock()

	if conn.containerID == containerID {
		conn.containerID = ""
	}
}

func (conn *dockerConnector) Close() error {
	return nil
}

// ConnectToRemoteDaemon attempts to establish a unix domain socket based gRPC connection to the daemon in the container.
// It runs the daemon binary in its `raw` mode, which dials the daemon's socket and forwards stdin and stdout to it.
func (conn *dockerConnector) ConnectToRemoteDaemon(
	ctx context.Context,
	remoteBinPath string,
	_ string,
) (RemoteDaemonConnection, bool, error) {
	cmd := []string{remoteBinPath, "raw"}
	if conn.identity != "" {
		cmd = append(cmd, conn.identity)
	}

	slog.DebugContext(ctx, "running docker command", "command", cmd)

	_, attached, err := conn.startExec(ctx, cmd, true)
	if err != nil {
		return nil, false, err
	}

	tunnel := newDockerTunnelConn(attached)
	stopCloseOnDone := context.AfterFunc(ctx, func() { tunnel.Close() })

	ackErr := readRawForwarderACK(tunnel)
	if !stopCloseOnDone() {
		ackErr = errors.Wrap(context.Cause(ctx))
	}

	if ackErr != nil {
		tunnel.Close()

		if stderr := strings.TrimSpace(tunnel.stderr.String()); stderr != "" {
			return nil, false, errors.WrapSuffix(ackErr, stderr)
		}

		return nil, false, ackErr
	}

	clientConn, grpcErr := remoteConnToGRPCClientConn(tunnel)
	if grpcErr != nil {
		tunnel.Close()

		return nil, false, errors.WrapPrefix(grpcErr, "unlikely: error turning UDS pipe into gRPC Client Connection")
	}

	return dockerRemoteDaemonConnection{clientConn, tunnel}, true, nil
}

// dockerTunnelConn is a net.Conn over the stdin and stdout of a process in the container.
type dockerTunnelConn struct {
	connIOPipe

	attached client.HijackedResponse
	stdout   *io.PipeReader

	// demuxDone is closed once the output of the process has ended. stderr may be read after that.
	demuxDone chan struct{}
	stderr    bytes.Buffer
}

func newDockerTunnelConn(attached client.HijackedResponse) *dockerTunnelConn {
	stdoutR, stdoutW := io.Pipe()
	tunnel := &dockerTunnelConn{
		connIOPipe: connIOPipe{reader: stdoutR, writer: attached.Conn},
		attached:   attached,
		stdout:     stdoutR,
		demuxDone:  make(chan struct{}),
	}

	go func() {
		defer close(tunnel.demuxDone)

		_, err := stdcopy.StdCopy(stdoutW, &tunnel.stderr, attached.Reader)
		stdoutW.CloseWithError(err)
	}()

	return tunnel
}

// Close detaches from the process, which docker turns into the end of its stdin.
func (tunnel *dockerTunnelConn) Close() error {
	tunnel.attached.Close()
	tunnel.stdout.Close()
	<-tunnel.demuxDone

	return nil
}

type dockerRemoteDaemonConnection struct {
	clientConn *grpc.ClientConn
	tunnel     *dockerTunnelConn
}

func (conn dockerRemoteDaemonConnection) ClientConn() *grpc.ClientConn {
	return conn.clientConn
}

func (conn dockerRemoteDaemonConnection) Close() error {
	return errors.Join(errors.Wrap(conn.clientConn.Close()), conn.tunnel.Close())
}

// CopyFile copies the contents of local file to the docker container at the remote path.
func (conn *dockerConnector) CopyFile(
	ctx context.Context,
	localPath string,
	remotePath string,
	permissions string,
) error {
	dockerClient, err := conn.engine.client()
	if err != nil {
		return err
	}

	tarCompression := compression.Gzip
	if strings.HasPrefix(dockerClient.DaemonHost(), "unix://") {
		tarCompression = compression.None // takes longer than the copy on the same machine
	}

	tarredContents, err := archive.TarWithOptions(filepath.Dir(localPath), &archive.TarOptions{
		IncludeFiles:     []string{filepath.Base(localPath)},
		Compression:      tarCompression,
		RebaseNames:      map[string]string{filepath.Base(localPath): filepath.Base(remotePath)},
		IncludeSourceDir: true,
	})
	if err != nil {
		slog.ErrorContext(ctx, "error tarring file", "local_path", localPath, "error", err)

		return errors.Wrap(err)
	}

	slog.DebugContext(ctx, "copying file in tar to container", "remote_path", remotePath)

	defer tarredContents.Close()

	if _, copyErr := dockerClient.CopyToContainer(
		ctx,
		conn.currentContainerID(),
		client.CopyToContainerOptions{
			DestinationPath: filepath.Dir(remotePath),
			Content:         tarredContents,
		},
	); copyErr != nil {
		slog.ErrorContext(ctx, "error copying file", "error", copyErr)

		return errors.Wrap(copyErr)
	}

	// The copied file keeps the local owner from the tar header, so hand it to the exec user.
	cmd := fmt.Sprintf("chown $(id -u) %[2]s && chmod %[1]s %[2]s", permissions, QuotePathForShell(remotePath))
	slog.DebugContext(ctx, "running", "cmd", cmd)

	if _, runErr := conn.RunOneShotCommand(ctx, cmd); runErr != nil {
		slog.ErrorContext(ctx, "error changing permissions on file", "error", runErr)

		return runErr
	}

	return nil
}

// RunOneShotCommand runs a command in a shell in the container and returns its stdout. The error for a
// command that fails has its stdout and stderr.
func (conn *dockerConnector) RunOneShotCommand(
	ctx context.Context,
	command string,
) (string, error) {
	slog.DebugContext(ctx, "running docker command", "command", command)

	execID, attached, err := conn.startExec(ctx, []string{defaultShellPath, "-c", command}, false)
	if err != nil {
		return "", err
	}
	defer attached.Close()

	// Reading the output takes no context. Closing the connection ends it.
	stopCloseOnDone := context.AfterFunc(ctx, attached.Close)
	defer stopCloseOnDone()

	var stdout, stderr commandOutput

	if _, copyErr := stdcopy.StdCopy(&stdout, &stderr, attached.Reader); copyErr != nil {
		if ctx.Err() != nil {
			return "", errors.Wrap(context.Cause(ctx))
		}

		return "", errors.Wrap(copyErr)
	}

	exitStatus, err := conn.waitExec(ctx, execID)
	if err != nil {
		return "", err
	}

	if exitStatus != 0 {
		return "", errors.Errorf("exit-status %d: %s", exitStatus, reasonText(stdout.String()+stderr.String()))
	}

	if written := stderr.String(); written != "" {
		slog.DebugContext(ctx, "docker command wrote to stderr", "command", command, "stderr", written)
	}

	return stdout.String(), nil
}

// startExec starts a process in the container and returns its exec ID and a connection to its output, and
// to its stdin if withStdin is set. Docker has no way to signal the process.
func (conn *dockerConnector) startExec(
	ctx context.Context,
	cmd []string,
	withStdin bool,
) (string, client.HijackedResponse, error) {
	dockerClient, err := conn.engine.client()
	if err != nil {
		return "", client.HijackedResponse{}, err
	}

	created, err := dockerClient.ExecCreate(ctx, conn.currentContainerID(), client.ExecCreateOptions{
		AttachStdin:  withStdin,
		AttachStdout: true,
		AttachStderr: true,
		Cmd:          cmd,
		// Docker adds these to the environment of the container.
		Env: []string{"TERM=xterm-256color"},
	})
	if err != nil {
		return "", client.HijackedResponse{}, errors.Wrap(err)
	}

	attached, err := dockerClient.ExecAttach(ctx, created.ID, client.ExecAttachOptions{})
	if err != nil {
		return "", client.HijackedResponse{}, errors.Wrap(err)
	}

	return created.ID, attached.HijackedResponse, nil
}

// waitExec waits for a process started by startExec to exit and returns its exit status.
func (conn *dockerConnector) waitExec(ctx context.Context, execID string) (int, error) {
	dockerClient, err := conn.engine.client()
	if err != nil {
		return -1, err
	}

	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()

	for {
		inspected, err := dockerClient.ExecInspect(ctx, execID, client.ExecInspectOptions{})
		if err != nil {
			return -1, errors.Wrap(err)
		}

		if !inspected.Running {
			return inspected.ExitCode, nil
		}

		select {
		case <-ctx.Done():
			return -1, errors.Wrap(context.Cause(ctx))
		case <-ticker.C:
		}
	}
}

func (conn *dockerConnector) StateFields() []any {
	return nil
}

// DeinitializeRemote removes the container. It does not start the docker engine to do so. If the ID of the
// container is not known, it removes the container that has the name if graft created it for this connection.
func (conn *dockerConnector) DeinitializeRemote(ctx context.Context) error {
	dockerClient, err := conn.engine.client()
	if err != nil {
		return err
	}

	containerID := conn.currentContainerID()
	if containerID == "" {
		containerID, err = conn.ownContainerID(ctx, dockerClient)
		if cerrdefs.IsNotFound(err) || errors.Is(err, errNotOwnContainer) {
			return nil
		}

		if err != nil {
			return errors.WrapPrefix(err, "error looking for container to remove")
		}
	}

	if _, err := dockerClient.ContainerRemove(ctx, containerID, client.ContainerRemoveOptions{
		RemoveVolumes: true,
		Force:         true,
	}); err != nil && !cerrdefs.IsNotFound(err) {
		return errors.WrapPrefix(err, "error removing container")
	}

	conn.forgetContainer(containerID)

	return nil
}
