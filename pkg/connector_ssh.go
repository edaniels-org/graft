package graft

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/agent"
	"google.golang.org/grpc"

	"github.com/edaniels/graft/errors"
)

const (
	sshSchemeName = "ssh"

	// defaultAgentTimeout is generous for an agent that lists its keys from memory.
	defaultAgentTimeout = 5 * time.Second

	// sshPingInterval is how often the server is asked for a reply, so that a live connection
	// always has something to receive.
	sshPingInterval = 10 * time.Second

	// sshSilenceLimit is how long a connection may receive nothing before it is closed. A network
	// stall shorter than this does not end the file syncs and commands on the connection.
	sshSilenceLimit = 30 * time.Second
)

type sshConnectorFactory struct {
	dialer          net.Dialer
	sshConfigLookup sshConfigResolver
	// staticSigners, if set, replaces the normal signer resolution (agent + home keys).
	staticSigners []ssh.Signer
	// agentTimeout is how long the ssh-agent gets to list its keys before it is skipped.
	agentTimeout time.Duration
	// readOnlyKnownHosts keeps accepted host keys from being saved.
	readOnlyKnownHosts bool
}

func newSSHConnectorFactory() ConnectorFactory {
	return &sshConnectorFactory{
		sshConfigLookup: defaultSSHConfigResolver{},
		agentTimeout:    defaultAgentTimeout,
	}
}

// CreateConnector sets up a connector for ssh.
func (s *sshConnectorFactory) CreateConnector(
	_ context.Context, destURL *url.URL, identity string,
) (RemoteConnector, error) {
	return s.newSSHConnector(destURL, identity), nil
}

type sshConnector struct {
	identity string
	scheme   *sshConnectorFactory

	// sshClientMu guards the fields below.
	sshClientMu sync.Mutex
	sshClient   *ssh.Client
	// hostKey is the key that the server of sshClient has shown.
	hostKey ssh.PublicKey
	// requestedURL is the destination as it was given, before the ssh config resolved it into destURL.
	requestedURL url.URL
	destURL      url.URL
	// agreedKey is the [resolvedKey] that requestedURL must have to connect, or "" if any will do.
	agreedKey string
}

var _ sharedConnector = (*sshConnector)(nil)

// newSSHConnector returns an uninitialized ssh based [RemoteConnector].
func (s *sshConnectorFactory) newSSHConnector(destURL *url.URL, identity string) RemoteConnector {
	return &sshConnector{
		identity:     identity,
		requestedURL: *destURL,
		destURL:      *destURL,
		scheme:       s,
	}
}

func (conn *sshConnector) Destination() string {
	conn.sshClientMu.Lock()
	defer conn.sshClientMu.Unlock()

	return conn.destURL.String()
}

// HostID implements [hostIdentifier] with the type and fingerprint of the host key.
func (conn *sshConnector) HostID() (string, string) {
	conn.sshClientMu.Lock()
	defer conn.sshClientMu.Unlock()

	if conn.hostKey == nil {
		return "", ""
	}

	return conn.hostKey.Type(), ssh.FingerprintSHA256(conn.hostKey)
}

func (conn *sshConnector) SafeDestination() string {
	conn.sshClientMu.Lock()
	destURL := conn.destURL
	conn.sshClientMu.Unlock()

	host := destURL.Hostname()
	port := destURL.Port()

	var user string
	if destURL.User != nil {
		user = destURL.User.Username()
	}

	result := host
	if user != "" {
		result = user + "@" + result
	}

	if port != "" && port != "22" {
		result = result + ":" + port
	}

	return result
}

func (conn *sshConnector) Identity() string {
	return conn.identity
}

// ProbeUDS attempts a single Unix domain socket dial to determine if the SSH server
// supports streamlocal forwarding. It dials a non-existent path and classifies the error.
func (conn *sshConnector) ProbeUDS(ctx context.Context) error {
	conn.sshClientMu.Lock()
	sshClient := conn.sshClient
	conn.sshClientMu.Unlock()

	if sshClient == nil {
		return errors.New("not connected to remote")
	}

	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	probeConn, err := sshClient.DialContext(probeCtx, "unix", "/tmp/.graft-uds-probe-nonexistent")
	if err != nil {
		return errors.Wrap(err)
	}

	probeConn.Close()

	return nil
}

// InitializeRemote connects to the remote destination over SSH, replacing any earlier connection. It
// returns the context's error if initCtx ends first, even while the server or the ssh-agent is not
// answering, and a *hostKeyError if the server's host key is not trusted.
func (conn *sshConnector) InitializeRemote(initCtx context.Context) (bool, error) {
	conn.sshClientMu.Lock()
	requestedURL, agreedKey := conn.requestedURL, conn.agreedKey
	conn.sshClientMu.Unlock()

	resolved, err := conn.scheme.resolveRequested(initCtx, &requestedURL)
	if err != nil {
		return false, err
	}

	// Update destURL to the fully resolved destination so that Destination()
	// and daemon key matching produce consistent, canonical values.
	destination := resolved.destination()

	if agreedKey != "" && agreedKey != daemonKey(destination, conn.identity)+"::"+resolved.settingsDigest() {
		return false, errors.Errorf("the ssh config for %s changed while connecting: connect again", &requestedURL)
	}

	conn.sshClientMu.Lock()
	conn.destURL.Host = destination.Host
	conn.destURL.User = destination.User
	conn.sshClientMu.Unlock()

	resolvedDestination := destination.Host

	logger := slog.With("destination", conn.Destination())

	hostKeys, err := newSSHHostKeyChecker(resolved, sshCommand(&requestedURL), conn.scheme.readOnlyKnownHosts)
	if err != nil {
		return false, err
	}

	signers, closeAgent := conn.scheme.getAllSSHSigners(initCtx, logger, resolved.IdentityFiles)
	defer closeAgent()

	var hostKey ssh.PublicKey

	clientConfig := &ssh.ClientConfig{
		User: resolved.User,
		Auth: []ssh.AuthMethod{
			ssh.PublicKeys(signers...),
		},
		HostKeyCallback: func(hostname string, address net.Addr, key ssh.PublicKey) error {
			hostKey = withoutCertificate(key)

			return hostKeys.check(hostname, address, key)
		},
		HostKeyAlgorithms: hostKeys.algorithms(),
	}
	clientConfig.SetDefaults()

	var sshConn net.Conn

	if resolved.ProxyCommand != "" {
		logger.DebugContext(initCtx, "using ProxyCommand for SSH connection", "command", resolved.ProxyCommand)
		// Use context.Background() so the ProxyCommand process outlives initCtx.
		// The process is cleaned up via sshConn.Close() -> proxyCommandConn.Close() -> SIGKILL process group,
		// which is triggered by ssh.Client.Close() -> sshClientConn.Close() -> sshConn.Close().
		sshConn, err = dialProxyCommand(context.Background(), logger, resolved.ProxyCommand)
	} else {
		sshConn, err = conn.scheme.dialer.DialContext(initCtx, "tcp", resolvedDestination)
	}

	if err != nil {
		slog.ErrorContext(initCtx, "error dialing destination", "dest", resolvedDestination, "error", err)

		return false, errors.Wrap(err)
	}

	// The handshake takes no context. Closing both connections it can block on ends it.
	stopCloseOnDone := context.AfterFunc(initCtx, func() {
		closeAgent()
		sshConn.Close()
	})

	watchedConn := newReceiveWatchedConn(sshConn)

	sshClientConn, chans, reqs, err := ssh.NewClientConn(watchedConn, resolvedDestination, clientConfig)
	if !stopCloseOnDone() {
		err = context.Cause(initCtx)
	}

	if err != nil {
		sshConn.Close()

		// The key's own error says all there is to say, without the handshake it failed in.
		var keyErr *hostKeyError
		if errors.As(err, &keyErr) {
			slog.WarnContext(initCtx, "host key not trusted", "error", keyErr)

			return false, errors.Wrap(keyErr)
		}

		if proxyConn, ok := sshConn.(*proxyCommandConn); ok && initCtx.Err() == nil {
			if output := proxyConn.errorOutput(); output != "" {
				err = errors.WrapSuffix(err, "ProxyCommand: "+output+
					" (graft cannot answer its questions: to do that yourself, run: "+sshCommand(&requestedURL)+")")
			}
		}

		slog.ErrorContext(initCtx, "error making new ssh client connection", "error", err)

		return false, errors.Wrap(err)
	}

	client := ssh.NewClient(sshClientConn, chans, reqs)
	go closeWhenSilent(logger, client, watchedConn)

	conn.sshClientMu.Lock()
	previousClient := conn.sshClient
	conn.sshClient = client
	conn.hostKey = hostKey
	conn.sshClientMu.Unlock()

	if previousClient != nil {
		previousClient.Close()
	}

	return false, nil
}

// ConnectAs implements [sharedConnector].
func (conn *sshConnector) ConnectAs(requested, agreedKey string) error {
	requestedURL, err := url.Parse(requested)
	if err != nil {
		return errors.Wrap(err)
	}

	conn.sshClientMu.Lock()
	defer conn.sshClientMu.Unlock()

	conn.requestedURL, conn.agreedKey = *requestedURL, agreedKey

	return nil
}

// receiveWatchedConn is a net.Conn that records when it last received data.
type receiveWatchedConn struct {
	net.Conn

	openedAt time.Time
	// receivedAfter is the time from openedAt to the last receive, in nanoseconds.
	receivedAfter atomic.Int64
}

func newReceiveWatchedConn(conn net.Conn) *receiveWatchedConn {
	return &receiveWatchedConn{Conn: conn, openedAt: time.Now()}
}

func (c *receiveWatchedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.receivedAfter.Store(int64(time.Since(c.openedAt)))
	}

	return n, err //nolint:wrapcheck // the ssh package compares it to io.EOF
}

// silence returns how long ago the connection last received data.
func (c *receiveWatchedConn) silence() time.Duration {
	return time.Since(c.openedAt) - time.Duration(c.receivedAfter.Load())
}

// closeWhenSilent pings the server and closes conn once it has received nothing for
// sshSilenceLimit, which ends everything that waits on client. Any received data counts, because a
// ping can queue behind megabytes of file sync on a slow link. It returns when client is closed.
func closeWhenSilent(logger *slog.Logger, client *ssh.Client, conn *receiveWatchedConn) {
	closed := make(chan struct{})

	go func() {
		defer close(closed)

		client.Wait() //nolint:errcheck // only the end matters
	}()

	go func() {
		for {
			if _, _, err := client.SendRequest("keepalive@openssh.com", true, nil); err != nil {
				return
			}

			select {
			case <-closed:
				return
			case <-time.After(sshPingInterval):
			}
		}
	}()

	for {
		remaining := sshSilenceLimit - conn.silence()
		if remaining <= 0 {
			logger.Warn("closing SSH connection that stopped receiving data", "silence", conn.silence().String())
			conn.Close()

			return
		}

		select {
		case <-closed:
			return
		case <-time.After(remaining):
		}
	}
}

// untilDone returns what call returns, or the context's error if ctx ends first. The call then goes on until it
// returns by itself, which for one on an SSH client is at the latest when the client is closed.
func untilDone[T any](ctx context.Context, call func() (T, error)) (T, error) {
	type result struct {
		value T
		err   error
	}

	results := make(chan result, 1)

	go func() {
		value, err := call()
		results <- result{value, err}
	}()

	select {
	case returned := <-results:
		return returned.value, returned.err
	case <-ctx.Done():
		var none T

		return none, errors.Wrap(context.Cause(ctx))
	}
}

// CopyFile copies localPath to remotePath with the given octal permissions. The file appears at
// remotePath only once all of it has arrived.
func (conn *sshConnector) CopyFile(
	ctx context.Context,
	localPath string,
	remotePath string,
	permissions string,
) error {
	conn.sshClientMu.Lock()
	sshClient := conn.sshClient
	conn.sshClientMu.Unlock()

	if sshClient == nil {
		return errors.New("not connected to remote")
	}

	pathFile, err := os.Open(localPath)
	if err != nil {
		slog.ErrorContext(ctx, "error opening file", "error", err)

		return errors.Wrap(err)
	}
	defer pathFile.Close()

	info, err := pathFile.Stat()
	if err != nil {
		return errors.Wrap(err)
	}

	sess, err := untilDone(ctx, sshClient.NewSession)
	if err != nil {
		return errors.WrapPrefix(err, "error creating SSH session to copy file")
	}
	defer sess.Close()

	slog.DebugContext(ctx, "copying file to remote", "local_path", localPath, "remote_path", remotePath)

	sess.Stdin = pathFile

	if _, err := runInSession(ctx, sess, receiveFileCommand(remotePath, permissions, info.Size())); err != nil {
		slog.ErrorContext(ctx, "error copying file", "error", err)

		return err
	}

	return nil
}

// receiveFileCommand returns the shell command that writes its stdin to remotePath. It fails and
// leaves remotePath alone unless it receives exactly size bytes, since a lost connection looks like
// the end of the file.
func receiveFileCommand(remotePath, permissions string, size int64) string {
	const script = `umask 077 && cat > "$1.partial" && size=$(wc -c < "$1.partial") && ` +
		`{ test "$size" -eq "$3" || { echo $size "of $3 bytes arrived" >&2; false; }; } && ` +
		`chmod -- "$2" "$1.partial" && mv -f -- "$1.partial" "$1"`

	return fmt.Sprintf("sh -c %s sh %s %s %d", quoteForShell(script), quoteForShell(remotePath), permissions, size)
}

// ConnectToRemoteDaemon attempts to establish a unix domain socket based gRPC connection to the daemon in the container.
func (conn *sshConnector) ConnectToRemoteDaemon(
	ctx context.Context,
	remoteBinPath string,
	remoteSocketPath string,
) (RemoteDaemonConnection, bool, error) {
	conn.sshClientMu.Lock()
	sshClient := conn.sshClient
	conn.sshClientMu.Unlock()

	if sshClient == nil {
		return nil, false, errors.New("not connected to remote")
	}

	tempDialCtx, cancelTempDial := context.WithTimeout(ctx, daemonAnswerTimeout)
	defer cancelTempDial()

	const maxInitRemoteSocketAttempts = 5

	var err error

	for i := range maxInitRemoteSocketAttempts {
		remoteConn, dialErr := sshClient.DialContext(tempDialCtx, "unix", remoteSocketPath)
		if dialErr == nil {
			clientConn, grpcErr := remoteConnToGRPCClientConn(remoteConn)
			if grpcErr != nil {
				return nil, false, errors.WrapPrefix(grpcErr, "unlikely: error turning ssh unix conn into gRPC Client Connection")
			}

			return sshRemoteDaemonConnection{clientConn, nil}, true, nil
		}

		err = dialErr

		if i+1 == maxInitRemoteSocketAttempts {
			break
		}

		var chanErr *ssh.OpenChannelError
		if errors.As(err, &chanErr) {
			//exhaustive:enforce
			switch chanErr.Reason {
			case ssh.ConnectionFailed:
				// OpenSSH answers the same when nothing listens on the socket and when
				// AllowStreamLocalForwarding is off, so only the tunnel can tell whether the daemon runs.
				remoteDaemonConn, online, tunnelErr := conn.connectViaStdioTunnel(tempDialCtx, sshClient, remoteBinPath)
				if tunnelErr != nil {
					slog.DebugContext(ctx, "remote daemon is unavailable", "error", tunnelErr)

					return nil, false, nil
				}

				return remoteDaemonConn, online, nil
			case ssh.Prohibited, ssh.UnknownChannelType:
				// Server doesn't support Unix socket forwarding.
				// Fall back to connecting via an SSH exec session.
				slog.DebugContext(ctx, "unix forwarding not supported; falling back to stdio tunnel",
					"reason", chanErr.Reason)

				return conn.connectViaStdioTunnel(tempDialCtx, sshClient, remoteBinPath)
			case ssh.ResourceShortage:
			}
		}

		if !IsCanceledError(err) {
			slog.DebugContext(ctx, "error dialing remote daemon; trying again", "error", err)
		}

		timer := time.NewTimer(time.Second)
		select {
		case <-timer.C:
		case <-tempDialCtx.Done():
			timer.Stop()

			return nil, false, errors.Wrap(context.Cause(tempDialCtx))
		}
	}

	if err != nil {
		return nil, false, err
	}

	return nil, false, errors.New("too many attempts dialing")
}

// connectViaStdioTunnel runs "graft raw" over an SSH exec session, which connects to the
// daemon's Unix socket and pipes it over stdin/stdout. This is the same approach used by the
// Docker connector and works when the SSH server doesn't support Unix socket forwarding.
func (conn *sshConnector) connectViaStdioTunnel(
	ctx context.Context,
	sshClient *ssh.Client,
	remoteBinPath string,
) (RemoteDaemonConnection, bool, error) {
	sess, err := untilDone(ctx, sshClient.NewSession)
	if err != nil {
		return nil, false, errors.WrapPrefix(err, "error creating SSH session for stdio tunnel")
	}

	stdinPipe, err := sess.StdinPipe()
	if err != nil {
		sess.Close()

		return nil, false, errors.WrapPrefix(err, "error getting stdin pipe for stdio tunnel")
	}

	stdoutPipe, err := sess.StdoutPipe()
	if err != nil {
		sess.Close()

		return nil, false, errors.WrapPrefix(err, "error getting stdout pipe for stdio tunnel")
	}

	rawCmd := QuotePathForShell(remoteBinPath) + " raw"
	if conn.identity != "" {
		rawCmd += " " + conn.identity
	}

	if _, err = untilDone(ctx, func() (struct{}, error) { return struct{}{}, sess.Start(rawCmd) }); err != nil {
		sess.Close()

		return nil, false, errors.WrapPrefix(err, "error starting raw tunnel")
	}

	// The read takes no context. Closing the session ends it.
	stopCloseOnDone := context.AfterFunc(ctx, func() { sess.Close() })

	err = readRawForwarderACK(stdoutPipe)
	if !stopCloseOnDone() {
		err = context.Cause(ctx)
	}

	if err != nil {
		sess.Close()

		return nil, false, errors.Wrap(err)
	}

	slog.DebugContext(ctx, "established stdio tunnel to remote daemon via raw forwarder")

	tunnelConn := &stdioTunnelConn{
		connIOPipe: connIOPipe{
			reader: stdoutPipe,
			writer: stdinPipe,
		},
		sess: sess,
	}

	clientConn, grpcErr := remoteConnToGRPCClientConn(tunnelConn)
	if grpcErr != nil {
		tunnelConn.Close()

		return nil, false, errors.WrapPrefix(grpcErr, "error creating gRPC client over stdio tunnel")
	}

	return sshRemoteDaemonConnection{clientConn, tunnelConn}, true, nil
}

// stdioTunnelConn wraps an SSH session's stdin/stdout as a net.Conn.
type stdioTunnelConn struct {
	connIOPipe

	sess *ssh.Session
}

func (s *stdioTunnelConn) Close() error {
	var errs []error

	if s.writer != nil {
		if err := s.writer.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	if s.sess != nil {
		if err := s.sess.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

type sshRemoteDaemonConnection struct {
	clientConn *grpc.ClientConn
	tunnelConn *stdioTunnelConn // non-nil when using stdio tunnel fallback
}

func (conn sshRemoteDaemonConnection) ClientConn() *grpc.ClientConn {
	return conn.clientConn
}

func (conn sshRemoteDaemonConnection) Close() error {
	grpcErr := conn.clientConn.Close()

	var tunnelErr error
	if conn.tunnelConn != nil {
		tunnelErr = conn.tunnelConn.Close()
	}

	return errors.Join(grpcErr, tunnelErr)
}

func (conn *sshConnector) StateFields() []any {
	conn.sshClientMu.Lock()
	sshClient := conn.sshClient
	conn.sshClientMu.Unlock()

	if sshClient == nil {
		return nil
	}

	return []any{
		"addr", sshClient.RemoteAddr(),
		"user", sshClient.User(),
	}
}

// Close ends the underlying gRPC and client connection.
func (conn *sshConnector) Close() error {
	conn.sshClientMu.Lock()
	sshClient := conn.sshClient
	conn.sshClient = nil
	conn.sshClientMu.Unlock()

	if sshClient == nil {
		return nil
	}

	if err := sshClient.Close(); err != nil {
		return errors.WrapPrefix(err, "error closing SSH client")
	}

	return nil
}

// DeinitializeRemote closes the connection. The remote daemon keeps running, because it owns the
// commands that were left running there, which a later connection can attach to again.
func (conn *sshConnector) DeinitializeRemote(_ context.Context) error {
	return conn.Close()
}

// RunOneShotCommand runs a command via the ssh client. It returns the context's error if ctx ends first, even
// while the server is not answering.
func (conn *sshConnector) RunOneShotCommand(
	ctx context.Context,
	command string,
) (string, error) {
	conn.sshClientMu.Lock()
	sshClient := conn.sshClient
	conn.sshClientMu.Unlock()

	if sshClient == nil {
		return "", errors.New("not connected to remote")
	}

	sess, err := untilDone(ctx, sshClient.NewSession)
	if err != nil {
		return "", errors.Wrap(err)
	}
	defer sess.Close()

	return runInSession(ctx, sess, command)
}

// runInSession runs a command and returns its stdout. An error has the end of all output. Startup files of the remote can
// print to stderr too.
func runInSession(ctx context.Context, sess *ssh.Session, command string) (string, error) {
	// A command that has more output waits for someone to read it, so that alone would not end it.
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	ret, err := untilDone(ctx, func() (string, error) {
		tooMuch := func() { cancel(errors.Wrap(errTooMuchOutput)) }
		stdout, stderr := commandOutput{tooMuch: tooMuch}, commandOutput{tooMuch: tooMuch}
		sess.Stdout, sess.Stderr = &stdout, &stderr

		if runErr := sess.Run(command); runErr != nil {
			return stdout.String() + stderr.String(), errors.Wrap(runErr)
		}

		return stdout.String(), nil
	})
	if err != nil {
		if ret == "" {
			return "", errors.Wrap(err)
		}

		return "", errors.WrapSuffix(err, reasonText(ret))
	}

	return ret, nil
}

// getAgentSSHSigners returns signers that an ssh-agent can provide, or none if the agent does not
// list its keys within agentTimeout. The signers use the agent connection to sign, so the returned
// func, which closes it, must only be called once they are no longer needed.
func (s *sshConnectorFactory) getAgentSSHSigners(ctx context.Context) ([]ssh.Signer, func()) {
	listCtx, cancel := context.WithTimeout(ctx, s.agentTimeout)
	defer cancel()

	sock, err := s.dialer.DialContext(listCtx, "unix", os.Getenv("SSH_AUTH_SOCK"))
	if err != nil {
		slog.ErrorContext(ctx, "error dialing ssh auth sock", "error", err)

		return nil, func() {}
	}

	closeSock := func() { sock.Close() }

	// The agent client takes no context. Closing its connection ends the listing.
	stopCloseOnDone := context.AfterFunc(listCtx, closeSock)

	agentSigners, err := agent.NewClient(sock).Signers()
	if !stopCloseOnDone() {
		err = context.Cause(listCtx)
	}

	if err != nil {
		slog.ErrorContext(ctx, "error getting ssh agent signers", "error", err)
		closeSock()

		return nil, func() {}
	}

	return agentSigners, closeSock
}

// getHomeSSHSigners returns signers for every private key in the .ssh path, whatever its name. OpenSSH
// only tries the key files that its config names.
func (s *sshConnectorFactory) getHomeSSHSigners() []ssh.Signer {
	sshPath, err := SSHPath()
	if err != nil {
		return nil
	}

	entries, err := os.ReadDir(sshPath)
	if err != nil {
		return nil
	}

	paths := make([]string, 0, len(entries))

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		paths = append(paths, filepath.Join(sshPath, entry.Name()))
	}

	return signersFromKeyFiles(slog.Default(), paths)
}

// getAllSSHSigners returns the SSH signers that can be used for the current user, without duplicates.
// The ssh config's identity files come first, since servers limit how many keys a client may try, then
// the other keys in the home directory and those of the ssh-agent. The returned func closes the
// ssh-agent connection and must only be called once the signers are no longer needed.
func (s *sshConnectorFactory) getAllSSHSigners(
	ctx context.Context, logger *slog.Logger, identityFiles []string,
) ([]ssh.Signer, func()) {
	if len(s.staticSigners) > 0 {
		return s.staticSigners, func() {}
	}

	agentSigners, closeAgent := s.getAgentSSHSigners(ctx)
	seen := map[string]bool{}

	return slices.DeleteFunc(
		slices.Concat(signersFromKeyFiles(logger, identityFiles), s.getHomeSSHSigners(), agentSigners),
		func(signer ssh.Signer) bool {
			key := string(signer.PublicKey().Marshal())
			duplicate := seen[key]
			seen[key] = true

			return duplicate
		}), closeAgent
}

// signersFromKeyFiles reads SSH private keys from the given file paths and returns signers.
func signersFromKeyFiles(logger *slog.Logger, paths []string) []ssh.Signer {
	signers := make([]ssh.Signer, 0, len(paths))

	for _, f := range paths {
		rd, err := os.ReadFile(f)
		if err != nil {
			logger.Log(context.Background(), slogLevelNoisy, "skipping identity file", "path", f, "error", err)

			continue
		}

		privKey, err := ssh.ParseRawPrivateKey(rd)
		if err != nil {
			logger.Log(context.Background(), slogLevelNoisy, "skipping identity file; failed to parse key", "path", f, "error", err)

			continue
		}

		fileSigner, err := ssh.NewSignerFromKey(privKey)
		if err != nil {
			logger.Debug("skipping identity file; failed to create signer", "path", f, "error", err)

			continue
		}

		signers = append(signers, fileSigner)
	}

	return signers
}

// proxyCommandConn wraps a connIOPipe and an exec.Cmd to provide a net.Conn
// backed by a ProxyCommand subprocess.
type proxyCommandConn struct {
	connIOPipe

	cmd       *exec.Cmd
	closeOnce sync.Once
	closeErr  error

	stderr     string
	stderrDone chan struct{} // closed once stderr is set
}

// errorOutput returns what the command wrote to stderr. It must be called after Close, and returns
// nothing if a process that the command left behind keeps stderr open.
func (p *proxyCommandConn) errorOutput() string {
	select {
	case <-p.stderrDone:
		return strings.TrimSpace(p.stderr)
	case <-time.After(time.Second):
		return ""
	}
}

func (p *proxyCommandConn) Close() error {
	p.closeOnce.Do(func() {
		var errs []error

		if p.writer != nil {
			if err := p.writer.Close(); err != nil {
				errs = append(errs, err)
			}
		}

		if p.cmd != nil && p.cmd.Process != nil {
			// Kill the entire process group so child processes are also terminated.
			//nolint:errcheck
			syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)

			// Reap the process in a goroutine to avoid blocking if child processes
			// inherited the pipes (common with ProxyCommand that spawns subprocesses).
			go func() {
				//nolint:errcheck
				p.cmd.Wait()
			}()
		}

		p.closeErr = errors.Join(errs...)
	})

	return p.closeErr
}

// dialProxyCommand spawns a ProxyCommand and returns a net.Conn using its stdin/stdout.
func dialProxyCommand(ctx context.Context, logger *slog.Logger, command string) (net.Conn, error) {
	cmd := exec.CommandContext(ctx, "sh", "-c", command)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, errors.WrapPrefix(err, "error getting stdin pipe for ProxyCommand")
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, errors.WrapPrefix(err, "error getting stdout pipe for ProxyCommand")
	}

	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return nil, errors.WrapPrefix(err, "error getting stderr pipe for ProxyCommand")
	}

	if err := cmd.Start(); err != nil {
		return nil, errors.WrapPrefix(err, "error starting ProxyCommand")
	}

	proxyConn := &proxyCommandConn{
		connIOPipe: connIOPipe{
			reader: stdout,
			writer: stdin,
		},
		cmd:        cmd,
		stderrDone: make(chan struct{}),
	}

	// Collect ProxyCommand stderr in the background for diagnostics.
	go func() {
		defer close(proxyConn.stderrDone)

		data, err := io.ReadAll(stderrPipe)
		proxyConn.stderr = string(data)

		if err != nil {
			logger.Debug("error reading ProxyCommand stderr", "error", err)

			return
		}

		if len(data) > 0 {
			logger.Debug("ProxyCommand stderr output", "stderr", string(data))
		}
	}()

	return proxyConn, nil
}
