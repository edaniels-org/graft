package graft

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"log/slog"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.viam.com/test"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/agent"
	"golang.org/x/crypto/ssh/knownhosts"

	"github.com/edaniels/graft/errors"
)

func TestDialProxyCommandEcho(t *testing.T) {
	conn, err := dialProxyCommand(context.Background(), slog.Default(), "cat")
	test.That(t, err, test.ShouldBeNil)

	msg := []byte("hello proxy")
	n, err := conn.Write(msg)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, n, test.ShouldEqual, len(msg))

	buf := make([]byte, 64)
	n, err = conn.Read(buf)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(buf[:n]), test.ShouldEqual, "hello proxy")

	err = conn.Close()
	test.That(t, err, test.ShouldBeNil)
}

func TestDialProxyCommandClose(t *testing.T) {
	conn, err := dialProxyCommand(context.Background(), slog.Default(), "cat")
	test.That(t, err, test.ShouldBeNil)

	pConn, ok := conn.(*proxyCommandConn)
	test.That(t, ok, test.ShouldBeTrue)

	pid := pConn.cmd.Process.Pid

	err = conn.Close()
	test.That(t, err, test.ShouldBeNil)

	// Wait for the process to be reaped by polling with a channel-based timeout.
	done := make(chan struct{})

	go func() {
		for syscall.Kill(pid, 0) == nil {
			// Yield to allow the background reaper goroutine to run.
			runtime.Gosched()
		}

		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		test.That(t, "process still alive after Close()", test.ShouldBeEmpty)
	}
}

// serveConns accepts connections on a new listener and hands each to serve until the test ends.
func serveConns(t *testing.T, network, address string, serve func(net.Conn)) net.Addr {
	t.Helper()

	listener, err := net.Listen(network, address) //nolint:noctx
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(func() { listener.Close() })

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}

			t.Cleanup(func() { conn.Close() })

			go serve(conn)
		}
	}()

	return listener.Addr()
}

// serveAgent points SSH_AUTH_SOCK at a new agent socket served by serve.
func serveAgent(t *testing.T, serve func(net.Conn)) {
	t.Helper()

	dir, err := os.MkdirTemp("/tmp", "graft-agent-") //nolint:usetesting // unix socket paths are length limited
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(func() { os.RemoveAll(dir) })

	sockPath := filepath.Join(dir, "agent.sock")
	serveConns(t, "unix", sockPath, serve)
	t.Setenv("SSH_AUTH_SOCK", sockPath)
}

func newTestSSHKey(t *testing.T) ssh.Signer {
	t.Helper()

	_, key, err := ed25519.GenerateKey(rand.Reader)
	test.That(t, err, test.ShouldBeNil)

	signer, err := ssh.NewSignerFromKey(key)
	test.That(t, err, test.ShouldBeNil)

	return signer
}

// serveSSH starts an SSH server with the given auth settings and returns a connector to it that
// finds no key files and trusts its host key.
func serveSSH(t *testing.T, config *ssh.ServerConfig) *sshConnector {
	t.Helper()

	hostKey := newTestSSHKey(t)
	config.AddHostKey(hostKey)

	addr := serveConns(t, "tcp", "127.0.0.1:0", func(conn net.Conn) {
		//nolint:errcheck // the client side reports the outcome
		ssh.NewServerConn(conn, config)
	})
	conn := sshConnectorTo(t, addr)
	writeKnownHosts(t, knownhosts.Line([]string{addr.String()}, hostKey.PublicKey()))

	return conn
}

// writeKnownHosts replaces the known_hosts file in HOME and returns its path.
func writeKnownHosts(t *testing.T, content string) string {
	t.Helper()

	path := filepath.Join(os.Getenv("HOME"), ".ssh", "known_hosts")
	test.That(t, os.MkdirAll(filepath.Dir(path), 0o700), test.ShouldBeNil)
	test.That(t, os.WriteFile(path, []byte(content), 0o600), test.ShouldBeNil)

	return path
}

func sshConnectorTo(t *testing.T, addr net.Addr) *sshConnector {
	t.Helper()
	t.Setenv("HOME", t.TempDir())

	factory := &sshConnectorFactory{
		sshConfigLookup: &fakeSSHConfigResolver{},
		agentTimeout:    defaultAgentTimeout,
	}

	conn, ok := factory.newSSHConnector(
		&url.URL{Scheme: sshSchemeName, User: url.User("someone"), Host: addr.String()}, "").(*sshConnector)
	test.That(t, ok, test.ShouldBeTrue)
	t.Cleanup(func() { conn.Close() })

	return conn
}

// initializeWithin fails the test when InitializeRemote does not return shortly after ctx ends.
func initializeWithin(ctx context.Context, t *testing.T, conn *sshConnector) error {
	t.Helper()

	result := make(chan error, 1)

	go func() {
		_, err := conn.InitializeRemote(ctx)
		result <- err
	}()

	select {
	case err := <-result:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("InitializeRemote did not return")

		return nil
	}
}

func TestSSHInitializeReplacesEarlierConnection(t *testing.T) {
	t.Setenv("SSH_AUTH_SOCK", "")

	conn := serveSSH(t, &ssh.ServerConfig{NoClientAuth: true})
	test.That(t, initializeWithin(t.Context(), t, conn), test.ShouldBeNil)

	first := conn.sshClient
	test.That(t, initializeWithin(t.Context(), t, conn), test.ShouldBeNil)

	// Returns once the connection is closed.
	test.That(t, first.Wait(), test.ShouldNotBeNil)
	test.That(t, conn.sshClient, test.ShouldNotEqual, first)
}

func TestSSHInitializeReportsProxyCommandOutput(t *testing.T) {
	t.Setenv("SSH_AUTH_SOCK", "")
	t.Setenv("HOME", t.TempDir())

	factory := &sshConnectorFactory{
		sshConfigLookup: &fakeSSHConfigResolver{values: map[string]map[string]string{
			"h": {"ProxyCommand": "echo 'Host key verification failed.' >&2"},
		}},
	}
	_, err := factory.newSSHConnector(&url.URL{Host: "h"}, "").InitializeRemote(t.Context())
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, "ProxyCommand: Host key verification failed.")
	test.That(t, err.Error(), test.ShouldContainSubstring, "run: ssh -o ControlPath=none 'h' true")
}

// TestSSHConnectToRemoteDaemonWithoutUnixForwarding covers an OpenSSH server with
// AllowStreamLocalForwarding off, which refuses a socket as if nothing listened on it.
func TestSSHConnectToRemoteDaemonWithoutUnixForwarding(t *testing.T) {
	t.Setenv("SSH_AUTH_SOCK", "")

	for _, rawOutput := range []string{"ACK", ""} {
		config := &ssh.ServerConfig{NoClientAuth: true}
		hostKey := newTestSSHKey(t)
		config.AddHostKey(hostKey)

		//nolint:errcheck // the client side reports the outcome
		addr := serveConns(t, "tcp", "127.0.0.1:0", func(conn net.Conn) {
			_, channels, requests, err := ssh.NewServerConn(conn, config)
			if err != nil {
				return
			}

			go ssh.DiscardRequests(requests)

			for newChannel := range channels {
				if newChannel.ChannelType() != "session" {
					newChannel.Reject(ssh.ConnectionFailed, "open failed")

					continue
				}

				channel, channelRequests, err := newChannel.Accept()
				if err != nil {
					return
				}

				(<-channelRequests).Reply(true, nil)
				channel.Write([]byte(rawOutput))

				if rawOutput == "" {
					channel.Close()
				}
			}
		})
		conn := sshConnectorTo(t, addr)
		writeKnownHosts(t, knownhosts.Line([]string{addr.String()}, hostKey.PublicKey()))
		test.That(t, initializeWithin(t.Context(), t, conn), test.ShouldBeNil)

		remoteConn, online, err := conn.ConnectToRemoteDaemon(t.Context(), "/graft", "/graftd.sock")
		test.That(t, err, test.ShouldBeNil)
		test.That(t, online, test.ShouldEqual, rawOutput != "")

		if online {
			test.That(t, remoteConn.Close(), test.ShouldBeNil)
		}
	}
}

func TestSSHInitializeSkipsUnresponsiveAgent(t *testing.T) {
	serveAgent(t, func(net.Conn) {})

	conn := serveSSH(t, &ssh.ServerConfig{NoClientAuth: true})
	conn.scheme.agentTimeout = 50 * time.Millisecond

	test.That(t, initializeWithin(t.Context(), t, conn), test.ShouldBeNil)
}

func TestSSHInitializeAuthenticatesWithAgentKey(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	test.That(t, err, test.ShouldBeNil)

	keyring := agent.NewKeyring()
	test.That(t, keyring.Add(agent.AddedKey{PrivateKey: key}), test.ShouldBeNil)

	agentClosed := make(chan struct{})

	serveAgent(t, func(conn net.Conn) {
		//nolint:errcheck // ends with the connection
		agent.ServeAgent(keyring, conn)
		close(agentClosed)
	})

	conn := serveSSH(t, &ssh.ServerConfig{
		PublicKeyCallback: func(ssh.ConnMetadata, ssh.PublicKey) (*ssh.Permissions, error) {
			return &ssh.Permissions{}, nil
		},
	})

	test.That(t, initializeWithin(t.Context(), t, conn), test.ShouldBeNil)

	select {
	case <-agentClosed:
	case <-time.After(5 * time.Second):
		t.Fatal("agent connection was left open")
	}
}

// stalledSignAgent lists its keys but never finishes signing, like an agent waiting on a
// confirmation nobody gives.
type stalledSignAgent struct {
	agent.Agent
}

func (stalledSignAgent) Sign(ssh.PublicKey, []byte) (*ssh.Signature, error) {
	select {}
}

func TestSSHInitializeEndsWithContext(t *testing.T) {
	t.Run("server never answers", func(t *testing.T) {
		t.Setenv("SSH_AUTH_SOCK", "")

		conn := sshConnectorTo(t, serveConns(t, "tcp", "127.0.0.1:0", func(net.Conn) {}))

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()

		test.That(t, errors.Is(initializeWithin(ctx, t, conn), context.DeadlineExceeded), test.ShouldBeTrue)
	})

	t.Run("agent never signs", func(t *testing.T) {
		_, key, err := ed25519.GenerateKey(rand.Reader)
		test.That(t, err, test.ShouldBeNil)

		keyring := agent.NewKeyring()
		test.That(t, keyring.Add(agent.AddedKey{PrivateKey: key}), test.ShouldBeNil)

		serveAgent(t, func(conn net.Conn) {
			//nolint:errcheck // ends with the connection
			agent.ServeAgent(stalledSignAgent{keyring}, conn)
		})

		conn := serveSSH(t, &ssh.ServerConfig{
			PublicKeyCallback: func(ssh.ConnMetadata, ssh.PublicKey) (*ssh.Permissions, error) {
				return &ssh.Permissions{}, nil
			},
		})

		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()

		test.That(t, errors.Is(initializeWithin(ctx, t, conn), context.DeadlineExceeded), test.ShouldBeTrue)
	})
}

// serveSSHCommands runs every command a client sends in a shell, as sshd does.
func serveSSHCommands(t *testing.T) *sshConnector {
	t.Helper()

	_, key, err := ed25519.GenerateKey(rand.Reader)
	test.That(t, err, test.ShouldBeNil)

	signer, err := ssh.NewSignerFromKey(key)
	test.That(t, err, test.ShouldBeNil)

	config := &ssh.ServerConfig{NoClientAuth: true}
	config.AddHostKey(signer)

	conn := sshConnectorTo(t, serveConns(t, "tcp", "127.0.0.1:0", func(netConn net.Conn) {
		_, sessions, requests, serveErr := ssh.NewServerConn(netConn, config)
		if serveErr != nil {
			return
		}

		go ssh.DiscardRequests(requests)

		for session := range sessions {
			//nolint:errcheck // the client side reports the outcome
			channel, channelRequests, _ := session.Accept()

			for request := range channelRequests {
				var command struct{ Text string }

				//nolint:errcheck // the client side reports the outcome
				ssh.Unmarshal(request.Payload, &command)
				request.Reply(true, nil) //nolint:errcheck

				shell := exec.Command("bash", "-c", command.Text) //nolint:gosec,noctx
				shell.Stdin, shell.Stdout, shell.Stderr = channel, channel, channel.Stderr()

				var status struct{ Code uint32 }
				if shell.Run() != nil {
					status.Code = 1
				}

				channel.SendRequest("exit-status", false, ssh.Marshal(status)) //nolint:errcheck
				channel.Close()
			}
		}
	}))
	conn.scheme.staticSigners = []ssh.Signer{signer}
	writeKnownHosts(t, knownhosts.Line([]string{conn.destURL.Host}, signer.PublicKey()))

	_, err = conn.InitializeRemote(t.Context())
	test.That(t, err, test.ShouldBeNil)

	return conn
}

// A server that never answers would otherwise keep graft connect, and with it the lock of the daemon, forever.
func TestSSHCommandEndsWithContext(t *testing.T) {
	t.Setenv("SSH_AUTH_SOCK", "")

	for name, serve := range map[string]func(ssh.NewChannel){
		"session not opened": func(ssh.NewChannel) {},
		"command not answered": func(session ssh.NewChannel) {
			session.Accept() //nolint:errcheck // the client side reports the outcome
		},
		"command never ends": func(session ssh.NewChannel) {
			_, requests, err := session.Accept()
			if err != nil {
				return
			}

			for request := range requests {
				request.Reply(true, nil) //nolint:errcheck // the client side reports the outcome
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			config := &ssh.ServerConfig{NoClientAuth: true}
			hostKey := newTestSSHKey(t)
			config.AddHostKey(hostKey)

			addr := serveConns(t, "tcp", "127.0.0.1:0", func(netConn net.Conn) {
				_, sessions, requests, err := ssh.NewServerConn(netConn, config)
				if err != nil {
					return
				}

				go ssh.DiscardRequests(requests)

				for session := range sessions {
					go serve(session)
				}
			})
			conn := sshConnectorTo(t, addr)
			writeKnownHosts(t, knownhosts.Line([]string{addr.String()}, hostKey.PublicKey()))
			test.That(t, initializeWithin(t.Context(), t, conn), test.ShouldBeNil)

			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()

			done := make(chan error, 1)

			go func() {
				_, err := conn.RunOneShotCommand(ctx, "uname")
				done <- err
			}()

			select {
			case err := <-done:
				test.That(t, errors.Is(err, context.DeadlineExceeded), test.ShouldBeTrue)
			case <-time.After(5 * time.Second):
				test.That(t, "command still running", test.ShouldBeEmpty)
			}

			test.That(t, conn.Close(), test.ShouldBeNil)
		})
	}
}

func TestSSHCommandWithEndlessOutput(t *testing.T) {
	conn := serveSSHCommands(t)

	output, err := conn.RunOneShotCommand(t.Context(), "echo out; echo err >&2")
	test.That(t, err, test.ShouldBeNil)
	test.That(t, output, test.ShouldEqual, "out\n")

	_, err = conn.RunOneShotCommand(t.Context(), "exec yes")
	test.That(t, errors.Is(err, errTooMuchOutput), test.ShouldBeTrue)
	test.That(t, len(err.Error()), test.ShouldBeLessThan, 2*maxReasonLength)

	_, err = conn.RunOneShotCommand(t.Context(), "yes | head -c 100000; echo why; exit 3")
	test.That(t, err.Error(), test.ShouldEndWith, "y\nwhy\n")
	test.That(t, len(err.Error()), test.ShouldBeLessThan, 2*maxReasonLength)

	// Copying a file ends with chmod.
	tools := t.TempDir()
	test.That(t, os.WriteFile(filepath.Join(tools, "chmod"), []byte("#!/bin/sh\nexec yes\n"), 0o700), test.ShouldBeNil) //nolint:gosec
	t.Setenv("PATH", tools+":"+os.Getenv("PATH"))

	err = conn.CopyFile(t.Context(), filepath.Join(tools, "chmod"), filepath.Join(tools, "copy"), "700")
	test.That(t, errors.Is(err, errTooMuchOutput), test.ShouldBeTrue)
}

func TestSSHCopyFileTakesRemotePathLiterally(t *testing.T) {
	conn := serveSSHCommands(t)

	source := filepath.Join(t.TempDir(), "source")
	test.That(t, os.WriteFile(source, []byte("contents"), 0o600), test.ShouldBeNil)

	for _, dir := range []string{"$(echo x)", "`echo x`", "$HOME", `a "b" 'c' \d`, "-tab\tnewline\n*"} {
		t.Run(dir, func(t *testing.T) {
			remotePath := filepath.Join(t.TempDir(), dir, "graft")
			test.That(t, os.Mkdir(filepath.Dir(remotePath), 0o700), test.ShouldBeNil)

			test.That(t, conn.CopyFile(t.Context(), source, remotePath, "700"), test.ShouldBeNil)

			copied, err := os.ReadFile(remotePath)
			test.That(t, err, test.ShouldBeNil)
			test.That(t, string(copied), test.ShouldEqual, "contents")

			info, err := os.Stat(remotePath)
			test.That(t, err, test.ShouldBeNil)
			test.That(t, info.Mode().Perm(), test.ShouldEqual, os.FileMode(0o700))
		})
	}
}

func TestSSHCopyFileSaysHowMuchArrived(t *testing.T) {
	conn := serveSSHCommands(t)
	tools := t.TempDir()
	cat := filepath.Join(tools, "cat")
	test.That(t, os.WriteFile(cat, []byte("#!/bin/sh\nexec head -c 3\n"), 0o700), test.ShouldBeNil) //nolint:gosec // must be executable
	t.Setenv("PATH", tools+":"+os.Getenv("PATH"))

	source := filepath.Join(tools, "source")
	test.That(t, os.WriteFile(source, []byte("contents"), 0o600), test.ShouldBeNil)

	err := conn.CopyFile(t.Context(), source, filepath.Join(tools, "copy"), "700")
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldEndWith, "3 of 8 bytes arrived\n")
}

func TestReceiveFileCommandKeepsFileWhenCopyIsCutShort(t *testing.T) {
	remotePath := filepath.Join(t.TempDir(), "graft")
	test.That(t, os.WriteFile(remotePath, []byte("old"), 0o600), test.ShouldBeNil)

	receive := exec.CommandContext(t.Context(), "bash", "-c", receiveFileCommand(remotePath, "700", 100)) //nolint:gosec
	receive.Stdin = strings.NewReader("only part of the new file")
	test.That(t, receive.Run(), test.ShouldNotBeNil)

	kept, err := os.ReadFile(remotePath)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(kept), test.ShouldEqual, "old")
}
