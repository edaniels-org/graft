package graft

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	"go.viam.com/test"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/agent"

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

func TestSSHConnectorUsesResolvedConfig(t *testing.T) {
	resolver := &fakeSSHConfigResolver{
		values: map[string]map[string]string{
			"myalias": {
				"Hostname":     "real.host.example.com",
				"Port":         "2222",
				"User":         "configuser",
				"ProxyCommand": "nc %h %p",
			},
		},
		allValues: map[string]map[string][]string{},
	}

	resolved, err := resolveSSHConfig(resolver, "myalias", "", "")
	test.That(t, err, test.ShouldBeNil)

	test.That(t, resolved.Hostname, test.ShouldEqual, "real.host.example.com")
	test.That(t, resolved.Port, test.ShouldEqual, "2222")
	test.That(t, resolved.User, test.ShouldEqual, "configuser")
	test.That(t, resolved.ProxyCommand, test.ShouldEqual, "nc real.host.example.com 2222")
}

func TestSSHConnectorNoProxyCommandUsesTCPPath(t *testing.T) {
	resolver := &fakeSSHConfigResolver{
		values: map[string]map[string]string{
			"myhost": {
				"Hostname": "resolved.host.com",
				"Port":     "22",
			},
		},
		allValues: map[string]map[string][]string{},
	}

	resolved, err := resolveSSHConfig(resolver, "myhost", "", "")
	test.That(t, err, test.ShouldBeNil)

	test.That(t, resolved.ProxyCommand, test.ShouldBeEmpty)
	test.That(t, resolved.Hostname, test.ShouldEqual, "resolved.host.com")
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

// serveSSH starts an SSH server with the given auth settings and returns a connector to it that
// finds no key files.
func serveSSH(t *testing.T, config *ssh.ServerConfig) *sshConnector {
	t.Helper()

	_, hostKey, err := ed25519.GenerateKey(rand.Reader)
	test.That(t, err, test.ShouldBeNil)

	hostSigner, err := ssh.NewSignerFromKey(hostKey)
	test.That(t, err, test.ShouldBeNil)
	config.AddHostKey(hostSigner)

	addr := serveConns(t, "tcp", "127.0.0.1:0", func(conn net.Conn) {
		//nolint:errcheck // the client side reports the outcome
		ssh.NewServerConn(conn, config)
	})

	return sshConnectorTo(t, addr)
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
