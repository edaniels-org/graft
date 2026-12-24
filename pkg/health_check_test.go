package graft

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"log/slog"
	"net"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"go.viam.com/test"
	"golang.org/x/crypto/ssh"
	"google.golang.org/grpc"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// queuedConn is a net.Conn whose writes return at once and are delivered in order, except while the
// test holds the turn.
type queuedConn struct {
	net.Conn

	queue chan []byte
}

func newQueuedConn(ctx context.Context, conn net.Conn, turn chan struct{}) queuedConn {
	queued := queuedConn{conn, make(chan []byte, 10_000)}

	go func() {
		for {
			select {
			case data := <-queued.queue:
				turn <- struct{}{}

				conn.Write(data) //nolint:errcheck // the reader sees the closed connection

				<-turn
			case <-ctx.Done():
				return
			}
		}
	}()

	return queued
}

func (c queuedConn) Write(p []byte) (int, error) {
	c.queue <- slices.Clone(p)

	return len(p), nil
}

// singleConnListener accepts one connection and then waits to be closed.
type singleConnListener struct {
	conns chan net.Conn
}

func (l singleConnListener) Accept() (net.Conn, error) {
	conn, ok := <-l.conns
	if !ok {
		return nil, net.ErrClosed
	}

	return conn, nil
}

func (l singleConnListener) Close() error {
	close(l.conns)

	return nil
}

func (l singleConnListener) Addr() net.Addr { return &net.UnixAddr{} }

// slowStatusServer answers health checks after a delay and echoes sync streams.
type slowStatusServer struct {
	graftv1.UnimplementedGraftServiceServer

	statusDelay time.Duration
}

func (s slowStatusServer) Status(ctx context.Context, _ *graftv1.StatusRequest) (*graftv1.StatusResponse, error) {
	select {
	case <-time.After(s.statusDelay):
	case <-ctx.Done():
		// The client can still get an answer at the moment of its deadline.
		return nil, ctx.Err() //nolint:wrapcheck // test fake
	}

	return &graftv1.StatusResponse{Healthy: true}, nil
}

func (slowStatusServer) SyncFilesToConnectionProtocol(
	stream graftv1.GraftService_SyncFilesToConnectionProtocolServer,
) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			return errors.Wrap(err)
		}

		if err := stream.Send(&graftv1.SyncFilesToConnectionProtocolResponse{Data: req.GetData()}); err != nil {
			return errors.Wrap(err)
		}
	}
}

// dialPipedSSH returns a gRPC client that reaches server through an SSH connection. The remote end
// sends nothing while the test holds the turn.
func dialPipedSSH(t *testing.T, server *grpc.Server, turn chan struct{}) *grpc.ClientConn {
	t.Helper()

	_, key, err := ed25519.GenerateKey(rand.Reader)
	test.That(t, err, test.ShouldBeNil)

	signer, err := ssh.NewSignerFromKey(key)
	test.That(t, err, test.ShouldBeNil)

	serverConfig := &ssh.ServerConfig{NoClientAuth: true}
	serverConfig.AddHostKey(signer)

	localEnd, remoteEnd := net.Pipe()
	listener := singleConnListener{conns: make(chan net.Conn, 1)}

	go func() {
		_, channels, requests, serveErr := ssh.NewServerConn(newQueuedConn(t.Context(), remoteEnd, turn), serverConfig)
		if serveErr != nil {
			return
		}

		go ssh.DiscardRequests(requests)

		for newChannel := range channels {
			channel, channelRequests, acceptErr := newChannel.Accept()
			if acceptErr != nil {
				return
			}

			go ssh.DiscardRequests(channelRequests)

			listener.conns <- connIOPipe{reader: channel, writer: channel}
		}
	}()

	go server.Serve(listener) //nolint:errcheck // ends with the listener

	watchedConn := newReceiveWatchedConn(localEnd)

	sshConn, channels, requests, err := ssh.NewClientConn(
		watchedConn, "", &ssh.ClientConfig{HostKeyCallback: ssh.FixedHostKey(signer.PublicKey())})
	test.That(t, err, test.ShouldBeNil)

	client := ssh.NewClient(sshConn, channels, requests)

	go closeWhenSilent(slog.Default(), client, watchedConn)

	remoteConn, err := client.Dial("unix", "/daemon.sock")
	test.That(t, err, test.ShouldBeNil)

	clientConn, err := remoteConnToGRPCClientConn(remoteConn)
	test.That(t, err, test.ShouldBeNil)

	t.Cleanup(func() {
		client.Close()
		clientConn.Close()
		server.Stop()
	})

	return clientConn
}

func TestHealthCheckReconnectsOnlyDeadConnections(t *testing.T) {
	for name, tc := range map[string]struct {
		statusDelay   time.Duration
		stall         time.Duration
		wantReconnect bool
	}{
		"slow answers":               {statusDelay: 45 * time.Second},
		"daemon that never answers":  {statusDelay: time.Hour, wantReconnect: true},
		"network stall that ends":    {stall: 20 * time.Second},
		"network that stays stalled": {stall: 45 * time.Second, wantReconnect: true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := grpc.NewServer()
				graftv1.RegisterGraftServiceServer(server, slowStatusServer{statusDelay: tc.statusDelay})

				turn := make(chan struct{}, 1)
				clientConn := dialPipedSSH(t, server, turn)

				// The gate keeps a reconnect in progress, so the state shows that one started.
				daemon := newTestDaemon(t, &mockReconnectConnector{initGate: make(chan struct{})})
				test.That(t, daemon.remoteConn.Close(), test.ShouldBeNil)
				daemon.remoteConn = &mockRemoteDaemonConnection{clientConn: clientConn}

				syncStream, err := graftv1.NewGraftServiceClient(clientConn).SyncFilesToConnectionProtocol(t.Context())
				test.That(t, err, test.ShouldBeNil)

				mgr := &ConnectionManager{daemons: map[string]*remoteDaemon{"test": daemon}}
				go mgr.Run(t.Context())

				<-time.After(3 * time.Second)

				if tc.stall > 0 {
					turn <- struct{}{}

					<-time.After(tc.stall)
					<-turn
				}

				<-time.After(70 * time.Second)

				state, _ := daemon.State()

				if tc.wantReconnect {
					test.That(t, state, test.ShouldEqual, ConnectionStateReconnecting)

					return
				}

				test.That(t, state, test.ShouldEqual, ConnectionStateConnected)

				err = syncStream.Send(&graftv1.SyncFilesToConnectionProtocolRequest{Data: []byte("still syncing")})
				test.That(t, err, test.ShouldBeNil)

				resp, err := syncStream.Recv()
				test.That(t, err, test.ShouldBeNil)
				test.That(t, string(resp.GetData()), test.ShouldEqual, "still syncing")
			})
		})
	}
}
