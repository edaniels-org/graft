package graft

import (
	"context"
	"io"
	"log/slog"
	"slices"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const (
	CorrelationIDHeaderName = "co_id"
)

func (srv *Server) OOBUnaryServerInterceptor(
	ctx context.Context,
	req any,
	_ *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if ok {
		coID := md[CorrelationIDHeaderName]
		if len(coID) != 0 {
			ctx = ContextWithOOBWriter(ctx, srv.ClientOOBWriter(coID[0]))
		}
	}

	return handler(ctx, req)
}

// A clientWriter is an io.Writer used to send out-of-band (OOB) messages to clients connected to a daemon.
type clientWriter struct {
	srv  *Server
	coID string
}

func (cw clientWriter) Write(b []byte) (int, error) {
	return cw.srv.WriteOOB(cw.coID, slices.Clone(b))
}

func (srv *Server) ClientOOBWriter(coID string) io.Writer {
	return &clientWriter{srv: srv, coID: coID}
}

// WriteOOB sends a message to every listener, tagged with its intended target (coID). It never blocks. A
// listener whose buffer is full misses the message, so a stalled client holds up neither the caller nor
// the other clients.
func (srv *Server) WriteOOB(coID string, b []byte) (int, error) {
	msg := oobMessage{coID: coID, data: b}

	srv.oobListenersMu.Lock()
	defer srv.oobListenersMu.Unlock()

	for listener := range srv.oobListeners {
		select {
		case listener.messages <- msg:
		default:
			if !listener.dropped {
				listener.dropped = true

				slog.Warn("dropping out-of-band messages for a client that is not reading them")
			}
		}
	}

	return len(b), nil
}

type oobMessage struct {
	coID string
	data []byte
}

// oobListenerBuffer is how many messages a listener can fall behind by before it misses some.
const oobListenerBuffer = 1024

type oobListener struct {
	messages chan oobMessage
	// dropped is whether this listener has missed a message. Guarded by oobListenersMu.
	dropped bool
}

// listenToOOB returns a new listener that can be used to write out-of-band messages to (see: [Server.WriteOOB]).
func (srv *Server) listenToOOB() (*oobListener, func()) {
	listener := &oobListener{messages: make(chan oobMessage, oobListenerBuffer)}

	srv.oobListenersMu.Lock()
	srv.oobListeners[listener] = struct{}{}
	srv.oobListenersMu.Unlock()

	return listener, func() {
		srv.oobListenersMu.Lock()
		delete(srv.oobListeners, listener)
		srv.oobListenersMu.Unlock()
	}
}
