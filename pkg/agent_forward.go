package graft

import (
	"context"
	"net"
	"os"

	"github.com/edaniels/graft/errors"
)

// dialSSHAgent connects to the local SSH agent of the environment that the daemon was started with, until ctx ends.
func dialSSHAgent(ctx context.Context) (net.Conn, error) {
	path := os.Getenv("SSH_AUTH_SOCK")
	if path == "" {
		return nil, errors.New("the graft daemon runs without SSH_AUTH_SOCK, so it can not find the SSH agent")
	}

	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", path)
	if err != nil {
		return nil, errors.WrapPrefix(err, "the graft daemon can not reach the SSH agent")
	}

	// The agent can take as long as it likes to answer, for example until the user touches a key.
	context.AfterFunc(ctx, func() { conn.Close() })

	return conn, nil
}

// sshAgentProblem says why there is no SSH agent to forward, or returns "" if there is one.
func sshAgentProblem(ctx context.Context) string {
	conn, err := dialSSHAgent(ctx)
	if err != nil {
		return err.Error()
	}

	conn.Close()

	return ""
}

// An sshAgentConn is a connection to the local SSH agent that is made again if the agent has restarted. It is for a client
// that sends one request at a time, each with one call of Write, and reads the answer before the next.
type sshAgentConn struct {
	ctx  context.Context //nolint:containedctx // ends the attempts to connect
	conn net.Conn        // nil after an error
}

// Write sends a request, to a new agent if the last one is gone.
func (c *sshAgentConn) Write(request []byte) (int, error) {
	if c.conn != nil {
		if n, err := c.conn.Write(request); err == nil {
			return n, nil
		}

		c.Close()
	}

	conn, err := dialSSHAgent(c.ctx)
	if err != nil {
		return 0, err
	}

	c.conn = conn
	n, err := conn.Write(request)

	return n, errors.Wrap(err)
}

// Read reads from the answer to the last request.
func (c *sshAgentConn) Read(answer []byte) (int, error) {
	if c.conn == nil {
		return 0, errors.Wrap(net.ErrClosed)
	}

	n, err := c.conn.Read(answer)
	if err != nil {
		c.Close()
	}

	return n, errors.Wrap(err)
}

// Close closes the connection. A later Write makes another one.
func (c *sshAgentConn) Close() {
	if c.conn != nil {
		c.conn.Close()
		c.conn = nil
	}
}
