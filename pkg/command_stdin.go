package graft

import (
	"io"
	"log/slog"
	"time"

	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

const (
	// stdinWindow is how much stdin the client of a daemon that counts it sends without a confirmation. The daemon has room
	// for as much, so stdin that a command does not read never holds up the messages behind it. Do not change it, since
	// daemons of other versions rely on it.
	stdinWindow = 4 << 20

	// stdinChunkBytes is how much stdin is passed on at once.
	stdinChunkBytes = 32 << 10
)

// A commandStdin takes stdin for a command that has no pty, and gives it to the command. It counts it, so that a client
// whose stream broke knows where to go on.
type commandStdin struct {
	ring    *outputRing // what is not released was not given to the command yet
	start   uint64
	command io.WriteCloser
}

// newCommandStdin returns the stdin of the given command and starts passing it on until it is closed.
func newCommandStdin(command io.WriteCloser) *commandStdin {
	// The next daemon can not know what this one took for a held command. It starts at another offset, so that no client
	// takes the new count for the old one.
	start := uint64(time.Now().UnixNano()) //nolint:gosec // positive

	stdin := &commandStdin{ring: newOutputRingAt(stdinWindow, start), start: start, command: command}
	stdin.ring.setLossless()

	go stdin.forward()

	return stdin
}

// forward gives stdin to the command until stdin ends, and closes the command's stdin.
func (stdin *commandStdin) forward() {
	defer stdin.command.Close()

	//nolint:errcheck // it only ends at the end of the ring
	_ = copyFromRing(stdin.ring, stdin.start, nil, func(chunk []byte, end uint64) error {
		// The command may have closed its stdin and go on without it.
		if _, err := stdin.command.Write(chunk); err != nil {
			slog.Debug("error writing command stdin", "error", err)
		}

		stdin.ring.discard(end)

		return nil
	})
}

// sendAcks tells a client how much stdin the command was given, until stdin ends or stop is closed.
func (stdin *commandStdin) sendAcks(send func(*graftv1.RunCommandResponse) error, stop <-chan struct{}) {
	for offset, ok := stdin.ring.waitReleased(stdin.start, stop); ok; offset, ok = stdin.ring.waitReleased(offset, stop) {
		if err := send(&graftv1.RunCommandResponse{
			Data: &graftv1.RunCommandResponse_StdinAck{StdinAck: &graftv1.StdinAck{Offset: offset}},
		}); err != nil {
			return
		}
	}
}

// writeStdin takes stdin from an attached client. It drops the rest once another client is attached, or none.
func (mc *ManagedCommand) writeStdin(handle *commandAttachment, data []byte) {
	for len(data) > 0 {
		// With the lock, the offset that the next client gets counts all that was taken from this one.
		mc.mu.Lock()

		if mc.current != handle {
			mc.mu.Unlock()

			return
		}

		n, space, err := mc.stdin.ring.writeSome(data)
		mc.mu.Unlock()

		if err != nil {
			return
		}

		data = data[n:]

		if n == 0 {
			// only a client that does not wait for confirmations gets here
			select {
			case <-space:
			case <-handle.Canceled():
			}
		}
	}
}

// copyFromRing passes what is in the ring from the offset on to write, with the offset of its end. It returns io.EOF at the
// end of the ring, errOutputRingReadCanceled if stop is closed, or the error of write.
func copyFromRing(ring *outputRing, offset uint64, stop <-chan struct{}, write func(chunk []byte, end uint64) error) error {
	for {
		data, _, err := ring.ReadAt(offset, stop)
		if err != nil {
			return err
		}

		for len(data) > 0 {
			chunk := data[:min(len(data), stdinChunkBytes)]
			data = data[len(chunk):]
			offset += uint64(len(chunk))

			if err := write(chunk, offset); err != nil {
				return err
			}
		}
	}
}
