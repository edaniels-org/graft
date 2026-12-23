package graft

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/client"
	"go.viam.com/test"
)

// dockerOutputFrame returns data framed the way docker multiplexes exec output.
func dockerOutputFrame(stream stdcopy.StdType, data string) []byte {
	header := binary.BigEndian.AppendUint32([]byte{byte(stream), 0, 0, 0}, uint32(len(data))) //nolint:gosec // short test data

	return append(header, data...)
}

func TestDockerRunningCommandStderrBeforePID(t *testing.T) {
	// Docker copies stdout and stderr independently, so stderr can overtake the PID on stdout.
	output := bytes.Join([][]byte{
		dockerOutputFrame(stdcopy.Stderr, "sh: 1: kill: No such process\n"),
		dockerOutputFrame(stdcopy.Stdout, "123\n"),
		dockerOutputFrame(stdcopy.Stdout, "output"),
	}, nil)

	near, far := net.Pipe()

	t.Cleanup(func() { near.Close() })
	t.Cleanup(func() { far.Close() })

	var (
		cmd     *DockerRunningCommand
		err     error
		started = make(chan struct{})
	)

	go func() {
		defer close(started)

		cmd, err = NewDockerRunningCommand(
			client.HijackedResponse{Conn: near, Reader: bufio.NewReader(bytes.NewReader(output))},
			func() (client.ExecInspectResult, error) { return client.ExecInspectResult{ExitCode: 1}, nil },
			nil, nil, noopWriteCloser{io.Discard}, true)
	}()

	select {
	case <-started:
		test.That(t, err, test.ShouldBeNil)
		test.That(t, cmd.pid, test.ShouldEqual, "123")

		stdout, err := io.ReadAll(cmd.Stdout())
		test.That(t, err, test.ShouldBeNil)
		test.That(t, string(stdout), test.ShouldEqual, "output")

		stderr, err := io.ReadAll(cmd.Stderr())
		test.That(t, err, test.ShouldBeNil)
		test.That(t, string(stderr), test.ShouldEqual, "sh: 1: kill: No such process\n")

		exitStatus, err := cmd.Wait()
		test.That(t, err, test.ShouldBeNil)
		test.That(t, exitStatus, test.ShouldEqual, 1)
	case <-time.After(10 * time.Second):
		t.Fatal("blocked waiting for the PID")
	}
}
