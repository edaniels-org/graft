package graft

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/edaniels/graft/errors"
)

// A command holder is a small process, graft's own binary run as
// `graft command-holder`, that owns one kept managed command for the remote
// daemon. It is the command's parent, holds its pty or pipes, drains its
// output into its own ring buffers, and serves a unix socket. It runs in its
// own session, so the daemon can exit, crash, or be replaced by another
// version while the command keeps running, and the next daemon adopts every
// live holder it finds in its holder directory.
//
// Each holder has three files in the holder directory, named by command id.
// <id>.json is the holderState, written once the socket listens, <id>.sock is
// the socket, and <id>.log is the holder's own stderr. The holder removes them
// when it exits.
//
// The socket protocol is a sequence of frames, each a type byte, a big-endian
// uint32 payload length, and the payload. Both sides ignore frame types they
// do not know and JSON fields they do not know, so frames and fields can be
// added without a version bump. holderProtocolVersion changes only for an
// incompatible change, and a daemon adopts only holders that speak its
// version.
//
//	daemon to holder   H hello (holderHello JSON), I stdin bytes, W window
//	                   size (rows, cols as big-endian uint16), X exit
//	                   received (the holder may exit)
//
// The daemon signals the command's process group itself, so a stdin backlog
// in the holder cannot delay a kill.
//	holder to daemon   H welcome (holderWelcome JSON), O stdout and E stderr
//	                   (big-endian uint64 absolute offset, then the bytes),
//	                   Z exit (holderExit JSON, sent after all output)
//
// A holder serves one daemon connection at a time, and a new connection
// replaces the previous one.

const (
	// CommandHolderSubcommand is the argv[1] that runs graft as a command holder.
	CommandHolderSubcommand = "command-holder"

	// holderProtocolVersion is the holder socket protocol version.
	holderProtocolVersion = 1

	// holderMaxFramePayload bounds one frame's payload so a corrupt length
	// cannot make either side allocate unbounded memory.
	holderMaxFramePayload = 4 << 20

	// holderMaxStdinChunk is the largest stdin payload sent in one frame.
	holderMaxStdinChunk = 64 << 10

	// holderHandshakeTimeout bounds how long either side waits for the other's
	// hello.
	holderHandshakeTimeout = 10 * time.Second
)

// holderFrameType is the first byte of a holder protocol frame.
type holderFrameType byte

const (
	holderFrameHello   holderFrameType = 'H'
	holderFrameStdin   holderFrameType = 'I'
	holderFrameResize  holderFrameType = 'W'
	holderFrameExitAck holderFrameType = 'X'
	// holderFrameSignaled tells the holder that the daemon signaled the command. Older holders ignore it.
	holderFrameSignaled holderFrameType = 'S'
	holderFrameStdout   holderFrameType = 'O'
	holderFrameStderr   holderFrameType = 'E'
	holderFrameExit     holderFrameType = 'Z'
)

// holderHello is the daemon's first frame, with the protocol version it speaks and
// the absolute output offsets it wants output from.
type holderHello struct {
	Version      int    `json:"version"`
	StdoutOffset uint64 `json:"stdoutOffset"`
	StderrOffset uint64 `json:"stderrOffset"`
}

// holderWelcome is the holder's reply to a hello, with its protocol version, the
// command's pid, and the offsets output will actually start from (the
// requested ones, raised to the earliest the holder still retains).
type holderWelcome struct {
	Version      int    `json:"version"`
	PID          int    `json:"pid"`
	StdoutOffset uint64 `json:"stdoutOffset"`
	StderrOffset uint64 `json:"stderrOffset"`
}

// holderExit reports how the held command ended.
type holderExit struct {
	Status int           `json:"status"`
	Error  string        `json:"error,omitempty"`
	Rest   []groupMember `json:"rest"` // see ManagedCommand.rest
}

// holderLaunch is what the daemon sends a new holder on stdin, the command
// line to run and how to wire it.
type holderLaunch struct {
	Argv           []string `json:"argv"`
	ExtraEnv       []string `json:"extraEnv"`
	Pty            bool     `json:"pty"`
	Rows           int64    `json:"rows,omitempty"`
	Cols           int64    `json:"cols,omitempty"`
	RedirectStdout bool     `json:"redirectStdout"`
	RedirectStderr bool     `json:"redirectStderr"`
	Display        string   `json:"display"`
	CWD            string   `json:"cwd"`
	StartedAtUnix  int64    `json:"startedAtUnix"` // the start time the daemon lists
	Name           string   `json:"name,omitempty"`
}

// holderState is a holder's <id>.json file, which a daemon reads to find and
// list the holder's command.
type holderState struct {
	Version       int    `json:"version"`
	ID            string `json:"id"`
	HolderPID     int    `json:"holderPid"`
	PID           int    `json:"pid"`
	Display       string `json:"display"`
	CWD           string `json:"cwd"`
	Pty           bool   `json:"pty"`
	StartedAtUnix int64  `json:"startedAtUnix"`
	Name          string `json:"name,omitempty"`
	SpawnID       string `json:"spawnId"` // see spawnIDEnv
	Started       string `json:"started"` // see LocalRunningCommand.started
}

// holderFiles are the paths of one holder's files.
type holderFiles struct {
	state  string
	socket string
	log    string
}

// commandHolderFiles returns the file paths of the holder for a command id.
func commandHolderFiles(dir, id string) holderFiles {
	return holderFiles{
		state:  filepath.Join(dir, id+".json"),
		socket: filepath.Join(dir, id+".sock"),
		log:    filepath.Join(dir, id+".log"),
	}
}

// removeHolderFiles deletes a holder's files.
func removeHolderFiles(files holderFiles) {
	for _, path := range []string{files.state, files.socket, files.log} {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			slog.Debug("error removing command holder file", "path", path, "error", err)
		}
	}
}

// writeHolderFrame writes one frame.
func writeHolderFrame(writer io.Writer, frameType holderFrameType, payload []byte) error {
	frame := make([]byte, 5, 5+len(payload))
	frame[0] = byte(frameType)
	binary.BigEndian.PutUint32(frame[1:], uint32(len(payload))) //nolint:gosec // bounded by holderMaxFramePayload
	frame = append(frame, payload...)

	_, err := writer.Write(frame)

	return errors.Wrap(err)
}

// readHolderFrame reads one frame. It returns an error for a payload longer
// than holderMaxFramePayload.
func readHolderFrame(reader *bufio.Reader) (holderFrameType, []byte, error) {
	var header [5]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return 0, nil, errors.Wrap(err)
	}

	size := binary.BigEndian.Uint32(header[1:])
	if size > holderMaxFramePayload {
		return 0, nil, errors.Errorf("command holder frame of %d bytes exceeds the limit", size)
	}

	payload := make([]byte, size)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return 0, nil, errors.Wrap(err)
	}

	return holderFrameType(header[0]), payload, nil
}

// holderOutputPayload encodes an output frame payload.
func holderOutputPayload(offset uint64, data []byte) []byte {
	payload := make([]byte, 8, 8+len(data))
	binary.BigEndian.PutUint64(payload, offset)

	return append(payload, data...)
}

// CommandHolderMain runs graft as a command holder (args follow the
// subcommand) and returns the process exit code.
func CommandHolderMain(args []string) int {
	flags := flag.NewFlagSet(CommandHolderSubcommand, flag.ContinueOnError)
	dir := flags.String("dir", "", "holder directory")
	id := flags.String("id", "", "command id")

	if err := flags.Parse(args); err != nil || *dir == "" || *id == "" {
		fmt.Fprintln(os.Stderr, "usage: graft command-holder --dir <dir> --id <id>")

		return 2
	}

	if err := runCommandHolder(*dir, *id, os.Stdin, os.Stdout); err != nil {
		slog.Error("command holder failed", "id", *id, "error", err)

		return 1
	}

	return 0
}

// runCommandHolder reads a holderLaunch from launchReader, starts the command,
// writes "ok" (or "error: <reason>") and a newline to ready once its socket
// and state file exist, and serves daemons until one confirms it received the
// command's exit.
func runCommandHolder(dir, id string, launchReader io.Reader, ready io.WriteCloser) error {
	holder, err := startCommandHolder(dir, id, launchReader)
	if err != nil {
		fmt.Fprintf(ready, "error: %s\n", err)
		ready.Close()

		return err
	}

	fmt.Fprintln(ready, "ok")
	ready.Close()

	go holder.acceptConnections()

	<-holder.exitAcked

	holder.listener.Close()
	removeHolderFiles(holder.files)

	return nil
}

// A commandHolder is the running state of a command holder process.
type commandHolder struct {
	managed  *ManagedCommand
	listener net.Listener
	files    holderFiles

	exitAcked     chan struct{}
	exitAckedOnce sync.Once
}

// startCommandHolder starts the launched command under a single-command
// registry (which drains its output and reaps it), listens on the holder
// socket, and writes the state file.
func startCommandHolder(dir, id string, launchReader io.Reader) (*commandHolder, error) {
	launchJSON, err := io.ReadAll(launchReader)
	if err != nil {
		return nil, errors.WrapPrefix(err, "error reading launch spec")
	}

	var launch holderLaunch
	if unmarshalErr := json.Unmarshal(launchJSON, &launch); unmarshalErr != nil {
		return nil, errors.WrapPrefix(unmarshalErr, "error parsing launch spec")
	}

	if len(launch.Argv) == 0 {
		return nil, errors.New("launch spec has no command")
	}

	cmd, err := ExecuteLocalCommand(context.Background(), launch.Argv,
		terminalSize(launch.Pty, launch.Rows, launch.Cols), launch.RedirectStdout, launch.RedirectStderr, launch.ExtraEnv...)
	if err != nil {
		return nil, err
	}

	managed, err := NewCommandRegistry("").Register(cmd, ManagedCommandSpec{
		Display:     launch.Display,
		CWD:         launch.CWD,
		Pty:         launch.Pty,
		Persistence: persistenceKeep,
	})
	if err != nil {
		return nil, err
	}

	files := commandHolderFiles(dir, id)

	listener, err := listenUnixSocket(files.socket)
	if err != nil {
		managed.KillWithEscalation()

		return nil, err
	}

	state := holderState{
		Version:       holderProtocolVersion,
		ID:            id,
		HolderPID:     os.Getpid(),
		PID:           managed.PID(),
		Display:       launch.Display,
		CWD:           launch.CWD,
		Pty:           launch.Pty,
		StartedAtUnix: launch.StartedAtUnix,
		Name:          launch.Name,
		SpawnID:       cmd.spawnID,
		Started:       cmd.started,
	}

	if err := writeJSONFile(files.state, state); err != nil {
		listener.Close()
		managed.KillWithEscalation()

		return nil, err
	}

	return &commandHolder{
		managed:   managed,
		listener:  listener,
		files:     files,
		exitAcked: make(chan struct{}),
	}, nil
}

// writeJSONFile atomically writes value as JSON to a file that only its owner can read.
func writeJSONFile(path string, value any) error {
	valueJSON, err := json.Marshal(value)
	if err != nil {
		return errors.Wrap(err)
	}

	tmpPath := path + ".tmp"
	if err := os.WriteFile(tmpPath, valueJSON, 0o600); err != nil {
		return errors.Wrap(err)
	}

	return errors.Wrap(os.Rename(tmpPath, path))
}

// readHolderState reads a holder state file.
func readHolderState(path string) (holderState, error) {
	var state holderState

	stateJSON, err := os.ReadFile(path)
	if err != nil {
		return state, errors.Wrap(err)
	}

	if err := json.Unmarshal(stateJSON, &state); err != nil {
		return state, errors.WrapPrefix(err, "error parsing "+path)
	}

	return state, nil
}

// acceptConnections serves each daemon connection, closing the previous one
// when a new one arrives. It returns when the listener closes.
func (holder *commandHolder) acceptConnections() {
	var closePrevious func()

	for {
		conn, err := holder.listener.Accept()
		if err != nil {
			return
		}

		if closePrevious != nil {
			closePrevious()
		}

		stop := make(chan struct{})

		var stopOnce sync.Once

		closeConn := func() {
			stopOnce.Do(func() {
				close(stop)
				conn.Close()
			})
		}
		closePrevious = closeConn

		go holder.serve(conn, stop, closeConn)
	}
}

// serve handles one daemon connection, with the hello exchange, output from the
// requested offsets, input frames, and finally the exit frame. It returns
// when the connection ends or is replaced.
func (holder *commandHolder) serve(conn net.Conn, stop <-chan struct{}, closeConn func()) {
	defer closeConn()

	reader := bufio.NewReader(conn)

	if err := conn.SetReadDeadline(time.Now().Add(holderHandshakeTimeout)); err != nil {
		return
	}

	frameType, payload, err := readHolderFrame(reader)
	if err != nil || frameType != holderFrameHello {
		slog.Debug("command holder connection sent no hello", "error", err)

		return
	}

	var hello holderHello
	if unmarshalErr := json.Unmarshal(payload, &hello); unmarshalErr != nil {
		slog.Debug("command holder got a malformed hello", "error", unmarshalErr)

		return
	}

	if deadlineErr := conn.SetReadDeadline(time.Time{}); deadlineErr != nil {
		return
	}

	managed := holder.managed
	stdoutOffset := max(hello.StdoutOffset, managed.outRing().StartOffset())
	stderrOffset := max(hello.StderrOffset, managed.errRing().StartOffset())

	var sendMu sync.Mutex

	send := func(frameType holderFrameType, payload []byte) error {
		sendMu.Lock()
		defer sendMu.Unlock()

		return writeHolderFrame(conn, frameType, payload)
	}

	welcomeJSON, err := json.Marshal(holderWelcome{
		Version:      holderProtocolVersion,
		PID:          managed.PID(),
		StdoutOffset: stdoutOffset,
		StderrOffset: stderrOffset,
	})
	if err != nil {
		return
	}

	if sendErr := send(holderFrameHello, welcomeJSON); sendErr != nil {
		return
	}

	go holder.forwardInput(reader, closeConn)

	var pumps sync.WaitGroup

	pumps.Go(func() { pumpHolderOutput(managed.outRing(), stdoutOffset, holderFrameStdout, send, stop) })
	pumps.Go(func() { pumpHolderOutput(managed.errRing(), stderrOffset, holderFrameStderr, send, stop) })
	pumps.Wait()

	select {
	case <-stop:
		return
	case <-managed.Done():
	}

	exitStatus, _, exitErr := managed.ExitStatus()
	exit := holderExit{Status: exitStatus, Rest: managed.rest}

	if exitErr != nil {
		exit.Error = exitErr.Error()
	}

	exitJSON, err := json.Marshal(exit)
	if err != nil {
		return
	}

	if err := send(holderFrameExit, exitJSON); err != nil {
		return
	}

	// Stay connected until the daemon confirms the exit or goes away.
	<-stop
}

// pumpHolderOutput sends a ring's output from offset as frames until the ring
// ends or stop closes. Offsets travel with the data, so output the ring
// evicted before it was sent shows up as a gap the daemon can account for.
func pumpHolderOutput(
	ring *outputRing,
	offset uint64,
	frameType holderFrameType,
	send func(holderFrameType, []byte) error,
	stop <-chan struct{},
) {
	for {
		data, gotOffset, err := ring.ReadAt(offset, stop)
		if err != nil {
			return
		}

		for len(data) > 0 {
			chunk := data[:min(len(data), holderMaxFramePayload-8)]
			if err := send(frameType, holderOutputPayload(gotOffset, chunk)); err != nil {
				return
			}

			data = data[len(chunk):]
			gotOffset += uint64(len(chunk))
		}

		offset = gotOffset
	}
}

// forwardInput applies a daemon's input frames to the command until the
// connection ends or the daemon confirms the exit.
func (holder *commandHolder) forwardInput(reader *bufio.Reader, closeConn func()) {
	defer closeConn()

	managed := holder.managed

	for {
		frameType, payload, err := readHolderFrame(reader)
		if err != nil {
			return
		}

		switch frameType {
		case holderFrameStdin:
			if _, err := managed.Stdin().Write(payload); err != nil {
				slog.Debug("error writing command stdin", "error", err)
			}
		case holderFrameResize:
			if len(payload) < 4 {
				continue
			}

			rows := int(binary.BigEndian.Uint16(payload[0:2]))
			cols := int(binary.BigEndian.Uint16(payload[2:4]))

			if err := managed.NotifyWindowChange(rows, cols); err != nil {
				slog.Debug("error resizing command pty", "error", err)
			}
		case holderFrameSignaled:
			managed.mu.Lock()
			managed.signaled = true
			managed.mu.Unlock()
		case holderFrameExitAck:
			select {
			case <-managed.Done():
				holder.exitAckedOnce.Do(func() { close(holder.exitAcked) })

				return
			default:
				// An exit ack before the exit is a protocol error and is ignored.
			}
		case holderFrameHello, holderFrameStdout, holderFrameStderr, holderFrameExit:
			// Not sent by daemons.
		default:
			// Unknown frames come from a newer daemon and are ignored.
		}
	}
}
