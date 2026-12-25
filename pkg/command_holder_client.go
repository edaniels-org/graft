package graft

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/edaniels/graft/errors"
)

// holderStartTimeout bounds how long a daemon waits for a new holder to
// report that its command started.
const holderStartTimeout = 10 * time.Second

// errCommandHolderLost is the exit error of a held command whose holder
// connection ended before the holder reported an exit.
var errCommandHolderLost = errors.NewBare("lost connection to command holder")

// commandHolderArgv returns the command line that runs a holder for a command
// id in dir. A variable so tests can substitute their own binary.
var commandHolderArgv = func(dir, id string) []string {
	return []string{selfExecutablePath(), CommandHolderSubcommand, "--dir", dir, "--id", id}
}

// selfExecutablePath returns a path that executes this process's own binary,
// which on Linux works even after an upgrade unlinked the file.
func selfExecutablePath() string {
	if runtime.GOOS == osLinux {
		return "/proc/self/exe"
	}

	exePath, err := os.Executable()
	if err != nil {
		return os.Args[0]
	}

	return exePath
}

// spawnCommandHolder starts a holder process for the command id in dir,
// waits until it reports the command started, and connects to it.
func spawnCommandHolder(dir, id string, launch holderLaunch) (*holderProcess, error) {
	if err := mkdirPrivate(dir); err != nil {
		return nil, err
	}

	launchJSON, err := json.Marshal(launch)
	if err != nil {
		return nil, errors.Wrap(err)
	}

	files := commandHolderFiles(dir, id)

	logFile, err := os.OpenFile(files.log, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, errors.Wrap(err)
	}
	defer logFile.Close()

	readyR, readyW, err := os.Pipe()
	if err != nil {
		return nil, errors.Wrap(err)
	}
	defer readyR.Close()

	argv := commandHolderArgv(dir, id)
	holderCmd := exec.Command(argv[0], argv[1:]...) //nolint:gosec,noctx // our own binary, which outlives any context
	holderCmd.Args[0] = Name
	holderCmd.Stdin = bytes.NewReader(launchJSON)
	holderCmd.Stdout = readyW
	holderCmd.Stderr = logFile
	// The holder gets its own session, so a daemon exit, a kill of the
	// daemon's process group, or a hangup of its terminal cannot reach it.
	holderCmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}

	startErr := holderCmd.Start()

	readyW.Close()

	if startErr != nil {
		return nil, errors.WrapPrefix(startErr, "error starting command holder")
	}

	// Reap the holder if it exits while this daemon is still its parent.
	go func() { _ = holderCmd.Wait() }() //nolint:errcheck // exit is reported over the socket

	if err := readHolderReady(readyR); err != nil {
		errors.Unchecked(holderCmd.Process.Kill())
		removeHolderFiles(files)

		return nil, err
	}

	return dialCommandHolder(files.socket)
}

// mkdirPrivate creates dir, accessible to its owner only, if it does not
// exist. Sockets bound inside it are unreachable for other users in the
// moment between bind and chmod.
func mkdirPrivate(dir string) error {
	return errors.Wrap(os.MkdirAll(dir, 0o700))
}

// readHolderReady reads a new holder's ready line and returns nil for "ok", the holder's
// reason for "error: <reason>", or an error if neither arrives in time.
func readHolderReady(readyR *os.File) error {
	if err := readyR.SetReadDeadline(time.Now().Add(holderStartTimeout)); err != nil {
		return errors.Wrap(err)
	}

	line, err := bufio.NewReader(readyR).ReadString('\n')
	if err != nil {
		return errors.WrapPrefix(err, "command holder did not start")
	}

	line = strings.TrimSpace(line)
	if line == "ok" {
		return nil
	}

	return errors.New("command holder failed: " + strings.TrimPrefix(line, "error: "))
}

// dialCommandHolder connects to a holder socket and exchanges hellos,
// requesting all output the holder retains. It returns an error if the holder
// speaks another protocol version.
func dialCommandHolder(socketPath string) (*holderProcess, error) {
	dialer := net.Dialer{Timeout: holderHandshakeTimeout}

	conn, err := dialer.DialContext(context.Background(), "unix", socketPath)
	if err != nil {
		return nil, errors.Wrap(err)
	}

	hp, err := handshakeCommandHolder(conn)
	if err != nil {
		conn.Close()

		return nil, err
	}

	return hp, nil
}

// handshakeCommandHolder sends the hello on conn and reads the welcome.
func handshakeCommandHolder(conn net.Conn) (*holderProcess, error) {
	helloJSON, err := json.Marshal(holderHello{Version: holderProtocolVersion})
	if err != nil {
		return nil, errors.Wrap(err)
	}

	if deadlineErr := conn.SetDeadline(time.Now().Add(holderHandshakeTimeout)); deadlineErr != nil {
		return nil, errors.Wrap(deadlineErr)
	}

	if writeErr := writeHolderFrame(conn, holderFrameHello, helloJSON); writeErr != nil {
		return nil, writeErr
	}

	reader := bufio.NewReader(conn)

	frameType, payload, err := readHolderFrame(reader)
	if err != nil {
		return nil, err
	}

	if frameType != holderFrameHello {
		return nil, errors.Errorf("command holder replied with frame %q instead of a hello", frameType)
	}

	var welcome holderWelcome
	if err := json.Unmarshal(payload, &welcome); err != nil {
		return nil, errors.WrapPrefix(err, "error parsing command holder hello")
	}

	if welcome.Version != holderProtocolVersion {
		return nil, errors.Errorf("command holder speaks protocol version %d, want %d",
			welcome.Version, holderProtocolVersion)
	}

	if err := conn.SetDeadline(time.Time{}); err != nil {
		return nil, errors.Wrap(err)
	}

	return &holderProcess{
		conn:         conn,
		reader:       reader,
		pid:          welcome.PID,
		stdoutOffset: welcome.StdoutOffset,
		stderrOffset: welcome.StderrOffset,
		done:         make(chan struct{}),
	}, nil
}

// A holderProcess is a daemon's connection to a command holder. It stands in
// for the held command. Input goes to the holder as frames, and drainInto
// copies the holder's output and exit into the daemon's registry.
type holderProcess struct {
	conn         net.Conn
	reader       *bufio.Reader
	pid          int
	stdoutOffset uint64 // where the holder's output starts on this connection
	stderrOffset uint64
	holderPID    int

	sendMu sync.Mutex

	done       chan struct{} // closed when drainInto returns
	gotExit    bool
	exitStatus int
	exitErr    error
	rest       []groupMember // see ManagedCommand.rest, nil from a holder that does not tell
}

// send writes one frame to the holder.
func (hp *holderProcess) send(frameType holderFrameType, payload []byte) error {
	hp.sendMu.Lock()
	defer hp.sendMu.Unlock()

	return writeHolderFrame(hp.conn, frameType, payload)
}

// drainInto writes the holder's output frames into the rings at their
// offsets until the holder reports the exit or the connection ends, then
// closes both rings.
func (hp *holderProcess) drainInto(stdoutRing, stderrRing *outputRing, wg *sync.WaitGroup) {
	defer wg.Done()
	defer close(hp.done)
	defer stderrRing.Close()
	defer stdoutRing.Close()

	for {
		frameType, payload, err := readHolderFrame(hp.reader)
		if err != nil {
			return
		}

		switch frameType {
		case holderFrameStdout:
			writeHolderOutput(stdoutRing, payload)
		case holderFrameStderr:
			writeHolderOutput(stderrRing, payload)
		case holderFrameExit:
			var exit holderExit
			if err := json.Unmarshal(payload, &exit); err != nil {
				hp.exitErr = errors.WrapPrefix(err, "error parsing command holder exit")

				return
			}

			hp.gotExit = true
			hp.exitStatus = exit.Status
			hp.rest = exit.Rest

			if exit.Error != "" {
				hp.exitErr = errors.New(exit.Error)
			}

			return
		case holderFrameHello, holderFrameStdin, holderFrameResize, holderFrameSignaled, holderFrameExitAck:
			// Not sent by holders.
		default:
			// Unknown frames come from a newer holder and are ignored.
		}
	}
}

// writeHolderOutput writes an output frame payload into a ring.
func writeHolderOutput(ring *outputRing, payload []byte) {
	if len(payload) < 8 {
		return
	}

	ring.writeAt(binary.BigEndian.Uint64(payload[:8]), payload[8:])
}

// PID returns the held command's pid.
func (hp *holderProcess) PID() int { return hp.pid }

// Stdin returns a writer that sends stdin frames. Closing it does nothing, since
// held commands keep stdin open for later attachments.
func (hp *holderProcess) Stdin() io.WriteCloser { return holderStdin{hp: hp} }

// NotifyWindowChange asks the holder to resize the command's pty.
func (hp *holderProcess) NotifyWindowChange(h, w int) error {
	var payload [4]byte
	binary.BigEndian.PutUint16(payload[0:2], uint16(h)) //nolint:gosec // overflow okay
	binary.BigEndian.PutUint16(payload[2:4], uint16(w)) //nolint:gosec // overflow okay

	return hp.send(holderFrameResize, payload[:])
}

// Wait blocks until drainInto returns and reports the command's exit status,
// or errCommandHolderLost if the connection ended first.
func (hp *holderProcess) Wait() (int, error) {
	<-hp.done

	if !hp.gotExit {
		if hp.exitErr == nil {
			return -1, errors.Wrap(errCommandHolderLost)
		}

		return -1, hp.exitErr
	}

	return hp.exitStatus, hp.exitErr
}

// ForceCloseOutputs closes the connection, which ends drainInto.
func (hp *holderProcess) ForceCloseOutputs() { hp.conn.Close() }

// Release confirms a received exit to the holder, which lets it exit, and
// closes the connection.
func (hp *holderProcess) Release() {
	if hp.gotExit {
		if err := hp.send(holderFrameExitAck, nil); err != nil {
			slog.Debug("error confirming exit to command holder", "error", err)
		}
	}

	hp.conn.Close()
}

// disconnect closes the connection without confirming anything, leaving the
// holder and its command running for the next daemon.
func (hp *holderProcess) disconnect() { hp.conn.Close() }

// holderStdin is a held command's stdin.
type holderStdin struct {
	hp *holderProcess
}

// Write sends p as stdin frames.
func (w holderStdin) Write(p []byte) (int, error) {
	for sent := 0; sent < len(p); {
		chunk := p[sent:min(len(p), sent+holderMaxStdinChunk)]
		if err := w.hp.send(holderFrameStdin, chunk); err != nil {
			return sent, err
		}

		sent += len(chunk)
	}

	return len(p), nil
}

// Close does nothing.
func (holderStdin) Close() error { return nil }

// leftToNextDaemon reports whether this daemon, which is stopping, has left a command with its holder to the next one.
func (reg *CommandRegistry) leftToNextDaemon(managed *ManagedCommand) bool {
	if _, _, exitErr := managed.ExitStatus(); !errors.Is(exitErr, errCommandHolderLost) {
		return false
	}

	state, err := readHolderState(commandHolderFiles(reg.holderDir, managed.ID()).state)

	return err == nil && processExists(state.HolderPID)
}

// processExists reports whether a process with the pid exists.
func processExists(pid int) bool {
	if pid <= 0 {
		return false
	}

	err := syscall.Kill(pid, 0)

	return err == nil || errors.Is(err, syscall.EPERM)
}
