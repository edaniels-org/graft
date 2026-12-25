package graft

import (
	"bufio"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.viam.com/test"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// killTestCommandHolders kills every holder in dir and its command's process
// group. Daemons leave held commands running by design, so tests clean up.
func killTestCommandHolders(t *testing.T, dir string) {
	t.Helper()

	dirEntries, err := os.ReadDir(dir)
	if err != nil {
		return
	}

	for _, dirEntry := range dirEntries {
		if !strings.HasSuffix(dirEntry.Name(), ".json") {
			continue
		}

		state, err := readHolderState(filepath.Join(dir, dirEntry.Name()))
		if err != nil {
			continue
		}

		if state.PID > 0 {
			errors.Unchecked(syscall.Kill(-state.PID, syscall.SIGKILL))
		}

		if state.HolderPID > 0 && state.HolderPID != os.Getpid() {
			errors.Unchecked(syscall.Kill(state.HolderPID, syscall.SIGKILL))
		}
	}
}

// attachCommandOnDaemon attaches to a managed command from the given stdout
// offset.
func attachCommandOnDaemon(
	t *testing.T,
	client graftv1.GraftServiceClient,
	commandID string,
	stdoutOffset uint64,
) (graftv1.GraftService_RunCommandClient, *graftv1.CommandAttached) {
	t.Helper()

	attachClient, err := client.RunCommand(t.Context())
	test.That(t, err, test.ShouldBeNil)

	err = attachClient.Send(&graftv1.RunCommandRequest{
		Data: &graftv1.RunCommandRequest_Attach{
			Attach: &graftv1.AttachCommand{CommandId: commandID, StdoutOffset: stdoutOffset},
		},
	})
	test.That(t, err, test.ShouldBeNil)

	resp, err := attachClient.Recv()
	test.That(t, err, test.ShouldBeNil)

	attached, ok := resp.GetData().(*graftv1.RunCommandResponse_Attached)
	test.That(t, ok, test.ShouldBeTrue)

	return attachClient, attached.Attached
}

// recvExitStatus reads the stream until the exit status arrives.
func recvExitStatus(t *testing.T, runClient graftv1.GraftService_RunCommandClient) int64 {
	t.Helper()

	for {
		resp, err := runClient.Recv()
		test.That(t, err, test.ShouldBeNil)

		if data, ok := resp.GetData().(*graftv1.RunCommandResponse_ExitStatus); ok {
			return data.ExitStatus
		}
	}
}

// killCommandOnDaemon terminates a managed command and waits for its process
// to exit.
func killCommandOnDaemon(t *testing.T, client graftv1.GraftServiceClient, commandID string, pid int) {
	t.Helper()

	_, err := client.KillCommand(t.Context(), &graftv1.KillCommandRequest{CommandId: commandID})
	test.That(t, err, test.ShouldBeNil)

	waitForProcessGone(t, pid)
	waitForCommandState(t, client, func(infos []*graftv1.CommandInfo) bool {
		// An attached client that received the exit status removes it.
		return len(infos) == 0 || (len(infos) == 1 && !infos[0].GetRunning())
	})
}

// detachTestCommandHolders starts command holders outside the test process.
// Test daemons share the test process, but a restarted daemon is a new
// process that its holders do not descend from. setsid -f detaches each
// holder from the test process the same way.
func detachTestCommandHolders(t *testing.T) {
	t.Helper()

	if setsidPath, err := exec.LookPath("setsid"); err == nil {
		testBinary, err := os.Executable()
		test.That(t, err, test.ShouldBeNil)

		defaultHolderArgv := commandHolderArgv
		commandHolderArgv = func(dir, id string) []string {
			return append([]string{setsidPath, "-f", testBinary}, defaultHolderArgv(dir, id)[1:]...)
		}

		t.Cleanup(func() { commandHolderArgv = defaultHolderArgv })
	}
}

func TestRemoteDaemonRestartKeepsHeldCommands(t *testing.T) {
	defaultArgv := []string{"sh", "-c", "echo ready; head -n 1; exit 7"}

	detachTestCommandHolders(t)

	// A port no one listens on, for the command that listens after adoption.
	var listenConfig net.ListenConfig

	probe, err := listenConfig.Listen(t.Context(), "tcp", "127.0.0.1:0")
	test.That(t, err, test.ShouldBeNil)

	listenPort := probe.Addr().(*net.TCPAddr).Port //nolint:forcetypeassert // a tcp listener
	test.That(t, probe.Close(), test.ShouldBeNil)

	for _, tc := range []struct {
		name string
		pty  bool
		argv []string // defaultArgv when empty, and must print "ready"
		// afterAdoption exercises the adopted command on the new daemon.
		afterAdoption func(t *testing.T, client graftv1.GraftServiceClient, commandID string, pid int)
	}{
		{
			name: "pty attach replays output and takes input",
			pty:  true,
			afterAdoption: func(t *testing.T, client graftv1.GraftServiceClient, commandID string, _ int) {
				t.Helper()

				attachClient, attached := attachCommandOnDaemon(t, client, commandID, 0)
				test.That(t, attached.GetRunning(), test.ShouldBeTrue)
				test.That(t, attached.GetStdoutReplayOffset(), test.ShouldEqual, 0)
				recvUntilStdoutContains(t, attachClient, "ready")

				test.That(t, attachClient.Send(&graftv1.RunCommandRequest{
					Data: &graftv1.RunCommandRequest_Stdin{Stdin: []byte("hi\n")},
				}), test.ShouldBeNil)
				recvUntilStdoutContains(t, attachClient, "hi")
				test.That(t, recvExitStatus(t, attachClient), test.ShouldEqual, 7)
			},
		},
		{
			name: "piped attach from a consumed offset skips old output",
			pty:  false,
			afterAdoption: func(t *testing.T, client graftv1.GraftServiceClient, commandID string, _ int) {
				t.Helper()

				attachClient, attached := attachCommandOnDaemon(t, client, commandID, uint64(len("ready\n")))
				test.That(t, attached.GetStdoutReplayOffset(), test.ShouldEqual, len("ready\n"))

				test.That(t, attachClient.Send(&graftv1.RunCommandRequest{
					Data: &graftv1.RunCommandRequest_Stdin{Stdin: []byte("hi\n")},
				}), test.ShouldBeNil)

				var out strings.Builder
				for !strings.HasSuffix(out.String(), "\n") {
					resp, err := attachClient.Recv()
					test.That(t, err, test.ShouldBeNil)
					out.Write(resp.GetStdout())
				}

				test.That(t, out.String(), test.ShouldEqual, "hi\n")
				test.That(t, recvExitStatus(t, attachClient), test.ShouldEqual, 7)
			},
		},
		{
			name:          "kill reaches the command",
			pty:           true,
			afterAdoption: killCommandOnDaemon,
		},
		{
			name: "kill reaches a command that does not read its stdin backlog",
			pty:  false,
			argv: []string{"sh", "-c", "echo ready; exec sleep 300"},
			afterAdoption: func(t *testing.T, client graftv1.GraftServiceClient, commandID string, pid int) {
				t.Helper()

				attachClient, _ := attachCommandOnDaemon(t, client, commandID, 0)

				// Far more than the pipes and sockets on the way can buffer.
				go func() {
					chunk := make([]byte, 64<<10)
					for range 256 {
						if attachClient.Send(&graftv1.RunCommandRequest{
							Data: &graftv1.RunCommandRequest_Stdin{Stdin: chunk},
						}) != nil {
							return
						}
					}
				}()

				killCommandOnDaemon(t, client, commandID, pid)
			},
		},
		{
			name: "ports the command listens on are watched",
			pty:  false,
			argv: []string{
				"python3", "-c", "import socket,sys; s=socket.socket(); " +
					"s.bind(('127.0.0.1', int(sys.argv[1]))); s.listen(); print('ready', flush=True); sys.stdin.read()",
				strconv.Itoa(listenPort),
			},
			afterAdoption: func(t *testing.T, client graftv1.GraftServiceClient, commandID string, pid int) {
				t.Helper()

				if runtime.GOOS != osLinux {
					t.Skip("port watching reads /proc")
				}

				watchClient, err := client.WatchPorts(t.Context(), &graftv1.WatchPortsRequest{})
				test.That(t, err, test.ShouldBeNil)

				snapshot, err := watchClient.Recv()
				test.That(t, err, test.ShouldBeNil)

				var ports []uint32
				for _, port := range snapshot.GetPorts() {
					ports = append(ports, port.GetPort())
				}

				test.That(t, ports, test.ShouldContain, uint32(listenPort)) //nolint:gosec // a tcp port

				killCommandOnDaemon(t, client, commandID, pid)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			useTestStateHome(t)

			sockPath, firstDaemon, stopFirstDaemon := runTestRemoteDaemon(t)
			firstClient := graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())

			argv := tc.argv
			if len(argv) == 0 {
				argv = defaultArgv
			}

			runClient, commandID, cancel := startCommandRequestOnDaemon(t, firstClient, &graftv1.StartCommand{
				Command:     argv[0],
				Arguments:   argv[1:],
				AllocatePty: tc.pty,
				Cwd:         "/tmp",
				Persistence: graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP,
			})
			recvUntilStdoutContains(t, runClient, "ready")
			cancel()

			before := listCommandsOnDaemon(t, firstClient)
			test.That(t, len(before), test.ShouldEqual, 1)

			managed, ok := firstDaemon.cmdRegistry.Get(commandID)
			test.That(t, ok, test.ShouldBeTrue)

			pid := managed.PID()

			// Other users cannot reach holder sockets, not even between bind
			// and chmod.
			holderDirInfo, err := os.Stat(firstDaemon.cmdRegistry.holderDir)
			test.That(t, err, test.ShouldBeNil)
			test.That(t, holderDirInfo.Mode().Perm(), test.ShouldEqual, os.FileMode(0o700))

			stopFirstDaemon()

			// The stopped daemon lists the command as held, so a daemon without
			// command holders terminates it like any other leftover while the
			// next daemon here leaves it to adoption.
			stateRd, err := os.ReadFile(firstDaemon.cmdRegistry.statePath)
			test.That(t, err, test.ShouldBeNil)

			var entries []commandStateEntry
			test.That(t, json.Unmarshal(stateRd, &entries), test.ShouldBeNil)
			test.That(t, entries, test.ShouldResemble, []commandStateEntry{{
				ID:            commandID,
				PID:           pid,
				StartedAtUnix: before[0].GetStartedAtUnix(),
				Display:       before[0].GetCommand(),
				Held:          true,
			}})

			test.That(t, syscall.Kill(pid, 0), test.ShouldBeNil)

			sockPath, _, _ = runTestRemoteDaemon(t)
			client := graftv1.NewGraftServiceClient(connectToTestDaemon(t, sockPath).ClientConn())

			after := listCommandsOnDaemon(t, client)
			test.That(t, len(after), test.ShouldEqual, 1)
			test.That(t, after[0].GetCommandId(), test.ShouldEqual, commandID)
			test.That(t, after[0].GetRunning(), test.ShouldBeTrue)
			test.That(t, after[0].GetCommand(), test.ShouldEqual, before[0].GetCommand())
			test.That(t, after[0].GetCwd(), test.ShouldEqual, "/tmp")
			test.That(t, after[0].GetPty(), test.ShouldEqual, tc.pty)
			test.That(t, after[0].GetStartedAtUnix(), test.ShouldEqual, before[0].GetStartedAtUnix())
			test.That(t, after[0].GetPersistence(), test.ShouldEqual,
				graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP)

			tc.afterAdoption(t, client, commandID, pid)

			// Once the new daemon has the exit, the holder removes its files
			// and exits.
			holderState := commandHolderFiles(firstDaemon.cmdRegistry.holderDir, commandID).state

			test.That(t, waitFor(t, func() bool {
				_, statErr := os.Stat(holderState)

				return os.IsNotExist(statErr)
			}), test.ShouldBeNil)
		})
	}
}

// The holder has to get to the messages behind the stdin that nobody reads: the signal, which keeps the output open for
// longer, and the one that lets the holder end.
func TestHeldCommandWithUnreadStdin(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "hd-") //nolint:usetesting // t.TempDir path too long for Unix socket
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(func() { os.RemoveAll(dir) })
	t.Cleanup(func() { killTestCommandHolders(t, dir) })

	reg := NewCommandRegistry("")
	reg.holderDir = dir

	// The holder has the default times, and the program needs longer than the output stays open without a signal.
	managed, err := reg.StartHeld(holderLaunch{Argv: []string{
		"sh", "-c", `exec 3<&0; ` +
			`sh -c 'trap "sleep 2.5; echo cleaned; exec sleep 300 >/dev/null 2>&1" TERM; echo up; while :; do sleep 0.01; done' & wait`,
	}}, ManagedCommandSpec{Persistence: persistenceKeep})
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(func() { errors.Unchecked(syscall.Kill(-managed.PID(), syscall.SIGKILL)) })

	_, _, err = managed.outRing().ReadAt(0, nil)
	test.That(t, err, test.ShouldBeNil)

	// Far more than the pipe and the socket can buffer, so this does not end before the signal.
	go func() { errors.UncheckedValue(managed.Stdin().Write(make([]byte, 16<<20))) }()

	test.That(t, managed.Signal(SignalTerminate), test.ShouldBeNil)
	waitDone(t, managed)

	output, _ := managed.outRing().retained()
	test.That(t, string(output), test.ShouldEqual, "up\ncleaned\n")
	test.That(t, waitFor(t, func() bool { return !localPathExists(commandHolderFiles(dir, managed.ID()).state) }), test.ShouldBeNil)
}

func TestCommandRegistryAdoptHolders(t *testing.T) {
	for _, tc := range []struct {
		name string
		// setup creates holder files in dir and returns the command id.
		setup     func(t *testing.T, dir string) string
		adopted   bool
		cutOff    bool // whether the command is listed as one that exited with an unknown status
		filesKept bool
	}{
		{
			name: "live holder connected to another daemon",
			setup: func(t *testing.T, dir string) string {
				t.Helper()

				first := NewCommandRegistry("")
				first.holderDir = dir

				managed, err := first.StartHeld(holderLaunch{Argv: []string{"sleep", "300"}}, ManagedCommandSpec{
					Display:     "sleep 300",
					Persistence: persistenceKeep,
				})
				test.That(t, err, test.ShouldBeNil)

				return managed.ID()
			},
			adopted:   true,
			filesKept: true,
		},
		{
			name: "holder process gone, its command group terminated",
			setup: func(t *testing.T, dir string) string {
				t.Helper()

				exited := exec.CommandContext(t.Context(), "true")
				test.That(t, exited.Run(), test.ShouldBeNil)

				// The command the dead holder ran, still alive in its own group.
				orphan, err := ExecuteLocalCommand(t.Context(), []string{"sleep", "300"}, false, false, false)
				test.That(t, err, test.ShouldBeNil)

				orphanDone := make(chan struct{})

				go func() {
					errors.UncheckedValue(orphan.Wait())
					close(orphanDone)
				}()

				t.Cleanup(func() {
					select {
					case <-orphanDone:
					case <-time.After(10 * time.Second):
						t.Error("the orphaned command group was not terminated")
						errors.Unchecked(orphan.Signal(SignalKill))
					}
				})

				writeTestHolderState(t, dir, "gone0001", exited.Process.Pid, orphan)

				return "gone0001"
			},
			cutOff: true,
		},
		{
			name: "holder process gone, its process ID reused",
			setup: func(t *testing.T, dir string) string {
				t.Helper()

				socket, err := net.ListenUnix("unix", &net.UnixAddr{Name: commandHolderFiles(dir, "gone0002").socket})
				test.That(t, err, test.ShouldBeNil)
				socket.SetUnlinkOnClose(false)
				test.That(t, socket.Close(), test.ShouldBeNil)
				writeTestHolderState(t, dir, "gone0002", os.Getpid(), nil)

				return "gone0002"
			},
			cutOff: true,
		},
		{
			name: "holder process alive but not answering",
			setup: func(t *testing.T, dir string) string {
				t.Helper()

				alive := exec.CommandContext(t.Context(), "sleep", "300")
				test.That(t, alive.Start(), test.ShouldBeNil)
				t.Cleanup(func() {
					errors.Unchecked(alive.Process.Kill())
					errors.Unchecked(alive.Wait())
				})

				writeTestHolderState(t, dir, "mute0001", alive.Process.Pid, nil)

				return "mute0001"
			},
			adopted:   false,
			filesKept: true,
		},
		{
			name: "holder speaking another protocol version",
			setup: func(t *testing.T, dir string) string {
				t.Helper()

				serveTestHolderWelcome(t, commandHolderFiles(dir, "newv0001").socket, holderProtocolVersion+1)
				writeTestHolderState(t, dir, "newv0001", os.Getpid(), nil)

				return "newv0001"
			},
			adopted:   false,
			filesKept: true,
		},
		{
			name: "unreadable state file",
			setup: func(t *testing.T, dir string) string {
				t.Helper()

				test.That(t, os.WriteFile(commandHolderFiles(dir, "junk0001").state, []byte("{"), 0o600),
					test.ShouldBeNil)

				return "junk0001"
			},
			adopted:   false,
			filesKept: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A short path keeps holder sockets under the unix socket path limit.
			dir, err := os.MkdirTemp("/tmp", "hd-") //nolint:usetesting // t.TempDir path too long for Unix socket
			test.That(t, err, test.ShouldBeNil)
			t.Cleanup(func() { os.RemoveAll(dir) })
			t.Cleanup(func() { killTestCommandHolders(t, dir) })

			commandID := tc.setup(t, dir)

			reg := NewCommandRegistry("")
			reg.holderDir = dir
			reg.finishedDir = filepath.Join(dir, "finished")
			reg.AdoptHolders()

			// The next daemon has only the saved command.
			restarted := NewCommandRegistry("")
			restarted.finishedDir = reg.finishedDir
			restarted.LoadFinished()

			managed, listed := reg.Get(commandID)
			test.That(t, listed, test.ShouldEqual, tc.adopted || tc.cutOff)

			saved, isSaved := restarted.Get(commandID)
			test.That(t, isSaved, test.ShouldEqual, tc.cutOff)

			if tc.cutOff {
				// A saved exit is not replaced.
				restarted.addUnseenExit(commandID, holderState{})

				again, _ := restarted.Get(commandID)
				test.That(t, again, test.ShouldEqual, saved)

				for _, command := range []*ManagedCommand{managed, saved} {
					exitStatus, exited, err := command.ExitStatus()
					test.That(t, exited, test.ShouldBeTrue)
					test.That(t, exitStatus, test.ShouldEqual, -1)
					test.That(t, err, test.ShouldNotBeNil)
				}
			}

			_, statErr := os.Stat(commandHolderFiles(dir, commandID).state)
			test.That(t, statErr == nil, test.ShouldEqual, tc.filesKept)
		})
	}
}

// writeTestHolderState writes a holder state file and log for a holder pid
// and its command, or none for nil.
func writeTestHolderState(t *testing.T, dir, id string, holderPID int, command *LocalRunningCommand) {
	t.Helper()

	files := commandHolderFiles(dir, id)
	state := holderState{
		Version:       holderProtocolVersion,
		ID:            id,
		HolderPID:     holderPID,
		Display:       "test",
		StartedAtUnix: time.Now().Unix(),
	}

	if command != nil {
		state.PID, state.SpawnID, state.Started = command.PID(), command.spawnID, command.started
	}

	test.That(t, writeJSONFile(files.state, state), test.ShouldBeNil)
	test.That(t, os.WriteFile(files.log, nil, 0o600), test.ShouldBeNil)
}

// serveTestHolderWelcome serves a fake holder on socketPath that answers
// every hello with the given protocol version.
func serveTestHolderWelcome(t *testing.T, socketPath string, version int) {
	t.Helper()

	var listenConfig net.ListenConfig

	listener, err := listenConfig.Listen(t.Context(), "unix", socketPath)
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(func() { listener.Close() })

	welcomeJSON, err := json.Marshal(holderWelcome{Version: version})
	test.That(t, err, test.ShouldBeNil)

	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			if _, _, readErr := readHolderFrame(bufio.NewReader(conn)); readErr == nil {
				errors.Unchecked(writeHolderFrame(conn, holderFrameHello, welcomeJSON))
			}

			conn.Close()
		}
	}()
}

func TestOutputRingWriteAt(t *testing.T) {
	for _, tc := range []struct {
		name      string
		start     uint64
		writes    []string
		offsets   []uint64
		wantStart uint64
		wantData  string
	}{
		{name: "contiguous", start: 10, writes: []string{"ab", "cd"}, offsets: []uint64{10, 12}, wantStart: 10, wantData: "abcd"},
		{name: "overlap skips held bytes", start: 0, writes: []string{"abc", "bcde"}, offsets: []uint64{0, 1}, wantStart: 0, wantData: "abcde"},
		{name: "fully held write is dropped", start: 0, writes: []string{"abcd", "bc"}, offsets: []uint64{0, 1}, wantStart: 0, wantData: "abcd"},
		{name: "gap restarts the ring", start: 0, writes: []string{"ab", "xy"}, offsets: []uint64{0, 9}, wantStart: 9, wantData: "xy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ring := newOutputRingAt(64, tc.start)

			for i, data := range tc.writes {
				ring.writeAt(tc.offsets[i], []byte(data))
			}

			test.That(t, ring.StartOffset(), test.ShouldEqual, tc.wantStart)

			data, gotOffset, err := ring.ReadAt(0, nil)
			test.That(t, err, test.ShouldBeNil)
			test.That(t, gotOffset, test.ShouldEqual, tc.wantStart)
			test.That(t, string(data), test.ShouldEqual, tc.wantData)
		})
	}
}
