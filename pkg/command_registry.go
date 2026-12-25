package graft

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

const (
	// defaultOutputRingCapacity bounds how much recent output is retained per
	// stream for detached commands and attach replay.
	defaultOutputRingCapacity = 1 << 20

	// defaultKillGrace is how long a terminated command group gets to exit
	// before escalation to SIGKILL.
	defaultKillGrace = 5 * time.Second

	// groupExitPollInterval is how often a terminated command group is checked for members that are
	// still running after its leader exited.
	groupExitPollInterval = 50 * time.Millisecond

	// environmentWait is how long to wait for the environment of a process that is starting a program.
	environmentWait = time.Second

	// defaultDetachKillDelay is how long a kill-policy command survives after
	// its client stream breaks without an explicit goodbye. Deliberate exits
	// (Ctrl-C, LSP shutdown) are killed immediately via an explicit
	// KillCommand from the local daemon, which can tell a client exit from a
	// transport break; this window therefore only has to cover transport
	// loss, and it is deliberately generous so laptop sleeps and long network
	// outages resume instead of killing work (the tailscale/mosh
	// expectation). Its cost is only paid when the client machine never
	// comes back.
	defaultDetachKillDelay = time.Hour

	// defaultDrainGrace is how long after the command process exits its
	// output drain may keep running before the daemon forcibly closes the
	// command's pty/pipes. Descendants that inherited the output fds (e.g. a
	// background job left in a shell) would otherwise keep the drain open
	// forever, leaving the command permanently "running" and wedging daemon
	// shutdown.
	defaultDrainGrace = 2 * time.Second

	// defaultMaxExited is how many commands that exited stay listed. Each has up to
	// defaultOutputRingCapacity bytes of output per stream, in memory and on disk.
	defaultMaxExited = 100

	// maxExitedAge is how long a command stays listed after it exited.
	maxExitedAge = 7 * 24 * time.Hour
)

// commandPersistence is the resolved lifetime behavior of a managed command
// when its client stream goes away before it exits.
type commandPersistence int

const (
	// persistenceKill terminates the command's process group on disconnect.
	persistenceKill commandPersistence = iota
	// persistenceKeep leaves the command running detached for later re-attach.
	persistenceKeep
)

func (p commandPersistence) proto() graftv1.CommandPersistence {
	if p == persistenceKeep {
		return graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP
	}

	return graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL
}

// resolvePersistence maps a requested persistence to a concrete one: unless
// explicitly chosen, interactive (pty) commands and shells persist like a
// terminal multiplexer session while plain piped commands die with their
// client.
func resolvePersistence(requested graftv1.CommandPersistence, pty, shell bool) commandPersistence {
	switch requested {
	case graftv1.CommandPersistence_COMMAND_PERSISTENCE_KEEP:
		return persistenceKeep
	case graftv1.CommandPersistence_COMMAND_PERSISTENCE_KILL:
		return persistenceKill
	case graftv1.CommandPersistence_COMMAND_PERSISTENCE_UNKNOWN:
		fallthrough
	default:
		if pty || shell {
			return persistenceKeep
		}

		return persistenceKill
	}
}

// commandStateEntry is one running command in the on-disk state file, used at
// startup to clean up process groups a prior daemon incarnation left behind.
type commandStateEntry struct {
	ID            string `json:"id"`
	PID           int    `json:"pid"`
	StartedAtUnix int64  `json:"startedAtUnix"`
	Display       string `json:"display"`
	Held          bool   `json:"held,omitempty"`    // runs under a command holder
	SpawnID       string `json:"spawnId,omitempty"` // see spawnIDEnv, empty for a held command
	Started       string `json:"started,omitempty"` // see LocalRunningCommand.started, empty for a held command
}

// ManagedCommandSpec describes a command being registered.
type ManagedCommandSpec struct {
	Display     string
	CWD         string
	Pty         bool
	Persistence commandPersistence
	Name        string // identifies the command like its id does, empty for none
	Retained    bool   // see ManagedCommand.retained

	// StdoutCapacity/StderrCapacity override the ring buffer sizes (defaulted
	// when zero); primarily for tests.
	StdoutCapacity int
	StderrCapacity int
}

// commandAttachment identifies one client attached to a managed command. A
// newer attachment steals the command; the old holder observes Canceled.
type commandAttachment struct {
	canceled    chan struct{}
	stdinOffset uint64 // see CommandAttached.stdin_offset
}

// Canceled is closed when a newer attachment has taken over the command.
func (a *commandAttachment) Canceled() <-chan struct{} {
	return a.canceled
}

// managedProcess is the process behind a managed command, either a
// LocalRunningCommand the daemon spawned itself, or a holderProcess standing
// in for a command a command holder runs.
type managedProcess interface {
	PID() int
	Stdin() io.WriteCloser
	NotifyWindowChange(h, w int) error
	Wait() (int, error)
	ForceCloseOutputs()
	Release()
}

// A ManagedCommand is a locally running command owned by the daemon rather
// than by any single client stream. Its output is continuously drained into
// bounded ring buffers (so it can never wedge on a full pty/pipe with nobody
// reading), and clients attach to and detach from it over time.
type ManagedCommand struct {
	id          string
	name        string
	display     string
	cwd         string
	pty         bool
	persistence commandPersistence
	startedAt   time.Time

	cmd        managedProcess
	spawnID    string         // see spawnIDEnv, empty for a command that this daemon did not spawn itself
	started    string         // see LocalRunningCommand.started, empty like spawnID
	holder     *holderProcess // the command's holder connection, nil for a command the daemon spawned itself
	stdoutRing *outputRing
	stderrRing *outputRing
	stdin      *commandStdin // nil for a command with a pty, whose stdin clients write to directly

	reg     *CommandRegistry
	drainWg sync.WaitGroup
	done    chan struct{}

	mu          sync.Mutex
	current     *commandAttachment
	pendingKill *time.Timer // delayed kill-policy kill; canceled by a re-attach
	// retained is whether the command stays listed after it exits and its client got the exit status. It is
	// set for a kept command that ran without its client, which someone may still ask about.
	retained   bool
	exited     bool
	exitedAt   time.Time
	exitStatus int
	exitErr    error
	rest       []groupMember // what was left of the process group when the command exited, nil if that is not known
	reaped     bool          // whether the first process of a command without a holder was reaped, or is about to be
	signaled   bool          // whether graft has signaled the process group
	ending     bool          // whether killGroupWithGrace was called, since the client is gone for good or the daemon stops

	kills sync.WaitGroup // the killGroupWithGrace calls that still need the process group
}

// ID returns the command's registry identifier.
func (mc *ManagedCommand) ID() string { return mc.id }

// PID returns the command's process ID (also its process group ID).
func (mc *ManagedCommand) PID() int { return mc.cmd.PID() }

// Pty returns whether the command runs under a pseudoterminal.
func (mc *ManagedCommand) Pty() bool { return mc.pty }

// Stdin returns the command's stdin writer.
func (mc *ManagedCommand) Stdin() io.WriteCloser { return mc.cmd.Stdin() }

// Persistence returns the command's current lifetime policy (mutable: an
// explicit detach flips a command to keep).
func (mc *ManagedCommand) currentPersistence() commandPersistence {
	mc.mu.Lock()
	defer mc.mu.Unlock()

	return mc.persistence
}

// CloseStdinFromClient handles a client's stdin half-close. For kill-policy
// commands the EOF propagates (piped one-shots rely on it to finish); keep
// commands hold stdin open so a later attachment can still provide input.
func (mc *ManagedCommand) CloseStdinFromClient() error {
	if mc.currentPersistence() != persistenceKill {
		return nil
	}

	if mc.stdin != nil {
		mc.stdin.ring.Close()

		return nil
	}

	return errors.Wrap(mc.cmd.Stdin().Close())
}

// retain makes a kept command stay listed after its exit was delivered. It does nothing for a kill-policy
// command, which ends with its client.
func (mc *ManagedCommand) retain() {
	mc.mu.Lock()

	if mc.retained || mc.persistence != persistenceKeep {
		mc.mu.Unlock()

		return
	}

	mc.retained = true
	exited := mc.exited
	mc.mu.Unlock()

	// A command that is still running is saved when it exits.
	if exited {
		mc.reg.mu.Lock()
		defer mc.reg.mu.Unlock()

		mc.reg.saveFinishedLocked(mc)
	}
}

// isRetained reports whether the command stays listed after its exit was delivered.
func (mc *ManagedCommand) isRetained() bool {
	mc.mu.Lock()
	defer mc.mu.Unlock()

	return mc.retained
}

// DetachAndKeep disconnects the current attachment (if any) and flips the
// command to keep persistence: an explicit detach means "let it run". Any
// pending disconnect-kill is called off. Reports whether a client was
// actually attached.
func (mc *ManagedCommand) DetachAndKeep() bool {
	defer mc.retain()

	mc.mu.Lock()
	defer mc.mu.Unlock()

	if mc.pendingKill != nil {
		mc.pendingKill.Stop()
		mc.pendingKill = nil
	}

	mc.persistence = persistenceKeep

	if mc.current == nil {
		return false
	}

	close(mc.current.canceled)
	mc.current = nil

	return true
}

// currentIs reports whether the handle is still the command's current
// attachment.
func (mc *ManagedCommand) currentIs(handle *commandAttachment) bool {
	mc.mu.Lock()
	defer mc.mu.Unlock()

	return mc.current == handle
}

// AckOutput records how much output the client has confirmed consuming,
// releasing that space for lossless (kill-policy) writers.
func (mc *ManagedCommand) AckOutput(stdoutOffset, stderrOffset uint64) {
	mc.stdoutRing.setReleased(stdoutOffset)
	mc.stderrRing.setReleased(stderrOffset)
}

// outRing returns the ring holding drained stdout.
func (mc *ManagedCommand) outRing() *outputRing { return mc.stdoutRing }

// errRing returns the ring holding drained stderr.
func (mc *ManagedCommand) errRing() *outputRing { return mc.stderrRing }

// Signal is signalGroup for a command that has not exited, and returns errCommandFinished for any other.
func (mc *ManagedCommand) Signal(sig string) error {
	if _, exited, _ := mc.ExitStatus(); exited { //nolint:errcheck // liveness peek only
		return errors.Wrap(errCommandFinished)
	}

	return mc.signalGroup(sig)
}

// NotifyWindowChange delegates to the underlying command's pty.
func (mc *ManagedCommand) NotifyWindowChange(h, w int) error {
	return errors.Wrap(mc.cmd.NotifyWindowChange(h, w))
}

// Done is closed once the command has exited and its output is fully drained.
func (mc *ManagedCommand) Done() <-chan struct{} { return mc.done }

// ExitStatus returns the command's exit status (and whether it has exited at
// all) once Done is closed.
func (mc *ManagedCommand) ExitStatus() (int, bool, error) {
	mc.mu.Lock()
	defer mc.mu.Unlock()

	return mc.exitStatus, mc.exited, mc.exitErr
}

// attach registers a client with the command, stealing it from any current
// attachment (the previous holder's handle is canceled). A pending
// disconnect-kill is called off: the client came back.
func (mc *ManagedCommand) attach() *commandAttachment {
	mc.mu.Lock()
	defer mc.mu.Unlock()

	if mc.pendingKill != nil {
		mc.pendingKill.Stop()
		mc.pendingKill = nil
	}

	if mc.current != nil {
		close(mc.current.canceled)
	}

	mc.current = &commandAttachment{canceled: make(chan struct{})}

	if mc.stdin != nil {
		mc.current.stdinOffset = mc.stdin.ring.EndOffset()
	}

	return mc.current
}

// ClientGone reports that the holder of the given attachment disconnected. If
// it is still the current attachment, the command's persistence policy is
// applied: keep commands stay running detached; kill commands get a short
// re-attach window (a transient transport break is indistinguishable from a
// client that exited) before their process group is terminated.
func (mc *ManagedCommand) ClientGone(handle *commandAttachment) {
	mc.mu.Lock()

	if mc.current != handle {
		mc.mu.Unlock()

		return
	}

	mc.current = nil

	if mc.persistence != persistenceKill {
		mc.mu.Unlock()
		mc.retain()

		return
	}

	defer mc.mu.Unlock()

	if mc.exited {
		return
	}

	if mc.pendingKill != nil {
		mc.pendingKill.Stop()
	}

	mc.pendingKill = time.AfterFunc(mc.reg.detachKillDelay, func() {
		go mc.killGroupWithGrace(mc.reg.killGrace)
	})
}

// KillWithEscalation gracefully terminates the command's process group,
// escalating to SIGKILL after the registry's grace period.
func (mc *ManagedCommand) KillWithEscalation() {
	go mc.killGroupWithGrace(mc.reg.killGrace)
}

// killGroupWithGrace terminates the command's process group, and sends SIGKILL to what is left of it after the grace
// period. The group outlives its leader when a shell dies from the SIGTERM and the command it ran does not. It returns once
// nothing is left. It does nothing if the command has exited.
func (mc *ManagedCommand) killGroupWithGrace(grace time.Duration) {
	mc.mu.Lock()

	if mc.exited {
		mc.mu.Unlock()

		return
	}

	mc.ending = true
	mc.kills.Add(1)
	mc.mu.Unlock()

	defer mc.kills.Done()

	if err := mc.signalGroup(SignalTerminate); err != nil {
		slog.Debug("error terminating command group", "id", mc.id, "error", err)
	}

	graceOver := time.After(grace)
	ticker := time.NewTicker(groupExitPollInterval)

	defer ticker.Stop()

	for running := runningInGroup(mc.PID()); len(running) > 0; {
		select {
		case <-ticker.C:
			// Looking at every process of the host takes long if there are many.
			if !slices.ContainsFunc(running, func(pid int) bool { return runsInGroup(pid, mc.PID()) }) {
				running = runningInGroup(mc.PID())
			}
		case <-graceOver:
			if err := mc.signalGroup(SignalKill); err != nil {
				slog.Debug("error killing command group", "id", mc.id, "error", err)
			}

			return
		}
	}
}

// info renders the command for listing.
func (mc *ManagedCommand) info() *graftv1.CommandInfo {
	mc.mu.Lock()
	defer mc.mu.Unlock()

	return &graftv1.CommandInfo{
		CommandId:     mc.id,
		Command:       mc.display,
		Cwd:           mc.cwd,
		Pty:           mc.pty,
		Running:       !mc.exited,
		ExitStatus:    int64(mc.exitStatus),
		StartedAtUnix: mc.startedAt.Unix(),
		Attached:      mc.current != nil,
		Persistence:   mc.persistence.proto(),
		Name:          mc.name,
	}
}

// A CommandRegistry owns all managed commands of a daemon. It keeps an
// on-disk state file of running process groups so a fresh daemon can clean up
// what a crashed predecessor left behind. Commands started through a command
// holder (see command_holder.go) are not in that file, because they outlive the
// daemon and the next daemon adopts them.
type CommandRegistry struct {
	statePath       string
	holderDir       string // where command holders keep their files, empty to disable holders
	finishedDir     string // where commands that exited are saved, empty to keep them in memory only
	killGrace       time.Duration
	detachKillDelay time.Duration
	drainGrace      time.Duration
	maxExited       int // how many commands that exited stay listed

	mu       sync.Mutex
	commands map[string]*ManagedCommand
	closed   bool
}

// NewCommandRegistry returns a registry persisting running-command state to
// statePath (empty disables persistence).
func NewCommandRegistry(statePath string) *CommandRegistry {
	return &CommandRegistry{
		statePath:       statePath,
		killGrace:       defaultKillGrace,
		detachKillDelay: defaultDetachKillDelay,
		drainGrace:      defaultDrainGrace,
		maxExited:       defaultMaxExited,
		commands:        map[string]*ManagedCommand{},
	}
}

// Register takes ownership of a started command: its output begins draining
// into ring buffers immediately and its exit is reaped by the registry.
func (reg *CommandRegistry) Register(cmd *LocalRunningCommand, spec ManagedCommandSpec) (*ManagedCommand, error) {
	mc := reg.newManagedCommand(cmd, spec, time.Now(), 0, 0)
	mc.spawnID = cmd.spawnID
	mc.started = cmd.started

	// Kill-policy commands are the piped/programmatic ones (scripts, LSP):
	// their output is data, so they get TCP-like backpressure - writes block
	// once unconfirmed output fills the buffer - instead of the terminal-style
	// evict-oldest that keep commands use.
	if spec.Persistence == persistenceKill {
		mc.stdoutRing.setLossless()
		mc.stderrRing.setLossless()
	}

	reg.mu.Lock()

	if reg.closed {
		reg.mu.Unlock()

		return nil, errors.New("command registry is closed")
	}

	id, err := reg.newUniqueCommandIDLocked()
	if err != nil {
		reg.mu.Unlock()

		return nil, err
	}

	mc.id = id
	reg.commands[id] = mc
	reg.writeStateLocked()
	reg.mu.Unlock()

	mc.drainWg.Add(1)

	go drainIntoRing(cmd.Stdout(), mc.stdoutRing, &mc.drainWg)

	if cmd.Stdout() != cmd.Stderr() {
		mc.drainWg.Add(1)

		go drainIntoRing(cmd.Stderr(), mc.stderrRing, &mc.drainWg)
	} else {
		// A plain interactive pty has a single combined stream; don't read the
		// pty twice.
		mc.stderrRing.Close()
	}

	go reg.waitAndReap(mc)

	return mc, nil
}

// newManagedCommand returns an unregistered managed command for proc whose
// rings start at the given absolute offsets.
func (reg *CommandRegistry) newManagedCommand(
	proc managedProcess,
	spec ManagedCommandSpec,
	startedAt time.Time,
	stdoutOffset, stderrOffset uint64,
) *ManagedCommand {
	stdoutCapacity := spec.StdoutCapacity
	if stdoutCapacity == 0 {
		stdoutCapacity = defaultOutputRingCapacity
	}

	stderrCapacity := spec.StderrCapacity
	if stderrCapacity == 0 {
		stderrCapacity = defaultOutputRingCapacity
	}

	var stdin *commandStdin
	if !spec.Pty {
		stdin = newCommandStdin(proc.Stdin())
	}

	return &ManagedCommand{
		stdin:       stdin,
		name:        spec.Name,
		retained:    spec.Retained,
		display:     spec.Display,
		cwd:         spec.CWD,
		pty:         spec.Pty,
		persistence: spec.Persistence,
		startedAt:   startedAt,
		cmd:         proc,
		stdoutRing:  newOutputRingAt(stdoutCapacity, stdoutOffset),
		stderrRing:  newOutputRingAt(stderrCapacity, stderrOffset),
		reg:         reg,
		done:        make(chan struct{}),
	}
}

// StartHeld starts a kept command through a new command holder, so the
// command survives this daemon, and registers it. spec.Persistence must be
// persistenceKeep. It fails if holders are disabled or the registry is
// closed.
func (reg *CommandRegistry) StartHeld(launch holderLaunch, spec ManagedCommandSpec) (*ManagedCommand, error) {
	if reg.holderDir == "" {
		return nil, errors.New("command holders are disabled")
	}

	reg.mu.Lock()

	if reg.closed {
		reg.mu.Unlock()

		return nil, errors.New("command registry is closed")
	}

	id, err := reg.newUniqueCommandIDLocked()

	reg.mu.Unlock()

	if err != nil {
		return nil, err
	}

	startedAt := time.Now()
	launch.Display = spec.Display
	launch.CWD = spec.CWD
	launch.Name = spec.Name
	launch.StartedAtUnix = startedAt.Unix()

	hp, err := spawnCommandHolder(reg.holderDir, id, launch)
	if err != nil {
		return nil, err
	}

	return reg.registerHeld(hp, id, startedAt, spec)
}

// registerHeld registers a connected holder's command under id and starts
// copying its output and exit into the registry.
func (reg *CommandRegistry) registerHeld(
	hp *holderProcess,
	id string,
	startedAt time.Time,
	spec ManagedCommandSpec,
) (*ManagedCommand, error) {
	mc := reg.newManagedCommand(hp, spec, startedAt, hp.stdoutOffset, hp.stderrOffset)
	mc.id = id
	mc.holder = hp

	state, err := readHolderState(commandHolderFiles(reg.holderDir, id).state)
	if err != nil {
		hp.disconnect()

		return nil, err
	}

	hp.holderPID = state.HolderPID

	reg.mu.Lock()

	if _, exists := reg.commands[id]; reg.closed || exists {
		reg.mu.Unlock()
		// The holder keeps running and the next daemon adopts it.
		hp.disconnect()

		return nil, errors.New("command registry is closed or already has command " + id)
	}

	reg.commands[id] = mc
	reg.writeStateLocked()
	reg.mu.Unlock()

	mc.drainWg.Add(1)

	go hp.drainInto(mc.stdoutRing, mc.stderrRing, &mc.drainWg)
	go reg.waitAndReap(mc)

	return mc, nil
}

// AdoptHolders registers the command of every live holder in the holder
// directory. A daemon calls it once at startup, before it starts any command.
// A holder that does not answer keeps its files while its process exists, so
// only holders whose process is gone are cleaned up.
func (reg *CommandRegistry) AdoptHolders() {
	if reg.holderDir == "" {
		return
	}

	dirEntries, err := os.ReadDir(reg.holderDir)
	if err != nil {
		return
	}

	for _, dirEntry := range dirEntries {
		if id, ok := strings.CutSuffix(dirEntry.Name(), ".json"); ok {
			reg.adoptHolder(id)
		}
	}
}

// adoptHolder connects to the holder of command id and registers its command,
// or removes the holder's files if its process is gone.
func (reg *CommandRegistry) adoptHolder(id string) {
	files := commandHolderFiles(reg.holderDir, id)

	state, err := readHolderState(files.state)
	if err != nil {
		slog.Warn("unreadable command holder state; leaving it", "path", files.state, "error", err)

		return
	}

	hp, err := dialCommandHolder(files.socket)
	if err != nil {
		// Nothing listens on the socket of a holder that is gone, whose process ID another process can have since a
		// restart of the host or container.
		if processExists(state.HolderPID) && !errors.Is(err, syscall.ECONNREFUSED) {
			slog.Warn("command holder is not answering; leaving it",
				"id", id, "holder_pid", state.HolderPID, "error", err)

			return
		}

		// The command may outlive its holder in a process group no one owns now.
		terminateStaleGroup(state.PID, state.Started, state.SpawnID, reg.killGrace, id, state.Display)
		slog.Info("removing files of a command holder that is gone", "id", id, "command", state.Display)
		reg.addUnseenExit(id, state)
		removeHolderFiles(files)

		return
	}

	if _, err := reg.registerHeld(hp, id, time.Unix(state.StartedAtUnix, 0), ManagedCommandSpec{
		Display:     state.Display,
		CWD:         state.CWD,
		Pty:         state.Pty,
		Persistence: persistenceKeep,
		Name:        state.Name,
		Retained:    true,
	}); err != nil {
		slog.Warn("error adopting command holder", "id", id, "error", err)

		return
	}

	slog.Info("adopted command from holder", "id", id, "pid", hp.PID(), "command", state.Display)
}

// drainIntoRing continuously consumes a command output stream into its ring.
// This runs regardless of whether any client is attached; it is what prevents
// a detached command from blocking on a full pty/pipe buffer.
func drainIntoRing(reader io.Reader, ring *outputRing, wg *sync.WaitGroup) {
	defer wg.Done()
	defer ring.Close()

	var buf [4096]byte

	for {
		n, err := reader.Read(buf[:])
		if n > 0 {
			if _, writeErr := ring.Write(buf[:n]); writeErr != nil {
				return
			}
		}

		if err != nil {
			return
		}
	}
}

// outputEnds waits for drained to close, which means that no process holds the output of the ended command any more. It
// returns false if that takes longer than the drain grace, or than the kill grace if graft signaled the command. A program
// that handles the signal can still print while it cleans up, and closing its output would end it. While the client has
// yet to take output that is complete, no time counts, unless graft is ending the command.
func (mc *ManagedCommand) outputEnds(drained <-chan struct{}) bool {
	var signaled bool

	for waitsForClient := true; waitsForClient; {
		select {
		case <-drained:
			return true
		case <-time.After(mc.reg.drainGrace):
		}

		mc.mu.Lock()
		signaled = mc.signaled
		waitsForClient = !mc.ending && (mc.stdoutRing.wasFull(mc.reg.drainGrace) || mc.stderrRing.wasFull(mc.reg.drainGrace))
		mc.mu.Unlock()
	}

	if !signaled {
		return false
	}

	select {
	case <-drained:
		return true
	case <-time.After(mc.reg.killGrace - mc.reg.drainGrace):
		return false
	}
}

// waitAndReap waits for the command to exit, finishes draining, records the
// exit, and updates the state file. A retained command stays listed (as exited)
// until it is removed or the reaper takes it, any other one until its exit status
// was delivered.
func (reg *CommandRegistry) waitAndReap(mc *ManagedCommand) {
	status, waitErr := mc.cmd.Wait()

	// A program that is left may still read the input of a piped command. One that keeps stdin open without reading it would
	// block the holder of a kept command, which then does not learn of a signal.
	if mc.currentPersistence() == persistenceKeep {
		errors.Unchecked(mc.cmd.Stdin().Close())
	}

	// The drain normally ends moments after the process exits (write ends
	// close, reads hit EOF). A descendant that inherited the output fds (e.g.
	// a background job left behind in a shell) would hold the drain open
	// forever though; after a grace period, force the command's pty/pipes
	// closed so the exit gets recorded and shutdown can't wedge on it.
	drained := make(chan struct{})

	go func() {
		mc.drainWg.Wait()
		close(drained)
	}()

	if !mc.outputEnds(drained) {
		slog.Debug("output drain outlived the command; forcing it closed", "id", mc.id)
		mc.cmd.ForceCloseOutputs()
		// A lossless drainer can also be blocked writing into a full ring
		// with no client left to confirm; closing the rings unblocks it.
		mc.stdoutRing.Close()
		mc.stderrRing.Close()
		<-drained
	}

	mc.stdoutRing.Close()
	mc.stderrRing.Close()

	// Until now a program that the command left could still read it.
	if mc.stdin != nil {
		mc.stdin.ring.Close()
	}

	mc.mu.Lock()

	// Its client may only have lost the connection, and come back for the output and the exit status.
	awaited := mc.pendingKill != nil && !mc.ending

	if mc.pendingKill != nil {
		mc.pendingKill.Stop()
		mc.pendingKill = nil
	}

	mc.exited = true
	mc.exitedAt = time.Now()
	mc.exitStatus = status
	mc.exitErr = waitErr

	switch cmd := mc.cmd.(type) {
	case *LocalRunningCommand:
		mc.rest = mc.leftBy(cmd)
	case *holderProcess:
		mc.rest = cmd.rest
	}

	// Any other kill-policy command that exits with nobody attached has no one left
	// to deliver its status to by design; forget it immediately.
	forget := mc.persistence == persistenceKill && mc.current == nil && !awaited
	retained := mc.retained
	mc.mu.Unlock()

	reg.mu.Lock()

	if forget {
		delete(reg.commands, mc.id)
	}

	if awaited {
		time.AfterFunc(reg.detachKillDelay, func() { reg.Remove(mc.id) })
	}

	if retained {
		reg.saveFinishedLocked(mc)
	}

	reg.reapExitedLocked(time.Now())
	reg.writeStateLocked()
	reg.mu.Unlock()

	close(mc.done)

	mc.kills.Wait()
	mc.mu.Lock()
	mc.reaped = true
	mc.mu.Unlock()

	// This gives the PID free, and with it the id of the process group, unless leftBy did. A command holder exits on it, so
	// the command must be saved by now.
	mc.cmd.Release()
}

// Get returns the managed command with the given id, or else the one with the given name. Of several
// commands with that name it returns the running one, or else the one that started last.
func (reg *CommandRegistry) Get(idOrName string) (*ManagedCommand, bool) {
	reg.mu.Lock()
	defer reg.mu.Unlock()

	if mc, ok := reg.commands[idOrName]; ok || idOrName == "" {
		return mc, ok
	}

	var found *ManagedCommand

	for _, mc := range reg.commands {
		if mc.name != idOrName {
			continue
		}

		if _, exited, _ := mc.ExitStatus(); !exited { //nolint:errcheck // liveness peek only
			return mc, true
		}

		if found == nil || mc.startedAt.After(found.startedAt) {
			found = mc
		}
	}

	return found, found != nil
}

// List renders all managed commands, oldest first.
func (reg *CommandRegistry) List() []*graftv1.CommandInfo {
	reg.mu.Lock()

	commands := make([]*ManagedCommand, 0, len(reg.commands))
	for _, mc := range reg.commands {
		commands = append(commands, mc)
	}

	reg.mu.Unlock()

	slices.SortFunc(commands, func(a, b *ManagedCommand) int {
		return a.startedAt.Compare(b.startedAt)
	})

	infos := make([]*graftv1.CommandInfo, 0, len(commands))
	for _, mc := range commands {
		infos = append(infos, mc.info())
	}

	return infos
}

// RunningPIDs returns the pids of running managed commands.
func (reg *CommandRegistry) RunningPIDs() []int {
	reg.mu.Lock()
	defer reg.mu.Unlock()

	var pids []int

	for _, mc := range reg.commands {
		mc.mu.Lock()
		running := !mc.exited
		mc.mu.Unlock()

		if running {
			pids = append(pids, mc.PID())
		}
	}

	return pids
}

// Remove forgets a command that has exited, and its saved output.
func (reg *CommandRegistry) Remove(id string) {
	reg.mu.Lock()
	defer reg.mu.Unlock()

	reg.removeLocked(id)
	reg.writeStateLocked()
}

// removeLocked forgets a command. Assumes reg.mu held.
func (reg *CommandRegistry) removeLocked(id string) {
	delete(reg.commands, id)
	reg.deleteFinishedLocked(id)
}

// ReapExited forgets commands that exited too long ago or are too many, oldest exit first. It never forgets
// one that is running or that a client is attached to.
func (reg *CommandRegistry) ReapExited() {
	reg.mu.Lock()
	defer reg.mu.Unlock()

	reg.reapExitedLocked(time.Now())
}

// reapExitedLocked is ReapExited at the time now. Assumes reg.mu held.
func (reg *CommandRegistry) reapExitedLocked(now time.Time) {
	type exitedCommand struct {
		id       string
		exitedAt time.Time
	}

	var exited []exitedCommand

	for id, mc := range reg.commands {
		mc.mu.Lock()

		// A command whose holder was lost may still be running.
		if mc.exited && mc.current == nil && !errors.Is(mc.exitErr, errCommandHolderLost) {
			exited = append(exited, exitedCommand{id: id, exitedAt: mc.exitedAt})
		}

		mc.mu.Unlock()
	}

	slices.SortFunc(exited, func(a, b exitedCommand) int { return b.exitedAt.Compare(a.exitedAt) })

	for i, mc := range exited {
		if i >= reg.maxExited || now.Sub(mc.exitedAt) > maxExitedAge {
			reg.removeLocked(mc.id)
		}
	}
}

// CloseAll disconnects from every held command, leaving it running in its
// holder for the next daemon to adopt, and terminates every other managed
// command's process group (with SIGKILL escalation), blocking until those
// have exited. Used at daemon shutdown, because a command the daemon spawned itself
// has nobody to drain or re-attach it without the daemon, so leaving it
// running would only orphan it.
func (reg *CommandRegistry) CloseAll() {
	reg.mu.Lock()
	reg.closed = true
	commands := make([]*ManagedCommand, 0, len(reg.commands))

	for _, mc := range reg.commands {
		if mc.holder != nil {
			mc.holder.disconnect()

			continue
		}

		commands = append(commands, mc)
	}

	reg.mu.Unlock()

	var wg sync.WaitGroup

	for _, mc := range commands {
		select {
		case <-mc.done:
			continue
		default:
		}

		wg.Add(1)

		go func(mc *ManagedCommand) {
			defer wg.Done()

			mc.killGroupWithGrace(reg.killGrace)

			// Bounded: the drain-grace force-close makes done reliably close
			// once the process is dead, but an unkillable process (e.g. stuck
			// in uninterruptible sleep) must not wedge daemon shutdown.
			select {
			case <-mc.done:
			case <-time.After(reg.killGrace + reg.drainGrace + 3*time.Second):
				slog.Warn("command did not finish during shutdown; abandoning it",
					"id", mc.id, "pid", mc.PID(), "command", mc.display)
			}
		}(mc)
	}

	wg.Wait()

	reg.mu.Lock()
	reg.writeStateLocked()
	reg.mu.Unlock()
}

// ReconcileStale kills process groups recorded by a prior daemon incarnation.
// Without a daemon holding their ptys and rings, such processes are
// unreachable and eventually wedge; a fresh daemon cleans them up,
// if isGroupOfCommand is certain that they are the command's.
func (reg *CommandRegistry) ReconcileStale() {
	if reg.statePath == "" {
		return
	}

	stateRd, err := os.ReadFile(reg.statePath)
	if err != nil {
		return
	}

	var entries []commandStateEntry
	if err := json.Unmarshal(stateRd, &entries); err != nil {
		slog.Warn("unreadable command state file; resetting", "path", reg.statePath, "error", err)
	}

	for _, entry := range entries {
		// Held commands are AdoptHolders' to adopt or clean up. They are
		// listed so that a daemon without command holders, which does not
		// know this field, terminates them like any other leftover.
		if entry.Held {
			continue
		}

		terminateStaleGroup(entry.PID, entry.Started, entry.SpawnID, reg.killGrace, entry.ID, entry.Display)
	}

	reg.mu.Lock()
	reg.writeStateLocked()
	reg.mu.Unlock()
}

// terminateStaleGroup terminates the process group a previous daemon
// recorded for a command, escalating to SIGKILL after grace. It leaves the
// group alone unless it is the command's for certain, because the id can
// belong to another group by now, above all after a restart of the host.
func terminateStaleGroup(pid int, started, spawnID string, grace time.Duration, id, display string) {
	if !isGroupOfCommand(pid, started, spawnID) {
		return
	}

	slog.Info("terminating command group left behind by a previous daemon",
		"id", id, "pid", pid, "command", display)

	if killErr := syscall.Kill(-pid, syscall.SIGTERM); killErr != nil {
		slog.Debug("error terminating stale command group", "pid", pid, "error", killErr)

		return
	}

	time.AfterFunc(grace, func() {
		if !isGroupOfCommand(pid, started, spawnID) {
			return
		}

		if err := syscall.Kill(-pid, syscall.SIGKILL); err != nil {
			slog.Debug("error killing stale command group", "pid", pid, "error", err)
		}
	})
}

// isGroupOfCommand returns whether a process group is that of the command with the given start time and spawn ID. On Linux
// a process in it has to have the spawn ID in its environment, which what a command starts inherits. On macOS, where the
// environment of others can not be read, the command's first process has to be there still, with its start time. It returns
// false elsewhere, and if what it needs is not known.
func isGroupOfCommand(group int, started, spawnID string) bool {
	switch runtime.GOOS {
	case osLinux:
		return groupHasSpawnID(group, spawnID, environmentWait, processEnvironment)
	case osDarwin:
		return slices.ContainsFunc(runningInGroup(group), func(pid int) bool {
			startTime, err := processStartTime(pid)

			return err == nil && pid == group && startTime == started
		})
	default:
		return false
	}
}

// groupHasSpawnID returns whether a process of a group has the spawn ID in its environment, as read by the given function.
// It looks again for as long as limit while an environment is not known.
func groupHasSpawnID(group int, spawnID string, limit time.Duration, readEnvironment func(pid int) ([]string, error)) bool {
	if spawnID == "" {
		return false
	}

	for deadline := time.Now().Add(limit); ; time.Sleep(groupExitPollInterval) {
		var unknown error // why an environment is not known

		running := runningInGroup(group)

		if slices.ContainsFunc(running, func(pid int) bool {
			environ, err := readEnvironment(pid)
			if err != nil && (!errors.Is(err, os.ErrPermission) || isOwnProcess(pid)) {
				unknown = err
			}

			return slices.Contains(environ, spawnIDEnv+"="+spawnID)
		}) {
			return true
		}

		if unknown == nil || time.Now().After(deadline) {
			slog.Debug("process group does not show that it is the command's", "group", group, "running", running, "error", unknown)

			return false
		}
	}
}

var errEnvironmentIncomplete = errors.New("the process is starting a program")

// processEnvironment returns the environment of a process on Linux. While the process starts a program, that is empty, ends
// too early or can not be read. An error is returned then, with the variables that were read.
func processEnvironment(pid int) ([]string, error) {
	file, err := os.Open("/proc/" + strconv.Itoa(pid) + "/environ")
	if err != nil {
		return nil, errors.Wrap(err)
	}
	defer file.Close()

	data, err := io.ReadAll(file)
	environ := strings.Split(string(data), "\x00")

	if err != nil {
		return environ, errors.Wrap(err)
	}

	// Once the process has started another program, nothing can be read from this file any more, not even its start.
	if n, _ := file.ReadAt(make([]byte, 1), 0); n == 0 || !bytes.HasSuffix(data, []byte{0}) { //nolint:errcheck // as above
		return environ, errors.Wrap(errEnvironmentIncomplete)
	}

	return environ, nil
}

// isOwnProcess returns whether a process on Linux is one of this user that lets the user look into it.
func isOwnProcess(pid int) bool {
	var stat syscall.Stat_t

	return syscall.Stat("/proc/"+strconv.Itoa(pid), &stat) == nil && int(stat.Uid) == os.Geteuid()
}

// newUniqueCommandIDLocked generates a command id not already in use.
// Assumes reg.mu held.
func (reg *CommandRegistry) newUniqueCommandIDLocked() (string, error) {
	for range 8 {
		id, err := newCommandID()
		if err != nil {
			return "", err
		}

		if _, exists := reg.commands[id]; !exists {
			return id, nil
		}
	}

	return "", errors.New("could not generate a unique command id")
}

// writeStateLocked persists the running command set. Assumes reg.mu held.
func (reg *CommandRegistry) writeStateLocked() {
	if reg.statePath == "" {
		return
	}

	entries := make([]commandStateEntry, 0, len(reg.commands))

	for _, mc := range reg.commands {
		mc.mu.Lock()
		exited := mc.exited
		exitErr := mc.exitErr
		mc.mu.Unlock()

		// A held command whose holder connection ended may still be running,
		// for example after this daemon disconnected at shutdown.
		held := mc.holder != nil
		if exited && (!held || !errors.Is(exitErr, errCommandHolderLost)) {
			continue
		}

		entries = append(entries, commandStateEntry{
			ID:            mc.id,
			PID:           mc.PID(),
			StartedAtUnix: mc.startedAt.Unix(),
			Display:       mc.display,
			Held:          held,
			SpawnID:       mc.spawnID,
			Started:       mc.started,
		})
	}

	entriesJSON, err := json.Marshal(entries)
	if err != nil {
		slog.Error("error marshaling command state", "error", err)

		return
	}

	// Write-then-rename so a crash mid-write can't leave a truncated file
	// that would make the next daemon skip cleaning up stale process groups.
	tmpPath := reg.statePath + ".tmp"
	if err := os.WriteFile(tmpPath, entriesJSON, 0o600); err != nil {
		slog.Error("error writing command state file", "path", tmpPath, "error", err)

		return
	}

	if err := os.Rename(tmpPath, reg.statePath); err != nil {
		slog.Error("error replacing command state file", "path", reg.statePath, "error", err)
	}
}

// newCommandID returns a short random command identifier.
func newCommandID() (string, error) {
	var raw [4]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", errors.WrapPrefix(err, "error generating command id")
	}

	return hex.EncodeToString(raw[:]), nil
}
