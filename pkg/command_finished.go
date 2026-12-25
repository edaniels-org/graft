package graft

import (
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/edaniels/graft/errors"
)

// finishedCommand is the file of a command that exited, which lets the next daemon list it and replay its
// output. The registry keeps one per retained command in its finishedDir, named <id>.json.
type finishedCommand struct {
	Name         string    `json:"name,omitempty"`
	Display      string    `json:"display"`
	CWD          string    `json:"cwd"`
	Pty          bool      `json:"pty"`
	PID          int       `json:"pid"`
	StartedAt    time.Time `json:"startedAt"`
	ExitedAt     time.Time `json:"exitedAt"`
	ExitStatus   int       `json:"exitStatus"`
	Error        string    `json:"error,omitempty"` // why the exit status is not known
	Stdout       []byte    `json:"stdout"`
	StdoutOffset uint64    `json:"stdoutOffset"` // how much output came before Stdout
	Stderr       []byte    `json:"stderr"`
	StderrOffset uint64    `json:"stderrOffset"`

	Rest []groupMember `json:"rest"` // see ManagedCommand.rest
}

// finishedPath returns the file of a command that exited.
func (reg *CommandRegistry) finishedPath(id string) string {
	return filepath.Join(reg.finishedDir, id+".json")
}

// saveFinishedLocked saves a command that exited, unless it was removed. A command that lost its holder is
// not saved, because it may still be running. Assumes reg.mu held.
func (reg *CommandRegistry) saveFinishedLocked(mc *ManagedCommand) {
	exitStatus, _, exitErr := mc.ExitStatus()
	if reg.finishedDir == "" || reg.commands[mc.id] != mc || errors.Is(exitErr, errCommandHolderLost) {
		return
	}

	finished := finishedCommand{
		Name:       mc.name,
		Display:    mc.display,
		CWD:        mc.cwd,
		Pty:        mc.pty,
		PID:        mc.PID(),
		StartedAt:  mc.startedAt,
		ExitedAt:   mc.exitedAt,
		ExitStatus: exitStatus,
		Rest:       mc.rest,
	}
	finished.Stdout, finished.StdoutOffset = mc.stdoutRing.retained()
	finished.Stderr, finished.StderrOffset = mc.stderrRing.retained()

	if exitErr != nil {
		finished.Error = exitErr.Error()
	}

	err := mkdirPrivate(reg.finishedDir)
	if err == nil {
		err = writeJSONFile(reg.finishedPath(mc.id), finished)
	}

	if err != nil {
		slog.Error("error saving finished command; it is lost when this daemon stops", "id", mc.id, "error", err)
	}
}

// deleteFinishedLocked deletes the file of a command, if it has one. Assumes reg.mu held.
func (reg *CommandRegistry) deleteFinishedLocked(id string) {
	if reg.finishedDir == "" {
		return
	}

	if err := os.Remove(reg.finishedPath(id)); err != nil && !os.IsNotExist(err) {
		slog.Error("error deleting finished command", "id", id, "error", err)
	}
}

// LoadFinished registers the commands that exited under earlier daemons. A daemon calls it once at startup,
// after AdoptHolders, because a command that a holder still has is not finished here yet. Files it cannot
// read are deleted, so that they do not pile up.
func (reg *CommandRegistry) LoadFinished() {
	if reg.finishedDir == "" {
		return
	}

	dirEntries, err := os.ReadDir(reg.finishedDir)
	if err != nil {
		return
	}

	reg.mu.Lock()
	defer reg.mu.Unlock()

	for _, dirEntry := range dirEntries {
		path := filepath.Join(reg.finishedDir, dirEntry.Name())

		id, ok := strings.CutSuffix(dirEntry.Name(), ".json")
		if !ok {
			// What is left of a write that did not complete.
			errors.Unchecked(os.Remove(path))

			continue
		}

		if _, exists := reg.commands[id]; exists {
			continue
		}

		mc, err := reg.loadFinished(path, id)
		if err != nil {
			slog.Warn("deleting unreadable finished command", "path", path, "error", err)
			errors.Unchecked(os.Remove(path))

			continue
		}

		reg.commands[id] = mc
	}

	reg.reapExitedLocked(time.Now())
}

// loadFinished reads the file of a command that exited.
func (reg *CommandRegistry) loadFinished(path, id string) (*ManagedCommand, error) {
	finishedJSON, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.Wrap(err)
	}

	var finished finishedCommand
	if err := json.Unmarshal(finishedJSON, &finished); err != nil {
		return nil, errors.Wrap(err)
	}

	return reg.newFinishedCommand(id, finished), nil
}

// addUnseenExit registers and saves the command of a holder that is gone as one that exited with an unknown status,
// unless an earlier daemon saved how it exited.
func (reg *CommandRegistry) addUnseenExit(id string, state holderState) {
	if reg.finishedDir != "" && localPathExists(reg.finishedPath(id)) {
		return
	}

	reg.mu.Lock()
	defer reg.mu.Unlock()

	reg.commands[id] = reg.newFinishedCommand(id, finishedCommand{
		Name:       state.Name,
		Display:    state.Display,
		CWD:        state.CWD,
		Pty:        state.Pty,
		PID:        state.PID,
		StartedAt:  time.Unix(state.StartedAtUnix, 0),
		ExitedAt:   time.Now(),
		ExitStatus: -1,
		Error:      "it was cut off, for example by a restart of its host or container, and its output is lost",
	})
	reg.saveFinishedLocked(reg.commands[id])
}

// newFinishedCommand returns an unregistered command that has exited.
func (reg *CommandRegistry) newFinishedCommand(id string, finished finishedCommand) *ManagedCommand {
	mc := reg.newManagedCommand(finishedProcess{pid: finished.PID}, ManagedCommandSpec{
		Display:     finished.Display,
		CWD:         finished.CWD,
		Pty:         finished.Pty,
		Persistence: persistenceKeep,
		Name:        finished.Name,
		Retained:    true,
	}, finished.StartedAt, finished.StdoutOffset, finished.StderrOffset)
	mc.id = id
	mc.exited = true
	mc.exitedAt = finished.ExitedAt
	mc.exitStatus = finished.ExitStatus
	mc.rest = finished.Rest
	mc.reaped = true

	if finished.Error != "" {
		mc.exitErr = errors.New(finished.Error)
	}

	errors.UncheckedValue(mc.stdoutRing.Write(finished.Stdout))
	errors.UncheckedValue(mc.stderrRing.Write(finished.Stderr))
	mc.stdoutRing.Close()
	mc.stderrRing.Close()
	close(mc.done)

	return mc
}

var errCommandFinished = errors.NewBare("command has exited")

// finishedProcess stands in for the process of a command that exited under an earlier daemon.
type finishedProcess struct {
	pid int
}

func (p finishedProcess) PID() int                        { return p.pid }
func (finishedProcess) Stdin() io.WriteCloser             { return finishedStdin{} }
func (finishedProcess) NotifyWindowChange(_, _ int) error { return errors.Wrap(errCommandFinished) }
func (finishedProcess) Wait() (int, error)                { return -1, errors.Wrap(errCommandFinished) }
func (finishedProcess) ForceCloseOutputs()                {}
func (finishedProcess) Release()                          {}

// finishedStdin is the stdin of a finishedProcess.
type finishedStdin struct{}

func (finishedStdin) Write([]byte) (int, error) { return 0, errors.Wrap(errCommandFinished) }
func (finishedStdin) Close() error              { return nil }
