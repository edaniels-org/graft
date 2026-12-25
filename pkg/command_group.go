package graft

import (
	"log/slog"
	"slices"
	"syscall"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
)

// A groupMember is a process of a command's process group. Its [processStartTime] tells it from a later process with the
// same PID.
type groupMember struct {
	PID     int    `json:"pid"`
	Started string `json:"started"`
}

// runningInGroup returns the PIDs of the running processes of a process group. A process that has ended does not count,
// also if nothing took its exit status yet.
func runningInGroup(group int) []int {
	// Zero and -1 mean other processes than those of a group.
	if group <= 1 || !groupExists(group) {
		return nil
	}

	pids := processGroupPIDs(group)
	if len(pids) == 0 {
		// The list is not read at once, so a process that starts another one and ends meanwhile can hide both.
		pids = processGroupPIDs(group)
	}

	return pids
}

// groupExists returns whether any process is in a process group, also one that has ended and was not reaped.
func groupExists(group int) bool {
	return !errors.Is(syscall.Kill(-group, 0), syscall.ESRCH)
}

// groupMembers returns the running processes of a process group. It returns nil only if there are some, but the host does
// not tell when they started.
func groupMembers(group int) []groupMember {
	members := []groupMember{}
	pids := runningInGroup(group)

	for _, pid := range pids {
		// A process can be gone by now.
		if started, err := processStartTime(pid); err == nil {
			members = append(members, groupMember{PID: pid, Started: started})
		}
	}

	if len(pids) > 0 && len(members) == 0 {
		return nil
	}

	return members
}

// leftBy returns what a command that has ended left running in its process group. Assumes mc.mu held.
func (mc *ManagedCommand) leftBy(cmd *LocalRunningCommand) []groupMember {
	// A signal can be followed by a SIGKILL, which needs the id of the group to stay taken. If waiting for the command
	// failed, it may still run.
	if mc.signaled || !cmd.ended.Load() {
		return groupMembers(cmd.PID())
	}

	// Most commands leave nothing. Their group is gone with their first process, which spares a look at every process of
	// the host.
	mc.reaped = true

	cmd.Reap()

	rest := groupMembers(cmd.PID())
	if slices.ContainsFunc(rest, func(member groupMember) bool { return member.PID == cmd.PID() }) {
		// Nothing was left, and another group got the id at once.
		return []groupMember{}
	}

	// Processes that each start the next one and end can hide from the list of processes.
	if len(rest) == 0 && groupExists(cmd.PID()) {
		return nil
	}

	return rest
}

// ownsGroup returns whether the process group with the command's id is the command's for certain. It is while the
// command's first process has not been reaped, because its PID is not given out again before that. Afterwards it is as
// long as a process is in it that the command left there. Assumes mc.mu held.
func (mc *ManagedCommand) ownsGroup(running []int) bool {
	if mc.holder == nil && !mc.reaped {
		return true
	}

	// The holder has no other child, and one from before this check reaps it at once. It exits soon after the command, and
	// other processes can have both PIDs then. A daemon that is stopping has let go of a command that still runs.
	mayRun := !mc.exited || errors.Is(mc.exitErr, errCommandHolderLost)
	if mc.holder != nil && mayRun && processParent(mc.PID()) == mc.holder.holderPID {
		return true
	}

	return slices.ContainsFunc(mc.rest, func(member groupMember) bool {
		started, err := processStartTime(member.PID)

		return err == nil && started == member.Started && slices.Contains(running, member.PID)
	})
}

// signalGroup signals the process group of a command, which can outlive the command. It returns errCommandFinished if
// nothing is left of the group, and FailedPrecondition if the group can be another one that got the id later.
func (mc *ManagedCommand) signalGroup(sig string) error {
	mc.mu.Lock()
	defer mc.mu.Unlock()

	running := runningInGroup(mc.PID())
	hidden := mc.exited && mc.rest == nil && groupExists(mc.PID()) // see leftBy

	if len(running) == 0 && !hidden || mc.rest != nil && len(mc.rest) == 0 {
		return errors.Wrap(errCommandFinished)
	}

	if !mc.ownsGroup(running) {
		return errors.Wrap(status.Errorf(codes.FailedPrecondition,
			"command %s has ended, and graft can not tell whether process group %d on its host is what is left of it; "+
				"look for the group in 'ps -eo pgid,pid,args' there, and end it with 'kill -- -%d'", mc.id, mc.PID(), mc.PID()))
	}

	if err := signalCommandGroup(mc.PID(), sig); err != nil {
		return err
	}

	mc.signaled = true

	// The holder keeps the output open. A stdin backlog there must not delay the signal, so it is told after that.
	if mc.holder != nil && !mc.exited {
		go func() {
			if err := mc.holder.send(holderFrameSignaled, nil); err != nil {
				slog.Debug("error telling command holder about a signal", "id", mc.id, "error", err)
			}
		}()
	}

	return nil
}
