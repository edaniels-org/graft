package graft

import (
	"fmt"
	"time"

	"golang.org/x/sys/unix"

	"github.com/edaniels/graft/errors"
)

// processStartTime returns when the process started, in a form that is only good for telling two processes
// that had the same PID apart.
func processStartTime(pid int) (string, error) {
	info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return "", errors.Wrap(err)
	}

	started := info.Proc.P_starttime

	return fmt.Sprintf("%d.%06d", started.Sec, started.Usec), nil
}

// startOfProcess returns the time at which the process started.
func startOfProcess(pid int) (time.Time, error) {
	info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return time.Time{}, errors.Wrap(err)
	}

	return time.Unix(info.Proc.P_starttime.Unix()), nil
}

// processName returns the start of the name of the program that the process runs, or "" if unknown.
func processName(pid int) string {
	info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return ""
	}

	return unix.ByteSliceToString(info.Proc.P_comm[:])
}

// peerPID returns the PID of the process at the other end of a connected unix socket, or 0 if unknown.
func peerPID(fd int) int {
	pid, err := unix.GetsockoptInt(fd, unix.SOL_LOCAL, unix.LOCAL_PEERPID)
	if err != nil {
		return 0
	}

	return pid
}

// processParent returns the PID of the parent of a process, or 0 if that is not known.
func processParent(pid int) int {
	info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return 0
	}

	return int(info.Eproc.Ppid)
}

const syscallWaitID = unix.SYS_WAITID //nolint:staticcheck // libSystem has it too, but no Go package wraps it

// waitInfo is siginfo_t as waitid fills it.
type waitInfo struct {
	Signo, Errno, Code, PID int32
	UID                     uint32
	Status                  int32
	_                       [80]byte
}

const processEnded = 5 // SZOMB in sys/proc.h

// processGroupPIDs returns the PIDs of the running processes of a process group. A process that ended does not count,
// also if nothing took its exit status yet.
func processGroupPIDs(group int) []int {
	infos, err := unix.SysctlKinfoProcSlice("kern.proc.pgrp", group)
	if err != nil {
		return nil
	}

	pids := make([]int, 0, len(infos))
	for i := range infos {
		if infos[i].Proc.P_stat != processEnded {
			pids = append(pids, int(infos[i].Proc.P_pid))
		}
	}

	return pids
}

// runsInGroup returns whether a process is in a process group and has not ended.
func runsInGroup(pid, group int) bool {
	info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)

	return err == nil && int(info.Eproc.Pgid) == group && info.Proc.P_stat != processEnded
}
