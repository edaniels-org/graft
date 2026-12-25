package graft

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// signalMasks returns the pending, blocked, ignored and caught signals of a process.
func signalMasks(pid int) string {
	info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return err.Error()
	}

	return fmt.Sprintf("pending %x, blocked %x, ignored %x, caught %x",
		info.Proc.P_siglist, info.Proc.P_sigmask, info.Proc.P_sigignore, info.Proc.P_sigcatch)
}
