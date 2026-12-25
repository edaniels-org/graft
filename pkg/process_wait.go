package graft

import (
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/edaniels/graft/errors"
)

// waitWithoutReaping waits until a child process ends, and returns its exit status, or 128 plus the number of the signal
// that ended it. The process keeps its PID and stays in its process group until something else reaps it.
func waitWithoutReaping(pid int) (int, error) {
	const (
		idIsPID    = 1 // P_PID in sys/wait.h
		codeExited = 1 // CLD_EXITED in signal.h
		codeDumped = 3 // CLD_DUMPED, the last one for a process that ended
	)

	for {
		var info waitInfo

		_, _, errno := syscall.Syscall6(syscallWaitID, idIsPID, uintptr(pid), uintptr(unsafe.Pointer(&info)),
			unix.WEXITED|unix.WNOWAIT, 0, 0)

		switch {
		case errno == syscall.EINTR:
		case errno != 0:
			return 0, errors.Wrap(errno)
		case info.Code == codeExited:
			return int(info.Status & 0xff), nil
		case info.Code > codeDumped:
			// On macOS waitid also returns at once for a process that is stopped.
			time.Sleep(groupExitPollInterval)
		default:
			return 128 + int(info.Status), nil
		}
	}
}
