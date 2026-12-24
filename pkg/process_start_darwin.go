package graft

import (
	"fmt"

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
