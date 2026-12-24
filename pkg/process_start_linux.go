package graft

import (
	"bytes"
	"os"
	"strconv"
	"strings"

	"github.com/edaniels/graft/errors"
)

// processStartTime returns when the process started, in a form that is only good for telling two processes
// that had the same PID apart. It counts from boot, so that setting the clock does not change it.
func processStartTime(pid int) (string, error) {
	bootID, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", errors.Wrap(err)
	}

	stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return "", errors.Wrap(err)
	}

	// The second field is the name of the program in parentheses, which can hold spaces and parentheses. The
	// start time is field 22, so the 20th one after the name.
	const startTimeIndex = 19

	fields := strings.Fields(string(stat[bytes.LastIndexByte(stat, ')')+1:]))
	if len(fields) <= startTimeIndex {
		return "", errors.Errorf("unexpected contents of the stat file of process %d", pid)
	}

	return strings.TrimSpace(string(bootID)) + "." + fields[startTimeIndex], nil
}
