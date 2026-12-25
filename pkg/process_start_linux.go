package graft

import (
	"bytes"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/edaniels/graft/errors"
)

// processStartTime returns when the process started, in a form that is only good for telling two processes
// that had the same PID apart. It counts from boot, so that setting the clock does not change it.
func processStartTime(pid int) (string, error) {
	bootID, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", errors.Wrap(err)
	}

	fields, err := readProcessStat(pid)
	if err != nil {
		return "", err
	}

	return strings.TrimSpace(string(bootID)) + "." + fields[statStartTime], nil
}

// startOfProcess returns the time at which the process started. It is off if the clock was set since then.
func startOfProcess(pid int) (time.Time, error) {
	const ticksPerSecond = 100 // USER_HZ, the same on all platforms that graft is built for

	fields, err := readProcessStat(pid)
	if err != nil {
		return time.Time{}, err
	}

	ticks, err := strconv.ParseInt(fields[statStartTime], 10, 64)
	if err != nil {
		return time.Time{}, errors.Wrap(err)
	}

	// The process started this long after the system did. In a container /proc/uptime can be that of the container.
	var uptime unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_BOOTTIME, &uptime); err != nil {
		return time.Time{}, errors.Wrap(err)
	}

	return time.Now().Add(time.Duration(ticks)*time.Second/ticksPerSecond - time.Duration(uptime.Nano())), nil
}

// processName returns the start of the name of the program that the process runs, or "" if unknown.
func processName(pid int) string {
	name, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/comm")
	if err != nil {
		return ""
	}

	return strings.TrimSpace(string(name))
}

// peerPID returns the PID of the process at the other end of a connected unix socket, or 0 if unknown.
func peerPID(fd int) int {
	peer, err := unix.GetsockoptUcred(fd, unix.SOL_SOCKET, unix.SO_PEERCRED)
	if err != nil {
		return 0
	}

	return int(peer.Pid)
}

// processParent returns the PID of the parent of a process, or 0 if that is not known.
func processParent(pid int) int {
	fields, err := readProcessStat(pid)
	if err != nil {
		return 0
	}

	parent, err := strconv.Atoi(fields[statParent])
	if err != nil {
		return 0
	}

	return parent
}

const syscallWaitID = unix.SYS_WAITID

// waitInfo is siginfo_t as waitid fills it.
type waitInfo struct {
	Signo, Errno, Code, _ int32
	PID                   int32
	UID                   uint32
	Status                int32
	_                     [100]byte
}

// Fields that readProcessStat returns, and how many it returns at least.
const (
	statState     = 0
	statParent    = 1
	statStartTime = 19
	statFields    = 20
)

// readProcessStat returns the fields of a process's stat file that come after the name of the program.
func readProcessStat(pid int) ([]string, error) {
	stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return nil, errors.Wrap(err)
	}

	// The name is in parentheses, which can hold spaces and parentheses.
	fields := strings.Fields(string(stat[bytes.LastIndexByte(stat, ')')+1:]))
	if len(fields) < statFields {
		return nil, errors.Errorf("unexpected contents of the stat file of process %d", pid)
	}

	return fields, nil
}

// processGroupPIDs returns the PIDs of the running processes of a process group. A process that ended does not count,
// also if nothing takes its exit status, as in a container without an init.
func processGroupPIDs(group int) []int {
	entries, err := os.ReadDir("/proc")
	if err != nil || len(entries) == 0 {
		return []int{group} // there is no list without /proc, and the group exists
	}

	var pids []int

	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}

		if runsInGroup(pid, group) {
			pids = append(pids, pid)
		}
	}

	return pids
}

// runsInGroup returns whether a process is in a process group and has not ended.
func runsInGroup(pid, group int) bool {
	if pgid, err := syscall.Getpgid(pid); err != nil || pgid != group {
		return false
	}

	fields, err := readProcessStat(pid)

	return err == nil && fields[statState] != "Z"
}
