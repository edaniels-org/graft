package graft

import (
	"os"
	"strconv"
	"strings"
)

// signalMasks returns the pending, blocked, ignored and caught signals of a process.
func signalMasks(pid int) string {
	status, _ := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/status") //nolint:errcheck // the process can be gone

	var masks []string

	for line := range strings.Lines(string(status)) {
		if strings.HasPrefix(line, "Sig") || strings.HasPrefix(line, "ShdPnd") {
			masks = append(masks, strings.Join(strings.Fields(line), " "))
		}
	}

	return strings.Join(masks, ", ")
}
