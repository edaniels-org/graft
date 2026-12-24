package graft

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// sessionPIDOrParent returns the PID of the activated shell this client runs in, or else of its parent.
func (client *LocalClient) sessionPIDOrParent() uint64 {
	if pid, ok := client.sessionPID(); ok {
		return pid
	}

	return client.ppid
}

// sessionForwardings returns the commands each connection forwards, seen from the activated shell this client
// runs in. It returns nil outside of one, or if they are not available.
func (client *LocalClient) sessionForwardings(ctx context.Context) map[string]*graftv1.CommandForwardings {
	pid, ok := client.sessionPID()
	if !ok {
		return nil
	}

	resp, err := client.SessionShimmedCommands(ctx, &graftv1.SessionShimmedCommandsRequest{Pid: pid, Cwd: client.cwd})
	if err != nil {
		slog.DebugContext(ctx, "error getting forwarded commands", "error", err)
	}

	return resp.GetDestinationCommands()
}

// connectionForShim returns the name of the connection that running command in cwd reaches from the session,
// or "" if there is none.
func (client *LocalClient) connectionForShim(ctx context.Context, sessionPID uint64, cwd, command string) string {
	resp, err := client.SessionShimmedCommands(ctx, &graftv1.SessionShimmedCommandsRequest{Pid: sessionPID, Cwd: cwd})
	if err != nil {
		return ""
	}

	for connName, forwardings := range resp.GetDestinationCommands() {
		for _, forwarding := range forwardings.GetCommands() {
			if forwarding.GetLocal() == command && forwarding.GetActive() {
				return connName
			}
		}
	}

	return ""
}

// formatForwardedCommands returns the status lines about the commands a connection forwards, split into those
// that run on it from this shell and those that do not.
func formatForwardedCommands(forwardings *graftv1.CommandForwardings, state graftv1.ConnectionState) string {
	var active, inactive []string

	for _, forwarding := range forwardings.GetCommands() {
		if forwarding.GetActive() {
			active = append(active, forwarding.GetLocal())
		} else {
			inactive = append(inactive, forwarding.GetLocal())
		}
	}

	inactiveLabel := "Commands not run here from this shell"
	if state != graftv1.ConnectionState_CONNECTION_STATE_CONNECTED {
		inactiveLabel = "Commands unavailable until connected"
	}

	var lines strings.Builder

	for _, group := range []struct {
		label string
		names []string
	}{{"Commands", active}, {inactiveLabel, inactive}} {
		if len(group.names) != 0 {
			slices.Sort(group.names)
			fmt.Fprintf(&lines, "\n  %s: %s", group.label, strings.Join(slices.Compact(group.names), ", "))
		}
	}

	return lines.String()
}

// whichNotes returns what a user should know about a command that runs on connName besides the connection
// itself, which is why it cannot run now and which other connections forward it too.
func whichNotes(
	connName, command string, status *graftv1.ConnectionStatus, destCommands map[string]*graftv1.CommandForwardings,
) string {
	var notes strings.Builder

	if state := status.GetState(); state != graftv1.ConnectionState_CONNECTION_STATE_CONNECTED {
		fmt.Fprintf(&notes, "%s is %s, so %s fails until it is connected\n", connName, claudeConnectionStateText(state), command)
	}

	remoteName := command

	for _, forwarding := range destCommands[connName].GetCommands() {
		if forwarding.GetLocal() == command {
			remoteName = forwarding.GetRemote()
		}
	}

	var others []string

	for otherName, forwardings := range destCommands {
		for _, forwarding := range forwardings.GetCommands() {
			if otherName != connName && forwarding.GetRemote() == remoteName {
				others = append(others, fmt.Sprintf("%s (as %s)", otherName, forwarding.GetLocal()))
			}
		}
	}

	if len(others) != 0 {
		slices.Sort(others)
		fmt.Fprintf(&notes, "also forwarded by %s\n", strings.Join(slices.Compact(others), ", "))
	}

	return notes.String()
}
