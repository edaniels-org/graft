package graft

import (
	"sync"
)

// A Session represents an active shell session on this daemon's host. It keeps track of the current working
// directory and the pinned connection, from which the session manager works out the commands the session
// forwards. Those become files in a directory in this session's PATH, if the shimming utility is installed into
// the shell.
type Session struct {
	dir      string
	shimPath string

	sessMu           sync.Mutex
	cwd              string
	pinnedConnection string
}

// CWD returns the most up-to-date known current working directory of the session.
func (sess *Session) CWD() string {
	sess.sessMu.Lock()
	defer sess.sessMu.Unlock()

	return sess.cwd
}

// setCWD updates the known current working directory of the session.
func (sess *Session) setCWD(cwd string) {
	sess.sessMu.Lock()
	defer sess.sessMu.Unlock()

	sess.cwd = cwd
}

// PinnedConnection returns the name of the pinned connection, or "" if none.
func (sess *Session) PinnedConnection() string {
	sess.sessMu.Lock()
	defer sess.sessMu.Unlock()

	return sess.pinnedConnection
}

// SetPinnedConnection sets or clears the pinned connection for this session.
func (sess *Session) SetPinnedConnection(name string) {
	sess.sessMu.Lock()
	defer sess.sessMu.Unlock()

	sess.pinnedConnection = name
}

// ShimPath returns the directory that shims are added to.
func (sess *Session) ShimPath() string {
	return sess.shimPath
}
