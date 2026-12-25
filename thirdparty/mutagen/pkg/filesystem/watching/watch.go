package watching

import (
	"errors"
)

var (
	// ErrWatchInternalOverflow indicates that a watcher saw an event buffering
	// overflow in its underlying watching mechanism.
	ErrWatchInternalOverflow = errors.New("internal event overflow")
	// ErrWatchLimitReached indicates that the system has no room for the watches
	// that a watcher needs.
	ErrWatchLimitReached = errors.New("system limit for watches reached")
	// ErrWatchTerminated indicates that a watcher has been terminated.
	ErrWatchTerminated = errors.New("watch terminated")
)
