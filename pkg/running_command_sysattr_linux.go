package graft

import "syscall"

// commandSysProcAttr returns the process attributes for a spawned user
// command. Every command becomes a process group leader (a full session
// leader with a controlling tty for pty commands) so signals can address the
// whole group. Pdeathsig hangs a command up when its parent dies, which is
// the daemon for commands it spawns itself and the command holder for held
// commands.
func commandSysProcAttr(pty bool) *syscall.SysProcAttr {
	if pty {
		return &syscall.SysProcAttr{
			Setsid:    true,
			Setctty:   true,
			Pdeathsig: syscall.SIGHUP,
		}
	}

	return &syscall.SysProcAttr{
		Setpgid:   true,
		Pdeathsig: syscall.SIGHUP,
	}
}
