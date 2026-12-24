package graft

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"unicode"

	"github.com/creack/pty"

	"github.com/edaniels/graft/errors"
)

// A LocalRunningCommand is a command running natively on a daemon that started by some client's request.
// Each input/output stream is directly tied to a native process unless redirected. Out-of-band events like
// signals and window changes, are pushed directly via syscalls to the underlying pty.
//
// Compared to a [RemoteRunningCommand], you won't see any background processing done here because that's
// simply handled by the process running itself and the input/output streams being handled by the OS.
type LocalRunningCommand struct {
	execCmd *exec.Cmd
	stdin   io.WriteCloser
	stdoutR io.Reader
	stdoutW io.Closer
	stderrR io.Reader
	stderrW io.Closer

	isPty       bool
	childCloser func() error // any child process cleanup (like tty slave close on parents end)
}

// NewLocalRunningCommand returns and starts processing a running command originating from this host.
//
// See [ExecuteLocalCommand] for creating the [exec.Cmd].
func NewLocalRunningCommand(
	execCmd *exec.Cmd,
	stdin io.WriteCloser, // possibly a pty (https://en.wikipedia.org/wiki/Pseudoterminal)
	stdoutR io.Reader,
	stdoutW io.Closer,
	stderrR io.Reader,
	stderrW io.Closer,
	isPty bool,
	closer func() error,
) *LocalRunningCommand {
	return &LocalRunningCommand{
		execCmd:     execCmd,
		stdin:       stdin,
		stdoutR:     stdoutR,
		stdoutW:     stdoutW,
		stderrR:     stderrR,
		stderrW:     stderrW,
		isPty:       isPty,
		childCloser: closer,
	}
}

func (rc *LocalRunningCommand) Stdin() io.WriteCloser {
	if rc.isPty {
		// Closing the pty closes it from both sides which is bad for reading output
		// and there's no stdin to close really, that's signaled by the raw interpretation
		// of the program running.
		return noopWriteCloser{rc.stdin}
	}

	return rc.stdin
}

func (rc *LocalRunningCommand) Stdout() io.Reader {
	return rc.stdoutR
}

func (rc *LocalRunningCommand) Stderr() io.Reader {
	return rc.stderrR
}

func (rc *LocalRunningCommand) Signal(sig string) error {
	return signalCommandGroup(rc.execCmd.Process.Pid, sig)
}

// signalCommandGroup sends the named signal to the process group led by pid,
// or to pid alone if the group is already gone. It returns errUnknownSignal
// for a name signalFromName does not know.
func signalCommandGroup(pid int, sig string) error {
	sigNum, err := signalFromName(sig)
	if err != nil {
		return err
	}

	// Commands are started as process group leaders (Setsid for pty commands,
	// Setpgid otherwise), so signal the whole group to reach grandchildren.
	if err := syscall.Kill(-pid, sigNum); err != nil {
		if err := syscall.Kill(pid, sigNum); err != nil {
			return errors.WrapPrefix(err, "error sending kill signal via syscall")
		}
	}

	return nil
}

// signalFromName maps a signal name to its number. Names are matched
// case-insensitively with or without the SIG prefix (TERM, sigkill, SIGINT).
func signalFromName(sig string) (syscall.Signal, error) {
	name := strings.ToUpper(sig)
	name = strings.TrimPrefix(name, "SIG")

	switch name {
	case "TERM":
		return syscall.SIGTERM, nil
	case "KILL":
		return syscall.SIGKILL, nil
	case "INT":
		return syscall.SIGINT, nil
	case "HUP":
		return syscall.SIGHUP, nil
	case "QUIT":
		return syscall.SIGQUIT, nil
	case "USR1":
		return syscall.SIGUSR1, nil
	case "USR2":
		return syscall.SIGUSR2, nil
	case "STOP":
		return syscall.SIGSTOP, nil
	case "CONT":
		return syscall.SIGCONT, nil
	case "WINCH":
		return syscall.SIGWINCH, nil
	default:
		return 0, errors.WrapSuffix(errUnknownSignal, sig)
	}
}

// PID returns the process ID of the running command.
func (rc *LocalRunningCommand) PID() int {
	return rc.execCmd.Process.Pid
}

// Wait simply waits on the underlying process to finish, cleans up any
// resources it created after waiting, and returns either the exit status or an unexpected error.
// Like in a shell, the status of a process that a signal ended is 128 plus the signal's number.
func (rc *LocalRunningCommand) Wait() (int, error) {
	defer errors.UncheckedFunc(rc.childCloser)

	state, err := rc.execCmd.Process.Wait()
	if err != nil {
		return -1, errors.Wrap(err)
	}

	if waitStatus, ok := state.Sys().(syscall.WaitStatus); ok && waitStatus.Signaled() {
		return 128 + int(waitStatus.Signal()), nil
	}

	return state.ExitCode(), nil
}

// Release cleans up the stdout/err pipes/ptys which is important to do after Wait
// since a pty may have buffered data that if we were to close it during wait, may
// be racily discarded by readers of the command.
func (rc *LocalRunningCommand) Release() {
	defer rc.stdoutW.Close()
	defer rc.stderrW.Close()
}

// ForceCloseOutputs closes the command's output readers, unblocking reads
// pinned open by descendants that inherited the output fds after the command
// itself exited. Any not-yet-read output is discarded.
func (rc *LocalRunningCommand) ForceCloseOutputs() {
	if closer, ok := rc.stdoutR.(io.Closer); ok {
		_ = closer.Close()
	}

	if closer, ok := rc.stderrR.(io.Closer); ok {
		_ = closer.Close()
	}
}

func (rc *LocalRunningCommand) NotifyWindowChange(h, w int) error {
	if !rc.isPty {
		return errors.New("not a pseudoterminal")
	}

	ptyFile, ok := rc.stdin.(*os.File)
	if !ok {
		return errors.Errorf("not a pseudoterminal but a %T", ptyFile)
	}

	if err := pty.Setsize(ptyFile, &pty.Winsize{
		Cols: uint16(w), //nolint:gosec // overflow okay
		Rows: uint16(h), //nolint:gosec // overflow okay
	}); err != nil {
		return errors.WrapPrefix(err, "error notifying window change to pty")
	}

	return nil
}

// ExecuteLocalCommand prepares an exec.Cmd based on the given input to be executed in an interactive
// terminal and processed by a LocalRunningCommand.
//
//nolint:gocognit // disagree
func ExecuteLocalCommand(
	ctx context.Context,
	command []string,
	allocatePty bool,
	redirectStdout bool,
	redirectStderr bool,
	extraEnv ...string,
) (*LocalRunningCommand, error) {
	slog.DebugContext(ctx, "starting command", "command", command)
	execCmd := exec.Command(command[0], command[1:]...) //nolint:gosec,noctx // assumed authorized

	execCmd.Env = append(os.Environ(), "_GRAFT_SPAWNED=true")

	if allocatePty {
		execCmd.Env = append(execCmd.Env, "TERM=xterm-256color")
	}

	execCmd.Env = append(execCmd.Env, extraEnv...)

	var (
		stdoutR, stderrR io.Reader
		stdoutW, stderrW io.Closer
	)

	if redirectStdout {
		stdoutPipeR, stdoutPipeW, err := os.Pipe()
		if err != nil {
			return nil, errors.WrapPrefix(err, "error creating stdout pipe")
		}

		execCmd.Stdout = stdoutPipeW
		stdoutR = stdoutPipeR
		stdoutW = stdoutPipeW
	}

	if redirectStderr {
		stderrPipeR, stderrPipeW, err := os.Pipe()
		if err != nil {
			return nil, errors.WrapPrefix(err, "error creating stderr pipe")
		}

		execCmd.Stderr = stderrPipeW
		stderrR = stderrPipeR
		stderrW = stderrPipeW
	}

	var stdin io.WriteCloser

	childCloser := func() error { return nil }

	if allocatePty {
		ptyFile, ttyFile, err := pty.Open()
		if err != nil {
			return nil, errors.WrapPrefix(err, "error opening pty")
		}
		// if err := syscall.SetNonblock(int(ptyFile.Fd()), true); err != nil {
		// 	return nil, errors.WrapPrefix(err, "error setting pty to nonblocking")
		// }
		if err := pty.Setsize(ptyFile, &pty.Winsize{
			X: 40,
			Y: 80,
		}); err != nil {
			_ = ptyFile.Close()
			_ = ttyFile.Close()

			return nil, errors.WrapPrefix(err, "error setting pty window size")
		}

		childCloser = ttyFile.Close

		if execCmd.Stdout == nil {
			execCmd.Stdout = ttyFile
		}

		if execCmd.Stderr == nil {
			execCmd.Stderr = ttyFile
		}

		if execCmd.Stdin == nil {
			execCmd.Stdin = ttyFile
		}

		execCmd.SysProcAttr = commandSysProcAttr(true)

		if err := execCmd.Start(); err != nil {
			_ = ptyFile.Close()
			_ = ttyFile.Close()

			return nil, errors.WrapPrefix(err, "error starting command")
		}

		// Close parent's copy of redirect pipe write ends so readers get
		// natural EOF when the child exits.
		if redirectStdout {
			stdoutW.Close()
			stdoutW = noopWriteCloser{}
		}

		if redirectStderr {
			stderrW.Close()
			stderrW = noopWriteCloser{}
		}

		stdin = ptyFile

		if redirectStdout && redirectStderr {
			// Nobody else reads the pty then, but the echo of what is written to stdin still arrives there.
			// macOS does not let the last process using a pty exit before all of its output was read.
			go func() {
				defer ptyFile.Close()

				_, _ = io.Copy(io.Discard, ptyFile) //nolint:errcheck // Linux ends it with an error when the command exits
			}()
		}

		// Check this before stdout since we rely on the value of stdout.
		if stderrR == nil {
			if stdoutR == nil {
				// In this case, stdout is coming from one pty and there's no distinction between the two streams.
				// Note(erd): 99% sure this case is the standard interactive app. There's no point to distinguish the two.
				stderrR = io.NopCloser(bytes.NewReader(nil))
				stderrW = noopWriteCloser{}
			} else {
				stderrR = ptyFile
				stderrW = ptyFile
			}
		}

		if stdoutR == nil {
			stdoutR = ptyFile
			stdoutW = ptyFile
		}
	} else {
		execCmd.SysProcAttr = commandSysProcAttr(false)

		stdinPipeW, err := execCmd.StdinPipe()
		if err != nil {
			return nil, errors.Wrap(err)
		}

		stdin = stdinPipeW

		if stderrR == nil {
			stderrPipeR, err := execCmd.StderrPipe()
			if err != nil {
				return nil, errors.Wrap(err)
			}

			stderrR = stderrPipeR
			stderrW = noopWriteCloser{}
		}

		if stdoutR == nil {
			stdoutPipeR, err := execCmd.StdoutPipe()
			if err != nil {
				return nil, errors.Wrap(err)
			}

			stdoutR = stdoutPipeR
			stdoutW = noopWriteCloser{}
		}

		if err := execCmd.Start(); err != nil {
			return nil, errors.WrapPrefix(err, "error starting command")
		}

		// Close parent's copy of redirect pipe write ends so readers get
		// natural EOF when the child exits.
		if redirectStdout {
			stdoutW.Close()
			stdoutW = noopWriteCloser{}
		}

		if redirectStderr {
			stderrW.Close()
			stderrW = noopWriteCloser{}
		}
	}

	return NewLocalRunningCommand(
		execCmd,
		stdin,
		stdoutR,
		stdoutW,
		stderrR,
		stderrW,
		allocatePty,
		childCloser,
	), nil
}

// ListeningPort represents a port being listened on by a process.
type ListeningPort struct {
	Port     int
	Host     string
	Protocol string // "tcp" or "udp"
	PID      int
	Inode    uint64
}

// parseHexIP converts a hex-encoded IP address from /proc/net/{tcp,udp}{,6} to a string.
// IPv4 addresses are 8 hex chars (4 bytes in host byte order).
// IPv6 addresses are 32 hex chars (16 bytes, 4 groups of 4 bytes each in host byte order).
//
// Note: This assumes little-endian host byte order (x86_64, arm64). All platforms this code
// runs on (Linux remote daemons) are little-endian. If Go's /proc parsing were ever needed on
// big-endian, the byte reversal here would need to be conditional.
func parseHexIP(hexStr string) string {
	b, err := hex.DecodeString(hexStr)
	if err != nil {
		return hexStr
	}

	switch len(b) {
	case 4:
		// IPv4: stored in host byte order (little-endian on x86), so bytes are reversed.
		return net.IP{b[3], b[2], b[1], b[0]}.String()
	case 16:
		// IPv6: 4 groups of 4 bytes, each group in host byte order.
		ip := make(net.IP, 16)

		for i := range 4 {
			ip[i*4+0] = b[i*4+3]
			ip[i*4+1] = b[i*4+2]
			ip[i*4+2] = b[i*4+1]
			ip[i*4+3] = b[i*4+0]
		}

		return ip.String()
	default:
		return hexStr
	}
}

// parseProcNetEntries parses the content of a /proc/net/{tcp,udp}{,6} file and returns
// listening ports matching the given state.
func parseProcNetEntries(content, protocol, state string) []ListeningPort {
	lines := strings.Split(content, "\n")
	ports := make([]ListeningPort, 0, len(lines))

	for _, line := range lines[1:] { // skip header
		fields := strings.Fields(line)
		if len(fields) < 10 {
			continue
		}

		if fields[3] != state {
			continue
		}
		// field 1 is local_address (hex_ip:hex_port)
		parts := strings.Split(fields[1], ":")
		if len(parts) != 2 {
			continue
		}

		port, err := strconv.ParseInt(parts[1], 16, 32)
		if err != nil {
			continue
		}

		inode, err := strconv.ParseUint(fields[9], 10, 64)
		if err != nil {
			continue
		}

		ports = append(ports, ListeningPort{
			Port:     int(port),
			Host:     parseHexIP(parts[0]),
			Protocol: protocol,
			Inode:    inode,
		})
	}

	return ports
}

// findShellPath finds the most relevant set SHELL for the current user.
func findShellPath() (string, error) {
	shellPath, ok := os.LookupEnv("SHELL")
	if ok {
		return shellPath, nil
	}

	currentUser, err := user.Current()
	if err != nil {
		return "", errors.WrapPrefix(err, "error determining current user")
	}

	passwdRd, err := os.ReadFile("/etc/passwd")
	if err != nil {
		return "", errors.WrapPrefix(err, "error reading /etc/passwd")
	}

	// Match user to the "shell" (login command)
	/*
		root:x:0:0:root:/root:/bin/bash
		daemon:x:1:1:daemon:/usr/sbin:/usr/sbin/nologin
		bin:x:2:2:bin:/bin:/usr/sbin/nologin
		sys:x:3:3:sys:/dev:/usr/sbin/nologin
		sync:x:4:65534:sync:/bin:/bin/sync
		games:x:5:60:games:/usr/games:/usr/sbin/nologin
		man:x:6:12:man:/var/cache/man:/usr/sbin/nologin
		lp:x:7:7:lp:/var/spool/lpd:/usr/sbin/nologin
		mail:x:8:8:mail:/var/mail:/usr/sbin/nologin
		news:x:9:9:news:/var/spool/news:/usr/sbin/nologin
		uucp:x:10:10:uucp:/var/spool/uucp:/usr/sbin/nologin
		proxy:x:13:13:proxy:/bin:/usr/sbin/nologin
		www-data:x:33:33:www-data:/var/www:/usr/sbin/nologin
		backup:x:34:34:backup:/var/backups:/usr/sbin/nologin
		list:x:38:38:Mailing List Manager:/var/list:/usr/sbin/nologin
		irc:x:39:39:ircd:/run/ircd:/usr/sbin/nologin
		_apt:x:42:65534::/nonexistent:/usr/sbin/nologin
		nobody:x:65534:65534:nobody:/nonexistent:/usr/sbin/nologin
	*/

	scanner := bufio.NewScanner(bytes.NewReader(passwdRd))
	for scanner.Scan() {
		lineSplit := strings.Split(scanner.Text(), ":")
		if len(lineSplit) != 7 {
			// invalid format
			continue
		}

		if lineSplit[0] != currentUser.Username {
			continue
		}

		shellPath = lineSplit[6]

		break
	}

	if shellPath == "" {
		return "", errors.New("failed to find shell path")
	}

	return shellPath, nil
}

// makeShellCommand sets up a command to for running a shell starting in a CWD.
func makeShellCommand(shellPath string, cwd string) []string {
	cmd := []string{shellPath}

	if len(cwd) == 0 {
		return cmd
	}

	return append(cmd, "-c", fmt.Sprintf("cd %s && %s", QuotePathForShell(cwd), QuotePathForShell(shellPath)))
}

// bashSignalTraps makes bash exit with the status of the command it runs when a signal, which goes to the
// whole process group, reaches both. Without a trap bash dies from the signal and hides how the command
// ended. With one it first waits for the command. It handles SIGINT that way by itself.
//
// SIGUSR1 and SIGUSR2 do not end the shell unless they ended the command. When the shell was running a
// builtin instead of a command, or the code of bashDebugTrap, it exits as if the signal had ended it. That
// code records which it was, because bash 3.2 does not have the command in BASH_COMMAND once another trap runs.
//
// Bash runs these traps only between commands. A signal that arrives while bash starts a command is held back until the
// command ends, so that a second signal is needed to end it sooner. A builtin that waits would hold it back until there
// is input, so _graft_disarm takes the traps away before one, and a signal ends bash at once. It leaves alone the traps
// that the command itself has set in their place, and _graft_arm sets only those again that were taken away. The colon
// is a command before which bash runs the trap of a signal that has just arrived. Taking the trap away would drop it.
// If the command has set an EXIT trap, _graft_disarm does nothing, because a signal that ends bash at once skips that trap.
// Bash 5.2 loses a signal that arrives while it reads the text of a $(...), which it does each time it runs one, unless
// the signal ends bash at once. What runs before a command has backquotes instead, which bash does not read that way.
//
// _graft_skip_assignments removes the assignments in front of the command in _graft_start, whose values can have
// spaces in quotes or in $(...). Bash needs seconds to take a large text apart, so an assignment with 1,000 or more
// characters from it to the end of the command counts as a read, whatever comes after it. If a signal ends a
// program there, graft reports the status of the signal and not that of the program.
var bashSignalTraps = `_graft_on_signal() { local status=$?; ` +
	`[[ ! $_graft_command || $status == 0 && " builtin keyword " == *" $(type -t "${_graft_command%% *}") "* ]] && ` +
	`status=$((128 + $(kill -l $1))); ` +
	`[[ $1 == USR? && $status -le 128 ]] || exit $status; }; ` +
	`_graft_arm() { local signal; [[ ! $_graft_disarmed ]] || for signal in TERM HUP QUIT USR1 USR2; do ` +
	`[[ $_graft_disarmed != *$signal* ]] || trap "_graft_on_signal $signal" $signal; done; _graft_disarmed=; }; ` +
	"_graft_disarm() { local signal traps=`trap -p TERM HUP QUIT USR1 USR2 EXIT`; :; " + `[[ $traps != *" EXIT" ]] || return 0; ` +
	`for signal in TERM HUP QUIT USR1 USR2; do ` +
	`[[ $traps != *"'_graft_on_signal $signal'"* ]] || { trap - $signal; _graft_disarmed+=" $signal"; }; done; }; ` +
	`_graft_skip_assignments() { local quote name=${_graft_start%%=*}; ` +
	`while [[ $_graft_start == *=* && $name == [a-zA-Z_]* && ${name%+} != *[!a-zA-Z0-9_]* ]]; do ` +
	`[[ ${#_graft_start} -lt 1000 ]] || { _graft_start=read; return 0; }; _graft_start=${_graft_start#*=}; ` +
	"while [[ $_graft_start == [!\\ ]* ]]; do case $_graft_start in " +
	"[\\'\\\"\\`]*) quote=${_graft_start:0:1}; _graft_start=${_graft_start#?}; _graft_start=${_graft_start#*\"$quote\"} ;; " +
	`"\$("*) _graft_start=${_graft_start#??}; _graft_start=${_graft_start#*")"} ;; ` +
	`"\\"*) _graft_start=${_graft_start#?}; _graft_start=${_graft_start#?} ;; ` +
	`*) _graft_start=${_graft_start#?}; _graft_start=${_graft_start#"${_graft_start%%[!a-zA-Z0-9_/.:,-]*}"} ;; esac; done; ` +
	`_graft_start=${_graft_start# }; name=${_graft_start%%=*}; done; }; ` +
	`_graft_disarmed="TERM HUP QUIT USR1 USR2"; _graft_arm; ` + bashDebugTrap("")

// bashDebugTrap returns shell code that makes bash run hook before each command, for shells with bashSignalTraps. It
// records the command once nothing is left to do before it, and none until then. It records none for a builtin that waits,
// because a signal that reaches bash there is what ends it, whatever $? is. A signal ends bash at once while hook
// runs. The hook is in a function because bash reads the text of a trap each time, with the $(...) in it.
func bashDebugTrap(hook string) string {
	var define, run string
	if hook != "" {
		define, run = "_graft_hook() { _graft_disarm; "+hook+"; }; ", "_graft_hook; "
	}

	return define + `trap 'case $BASH_COMMAND in _graft_on_signal*) ;; *) _graft_next=$BASH_COMMAND; _graft_command=; ` + run +
		`_graft_start=$_graft_next; case $_graft_next in *=*) ` +
		`case $_graft_next in *" read"*|*" mapfile"*|*" wait"*) _graft_skip_assignments ;; esac ;; esac; ` +
		`case $_graft_start in read|"read "*|mapfile*|readarray*|wait|"wait "*|"select "*) _graft_disarm; _graft_next= ;; ` +
		`*) _graft_arm ;; esac; _graft_command=$_graft_next ;; esac' DEBUG; `
}

// makeCommandWrappedInShell sets up a command to for running a command in a chosen shell starting in a CWD.
func makeCommandWrappedInShell(
	shellPath string,
	cwd string,
	rawCommand string,
	arguments []string,
	withSudo bool,
	shellHookPrefix string,
) []string {
	wrappedCmd := make([]string, 0, 1)

	if filepath.Base(shellPath) == "bash" {
		if shellHookPrefix == "" {
			// Bash 4.4 and later replaces itself with the command on the last line unless it has traps. The command
			// then reports its own status, and on Linux gets the signal that the kernel sends when the daemon dies.
			wrappedCmd = append(wrappedCmd, "(( BASH_VERSINFO[0] * 100 + BASH_VERSINFO[1] >= 404 )) || { "+bashSignalTraps+"}\n")
		} else {
			wrappedCmd = append(wrappedCmd, bashSignalTraps)
		}
	}

	if shellHookPrefix != "" {
		wrappedCmd = append(wrappedCmd, shellHookPrefix)
	}

	if len(cwd) != 0 {
		wrappedCmd = append(wrappedCmd, fmt.Sprintf("cd %s && ", QuotePathForShell(cwd)))
	}

	if withSudo {
		wrappedCmd = append(wrappedCmd, "sudo ")
	}

	wrappedCmd = append(wrappedCmd, rawCommand)

	// reconstruct the arguments into one string, adding quotes where needed
	for _, arg := range arguments {
		if strings.ContainsFunc(arg, unicode.IsSpace) {
			arg = fmt.Sprintf("%q", arg)
		}

		wrappedCmd = append(wrappedCmd, " "+arg)
	}

	return []string{shellPath, "-c", strings.Join(wrappedCmd, "")}
}

type noopWriteCloser struct {
	io.Writer
}

func (w noopWriteCloser) Close() error {
	return nil
}
