//go:build darwin && cgo

package main

/*
#include <errno.h>
#include <signal.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <unistd.h>

static struct rlimit initial_open_files;

// Records the limit on open files that this process was started with. Go raises it before any Go code can read it.
__attribute__((constructor)) static void record_open_files(void) {
	getrlimit(RLIMIT_NOFILE, &initial_open_files);
}

// Replaces this process with the program at path, which gets the initial limit on open files. Only returns if that
// fails, with errno set.
static void replace_process(const char *path, char **argv, char **envv) {
	struct rlimit raised;
	struct sigaction ignore = {.sa_handler = SIG_IGN}, on_preempt, on_child_exit;

	getrlimit(RLIMIT_NOFILE, &raised);
	setrlimit(RLIMIT_NOFILE, &initial_open_files);
	sigaction(SIGURG, &ignore, &on_preempt);
	sigaction(SIGCHLD, &ignore, &on_child_exit);
	execve(path, argv, envv);

	int failure = errno;
	sigaction(SIGURG, &on_preempt, NULL);
	sigaction(SIGCHLD, &on_child_exit, NULL);
	setrlimit(RLIMIT_NOFILE, &raised);
	errno = failure;
}
*/
import "C"

import (
	"unsafe"

	"github.com/edaniels/graft/errors"
)

// replaceProcess replaces this process with the program at path, like syscall.Exec, and only returns if that fails.
//
// macOS can kill a program with SIGILL if the one it replaces gets a signal that it handles during the exec. Two such
// signals are likely in a daemon that stops. SIGCHLD comes from each child that ends, and the Go runtime sends SIGURG to
// its threads to preempt them. syscall.Exec waits until all of the latter have arrived, which is never once one was
// meant for a thread that macOS does not let it signal, such as those that run file watcher callbacks. Here both signals
// are ignored during the exec, so there is nothing to wait for. Ignoring them is one C call with the exec, because Go
// code can be paused in between, and without SIGURG possibly forever. The new program starts with both ignored, until its
// Go runtime handles them.
func replaceProcess(path string, args, env []string) error {
	cPath := C.CString(path)
	defer C.free(unsafe.Pointer(cPath)) //nolint:nlreturn // about code that cgo generates

	cArgs, freeArgs := cStrings(args)
	defer freeArgs()

	cEnv, freeEnv := cStrings(env)
	defer freeEnv()

	_, err := C.replace_process(cPath, &cArgs[0], &cEnv[0]) //nolint:nlreturn // about code that cgo generates

	return errors.Wrap(err)
}

// cStrings returns a C copy of values, which ends with NULL, and a func that frees the strings in it.
func cStrings(values []string) ([]*C.char, func()) {
	copies := make([]*C.char, len(values)+1)
	for i, value := range values {
		copies[i] = C.CString(value)
	}

	return copies, func() {
		for _, value := range copies {
			C.free(unsafe.Pointer(value))
		}
	}
}
