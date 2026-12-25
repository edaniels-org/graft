//go:build !(darwin && cgo)

package main

import (
	"syscall"

	"github.com/edaniels/graft/errors"
)

// replaceProcess replaces this process with the program at path, and only returns if that fails.
func replaceProcess(path string, args, env []string) error {
	return errors.Wrap(syscall.Exec(path, args, env))
}
