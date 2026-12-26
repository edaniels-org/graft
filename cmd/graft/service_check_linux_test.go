//go:build linux

package main

import (
	"os"
	"path/filepath"
	"testing"

	"go.viam.com/test"
)

func TestStoppedServiceDoesNotManageDaemon(t *testing.T) {
	home, binDir := t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PATH", binDir)

	unitDir := filepath.Join(home, ".config", "systemd", "user")
	test.That(t, os.MkdirAll(unitDir, 0o700), test.ShouldBeNil)
	test.That(t, os.WriteFile(filepath.Join(unitDir, "graft-daemon.service"), nil, 0o600), test.ShouldBeNil)

	// systemd keeps a stopped unit loaded, and a daemon that runs then was started by hand.
	for state, managed := range map[string]bool{"active": true, "activating": true, "inactive": false} {
		systemctl := "#!/bin/sh\necho LoadState=loaded; echo ActiveState=" + state + "\n"
		//nolint:gosec // must be executable
		test.That(t, os.WriteFile(filepath.Join(binDir, "systemctl"), []byte(systemctl), 0o755), test.ShouldBeNil)
		test.That(t, warnIfServiceManaged(), test.ShouldEqual, managed)
	}
}
