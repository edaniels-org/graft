package main

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"

	"github.com/edaniels/graft/errors"
	graft "github.com/edaniels/graft/pkg"
)

const (
	daemonOutLogName   = "out.log"
	daemonErrorLogName = "error.log"

	// daemonLogMaxBytes is the size past which a daemon log is moved aside. "graft logs" sends a remote
	// daemon's current logs in one gRPC message, which holds at most 4 MiB.
	daemonLogMaxBytes = 2 << 20
	// daemonLogCheckInterval is how often a running daemon checks the size of its logs.
	daemonLogCheckInterval = 10 * time.Second
)

// capDaemonLogs keeps the logs that this process's stdout and stderr write to near daemonLogMaxBytes until
// ctx is done. It works on the streams themselves, so it covers panics and logs that launchd or systemd
// opened. Streams that go elsewhere, such as a terminal, are left alone.
func capDaemonLogs(ctx context.Context, role graft.ServerRole) {
	logsPath, err := graft.DaemonLogsPathForCurrentHost(role)
	if err != nil {
		slog.ErrorContext(ctx, "error finding daemon logs", "error", err)

		return
	}

	logPaths := map[*os.File]string{}

	for stream, name := range map[*os.File]string{os.Stdout: daemonOutLogName, os.Stderr: daemonErrorLogName} {
		path := filepath.Join(logsPath, name)
		if info, err := os.Stat(path); err == nil && writesTo(stream, info) {
			logPaths[stream] = path
		}
	}

	if len(logPaths) == 0 {
		return
	}

	ticker := time.NewTicker(daemonLogCheckInterval)
	defer ticker.Stop()

	for {
		for stream, path := range logPaths {
			if err := followDaemonLog(stream, path, daemonLogMaxBytes); err != nil {
				slog.ErrorContext(ctx, "error rotating daemon log", "path", path, "error", err)
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// followDaemonLog points stream at the log at path if that is no longer the file it writes to, which is
// after this call or another daemon that shares the log moves it aside.
func followDaemonLog(stream *os.File, path string, maxBytes int64) error {
	log, err := openDaemonLog(path, maxBytes)
	if err != nil {
		return err
	}
	defer log.Close()

	info, err := log.Stat()
	if err != nil {
		return errors.Wrap(err)
	}

	if writesTo(stream, info) {
		return nil
	}

	return errors.Wrap(unix.Dup2(int(log.Fd()), int(stream.Fd())))
}

// openDaemonLog opens the log at path for appending. A log past maxBytes is first moved to path.1, replacing
// the one kept there.
func openDaemonLog(path string, maxBytes int64) (*os.File, error) {
	if info, err := os.Stat(path); err == nil && info.Size() > maxBytes {
		if err := os.Rename(path, path+".1"); err != nil {
			return nil, errors.Wrap(err)
		}
	}

	log, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, graft.FilePerms)
	if err != nil {
		return nil, errors.Wrap(err)
	}

	return log, nil
}

// writesTo reports whether stream is open on the file that info describes.
func writesTo(stream *os.File, info os.FileInfo) bool {
	streamInfo, err := stream.Stat()

	return err == nil && os.SameFile(streamInfo, info)
}
