package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/edaniels/graft/errors"
	graft "github.com/edaniels/graft/pkg"
)

var (
	daemonReplace      bool
	daemonDetach       bool
	daemonAsRemote     bool
	daemonIsDaemonized bool
	daemonIsRestart    bool
	daemonIdentity     string
)

var daemonCmd = &cobra.Command{
	Use:   "daemon",
	Short: "Run the graft daemon server",
	RunE: func(_ *cobra.Command, _ []string) error {
		return runDaemon()
	},
}

var daemonLogsCmd = &cobra.Command{
	Use:   "logs",
	Short: "Show recent daemon logs",
	RunE: func(cmd *cobra.Command, args []string) error {
		client, ctx := newClient(cmd.Context(), cmd, args, true)
		defer client.Close()

		return client.PrintDaemonLogs(ctx)
	},
}

var daemonStopCmd = &cobra.Command{
	Use:   "stop",
	Short: "Stop the running daemon",
	RunE: func(cmd *cobra.Command, args []string) error {
		if warnIfServiceManaged() {
			return nil
		}

		client, ctx := newClient(cmd.Context(), cmd, args, true)
		defer client.Close()

		return client.Shutdown(ctx)
	},
}

var daemonRestartCmd = &cobra.Command{
	Use:   "restart",
	Short: "Restart the running daemon",
	RunE: func(cmd *cobra.Command, args []string) error {
		client, ctx := newClient(cmd.Context(), cmd, args, true)
		defer client.Close()

		return client.Restart(ctx)
	},
}

var daemonStatusConnection string

var daemonStatusCmd = &cobra.Command{
	Use:   "status",
	Short: "Show daemon health, version, and recent logs",
	RunE: func(cmd *cobra.Command, args []string) error {
		client, ctx := newClient(cmd.Context(), cmd, args, true)
		defer client.Close()

		return client.PrintDaemonStatus(ctx, daemonStatusConnection)
	},
}

func init() {
	daemonCmd.Flags().BoolVar(&daemonReplace, "replace", false, "Kill any existing daemon and take over")
	daemonCmd.Flags().BoolVarP(&daemonDetach, "detach", "d", false, "Run daemon in background")
	daemonCmd.Flags().BoolVar(&daemonAsRemote, "as-remote", false, "Run as a remote daemon")
	daemonCmd.Flags().StringVar(&daemonIdentity, "identity", "", "Remote daemon identity for socket namespacing")
	daemonCmd.Flags().BoolVar(&daemonIsDaemonized, "is-daemonized", false, "")
	daemonCmd.Flags().BoolVar(&daemonIsRestart, "is-restart", false, "")
	errors.Unchecked(daemonCmd.Flags().MarkHidden("is-daemonized"))
	errors.Unchecked(daemonCmd.Flags().MarkHidden("is-restart"))
	errors.Unchecked(daemonCmd.Flags().MarkHidden("identity"))

	daemonStatusCmd.Flags().StringVar(&daemonStatusConnection, "connection", "", "Connection to check status for")
	daemonStatusCmd.RegisterFlagCompletionFunc("connection", completeConnectionNames) //nolint:errcheck

	daemonCmd.AddCommand(daemonLogsCmd)
	daemonCmd.AddCommand(daemonStopCmd)
	daemonCmd.AddCommand(daemonRestartCmd)
	daemonCmd.AddCommand(daemonStatusCmd)

	rootCmd.AddCommand(daemonCmd)
}

func runDaemon() error {
	serverRole := graft.ServerRoleLocal
	if daemonAsRemote {
		serverRole = graft.ServerRoleRemote
	}

	if !daemonIsDaemonized && (daemonDetach || daemonAsRemote) {
		return serveDaemonize(serverRole)
	}

	runtimeCtx := setupRuntimeContext()
	defer runtimeCtx.Close(context.Canceled)

	daemonLogger, buffWriter, logLevel := graft.NewBufferedLogger(slog.LevelInfo)
	slog.SetDefault(daemonLogger)

	// For local daemons, load persistent identity to use when connecting to remotes.
	if serverRole == graft.ServerRoleLocal {
		localIdentity, identityErr := graft.DaemonIdentity()
		if identityErr != nil {
			return errors.WrapPrefix(identityErr, "error loading daemon identity")
		}

		daemonIdentity = localIdentity
	}

	logStartup(runtimeCtx.Ctx, daemonLogger)

	go capDaemonLogs(runtimeCtx.Ctx, serverRole)

	go checkForUpdateInBackground(runtimeCtx.Ctx, daemonLogger)

	var success bool

	defer func() {
		if success {
			return
		}

		if err := respondToDaemonizerSignal(success, daemonIsDaemonized, daemonIsRestart); err != nil {
			panic(err)
		}
	}()

	var rootConfig graft.RootConfig

	rootConfigPath, err := graft.RootConfigPathForCurrentHost(serverRole)
	if err != nil {
		return errors.Wrap(err)
	}

	if _, statErr := os.Stat(rootConfigPath); statErr != nil {
		if !errors.Is(statErr, os.ErrNotExist) {
			return errors.Wrap(statErr)
		}

		mkErr := os.MkdirAll(filepath.Dir(rootConfigPath), graft.DirPerms)
		if mkErr != nil {
			return errors.Wrap(mkErr)
		}

		persistErr := rootConfig.Persist(rootConfigPath)
		if persistErr != nil {
			return errors.Wrap(persistErr)
		}
	}

	reloadErr := rootConfig.Reload(rootConfigPath)
	if reloadErr != nil {
		slog.ErrorContext(runtimeCtx.Ctx, "error reloading config", "error", reloadErr.Error())

		return errors.Wrap(reloadErr)
	}

	server, err := graft.NewServer(
		&rootConfig,
		serverRole,
		rootConfigPath,
		daemonReplace,
		buffWriter,
		daemonIdentity,
		logLevel,
	)
	if err != nil {
		return errors.Wrap(err)
	}

	runtimeCtx.SignalStartupDone()

	// Bind the socket before signaling the parent. If we signal first the
	// caller's next dial races the bind and gets "connection failed".
	runErr := server.Run(runtimeCtx.Ctx)
	if runErr != nil {
		return errors.Wrap(runErr)
	}

	success = true
	if respondErr := respondToDaemonizerSignal(success, daemonIsDaemonized, daemonIsRestart); respondErr != nil {
		return respondErr
	}

	<-runtimeCtx.ShutdownSignal
	runtimeCtx.Close(errors.Wrap(graft.ErrShuttingDown))
	server.Close()

	if !server.RestartRequested() {
		return nil
	}

	return restart(runtimeCtx.Ctx, os.Args, os.Environ())
}

func restart(ctx context.Context, originalArgs []string, originalEnv []string) error {
	slog.WarnContext(ctx, "restarting")

	execAs, err := os.Executable()
	if err != nil {
		return errors.Wrap(err)
	}

	newArgs := slices.DeleteFunc(originalArgs, func(arg string) bool {
		return strings.Contains(arg, "is-restart")
	})
	newArgs = append(newArgs, "--is-restart")

	slog.WarnContext(ctx, "restarting with command", "arg0", execAs, "args", newArgs)

	if runtime.GOOS == "darwin" {
		if err := receiveMissingPreemptSignals(); err != nil {
			return err
		}
	}

	if err := syscall.Exec(execAs, newArgs, originalEnv); err != nil {
		return errors.Wrap(err)
	}

	return nil
}

// receiveMissingPreemptSignals sends this process SIGURG once per thread and waits for each to arrive. On macOS
// syscall.Exec waits until as many SIGURG have arrived as the Go runtime has sent to its threads to preempt them.
// File watcher callbacks run on dispatch threads, which macOS refuses to signal, so without this the wait can last
// forever. The runtime counts at most one missing signal per thread, and any SIGURG makes up for one. All of them
// have to arrive before the exec, because macOS can kill a program that gets a signal while it starts. The exec may
// no longer wait for a preemption that comes after this function, so call it once the daemon has stopped its work.
func receiveMissingPreemptSignals() error {
	received := make(chan os.Signal, 1)
	signal.Notify(received, syscall.SIGURG)

	threads, _ := runtime.ThreadCreateProfile(nil)
	for range threads {
		if err := syscall.Kill(os.Getpid(), syscall.SIGURG); err != nil {
			return errors.Wrap(err)
		}

		select {
		case <-received:
		case <-time.After(10 * time.Millisecond):
		}
	}

	// A preemption by the runtime also ends a wait above, so the last signal can still be on its way.
	time.Sleep(10 * time.Millisecond)

	return nil
}

type runtimeContext struct {
	Ctx               context.Context //nolint:containedctx // owned
	ShutdownSignal    <-chan os.Signal
	SignalStartupDone func()
	Close             func(reason error)
}

func setupRuntimeContext() runtimeContext {
	runCtx, cancel := context.WithCancelCause(context.Background())
	startupCtx, startupDone := context.WithCancel(runCtx)

	go func() {
		slowTimer := time.NewTimer(5 * time.Second)
		defer slowTimer.Stop()

		select {
		case <-startupCtx.Done():
		case <-slowTimer.C:
			fmt.Fprintln(os.Stderr, "startup is taking a while")
			graft.DumpGoroutines()
		}
	}()

	shutdown := make(chan os.Signal, 1)
	signal.Notify(shutdown, syscall.SIGINT, syscall.SIGTERM)

	var wg sync.WaitGroup

	dump := make(chan os.Signal, 1)
	signal.Notify(dump, syscall.SIGUSR1)
	wg.Go(func() {
		for {
			select {
			case <-dump:
				graft.DumpGoroutines()
			case <-runCtx.Done():
				return
			}
		}
	})

	return runtimeContext{runCtx, shutdown, startupDone, func(reason error) {
		defer wg.Wait()
		defer cancel(reason)
	}}
}

func logStartup(ctx context.Context, logger *slog.Logger) {
	buildVersion := graft.BuildVersion()
	fields := []any{"pid", os.Getpid()}

	if daemonIdentity != "" {
		fields = append(fields, "identity", daemonIdentity)
	}

	if buildVersion.Version != nil {
		fields = append(fields, "version", buildVersion.GetVersion())
	}

	if buildVersion.VcsRevision != nil {
		fields = append(fields, "vcs_revision", buildVersion.GetVcsRevision())
	}

	if buildVersion.VcsModified != nil {
		fields = append(fields, "vcs_modified", buildVersion.GetVcsModified())
	}

	if buildVersion.VcsTime != nil {
		fields = append(fields, "vcs_time", buildVersion.GetVcsTime())
	}

	if buildVersion.Notes != nil {
		fields = append(fields, "notes", buildVersion.GetNotes())
	}

	logger.InfoContext(ctx, graft.Name, fields...)
}

func serveDaemonize(role graft.ServerRole) error {
	newArgs := os.Args[1:]
	newArgs = append(newArgs, "--is-daemonized=true")
	cmd := exec.CommandContext(context.Background(), os.Args[0], newArgs...) //nolint:gosec // our args

	logsPath, err := graft.DaemonLogsPathForCurrentHost(role)
	if err != nil {
		panic(err)
	}

	if mkErr := os.MkdirAll(logsPath, graft.DirPerms); mkErr != nil {
		panic(mkErr)
	}

	outFile, err := openDaemonLog(filepath.Join(logsPath, daemonOutLogName), daemonLogMaxBytes)
	if err != nil {
		return err
	}

	errorLogPath := filepath.Join(logsPath, daemonErrorLogName)

	errorFile, err := openDaemonLog(errorLogPath, daemonLogMaxBytes)
	if err != nil {
		return err
	}

	// Startup errors are echoed from here on, past what earlier daemons logged.
	errorTail, err := os.Open(errorLogPath)
	if err != nil {
		return errors.Wrap(err)
	}

	if _, seekErr := errorTail.Seek(0, io.SeekEnd); seekErr != nil {
		return errors.Wrap(seekErr)
	}

	signalPipeR, signalPipeW, err := os.Pipe()
	if err != nil {
		panic(err)
	}

	cmd.Stdout = outFile
	cmd.Stderr = errorFile
	cmd.ExtraFiles = append(cmd.ExtraFiles, signalPipeW)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}

	if startErr := cmd.Start(); startErr != nil {
		panic(startErr)
	}

	// Only the child holds the write end from here, so a child that dies before its ack ends
	// the read below instead of blocking it forever.
	errors.Unchecked(signalPipeW.Close())

	go func() {
		for {
			if _, copyErr := io.Copy(os.Stderr, errorTail); copyErr != nil {
				return
			}

			time.Sleep(time.Millisecond)
		}
	}()

	var buf [1]byte
	// just read 1 byte
	rd, err := signalPipeR.Read(buf[:])
	if err != nil {
		return errors.WrapPrefix(err, "daemon exited before it was ready")
	}

	if rd != 1 || len(buf) != 1 {
		return errors.New("did not get first and only ack byte")
	}

	if buf[0] != 0 {
		// sleep a bit for some logs to maybe print above
		time.Sleep(3 * time.Second)

		return errors.Errorf("failed to daemonize (code=%d)", buf[0])
	}

	return nil
}

func checkForUpdateInBackground(ctx context.Context, logger *slog.Logger) {
	checkCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	client := graft.ReleaseClientFromConfig()

	result, err := graft.CheckForUpdate(checkCtx, client, graft.VersionString())
	if err != nil {
		return
	}

	if result.UpdateAvailable {
		logger.WarnContext(ctx, "a new version of graft is available",
			"latest", result.LatestVersion, "current", result.CurrentVersion)
	} else if !result.Skipped {
		logger.DebugContext(ctx, "no update available",
			"latest", result.LatestVersion, "current", result.CurrentVersion)
	}
}

func respondToDaemonizerSignal(ok bool, isDaemonized bool, isRestart bool) error {
	if !isDaemonized || isRestart {
		return nil
	}

	signalPipe := os.NewFile(3, "signal") // ExtraFiles are 3+i

	val := byte(0)
	if !ok {
		val = 1
	}

	if _, writeErr := signalPipe.Write([]byte{val}); writeErr != nil {
		return errors.Wrap(writeErr)
	}

	if closeErr := signalPipe.Close(); closeErr != nil {
		return errors.Wrap(closeErr)
	}

	return nil
}
