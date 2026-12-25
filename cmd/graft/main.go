package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/edaniels/graft/errors"
	graft "github.com/edaniels/graft/pkg"
)

var rootCmd = &cobra.Command{
	Use:           "graft",
	Short:         "Local-first remote development platform",
	Version:       versionOutput(),
	SilenceUsage:  true,
	SilenceErrors: true,
}

func versionOutput() string {
	return graft.VersionString()
}

func main() {
	// Handle raw forwarder mode before CLI parsing; must bypass CLI framework
	// for raw stdin/stdout forwarding to work correctly with remote daemon
	if len(os.Args) >= 2 && os.Args[1] == "raw" {
		var identity string
		if len(os.Args) == 3 {
			identity = os.Args[2]
		}

		rawForwarderForRemote(identity)

		return
	}

	// A command holder (spawned by a remote daemon for a kept command) runs
	// before CLI parsing so it installs no signal handlers and reads no config.
	if len(os.Args) >= 2 && os.Args[1] == graft.CommandHolderSubcommand {
		os.Exit(graft.CommandHolderMain(os.Args[2:]))
	}

	code := runCLI()
	if code != 0 {
		os.Exit(code)
	}
}

// refuseUnknownArgs makes the commands below cmd that say nothing about their arguments refuse any. Cobra
// ignores them by default.
func refuseUnknownArgs(cmd *cobra.Command) {
	for _, sub := range cmd.Commands() {
		if sub.Args == nil {
			sub.Args = cobra.NoArgs
		}

		// cobra checks the arguments only of a command that runs
		if !sub.Runnable() {
			sub.DisableFlagsInUseLine = true
			sub.RunE = func(cmd *cobra.Command, _ []string) error { return cmd.Help() }
		}

		refuseUnknownArgs(sub)
	}
}

func runCLI() int {
	sigCtx, sigCancel := signal.NotifyContext(context.Background(),
		syscall.SIGINT,
		syscall.SIGTERM,
	)
	defer sigCancel()

	refuseUnknownArgs(rootCmd)

	err := rootCmd.ExecuteContext(sigCtx)
	if err == nil {
		return 0
	}

	var exitErr *exitCodeError
	if errors.As(err, &exitErr) {
		if exitErr.msg != "" {
			fmt.Fprintln(os.Stderr, graft.Printable(exitErr.msg))
		}

		return exitErr.code
	}

	fmt.Fprintln(os.Stderr, graft.Printable(err.Error()))

	return 1
}

func rawForwarderForRemote(identity string) {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		fmt.Fprint(os.Stderr, err.Error())
		os.Exit(1)
	}

	sockPath, err := graft.DaemonSocketPathForRemote(homeDir, identity)
	if err != nil {
		fmt.Fprint(os.Stderr, err.Error())
		os.Exit(1)
	}

	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: sockPath, Net: "unix"})
	if err != nil {
		fmt.Fprint(os.Stderr, err.Error())
		os.Exit(1)
	}

	//nolint:printf // okay
	fmt.Fprintf(os.Stdout, "ACK")

	// The daemon closes the connection once stdin ends, which ends this process.
	//nolint:errcheck
	go func() {
		io.Copy(conn, os.Stdin)
		conn.CloseWrite()
	}()
	//nolint:errcheck
	io.Copy(os.Stdout, conn)
}
