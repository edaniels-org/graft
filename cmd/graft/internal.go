package main

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
	graft "github.com/edaniels/graft/pkg"
)

var reportCwdPID uint64

var reportCwdCmd = &cobra.Command{
	Use:    "report-cwd [flags] <cwd>",
	Short:  "Report current working directory (shell hook plumbing)",
	Hidden: true,
	Args:   cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		if err := reportCwd(cmd.Context(), reportCwdPID, args[0]); err != nil {
			return cliExit(cmd, args, err, 1)
		}

		return nil
	},
}

const (
	// reportCwdTimeout is how long a prompt waits for a daemon that does not answer.
	reportCwdTimeout = 500 * time.Millisecond
	// reportCwdPause is how long the prompts after that one do not wait at all, unless the daemon answers again before.
	reportCwdPause = 10 * time.Second
)

// reportCwd tells the daemon the directory of a session. If the daemon did not answer in time, a file in the folder of the
// session has the last directory since then. The daemon takes it from there once it works again, and removes the file.
func reportCwd(ctx context.Context, pid uint64, cwd string) error {
	sessionPath, err := graft.SessionPath(pid)
	if err != nil {
		return errors.Wrap(err)
	}

	unanswered := filepath.Join(sessionPath, graft.UnansweredCWDFileName)
	if info, statErr := os.Stat(unanswered); statErr == nil && time.Since(info.ModTime()).Abs() < reportCwdPause {
		errors.Unchecked(os.WriteFile(unanswered, []byte(cwd), graft.FilePerms))
		errors.Unchecked(os.Chtimes(unanswered, time.Time{}, info.ModTime())) // the pause is not longer for that

		return errors.New("the daemon did not answer a moment ago")
	}

	ctx, cancel := context.WithTimeout(ctx, reportCwdTimeout)
	defer cancel()

	err = sendCwd(ctx, pid, cwd)
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		errors.Unchecked(os.WriteFile(unanswered, []byte(cwd), graft.FilePerms))
	}

	return err
}

func sendCwd(ctx context.Context, pid uint64, cwd string) error {
	client, ctx, err := graft.NewLocalClient(ctx, os.Stdout, os.Stderr, nil, false, logger)
	if err != nil {
		return errors.Wrap(err)
	}
	defer client.Close()

	return errors.Wrap(client.UpdateSessionCWD(ctx, pid, cwd))
}

var (
	runShimmedPID  uint64
	runShimmedCwd  string
	runShimmedCmd  string
	runShimmedSudo bool
)

var runShimmedArgvCmd = &cobra.Command{
	Use:    "run-shimmed-argv [flags] [args...]",
	Short:  "Run a shimmed command with its raw arguments (shim script plumbing)",
	Args:   cobra.ArbitraryArgs,
	Hidden: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		client, ctx := newClient(cmd.Context(), cmd, args, false)
		defer client.Close()

		exitCode, err := client.RunShimmedCommand(
			ctx,
			runShimmedCmd,
			args,
			runShimmedPID,
			runShimmedCwd,
			runShimmedSudo,
		)
		if err != nil {
			// The user ran another command, so the message has to say that it comes from graft.
			return cliExit(cmd, args, "graft: "+status.Convert(err).Message(), 1)
		}

		return cliExit(cmd, args, "", exitCode)
	},
}

func init() {
	reportCwdCmd.Flags().Uint64Var(&reportCwdPID, "pid", 0, "Session PID")
	errors.Unchecked(reportCwdCmd.MarkFlagRequired("pid"))

	runShimmedArgvCmd.Flags().Uint64Var(&runShimmedPID, "pid", 0, "Session PID")
	errors.Unchecked(runShimmedArgvCmd.MarkFlagRequired("pid"))
	runShimmedArgvCmd.Flags().StringVar(&runShimmedCwd, "cwd", "", "Current working directory")
	errors.Unchecked(runShimmedArgvCmd.MarkFlagRequired("cwd"))
	runShimmedArgvCmd.Flags().StringVar(&runShimmedCmd, "cmd", "", "Command name")
	errors.Unchecked(runShimmedArgvCmd.MarkFlagRequired("cmd"))
	runShimmedArgvCmd.Flags().BoolVar(&runShimmedSudo, "sudo", false, "Run as sudo")

	rootCmd.AddCommand(reportCwdCmd)
	rootCmd.AddCommand(runShimmedArgvCmd)
}
