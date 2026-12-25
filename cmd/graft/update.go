package main

import (
	"context"
	"fmt"
	"os"

	"github.com/fatih/color"
	"github.com/spf13/cobra"

	"github.com/edaniels/graft/errors"
	graft "github.com/edaniels/graft/pkg"
)

var updateCheck bool

var updateCmd = &cobra.Command{
	Use:   "update",
	Short: "Update graft to the latest version",
	RunE: func(cmd *cobra.Command, args []string) error {
		return runUpdate(cmd.Context(), cmd, args)
	},
}

func init() {
	updateCmd.Flags().BoolVar(&updateCheck, "check", false, "Only check if an update is available")

	rootCmd.AddCommand(updateCmd)
}

func runUpdate(ctx context.Context, cmd *cobra.Command, args []string) error {
	lock, err := graft.AcquireUpdateLock()
	if err != nil {
		return cliExit(cmd, args, err, 1)
	}
	defer lock.Close()

	client := graft.ReleaseClientFromConfig()

	currentVersion := graft.VersionString()
	fmt.Fprintf(os.Stderr, "Current version: %s\n", currentVersion)
	fmt.Fprintf(os.Stderr, "Checking for updates...\n")

	result, err := graft.CheckForUpdate(ctx, client, currentVersion)
	if err != nil {
		return cliExit(cmd, args, err, 1)
	}

	if !result.UpdateAvailable {
		if result.IsDevBuild {
			fmt.Fprintf(os.Stderr, "Dev build (%s) cannot be updated. Install a release version first.\n", currentVersion)
		} else {
			fmt.Fprintf(os.Stderr, "Already up to date (%s).\n", result.LatestVersion)
		}

		return nil
	}

	fmt.Fprintf(os.Stderr, "New version available: %s\n", color.GreenString(result.LatestVersion))

	if result.ReleaseNotes != "" {
		fmt.Fprintf(os.Stderr, "\nRelease notes:\n")

		for _, line := range graft.ReleaseNotesLines(result.ReleaseNotes) {
			fmt.Fprintf(os.Stderr, "  %s\n", line)
		}

		fmt.Fprintln(os.Stderr)
	}

	if updateCheck {
		fmt.Fprintf(os.Stderr, "Run 'graft update' to install it.\n")

		return nil
	}

	fmt.Fprintf(os.Stderr, "Downloading %s...\n", result.LatestVersion)

	tmpPath, targetPath, err := graft.DownloadAndVerify(ctx, client, result.LatestVersion)
	if err != nil {
		return cliExit(cmd, args, err, 1)
	}

	fmt.Fprintf(os.Stderr, "Checksum verified.\n")
	fmt.Fprintf(os.Stderr, "Replacing binary...\n")

	if err := graft.ReplaceBinary(tmpPath, targetPath); err != nil {
		os.Remove(tmpPath)

		return cliExit(cmd, args, err, 1)
	}

	fmt.Fprintf(os.Stderr, "Updated: %s → %s\n", currentVersion, color.GreenString(result.LatestVersion))

	restartDaemonAfterUpdate(ctx)

	return nil
}

func restartDaemonAfterUpdate(ctx context.Context) {
	// A daemon that was killed leaves its socket.
	client, rpcCtx, err := graft.NewLocalClient(ctx, os.Stdout, os.Stderr, nil, false, logger)
	if errors.Is(err, graft.ErrDaemonNotRunning) {
		fmt.Fprintf(os.Stderr, "No daemon running.\n")

		return
	}

	if err == nil {
		defer client.Close()

		fmt.Fprintf(os.Stderr, "Restarting daemon...\n")

		err = client.Restart(rpcCtx)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "warning: failed to restart daemon: %s\n", err)

		return
	}

	fmt.Fprintf(os.Stderr, "Daemon restarted.\n")
}
