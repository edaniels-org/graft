package main

import (
	"github.com/spf13/cobra"

	graft "github.com/edaniels/graft/pkg"
)

var (
	syncTo      string
	syncDestDir string
	syncGit     bool
	syncInclude []string
	syncDiscard bool
	syncReset   bool
)

var syncCmd = &cobra.Command{
	Use:   "sync [flags] [source]",
	Short: "Sync files to a remote connection",
	Long: "Sync files to a remote connection, in both directions and from then on.\n\n" +
		"A sync halts, without changing any file, when one side suddenly has none of its\n" +
		"files. The reason can be a disk that is not mounted. `graft sync` then says which\n" +
		"side it is. Once the files are back, `graft sync` goes on where it was. To fill\n" +
		"that side from the other one instead, use --discard-history.\n\n" +
		"The halt ends when the local daemon restarts. Files that are still missing then\n" +
		"count as deleted if others are back, and are deleted on the other side too. So to\n" +
		"restore files by hand, fill another directory and move it into place when it is\n" +
		"complete.\n\n" +
		"Without --dest-dir, a directory that is synced already keeps its destination.\n\n" +
		"With --discard-history the local version of everything that differs wins, also over\n" +
		"all files in a remote directory where there is a local file of that name. Files that\n" +
		"were deleted on one side only come back. Do not use it while a disk is away that\n" +
		"will come back: once it is back, its files replace newer local ones, and local files\n" +
		"that it does not have are deleted.\n\n" +
		"Remote files that lose against a local version, and local files that are replaced or\n" +
		"deleted right after graft connected, are kept on this machine for 7 days. `graft sync`\n" +
		"says how many there are and where.",
	Args: cobra.MaximumNArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		client, ctx := newClient(cmd.Context(), cmd, args, true)
		defer client.Close()

		toConn := syncTo
		if toConn == "" {
			selectResp, err := client.SelectConnectionForCWD(ctx)
			if err != nil {
				return cliExit(cmd, args, "--to required (no connection detected for current directory)", 1)
			}

			toConn = selectResp.GetConnectionName()
		}

		return client.Sync(ctx, graft.SyncParams{
			SourceDir:        parseSyncArgs(args),
			DestDir:          syncDestDir,
			ToConnectionName: toConn,
			SyncGit:          syncGit,
			SyncInclude:      syncInclude,
			DiscardHistory:   syncDiscard,
			ResetIgnores:     syncReset,
		})
	},
}

func parseSyncArgs(args []string) string {
	if len(args) == 0 {
		return ""
	}

	return args[0]
}

func init() {
	syncCmd.Flags().StringVarP(&syncTo, "to", "t", "", "Target connection (detected from CWD if omitted)")
	syncCmd.RegisterFlagCompletionFunc("to", completeConnectionNames) //nolint:errcheck
	syncCmd.Flags().StringVar(&syncDestDir, "dest-dir", "", "Destination directory (the current one of a directory that is synced already)")
	syncCmd.Flags().BoolVar(&syncGit, "git", false, "Also replicate the source's .git one-way (remote git is read-only)")
	// StringArray (not StringSlice) so brace patterns like '**/*.{pb.go,pb2.py}'
	// are not split on their commas.
	syncCmd.Flags().StringArrayVar(&syncInclude, "include-ignored", nil,
		"Gitignore-style pattern synced bidirectionally even though .gitignore excludes it (repeatable, e.g. '**/*_pb2.py')")
	syncCmd.Flags().BoolVar(&syncDiscard, "discard-history", false,
		"Sync as if for the first time: each side gets the files that only the other has, and the local version wins where both differ")

	syncCmd.Flags().BoolVar(&syncReset, "reset-ignores", false,
		"Use the .gitignore files as they are now, also if they ignore less than before, so that files that were left out are synced")

	rootCmd.AddCommand(syncCmd)
}
