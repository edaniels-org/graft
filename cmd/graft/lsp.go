package main

import (
	"os"

	"github.com/spf13/cobra"

	graft "github.com/edaniels/graft/pkg"
)

var lspCmd = &cobra.Command{
	Use:   "lsp <remote-executable> [args...]",
	Short: "Serve LSP proxy to a remote language server",
	Args:  cobra.MinimumNArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		client, ctx, err := graft.NewLocalClient(
			cmd.Context(),
			os.Stdout,
			os.Stderr,
			func(err error) error {
				return cliExit(cmd, args, err, 1)
			},
			false,
			logger,
		)
		if err != nil {
			return graft.ExecLocalLSP(args[0], args[1:])
		}
		defer client.Close()

		return client.ServeLSP(ctx, args[0], args[1:])
	},
}

func init() {
	// The flags after the executable are its own.
	lspCmd.Flags().SetInterspersed(false)

	rootCmd.AddCommand(lspCmd)
}
