package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
	graft "github.com/edaniels/graft/pkg"
)

var psTo string

var psCmd = &cobra.Command{
	Use:   "ps",
	Short: "List commands managed by remote daemons",
	RunE: func(cmd *cobra.Command, args []string) error {
		client, ctx := newClient(cmd.Context(), cmd, args, false)
		defer client.Close()

		if err := client.PrintManagedCommands(ctx, psTo); err != nil {
			return cliExit(cmd, args, err, 1)
		}

		return nil
	},
}

var attachTo string

var attachCmd = &cobra.Command{
	Use:   "attach <id or name>",
	Short: "Re-attach to a managed command, replaying recent output",
	Long: "Re-attach to a managed command, replaying recent output. A command that\n" +
		"has exited can be attached to any number of times.\n\n" +
		"To only wait for a command, use `graft wait`. `timeout 60 graft attach`\n" +
		"ends the command, because the SIGTERM is forwarded.\n\n" +
		"Signals sent to graft while attached (Ctrl-C, SIGTERM, SIGQUIT,\n" +
		"SIGUSR1/2) are forwarded to the command, like a local foreground\n" +
		"process. Ctrl-] leaves the attachment the way closing the terminal\n" +
		"does: a kept command keeps running. `graft detach <command-id>` from\n" +
		"another terminal detaches and keeps the command alive regardless of\n" +
		"its previous policy.",
	Args:              cobra.ExactArgs(1),
	ValidArgsFunction: completeCommandIDs,
	RunE: func(cmd *cobra.Command, args []string) error {
		client, ctx := newClient(cmd.Context(), cmd, args, false)
		defer client.Close()

		exitCode, err := client.AttachManagedCommand(ctx, args[0], attachTo)
		if err != nil {
			return cliExit(cmd, args, err, 1)
		}

		return cliExit(cmd, args, "", exitCode)
	},
}

var detachTo string

var detachCmd = &cobra.Command{
	Use:   "detach <id or name>",
	Short: "Disconnect a command's attached client, leaving it running",
	Long: "Disconnect whatever client is attached to a managed command. The\n" +
		"command keeps running (it is flipped to keep-alive) and can be\n" +
		"re-attached with `graft attach`.",
	Args:              cobra.ExactArgs(1),
	ValidArgsFunction: completeCommandIDs,
	RunE: func(cmd *cobra.Command, args []string) error {
		client, ctx := newClient(cmd.Context(), cmd, args, false)
		defer client.Close()

		if err := client.DetachManagedCommand(ctx, args[0], detachTo); err != nil {
			return cliExit(cmd, args, err, 1)
		}

		return nil
	},
}

var (
	killTo     string
	killSignal string
)

var killCmd = &cobra.Command{
	Use:   "kill <id or name>",
	Short: "Signal a managed command's process group",
	Long: "Signal a managed command's process group, SIGTERM by default.\n\n" +
		"It sends one signal and does not follow up with SIGKILL. A program that\n" +
		"ignores SIGTERM ends with --signal KILL, also after the command that\n" +
		"started it has ended, as long as 'graft ps' lists that command.",
	Args:              cobra.ExactArgs(1),
	ValidArgsFunction: completeCommandIDs,
	RunE: func(cmd *cobra.Command, args []string) error {
		client, ctx := newClient(cmd.Context(), cmd, args, false)
		defer client.Close()

		if err := client.KillManagedCommand(ctx, args[0], killTo, killSignal); err != nil {
			return cliExit(cmd, args, err, 1)
		}

		return nil
	},
}

const waitDefaultLines = 20

var (
	waitTo      string
	waitTimeout time.Duration
	waitLines   int
)

var waitCmd = &cobra.Command{
	Use:   "wait <id or name>",
	Short: "Wait for a managed command to exit and return its exit status",
	Long: "Wait for a managed command to exit, print the last lines of its output, and\n" +
		"exit with its exit status.\n\n" +
		"It only watches: it does not attach, and signals that end `graft wait` do\n" +
		"not reach the command. It returns at once for a command that has already\n" +
		"exited, and keeps waiting while the connection is down.\n\n" +
		"Exit status:\n" +
		"  124  the timeout passed first\n" +
		"  125  graft wait failed, for example because there is no such command\n" +
		"  any other is the command's own\n\n" +
		"A command can exit with 124 or 125 too. The last line on stderr says which\n" +
		"it was, \"exited with status 124\" or \"is still running\". It says \"has no\n" +
		"known exit status\" if the connection was down when the timeout passed.",
	Args: func(cmd *cobra.Command, args []string) error {
		if err := cobra.ExactArgs(1)(cmd, args); err != nil {
			return cliExit(cmd, args, err, graft.WaitFailedExitCode)
		}

		return nil
	},
	ValidArgsFunction: completeCommandIDs,
	RunE: func(cmd *cobra.Command, args []string) error {
		if waitTimeout < 0 {
			return cliExit(cmd, args, "--timeout must not be negative", graft.WaitFailedExitCode)
		}

		// There is nothing to clean up or forward, so signals end this process as they do any other.
		signal.Reset(syscall.SIGINT, syscall.SIGTERM)

		client, ctx, err := graft.NewLocalClient(cmd.Context(), os.Stdout, os.Stderr, nil, false, logger)
		if err != nil {
			return cliExit(cmd, args, err, graft.WaitFailedExitCode)
		}
		defer client.Close()

		exitCode, err := client.WaitManagedCommand(ctx, args[0], waitTo, waitTimeout, waitLines)
		if err != nil {
			return cliExit(cmd, args, err, graft.WaitFailedExitCode)
		}

		return cliExit(cmd, args, "", exitCode)
	},
}

var rmTo string

var rmCmd = &cobra.Command{
	Use:   "rm <id or name>...",
	Short: "Remove managed commands that have exited, with their output",
	Long: "Remove managed commands that have exited, with their output. Without it, they\n" +
		"stay for 7 days, and at most 100 of them on each remote.",
	Args:              cobra.MinimumNArgs(1),
	ValidArgsFunction: completeCommandIDs,
	RunE: func(cmd *cobra.Command, args []string) error {
		client, ctx := newClient(cmd.Context(), cmd, args, false)
		defer client.Close()

		return forEach(args, os.Stderr, func(commandID string) error {
			if err := client.RemoveManagedCommand(ctx, commandID, rmTo); err != nil {
				return cliExit(cmd, args, err, 1)
			}

			return nil
		})
	},
}

// forEach calls do with each argument, also after one that fails. It returns the last error and prints the others.
func forEach(args []string, stderr io.Writer, do func(arg string) error) error {
	var lastErr error

	for _, arg := range args {
		err := do(arg)
		if err == nil {
			continue
		}

		if lastErr != nil {
			fmt.Fprintln(stderr, graft.Printable(lastErr.Error()))
		}

		lastErr = err
	}

	return lastErr
}

// completeCommandIDs completes the ids of managed commands, each described by its name and command line.
func completeCommandIDs(cmd *cobra.Command, _ []string, _ string) ([]string, cobra.ShellCompDirective) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	client, ctx, err := graft.NewLocalClient(ctx, os.Stdout, os.Stderr, nil, false, logger)
	if err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	defer client.Close()

	commands, err := client.ListManagedCommands(ctx, cmd.Flag("to").Value.String())
	if err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}

	return commandCompletions(commands), cobra.ShellCompDirectiveNoFileComp
}

// commandCompletions returns the completions for the commands. The remotes chose all the text, and a shell can put a
// candidate on the command line without quotes, such as the start that several have in common. So a candidate starts
// with an id that no other one has, which leaves out ids that two remotes claim.
func commandCompletions(commands []*graftv1.CommandInfo) []string {
	count := map[string]int{}
	for _, info := range commands {
		count[info.GetCommandId()]++
	}

	ids := make([]string, 0, len(commands))

	for _, info := range commands {
		if id := info.GetCommandId(); graft.IsCommandID(id) && count[id] == 1 {
			ids = append(ids, cobra.CompletionWithDesc(id, graft.PrintableLine(info.GetName()+" "+info.GetCommand())))
		}
	}

	return ids
}

func init() {
	psCmd.Flags().StringVarP(&psTo, "to", "t", "", "Only list commands on this connection")
	psCmd.RegisterFlagCompletionFunc("to", completeConnectionNames) //nolint:errcheck

	attachCmd.Flags().StringVarP(&attachTo, "to", "t", "", "Connection the command runs on (searched if unset)")
	attachCmd.RegisterFlagCompletionFunc("to", completeConnectionNames) //nolint:errcheck

	detachCmd.Flags().StringVarP(&detachTo, "to", "t", "", "Connection the command runs on (searched if unset)")
	detachCmd.RegisterFlagCompletionFunc("to", completeConnectionNames) //nolint:errcheck

	killCmd.Flags().StringVarP(&killTo, "to", "t", "", "Connection the command runs on (searched if unset)")
	killCmd.RegisterFlagCompletionFunc("to", completeConnectionNames) //nolint:errcheck
	killCmd.Flags().StringVarP(&killSignal, "signal", "s", "", "Signal name to send (default SIGTERM)")

	waitCmd.Flags().StringVarP(&waitTo, "to", "t", "", "Connection the command runs on (searched if unset)")
	waitCmd.RegisterFlagCompletionFunc("to", completeConnectionNames) //nolint:errcheck
	waitCmd.Flags().DurationVar(&waitTimeout, "timeout", 0, "Give up after this long, such as 90s or 10m (default no limit)")
	waitCmd.Flags().IntVarP(&waitLines, "lines", "n", waitDefaultLines, "How many of the last lines of stdout and of stderr to print")
	waitCmd.SetFlagErrorFunc(func(cmd *cobra.Command, err error) error {
		return cliExit(cmd, nil, err, graft.WaitFailedExitCode)
	})

	rmCmd.Flags().StringVarP(&rmTo, "to", "t", "", "Connection the command ran on (searched if unset)")
	rmCmd.RegisterFlagCompletionFunc("to", completeConnectionNames) //nolint:errcheck

	rootCmd.AddCommand(waitCmd)
	rootCmd.AddCommand(rmCmd)
	rootCmd.AddCommand(psCmd)
	rootCmd.AddCommand(attachCmd)
	rootCmd.AddCommand(detachCmd)
	rootCmd.AddCommand(killCmd)
}
