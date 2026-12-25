package main

import (
	"strings"

	"github.com/spf13/cobra"

	"github.com/edaniels/graft/errors"
)

var (
	errCommandRequired = errors.NewBare("command required")
	errFlagRequiresVal = errors.NewBare("requires a value")
)

var runCmd = &cobra.Command{
	Use:                "run [-t <connection>] [-m <pattern>] [-d [--name <name>]] <command> [args...]",
	Short:              "Run a command on a remote connection",
	Args:               cobra.ArbitraryArgs,
	DisableFlagParsing: true,
	ValidArgsFunction:  completeRunArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		ra, helpRequested, err := parseRunArgs(args)
		if helpRequested {
			return cmd.Help()
		}
		if err != nil {
			return cliExit(cmd, args, err, 1)
		}

		client, ctx := newClient(cmd.Context(), cmd, args, false)
		defer client.Close()

		if ra.detach {
			if ra.match != "" {
				return cliExit(cmd, args, errors.New("--detach cannot be combined with --match"), 1)
			}

			if detachErr := client.RunCommandDetached(ctx, ra.command[0], ra.command[1:], ra.to, ra.pty, ra.name); detachErr != nil {
				return cliExit(cmd, args, detachErr, 1)
			}

			return cliExit(cmd, args, "", 0)
		}

		if ra.pty {
			return cliExit(cmd, args, errors.New("--pty requires --detach"), 1)
		}

		if ra.name != "" {
			return cliExit(cmd, args, errors.New("--name requires --detach"), 1)
		}

		var exitCode int
		if ra.match != "" {
			exitCode, err = client.RunCommandMultiTarget(ctx, ra.command[0], ra.command[1:], ra.match)
		} else {
			exitCode, err = client.RunCommand(ctx, ra.command[0], ra.command[1:], ra.to)
		}
		if err != nil {
			return cliExit(cmd, args, err, 1)
		}

		return cliExit(cmd, args, "", exitCode)
	},
}

func init() {
	rootCmd.AddCommand(runCmd)
}

func completeRunArgs(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	// Complete connection names after --to/-t.
	if len(args) > 0 && (args[len(args)-1] == "--to" || args[len(args)-1] == "-t") {
		return completeConnectionNames(cmd, args, toComplete)
	}

	if after, ok := strings.CutPrefix(toComplete, "--to="); ok {
		return completeConnectionNames(cmd, args, after)
	}

	return nil, cobra.ShellCompDirectiveDefault
}

type runArgs struct {
	to      string
	match   string
	detach  bool
	pty     bool
	name    string
	command []string
}

func parseRunArgs(args []string) (runArgs, bool, error) {
	var ra runArgs

	valueFlags := map[string]*string{
		"--to": &ra.to, "-t": &ra.to,
		"--match": &ra.match, "-m": &ra.match,
		"--name": &ra.name,
	}

	i := 0
	for i < len(args) {
		arg := args[i]

		if arg == "--" {
			rest := args[i+1:]
			if len(rest) == 0 {
				return runArgs{}, false, errors.Errorf("%w", errCommandRequired)
			}

			ra.command = rest

			return ra, false, nil
		}

		if arg == "--help" || arg == "-h" {
			return runArgs{}, true, nil
		}

		if value, ok := valueFlags[arg]; ok {
			if i+1 >= len(args) {
				return runArgs{}, false, errors.Errorf("flag %q %w", arg, errFlagRequiresVal)
			}

			*value = args[i+1]
			i += 2

			continue
		}

		if name, after, ok := strings.Cut(arg, "="); ok && strings.HasPrefix(name, "--") && valueFlags[name] != nil {
			*valueFlags[name] = after
			i++

			continue
		}

		if arg == "--detach" || arg == "-d" {
			ra.detach = true
			i++

			continue
		}

		if arg == "--pty" {
			ra.pty = true
			i++

			continue
		}

		// First non-flag argument starts the command.
		ra.command = args[i:]

		return ra, false, nil
	}

	return runArgs{}, false, errors.Errorf("%w", errCommandRequired)
}
