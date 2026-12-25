<div align="center">

# <a href="https://graft.run"><img src="assets/logo.svg" width="36" height="36" alt="Graft logo"></a> [graft](https://graft.run)

A local-first remote development platform. Work with remote files and commands as if they were local.

[![CI](https://github.com/edaniels/graft/actions/workflows/ci.yml/badge.svg)](https://github.com/edaniels/graft/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

> **Note:** This project is still in alpha development. Breaking changes may be made. Issues and contributions are welcome!

</div>

## Supported Platforms

|       | Local (client) | Remote (target) |
| ----- | -------------- | --------------- |
| macOS | yes            |                 |
| Linux | yes            | yes             |

## Install

```bash
curl --proto '=https' --tlsv1.2 -sSf https://graft.run/install.sh | sh
```

Options: `--install-dir <dir>`, `--version <tag>`

## Quick Start

**1. Activate shell integration** (add to your shell rc file):

```bash
# bash: ~/.bashrc, zsh: ~/.zshrc
eval "$(graft activate zsh)"
```

Put it at the end of the file, so that a prompt or a `DEBUG` trap that the file sets does not replace what graft adds. If something sets your prompt anew each time, as some themes do, put `$GRAFT_CONNECTION` in it yourself.

This lets graft track your working directory so commands like `run`, `shell`, `sync`, and `forward` can automatically detect which connection to use.

**2. Start the daemon:**

```bash
graft daemon service install   # auto-start on login
```

The daemon runs in the background and manages your remote connections. It gets the `PATH` and the `XDG_*`, `GRAFT_*` and `DOCKER_*` settings of the shell that you install it from. If those change, uninstall and install the service again.

**3. Connect to a remote machine:**

```bash
graft connect . user@host:~/project --sync
```

This connects your current directory (`.`) to `~/project` on the remote host, with `--sync` to enable bidirectional file synchronization. You can also use `graft init` to save connection settings to a `graft.yaml` file for repeated use.

**4. Use it from within the connected directory:**

```bash
graft run make build           # run a command remotely
graft shell                    # open a remote shell
graft sync                     # sync files to the remote
graft forward go make          # forward commands to the remote
```

All of these commands detect the connection from your current directory. You can also specify a connection explicitly with `--to <connection>`, or pin a connection to your shell session with `graft use <connection>`.

Interactive commands and shells persist on the remote if your terminal or connection dies, and they can be picked back up:

```bash
graft run -d npm run dev       # start a command detached; prints its id
graft run -d --name build make # the same, with a name to use instead of the id
graft ps                       # list commands the remote daemons manage
graft wait <id>                # wait for it to end, print its last lines, exit with its status
graft attach <id>              # re-attach, replaying recent output
graft detach <id>              # disconnect its client; the command keeps running
graft kill <id>                # terminate a command's process group
graft rm <id>                  # remove a finished command and its output
```

`graft wait` only watches. Nothing that ends it, such as Ctrl-C, reaches the command or its attached client, and any number of waits can watch one command. It keeps waiting while the connection is down or a graft daemon restarts. To start waiting while the connection is down, name it with `--to`, since graft cannot ask it for the id then. A name also needs `--to` while any other connection is down, since that one could have it too. With `--timeout 10m` it gives up after that long and exits with 124. If it fails itself, for example because there is no such command, it exits with 125. A command can exit with those too, so the last line on stderr always says which it was: `exited with status 124`, or `is still running`, or `has no known exit status` if the connection was down at the timeout. Stdout gets only the last lines of the command's stdout (20, or `--lines`).

To wait with a limit, use `graft wait --timeout`, and never `timeout 60 graft attach`: attach forwards the SIGTERM, which ends the command.

A command started with `-d`, or one that ran for a while without its client, stays after it ends. `graft ps`, `graft wait` and `graft attach` show its status and output as often as you like, also after the remote daemon restarted. It goes away with `graft rm`, 7 days after it ended, or once 100 newer ones have ended on that remote. Running commands are never removed. One that was cut off by a restart of its host or container is listed as `exited(unknown)`, and `graft wait` exits with 125 for it.

If the network drops mid-command (laptop sleep, SSH blip), attached commands resume automatically once the connection reconnects, and disconnected commands are held for up to an hour awaiting re-attach. Commands started kept (`-d`, interactive runs and shells) also survive the remote daemon restarting, crashing or being upgraded: each runs under a small holder process, and the next daemon picks them up under the same id. Kept commands replay the most recent 1MiB per stream, dropping older history tmux-style, and graft says on stderr how much is missing. Redirect the output of a long job to a file on the remote if you need all of it. Piped commands that are not kept get TCP-like semantics instead: no output is ever dropped, and the command blocks in write once the buffer fills until its consumer returns. Their input is complete too: graft sends again what had not arrived. If the remote daemon can not tell how much did, because it has an older version or was restarted, `graft run` ends with an error.

`graft kill` sends one signal, SIGTERM unless you name another one, and does not follow up with SIGKILL. A program that ignores SIGTERM can outlive the shell of its command. `graft kill -s KILL <id>` ends it, also after the command itself has ended, as long as `graft ps` lists the command. What a piped command leaves running after a Ctrl-C is not listed and runs on, as with ssh.

Signals sent to graft during a run or attach (Ctrl-C, SIGTERM, SIGQUIT, SIGUSR1/2) are forwarded to the remote command, like a local foreground process. A command that a signal ends has the exit status that its shell gives it, which is 128 plus the signal's number if the signal ended the shell, such as 143 for SIGTERM. That is so even if a program that the shell was running handled the signal and exited with a status of its own. Closing the terminal (SIGHUP) detaches instead of forwarding, so kept commands survive it. Ctrl-] in an interactive run or attach leaves the same way, and `graft detach <id>` from another terminal detaches a command and keeps it alive.

If the remote has [mise](https://mise.jdx.dev), its tools follow the directory within a command line, as in `graft run 'cd web && node -v'`. In bash before 5.1 that makes `PIPESTATUS` unusable for all but the last command of a pipeline. Use `set -o pipefail` there, but not for a pipeline in the background, whose status can still be wrong.

## Use with Claude Code

If you use [Claude Code](https://claude.com/claude-code), install the graft plugin so Claude knows how to use graft for remote development. It covers running commands, syncing files, forwarding ports, and diagnosing connection issues:

```
/plugin marketplace add edaniels/graft
/plugin install graft@graft
```

The plugin auto-triggers when you're working in a graft-managed directory, so you can keep using Claude Code normally; it will reach for `graft run`, `graft sync`, and `graft status` instead of raw `ssh`/`scp` where appropriate. It also installs a `SessionStart` hook that automatically tells Claude which connection, shimmed commands, and port forwards apply to the directory it started in, so it doesn't have to guess or ask.

## Commands

| Command      | Description                                                          |
| ------------ | -------------------------------------------------------------------- |
| `connect`    | Connect to a remote machine (SSH or Docker)                          |
| `disconnect` | Disconnect from a remote connection                                  |
| `run`        | Run a command on the remote                                          |
| `wait`       | Wait for a detached command and exit with its status                 |
| `shell`      | Open a remote shell                                                  |
| `sync`       | Sync files to the remote                                             |
| `forward`    | Forward local commands, ports, or the SSH agent to the remote ([details](#ssh-agent-forwarding)) |
| `env`        | Manage environment variable forwarding ([details](#environment-variable-forwarding)) |
| `use`        | Pin a connection to the current shell session                        |
| `status`     | Show connection status                                               |
| `doctor`     | Check environment setup and diagnose issues                          |
| `lsp`        | Proxy a language server running on the remote ([details](#remote-language-servers-lsp)) |
| `init`       | Generate a graft.yaml configuration file for future `graft connect`s |

## Connection selection

When you run a command like `graft run` or `graft shell`, graft needs to know which connection to use. It follows this hierarchy:

1. **Explicit** - `--to <connection>` on the command line
2. **Session pin** - set with `graft use <connection>`, applies to the current shell
3. **CWD-based** - automatically detected from your working directory based on each connection's local root

`graft use` is useful when you have multiple connections and want to lock your shell to a specific one:

```bash
graft use labos          # pin this shell to the "labos" connection
graft shell              # opens a shell on labos, regardless of cwd
graft use --clear        # resume CWD-based auto-selection
```

A pin lasts until you clear it, close the shell or remove the connection. It does not end when the connection drops: commands then fail with an error instead of running somewhere else. It covers what you type in that shell. A script that runs `graft run` selects the connection by its working directory, so give it `--to`.

## Forwarded commands

`graft forward make` makes `make` run on the connection instead of locally, in every shell that has graft activated and has selected that connection. `sudo make` follows it.

A forwarded command never falls back to a local command of the same name because its connection is down. It prints an error and exits with a non-zero status until the connection is back:

```
$ make
graft: connection not connected: dev (Reconnecting), so make did not run; see 'graft status'
```

This also holds while the graft daemon restarts. To run the local command again, remove the forward (`graft forward remove make`) or the connection (`graft disconnect dev`); both work while the connection is down.

When several connections forward the same command, the connection that the shell has selected runs it. To reach every connection from every shell, forward with a prefix:

```bash
graft forward --prefix --to dev make     # adds dev-make
graft forward --prefix --to build make   # adds build-make
```

Only prefixed commands that you add yourself, with `graft forward --prefix` or `graft connect --forward-prefix`, exist in every shell. Those from the `graft.yaml` of a project exist only where its connection is selected, so that a repository cannot replace commands elsewhere.

Characters in a connection name that are not safe in a command name become `_` in the prefix. If a name could still mean two connections, it runs on neither and the error lists them.

`graft forward which make` prints the connection a command runs on and the others that forward it, and `graft status` lists the commands of each connection.

## When a synced directory loses its files

Sync works in both directions and cannot tell files that you deleted from files that went missing, so if a remote
directory comes back with only some of its files, the local copies of the others are deleted. Graft
[keeps them for 7 days](#files-that-a-sync-replaced-or-deleted).

If the remote directory has none of the synced files when graft connects, for example because its disk is not mounted, the
sync halts and changes nothing on either side, even if there are other files. `graft sync` then fails, says which
directory it is, and shows what you can do:

- Bring the files back and run `graft sync` again. It goes on where it was, so newer edits on either side survive.
  The halt ends when the local daemon restarts, for example with your computer, or after `graft disconnect`. Files that are
  still missing then count as deleted if others are back, and their local copies are moved away. So to restore files by hand,
  fill another directory and move it into place when it is complete.
- If `.gitignore` ignored all files, correct it and run `graft sync --reset-ignores`.
- Run `graft sync --discard-history`, with the other flags that the message shows, to fill the directory from the other
  side. Graft then syncs as if for the first time: each side gets the files that only the other has, and where a file
  differs, the local one wins. Never do this for a disk that will come back: once it is back, its files replace newer
  local ones, and local files that it does not have are deleted.

Graft also syncs as if for the first time, without halting, often after `graft disconnect`, and if a connection has
another host than before (another SSH host key of the same type, or another container). The local file then wins over
remote edits that were not synced before that. This happens at each start of a machine that makes new host keys then.

Files that disappear while graft is connected, or on the local side, halt the sync only if there were two or more files or
directories at the top and all are gone. Otherwise they are deleted on the other side too.

When graft makes a new container for a connection, because the old one is gone or because you disconnected before, the
sync starts with your local files. They win over files of the same name in the image, and files that only the image has
are copied to you.

The container has the name of the connection. If another container has that name, `graft connect` fails and leaves it
alone. That can also be one that graft made for an earlier connection, for example if Docker was not running when you
disconnected.

## Files that a sync replaced or deleted

Graft copies these files to a folder on your machine before the sync replaces or deletes them, and keeps them for 7 days:

- Remote files whose content was never on your side, when the local version wins. This is so when both sides changed a
  file, and when graft syncs two directories for the first time.
- Local files that the remote replaces or deletes right after graft connected, since the remote may have an old copy or
  have lost files.
- All files of a side, if those on the other side are gone all at once.

`graft sync` and `graft status` say how many there are and where, and you can copy them back from there. A symbolic link
is kept as a file with its target in it.

If a file can not be kept, for example because a program writes to it all the time, it stays as it is on both sides and
the other files are synced. `graft sync` and `graft status` name it, and graft tries again after some seconds. If there is no
space left for graft's own state, the sync can stop until there is.

Not kept are:

- Local files that change because of an edit or a deletion on the remote while graft is connected, also if the whole
  remote directory is swapped for another one.
- Remote files that you replaced or deleted locally after they were synced. This includes a local directory that lost
  files or came from an old backup while graft was not connected.
- What the remote changes in `.git` while graft is connected.

## What a sync leaves out or does late

- If a directory has a path of more than 4,096 bytes below the synced directory, the sync changes nothing on either side
  until that directory is shorter or gone. `graft status` names it.
- Another disk that is mounted inside a synced directory is not synced. `graft status` lists it as a problem.
- On Linux, what you mount into a synced directory while graft is connected is only noticed at the next connect. Until then,
  the files and edits in it are not synced.
- On Linux, each directory needs an inotify watch. If the system has no room for all of them, changes on that side are only
  noticed every 10 seconds, and its daemon log says so. A larger `fs.inotify.max_user_watches`, set with `sysctl`, makes
  room.
- If a host stops answering, it can take a minute until `graft sync` and `graft status` say so.
- Graft's own state folder is never synced, also if it is in the directory.

## Syncing .git (read-only remote git)

By default graft does not sync `.git`, so git commands on the remote fail with
`fatal: not a git repository`. Opt in to a one-way replica of your local
`.git` with:

```bash
graft sync --git             # or: graft connect --sync --sync-git
```

or `syncGit: true` on a synchronization in the daemon config (and
`syncGit: true` on a destination in `graft.yaml`).

The replica makes the remote's git **read-only**: `git status`, `log`,
`diff`, `blame`, and `rev-parse` all work, but anything the remote writes to
`.git` is reverted on the next flush. In particular:

- Remote `git commit`/`branch`/`tag`/`fetch` appear to succeed, then
  silently evaporate seconds later. Commit locally instead.
- **Never run `git stash`, `git checkout <branch>`, or `git reset --hard` on
  the remote.** Their working-tree changes flow back to your local machine
  through the two-way file sync while the git metadata reverts; `git stash`
  in particular reverts your edits on both sides and then loses the stash.
- Git's transient files (`*.lock`, temp objects, `gc.pid`) are never
  replicated, so a local `index.lock` can't wedge remote git.

Nothing comes back from the remote's `.git`, so its hooks and configuration never
reach your machine. The remote can read yours, also a password in a remote's URL.

The initial sync transfers your entire `.git` (which can be large), and a
local `git gc`/repack re-transfers the rewritten packfiles.

## Syncing gitignored files (e.g. generated code)

By default sync skips what the `.gitignore` files in the synced directory and
below it ignore, also if git tracks the file. It does not read your global one or
`.git/info/exclude`, which are only for your machine, so add their lines to a
`.gitignore` if those files should stay there. Unlike in git, `*.{jpg,png}` means
both endings, and upper and lower case always differ, also on a Mac.

**A file is left out if a `.gitignore` ignores it now, or did at an earlier connect.**
`graft sync --reset-ignores` forgets the earlier ones. So a change to a `.gitignore`, on either side,
never sends a file by itself.

- Graft reads the files when it connects. `graft sync` alone does not apply new rules, so connect
  again after you add or rename a directory whose own `.gitignore` names files that should not be synced.
- After you remove a rule, or switch to a branch with fewer rules, the old ones still count. `graft sync`
  says so at once, and `graft status` from the next connect on. For a directory that is gone, neither
  says anything.
- A new exception, such as `!keep.log`, needs `--reset-ignores` if an old rule could match the same
  file. Otherwise it counts at the next connect.
- Files that were synced before and are ignored now stay on both sides as they are. `graft status` tells
  how many there are and names a few, until `graft sync` has said so too. If more files are left out
  before that, it tells of those instead.
- A synced directory that you rename, or make anew and connect as a new one, starts with its files.
- Like git, graft does not follow a `.gitignore` that is a symbolic link, so use a copy. If one below the
  top is a link or can not be read, nothing in its directory is synced until that is corrected, and
  graft names it. If it is the one at the top, the old rules stay, or if there are none, the sync fails.
- If the files below the top have more than about 20,000 rules, or fewer in directories with long
  paths, new ones there do not count, and graft says so. The first sync of such a directory fails.

Leaving out ignored files is usually what you want, but not for generated files you deliberately
keep out of git yet still need on both ends, like generated protobufs for
example, that a build on the remote produces and you want mirrored back locally.

Use `--include-ignored` (repeatable) to sync a gitignore-style pattern even
though `.gitignore` excludes it:

```bash
graft sync --include-ignored '**/*_pb2.py' --include-ignored '**/*.pb.go'
# or: graft connect --sync --sync-include-ignored '**/*_pb2.py'
```

or `syncInclude` on a synchronization in the daemon config (and on a
destination in `graft.yaml`):

```yaml
destinations:
  myconn:
    host: myhost
    user: ubuntu
    syncTo: ~/mydir
    sync: true
    syncInclude:
      - "**/*_pb2.py"
      - "**/*.pb.go"
```

One caveat, inherited from how git and the sync engine both work: you **cannot
re-include a file whose parent directory is ignored outright**. Ignore a
directory's *contents* (`gen/**`), not the directory itself (`gen/`), or the
scan prunes the directory before the re-include is ever consulted. graft warns
you (right in the `graft sync` output, and in the daemon log for config-driven
syncs) when an include pattern is shadowed this way, so it never fails
silently.

## SSH agent forwarding

Forward your local SSH agent to a connection so remote commands (e.g. `git push`
over SSH) can use your local keys, with no manual setup:

```bash
graft forward --agent --to myconn          # start forwarding
graft forward remove --agent --to myconn   # stop forwarding
```

`--agent` is a flag, not a subcommand, so it can never be confused with
forwarding a real command or port literally named "agent" (e.g. some
`*-agent` daemon).

This is a persistent, per-connection setting, not a one-off action: once enabled,
graft keeps the forward alive for as long as the connection is up, automatically
re-establishing it after reconnects or daemon restarts. It's opt-in per
connection; nothing is forwarded by default.

The daemon finds the agent through its own `SSH_AUTH_SOCK`, and `graft status` says
if it can not reach one. macOS sets the variable for the login service. On Linux, run
`systemctl --user import-environment SSH_AUTH_SOCK` and then
`systemctl --user restart graft-daemon`, again after each login if the path of your
agent's socket changes.

## Environment variable forwarding

Stop retyping `FOO_API_KEY=$FOO_API_KEY FOO_APP_KEY=$FOO_APP_KEY graft run ...` for
vars that rarely change. `graft env forward` persists an allowlist of variable
names (glob patterns like `FOO_*` are supported) that `graft run` resolves from
your live shell environment on every invocation:

```bash
graft env forward FOO_API_KEY FOO_APP_KEY --to myconn   # add to the forward list
graft env forward list --to myconn                    # see what's forwarded
graft env forward remove FOO_API_KEY --to myconn       # stop forwarding a name
```

Only the names/patterns are persisted, never values - each `graft run` re-reads
them from whatever is currently in your shell. The one-off inline form
(`VAR=val graft run ...`) still works and takes precedence over the persisted
list when both name the same variable. It works for each command of a line that
you type in a shell with graft activated, but not inside a function, inside a
script that did not activate graft itself, or in bash inside a subshell.

## Remote language servers (LSP)

Point your editor's LSP client at graft instead of the language server binary:

```jsonc
"command": ["graft", "lsp", "rust-analyzer"]
```

Arguments of the server follow its name, as in `["graft", "lsp",
"pyright-langserver", "--stdio"]`.

`graft lsp <server>` is a stdio LSP proxy. It starts `<server>` on the
connection matching your working directory (falling back to a local `<server>`
if the remote does not have one) and rewrites `file://` URIs between the local
and remote sides using the connection's path remappings, so the server sees
remote paths while your editor sees local ones.

### Files that only exist on the remote (`graft://` URIs)

Definitions often land in files outside the synced tree that only exist on the
remote: the cargo registry, rust std sources, a Go module cache. The proxy
rewrites those to `graft://<connection>/<remote-path>` URIs and serves their
content read-only through the LSP 3.18 `workspace/textDocumentContent`
request, so goto-definition opens the exact bytes the server analyzed, with no
local copy of the toolchain required. Hover and further navigation keep
working from inside those buffers; editing and saving them does not (they are
read-only views).

This requires an LSP client that supports `workspace/textDocumentContent`
(proposed in LSP 3.18). Tested with Sublime Text's LSP package (>= 2.13.0).

### Sublime Text setup

In `Preferences > Package Settings > LSP > Settings`:

```jsonc
{
  "clients": {
    "rust-remote": {
      "enabled": true,
      "selector": "source.rust",
      "command": ["graft", "lsp", "rust-analyzer"],
      // Attach to graft:// buffers so goto-def and hover keep working from
      // inside remote-only sources (the default is ["file"] only).
      "schemes": ["file", "graft"],
      // Syntax highlighting for those read-only buffers.
      "syntax_map": {
        "graft": "Packages/Rust/Rust.sublime-syntax"
      }
    }
  }
}
```

Editors title these buffers with the last segment of the URI, so graft marks
the file name with the connection it came from, keeping the extension intact
for editors that infer the language from it: goto-definition into the cargo
registry opens a tab named `context@myconn.rs` rather than a bare
`context.rs` that looks local. The marker is stripped before any path reaches
the language server or the remote filesystem.

## Projects and workspaces

Instead of passing flags to `graft connect` every time, you can save connection settings in a `graft.yaml` file.

### Project config

A project config lives in a project directory and defines how to connect:

```bash
graft init . ubuntu@myhost:~/mydir --name myconn --sync --forward make
```

This creates a `graft.yaml`:

```yaml
version: v1
forward:
  - make
destinations:
  myconn:
    host: myhost
    user: ubuntu
    syncTo: ~/mydir
    sync: true
```

Then `graft connect` with no arguments from that directory reads the config automatically. It takes no flags then but `--background`, since all other settings come from the file.

Sync sends a `graft.yaml` to the remote but takes no change from there, since the file decides where `graft connect` goes and
what it sets up on your machine. If the remote has a new or changed one, or has deleted it, `graft sync` and `graft status`
name it until both sides are the same again, so make the change on your machine too. To delete a directory in which the remote
has another `graft.yaml`, delete it on both sides.

The same goes for a `.git` file, which a worktree or submodule has, since it decides where git looks for its configuration. All
other files are taken from the remote. So a remote that you sync with can change what you run locally, such as a `Makefile`, an
`.envrc`, editor settings, git hooks that are kept in the project, or a git directory with another name.

### Workspace config

A workspace groups multiple projects under a shared root. Create one with:

```bash
cd ~/work
graft init --workspace
```

This creates a `graft.yaml` with `workspace: true`. When you run `graft connect` from a project directory inside the workspace, graft walks up the directory tree looking for the workspace root. If found and `syncWorkspace` is enabled, the entire workspace directory is synced rather than just the project subdirectory.

```
~/work/                  <- workspace root (graft.yaml with workspace: true)
  infra/
    projectA/            <- project (graft.yaml with destinations)
    projectB/            <- project (graft.yaml with destinations)
```

### Background connections

Connections created with `--background` are excluded from CWD-based auto-selection. This is useful for auxiliary connections (e.g. a shared build server) that you only want to use explicitly via `--to` or `graft use`:

```bash
graft connect . user@build-server --background --name build
graft use build          # explicitly switch to it
```

## Architecture

See [docs/architecture.md](docs/architecture.md) for how graft works internally.

## Security

Graft checks SSH host keys against your known_hosts files and asks about new hosts, as `ssh` does. See [docs/architecture.md#security-model](docs/architecture.md#security-model).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines, including our [AI usage policy](CONTRIBUTING.md#ai-usage-policy). This project uses AI tools responsibly - all code is human-reviewed before merging, and all contributions must disclose AI usage.

## Development

All build/test/lint commands use [`just`](https://github.com/casey/just):

```justfile
just graft-dev    # build and install for local dev
just test         # run tests
just lint         # run all linters
```

See the `justfile` for the full list of recipes.
