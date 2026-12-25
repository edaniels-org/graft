# Architecture

Graft is a local-first remote development platform. It runs commands and syncs files on remote machines (SSH or Docker) while making them feel local.

## Overview

```mermaid
graph LR
    shell["Shell (shimmed)"] -->|Unix socket| local["Local Daemon (graftd)"]
    local -->|gRPC over SSH/Docker| remote["Remote Daemon (graftd)"]
    remote --> cmds["Commands"]
    remote --> files["Files"]

    subgraph "Local machine"
        shell
        local
    end

    subgraph "Remote machine"
        remote
        cmds
        files
    end
```

The system has two tiers: a **local daemon** on your machine and a **remote daemon** on each target. Both are the same `graft` binary running in different modes (`graft daemon` vs `graft daemon --as-remote`). They communicate over gRPC.

## Server internals

```mermaid
graph TD
    server["Server"]
    server --> connMgr["ConnectionManager"]
    server --> sessMgr["SessionManager"]
    server --> syncMgr["Synchronization Manager (mutagen)"]
    server --> grpcSrv["gRPC Server"]

    connMgr --> conn1["Connection (SSH)"]
    connMgr --> conn2["Connection (Docker)"]
    conn1 --> rd1["remoteDaemon"]
    conn2 --> rd1
    conn1 --> sshConn["SSHConnector"]
    conn2 --> dockerConn["DockerConnector"]

    sessMgr --> sess1["Session (PID 1234)"]
    sessMgr --> sess2["Session (PID 5678)"]
    sess1 --> shims1["Shim directory"]
    sess2 --> shims2["Shim directory"]

    grpcSrv --> cmdSvc["Command service"]
    grpcSrv --> connSvc["Connection service"]
    grpcSrv --> sessSvc["Session service"]
    grpcSrv --> adminSvc["Administrative service"]
    grpcSrv --> portFwdSvc["Port forward service"]
```

## Daemons

### Local daemon

The local daemon listens on a Unix socket at `~/.local/state/graft/local/graftd.sock`. It manages:

- **Connections** - SSH and Docker connections to remote machines
- **Sessions** - active shell sessions and their shimmed commands
- **Synchronization** - bidirectional file sync via mutagen
- **Port forwarding** - automatic forwarding of remote listening ports

Clients (the `graft` CLI) talk to the local daemon over this socket using gRPC.

### Remote daemon

The local daemon automatically installs and manages the remote daemon. On first connection:

1. Discovers the remote OS, architecture, and home directory
2. Copies the appropriate `graft` binary over an SSH session (SSH) or `docker cp` (Docker)
3. Starts it with `bash -ic 'graft daemon --as-remote'`, or with `sh` if the remote has no bash

The remote daemon listens on `~/.local/state/graft/remote/graftd.sock` on the remote machine. It handles command execution, command discovery, file sync endpoints, and port scanning.

### gRPC transport

The local daemon connects to the remote daemon's Unix socket in one of two ways:

```mermaid
graph LR
    local["Local Daemon"]

    local -->|"1. SSH streamlocal (preferred)"| sock["Remote Unix socket"]
    local -->|"2. stdio tunnel (fallback)"| raw["graft raw -> socket"]
    sock --> remote["Remote Daemon"]
    raw --> remote
```

1. **SSH Unix socket forwarding** (preferred) - the SSH client dials the remote socket directly via `streamlocal` channel
2. **Stdio tunnel** (fallback) - runs `graft raw` over SSH/Docker exec, which dials the socket and pipes stdin/stdout. An `ACK` handshake confirms the connection before gRPC traffic begins.

In both cases the resulting `net.Conn` is wrapped into a `grpc.ClientConn` using a passthrough dialer.

### Reconnection

A health check runs every second. A slow answer alone does not end the connection, because a reconnect also ends its file syncs. If an SSH connection receives nothing at all for 30 seconds, if the connection closes, if a health check gets no answer for 60 seconds, or if initial connection failed (e.g. network not yet available at startup), the connection enters `Reconnecting` state and retries with exponential backoff (1s to 30s). Reconnection re-initializes the transport, checks the daemon, and reinstalls if the version has drifted. A remote can accept the connection and then run no commands. After 10 seconds that is the reason in `graft status`, and after 2 minutes the attempt fails, since a command that hangs can stay so when the remote works again.

## Connections

A connection represents a link to a remote machine. It has a name, a destination URI (e.g. `ssh://user@host`), optional local/remote root directories, and forwarding/sync configuration.

### Connection states

```mermaid
stateDiagram-v2
    [*] --> New
    New --> Initializing
    Initializing --> Connected
    Initializing --> Failed
    Connected --> Reconnecting
    Failed --> Reconnecting
    Reconnecting --> Connected
    Connected --> Closed
    Failed --> Closed
    Reconnecting --> Closed
    Closed --> [*]
```

| State | Meaning |
|---|---|
| Initializing | Transport and daemon setup in progress |
| Connected | Ready for commands |
| Failed | Initialization failed |
| Reconnecting | Health check failed, retrying |
| Closed | Torn down |

### Daemon sharing

Multiple connections to the same host share a single remote daemon via reference counting. When the last connection to a host is removed, the local daemon closes the channel to it. On an SSH host the remote daemon keeps running, because it owns the commands that were left running for a later attach. A Docker container is removed, and its daemon with it.

A connection that joins a remote daemon which is down connects it again first, and fails if that fails.

Requests that connect or disconnect under one name run one after another, and those for other names do not wait for them. A new container also waits until the last one of its name is removed. Work that goes on for a connection, such as setting up its syncs, must hold on to the connection and not look it up by name again, since another one can have the name by then.

SSH connections share only while the ssh config gives their destinations the same host, user and settings, since the settings decide which host keys are trusted. The config is read again before each attempt to connect. If it then differs between the connections, the attempt is refused, and `graft daemon restart` connects each with its own settings.

### Containers

`DockerConnector` finds its container by the ID in the saved destination, and makes a new one if that is gone. The daemon can end after it made a container and before it saved the ID. So a random creation ID is saved with the connection before there is any container, as `creation` in the destination, and each container of the connection gets it as the label `graft.creation`. If the name is taken, the connector uses that container only if it has the creation ID of the connection and its image does not, since an image made with `docker commit` hands the label down. The creation ID is forgotten with the connection.

### Configuration

Connections are persisted in `~/.config/graft/local/config.yml`:

```yaml
connections:
  - name: dev
    destination: ssh://user@host
    localRoot: /home/user/project
    remoteRoot: /home/user/project
    forward:
      - python
      - node
    prefixForward:
      - cargo
    prefixForwardEverywhere:
      - cargo
    synchronizations:
      - fromLocal: /home/user/project
        toRemote: /home/user/project
```

On startup, the local daemon restores all connections from this config in parallel.

## Sessions

A session represents an active shell where graft is activated. It is identified by the shell's PID (set as `GRAFT_SESSION`).

### Shell activation

`eval "$(graft activate zsh)"` generates a script that:

1. Sets `GRAFT_SESSION=$$` (shell PID)
2. Creates a shim directory at `~/.local/state/graft/local/sessions/$PID/shims/`
3. Prepends the shim directory to `PATH`
4. Saves the original PATH as `_GC_LOCAL_PATH`
5. Installs shell hooks:
  - **precmd/prompt** - reports the current working directory to the daemon and reads the session's `current_connection` file to set `GRAFT_CONNECTION` for the prompt
  - **preexec** - extracts the names of inline environment variable assignments, so that `graft run` passes on only those. In bash it is a `DEBUG` trap, which also runs the trap that the shell had before

The hooks run between the user's commands, so they leave `$?`, `$_`, the statuses of a pipeline and the results of the last regular expression as they were. In bash, commands in `PROMPT_COMMAND` see only the last status of a pipeline, and in bash 3.2 so does the rest of a line.

### Connection selection

When a session needs a connection (for running commands, opening a shell, etc.), the daemon follows this hierarchy:

1. **Explicit name** - `--to <connection>` on the command line
2. **Session pin** - set via `graft use <connection>`, stored as `pinnedConnection` on the session
3. **CWD-based** - matches the session's current working directory against each connection's `localRoot`

The state of a connection plays no part in the last two, so a connection that drops stays selected.

Background connections (created with `--background`) are excluded from CWD-based matching but can still be used explicitly or via pinning.

If multiple non-background connections match the CWD, auto-selection is refused and the user must pin or specify explicitly.

### CWD tracking

When the working directory has changed, the shell hooks run `graft report-cwd` and wait for it. They do so before each prompt, and also right after a `cd` in the middle of a command line, so that `cd project && make` uses the shims of `project`. The daemon updates the session's CWD state and its shims, and writes the resolved connection name to the session's `current_connection` file, which the shell prompt reads to display `[connection-name]`. The resolved name respects the selection hierarchy above (pin takes precedence over CWD).

A shimmed command runs in the directory it was started from, which it sends along. It does not change the directory of the session.

### Session folders

The folder of a session holds its shims, what the prompt reads, and the CWD and the pin, which a restarted daemon loads again. The daemon removes the folders of shells that are gone. Since a PID can be reused, it records the start time of the shell's process in the folder. If the process that now has the PID started at another time, the folder is removed, unless its `activated` file shows that a new shell activated graft there. That shell keeps the folder, without the old CWD and pin.

## Command shimming

Shimming is how graft intercepts local commands and runs them remotely.

### How it works

```mermaid
sequenceDiagram
    participant User
    participant Shim as Shim script (in PATH)
    participant CLI as graft CLI
    participant Daemon as Local Daemon
    participant Remote as Remote Daemon

    User->>Shim: python main.py
    Shim->>CLI: graft run-shimmed-argv --cmd=python
    CLI->>Daemon: RunShimmedCommand (gRPC)
    Daemon->>Daemon: Lookup connection for cmd
    Daemon->>Remote: RunCommand (gRPC)
    Remote->>Remote: Execute python main.py
    Remote-->>Daemon: stdout/stderr stream
    Daemon-->>CLI: stdout/stderr stream
    CLI-->>User: output
```

When a connection forwards commands (e.g. `forward: [python]`), the SessionManager writes a small shell script into the session's shim directory:

```
~/.local/state/graft/local/sessions/12345/shims/python
```

Since the shim directory is first in PATH, typing `python` runs the shim instead of the local binary. The shim:

1. Restores the original PATH, without the shims of any session (to avoid recursive shimming)
2. Calls `graft run-shimmed-argv --pid=$GRAFT_SESSION --cwd=$(pwd) --cmd=python -- <args>`
3. The daemon looks up which connection handles `python` and forwards it, or returns an error if that connection is not connected

The `sudo` shim is always there. It forwards `sudo python` if there is a `python` shim, and otherwise runs the local `sudo`.

### Forward vs prefix-forward

- **forward** - the shim has the same name as the command (`python` -> `python`). It exists in sessions that have selected the connection, so several connections can forward the same command.
- **prefixForward** - the shim is prefixed with the connection name (`python` -> `dev-python`). It exists in every session, also for background connections, if the user added it with `graft forward --prefix` or `graft connect --forward-prefix`. `prefixForwardEverywhere` records that. One that comes from a `graft.yaml`, or from a config saved before that field existed, exists only in sessions that have selected the connection. A repository chooses both the prefix and the command, so it could otherwise replace a command such as `docker-compose` in every shell. Characters of the connection name other than letters, digits and `._+@:,-`, and a leading `-`, become `_`.

The selected connection wins a name that several connections have. Among others, such as `go` on `build-dev` and `dev-go` on `build`, or in a directory that belongs to two connections, the name is ambiguous. Its shim then exists and returns an error that lists the connections.

### Dropped connections

A shim says what a name means, and a connection being down does not change that. The shims of a connection stay in every state it can be in, and go away with the forward or the connection. A forwarded command that the remote does not have gets no shim, but only once the remote has listed its commands. Until then the name is left to the remote shell.

When the local daemon starts, it registers all saved connections with their forwards and synchronizations before it serves sessions, and connects them afterwards. While no daemon runs, the shims stay on disk and report that.

### Reconciliation

The SessionManager runs a reconciliation loop every second per session:

1. Lists existing shim files
2. Computes desired shims from connection forwardings, the session's pin and its CWD
3. Deletes stale shims, creates new ones
4. Updates the `current_connection` file for the prompt

## File synchronization

Graft uses a fork of [mutagen](https://github.com/mutagen-io/mutagen) for bidirectional file sync.

```mermaid
graph LR
    localFS["Local filesystem"] <-->|mutagen| syncMgr["Sync Manager"]
    syncMgr <-->|"SyncFilesToConnectionProtocol (gRPC)"| remoteFS["Remote filesystem"]
```

When `graft sync` is called, the local daemon:

1. Reads the `.gitignore` files in the source directory and below it, and ignores graft's own state folder if the synced directory contains it
2. Creates the remote directory
3. Creates a mutagen sync session with `TwoWayResolved` mode, or resumes the paused one
4. If the session is halted, not connected or can not scan a side, resumes it to see whether the cause is gone, and otherwise returns an error that says what is wrong

A session keeps a history of what both sides had in common. A file that is in it and is missing on one side counts as deleted there, and is deleted on the other side too, so a remote directory that has lost some of its files while graft was not connected takes the local ones with it. Two checks halt a session without changing any file:

- Mutagen's own halts a session if one side goes from two or more entries to none, or if the directory itself is gone or no longer a directory.
- `remoteSyncEndpoint` in `pkg/sync_halt.go` halts it if the first scan of the remote after a connect, of any kind, finds none of what was synced. Other files that are there, and ignored entries such as `.git`, do not count. It wraps the endpoint because mutagen reconnects a session by itself.

A halt lasts until `graft sync`, also across a lost connection, but it is not saved. When the local daemon restarts, or the connection is made again after `graft disconnect`, the session scans both sides again, and goes on if the remote has any of the synced files. The others then count as deleted. So files have to be restored in another directory, which is moved into place when it is complete.

Neither the history nor the halts can tell for certain that a side is what it was, since the remote can be an old copy, a disk that was set back or another machine at the same address. So `keepingSyncEndpoint` in `pkg/sync_replaced.go`, which wraps both sides of a session in the local daemon, copies files before mutagen replaces or deletes them:

| Side | Kept | Why |
|---|---|---|
| Remote | Files that differ from the history, at any time | `TwoWayResolved` lets the local version win over them, and only the remote has them |
| Local | All files that the first cycle after a connect replaces or deletes | They are what both sides had in common, so mutagen takes whatever the remote has for newer |
| Both | All files, if a cycle deletes everything that both sides had in common | The other side can be a disk that is not mounted any more. Mutagen halts for that only from two entries at the top |
| Remote `.git` replica | As for the remote, but only in the first cycle after a connect | While graft is connected, `.git` is read-only on the remote |

The first cycle lasts until one ends in which all changes were made. The files come through `Supply`, with which mutagen itself reads a side, and their digests must match the scan. A change whose files can not be kept is left out and reported as a problem, and the others are made. It does not get into the history, so it is still a conflict in the next cycle, and `Poll` ends early to start one, after 5 seconds or 10 times what the copy took. This works with any version of the remote daemon, and the files are still there if the remote is gone. They are in `replaced/<time>/local/<path>` and `replaced/<time>/remote-<connection>/<path>` in the state directory of the local daemon, and folders older than 7 days are removed while any connection is up. A folder whose copy is not complete ends in `.part`.

The history is discarded in these cases, and the session then syncs as if for the first time, without a halt:

- `graft sync --discard-history`.
- The connection has another host, which is another container, or a machine with another SSH host key of the same type. A server has a key of each type and can show any of them, so keys of different types say nothing. A container and an SSH host are never the same. Graft checks this in two places:
  - `remoteDaemon.initializeRemote` compares the host with the last one on each reconnect. `ConnectionManager.discardSyncHistories` then terminates the sessions before the remote daemon is installed, so no session with a history ever sees the new host, and `reconcileSyncs` makes new ones. It waits for a sync that is being set up. A container that graft made before it was killed, and finds again, counts as new.
  - `establishSession` compares it with the labels of the session, which have a hash of each key or container ID that it has seen. This covers `graft connect` and a restart of the local daemon. A session of an earlier version has no label and gets one.

  So a new address of the same machine keeps the history. Machines from one image can have the same host key, and are not told apart. An empty directory is no proof of a new host, since a disk that is not mounted looks the same.
- The sync is no longer in the config, for example after `graft disconnect`. `reapOrphanSyncs` terminates its session within about 30 seconds while any connection is up. If the connection is made again before that, the history is kept.

The local side takes no `graft.yaml` from the remote, in any directory, since `graft connect` reads the host, the synced directories and the forwards from it. `projectFilesSyncEndpoint` takes a new, changed or deleted one out of the changes that mutagen makes, and reports it as a problem until both sides are the same. If the remote deletes a directory with a `graft.yaml`, only the directories down to that file stay. `keepingSyncEndpoint` is around it, since it has to see all deletions to notice that everything is gone. A local change wins, as for any other file.

The same goes for `.git` in every directory, since git on the local machine goes by it. Mutagen leaves out a directory with exactly this name, but not a file, a link, or another spelling that is the same on some disks. With `syncGit`, the `.git` replica is one-way, so it takes nothing from the remote either.

Mutagen can not change the configuration of a session. If the ignore rules, which come from `.gitignore` and `syncInclude`, or the file modes differ from those of the session when graft establishes the sync, `establishSession` makes a new one and moves the history to it.

Mutagen takes one list of patterns, in which the last match decides. `gitignoreTree` puts the patterns of deeper `.gitignore` files later, with their directory in front: in `sub`, `/a` becomes `/sub/a`, and `a` becomes `/sub/**/a`. It does not enter directories that the rules so far ignore, so `node_modules` costs nothing. It reads each other directory once whenever a sync is set up and in each `graft sync`, about 0.2 seconds for 100,000 files, but not for `graft status`. In a scan, a path skips all patterns of directories that it is not in, which is a change in our Mutagen fork. So 3,800 patterns of 480 files cost 0.6 seconds for 188,000 paths.

`.gitignore` files are synced themselves, so they can change on either side. Therefore a file is left out if a `.gitignore` ignores it now, or did at an earlier connect, until `graft sync --reset-ignores`. `settleSyncIgnores` sees to that whenever a sync is set up:

- If the files ignore all that the saved patterns ignore (`ignoresLess`), the patterns of the files are used and saved.
- Otherwise `mergeIgnores` adds to the saved patterns. The last match decides, so it repeats a rule if an old exception would win over it, and adds a new exception only if `canMatchSame` shows that no old rule matches the same file. That goes by the start and the last part of the patterns, so in doubt a file is left out although no `.gitignore` ever ignored it.
- Patterns of a directory that does not exist wait at the end without a note, for the case that it comes back.

The patterns are saved in `graft-ignores` in the sync state directory, under the inode and the name of the directory without links and in lower case, so that all its spellings and connections share them, and with a lock for each directory. The device number is not part of it, since it can change when a disk is mounted again. A directory without saved patterns, for example one that was made anew, starts with those of its session, and otherwise with the files. An inode can be used again for another directory of that name, which then has the old rules too until they are reset.

If the file at the top can not be read, or is a link, the saved patterns stay, or if there are none, the sync fails. For one below that, the session gets a pattern for all of its directory, which is not saved, so it ends once the file can be read.

A remote can write any `.gitignore`, so there are two limits. Each pattern has the path of its directory in front, so a small file can become large, and Mutagen can not start a session with more than 100 MB. So the files below the top may add 4 MB, where each pattern counts as 200 bytes more than its length, and old patterns may add as much. Beyond that only the file at the top is merged. And after 5 million comparisons of a rule with an exception, less than a second, the rest count as matching, so that more is left out.

What `graft status` says about ignores is saved next to the rules when the sync is set up, so that it does not read the tree. If `establishSession` replaces a session because its ignores changed, `noteLeftOutFiles` looks in the history of the old one for files that the new patterns ignore. The first cycle of the new session takes them out of the history, so each change is told once. All of this comes after the remote directory is made, since graft tries again every second if that fails.

Each side watches its directory for changes. On Linux that takes one inotify watch per directory, ignored ones included. If a side can not watch its directory, usually because the system limit is reached (`fs.inotify.max_user_watches`), it scans the whole directory every 10 seconds instead, and tries to watch again each time. Its daemon log then has a warning with "Checking ... for changes only every 10s".

Mutagen's sync protocol runs over gRPC via the `SyncFilesToConnectionProtocol` RPC. A stream wrapper translates between mutagen's binary stream protocol and gRPC protobuf messages so mutagen doesn't need any modifications.

## Port forwarding

Automatic port forwarding detects listening ports on the remote and mirrors them locally.

```mermaid
sequenceDiagram
    participant Remote as Remote Daemon
    participant Local as Local Daemon
    participant App as Local app/browser

    Remote->>Remote: Scan /proc/net/tcp for listening ports
    Remote->>Local: WatchPorts (push snapshot)
    Local->>Local: Open local listener on port
    App->>Local: Connect to localhost:port
    Local->>Remote: ForwardPort (bidirectional stream)
    Remote->>Remote: Dial remote localhost:port
    Note over Local,Remote: Bidirectional relay
```

**Detection** (Linux only): The remote daemon scans `/proc/net/tcp{,6}` and `/proc/net/udp{,6}` for listening sockets owned by commands it spawned. When the set changes, it pushes a snapshot to the local daemon via the `WatchPorts` RPC.

**Relay**: For each detected port, the local daemon opens a local listener. Accepted connections are relayed to the remote via the `ForwardPort` bidirectional streaming RPC. TCP half-close is handled correctly so protocols like HTTP work as expected.

If a local port is already in use, the forward is marked as a conflict and reported in `graft status`.

## Detached commands

The remote daemon owns the commands it runs (see `pkg/command_registry.go`) and clients come and go. A kept command, which is one started with `graft run -d` or an interactive one, runs under its own small `graft command-holder` process. The holder drains the output and outlives the daemon, and the next daemon adopts it.

```mermaid
sequenceDiagram
    participant CLI as graft wait
    participant Local as Local Daemon
    participant Remote as Remote Daemon
    participant Holder as Command holder

    CLI->>Local: WaitCommand (id or name)
    Local->>Remote: WaitCommand
    Remote-->>CLI: waiting (id, connection)
    Note over Local,Remote: While the connection is down, the local daemon sends "unreachable" and asks again
    Holder->>Remote: exit
    Remote->>Remote: Save the finished command
    Remote->>Holder: exit received (the holder ends)
    Remote-->>CLI: exited (status, last lines, dropped bytes)
```

**Waiting.** `WaitCommand` is separate from the attach of `RunCommand`: it takes no input, does not become the attached client, and does not end the attachment of another. Nothing polls the command, the remote daemon answers when it exits. The CLI repeats the request with the id and connection from `waiting` when the local daemon restarts.

**Finished commands.** A command that ran without its client stays listed after it ends. The remote daemon saves it with its output in `commands-finished/<id>.json` before it lets the holder go, and loads these files when it starts. The file also names the processes that the command left in its group, and later `graft kill` signals the group only while one of them is in it. To see that nothing was left without a look at every process of the host, graft reaps the shell of the command first, and then asks whether the group is still there. If graft has signaled the group, it reaps the shell only when it is done with the group, so until then no other one can get the id. The daemon removes the oldest finished command once there are more than 100, and each one 7 days after it ended. Every stream keeps its last 1 MiB, so they take up to a few hundred MiB of memory and 270 MB of disk. A command whose client got its exit status and was there all along is forgotten at once. One whose holder is gone when the daemon starts, usually because the host or container restarted, is saved as finished with an unknown exit status.

**Ids and names.** Without `--to`, the local daemon asks every remote for its commands. It refuses if several have the id or name, or if a remote that does not answer could have the name too. An id is 8 hexadecimal digits, and a remote that claims another one is not believed.

**Missing output.** Output has absolute offsets, so a client that attaches learns where the replay starts, and says how much is missing before it. `exited` carries the same count.

**Input.** The remote daemon counts the stdin that it takes for a command without a terminal, and reports the offset when a client attaches. It confirms with `StdinAck` what the command was given. The local daemon keeps up to 4 MiB that is not confirmed, and after a broken connection goes on at the reported offset (see `pkg/command_stdin.go`). The remote daemon has room for as much, so input that a command does not read holds up neither signals nor the confirmation of its output, unless an earlier client left so much of it that there is no room. The count of each daemon starts at another offset. If the offset can not be right, or there is none, some input may be missing or would arrive twice, so the command ends with an error. Input typed at a terminal is not counted.

**Older daemons.** A remote daemon without `WaitCommand` or `RemoveCommand` answers "unimplemented", which the local daemon turns into an error that says to update it. A remote daemon that does not know names starts the command without one, and `graft run -d --name` says so.

## Security model

### Local and remote daemon sockets

The local daemon listens on a Unix socket at `~/.local/state/graft/local/graftd.sock` (see `Server.Run` in `pkg/server.go`). A client that can `connect(2)` to that socket can run arbitrary commands on any configured remote, open new connections, and read session state. Two POSIX checks have to pass for a connection to succeed:

1. **Directory traversal.** The state directory tree under `~/.local/state/graft/` is created by whichever comes first: `graft activate` in a shell, with mode `0700`, or `os.MkdirAll(sockDir, DirPerms)` during server construction in `pkg/server.go`, with `DirPerms = 0o750` from `pkg/utils.go`. Users outside the owning group cannot walk into the tree to reach the socket at all. Graft does not change the mode of directories that exist already.
2. **Socket write permission.** The socket file is created by the `listenUnixSocket` helper in `pkg/utils.go`, which calls `net.Listen("unix", path)` and then chmods the result to `FilePerms = 0o600`. Both Linux and macOS enforce the write bit on `connect(2)` on a Unix socket, so only the socket's owning user can dial it.

With those two checks in place, only the user who started the daemon can reach it. Graft does not sandbox or authenticate individual clients beyond that, however, so any process running under that user (a shell, a language SDK, a compromised package) has the same level of access the user does.

The remote daemon (`graft daemon --as-remote`) reuses the same startup path, so the same permission story applies to its socket at `~/.local/state/graft/remote/graftd.sock` on the remote machine. The SSH agent forwarding bridge in `pkg/server_grpc_connection.go` creates its sockets in a private `agent` directory next to the daemon's socket and goes through the same `listenUnixSocket` helper, so no other user can reach or replace them.

### Direction of RPCs

Every gRPC method (`RunCommand`, `WatchPorts`, `ForwardPort`, `SyncFilesToConnectionProtocol`, and the rest, defined in `proto/graft/v1/graft.proto`) is initiated by the local daemon and serviced by the remote daemon. Local is always the client; remote is always the server. There is no reverse connection, and the remote machine has no endpoint to reach on the local machine outside the SSH session that the local daemon itself opened.

This direction matters when reasoning about a compromised remote. If the remote account is taken over, the attacker cannot initiate arbitrary actions against the local daemon. What they can do is return malicious data in response to RPCs the local daemon has already made:

- A `WatchPorts` server stream can report ports that are not actually listening, which causes the local daemon to open local listeners and relay accepted traffic to an attacker-chosen target on the remote.
- `ForwardPort`, `RunCommand`, and other streaming responses carry payloads that reach the local daemon's parsing and handling code; a bug there is reachable from the remote.
- `SyncFilesToConnectionProtocol` tunnels mutagen's sync protocol, so compromise of that stream is equivalent to compromise of the mutagen peer on the local side, with the same ability to write files within the configured sync roots.
- A language server that `graft lsp` runs on the remote talks to the local editor. Graft passes its edits on, also for local files outside the synced directories, and what happens then is up to the editor. Run `graft lsp` only with a remote that you trust to edit your local files.
- Error messages, names and logs from the remote are shown to the user. Graft replaces the characters that control a terminal in them, but not in the output of commands. The Claude Code `SessionStart` hook leaves out the reason why a connection is down, which can quote the remote.

The blast radius is bounded by what the local daemon, the CLI and the editor do with remote responses. Graft itself runs no command on the local machine because a remote asked for it. A remote that can change files, through a sync or an editor, can still change ones that are run locally later.

### File synchronization

Files moved by `graft sync` are written by mutagen under the remote user's account. Graft does not attempt to preserve or translate ownership across machines, and it does not run as root on either end.

Mutagen's synchronization model tracks file content and the POSIX executable bit, not permission bits, so per-file source modes are never mirrored. Instead, every file and directory the sync writes gets a fixed mode from the session configuration. Graft sets these on the beta (remote) endpoint only, in `EstablishSynchronization` in `pkg/connection.go` via `syncBetaConfiguration` in `pkg/synchronization.go`: files land `0644` and directories `0755` on the remote, with the source's executable bit layered on top (so locally-executable files land `0755`). The sync root directory itself is created by graft rather than mutagen; roots graft creates are chmodded to the same directory mode so a restrictive remote umask cannot produce an untraversable root, while pre-existing roots are left untouched (they may deliberately carry other modes, such as a `0700` home directory, or be owned by another account). World-readable is deliberate: the usual consumers of a synced tree are remote processes running as other users, most commonly non-root container users reading docker bind mounts, and mutagen's own `0600`/`0700` defaults make the tree unreadable to them.

Two boundaries limit what that exposes. First, the loosening is remote-only: the local endpoint keeps mutagen's `0600`/`0700` defaults, so files the sync creates on the local machine (content that originated on the remote) stay private locally, and permission bits never propagate from the remote to the local machine beyond the executable bit. A compromised remote cannot widen local file modes through the sync. Second, the `.git` replica session created for `syncGit` keeps `0600`/`0700` on the remote (including its graft-created root, pinned to `0700`) unless explicit per-sync modes are configured, which apply to the replica as well: `.git` contents are only needed by the remote user's own git commands, and `.git/config` can embed credentials while `.git/objects` holds full history, so by default they stay readable by the owning account alone.

The remaining exposure is inherent to the model: any locally-private (`0600`) file inside a synced tree becomes readable on the remote by anything that can traverse to it, including every local account on hosts where the path to the sync root is world-traversable (`0700` home directories gate this on RHEL-family remotes; other distributions and sync roots outside `$HOME` may not). Files matching the sync root's top-level `.gitignore` are never synced at all. Where a tree warrants tighter modes, `defaultFileMode` and `defaultDirectoryMode` can be set per synchronization (octal strings, e.g. `"600"`/`"700"`) in the daemon config or a `graft.yaml` destination; they apply to both the working tree and the `.git` replica, and file modes carrying executability bits are rejected at validation since mutagen owns the executable bit. Mode configuration only affects content the sync writes after it applies: mutagen assigns modes as it creates and updates files, so trees synced under an earlier configuration keep their existing modes until each file is next rewritten (a one-time `chmod` on the remote is the practical fix for an already-synced tree).

### Authentication

Graft does no authentication of its own. It relies on operating-system permissions at each end of a connection, and on SSH (or Docker) for the channel between them.

### SSH host keys

Graft checks the host key of an SSH server against the known_hosts files, following OpenSSH (see `pkg/ssh_host_key.go`), for `graft connect`, every reconnect and `graft doctor`. File copies, port forwards, syncs and commands all run over that one checked connection.

It takes the settings for a host from `ssh -G`, so `Match`, `Include` and `ProxyJump` apply, and honors `UserKnownHostsFile`, `GlobalKnownHostsFile`, `HostKeyAlias`, `HostKeyAlgorithms`, `HashKnownHosts` and `StrictHostKeyChecking`. The known_hosts files can have hashed names, patterns, `@cert-authority` and `@revoked` lines. With a `ProxyJump` or a `ProxyCommand` that runs `ssh`, that `ssh` checks the jump host's key.

| The server's key is | What graft does |
|---|---|
| in a known_hosts file, or in a certificate from a trusted authority | connects |
| different from the ones on file, also in type, or revoked | refuses and names the file and line, whatever `StrictHostKeyChecking` says |
| not on file | `ask` (the default): `graft connect` shows the fingerprint and asks. `yes`: refuses. `accept-new` and `no`: saves the key and connects |

Graft is stricter than OpenSSH for a changed or revoked key. OpenSSH connects to such a server when `StrictHostKeyChecking` is `no`, but turns off agent and port forwarding, which graft depends on.

The daemon has no terminal, so it sends the unknown key back to the CLI, which asks, adds the key to the first `UserKnownHostsFile` and tries again. The second attempt reads the file again, so only the key that was approved is trusted. Without a terminal, and for automatic reconnects, graft does not ask. The error, which `graft status` also shows, has an `ssh` command that asks about the key and saves it. The daemon keeps retrying and connects once the key is there.

A known_hosts file or `~/.ssh/config` that exists but cannot be read stops the connection. On macOS this can happen when it is a link into a cloud folder such as Dropbox, which the system can keep a background process out of. Allow graft under **Privacy & Security > Files & Folders** in System Settings, or keep the file outside that folder.

`RevokedHostKeys` is not supported, and graft refuses to connect to a host that sets it. `KnownHostsCommand` and `VerifyHostKeyDNS` have no effect, so a host known only through them counts as unknown.

## Key directories

| Path | Purpose |
|---|---|
| `~/.config/graft/local/config.yml` | Connection configuration |
| `~/.local/state/graft/local/graftd.sock` | Local daemon socket |
| `~/.local/state/graft/local/graftd.pid` | Local daemon PID file |
| `~/.local/state/graft/local/sessions/` | Per-session shim directories and state (see [Session folders](#session-folders)) |
| `~/.local/state/graft/local/<daemon identity>/replaced/` | Files that a sync replaced or deleted, for 7 days (see [File synchronization](#file-synchronization)) |
| `~/.local/state/graft/local/connection_roots` | CWD-to-connection mapping (used internally by the daemon) |
| `~/.local/state/graft/remote/commands.json` | On the remote: running process groups, for cleanup after a crash. A group is ended only if it is a command's for certain |
| `~/.local/state/graft/remote/commands/` | On the remote: files of running command holders |
| `~/.local/state/graft/remote/commands-finished/` | On the remote: finished commands with the end of their output, readable by their owner only |
| `~/.local/state/graft/local/logs/` | Local daemon logs. Each is moved to a `.1` file, replacing the last one, once it passes 2 MiB |
| `~/.cache/graft/binaries/` | Cached cross-compiled remote daemon binaries |

All paths respect `GRAFT_STATE_HOME`, `GRAFT_CONFIG_HOME`, `GRAFT_CACHE_HOME`, and `XDG_*` equivalents.
