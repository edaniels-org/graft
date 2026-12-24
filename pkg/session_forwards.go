package graft

import (
	"cmp"
	"context"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/edaniels/graft/errors"
)

// ForwardCommandIntent is a request to forward a command to a connection that may be optionally
// prefixed (e.g. python->linux1-python).
type ForwardCommandIntent struct {
	Name   string
	Prefix bool
	// Everywhere is whether a prefixed command exists in every session. It is only set for commands that the user
	// asked graft for, because those of a graft.yaml could otherwise replace a local command in unrelated shells.
	Everywhere bool
}

// unsafePrefixCharacters matches what a shell or a file system could give a meaning to in a connection name.
var unsafePrefixCharacters = regexp.MustCompile(`^-|[^\p{L}\p{N}._+@:,-]`)

// LocalName returns the name a user executes for the command on the given connection (e.g.
// name=python,prefix=true,connName=linux1 => linux1-python). In a prefix, characters that are unsafe in the
// name of a command become underscores.
func (i ForwardCommandIntent) LocalName(connName string) string {
	if !i.Prefix {
		return i.Name
	}

	return unsafePrefixCharacters.ReplaceAllString(connName, "_") + "-" + i.Name
}

// maxFileNameLength is the longest file name, in bytes, that common file systems take.
const maxFileNameLength = 255

// canBeShim returns whether localName can be the name of a file in the shim directory.
func canBeShim(localName string) bool {
	return localName != "" && localName != "." && localName != ".." &&
		!strings.ContainsAny(localName, "/\x00") && len(localName) <= maxFileNameLength
}

// A ForwardedCommand is what a local command name runs in a session.
type ForwardedCommand struct {
	conn *Connection
	name string // name of the command on the remote
	path string // path of the command on the remote, or its name while the path is unknown
	// ambiguous says why the name does not run on any connection. The other fields are then unset.
	ambiguous error
}

var errForwardingNotFound = errors.NewBare("no forwarding found")

// forwardedCommands returns the commands that a session forwards from the directory cwd, by local name.
// The connection of the session forwards all its commands, and every other one only the prefixed commands that
// exist everywhere.
// The state of a connection does not matter, so that a name keeps its meaning while the connection is down.
//
// A name that the session's connection forwards belongs to that connection. A name that several others
// forward is ambiguous, and so is a plain name in a directory that several connections match.
func (mgr *SessionManager) forwardedCommands(ctx context.Context, sess *Session, cwd string) map[string]ForwardedCommand {
	selected, matches := mgr.connectionsForSession(ctx, sess, cwd)
	forwarded := map[string]ForwardedCommand{}

	if selected != nil {
		addForwardedCommands(forwarded, selected, func(ForwardCommandIntent) bool { return true })
	} else if len(matches) > 1 {
		for _, conn := range matches {
			for localName := range connectionCommands(conn, func(intent ForwardCommandIntent) bool { return !intent.Prefix }) {
				forwarded[localName] = ForwardedCommand{ambiguous: ambiguousDirectoryError(cwd, matches)}
			}
		}
	}

	others := map[string]ForwardedCommand{}

	for _, conn := range mgr.sortedConnections() {
		if conn != selected {
			addForwardedCommands(others, conn, func(intent ForwardCommandIntent) bool {
				return intent.Everywhere || intent.Prefix && slices.Contains(matches, conn)
			})
		}
	}

	for localName, command := range others {
		if _, ok := forwarded[localName]; !ok {
			forwarded[localName] = command
		}
	}

	return forwarded
}

// addForwardedCommands adds the commands conn forwards that included returns true for to forwarded. Names that
// another connection already has become ambiguous.
func addForwardedCommands(
	forwarded map[string]ForwardedCommand, conn *Connection, included func(ForwardCommandIntent) bool,
) {
	for localName, command := range connectionCommands(conn, included) {
		existing, taken := forwarded[localName]

		switch {
		case !taken:
			forwarded[localName] = command
		case existing.ambiguous != nil:
			forwarded[localName] = ForwardedCommand{ambiguous: errors.Errorf("%w, %s", existing.ambiguous, conn.Name())}
		default:
			forwarded[localName] = ForwardedCommand{ambiguous: errors.Errorf(
				"it is forwarded by more than one connection, and 'graft use' can pick one: %s, %s",
				existing.conn.Name(), conn.Name())}
		}
	}
}

// connectionCommands returns the commands conn forwards that included returns true for, by local name. It leaves
// out names that cannot be shims and commands that the remote is known not to have.
func connectionCommands(conn *Connection, included func(ForwardCommandIntent) bool) map[string]ForwardedCommand {
	intents := slices.DeleteFunc(conn.ForwardIntents(), func(intent ForwardCommandIntent) bool { return !included(intent) })
	if len(intents) == 0 {
		return nil
	}

	paths := remoteCommandPaths(conn)
	commands := make(map[string]ForwardedCommand, len(intents))

	for _, intent := range intents {
		localName := intent.LocalName(conn.Name())

		path, found := paths[intent.Name]
		if !found && len(paths) == 0 {
			// The remote has not listed its commands yet.
			path, found = intent.Name, true
		}

		// A plain name comes before an equal prefixed one, such as dev-make next to make on a connection dev.
		if _, taken := commands[localName]; !found || !canBeShim(localName) || taken && intent.Prefix {
			continue
		}

		commands[localName] = ForwardedCommand{conn: conn, name: intent.Name, path: path}
	}

	return commands
}

// remoteCommandPaths returns the path of each command available on the remote by its name (e.g. bash =>
// /usr/bin/bash). Running a command by path helps when the remote shell does not source its PATH the way the
// command was found. The result is empty until the remote has listed its commands.
func remoteCommandPaths(conn *Connection) map[string]string {
	available := conn.AvailableCommands()
	paths := make(map[string]string, len(available))

	for _, path := range available {
		name := filepath.Base(path)
		if _, ok := paths[name]; !ok {
			paths[name] = path
		}
	}

	return paths
}

// connectionsForSession returns the connection that a session uses from the directory cwd, following the
// session pin and then the directory. Without one it returns nil and the connections that match the directory,
// of which there are none or several.
func (mgr *SessionManager) connectionsForSession(ctx context.Context, sess *Session, cwd string) (*Connection, []*Connection) {
	if pinned := sess.PinnedConnection(); pinned != "" {
		// The pin holds while the connection is down, and ends when the connection is removed.
		if conn, err := mgr.connMgr.LookupConnection(pinned); err == nil {
			return conn, nil
		}
	}

	matches := mgr.connMgr.connectionsMatchingCWD(ctx, cwd, false)
	if len(matches) == 1 {
		return matches[0], nil
	}

	return nil, matches
}

// sortedConnections returns all connections ordered by name.
func (mgr *SessionManager) sortedConnections() []*Connection {
	return slices.SortedFunc(maps.Values(mgr.connMgr.Connections()), func(a, b *Connection) int {
		return cmp.Compare(a.Name(), b.Name())
	})
}

func ambiguousDirectoryError(cwd string, matches []*Connection) error {
	names := make([]string, 0, len(matches))
	for _, conn := range matches {
		names = append(names, conn.Name())
	}

	slices.Sort(names)

	return errors.Errorf("%s belongs to more than one connection, and 'graft use' can pick one: %s", cwd, strings.Join(names, ", "))
}

// Which returns what the given command name runs in the session. It returns errForwardingNotFound if the
// session does not forward the name, and an error if the name is ambiguous.
func (mgr *SessionManager) Which(ctx context.Context, sess *Session, command, cwd string) (ForwardedCommand, error) {
	if command == "" {
		return ForwardedCommand{}, errors.New("empty command")
	}

	forwarded, ok := mgr.forwardedCommands(ctx, sess, cwd)[command]
	if !ok {
		return ForwardedCommand{}, errors.WrapSuffix(errForwardingNotFound, command)
	}

	if forwarded.ambiguous != nil {
		return ForwardedCommand{}, errors.Errorf("cannot tell which connection runs %q: %w", command, forwarded.ambiguous)
	}

	return forwarded, nil
}
