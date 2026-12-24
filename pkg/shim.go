package graft

import (
	"fmt"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/edaniels/graft/errors"
)

var (
	// shimmedCmd is what intercepts a local shell command and passes it and its arguments unchanged to graft.
	shimmedCmd = []byte(`#!/bin/sh
set -e
export PATH="${_GC_LOCAL_PATH:?graft is not activated in this shell}"
graft run-shimmed-argv --pid="$GRAFT_SESSION" --cwd="$(pwd)" --cmd="$(basename -- "$0")" -- "$@"
`)

	// shimmedSudoCmd is like shimmedCmd but differs in that it's expected to always be called for all sudo commands
	// since we don't yet know if the sudo'd command in question is shimmed. If it isn't we call the command as is.
	// A sudoers file could not do this, as it needs root to install and sudo resets the environment, which holds
	// the session.
	shimmedSudoCmd = []byte(`#!/bin/sh
set -e
shims="${0%/*}"
export PATH="${_GC_LOCAL_PATH:?graft is not activated in this shell}"
if [ "$#" -lt 1 ]; then
	exec "$(basename -- "$0")"
fi

cmd="$(basename -- "$1")"
if [ -f "$shims/$cmd" ] && [ -x "$shims/$cmd" ]; then
	shift
	graft run-shimmed-argv --pid="$GRAFT_SESSION" --cwd="$(pwd)" --sudo --cmd="$cmd" -- "$@"
else
	exec "$(basename -- "$0")" "$@"
fi
`)
)

// quoteArgumentsForRemoteShell returns the words that make a bash or zsh remote shell pass each of arguments
// to the command unchanged once the remote daemon joins them with single spaces. No word contains whitespace.
func quoteArgumentsForRemoteShell(arguments []string) []string {
	words := make([]string, 0, len(arguments))
	for _, argument := range arguments {
		words = append(words, quoteArgumentForRemoteShell(argument)...)
	}

	return words
}

// quoteArgumentForRemoteShell returns the words that, joined with single spaces, form one shell word for
// argument. The shell word single-quotes argument, writes quotes and backslashes as backslash escapes
// outside the single quotes, and writes every whitespace character other than a space and every byte that
// is not valid UTF-8 as $'\xNN' byte escapes, one $'...' per run of such characters. Splitting it at its
// spaces then leaves no whitespace in any word, and every word is valid UTF-8 as the protobuf string fields
// that carry it require. Keeping backslashes out of the single quotes stops shells such as fish, which
// treat a backslash inside single quotes as an escape, from reading past the closing quote.
func quoteArgumentForRemoteShell(argument string) []string {
	var shellWord strings.Builder

	shellWord.WriteByte('\'')

	inByteEscapes := false

	for index := 0; index < len(argument); {
		char, width := utf8.DecodeRuneInString(argument[index:])
		rawChar := argument[index : index+width]
		index += width

		if char == utf8.RuneError && width == 1 || char != ' ' && unicode.IsSpace(char) {
			if !inByteEscapes {
				shellWord.WriteString(`'$'`)

				inByteEscapes = true
			}

			for _, rawByte := range []byte(rawChar) {
				fmt.Fprintf(&shellWord, `\x%02x`, rawByte)
			}

			continue
		}

		if inByteEscapes {
			shellWord.WriteString(`''`)

			inByteEscapes = false
		}

		switch char {
		case '\'':
			shellWord.WriteString(`'\''`)
		case '\\':
			shellWord.WriteString(`'\\'`)
		default:
			shellWord.WriteString(rawChar)
		}
	}

	if inByteEscapes {
		shellWord.WriteString(`''`)
	}

	shellWord.WriteByte('\'')

	return strings.Split(shellWord.String(), " ")
}

// expandingTilde matches the leading ~/ or ~user/ of a path that a shell expands to a home directory.
var expandingTilde = regexp.MustCompile(`^~([A-Za-z_][A-Za-z0-9_.-]*)?(/|$)`)

// QuotePathForShell returns path as one shell word in which only a leading ~/ or ~user/ still expands. A
// relative path that a command could take for an option starts with ./ in the result.
func QuotePathForShell(path string) string {
	tilde := expandingTilde.FindString(path)
	path = path[len(tilde):]

	if tilde != "" && path == "" {
		return tilde
	}

	if tilde == "" && (strings.HasPrefix(path, "-") || strings.HasPrefix(path, "+")) {
		path = "./" + path
	}

	return tilde + quoteForShell(path)
}

// checkRemoteRoot returns an error if a remote directory starts with a shell variable such as $HOME.
// Graft quotes remote directories, so it would mean a directory with that literal name.
func checkRemoteRoot(root string) error {
	if strings.HasPrefix(root, "$") {
		return errors.Errorf(
			"remote directory %q starts with a shell variable, which graft does not expand: use ~/ for the home directory", root)
	}

	return nil
}

// quoteForShell returns text as one shell word in which nothing expands.
func quoteForShell(text string) string {
	return strings.Join(quoteArgumentForRemoteShell(text), " ")
}
