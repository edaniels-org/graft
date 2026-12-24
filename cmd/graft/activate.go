package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/edaniels/graft/errors"
	graft "github.com/edaniels/graft/pkg"
)

const grAlias = "gr"

// sessionSetup creates the folder of the session in bash and zsh, and sets its paths. The daemon tells by the
// activated file that a shell uses the folder, even if a shell that had the same PID left it. _gc_local_path
// becomes the PATH, each entry after a colon, without the shims of any session. Those of an outer shell would
// make a shim that looks for a local command find another shim.
const sessionSetup = `export GRAFT_SESSION=$$
_GC_STATE_HOME="$(printenv GRAFT_STATE_HOME || true)"
_GC_STATE_HOME="${_GC_STATE_HOME:-${XDG_STATE_HOME:-$HOME/.local/state}/graft}"
_GC_SHIMS_PATH="$_GC_STATE_HOME/local/sessions/$GRAFT_SESSION/shims"
(umask 077 && command mkdir -p "$_GC_SHIMS_PATH")
command touch "$_GC_STATE_HOME/local/sessions/$GRAFT_SESSION/activated"
_gc_path="${PATH}:"
_gc_local_path=
while [ -n "$_gc_path" ]; do
  case "${_gc_path%%:*}" in
    "$_GC_STATE_HOME"/local/sessions/*/shims) ;;
    *) _gc_local_path="${_gc_local_path}:${_gc_path%%:*}" ;;
  esac
  _gc_path="${_gc_path#*:}"
done
unset _gc_path`

func generateCompletion(shellName string) string {
	var buf bytes.Buffer

	switch shellName {
	case "zsh":
		rootCmd.GenZshCompletion(&buf) //nolint:errcheck
	case "bash":
		rootCmd.GenBashCompletion(&buf) //nolint:errcheck
	case "fish":
		rootCmd.GenFishCompletion(&buf, true) //nolint:errcheck
	}

	return buf.String()
}

// generateActivateScript builds the shell activation script for the given shell.
// Writing to a buffer instead of directly to stdout makes this testable and avoids
// the custom printf linter's ban on fmt.Fprintf(os.Stdout, ...).
func generateActivateScript(shellName, exePath string) (string, error) {
	completionScript := generateCompletion(shellName)

	var buf bytes.Buffer

	switch shellName {
	case "zsh":
		fmt.Fprintf(&buf,
			`
if [ -z "$HOME" ]; then
  echo "graft: HOME is not set; cannot activate" >&2
else
%[4]s
export _GC_LOCAL_PATH=%[1]s"$_gc_local_path"
unset _gc_local_path
export PATH="$_GC_SHIMS_PATH:$_GC_LOCAL_PATH"
alias %[3]s=graft
function _graft_preexec () {
  rehash
  local cmd="$1"
  local vars=()

  # Strip leading VAR=val pairs from the command string
  while [[ "$cmd" =~ '^[[:space:]]*([A-Za-z_][A-Za-z0-9_]*)=[^[:space:]]*(.*)$' ]]; do
    vars+=("${match[1]}")
    cmd="${match[2]}"
  done

  # Security: Export env vars directly input from the command line, not the environment
  if (( ${#vars} )); then
    export __INLINE_VARS="${(j:,:)vars}"
  else
    unset __INLINE_VARS
  fi
}

function _graft_resolve_connection () {
  local _gc_conn_file="$_GC_STATE_HOME/local/sessions/$GRAFT_SESSION/current_connection"
  GRAFT_CONNECTION=""
  if [[ -f "$_gc_conn_file" ]]; then
    GRAFT_CONNECTION=$(<"$_gc_conn_file")
  fi
  export GRAFT_CONNECTION
}

# Tells the daemon about a new directory. The shims are up to date once this returns.
function _graft_report_cwd () {
  if [[ "$PWD" != "$_graft_last_reported_cwd" ]] && \
    %[2]s report-cwd --pid=$GRAFT_SESSION "$PWD" </dev/null &>/dev/null; then
    _graft_last_reported_cwd="$PWD"
    rehash
  fi
}

# Makes the rest of a command line such as "cd project && make" use the shims of the new directory. A
# subshell does not change the directory of the session.
function _graft_chpwd () {
  if (( ZSH_SUBSHELL == 0 )); then
    _graft_report_cwd
  fi
}

function _graft_precmd () {
  _graft_report_cwd
  _graft_resolve_connection
}

autoload -Uz add-zsh-hook # defines the function used below
add-zsh-hook preexec _graft_preexec
add-zsh-hook chpwd _graft_chpwd
add-zsh-hook precmd _graft_precmd
if [[ -z "$GRAFT_PROMPT_DISABLE" ]]; then
  PS1='${GRAFT_CONNECTION:+[$GRAFT_CONNECTION] }'$PS1
fi
fi
`, graft.QuotePathForShell(filepath.Dir(exePath)), graft.QuotePathForShell(exePath), grAlias, sessionSetup)
		buf.WriteString(completionScript)
		fmt.Fprintf(&buf, "compdef _graft graft %s\n", grAlias)
	case "bash":
		fmt.Fprintf(&buf,
			`
if [ -z "$HOME" ]; then
  echo "graft: HOME is not set; cannot activate" >&2
else
%[4]s
export _GC_LOCAL_PATH=%[1]s"$_gc_local_path"
unset _gc_local_path
export PATH="$_GC_SHIMS_PATH:$_GC_LOCAL_PATH"
alias %[3]s=graft

_graft_preexec_fired=0
_graft_in_precmd=0
_graft_seen_cwd="$PWD"

# Tells the daemon about a new directory. The shims are up to date once this returns.
_graft_report_cwd () {
  _graft_seen_cwd="$PWD"
  if [[ "$PWD" != "$_graft_last_reported_cwd" ]] && \
    %[2]s report-cwd --pid=$GRAFT_SESSION "$PWD" </dev/null &>/dev/null; then
    _graft_last_reported_cwd="$PWD"
    hash -r
  fi
}

_graft_preexec () {
  if [[ "$_graft_in_precmd" == "1" ]]; then
    return
  fi
  # Makes the rest of a command line such as "cd project && make" use the shims of the new directory. A
  # subshell does not change the directory of the session.
  if [[ "$PWD" != "$_graft_seen_cwd" && "$BASH_SUBSHELL" == "0" ]]; then
    _graft_report_cwd
  fi
  if [[ "$_graft_preexec_fired" == "1" ]]; then
    return
  fi
  _graft_preexec_fired=1
  hash -r
  local full_cmd
  full_cmd=$(HISTTIMEFORMAT= history 1)
  full_cmd="${full_cmd#*[0-9] }"
  local cmd="$full_cmd"
  local vars=()

  while [[ "$cmd" =~ ^[[:space:]]*([A-Za-z_][A-Za-z0-9_]*)=[^[:space:]]*(.*) ]]; do
    vars+=("${BASH_REMATCH[1]}")
    cmd="${BASH_REMATCH[2]}"
  done

  if [[ ${#vars[@]} -gt 0 ]]; then
    local IFS=,
    export __INLINE_VARS="${vars[*]}"
  else
    unset __INLINE_VARS
  fi
}

_graft_resolve_connection () {
  local _gc_conn_file="$_GC_STATE_HOME/local/sessions/$GRAFT_SESSION/current_connection"
  GRAFT_CONNECTION=""
  if [[ -f "$_gc_conn_file" ]]; then
    GRAFT_CONNECTION=$(< "$_gc_conn_file")
  fi
  export GRAFT_CONNECTION
}

_graft_precmd () {
  _graft_in_precmd=1
  _graft_preexec_fired=0
  _graft_report_cwd
  _graft_resolve_connection
  _graft_in_precmd=0
}

trap '_graft_preexec' DEBUG
PROMPT_COMMAND="_graft_precmd;${PROMPT_COMMAND:+$PROMPT_COMMAND}"
if [[ -z "$GRAFT_PROMPT_DISABLE" ]]; then
  PS1='${GRAFT_CONNECTION:+[$GRAFT_CONNECTION] }'"$PS1"
fi
fi
`, graft.QuotePathForShell(filepath.Dir(exePath)), graft.QuotePathForShell(exePath), grAlias, sessionSetup)
		buf.WriteString(completionScript)
		fmt.Fprintf(&buf, "complete -o default -o nospace -F __start_graft %s\n", grAlias)
	case "fish":
		//nolint:dupword
		fmt.Fprintf(&buf,
			`
if not set -q HOME
  echo "graft: HOME is not set; cannot activate" >&2
else
set -gx GRAFT_SESSION $fish_pid
if test -n "$GRAFT_STATE_HOME"
  set -g _GC_STATE_HOME $GRAFT_STATE_HOME
else if test -n "$XDG_STATE_HOME"
  set -g _GC_STATE_HOME $XDG_STATE_HOME/graft
else
  set -g _GC_STATE_HOME $HOME/.local/state/graft
end
set -g _GC_SHIMS_PATH $_GC_STATE_HOME/local/sessions/$GRAFT_SESSION/shims
command sh -c 'umask 077 && mkdir -p "$1"' sh $_GC_SHIMS_PATH
# Tells the daemon that a shell uses the folder, even if a shell that had the same PID left it.
command touch $_GC_STATE_HOME/local/sessions/$GRAFT_SESSION/activated
# The shims of an outer shell would make a shim that looks for a local command find another shim.
set -gx _GC_LOCAL_PATH %[1]s (string match -v -- "$_GC_STATE_HOME/local/sessions/*/shims" $PATH)
set -gx PATH $_GC_SHIMS_PATH $_GC_LOCAL_PATH
function %[3]s; command graft $argv; end

function _graft_preexec --on-event fish_preexec
  set -l cmd $argv[1]
  set -l vars

  while string match -rq '^[[:space:]]*([A-Za-z_][A-Za-z0-9_]*)=[^[:space:]]*(.*)' -- $cmd
    set -a vars (string match -r '^[[:space:]]*([A-Za-z_][A-Za-z0-9_]*)=[^[:space:]]*(.*)' -- $cmd)[2]
    set cmd (string match -r '^[[:space:]]*([A-Za-z_][A-Za-z0-9_]*)=[^[:space:]]*(.*)' -- $cmd)[3]
  end

  if test (count $vars) -gt 0
    set -gx __INLINE_VARS (string join , $vars)
  else
    set -e __INLINE_VARS
  end
end

# Tells the daemon about a new directory. The shims are up to date once this returns, so the rest of a command
# line such as "cd project && make" uses those of the new directory.
function _graft_report_cwd --on-variable PWD --on-event fish_postexec
  if test "$PWD" != "$_graft_last_reported_cwd"
    if %[2]s report-cwd --pid=$GRAFT_SESSION "$PWD" </dev/null &>/dev/null
      set -g _graft_last_reported_cwd $PWD
    end
  end
end

function _graft_update_connection
  set -l _gc_conn_file $_GC_STATE_HOME/local/sessions/$GRAFT_SESSION/current_connection
  set -gx GRAFT_CONNECTION ""
  if test -f $_gc_conn_file
    set -gx GRAFT_CONNECTION (cat $_gc_conn_file)
  end
end

if not set -q GRAFT_PROMPT_DISABLE
  functions -q _graft_original_fish_prompt; or functions -c fish_prompt _graft_original_fish_prompt
  function fish_prompt
    _graft_update_connection
    if test -n "$GRAFT_CONNECTION"
      echo -n "[$GRAFT_CONNECTION] "
    end
    _graft_original_fish_prompt
  end
else
  function _graft_precmd_connection --on-event fish_prompt
    _graft_update_connection
  end
end

_graft_report_cwd
end
`, graft.QuotePathForShell(filepath.Dir(exePath)), graft.QuotePathForShell(exePath), grAlias)
		buf.WriteString(completionScript)
		fmt.Fprintf(&buf, "complete -c %s -w graft\n", grAlias)
	default:
		return "", errors.Errorf("unknown shell '%s'", shellName)
	}

	return buf.String(), nil
}

var activateCmd = &cobra.Command{
	Use:       "activate <shell>",
	Short:     "Print shell activation script",
	Args:      cobra.ExactArgs(1),
	ValidArgs: []string{"bash", "zsh", "fish"},
	RunE: func(_ *cobra.Command, args []string) error {
		exePath, err := os.Executable()
		if err != nil {
			exePath = os.Args[0]
		}

		script, err := generateActivateScript(args[0], exePath)
		if err != nil {
			return err
		}

		os.Stdout.WriteString(script)

		return nil
	},
}

func init() {
	rootCmd.AddCommand(activateCmd)
}
