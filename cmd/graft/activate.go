package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"

	"github.com/edaniels/graft/errors"
	graft "github.com/edaniels/graft/pkg"
)

const grAlias = "gr"

// sessionSetup creates the folder of the session in bash and zsh, and sets its paths. The daemon tells by the
// activated file that a shell uses the folder, even if a shell that had the same PID left it. _gc_local_path
// becomes the PATH, each entry after a colon, without the shims of any session. Those of an outer shell would
// make a shim that looks for a local command find another shim. The folder of this graft goes in front only if
// the PATH has another graft or none. A gr that is something else stays.
const sessionSetup = `export GRAFT_SESSION=$$
_gc_path="${PATH}:"
_gc_local_path=
while [ -n "$_gc_path" ]; do
  case "${_gc_path%%%%:*}" in
    */local/sessions/*/shims) ;;
    *) _gc_local_path="${_gc_local_path}:${_gc_path%%%%:*}" ;;
  esac
  _gc_path="${_gc_path#*:}"
done
PATH="${_gc_local_path#:}" # the commands below can be forwarded in an outer shell
_GC_STATE_HOME="$(printenv GRAFT_STATE_HOME || true)"
_GC_STATE_HOME="${_GC_STATE_HOME:-${XDG_STATE_HOME:-$HOME/.local/state}/graft}"
_GC_SHIMS_PATH="$_GC_STATE_HOME/local/sessions/$GRAFT_SESSION/shims"
(umask 077 && command mkdir -p "$_GC_SHIMS_PATH")
command touch "$_GC_STATE_HOME/local/sessions/$GRAFT_SESSION/activated"
if [ "$(command -v graft)" -ef %[2]s ]; then
  export _GC_LOCAL_PATH="${_gc_local_path#:}"
else
  export _GC_LOCAL_PATH=%[1]s"$_gc_local_path"
fi
unset _gc_path _gc_local_path
export PATH="$_GC_SHIMS_PATH:$_GC_LOCAL_PATH"
if ! command -v %[3]s >/dev/null || [[ "$(readlink "$(command -v %[3]s)")" == *graft ]]; then
  alias %[3]s=graft
fi`

// zshCompletion completes graft and its alias in zsh. It registers at the first prompt, since compinit can come after
// the activation and forgets what was registered before it. Without compinit, it uses the builtin compctl, as loading
// compinit would change the completion of all other commands and slow down each new shell.
const zshCompletion = `
function _graft_compctl () {
  emulate -L zsh
  local current
  local -a words
  read -cA words
  read -cn current
  reply=(${(f)"$(graft __completeNoDesc ${(Q)words[2,current]} 2>/dev/null)"})
  reply=(${reply:#:*})
  if [[ "$words[current]" == --*=* ]]; then
    reply=("${words[current]%%%%=*}="${^reply})
  fi
}

function _graft_register_completion () {
  emulate -L zsh
  local -a names=(graft)
  if [[ "$(alias %[1]s)" == *graft* ]]; then
    names+=(%[1]s)
  fi
  if (( $+functions[compdef] )); then
    compdef _graft $names
  else
    compctl -K _graft_compctl + -f $names 2>/dev/null
  fi
}
`

// bashCompletion makes cobra's completion of graft work without the bash-completion package, which macOS does not
// have, and completes the alias too. It splits at blanks only, so that "--to=name" and "user@host" are one word.
const bashCompletion = `
__graft_init_completion () {
  local line="${COMP_LINE:0:COMP_POINT}"
  COMPREPLY=()
  read -ra words <<< "$line"
  if [[ "$line" == *[[:space:]] ]]; then
    words+=("")
  fi
  cword=$((${#words[@]} - 1))
  cur="${words[cword]}"
  prev="${words[cword - 1]}"
}

_graft_complete () {
  local IFS=$' \t\n'
  __start_graft
  # Bash replaces only what comes from the @ on
  local cur="${COMP_LINE:0:COMP_POINT}" i
  cur="${cur##*[[:space:]=]}"
  if [[ "$cur" == *@* && "$COMP_WORDBREAKS" == *@* ]]; then
    for i in "${!COMPREPLY[@]}"; do
      COMPREPLY[i]="${COMPREPLY[i]#"${cur%%%%@*}"}"
    done
  fi
}

_gc_spec="$(complete -p graft)"
_gc_spec="${_gc_spec/__start_graft graft/_graft_complete graft}"
if [[ "$(alias %[1]s 2>/dev/null)" == *graft* ]]; then
  _gc_spec="$_gc_spec %[1]s"
fi
eval "$_gc_spec"
unset _gc_spec
`

// bashDebugTrap runs graft's hook before each command, after the DEBUG trap that the shell already had. A trap that
// returns an error skips the command if extdebug is set, so the hook returns the status of the other trap. Its last
// argument sets $_ again to what it was.
const bashDebugTrap = `
if [ -n "$HOME" ]; then
eval "_gc_trap=($(trap -p DEBUG))"
case "${_gc_trap[2]-}" in
  "") trap '_graft_preexec 0 "$_"' DEBUG ;;
  *_graft_preexec*) ;;
  *) trap "${_gc_trap[2]}"$'\n''_graft_preexec "$?" "$_"' DEBUG ;;
esac
unset _gc_trap
fi
`

func generateCompletion(shellName, exe string) string {
	var buf bytes.Buffer

	switch shellName {
	case "zsh":
		rootCmd.GenZshCompletion(&buf) //nolint:errcheck
	case "bash":
		rootCmd.GenBashCompletionV2(&buf, false) //nolint:errcheck
	case "fish":
		rootCmd.GenFishCompletion(&buf, true) //nolint:errcheck
	}

	return withoutExpansions(buf.String(), exe)
}

// withoutExpansions changes cobra's completion script, which passes the typed line to eval, so that TAB would run what is in
// a $(...) and make the file after a >. In zsh and fish, the words go to graft without eval. Bash only takes the quotes off
// with it, so there the characters that expand something become underscores. No completion depends on them.
func withoutExpansions(completionScript, exe string) string {
	return strings.NewReplacer(
		// zsh
		`    words=("${=words[1,CURRENT]}")`, `    local -a typed
    typed=("${(@)words[1,CURRENT]}")
    words=("${=words[1,CURRENT]}")`,
		`    out=$(eval ${requestComp} 2>/dev/null)`, `    out=$(`+exe+` __complete "${(@Q)typed[2,-1]}" 2>/dev/null)`,
		`flagPrefix="-P ${BASH_REMATCH}"`, `flagPrefix="-P ${(q)BASH_REMATCH}"`,
		// bash
		`requestComp="${words[0]} __completeNoDesc ${args[*]}"`, `requestComp="__completeNoDesc ${args[*]}"`,
		`    out=$(eval "${requestComp}" 2>/dev/null)`, `    local exe=`+exe+`
    requestComp="${requestComp//[\$\`+"`"+`<>;|&()\{]/_}"
    out=$(set -f; eval "\"\$exe\" ${requestComp}" 2>/dev/null)`,
		// fish
		`    set -l results (eval $requestComp 2> /dev/null)`, `    set -l current (commandline -ct)
    set -l results (test -x `+exe+`; and GRAFT_ACTIVE_HELP=0 `+exe+` __complete $args[2..-1] "$current" 2> /dev/null)`,
	).Replace(completionScript)
}

// generateActivateScript builds the shell activation script for the given shell.
// Writing to a buffer instead of directly to stdout makes this testable and avoids
// the custom printf linter's ban on fmt.Fprintf(os.Stdout, ...).
func generateActivateScript(shellName, exePath string) (string, error) {
	binDir, exe := graft.QuotePathForShell(filepath.Dir(exePath)), graft.QuotePathForShell(exePath)
	completionScript := generateCompletion(shellName, exe)

	var buf bytes.Buffer

	switch shellName {
	case "zsh":
		fmt.Fprintf(&buf,
			`
if [ -z "$HOME" ]; then
  echo "graft: HOME is not set; cannot activate" >&2
else
%[1]s
function _graft_preexec () {
  emulate -L zsh
  setopt extended_glob
  rehash
  local word start=1
  local -a vars

  # Collect the names of the VAR=val words in front of each command of the line
  for word in ${(z)1}; do
    case "$word" in
      (';'|'&'|'&&'|'||'|'|'|'|&'|'('|')'|'{'|'!'|do|then|else|elif|if|while|until|time) start=1 ;;
      ([A-Za-z_][A-Za-z0-9_]#=*) (( start )) && vars+=("${word%%%%=*}") ;;
      (*) start=0 ;;
    esac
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

# Tells the daemon, if one runs, about a new directory. The shims are up to date once this returns. Without an
# answer the shell no longer knows what the daemon knows, so it reports again next time, from any directory.
function _graft_report_cwd () {
  if [[ "$PWD" != "$_graft_last_reported_cwd" && -e "$_GC_STATE_HOME/local/graftd.sock" ]] && _graft_last_reported_cwd= && \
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
  emulate -L zsh
  _graft_report_cwd
  _graft_resolve_connection
  psvar[99]="$GRAFT_CONNECTION"
  if [[ -n "$_graft_completion_pending" ]]; then
    _graft_completion_pending=
    _graft_register_completion
  fi
}

GRAFT_CONNECTION=
_graft_last_reported_cwd=
_graft_completion_pending=1
autoload -Uz add-zsh-hook # defines the function used below
add-zsh-hook preexec _graft_preexec
add-zsh-hook chpwd _graft_chpwd
add-zsh-hook precmd _graft_precmd
# Shows element 99 of psvar if there is one. Zsh never evaluates it, and needs no option for it.
if [[ -z "${GRAFT_PROMPT_DISABLE-}" && "${PS1-}" != *'%%(99V.'* ]]; then
  PS1='%%(99V.[%%99v] .)'"${PS1-}"
fi
_graft_report_cwd
fi
`, fmt.Sprintf(sessionSetup, binDir, exe, grAlias), exe)
		// _graft_register_completion does this once compdef exists.
		buf.WriteString(strings.Replace(completionScript, "\ncompdef _graft graft\n", "\n", 1))
		fmt.Fprintf(&buf, zshCompletion, grAlias)
	case "bash":
		fmt.Fprintf(&buf,
			`
if [ -z "$HOME" ]; then
  echo "graft: HOME is not set; cannot activate" >&2
else
%[1]s

_graft_seen_cwd="$PWD"
_graft_last_reported_cwd=
_graft_new_line=1

# Tells the daemon, if one runs, about a new directory. The shims are up to date once this returns. Without an
# answer the shell no longer knows what the daemon knows, so it reports again next time, from any directory.
_graft_report_cwd () {
  _graft_seen_cwd="$PWD"
  if [[ "$PWD" != "$_graft_last_reported_cwd" && -e "$_GC_STATE_HOME/local/graftd.sock" ]] && _graft_last_reported_cwd= && \
    %[2]s report-cwd --pid=$GRAFT_SESSION "$PWD" </dev/null &>/dev/null; then
    _graft_last_reported_cwd="$PWD"
    hash -r
  fi
}

# Runs before each command of a line and returns its first argument. It uses no regular expression, since that
# would change the BASH_REMATCH of the user.
_graft_preexec () {
  # Makes the rest of a command line such as "cd project && make" use the shims of the new directory. A
  # subshell does not change the directory of the session.
  if [[ "$PWD" != "$_graft_seen_cwd" && "$BASH_SUBSHELL" == "0" ]]; then
    _graft_report_cwd
  fi
  if [[ -n "$_graft_new_line" ]]; then
    _graft_new_line=
    hash -r
  fi
  if [[ -n "${__INLINE_VARS+x}" ]]; then
    unset __INLINE_VARS
  fi
  # Without these there is no VAR=val in front of a command
  if [[ "$BASH_COMMAND" != *=* || "$BASH_COMMAND" != *[[:space:]]* ]]; then
    return "${1:-0}"
  fi

  # Collect the names of the VAR=val words in front of the command. A value can be long, and bash copies all of it
  # for each change, so most of it goes in pieces.
  local rest="$BASH_COMMAND" vars= name piece skip quote
  while piece="${rest:0:2000}"; name="${piece%%%%=*}"
    [[ "$name" != "$piece" && "$name" == [A-Za-z_]* && "$name" != *[!A-Za-z0-9_]* ]]; do
    vars="$vars,$name"
    rest="${rest:${#name} + 1}"
    if [[ "$rest" != *=* || "$rest" != *[[:space:]]* ]]; then
      break
    fi
    quote=
    while [[ -n "$rest" ]]; do
      piece="${rest:0:2000}"
      if [[ -n "$quote" ]]; then
        skip="${piece%%%%"$quote"*}"
      else
        skip="${piece%%%%[\'\"\\\$[:space:]]*}"
      fi
      rest="${rest:${#skip}}"
      if [[ "$skip" == "$piece" ]]; then
        continue
      elif [[ -n "$quote" ]]; then
        rest="${rest:1}" quote=
        continue
      fi
      case "$rest" in
        [[:space:]]*) break ;;
        \'*|\"*) quote="${rest:0:1}" rest="${rest:1}" ;;
        '$('*) quote=")" rest="${rest:2}" ;;
        \\*) rest="${rest:2}" ;;
        *) rest="${rest:1}" ;;
      esac
    done
    rest="${rest#"${rest%%%%[![:space:]]*}"}"
  done

  if [[ -n "$vars" ]]; then
    export __INLINE_VARS="${vars#,}"
  fi
  return "${1:-0}"
}

_graft_resolve_connection () {
  local _gc_conn_file="$_GC_STATE_HOME/local/sessions/$GRAFT_SESSION/current_connection"
  GRAFT_CONNECTION=""
  if [[ -f "$_gc_conn_file" ]]; then
    GRAFT_CONNECTION=$(< "$_gc_conn_file")
  fi
  export GRAFT_CONNECTION
}

# Returns the status of the last command, for the commands that follow in PROMPT_COMMAND. The "&& :" after each
# call keeps an ERR trap from seeing that status again.
_graft_precmd () {
  local last_status=$?
  _graft_new_line=1
  _graft_report_cwd
  _graft_resolve_connection
  return $last_status
}

# A string, or the first entry of an array. An entry of its own would run after the end of a string that something
# like bash-preexec puts into the first one later.
if [[ "${PROMPT_COMMAND[*]-}" != *_graft_precmd* ]]; then
  PROMPT_COMMAND="_graft_precmd && :;${PROMPT_COMMAND-}"
fi
if [[ -z "${GRAFT_PROMPT_DISABLE-}" && "${PS1-}" != *'${GRAFT_CONNECTION:+'* ]]; then
  PS1='${GRAFT_CONNECTION:+[$GRAFT_CONNECTION] }'"${PS1-}"
fi
_graft_report_cwd
fi
`, fmt.Sprintf(sessionSetup, binDir, exe, grAlias), exe)
		// The package splits words at an @ and has no function of this name in some versions.
		buf.WriteString(strings.Replace(completionScript, "declare -F _init_completion >/dev/null 2>&1", "false", 1))
		fmt.Fprintf(&buf, bashCompletion, grAlias)
		buf.WriteString(bashDebugTrap)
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
# The shims of an outer shell would make a shim that looks for a local command find another shim, and can be in front of
# the commands below.
set -gx _GC_LOCAL_PATH (string match -v -- "$_GC_STATE_HOME/local/sessions/*/shims" $PATH)
set -gx PATH $_GC_LOCAL_PATH
command sh -c 'umask 077 && mkdir -p "$1"' sh $_GC_SHIMS_PATH
# Tells the daemon that a shell uses the folder, even if a shell that had the same PID left it.
command touch $_GC_STATE_HOME/local/sessions/$GRAFT_SESSION/activated
# The folder of this graft goes in front only if the PATH has another graft or none.
if not contains -- %[2]s (command -s graft)
  set -gx _GC_LOCAL_PATH %[1]s $_GC_LOCAL_PATH
end
set -gx PATH $_GC_SHIMS_PATH $_GC_LOCAL_PATH
# A gr that is something else stays.
if not type -q %[3]s; or string match -q '*graft' -- "" (readlink (command -s %[3]s) 2>/dev/null)
  function %[3]s; command graft $argv; end
  complete -c %[3]s -w graft
end

function _graft_preexec --on-event fish_preexec
  set -l start 1
  set -l vars

  # Collect the names of the VAR=val words in front of each command of the line
  printf '%%s' $argv[1] | read --tokenize --null --local --array words
  for word in (string replace --all \n ';' -- $words)
    if contains -- $word ';' '&' '&&' '||' '|' '&|' '!' '{' and or not if while else begin time
      set start 1
    else if test $start = 1; and string match -rq '^[A-Za-z_][A-Za-z0-9_]*=' -- $word
      set -a vars (string split -m 1 = -- $word)[1]
    else
      set start 0
    end
  end

  if test (count $vars) -gt 0
    set -gx __INLINE_VARS (string join , $vars)
  else
    set -e __INLINE_VARS
  end
end

# Tells the daemon, if one runs, about a new directory. The shims are up to date once this returns, so the rest of a command
# line such as "cd project && make" uses those of the new directory.
function _graft_report_cwd --on-variable PWD --on-event fish_postexec
  if test "$PWD" != "$_graft_last_reported_cwd"; and test -e $_GC_STATE_HOME/local/graftd.sock; and test -x %[2]s
    set -g _graft_last_reported_cwd # without an answer, report again next time, from any directory
    if %[2]s report-cwd --pid=$GRAFT_SESSION "$PWD" </dev/null &>/dev/null
      set -g _graft_last_reported_cwd $PWD
    end
  end
end

function _graft_update_connection
  set -l _gc_conn_file $_GC_STATE_HOME/local/sessions/$GRAFT_SESSION/current_connection
  set -gx GRAFT_CONNECTION ""
  if test -f $_gc_conn_file
    read -gx GRAFT_CONNECTION <$_gc_conn_file # a builtin, since cat can be a forwarded command
  end
end

function _graft_precmd_connection --on-event fish_prompt
  _graft_update_connection
end

if not set -q GRAFT_PROMPT_DISABLE
  functions -q _graft_original_fish_prompt; or functions -c fish_prompt _graft_original_fish_prompt
  function fish_prompt
    # The first command of this function, so that the user's prompt sees the status of the last command.
    set -l prompt (_graft_original_fish_prompt | string collect --no-trim-newlines)
    if test -n "$GRAFT_CONNECTION"
      echo -n "[$GRAFT_CONNECTION] "
    end
    printf '%%s' "$prompt"
  end
end

_graft_report_cwd
end
`, binDir, exe, grAlias)
		buf.WriteString(completionScript)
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
