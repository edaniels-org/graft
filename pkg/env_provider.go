package graft

import (
	"context"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mutagen-io/mutagen/pkg/filesystem"

	"github.com/edaniels/graft/errors"
)

// EnvProvider captures directory-specific environment from tools like mise.
type EnvProvider interface {
	Detect() bool
	// CaptureEnv returns the environment for dir. An error that is exec.ErrWaitDelay comes
	// with a valid environment, and means that the capture left a process running.
	CaptureEnv(ctx context.Context, dir string) ([]string, error)
	ConfigFiles() []string
}

func detectTool(name string, lookPath func(string) (string, error)) bool {
	if lookPath == nil {
		lookPath = exec.LookPath
	}

	_, err := lookPath(name)

	return err == nil
}

type miseEnvProvider struct {
	lookPath     func(file string) (string, error)
	trustedRoots atomic.Pointer[[]string]
}

func (m *miseEnvProvider) Detect() bool { return detectTool("mise", m.lookPath) }

func (m *miseEnvProvider) ConfigFiles() []string {
	return []string{".mise.toml", ".tool-versions", "mise.toml", ".mise/config.toml"}
}

// trustedConfigPathsEnv returns the MISE_TRUSTED_CONFIG_PATHS=... env var
// string, or empty if no trusted roots are set.
func (m *miseEnvProvider) trustedConfigPathsEnv() string {
	if roots := m.trustedRoots.Load(); roots != nil && len(*roots) > 0 {
		return "MISE_TRUSTED_CONFIG_PATHS=" + strings.Join(*roots, ":")
	}

	return ""
}

const captureTimeout = 10 * time.Second

func (m *miseEnvProvider) CaptureEnv(ctx context.Context, dir string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, captureTimeout)
	defer cancel()

	normalizedDir, err := filesystem.Normalize(dir)
	if err != nil {
		return nil, errors.WrapPrefix(err, "error normalizing directory for env capture")
	}

	cmd := newCaptureCommand(ctx, "mise", "env", "-C", normalizedDir)
	cmd.Dir = normalizedDir

	if trustEnv := m.trustedConfigPathsEnv(); trustEnv != "" {
		cmd.Env = append(os.Environ(), trustEnv)
	}

	out, err := cmd.CombinedOutput()
	if err != nil && !errors.Is(err, exec.ErrWaitDelay) {
		slog.DebugContext(ctx, "mise env failed", "dir", normalizedDir, "error", err)

		return nil, errors.Wrap(err)
	}

	return parseMiseOutput(string(out)), errors.Wrap(err)
}

func parseMiseOutput(output string) []string {
	var env []string

	for line := range strings.SplitSeq(output, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "export ") {
			continue
		}

		kv := strings.TrimPrefix(line, "export ")
		if idx := strings.Index(kv, "="); idx > 0 {
			key := kv[:idx]
			val := kv[idx+1:]
			val = stripMatchedQuotes(val)
			env = append(env, key+"="+val)
		}
	}

	return env
}

type cachedEnv struct {
	pathDirs    []string
	configMtime time.Time
	configPath  string
	// next is when to capture again. It is zero for an entry that is captured again only
	// when its config file changes.
	next time.Time
}

// refreshInterval controls how often entries without a trackable config file
// (e.g. mise walking up parent dirs) are re-captured.
const refreshInterval = 30 * time.Second

const negativeCacheTTL = 5 * time.Minute

// EnvProviderSet manages multiple EnvProviders with caching.
type EnvProviderSet struct {
	providers []EnvProvider
	cache     map[string]*cachedEnv
	mu        sync.RWMutex
}

// NewEnvProviderSet creates an EnvProviderSet, probing for installed providers.
func NewEnvProviderSet() *EnvProviderSet {
	return NewEnvProviderSetWithProviders(
		&miseEnvProvider{},
	)
}

// NewEnvProviderSetWithProviders creates an EnvProviderSet with explicitly provided providers.
// Only providers that pass Detect() are kept.
func NewEnvProviderSetWithProviders(candidates ...EnvProvider) *EnvProviderSet {
	var detected []EnvProvider

	for _, p := range candidates {
		if p.Detect() {
			detected = append(detected, p)
		}
	}

	return &EnvProviderSet{
		providers: detected,
		cache:     map[string]*cachedEnv{},
	}
}

// DiscoverExtraSearchPaths discovers the environment for the given seed directories plus all directories already
// in the cache. Entries whose config files no longer exist are removed. seedDirs are also used as trusted roots for
// mise.
func (eps *EnvProviderSet) DiscoverExtraSearchPaths(ctx context.Context, seedDirs []string) map[string][]string {
	if len(eps.providers) == 0 {
		return nil
	}

	// Update trusted roots on the mise provider so configs in seed dirs
	// are auto-trusted without requiring `mise trust`.
	for _, p := range eps.providers {
		if mp, ok := p.(*miseEnvProvider); ok {
			mp.trustedRoots.Store(&seedDirs)
		}
	}

	discovedDirs := make(map[string][]string, len(seedDirs))
	for _, dir := range seedDirs {
		discovedDirs[dir] = eps.discoverExtraSearchPaths(ctx, dir)
	}

	return discovedDirs
}

func (eps *EnvProviderSet) discoverExtraSearchPaths(ctx context.Context, dir string) []string {
	eps.mu.RLock()
	existing, hasCached := eps.cache[dir]
	eps.mu.RUnlock()

	if hasCached {
		changed := false

		if existing.configPath != "" {
			info, err := os.Stat(existing.configPath)
			if err != nil {
				eps.mu.Lock()
				delete(eps.cache, dir)
				eps.mu.Unlock()

				return nil
			}

			changed = info.ModTime().After(existing.configMtime)
		}

		if !changed && (existing.next.IsZero() || time.Now().Before(existing.next)) {
			return existing.pathDirs
		}
	}

	return eps.discoverAndCacheSearchPaths(ctx, dir)
}

// discoverAndCacheSearchPaths captures env for a directory and stores its search paths in
// the cache. A failed capture keeps the search paths that are already there.
func (eps *EnvProviderSet) discoverAndCacheSearchPaths(ctx context.Context, dir string) []string {
	normalizedDir, err := filesystem.Normalize(dir)
	if err != nil {
		// best effort
		normalizedDir = dir
	}

	configPath, configMtime := eps.findConfigFile(normalizedDir)
	env, err := eps.captureFromProviders(ctx, normalizedDir)
	failed := err != nil && !errors.Is(err, exec.ErrWaitDelay)
	entry := &cachedEnv{
		pathDirs:    extractPATHDirs(env),
		configMtime: configMtime,
		configPath:  configPath,
	}

	if failed || configPath == "" {
		interval := refreshInterval
		if env == nil {
			interval = negativeCacheTTL
		}

		entry.next = nextCapture("env provider in "+dir, interval, err)
	}

	eps.mu.Lock()
	defer eps.mu.Unlock()

	if existing, ok := eps.cache[dir]; ok && failed {
		entry.pathDirs = existing.pathDirs
	}

	eps.cache[dir] = entry

	return entry.pathDirs
}

// bashMiseHook evaluates mise before each command. The argument of the function sets $_ again to what it was, and the
// redirections hide the hook from set -x and the message of a shell that has no DEBUG trap. For the newline at the end see
// makeCommandWrappedInShell.
//
// Bash before 5.1 forgets how the earlier commands of a pipeline ended if the trap runs a program between them, and
// set -o pipefail then has no effect. So with pipefail the hook does there what zshMiseHook does.
//
// It uses env, since bash 3.2 with set -e ends a script when a program that the command builtin runs fails.
const bashMiseHook = `_graft_mise_hook() { ` +
	`case $SHELLOPTS:$BASH_VERSION in *pipefail*:[34].* | *pipefail*:5.0.*) ` +
	`declare -F mise >/dev/null || mise() { local mise_status=0; env mise "$@" || mise_status=$?; ` +
	`{ _graft_mise_dir=; _graft_mise_hook; } 2>/dev/null; return $mise_status; }; ` +
	`[ "$PWD" != "${_graft_mise_dir-}" ] || return 0 ;; esac; ` +
	`_graft_mise_dir=$PWD; eval "$(command mise hook-env -s bash 2>/dev/null)"; }; ` +
	`trap '{ _graft_mise_hook "$_"; } 2>/dev/null' DEBUG 2>/dev/null` + "\n"

// zshMiseHook evaluates mise now, after each change of directory and after each mise command. It keeps
// the user's own chpwd and mise functions.
//
// The mise function keeps zsh running as the parent of mise. A signal that ends zsh then hides the exit status of
// mise, such as that of a task that handled a SIGINT.
const zshMiseHook = `_graft_mise_hook() { eval "$(command mise hook-env -s bash 2>/dev/null)"; }; ` +
	`chpwd_functions+=(_graft_mise_hook); ` +
	`(( $+functions[mise] )) || functions[mise]='command mise "$@"; local mise_status=$?; _graft_mise_hook; return $mise_status'; ` +
	`_graft_mise_hook; `

// ShellHookPrefix returns shell code that re-evaluates mise while a non-interactive -c command runs,
// without any command string parsing.
//
// Fish gets none, since its language is another one.
//
// Shells other than zsh get a bash DEBUG trap, which runs before every simple command. In zsh that trap
// runs only once for a whole "cd / && which go" list, and any trap keeps zsh running as the parent of
// the command, where it dies from a SIGINT the command handles and hides the command's exit status. So
// zsh re-evaluates mise after each change of directory and after each mise command, such as mise use. It
// does not notice a mise config file that something else edits, or a mise command run through a mise
// function the user's own zsh startup files define. The same goes for bash before 5.1 with set -o pipefail.
func (eps *EnvProviderSet) ShellHookPrefix(shellPath string) string {
	for _, p := range eps.providers {
		mp, ok := p.(*miseEnvProvider)
		if !ok {
			continue
		}

		if filepath.Base(shellPath) == "fish" {
			return ""
		}

		var prefix string
		if trustEnv := mp.trustedConfigPathsEnv(); trustEnv != "" {
			prefix = "export " + quoteForShell(trustEnv) + "; "
		}

		if filepath.Base(shellPath) == "zsh" {
			return prefix + zshMiseHook
		}

		return prefix + bashMiseHook
	}

	return ""
}

// TrustEnv returns env vars needed so the user's shell hook works without
// manual `mise trust`.
func (eps *EnvProviderSet) TrustEnv() []string {
	for _, p := range eps.providers {
		mp, ok := p.(*miseEnvProvider)
		if !ok {
			continue
		}

		if trustEnv := mp.trustedConfigPathsEnv(); trustEnv != "" {
			return []string{trustEnv}
		}
	}

	return nil
}

// ExtraPATHDirs returns all PATH additions from all cached entries.
func (eps *EnvProviderSet) ExtraPATHDirs() []string {
	eps.mu.RLock()
	defer eps.mu.RUnlock()

	seen := map[string]struct{}{}

	var dirs []string

	for _, cached := range eps.cache {
		for _, d := range cached.pathDirs {
			if _, ok := seen[d]; !ok {
				seen[d] = struct{}{}
				dirs = append(dirs, d)
			}
		}
	}

	return dirs
}

func (eps *EnvProviderSet) findConfigFile(dir string) (string, time.Time) {
	for _, p := range eps.providers {
		for _, cfgName := range p.ConfigFiles() {
			cfgPath := filepath.Join(dir, cfgName)

			info, err := os.Stat(cfgPath)
			if err == nil {
				return cfgPath, info.ModTime()
			}
		}
	}

	return "", time.Time{}
}

func (eps *EnvProviderSet) captureFromProviders(ctx context.Context, dir string) ([]string, error) {
	var errs error

	for _, p := range eps.providers {
		env, err := p.CaptureEnv(ctx, dir)
		if env != nil {
			return env, errors.Wrap(err)
		}

		errs = errors.Join(errs, err)
	}

	return nil, errs
}

func stripMatchedQuotes(s string) string {
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
			return s[1 : len(s)-1]
		}
	}

	return s
}

func extractPATHDirs(env []string) []string {
	for _, kv := range env {
		if after, ok := strings.CutPrefix(kv, "PATH="); ok {
			var dirs []string

			for dir := range strings.SplitSeq(after, ":") {
				if dir != "" {
					dirs = append(dirs, dir)
				}
			}

			return dirs
		}
	}

	return nil
}
