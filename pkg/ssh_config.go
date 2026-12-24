package graft

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/mutagen-io/mutagen/pkg/filesystem"

	"github.com/edaniels/graft/errors"
)

// resolvedSSHConfig holds the resolved SSH configuration for a host alias.
type resolvedSSHConfig struct {
	Hostname      string
	Port          string
	User          string
	IdentityFiles []string
	ProxyCommand  string
	HostKeys      sshHostKeyConfig
}

// sshConfigValues holds the ssh settings for one host, keyed by lowercase keyword. A keyword given more
// than once, like IdentityFile, has a value for each.
type sshConfigValues map[string][]string

func (values sshConfigValues) get(keyword string) string {
	if all := values[keyword]; len(all) != 0 {
		return all[0]
	}

	return ""
}

// sshConfigResolver looks up the ssh settings for a host alias. The port and user are the ones given with
// the alias, if any.
type sshConfigResolver interface {
	Resolve(ctx context.Context, alias, port, user string) (sshConfigValues, error)
}

// defaultSSHConfigResolver asks the ssh program, so that every directive it knows, such as Match and
// Include, means the same to graft.
type defaultSSHConfigResolver struct{}

func (defaultSSHConfigResolver) Resolve(ctx context.Context, alias, port, user string) (sshConfigValues, error) {
	// A Match exec in the config can put the alias in a shell command.
	if alias == "" || unsafeProxyHostPattern.MatchString(alias) {
		return nil, errors.Errorf("refusing to look up host %q in the ssh config: it is not a valid host name", alias)
	}

	configExists, err := checkUserSSHConfigReadable()
	if err != nil {
		return nil, err
	}

	args := []string{"-G"}
	if port != "" && !unsafeProxyHostPattern.MatchString(port) {
		args = append(args, "-p", port)
	}

	if user != "" && !unsafeProxyUserPattern.MatchString(user) {
		args = append(args, "-l", user)
	}

	var stderr bytes.Buffer

	cmd := exec.CommandContext(ctx, "ssh", append(args, "--", alias)...) //nolint:gosec // checked above
	cmd.Stderr = &stderr
	cmd.WaitDelay = time.Second

	output, err := cmd.Output()
	if errors.Is(err, exec.ErrNotFound) && !configExists {
		return sshConfigValues{}, nil
	}

	if err != nil {
		if ctx.Err() != nil {
			err = context.Cause(ctx)
		}

		return nil, errors.WrapPrefix(errors.WrapSuffix(err, strings.TrimSpace(stderr.String())),
			"error reading the ssh config with ssh -G")
	}

	values := sshConfigValues{}

	for line := range strings.Lines(string(output)) {
		keyword, value, _ := strings.Cut(strings.TrimRight(line, "\r\n"), " ")
		values[keyword] = append(values[keyword], value)
	}

	return values, nil
}

// checkUserSSHConfigReadable returns whether the user has an ssh config, and an error if it cannot be
// read. The ssh program ignores a config that it cannot read.
func checkUserSSHConfigReadable() (bool, error) {
	sshPath, err := SSHPath()
	if err != nil {
		return false, err
	}

	path := filepath.Join(sshPath, "config")

	_, err = os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}

	if err != nil {
		return true, unreadableSSHFileError(path, err)
	}

	return true, nil
}

// unreadableSSHFileError returns an error saying that the file at path exists and cannot be read.
func unreadableSSHFileError(path string, err error) error {
	message := "cannot read " + path + ", which decides whether the server can be trusted"

	if runtime.GOOS == osDarwin && (errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EDEADLK)) {
		message += " (macOS can keep a background process out of cloud folders such as Dropbox and iCloud Drive: " +
			"allow graft under Privacy & Security > Files & Folders in System Settings, or keep the file elsewhere)"
	}

	return errors.WrapPrefix(err, message)
}

// resolveSSHConfig resolves SSH configuration for a host alias.
// Falls back to the provided values when the config returns empty or default values.
// Returns an error, with ProxyCommand left empty, when a provided value is unsafe to put in the ProxyCommand.
func resolveSSHConfig(
	ctx context.Context, resolver sshConfigResolver, hostAlias, fallbackPort, fallbackUser string,
) (resolvedSSHConfig, error) {
	resolved := resolvedSSHConfig{
		Hostname: hostAlias,
		Port:     fallbackPort,
		User:     fallbackUser,
	}

	values, err := resolver.Resolve(ctx, hostAlias, fallbackPort, fallbackUser)
	if err != nil {
		return resolved, errors.Wrap(err)
	}

	// The provided values can come from a cloned repo's graft.yaml. A value that the
	// user's own ssh config sets is trusted and gets cleared here.
	untrusted := resolved

	if hostname := values.get("hostname"); hostname != "" {
		resolved.Hostname = hostname
		untrusted.Hostname = ""
	}

	if resolved.Port == "" {
		resolved.Port = values.get("port")
	}

	if resolved.Port == "" {
		resolved.Port = "22"
	}

	if user := values.get("user"); user != "" {
		if fallbackUser == "" {
			resolved.User = user
		}

		// A saved connection provides the user that the config gave when it was made.
		if fallbackUser == user {
			untrusted.User = ""
		}
	}

	for _, f := range values["identityfile"] {
		if norm, normErr := filesystem.Normalize(f); normErr == nil {
			resolved.IdentityFiles = append(resolved.IdentityFiles, norm)
		}
	}

	if resolved.HostKeys, err = newSSHHostKeyConfig(values); err != nil {
		return resolved, err
	}

	if proxyCmd := proxyCommandFromConfig(values); proxyCmd != "" {
		if err := checkProxyTokens(proxyCmd, hostAlias, untrusted.Hostname, untrusted.Port, untrusted.User); err != nil {
			return resolved, err
		}

		resolved.ProxyCommand = substituteProxyTokens(proxyCmd, hostAlias, resolved.Hostname, resolved.Port, resolved.User)
	}

	return resolved, nil
}

// proxyCommandFromConfig returns the command whose input and output reach the server, or "" to dial it.
// For a ProxyJump it is an ssh to the last jump host, which checks that host's key itself and, since it
// has no terminal, fails instead of asking about it.
func proxyCommandFromConfig(values sshConfigValues) string {
	const none = "none"

	if command := values.get("proxycommand"); command != "" && command != none {
		return command
	}

	jumps := values.get("proxyjump")
	if jumps == "" || jumps == none {
		return ""
	}

	earlier, last := "", jumps
	if split := strings.LastIndex(jumps, ","); split != -1 {
		earlier, last = "-J "+quoteForShell(jumps[:split])+" ", jumps[split+1:]
	}

	if !strings.HasPrefix(last, "ssh://") {
		last = "ssh://" + last
	}

	return "ssh -o BatchMode=yes " + earlier + "-W '[%h]:%p' -- " + quoteForShell(last)
}

// These match the host and user names that OpenSSH refuses on its command line, and also any with the glob
// characters * ? [ ], which some OpenSSH releases accept. A shell would run, split or expand them, or the
// command they are passed to would read them as options.
var (
	unsafeProxyHostPattern = regexp.MustCompile("^-|[\\s[:cntrl:]'`\"$\\\\;&<>|(){},*?\\[\\]]")
	unsafeProxyUserPattern = regexp.MustCompile("^-|\\s-|[[:cntrl:]'`\"$\\\\;&<>|(){}*?\\[\\]]")
)

// checkProxyTokens returns an error naming the first value that is unsafe in the shell that runs the
// ProxyCommand. It only checks the values whose tokens the command uses.
func checkProxyTokens(cmd, originalHost, hostname, port, user string) error {
	cmd = strings.ReplaceAll(cmd, "%%", "")

	for _, check := range []struct {
		token, name, value string
		unsafe             *regexp.Regexp
	}{
		{"%n", "host", originalHost, unsafeProxyHostPattern},
		{"%h", "host", hostname, unsafeProxyHostPattern},
		{"%p", "port", port, unsafeProxyHostPattern},
		{"%r", "user", user, unsafeProxyUserPattern},
	} {
		if strings.Contains(cmd, check.token) && check.unsafe.MatchString(check.value) {
			return errors.Errorf("refusing to put %s %q in the ssh config ProxyCommand: it has characters that are unsafe in a shell command",
				check.name, check.value)
		}
	}

	return nil
}

// substituteProxyTokens replaces SSH ProxyCommand tokens with resolved values.
// Handles %% (literal percent) per OpenSSH spec.
func substituteProxyTokens(cmd, originalHost, hostname, port, user string) string {
	// One pass, so that a percent sign in a value, as in the IPv6 zone fe80::1%ppp0, is not read as a token.
	return strings.NewReplacer("%%", "%", "%h", hostname, "%p", port, "%r", user, "%n", originalHost).Replace(cmd)
}
