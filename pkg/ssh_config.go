package graft

import (
	"regexp"
	"strings"

	ssh_config "github.com/kevinburke/ssh_config"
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
}

// sshConfigResolver looks up SSH config values for a given host alias.
type sshConfigResolver interface {
	Get(alias, key string) (string, error)
	GetAll(alias, key string) ([]string, error)
}

// defaultSSHConfigResolver uses the kevinburke/ssh_config library.
type defaultSSHConfigResolver struct{}

func (d defaultSSHConfigResolver) Get(alias, key string) (string, error) {
	val, err := ssh_config.GetStrict(alias, key)
	if err != nil {
		return "", errors.Wrap(err)
	}

	return val, nil
}

func (d defaultSSHConfigResolver) GetAll(alias, key string) ([]string, error) {
	val, err := ssh_config.GetAllStrict(alias, key)
	if err != nil {
		return nil, errors.Wrap(err)
	}

	return val, nil
}

// resolveSSHConfig resolves SSH configuration for a host alias.
// Falls back to the provided values when the config returns empty or default values.
// Returns an error, with ProxyCommand left empty, when a provided value is unsafe to put in the ProxyCommand.
func resolveSSHConfig(
	resolver sshConfigResolver, hostAlias, fallbackPort, fallbackUser string,
) (resolvedSSHConfig, error) {
	resolved := resolvedSSHConfig{
		Hostname: hostAlias,
		Port:     fallbackPort,
		User:     fallbackUser,
	}

	// The provided values can come from a cloned repo's graft.yaml. A value that the
	// user's own ssh config sets is trusted and gets cleared here.
	untrusted := resolved

	if hostname, err := resolver.Get(hostAlias, "Hostname"); err == nil && hostname != "" {
		resolved.Hostname = hostname
		untrusted.Hostname = ""
	}

	if port, err := resolver.Get(hostAlias, "Port"); err == nil && port != "" {
		if fallbackPort == "" {
			resolved.Port = port
		}
	}

	if resolved.Port == "" {
		resolved.Port = "22"
	}

	if user, err := resolver.Get(hostAlias, "User"); err == nil && user != "" {
		if fallbackUser == "" {
			resolved.User = user
		}

		// A saved connection provides the user that the config gave when it was made.
		if fallbackUser == user {
			untrusted.User = ""
		}
	}

	if identityFiles, err := resolver.GetAll(hostAlias, "IdentityFile"); err == nil {
		normalized := make([]string, 0, len(identityFiles))
		for _, f := range identityFiles {
			if norm, err := filesystem.Normalize(f); err == nil {
				normalized = append(normalized, norm)
			}
		}

		resolved.IdentityFiles = normalized
	}

	if proxyCmd, err := resolver.Get(hostAlias, "ProxyCommand"); err == nil && proxyCmd != "" {
		if err := checkProxyTokens(proxyCmd, hostAlias, untrusted.Hostname, untrusted.Port, untrusted.User); err != nil {
			return resolved, err
		}

		resolved.ProxyCommand = substituteProxyTokens(proxyCmd, hostAlias, resolved.Hostname, resolved.Port, resolved.User)
	}

	return resolved, nil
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
