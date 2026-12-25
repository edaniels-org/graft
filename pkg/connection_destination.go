package graft

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"net/url"
	"os/user"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/edaniels/graft/errors"
)

// ParseSSHConnectionRequest checks the parameters of a new SSH connection and returns its destination.
// The host stays as the user wrote it, so an ssh config alias is still an alias. The user name applies
// when the destination has none. An empty name is valid and means that the connection is named after the host.
func ParseSSHConnectionRequest(name, destination, userName, remoteRoot string) (*url.URL, error) {
	parsed, err := ParseDestination(destination)
	if err != nil {
		return nil, err
	}

	if parsed.Scheme != sshSchemeName {
		return nil, errors.Errorf("destination scheme %q is not supported here, expected ssh", parsed.Scheme)
	}

	if _, hasPassword := parsed.User.Password(); hasPassword {
		return nil, errors.New("destination has a password, which graft does not use: use an ssh key instead")
	}

	if strings.Trim(parsed.Path, "/") != "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, errors.Errorf("destination %q has more than a user, host and port", destination)
	}

	if parsed.Hostname() == "" {
		return nil, errors.Errorf("destination %q has no host", destination)
	}

	if err := checkSafeName("host", parsed.Hostname()); err != nil {
		return nil, err
	}

	destURL := &url.URL{Scheme: sshSchemeName, Host: parsed.Host}

	if urlUser := parsed.User.Username(); urlUser != "" {
		userName = urlUser
	}

	if userName != "" {
		if err := checkSafeName("user", userName); err != nil {
			return nil, err
		}

		destURL.User = url.User(userName)
	}

	if name != "" {
		if err := checkConnectionName(name); err != nil {
			return nil, err
		}
	}

	return destURL, checkRemoteRoot(remoteRoot)
}

// checkConnectionName returns an error if name cannot name a connection. Connection names are printed to
// terminals, passed on command lines, and start the file names of prefixed command shims.
func checkConnectionName(name string) error {
	if strings.Contains(name, "/") {
		return errors.Errorf("connection name %q contains a slash", name)
	}

	return checkSafeName("connection name", name)
}

// checkSafeName returns an error if value starts with a dash, which commands read as an option, or has
// characters that do not print, which can control a terminal.
func checkSafeName(kind, value string) error {
	if strings.HasPrefix(value, "-") {
		return errors.Errorf("%s %q starts with a dash", kind, value)
	}

	if !utf8.ValidString(value) || strings.ContainsFunc(value, func(char rune) bool { return !unicode.IsPrint(char) }) {
		return errors.Errorf("%s %q has characters that do not print", kind, value)
	}

	return nil
}

// destinationResolver is a [ConnectorFactory] for destinations that can have several spellings, such as
// an ssh config alias and the address it stands for.
type destinationResolver interface {
	// ResolveDestination returns the one spelling shared by all destinations that reach the same place, and a
	// text that differs if they are reached or trusted in different ways. Only destinations for which both are
	// equal may share a connection. It may run local programs, and does not contact the destination.
	ResolveDestination(ctx context.Context, requested *url.URL) (*url.URL, string, error)
}

// ResolveDestination returns the user, host and port that the ssh config gives for the requested destination,
// and a digest of its other settings. The identity files and the way that host names are saved are not part of it,
// since they do not change which server and account the connection reaches.
func (s *sshConnectorFactory) ResolveDestination(ctx context.Context, requested *url.URL) (*url.URL, string, error) {
	resolved, err := s.resolveRequested(ctx, requested)
	if err != nil {
		return nil, "", err
	}

	return resolved.destination(), resolved.settingsDigest(), nil
}

// settingsDigest returns a digest of the settings that decide how the server is reached and trusted.
func (c resolvedSSHConfig) settingsDigest() string {
	c.IdentityFiles = nil
	c.HostKeys.HashNames = false

	// All other fields count, so that a setting added later cannot be left out by mistake.
	digest := sha256.Sum256(fmt.Appendf(nil, "%#v", c))

	return hex.EncodeToString(digest[:])
}

// destination returns the URL of the resolved user, host and port.
func (c resolvedSSHConfig) destination() *url.URL {
	return &url.URL{Scheme: sshSchemeName, User: url.User(c.User), Host: net.JoinHostPort(c.Hostname, c.Port)}
}

// resolveRequested looks the requested destination up in the ssh config. The user defaults to the current one.
func (s *sshConnectorFactory) resolveRequested(ctx context.Context, requested *url.URL) (resolvedSSHConfig, error) {
	resolved, err := resolveSSHConfig(
		ctx, s.sshConfigLookup, requested.Hostname(), requested.Port(), requested.User.Username())
	if err != nil {
		return resolvedSSHConfig{}, err
	}

	if resolved.User == "" {
		currentUser, err := user.Current()
		if err != nil {
			return resolvedSSHConfig{}, errors.WrapPrefix(err, "error determining current user")
		}

		resolved.User = currentUser.Username
	}

	return resolved, nil
}

// sameContainer returns whether both docker destinations are of the same connection, for which the container ID and the
// creation ID do not matter.
func sameContainer(a, b *url.URL) bool {
	return a.Scheme == dockerSchemeName && b.Scheme == dockerSchemeName &&
		a.Query().Get("containerName") == b.Query().Get("containerName") && a.Query().Get("imageTag") == b.Query().Get("imageTag")
}

// withCreationID returns a docker destination with a creation ID, a new one if it has none. Others are returned as is.
func withCreationID(destination string) (string, error) {
	destURL, err := ParseDestination(destination)
	if err != nil || destURL.Scheme != dockerSchemeName || destURL.Query().Has(creationIDParam) {
		return destination, err
	}

	query := destURL.Query()
	query.Set(creationIDParam, rand.Text())
	destURL.RawQuery = query.Encode()

	return destURL.String(), nil
}
