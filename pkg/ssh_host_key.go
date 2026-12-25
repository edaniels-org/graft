package graft

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha1" //nolint:gosec // the hash that known_hosts files use for host names
	"encoding/base64"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/mutagen-io/mutagen/pkg/filesystem"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
)

// strictHostKeyChecking is what to do about a host that has no key in the known_hosts files.
type strictHostKeyChecking int

const (
	hostKeyCheckingAsk strictHostKeyChecking = iota
	hostKeyCheckingRefuse
	hostKeyCheckingAccept
)

// sshHostKeyConfig holds the ssh settings that decide which host keys are trusted.
type sshHostKeyConfig struct {
	// Alias, if set, is the name to look up in the known_hosts files instead of the host and port.
	Alias            string
	UserKnownHosts   []string
	GlobalKnownHosts []string
	Strict           strictHostKeyChecking
	HashNames        bool
	// Algorithms are in order of preference. Empty means every supported one.
	Algorithms []string
}

// sshConfigYes is how ssh -G prints a setting that is on.
const sshConfigYes = "yes"

func newSSHHostKeyConfig(values sshConfigValues) (sshHostKeyConfig, error) {
	config := sshHostKeyConfig{
		Alias:            strings.ToLower(values.get("hostkeyalias")),
		UserKnownHosts:   knownHostsPaths(values.get("userknownhostsfile"), "~/.ssh/known_hosts ~/.ssh/known_hosts2"),
		GlobalKnownHosts: knownHostsPaths(values.get("globalknownhostsfile"), "/etc/ssh/ssh_known_hosts /etc/ssh/ssh_known_hosts2"),
		HashNames:        values.get("hashknownhosts") == sshConfigYes,
	}

	if algorithms := values.get("hostkeyalgorithms"); algorithms != "" {
		config.Algorithms = strings.Split(algorithms, ",")
	}

	switch strict := values.get("stricthostkeychecking"); strict {
	case "", "ask":
	case sshConfigYes, "true":
		config.Strict = hostKeyCheckingRefuse
	case "no", "off", "false", "accept-new":
		config.Strict = hostKeyCheckingAccept
	default:
		return config, errors.Errorf("unknown StrictHostKeyChecking value %q in the ssh config", strict)
	}

	if revoked := values.get("revokedhostkeys"); revoked != "" && revoked != "none" {
		return config, errors.Errorf(
			"the ssh config sets RevokedHostKeys %s, which graft does not support: use @revoked lines in a known_hosts file", revoked)
	}

	return config, nil
}

// knownHostsPaths splits a list of files as ssh -G prints it, with spaces between files and also inside
// their names. Every path in it starts with / or ~.
func knownHostsPaths(list, defaults string) []string {
	if list == "" {
		list = defaults
	}

	if list == "none" {
		return nil
	}

	paths := []string{}

	for word := range strings.SplitSeq(list, " ") {
		if len(paths) != 0 && !strings.HasPrefix(word, "/") && !strings.HasPrefix(word, "~") {
			paths[len(paths)-1] += " " + word

			continue
		}

		paths = append(paths, word)
	}

	for i, path := range paths {
		if normalized, err := filesystem.Normalize(path); err == nil {
			paths[i] = normalized
		}
	}

	return paths
}

const (
	knownHostMarkerCA      = "@cert-authority"
	knownHostMarkerRevoked = "@revoked"
)

// knownHostEntry is a key from a known_hosts file.
type knownHostEntry struct {
	marker string // one of the knownHostMarker constants, or empty for a key of the host itself
	key    ssh.PublicKey
	file   string
	line   int
}

// readKnownHosts returns the entries for name in the files. Like OpenSSH it skips files that do not
// exist and lines it cannot parse. It returns an error for a file that exists and cannot be read.
func readKnownHosts(files []string, name string) ([]knownHostEntry, error) {
	var entries []knownHostEntry

	for _, file := range files {
		data, err := os.ReadFile(file)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}

		if err != nil {
			return nil, unreadableSSHFileError(file, err)
		}

		lineNumber := 0

		for line := range bytes.Lines(data) {
			lineNumber++

			fields := strings.Fields(string(line))
			if len(fields) != 0 && strings.HasPrefix(fields[0], "#") {
				continue
			}

			var marker string
			if len(fields) != 0 && strings.HasPrefix(fields[0], "@") {
				marker, fields = fields[0], fields[1:]
			}

			if len(fields) < 3 || !knownHostNamesMatch(fields[0], name) {
				continue
			}

			key, err := parseSSHPublicKey(fields[2])
			if err != nil {
				continue
			}

			entries = append(entries, knownHostEntry{marker: marker, key: key, file: file, line: lineNumber})
		}
	}

	return entries, nil
}

func parseSSHPublicKey(encoded string) (ssh.PublicKey, error) {
	keyBytes, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, errors.Wrap(err)
	}

	key, err := ssh.ParsePublicKey(keyBytes)
	if err != nil {
		return nil, errors.Wrap(err)
	}

	return key, nil
}

// knownHostNamesMatch returns whether the first field of a known_hosts line, which is a hashed name or a
// list of patterns, is for the lowercase name.
func knownHostNamesMatch(field, name string) bool {
	if hashed, ok := strings.CutPrefix(field, "|1|"); ok {
		encodedSalt, encodedHash, _ := strings.Cut(hashed, "|")

		salt, saltErr := base64.StdEncoding.DecodeString(encodedSalt)
		hash, hashErr := base64.StdEncoding.DecodeString(encodedHash)

		if saltErr != nil || hashErr != nil {
			return false
		}

		mac := hmac.New(sha1.New, salt)
		mac.Write([]byte(name))

		return hmac.Equal(mac.Sum(nil), hash)
	}

	matched := false

	for listed := range strings.SplitSeq(strings.ToLower(field), ",") {
		pattern, negated := strings.CutPrefix(listed, "!")
		if !sshPatternMatches(pattern, name) {
			continue
		}

		if negated {
			return false
		}

		matched = true
	}

	return matched
}

// sshPatternMatches returns whether an ssh pattern, in which only * and ? are special, matches name.
func sshPatternMatches(pattern, name string) bool {
	if !strings.ContainsAny(pattern, "*?") {
		return pattern == name
	}

	expression := strings.NewReplacer(`\*`, ".*", `\?`, ".").Replace(regexp.QuoteMeta(pattern))
	matched, err := regexp.MatchString("^(?s:"+expression+")$", name)

	return err == nil && matched
}

// hostKeyStatus is how a host's key compares to the known_hosts entries for the host.
type hostKeyStatus int

const (
	hostKeyUnknown hostKeyStatus = iota
	hostKeyKnown
	hostKeyChanged
	hostKeyRevoked
)

// compareHostKey compares the key that a server presented to the entries for its host. For a changed or
// revoked key it also returns the entry that says so. A certificate that no trusted authority signed for
// hostname counts as the plain key inside it. A key of a type that has no entry is changed if there are entries
// with keys of other types, since an interceptor chooses the type.
func compareHostKey(entries []knownHostEntry, hostname string, key ssh.PublicKey) (hostKeyStatus, knownHostEntry) {
	cert, isCert := key.(*ssh.Certificate)
	if isCert {
		key = cert.Key
	}

	for _, entry := range entries {
		if entry.marker == knownHostMarkerRevoked &&
			(sameSSHKey(entry.key, key) || isCert && sameSSHKey(entry.key, cert.SignatureKey)) {
			return hostKeyRevoked, entry
		}
	}

	var changed *knownHostEntry

	for _, entry := range entries {
		switch {
		case entry.marker == knownHostMarkerCA:
			if isCert && sameSSHKey(entry.key, cert.SignatureKey) && hostCertificateValid(cert, hostname) {
				return hostKeyKnown, entry
			}
		case entry.marker != "":
		case sameSSHKey(entry.key, key):
			return hostKeyKnown, entry
		case changed == nil:
			changed = &entry
		}
	}

	if changed != nil {
		return hostKeyChanged, *changed
	}

	return hostKeyUnknown, knownHostEntry{}
}

func sameSSHKey(a, b ssh.PublicKey) bool {
	return bytes.Equal(a.Marshal(), b.Marshal())
}

// hostCertificateValid returns whether cert is a host certificate for hostname, correctly signed and
// within its validity period.
func hostCertificateValid(cert *ssh.Certificate, hostname string) bool {
	if cert.CertType != ssh.HostCert {
		return false
	}

	for _, principal := range cert.ValidPrincipals {
		if sshPatternMatches(strings.ToLower(principal), hostname) {
			err := (&ssh.CertChecker{}).CheckCert(principal, cert)
			if err != nil {
				slog.Warn("not trusting the certificate of a host", "host", hostname, "error", err)
			}

			return err == nil
		}
	}

	return false
}

// sshHostKeyChecker decides whether to trust the key of one SSH server.
type sshHostKeyChecker struct {
	config sshHostKeyConfig
	// hostname is the name that a certificate has to be for. name is the one in the known_hosts files,
	// which includes a port other than 22.
	hostname, name string
	entries        []knownHostEntry
	// portlessEntries are the entries for a host on another port under its name alone. As in OpenSSH, a
	// key found there is trusted, and a different one there says nothing about this port.
	portlessEntries []knownHostEntry
	// sshCommand is a command that asks the user about the server's key and saves it.
	sshCommand string
	// readOnly keeps keys that the config says to accept from being saved.
	readOnly bool
}

// newSSHHostKeyChecker reads the known_hosts entries for the server. It returns an error if a
// known_hosts file cannot be read.
func newSSHHostKeyChecker(resolved resolvedSSHConfig, sshCommand string, readOnly bool) (*sshHostKeyChecker, error) {
	hostname := strings.ToLower(resolved.Hostname)
	checker := &sshHostKeyChecker{
		config:     resolved.HostKeys,
		hostname:   hostname,
		name:       knownhosts.Normalize(net.JoinHostPort(hostname, resolved.Port)),
		sshCommand: sshCommand,
		readOnly:   readOnly,
	}

	if checker.config.Alias != "" {
		checker.hostname = checker.config.Alias
		checker.name = checker.config.Alias
	}

	files := slices.Concat(checker.config.UserKnownHosts, checker.config.GlobalKnownHosts)

	var err error
	if checker.entries, err = readKnownHosts(files, checker.name); err != nil {
		return nil, err
	}

	if checker.name != checker.hostname {
		if checker.portlessEntries, err = readKnownHosts(files, checker.hostname); err != nil {
			return nil, err
		}
	}

	return checker, nil
}

// sshCommand returns a command that connects to the same destination with ssh, which asks about an
// unknown host key and saves it. A shared connection would skip that, so it is turned off.
func sshCommand(requested *url.URL) string {
	args := "ssh -o ControlPath=none "
	if port := requested.Port(); port != "" {
		args += "-p " + quoteForShell(port) + " "
	}

	destination := requested.Hostname()
	if requested.User != nil {
		destination = requested.User.Username() + "@" + destination
	}

	return args + quoteForShell(destination) + " true"
}

// algorithms returns the host key algorithms to offer, those of the known keys first. Otherwise a server
// with several keys could present one that is not in the known_hosts files.
func (checker *sshHostKeyChecker) algorithms() []string {
	supported := ssh.SupportedAlgorithms().HostKeys
	algorithms := supported

	if len(checker.config.Algorithms) != 0 {
		supported = append(supported, ssh.InsecureAlgorithms().HostKeys...)
		algorithms = slices.DeleteFunc(slices.Clone(checker.config.Algorithms), func(algorithm string) bool {
			return !slices.Contains(supported, algorithm)
		})
	}

	var (
		haveAuthority bool
		knownTypes    []string
	)

	for _, entry := range slices.Concat(checker.entries, checker.portlessEntries) {
		switch entry.marker {
		case knownHostMarkerCA:
			haveAuthority = true
		case "":
			knownTypes = append(knownTypes, entry.key.Type())
		}
	}

	rank := func(algorithm string) int {
		keyType, isCert := strings.CutSuffix(algorithm, "-cert-v01@openssh.com")
		if keyType == ssh.KeyAlgoRSASHA256 || keyType == ssh.KeyAlgoRSASHA512 {
			keyType = ssh.KeyAlgoRSA
		}

		switch {
		case isCert && haveAuthority:
			return 0
		case slices.Contains(knownTypes, keyType):
			return 1
		default:
			return 2 //nolint:mnd // after the known ones
		}
	}

	slices.SortStableFunc(algorithms, func(a, b string) int { return rank(a) - rank(b) })

	return algorithms
}

// check is an [ssh.HostKeyCallback]. It returns a *hostKeyError for a key that is not trusted.
func (checker *sshHostKeyChecker) check(_ string, _ net.Addr, key ssh.PublicKey) error {
	keyStatus, entry := compareHostKey(checker.entries, checker.hostname, key)

	if keyStatus == hostKeyUnknown || keyStatus == hostKeyChanged {
		portlessStatus, portlessEntry := compareHostKey(checker.portlessEntries, checker.hostname, key)
		if portlessStatus == hostKeyRevoked || portlessStatus == hostKeyKnown && keyStatus == hostKeyUnknown {
			keyStatus, entry = portlessStatus, portlessEntry
		}
	}

	key = withoutCertificate(key)

	//exhaustive:enforce
	switch keyStatus {
	case hostKeyKnown:
		return nil
	case hostKeyRevoked:
		return &hostKeyError{message: fmt.Sprintf(
			"refusing to connect to %s: %s:%d marks its host key as revoked (%s)",
			checker.name, entry.file, entry.line, describeSSHKey(key))}
	case hostKeyChanged:
		return &hostKeyError{message: fmt.Sprintf(
			"refusing to connect to %s: its host key has changed. The server sent %s, and %s:%d has %s. "+
				"Someone could be intercepting the connection, or the server was reinstalled. "+
				"If you know why it changed, delete that line and connect again",
			checker.name, describeSSHKey(key), entry.file, entry.line, describeSSHKey(entry.key))}
	case hostKeyUnknown:
	}

	return checker.handleUnknownKey(key)
}

// withoutCertificate returns the key that a certificate is for, and any other key as it is.
func withoutCertificate(key ssh.PublicKey) ssh.PublicKey {
	if cert, ok := key.(*ssh.Certificate); ok {
		return cert.Key
	}

	return key
}

// handleUnknownKey applies StrictHostKeyChecking to a key that no known_hosts file has.
func (checker *sshHostKeyChecker) handleUnknownKey(key ssh.PublicKey) error {
	name := checker.name
	if checker.config.HashNames {
		name = knownhosts.HashHostname(name)
	}

	line := name + " " + strings.TrimSpace(string(ssh.MarshalAuthorizedKey(key)))

	var file string
	if len(checker.config.UserKnownHosts) != 0 {
		file = checker.config.UserKnownHosts[0]
	}

	message := fmt.Sprintf("%s is not a known host: it sent %s, which is not in your known_hosts files",
		checker.name, describeSSHKey(key))

	switch {
	case checker.config.Strict == hostKeyCheckingRefuse:
		return &hostKeyError{message: message + ", and the ssh config sets StrictHostKeyChecking to yes"}
	case checker.config.Strict == hostKeyCheckingAccept:
		if file == "" || checker.readOnly {
			return nil
		}

		if err := addKnownHost(file, line); err != nil {
			slog.Warn("could not save an accepted host key", "host", checker.name, "file", file, "error", err)
		}

		return nil
	case file == "" || file == os.DevNull:
		return &hostKeyError{message: message +
			", and the ssh config has no UserKnownHostsFile to save it in. Set one, or set StrictHostKeyChecking to no"}
	}

	return &hostKeyError{
		message: message + ". To check the key and save it, run: " + checker.sshCommand,
		unknown: &unknownHostKey{host: checker.name, file: file, line: line},
	}
}

// describeSSHKey returns the type and fingerprint of a key the way ssh prints them.
func describeSSHKey(key ssh.PublicKey) string {
	keyType, _, _ := strings.Cut(strings.TrimPrefix(key.Type(), "ssh-"), "-")

	return strings.ToUpper(keyType) + " key " + ssh.FingerprintSHA256(key)
}

// addKnownHost appends a line to a known_hosts file, creating the file if needed.
func addKnownHost(path, line string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return errors.Wrap(err)
	}

	file, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND|os.O_CREATE, FilePerms)
	if err != nil {
		return errors.Wrap(err)
	}
	defer file.Close()

	// A last line without a newline would swallow the new one.
	if size, err := file.Seek(0, io.SeekEnd); err == nil && size > 0 {
		last := make([]byte, 1)
		if _, err := file.ReadAt(last, size-1); err != nil {
			return errors.Wrap(err)
		}

		if last[0] != '\n' {
			line = "\n" + line
		}
	}

	if _, err := file.WriteString(line + "\n"); err != nil {
		return errors.Wrap(err)
	}

	return nil
}

// hostKeyError says why a server's host key is not trusted.
type hostKeyError struct {
	message string
	unknown *unknownHostKey // set if the user can approve the key
}

func (err *hostKeyError) Error() string {
	return err.message
}

// unknownHostKey is a key that the user can approve by adding line to file.
type unknownHostKey struct {
	host string
	file string
	line string
}

const (
	unknownHostKeyReason    = "SSH_HOST_KEY_UNKNOWN"
	unknownHostKeyFieldHost = "host"
	unknownHostKeyFieldFile = "file"
	unknownHostKeyFieldLine = "line"
)

// GRPCStatus carries the unknown key to the client, which has a terminal to ask on.
func (err *hostKeyError) GRPCStatus() *status.Status {
	result := status.New(codes.FailedPrecondition, err.message)
	if err.unknown == nil {
		return result
	}

	withKey, detailErr := result.WithDetails(&errdetails.ErrorInfo{
		Reason: unknownHostKeyReason,
		Metadata: map[string]string{
			unknownHostKeyFieldHost: err.unknown.host,
			unknownHostKeyFieldFile: err.unknown.file,
			unknownHostKeyFieldLine: err.unknown.line,
		},
	})
	if detailErr != nil {
		return result
	}

	return withKey
}

// unknownHostKeyFromError returns the key that the daemon needs approval for, if that is what err is.
func unknownHostKeyFromError(err error) *unknownHostKey {
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok && info.GetReason() == unknownHostKeyReason {
			metadata := info.GetMetadata()

			return &unknownHostKey{
				host: metadata[unknownHostKeyFieldHost],
				file: metadata[unknownHostKeyFieldFile],
				line: metadata[unknownHostKeyFieldLine],
			}
		}
	}

	return nil
}

// approve asks about the key and, if the answer is yes or its fingerprint, saves it. The fingerprint
// shown is computed from the line that is saved. It returns an error without asking if the line is anything
// but the host, a key type and that key.
func (unknown *unknownHostKey) approve(ask func(question string) (string, error)) error {
	name, encodedKey, _ := strings.Cut(unknown.line, " ")
	encodedKey = encodedKey[strings.LastIndex(encodedKey, " ")+1:]

	key, err := parseSSHPublicKey(encodedKey)
	if err != nil {
		return errors.WrapPrefix(err, "the daemon sent an unusable host key")
	}

	namesHost := name == unknown.host || strings.HasPrefix(name, "|") && knownHostNamesMatch(name, unknown.host)
	if !namesHost || unknown.line != name+" "+strings.TrimSpace(string(ssh.MarshalAuthorizedKey(key))) {
		return errors.New("the daemon sent an unusable host key")
	}

	question := fmt.Sprintf("The authenticity of host '%s' can't be established.\n%s\n"+
		"Are you sure you want to continue connecting (yes/no/[fingerprint])? ", PrintableLine(unknown.host), describeSSHKey(key))

	for {
		answer, err := ask(question)
		if err != nil {
			return err
		}

		switch answer = strings.TrimSpace(answer); {
		case strings.EqualFold(answer, "yes"), answer == ssh.FingerprintSHA256(key):
			return errors.WrapPrefix(addKnownHost(unknown.file, unknown.line), "error saving the host key")
		case strings.EqualFold(answer, "no"):
			return errors.New("host key verification failed")
		}

		question = "Please type 'yes', 'no' or the fingerprint: "
	}
}
