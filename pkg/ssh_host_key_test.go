package graft

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.viam.com/test"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"

	"github.com/edaniels/graft/errors"
)

// hostKeyServer is an SSH server with an ECDSA host key, an Ed25519 one and a certificate for the latter.
type hostKeyServer struct {
	conn      *sshConnector
	name      string // as in known_hosts, with the port
	ecdsa     ssh.Signer
	ed25519   ssh.Signer
	authority ssh.Signer
}

func newHostKeyServer(t *testing.T, changeCert func(*ssh.Certificate)) *hostKeyServer {
	t.Helper()
	t.Setenv("SSH_AUTH_SOCK", "")

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	test.That(t, err, test.ShouldBeNil)

	ecdsaSigner, err := ssh.NewSignerFromKey(key)
	test.That(t, err, test.ShouldBeNil)

	server := &hostKeyServer{ecdsa: ecdsaSigner, ed25519: newTestSSHKey(t), authority: newTestSSHKey(t)}
	config := &ssh.ServerConfig{NoClientAuth: true}
	config.AddHostKey(server.ecdsa)
	config.AddHostKey(server.ed25519)

	if changeCert != nil {
		cert := &ssh.Certificate{
			Key:             server.ed25519.PublicKey(),
			CertType:        ssh.HostCert,
			ValidPrincipals: []string{"127.0.0.*"},
			ValidBefore:     ssh.CertTimeInfinity,
		}
		changeCert(cert)
		test.That(t, cert.SignCert(rand.Reader, server.authority), test.ShouldBeNil)

		certSigner, err := ssh.NewCertSigner(cert, server.ed25519)
		test.That(t, err, test.ShouldBeNil)
		config.AddHostKey(certSigner)
	}

	addr := serveConns(t, "tcp", "127.0.0.1:0", func(conn net.Conn) {
		//nolint:errcheck // the client side reports the outcome
		ssh.NewServerConn(conn, config)
	})
	server.conn = sshConnectorTo(t, addr)
	server.name = knownhosts.Normalize(addr.String())

	return server
}

// sshConfig returns the ssh config of an alias for the server.
func (server *hostKeyServer) sshConfig(t *testing.T) map[string]string {
	t.Helper()

	host, port, err := net.SplitHostPort(server.conn.requestedURL.Host)
	test.That(t, err, test.ShouldBeNil)

	return map[string]string{"Hostname": host, "Port": port}
}

// connect tries to connect with the given ssh config.
func (server *hostKeyServer) connect(t *testing.T, config map[string]string) error {
	t.Helper()

	server.conn.scheme.sshConfigLookup = &fakeSSHConfigResolver{values: map[string]map[string]string{"127.0.0.1": config}}

	return initializeWithin(t.Context(), t, server.conn)
}

func knownHostLine(name string, key ssh.PublicKey) string {
	return name + " " + string(ssh.MarshalAuthorizedKey(key))
}

func TestSSHHostKeyVerification(t *testing.T) {
	for _, tc := range []struct {
		name       string
		knownHosts func(server *hostKeyServer) string
		config     map[string]string
		changeCert func(cert *ssh.Certificate) // set if the server has a certificate
		refused    string                      // part of the error, or empty if the server is trusted
	}{
		{
			name:       "known by either key",
			knownHosts: func(s *hostKeyServer) string { return knownHostLine(s.name, s.ecdsa.PublicKey()) },
		},
		{
			name: "hashed name",
			knownHosts: func(s *hostKeyServer) string {
				return knownHostLine(knownhosts.HashHostname(s.name), s.ed25519.PublicKey())
			},
		},
		{
			name:       "known without the port",
			knownHosts: func(s *hostKeyServer) string { return knownHostLine("other,127.0.0.1", s.ed25519.PublicKey()) },
		},
		{
			name:       "pattern",
			knownHosts: func(s *hostKeyServer) string { return knownHostLine("[127.0.?.1]:*", s.ed25519.PublicKey()) },
		},
		{
			name:       "negated pattern",
			knownHosts: func(s *hostKeyServer) string { return knownHostLine("*,!"+s.name+",!127.*", s.ed25519.PublicKey()) },
			refused:    "not a known host",
		},
		{
			name:       "pattern that matches only part of the name",
			knownHosts: func(s *hostKeyServer) string { return knownHostLine("?0.0.1", s.ed25519.PublicKey()) },
			refused:    "not a known host",
		},
		{
			name:       "unknown marker",
			knownHosts: func(s *hostKeyServer) string { return "@other " + knownHostLine(s.name, s.ecdsa.PublicKey()) },
			refused:    "not a known host",
		},
		{
			name:       "alias",
			knownHosts: func(s *hostKeyServer) string { return knownHostLine("my-alias", s.ed25519.PublicKey()) },
			config:     map[string]string{"HostKeyAlias": "my-alias"},
		},
		{
			name:       "alias replaces the name",
			knownHosts: func(s *hostKeyServer) string { return knownHostLine(s.name, s.ed25519.PublicKey()) },
			config:     map[string]string{"HostKeyAlias": "my-alias"},
			refused:    "my-alias is not a known host",
		},
		{
			name: "changed after unparsable lines",
			knownHosts: func(s *hostKeyServer) string {
				return "# comment\n" + s.name + " ssh-ed25519 broken\n" + knownHostLine(s.name, s.authority.PublicKey())
			},
			config:  map[string]string{"StrictHostKeyChecking": "false"},
			refused: "known_hosts:3 has",
		},
		{
			name:       "known by a key of another type",
			knownHosts: func(s *hostKeyServer) string { return knownHostLine(s.name, s.authority.PublicKey()) },
			config:     map[string]string{"StrictHostKeyChecking": "accept-new", "HostKeyAlgorithms": "ecdsa-sha2-nistp256"},
			refused:    "its host key has changed",
		},
		{
			name:       "commented out",
			knownHosts: func(s *hostKeyServer) string { return "#old," + knownHostLine(s.name, s.ed25519.PublicKey()) },
			refused:    "not a known host",
		},
		{
			name: "a second key of the same type",
			knownHosts: func(s *hostKeyServer) string {
				return knownHostLine(s.name, s.authority.PublicKey()) + knownHostLine(s.name, s.ed25519.PublicKey())
			},
		},
		{
			name: "revoked",
			knownHosts: func(s *hostKeyServer) string {
				return knownHostLine(s.name, s.ed25519.PublicKey()) + "@revoked " + knownHostLine("*", s.ed25519.PublicKey())
			},
			refused: "known_hosts:2 marks its host key as revoked",
		},
		{
			name: "revoked without the port",
			knownHosts: func(s *hostKeyServer) string {
				line := knownHostLine("127.0.0.1", s.ed25519.PublicKey())

				return line + "@revoked " + line
			},
			refused: "known_hosts:2 marks its host key as revoked",
		},
		{
			name:       "certificate",
			knownHosts: func(s *hostKeyServer) string { return "@cert-authority " + knownHostLine("*", s.authority.PublicKey()) },
			changeCert: func(*ssh.Certificate) {},
		},
		{
			name:       "certificate that the config prefers less than a plain key",
			knownHosts: func(s *hostKeyServer) string { return "@cert-authority " + knownHostLine("*", s.authority.PublicKey()) },
			config:     map[string]string{"HostKeyAlgorithms": "ssh-ed25519,ssh-ed25519-cert-v01@openssh.com"},
			changeCert: func(*ssh.Certificate) {},
		},
		{
			name: "certificate from an authority for another host",
			knownHosts: func(s *hostKeyServer) string {
				return "@cert-authority " + knownHostLine("other", s.authority.PublicKey())
			},
			changeCert: func(*ssh.Certificate) {},
			refused:    "not a known host",
		},
		{
			name: "certificate from a revoked authority",
			knownHosts: func(s *hostKeyServer) string {
				line := knownHostLine("*", s.authority.PublicKey())

				return "@cert-authority " + line + "@revoked " + line
			},
			changeCert: func(*ssh.Certificate) {},
			refused:    "revoked",
		},
		{
			name:       "certificate for another name",
			knownHosts: func(s *hostKeyServer) string { return "@cert-authority " + knownHostLine("*", s.authority.PublicKey()) },
			changeCert: func(cert *ssh.Certificate) { cert.ValidPrincipals = []string{"other"} },
			refused:    "not a known host",
		},
		{
			name:       "expired certificate",
			knownHosts: func(s *hostKeyServer) string { return "@cert-authority " + knownHostLine("*", s.authority.PublicKey()) },
			changeCert: func(cert *ssh.Certificate) { cert.ValidBefore = uint64(time.Now().Add(-time.Hour).Unix()) }, //nolint:gosec
			refused:    "not a known host",
		},
		{
			name:       "user certificate",
			knownHosts: func(s *hostKeyServer) string { return "@cert-authority " + knownHostLine("*", s.authority.PublicKey()) },
			changeCert: func(cert *ssh.Certificate) { cert.CertType = ssh.UserCert },
			refused:    "not a known host",
		},
		{
			name:       "certificate from another authority",
			knownHosts: func(s *hostKeyServer) string { return "@cert-authority " + knownHostLine("*", s.ecdsa.PublicKey()) },
			changeCert: func(*ssh.Certificate) {},
			refused:    "not a known host",
		},
		{
			name:       "certificate on a key known by itself",
			knownHosts: func(s *hostKeyServer) string { return knownHostLine(s.name, s.ed25519.PublicKey()) },
			changeCert: func(*ssh.Certificate) {},
		},
		{
			name:       "authority key used as the host key",
			knownHosts: func(s *hostKeyServer) string { return "@cert-authority " + knownHostLine("*", s.ed25519.PublicKey()) },
			refused:    "not a known host",
		},
		{
			name:       "unknown with strict checking",
			knownHosts: func(*hostKeyServer) string { return "" },
			config:     map[string]string{"StrictHostKeyChecking": "true"},
			refused:    "StrictHostKeyChecking to yes",
		},
		{
			name:       "no file to save the key in",
			knownHosts: func(*hostKeyServer) string { return "" },
			config:     map[string]string{"UserKnownHostsFile": "/dev/null"},
			refused:    "no UserKnownHostsFile to save it in",
		},
		{
			name:       "checking turned off",
			knownHosts: func(*hostKeyServer) string { return "" },
			config:     map[string]string{"UserKnownHostsFile": "/dev/null", "StrictHostKeyChecking": "false"},
		},
		{
			name:       "revocation list",
			knownHosts: func(s *hostKeyServer) string { return knownHostLine(s.name, s.ed25519.PublicKey()) },
			config:     map[string]string{"RevokedHostKeys": "/etc/ssh/revoked"},
			refused:    "RevokedHostKeys",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newHostKeyServer(t, tc.changeCert)
			writeKnownHosts(t, tc.knownHosts(server))

			err := server.connect(t, tc.config)
			if tc.refused == "" {
				test.That(t, err, test.ShouldBeNil)

				return
			}

			test.That(t, err, test.ShouldNotBeNil)
			test.That(t, err.Error(), test.ShouldContainSubstring, tc.refused)
		})
	}
}

func TestSSHHostKeyFiles(t *testing.T) {
	server := newHostKeyServer(t, nil)
	dir := t.TempDir()
	userFile := filepath.Join(dir, "with space", "known_hosts")
	globalFile := filepath.Join(dir, "global")
	config := map[string]string{
		"UserKnownHostsFile":   userFile + " " + filepath.Join(dir, "second"),
		"GlobalKnownHostsFile": globalFile,
	}

	test.That(t, os.WriteFile(globalFile, []byte(knownHostLine(server.name, server.ed25519.PublicKey())), 0o600), test.ShouldBeNil)
	test.That(t, server.connect(t, config), test.ShouldBeNil)

	// Reading a directory fails for every user, root included.
	test.That(t, os.MkdirAll(userFile, 0o700), test.ShouldBeNil)

	config["StrictHostKeyChecking"] = "false"
	err := server.connect(t, config)
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, "cannot read "+userFile)
}

func TestSSHHostKeyAcceptNew(t *testing.T) {
	server := newHostKeyServer(t, nil)
	config := map[string]string{"StrictHostKeyChecking": "accept-new", "HashKnownHosts": "yes"}
	path := writeKnownHosts(t, "")

	server.conn.scheme.readOnlyKnownHosts = true
	test.That(t, server.connect(t, config), test.ShouldBeNil)

	saved, err := os.ReadFile(path)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(saved), test.ShouldBeEmpty)

	server.conn.scheme.readOnlyKnownHosts = false
	test.That(t, server.connect(t, config), test.ShouldBeNil)

	saved, err = os.ReadFile(path)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(saved), test.ShouldStartWith, "|1|")
	test.That(t, server.connect(t, map[string]string{"StrictHostKeyChecking": "yes"}), test.ShouldBeNil)
}

func TestSSHUnknownHostKeyApproval(t *testing.T) {
	server := newHostKeyServer(t, nil)
	config := map[string]string{"HostKeyAlgorithms": "ssh-ed25519,ecdsa-sha2-nistp256"}
	fingerprint := ssh.FingerprintSHA256(server.ed25519.PublicKey())
	path := writeKnownHosts(t, "other ssh-ed25519 AAAA")

	err := server.connect(t, config)
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, "ED25519 key "+fingerprint)

	_, port, splitErr := net.SplitHostPort(server.conn.requestedURL.Host)
	test.That(t, splitErr, test.ShouldBeNil)
	test.That(t, err.Error(), test.ShouldEndWith,
		"run: ssh -o ControlPath=none -p '"+port+"' 'someone@127.0.0.1' true")

	// The key survives the wrapping on its way out of the daemon.
	unknown := unknownHostKeyFromError(errors.WrapPrefix(err, "error initializing connection"))
	test.That(t, unknown, test.ShouldNotBeNil)

	answer := func(answers ...string) func(string) (string, error) {
		return func(question string) (string, error) {
			if len(answers) == 2 {
				test.That(t, question, test.ShouldContainSubstring, server.name)
				test.That(t, question, test.ShouldContainSubstring, fingerprint)
			}

			next := answers[0]
			answers = answers[1:]

			return next + "\n", nil
		}
	}

	// Only a line for this host and key can be saved, whatever the daemon sends.
	_, key, _ := strings.Cut(unknown.line, " ")
	for _, line := range []string{"* " + key, "@cert-authority " + unknown.line, unknown.line + "\nx", "run this # " + key, key} {
		forged := &unknownHostKey{host: unknown.host, file: unknown.file, line: line}
		test.That(t, forged.approve(answer("yes")), test.ShouldNotBeNil)
	}

	test.That(t, unknown.approve(answer("", "no")), test.ShouldNotBeNil)
	test.That(t, server.connect(t, config), test.ShouldNotBeNil)

	test.That(t, unknown.approve(answer("SHA256:other", fingerprint)), test.ShouldBeNil)
	test.That(t, server.connect(t, config), test.ShouldBeNil)

	kind, id := server.conn.HostID()
	test.That(t, kind, test.ShouldEqual, "ssh-ed25519")
	test.That(t, id, test.ShouldEqual, fingerprint)

	saved, err := os.ReadFile(path)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, strings.Split(string(saved), "\n")[0], test.ShouldEqual, "other ssh-ed25519 AAAA")
}
