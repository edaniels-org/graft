package graft

import (
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.viam.com/test"
	"golang.org/x/crypto/ssh"
)

type fakeSSHConfigResolver struct {
	values    map[string]map[string]string
	allValues map[string]map[string][]string
}

func (f *fakeSSHConfigResolver) Get(alias, key string) (string, error) {
	if hostVals, ok := f.values[alias]; ok {
		if val, ok := hostVals[key]; ok {
			return val, nil
		}
	}

	return "", nil
}

func (f *fakeSSHConfigResolver) GetAll(alias, key string) ([]string, error) {
	if hostVals, ok := f.allValues[alias]; ok {
		if vals, ok := hostVals[key]; ok {
			return vals, nil
		}
	}

	return nil, nil
}

func TestResolveSSHConfigWithConfigEntries(t *testing.T) {
	resolver := &fakeSSHConfigResolver{
		values: map[string]map[string]string{
			"myhost": {
				"Hostname":     "actual.host.com",
				"Port":         "2222",
				"User":         "configuser",
				"ProxyCommand": "ssh -W %h:%p jump.host.com",
			},
		},
		allValues: map[string]map[string][]string{
			"myhost": {
				"IdentityFile": {"~/.ssh/id_custom", "/absolute/path/key"},
			},
		},
	}

	resolved, err := resolveSSHConfig(resolver, "myhost", "", "")
	test.That(t, err, test.ShouldBeNil)

	test.That(t, resolved.Hostname, test.ShouldEqual, "actual.host.com")
	test.That(t, resolved.Port, test.ShouldEqual, "2222")
	test.That(t, resolved.User, test.ShouldEqual, "configuser")
	test.That(t, resolved.ProxyCommand, test.ShouldEqual, "ssh -W actual.host.com:2222 jump.host.com")

	homeDir, err := os.UserHomeDir()
	test.That(t, err, test.ShouldBeNil)
	test.That(t, resolved.IdentityFiles[0], test.ShouldEqual, filepath.Join(homeDir, ".ssh/id_custom"))
	test.That(t, resolved.IdentityFiles[1], test.ShouldEqual, "/absolute/path/key")
}

func TestResolveSSHConfigFallbackValues(t *testing.T) {
	resolver := &fakeSSHConfigResolver{
		values:    map[string]map[string]string{},
		allValues: map[string]map[string][]string{},
	}

	resolved, err := resolveSSHConfig(resolver, "somehost", "3333", "explicituser")
	test.That(t, err, test.ShouldBeNil)

	test.That(t, resolved.Hostname, test.ShouldEqual, "somehost")
	test.That(t, resolved.Port, test.ShouldEqual, "3333")
	test.That(t, resolved.User, test.ShouldEqual, "explicituser")
	test.That(t, resolved.ProxyCommand, test.ShouldBeEmpty)
	test.That(t, resolved.IdentityFiles, test.ShouldBeEmpty)
}

func TestResolveSSHConfigExplicitUserOverridesConfig(t *testing.T) {
	resolver := &fakeSSHConfigResolver{
		values: map[string]map[string]string{
			"myhost": {
				"User": "configuser",
			},
		},
		allValues: map[string]map[string][]string{},
	}

	resolved, err := resolveSSHConfig(resolver, "myhost", "", "explicituser")
	test.That(t, err, test.ShouldBeNil)

	test.That(t, resolved.User, test.ShouldEqual, "explicituser")
}

func TestResolveSSHConfigExplicitPortOverridesConfig(t *testing.T) {
	resolver := &fakeSSHConfigResolver{
		values: map[string]map[string]string{
			"myhost": {
				"Port": "2222",
			},
		},
		allValues: map[string]map[string][]string{},
	}

	resolved, err := resolveSSHConfig(resolver, "myhost", "3333", "")
	test.That(t, err, test.ShouldBeNil)

	test.That(t, resolved.Port, test.ShouldEqual, "3333")
}

func TestResolveSSHConfigDefaultPort(t *testing.T) {
	resolver := &fakeSSHConfigResolver{
		values:    map[string]map[string]string{},
		allValues: map[string]map[string][]string{},
	}

	resolved, err := resolveSSHConfig(resolver, "somehost", "", "")
	test.That(t, err, test.ShouldBeNil)

	test.That(t, resolved.Port, test.ShouldEqual, "22")
}

func TestSubstituteProxyTokens(t *testing.T) {
	cmd := "ssh -W %h:%p -l %r gateway.%n"
	result := substituteProxyTokens(cmd, "alias", "real.host", "2222", "myuser")
	test.That(t, result, test.ShouldEqual, "ssh -W real.host:2222 -l myuser gateway.alias")

	// %% should become a literal %
	result = substituteProxyTokens("echo %%h is %h", "alias", "real.host", "22", "user")
	test.That(t, result, test.ShouldEqual, "echo %h is real.host")
}

func TestResolveSSHConfigProxyCommandAllowedValues(t *testing.T) {
	for _, tc := range []struct {
		name, host, user, proxyCommand, expected string
		config                                   map[string]string
	}{
		{
			name: "percent signs", host: "fe80::1%ppp0", user: "a%prod", proxyCommand: "nc %h %p %r",
			expected: "nc fe80::1%ppp0 22 a%prod",
		},
		{name: "names", host: "my_host", user: "eric@corp.com", proxyCommand: "nc %n %r", expected: "nc my_host eric@corp.com"},
		{name: "user with space", host: "h", user: "First Last", proxyCommand: "nc '%r'", expected: "nc 'First Last'"},
		{name: "unused token", host: "h", user: `CORP\eric`, proxyCommand: "nc %h %%r", expected: "nc h %r"},
		{
			name: "hostname from config", host: "a;b", proxyCommand: "nc '%h'", expected: "nc 'prod (east)'",
			config: map[string]string{"Hostname": "prod (east)"},
		},
		{
			name: "user from config in a saved connection", host: "h", user: `CORP\eric`, proxyCommand: "nc '%r'", expected: `nc 'CORP\eric'`,
			config: map[string]string{"User": `CORP\eric`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := map[string]string{"ProxyCommand": tc.proxyCommand}
			maps.Copy(values, tc.config)
			resolver := &fakeSSHConfigResolver{values: map[string]map[string]string{tc.host: values}}

			resolved, err := resolveSSHConfig(resolver, tc.host, "", tc.user)
			test.That(t, err, test.ShouldBeNil)
			test.That(t, resolved.ProxyCommand, test.ShouldEqual, tc.expected)
		})
	}
}

func TestResolveSSHConfigRefusesUnsafeProxyCommandValues(t *testing.T) {
	refused := func(token, name, host, port, user, value string) {
		t.Helper()

		// The provided user wins over the configured one, so it still has to be checked.
		resolver := &fakeSSHConfigResolver{values: map[string]map[string]string{
			host: {"ProxyCommand": "nc " + token, "User": "configuser"},
		}}
		resolved, err := resolveSSHConfig(resolver, host, port, user)
		test.That(t, err, test.ShouldNotBeNil)
		test.That(t, err.Error(), test.ShouldContainSubstring, fmt.Sprintf("%s %q", name, value))
		test.That(t, resolved.ProxyCommand, test.ShouldBeEmpty)
	}

	unsafeValues := []string{"-oProxyCommand=id", "a -oProxyCommand=id"}
	for _, char := range "'`\"$\\;&<>|(){}*?[]\n\x7f" {
		unsafeValues = append(unsafeValues, "a"+string(char)+"b")
	}

	for _, value := range unsafeValues {
		refused("%r", "user", "h", "", value, value)
	}

	for _, value := range append(unsafeValues, "a b", "a,b") {
		refused("%h", "host", value, "", "", value)
		refused("%n", "host", value, "", "", value)
		refused("%p", "port", "h", value, "", value)
	}
}

func TestSSHConnectorRunsNoCommandWithUnsafeHost(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "ran")
	factory := &sshConnectorFactory{
		sshConfigLookup: &fakeSSHConfigResolver{values: map[string]map[string]string{
			"x;id;y": {"ProxyCommand": "touch '" + marker + "' # %h"},
		}},
		staticSigners: []ssh.Signer{nil},
	}

	_, err := factory.newSSHConnector(&url.URL{Host: "x;id;y"}, "").InitializeRemote(t.Context())
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, `host "x;id;y"`)

	_, err = os.Stat(marker)
	test.That(t, os.IsNotExist(err), test.ShouldBeTrue)
}

func TestSSHConnectorReconnectsThroughAlias(t *testing.T) {
	log := filepath.Join(t.TempDir(), "log")
	factory := &sshConnectorFactory{
		sshConfigLookup: &fakeSSHConfigResolver{values: map[string]map[string]string{
			"myalias": {
				"Hostname":     "127.0.0.1",
				"Port":         "1",
				"User":         `CORP\eric`,
				"ProxyCommand": "printf '%%s\\n' '%n %h %p %r' >> '" + log + "'",
			},
		}},
		staticSigners: []ssh.Signer{nil},
	}
	destURL := &url.URL{Scheme: sshSchemeName, Host: "myalias"}
	connector := factory.newSSHConnector(destURL, "")

	for attempt := range 2 {
		// The ProxyCommand ends without an SSH handshake, so each attempt fails after running it.
		_, err := connector.InitializeRemote(t.Context())
		test.That(t, err, test.ShouldNotBeNil)

		ran, err := os.ReadFile(log)
		test.That(t, err, test.ShouldBeNil)
		test.That(t, string(ran), test.ShouldEqual, strings.Repeat("myalias 127.0.0.1 1 CORP\\eric\n", attempt+1))

		test.That(t, connector.Destination(), test.ShouldEqual, "ssh://CORP%5Ceric@127.0.0.1:1")
		test.That(t, daemonKey(destURL, "id"), test.ShouldEqual, `CORP\eric@127.0.0.1:1::id`)
	}
}
