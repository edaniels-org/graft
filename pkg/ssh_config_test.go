package graft

import (
	"context"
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

func (f *fakeSSHConfigResolver) Resolve(_ context.Context, alias, _, _ string) (sshConfigValues, error) {
	values := sshConfigValues{}
	for key, val := range f.values[alias] {
		values[strings.ToLower(key)] = []string{val}
	}

	for key, vals := range f.allValues[alias] {
		values[strings.ToLower(key)] = vals
	}

	return values, nil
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

	resolved, err := resolveSSHConfig(t.Context(), resolver, "myhost", "", "")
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

	resolved, err := resolveSSHConfig(t.Context(), resolver, "somehost", "3333", "explicituser")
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

	resolved, err := resolveSSHConfig(t.Context(), resolver, "myhost", "", "explicituser")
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

	resolved, err := resolveSSHConfig(t.Context(), resolver, "myhost", "3333", "")
	test.That(t, err, test.ShouldBeNil)

	test.That(t, resolved.Port, test.ShouldEqual, "3333")
}

func TestResolveSSHConfigDefaultPort(t *testing.T) {
	resolver := &fakeSSHConfigResolver{
		values:    map[string]map[string]string{},
		allValues: map[string]map[string][]string{},
	}

	resolved, err := resolveSSHConfig(t.Context(), resolver, "somehost", "", "")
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

			resolved, err := resolveSSHConfig(t.Context(), resolver, tc.host, "", tc.user)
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
		resolved, err := resolveSSHConfig(t.Context(), resolver, host, port, user)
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

func TestResolveSSHConfigProxyJump(t *testing.T) {
	for jump, expected := range map[string]string{
		"none":            "",
		"u@jump:2022":     "ssh -o BatchMode=yes -W '[real.host]:2222' -- 'ssh://u@jump:2022'",
		"a,u@b,ssh://c:7": "ssh -o BatchMode=yes -J 'a,u@b' -W '[real.host]:2222' -- 'ssh://c:7'",
	} {
		resolver := &fakeSSHConfigResolver{values: map[string]map[string]string{
			"h": {"Hostname": "real.host", "Port": "2222", "ProxyCommand": "none", "ProxyJump": jump},
		}}

		resolved, err := resolveSSHConfig(t.Context(), resolver, "h", "", "")
		test.That(t, err, test.ShouldBeNil)
		test.That(t, resolved.ProxyCommand, test.ShouldEqual, expected)
	}
}

func TestDefaultSSHConfigResolver(t *testing.T) {
	home := t.TempDir()
	argsPath := filepath.Join(home, "args")

	writeSSH := func(script string) {
		t.Helper()
		test.That(t, os.WriteFile(filepath.Join(home, "ssh"), []byte("#!/bin/sh\n"+script), 0o700), test.ShouldBeNil) //nolint:gosec
	}

	t.Setenv("HOME", home)
	t.Setenv("PATH", home+":/usr/bin:/bin")

	resolver := defaultSSHConfigResolver{}

	writeSSH(`echo "$*" > "$HOME/args"; echo "hostname real.host"; echo "identityfile ~/a b"; echo "identityfile ~/c"`)

	values, err := resolver.Resolve(t.Context(), "h", "2222", "me")
	test.That(t, err, test.ShouldBeNil)
	test.That(t, values, test.ShouldResemble, sshConfigValues{"hostname": {"real.host"}, "identityfile": {"~/a b", "~/c"}})

	args, err := os.ReadFile(argsPath)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(args), test.ShouldEqual, "-G -p 2222 -l me -- h\n")

	// A Match exec could run these in a shell.
	_, err = resolver.Resolve(t.Context(), "h", "2;id", "$(id)")
	test.That(t, err, test.ShouldBeNil)

	args, err = os.ReadFile(argsPath)
	test.That(t, err, test.ShouldBeNil)
	test.That(t, string(args), test.ShouldEqual, "-G -- h\n")

	_, err = resolver.Resolve(t.Context(), "h;id", "", "")
	test.That(t, err, test.ShouldNotBeNil)

	writeSSH(`echo "line 3: Bad configuration option" >&2; exit 255`)

	_, err = resolver.Resolve(t.Context(), "h", "", "")
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, "line 3: Bad configuration option")

	// Without the ssh program, a config must not be ignored.
	t.Setenv("PATH", filepath.Join(home, "empty"))

	_, err = resolver.Resolve(t.Context(), "h", "", "")
	test.That(t, err, test.ShouldBeNil)

	configPath := filepath.Join(home, ".ssh", "config")
	test.That(t, os.Mkdir(filepath.Dir(configPath), 0o700), test.ShouldBeNil)
	test.That(t, os.WriteFile(configPath, nil, 0o600), test.ShouldBeNil)

	_, err = resolver.Resolve(t.Context(), "h", "", "")
	test.That(t, err, test.ShouldNotBeNil)

	// Reading a directory fails for every user, root included.
	test.That(t, os.Remove(configPath), test.ShouldBeNil)
	test.That(t, os.Mkdir(configPath, 0o700), test.ShouldBeNil)

	_, err = resolver.Resolve(t.Context(), "h", "", "")
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, "cannot read "+configPath)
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
		test.That(t, destURL.String(), test.ShouldEqual, "ssh://myalias")
	}
}
