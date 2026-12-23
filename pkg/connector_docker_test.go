package graft

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/moby/moby/client"
	"go.viam.com/test"
)

func TestNewDockerClientHost(t *testing.T) {
	const desktopHost = "unix:///home/someone/.docker/run/docker.sock"

	desktopConfig := `{"currentContext": "desktop-linux"}`

	for name, tc := range map[string]struct {
		config, dockerHost, dockerContext string
		want                              string
	}{
		"no docker config":              {want: client.DefaultDockerHost},
		"default context":               {config: `{"currentContext": "default"}`, want: client.DefaultDockerHost},
		"current context":               {config: desktopConfig, want: desktopHost},
		"DOCKER_CONTEXT":                {config: `{}`, dockerContext: "desktop-linux", want: desktopHost},
		"DOCKER_CONTEXT over current":   {config: desktopConfig, dockerContext: "default", want: client.DefaultDockerHost},
		"DOCKER_HOST over any context":  {config: desktopConfig, dockerHost: "unix:///other.sock", want: "unix:///other.sock"},
		"context without a unix socket": {config: `{"currentContext": "remote"}`, want: client.DefaultDockerHost},
		"missing context":               {config: `{"currentContext": "gone"}`, want: client.DefaultDockerHost},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("DOCKER_CONFIG", dir)
			t.Setenv("DOCKER_HOST", tc.dockerHost)
			t.Setenv("DOCKER_CONTEXT", tc.dockerContext)

			if tc.config != "" {
				test.That(t, os.WriteFile(filepath.Join(dir, "config.json"), []byte(tc.config), 0o600), test.ShouldBeNil)
			}

			for contextName, host := range map[string]string{"desktop-linux": desktopHost, "remote": "ssh://someone@host"} {
				id := sha256.Sum256([]byte(contextName))
				metaDir := filepath.Join(dir, "contexts", "meta", hex.EncodeToString(id[:]))
				test.That(t, os.MkdirAll(metaDir, 0o700), test.ShouldBeNil)
				test.That(t, os.WriteFile(filepath.Join(metaDir, "meta.json"),
					[]byte(`{"Name": "`+contextName+`", "Endpoints": {"docker": {"Host": "`+host+`"}}}`), 0o600), test.ShouldBeNil)
			}

			dockerClient, err := newDockerClient()
			test.That(t, err, test.ShouldBeNil)
			test.That(t, dockerClient.DaemonHost(), test.ShouldEqual, tc.want)
		})
	}
}
