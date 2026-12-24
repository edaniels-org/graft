package graft

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/client"
	"go.viam.com/test"

	"github.com/edaniels/graft/errors"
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

// serveDockerEngine serves a docker engine without images on a new unix socket, and names the socket in
// DOCKER_HOST. The responses, by request, replace or add to those that create and start the container abc123.
// The returned func returns the requests so far.
func serveDockerEngine(t *testing.T, responses map[string]string) func() []string {
	t.Helper()

	all := map[string]string{
		"GET /info":                     "{}",
		"POST /images/create":           `{"status": "Pull complete"}`,
		"POST /containers/create":       `{"Id": "abc123"}`,
		"POST /containers/abc123/start": "",
		"DELETE /containers/abc123":     "",
	}
	maps.Copy(all, responses)

	var (
		requestsMu sync.Mutex
		requests   []string
	)

	server := &http.Server{ReadHeaderTimeout: time.Minute, Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, path, _ := strings.Cut(strings.TrimPrefix(req.URL.Path, "/"), "/")
		request := req.Method + " /" + path

		requestsMu.Lock()

		requests = append(requests, request)

		requestsMu.Unlock()

		response, ok := all[request]
		if !ok {
			http.Error(w, `{"message": "no response for `+request+`"}`, http.StatusNotFound)

			return
		}

		// A response such as "409 name in use" is an error.
		if status, err := strconv.Atoi(strings.SplitN(response, " ", 2)[0]); err == nil {
			http.Error(w, `{"message": "`+response+`"}`, status)

			return
		}

		fmt.Fprint(w, response)
	})}

	t.Cleanup(func() { server.Close() })

	socketPath := filepath.Join(mkShortTempDir(t, "de-"), "docker.sock")
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", socketPath)
	test.That(t, err, test.ShouldBeNil)

	go server.Serve(listener) //nolint:errcheck // ends with Close

	t.Setenv("DOCKER_HOST", "unix://"+socketPath)
	t.Setenv("DOCKER_API_VERSION", "1.51")

	return func() []string {
		requestsMu.Lock()
		defer requestsMu.Unlock()

		return slices.Clone(requests)
	}
}

func startNoDockerEngine(context.Context, *client.Client) error {
	return errors.New("engine not started")
}

func newTestDockerConnector(t *testing.T, engine *dockerEngine, containerID string) RemoteConnector {
	t.Helper()

	connector, err := (&dockerConnectorFactory{engine}).CreateConnector(t.Context(),
		&url.URL{Scheme: dockerSchemeName, Host: containerID, RawQuery: "imageTag=some-image"}, "")
	test.That(t, err, test.ShouldBeNil)

	return connector
}

func TestDockerConnectorDestinationWhileInitializing(t *testing.T) {
	serveDockerEngine(t, nil)

	connector := newTestDockerConnector(t, newDockerEngine(startNoDockerEngine), "")
	initErr := make(chan error)

	go func() {
		_, err := connector.InitializeRemote(t.Context())
		initErr <- err
	}()

	for {
		select {
		case err := <-initErr:
			test.That(t, err, test.ShouldBeNil)
			test.That(t, connector.Destination(), test.ShouldEqual, "docker://abc123?imageTag=some-image")

			return
		default:
			_ = connector.Destination()
		}
	}
}

func TestDockerConnectorStartsEngine(t *testing.T) {
	t.Setenv("DOCKER_HOST", "unix://"+filepath.Join(mkShortTempDir(t, "de-"), "docker.sock"))

	var (
		engine   *dockerEngine
		starts   int
		requests func() []string
	)

	engine = newDockerEngine(func(ctx context.Context, _ *client.Client) error {
		starts++
		if starts == 1 {
			// Another connector does not wait for this start longer than its context allows.
			canceled, cancel := context.WithCancel(ctx)
			cancel()

			_, err := newTestDockerConnector(t, engine, "").InitializeRemote(canceled)
			test.That(t, errors.Is(err, context.Canceled), test.ShouldBeTrue)

			return errors.New("engine did not start")
		}

		return nil
	})

	connector := newTestDockerConnector(t, engine, "")

	// Nothing but InitializeRemote needs or starts the engine.
	_, err := connector.RunOneShotCommand(t.Context(), "true")
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, connector.Close(), test.ShouldBeNil)
	test.That(t, connector.DeinitializeRemote(t.Context()), test.ShouldBeNil)
	test.That(t, starts, test.ShouldEqual, 0)

	_, err = connector.InitializeRemote(t.Context())
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, "engine did not start")

	// The next call tries again, and the engine it reaches is used from then on.
	requests = serveDockerEngine(t, nil)

	for range 2 {
		_, err = newTestDockerConnector(t, engine, "").InitializeRemote(t.Context())
		test.That(t, err, test.ShouldBeNil)
	}

	test.That(t, starts, test.ShouldEqual, 1)
	test.That(t, slices.DeleteFunc(requests(), func(request string) bool { return request != "GET /info" }), test.ShouldHaveLength, 1)
}

func TestDockerConnectorInitializeFailure(t *testing.T) {
	const removal = "DELETE /containers/abc123"

	for name, tc := range map[string]struct {
		containerID string
		responses   map[string]string
		wantErr     string
		wantRemoved bool
	}{
		// The engine answers 200 to a pull that then fails.
		"pull fails": {
			responses: map[string]string{"POST /images/create": `{"errorDetail": {"message": "disk full"}, "error": "disk full"}`},
			wantErr:   "disk full",
		},
		"new container does not start": {
			responses:   map[string]string{"POST /containers/abc123/start": "500 no start"},
			wantErr:     "500 no start",
			wantRemoved: true,
		},
		"name belongs to another container": {
			responses: map[string]string{
				"POST /containers/create":         "409 name in use",
				"GET /containers/some-image/json": `{"Id": "abc123", "Config": {"Labels": {}}}`,
			},
			wantErr: "409 name in use",
		},
		"saved container can not be inspected": {
			containerID: "abc123",
			responses:   map[string]string{"GET /containers/abc123/json": "500 engine busy"},
			wantErr:     "500 engine busy",
		},
		"saved container does not start": {
			containerID: "abc123",
			responses: map[string]string{
				"GET /containers/abc123/json":   `{"Id": "abc123", "State": {"Running": false}}`,
				"POST /containers/abc123/start": "500 no start",
			},
			wantErr: "500 no start",
		},
	} {
		t.Run(name, func(t *testing.T) {
			requests := serveDockerEngine(t, tc.responses)
			daemon := newRemoteDaemon(newTestDockerConnector(t, newDockerEngine(startNoDockerEngine), tc.containerID), slog.LevelInfo)

			err := daemon.Initialize(t.Context(), nil)
			test.That(t, err, test.ShouldNotBeNil)
			test.That(t, err.Error(), test.ShouldContainSubstring, tc.wantErr)
			test.That(t, slices.Contains(requests(), removal), test.ShouldEqual, tc.wantRemoved)
		})
	}
}
