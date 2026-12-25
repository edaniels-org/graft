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
	"testing/synctest"
	"time"

	"github.com/moby/moby/client"
	"go.viam.com/test"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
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

// hangingResponse is the response of an engine that does not answer a request.
const hangingResponse = "hang"

// createdLate is the response of an engine that takes a while to create a container.
const createdLate = `late {"Id": "abc123"}`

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

		// A removal takes long enough to notice who does not wait for it.
		if req.Method == http.MethodDelete {
			<-time.After(50 * time.Millisecond)
		}

		requestsMu.Lock()

		requests = append(requests, request)

		requestsMu.Unlock()

		response, ok := all[request]
		if !ok {
			http.Error(w, `{"message": "no response for `+request+`"}`, http.StatusNotFound)

			return
		}

		if response == hangingResponse {
			<-req.Context().Done()

			return
		}

		response, late := strings.CutPrefix(response, "late ")
		if late {
			<-time.After(200 * time.Millisecond)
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
			test.That(t, connector.SafeDestination(), test.ShouldEqual, "docker://abc123?imageTag=some-image")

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
	test.That(t, connector.DeinitializeRemote(t.Context()), test.ShouldNotBeNil)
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
			wantErr: "is already in use by a container that graft did not make",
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

// newTestContainerServer returns a local server with the saved connection box, if destination is not empty. Its docker
// engine is that of serveDockerEngine.
func newTestContainerServer(t *testing.T, destination string) (*Server, string) {
	t.Helper()

	config := &RootConfig{}
	if destination != "" {
		config.Connections = []ConnectionConfig{{Name: "box", Destination: destination}}
	}

	srv, configPath := newTestLocalServer(t, config)
	srv.connMgr.RegisterConnectorFactory(dockerSchemeName, &dockerConnectorFactory{newDockerEngine(startNoDockerEngine)})

	return srv, configPath
}

func TestContainerWithNameOfConnection(t *testing.T) {
	const (
		saved   = "docker:///?containerName=box&creation=ours&imageTag=some-image"
		wantErr = "'box' is already in use by a container that graft did not make for this connection"
	)

	for name, tc := range map[string]struct {
		saved      string // destination of the connection
		label      string // creation ID on the container
		imageLabel string // creation ID on its image
		wantErr    string
	}{
		"made for this connection":                     {saved: saved, label: "ours"},
		"made for this connection, after a gone one":   {saved: strings.Replace(saved, "///", "//gone", 1), label: "ours"},
		"from an image that was made of the container": {saved: saved, label: "ours", imageLabel: "ours", wantErr: wantErr},
		"made for another connection":                  {saved: saved, label: "theirs", wantErr: wantErr},
		"not made by graft":                            {saved: saved, wantErr: wantErr},
		"connection of an older version":               {saved: "docker://gone?containerName=box&imageTag=some-image", wantErr: wantErr},
	} {
		t.Run(name, func(t *testing.T) {
			requests := serveDockerEngine(t, map[string]string{
				"POST /containers/create": "409 name in use",
				"GET /containers/box/json": fmt.Sprintf(
					`{"Id": "abc123", "Image": "base", "Config": {"Labels": {"graft.creation": %q}}}`, tc.label),
				"GET /images/base/json":       fmt.Sprintf(`{"Config": {"Labels": {"graft.creation": %q}}}`, tc.imageLabel),
				"GET /containers/abc123/json": `{"Id": "abc123", "State": {"Running": false}}`,
			})
			srv, configPath := newTestContainerServer(t, tc.saved)
			conn := srv.registerSavedConnections(t.Context())[0]

			if !strings.Contains(tc.saved, creationIDParam) {
				var config RootConfig
				test.That(t, config.Reload(configPath), test.ShouldBeNil)
				test.That(t, config.Connections[0].Destination, test.ShouldContainSubstring, creationIDParam+"=")
			}

			// A container that is gone is only replaced by the next attempt.
			for range 2 {
				test.That(t, srv.connMgr.Connect(t.Context(), conn.conn, conn.destURL, ""), test.ShouldNotBeNil)
			}

			_, reason := conn.conn.State()
			started := slices.Contains(requests(), "POST /containers/abc123/start")

			if tc.wantErr == "" {
				test.That(t, started, test.ShouldBeTrue)
				test.That(t, conn.conn.lockedDaemon().SafeDestination(), test.ShouldEqual,
					"docker://abc123?containerName=box&imageTag=some-image")
			} else {
				test.That(t, started, test.ShouldBeFalse)
				test.That(t, reason, test.ShouldContainSubstring, tc.wantErr)
			}

			test.That(t, slices.Contains(requests(), "DELETE /containers/abc123"), test.ShouldBeFalse)

			// Disconnecting removes only the container of this connection.
			test.That(t, srv.connMgr.Remove(t.Context(), "box"), test.ShouldBeNil)
			test.That(t, slices.Contains(requests(), "DELETE /containers/abc123"), test.ShouldEqual, tc.wantErr == "")
		})
	}
}

// The image of a container that graft was killed after making can be rebuilt and removed before the next connect.
func TestContainerWithNameOfConnectionWithoutImage(t *testing.T) {
	const wantErr = "the image of the container 'box' is gone, so graft can't tell whether it made that container"

	requests := serveDockerEngine(t, map[string]string{
		"POST /containers/create":  "409 name in use",
		"GET /containers/box/json": `{"Id": "abc123", "Image": "gone", "Config": {"Labels": {"graft.creation": "ours"}}}`,
	})
	srv, _ := newTestContainerServer(t, "docker:///?containerName=box&creation=ours&imageTag=some-image")
	conn := srv.registerSavedConnections(t.Context())[0]

	err := srv.connMgr.Connect(t.Context(), conn.conn, conn.destURL, "")
	test.That(t, err, test.ShouldNotBeNil)
	test.That(t, err.Error(), test.ShouldContainSubstring, wantErr)

	test.That(t, srv.connMgr.Remove(t.Context(), "box"), test.ShouldBeNil)
	test.That(t, slices.Contains(requests(), "POST /containers/abc123/start"), test.ShouldBeFalse)
	test.That(t, slices.Contains(requests(), "DELETE /containers/abc123"), test.ShouldBeFalse)
}

// Whatever graft knows about a container when it is killed has to be saved before the container exists.
func TestUnfinishedContainerConnection(t *testing.T) {
	const (
		create = "POST /containers/create"
		exec   = "POST /containers/abc123/exec"
	)

	byInterrupt := func(_ *testing.T, _ *Server, interrupt, _ func()) { interrupt() }
	byDisconnect := func(t *testing.T, srv *Server, _, _ func()) {
		t.Helper()
		test.That(t, disconnect(t.Context(), srv, "box"), test.ShouldBeNil)
	}
	byStop := func(_ *testing.T, _ *Server, _, stop func()) { stop() }

	for name, tc := range map[string]struct {
		during      string // request to the engine
		response    string
		end         func(t *testing.T, srv *Server, interrupt, stop func())
		wantRemoved bool
		wantSaved   int
	}{
		"interrupt":                   {during: exec, response: hangingResponse, end: byInterrupt, wantRemoved: true},
		"interrupt before it is made": {during: create, response: createdLate, end: byInterrupt, wantRemoved: true},
		"disconnect":                  {during: exec, response: hangingResponse, end: byDisconnect, wantRemoved: true},
		// The next daemon goes on with the container.
		"stop":                   {during: exec, response: hangingResponse, end: byStop, wantRemoved: true, wantSaved: 1},
		"stop before it is made": {during: create, response: hangingResponse, end: byStop, wantSaved: 1},
	} {
		t.Run(name, func(t *testing.T) {
			requests := serveDockerEngine(t, map[string]string{tc.during: tc.response})
			srv, configPath := newTestContainerServer(t, "")
			srv.rootConfig.Connections = []ConnectionConfig{{Name: "another", Destination: "unknown://host"}}
			runCtx, stopWithCause := context.WithCancelCause(t.Context())
			stop := func() { stopWithCause(ErrShuttingDown) }
			ctx, interrupt := context.WithCancel(t.Context())
			connected := make(chan error, 1)

			t.Cleanup(interrupt)
			t.Cleanup(srv.Close)
			t.Cleanup(stop)
			test.That(t, srv.Run(runCtx), test.ShouldBeNil)

			go func() {
				_, err := srv.InitializeContainerConnection(ctx,
					&graftv1.InitializeContainerConnectionRequest{Name: "box", ImageTag: "some-image"})
				connected <- err
			}()

			test.That(t, waitFor(t, func() bool { return slices.Contains(requests(), tc.during) }), test.ShouldBeNil)

			var saved RootConfig
			test.That(t, saved.Reload(configPath), test.ShouldBeNil)
			test.That(t, saved.Connections, test.ShouldHaveLength, 2)

			destURL, err := ParseDestination(saved.Connections[1].Destination)
			test.That(t, err, test.ShouldBeNil)
			test.That(t, destURL.Scheme, test.ShouldEqual, dockerSchemeName)
			test.That(t, destURL.Query().Get(creationIDParam), test.ShouldNotBeEmpty)

			tc.end(t, srv, interrupt, stop)

			select {
			case err := <-connected:
				test.That(t, err, test.ShouldNotBeNil)
			case <-time.After(5 * time.Second):
				test.That(t, "still connecting", test.ShouldBeEmpty)
			}

			test.That(t, slices.Contains(requests(), "DELETE /containers/abc123"), test.ShouldEqual, tc.wantRemoved)
			test.That(t, saved.Reload(configPath), test.ShouldBeNil)
			test.That(t, saved.Connections[0].Destination, test.ShouldEqual, "unknown://host")
			test.That(t, saved.Connections, test.ShouldHaveLength, 1+tc.wantSaved)
		})
	}
}

func TestEngineHasLimitedTimeToAnswerAfterInterrupt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, interrupt := context.WithCancel(t.Context())
		createCtx, cancel := contextToCreateContainer(ctx)

		defer cancel()

		start := time.Now()

		interrupt()
		<-createCtx.Done()
		test.That(t, time.Since(start), test.ShouldEqual, remoteRemovalWait)
	})
}

// Someone whose connect was cut off runs it again, while the new daemon already goes on with the saved connections.
func TestConnectAgainWhileContainerConnectionStarts(t *testing.T) {
	const query = "&creation=ours&imageTag=some-image"

	srv, _ := newTestLocalServer(t, &RootConfig{Connections: []ConnectionConfig{
		{Name: "box", Destination: "docker:///?containerName=box" + query},
		{Name: "other", Destination: "docker:///?containerName=other" + query},
	}})
	srv.connMgr.RegisterConnectorFactory(dockerSchemeName, connectorFactoryFunc(
		func(_ context.Context, destURL *url.URL, _ string) (RemoteConnector, error) {
			destination := "docker://" + destURL.Query().Get("containerName")

			return &mockReconnectConnector{destination: destination, connectOK: true, oneShotOut: "/home/test"}, nil
		}))

	saved := srv.registerSavedConnections(t.Context())
	test.That(t, saved[0].conn.lockedDaemon(), test.ShouldNotEqual, saved[1].conn.lockedDaemon())

	_, err := srv.InitializeContainerConnection(t.Context(),
		&graftv1.InitializeContainerConnectionRequest{Name: "box", ImageTag: "some-image"})
	test.That(t, err, test.ShouldBeNil)

	_, err = srv.InitializeContainerConnection(t.Context(),
		&graftv1.InitializeContainerConnectionRequest{Name: "box", ImageTag: "another-image"})
	test.That(t, errors.Is(err, errConflictingDestinationSameName), test.ShouldBeTrue)

	// A container gets the files of one project only.
	_, err = srv.InitializeContainerConnection(t.Context(),
		&graftv1.InitializeContainerConnectionRequest{Name: "box", ImageTag: "some-image", LocalRoot: "/work/another"})
	test.That(t, errors.Is(err, errConflictingDestinationSameName), test.ShouldBeTrue)
}

// A container can be removed outside graft, also while graft is connected to it.
func TestRemovedContainerIsReplacedOnce(t *testing.T) {
	serveDockerEngine(t, map[string]string{"GET /containers/abc123/json": `{"Id": "abc123", "State": {"Running": true}}`})

	daemon := newRemoteDaemon(newTestDockerConnector(t, newDockerEngine(startNoDockerEngine), "gone"), slog.LevelDebug)
	replaced := 0
	daemon.afterNewHost = func(context.Context) error {
		replaced++

		return nil
	}

	_, err := daemon.initializeRemote(t.Context())
	test.That(t, err, test.ShouldNotBeNil)

	for range 2 {
		_, err = daemon.initializeRemote(t.Context())
		test.That(t, err, test.ShouldBeNil)
		test.That(t, replaced, test.ShouldEqual, 1)
	}

	test.That(t, daemon.Destination(), test.ShouldStartWith, "docker://abc123?")
}
