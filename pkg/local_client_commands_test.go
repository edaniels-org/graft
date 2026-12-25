package graft

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.viam.com/test"
	"google.golang.org/grpc"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

type fakeListConnectionsServer struct {
	graftv1.UnimplementedGraftServiceServer

	connections map[string]*graftv1.ConnectionStatus
}

func (s *fakeListConnectionsServer) ListConnections(
	_ context.Context, _ *graftv1.ListConnectionsRequest,
) (*graftv1.ListConnectionsResponse, error) {
	return &graftv1.ListConnectionsResponse{Connections: s.connections}, nil
}

func (s *fakeListConnectionsServer) Status(
	_ context.Context, _ *graftv1.StatusRequest,
) (*graftv1.StatusResponse, error) {
	return &graftv1.StatusResponse{Healthy: true, VersionInfo: BuildVersion(), RecentLogs: []string{`{"level":"INFO","msg":"started"}`}}, nil
}

// The output of a test is not a terminal, like a pipe.
func TestDaemonLogsWithoutColorsInPipe(t *testing.T) {
	client, stdout := newTestLocalClient(t, &fakeListConnectionsServer{})

	test.That(t, client.PrintDaemonStatus(t.Context(), ""), test.ShouldBeNil)
	test.That(t, client.PrintDaemonLogs(t.Context()), test.ShouldBeNil)
	test.That(t, stdout.String(), test.ShouldEndWith, "\n  INFO  started\nINFO  started\n")
	test.That(t, stdout.String(), test.ShouldNotContainSubstring, "\x1b")
}

type nopWriteCloser struct {
	io.Writer
}

func (nopWriteCloser) Close() error { return nil }

func newTestLocalClient(t *testing.T, server graftv1.GraftServiceServer) (*LocalClient, *bytes.Buffer) {
	t.Helper()

	sockPath := testSocketPath(t, "test.sock")

	var lc net.ListenConfig

	lis, err := lc.Listen(t.Context(), "unix", sockPath)
	test.That(t, err, test.ShouldBeNil)

	grpcServer := grpc.NewServer()
	graftv1.RegisterGraftServiceServer(grpcServer, server)

	go grpcServer.Serve(lis) //nolint:errcheck

	t.Cleanup(grpcServer.Stop)

	conn, err := grpc.NewClient(
		"unix://"+sockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	test.That(t, err, test.ShouldBeNil)
	t.Cleanup(func() { conn.Close() })

	var outBuf, errBuf bytes.Buffer

	return &LocalClient{
		GraftServiceClient:    graftv1.NewGraftServiceClient(conn),
		stdin:                 strings.NewReader(""),
		outWriter:             nopWriteCloser{&outBuf},
		errWriter:             nopWriteCloser{&errBuf},
		handleErrorMiddleware: func(err error) error { return err },
	}, &outBuf
}

func TestPrintStatusJSON(t *testing.T) {
	t.Run("empty connections", func(t *testing.T) {
		server := &fakeListConnectionsServer{
			connections: map[string]*graftv1.ConnectionStatus{},
		}
		client, outBuf := newTestLocalClient(t, server)

		err := client.PrintStatusJSON(t.Context())
		test.That(t, err, test.ShouldBeNil)

		var result map[string]any
		test.That(t, json.Unmarshal(outBuf.Bytes(), &result), test.ShouldBeNil)
	})

	t.Run("with connections", func(t *testing.T) {
		server := &fakeListConnectionsServer{
			connections: map[string]*graftv1.ConnectionStatus{
				"dev": {
					State:           graftv1.ConnectionState_CONNECTION_STATE_CONNECTED,
					Current:         true,
					SafeDestination: "user@host",
				},
				"staging": {
					State:           graftv1.ConnectionState_CONNECTION_STATE_INITIALIZING,
					SafeDestination: "user@staging",
				},
			},
		}
		client, outBuf := newTestLocalClient(t, server)

		err := client.PrintStatusJSON(t.Context())
		test.That(t, err, test.ShouldBeNil)

		var result map[string]any
		test.That(t, json.Unmarshal(outBuf.Bytes(), &result), test.ShouldBeNil)

		conns, ok := result["connections"].(map[string]any)
		test.That(t, ok, test.ShouldBeTrue)
		test.That(t, len(conns), test.ShouldEqual, 2)

		dev, ok := conns["dev"].(map[string]any)
		test.That(t, ok, test.ShouldBeTrue)
		test.That(t, dev["current"], test.ShouldBeTrue)
		test.That(t, dev["safe_destination"], test.ShouldEqual, "user@host")
		test.That(t, dev["state"], test.ShouldEqual, "CONNECTION_STATE_CONNECTED")
	})
}

func TestSortConnectionNames(t *testing.T) {
	t.Run("current connection sorts first", func(t *testing.T) {
		connections := map[string]*graftv1.ConnectionStatus{
			"alpha": {},
			"beta":  {Current: true},
			"gamma": {},
		}
		names := []string{"alpha", "beta", "gamma"}

		sortConnectionNames(names, connections)

		test.That(t, names[0], test.ShouldEqual, "beta")
		test.That(t, names[1], test.ShouldEqual, "alpha")
		test.That(t, names[2], test.ShouldEqual, "gamma")
	})

	t.Run("alphabetical when no current", func(t *testing.T) {
		connections := map[string]*graftv1.ConnectionStatus{
			"gamma": {},
			"alpha": {},
			"beta":  {},
		}
		names := []string{"gamma", "alpha", "beta"}

		sortConnectionNames(names, connections)

		test.That(t, names[0], test.ShouldEqual, "alpha")
		test.That(t, names[1], test.ShouldEqual, "beta")
		test.That(t, names[2], test.ShouldEqual, "gamma")
	})

	t.Run("current first then alphabetical", func(t *testing.T) {
		connections := map[string]*graftv1.ConnectionStatus{
			"zulu":  {Current: true},
			"alpha": {},
			"beta":  {},
		}
		names := []string{"zulu", "alpha", "beta"}

		sortConnectionNames(names, connections)

		test.That(t, names[0], test.ShouldEqual, "zulu")
		test.That(t, names[1], test.ShouldEqual, "alpha")
		test.That(t, names[2], test.ShouldEqual, "beta")
	})
}

type fakeListCommandsServer struct {
	graftv1.UnimplementedGraftServiceServer

	commands []*graftv1.CommandInfo
}

func (s *fakeListCommandsServer) ListCommands(
	_ context.Context, _ *graftv1.ListCommandsRequest,
) (*graftv1.ListCommandsResponse, error) {
	return &graftv1.ListCommandsResponse{Commands: s.commands}, nil
}

func TestPrintManagedCommandsReturnsUntypedNil(t *testing.T) {
	client, outBuf := newTestLocalClient(t, &fakeListCommandsServer{
		commands: []*graftv1.CommandInfo{
			{CommandId: "abcd1234", ConnectionName: "dev", Command: "npm run dev", Running: true},
			{CommandId: "ffff0000", ConnectionName: "dev", Command: "make", ExitStatus: 2},
			{CommandId: "ffff0001", ConnectionName: "dev", Command: "cut off", ExitStatus: -1},
		},
	})

	err := client.PrintManagedCommands(t.Context(), "")

	// The == comparison is the regression check for the `graft ps` panic: a
	// typed-nil *errors.Error would pass reflection-based nil assertions but
	// still crash callers that treat it as a real error.
	test.That(t, err == nil, test.ShouldBeTrue)

	out := outBuf.String()
	test.That(t, out, test.ShouldContainSubstring, "abcd1234")
	test.That(t, out, test.ShouldContainSubstring, "detached")
	test.That(t, out, test.ShouldContainSubstring, "exited(2)")
	test.That(t, out, test.ShouldContainSubstring, "exited(unknown)")
}

type fakeSignalCommand struct {
	signals chan string
}

func (f *fakeSignalCommand) Stdin() io.WriteCloser             { return nopWriteCloser{io.Discard} }
func (f *fakeSignalCommand) Stdout() io.Reader                 { return strings.NewReader("") }
func (f *fakeSignalCommand) Stderr() io.Reader                 { return strings.NewReader("") }
func (f *fakeSignalCommand) Wait() (int, error)                { return 0, nil }
func (f *fakeSignalCommand) Release()                          {}
func (f *fakeSignalCommand) NotifyWindowChange(_, _ int) error { return nil }

func (f *fakeSignalCommand) Signal(sig string) error {
	f.signals <- sig

	return nil
}

func (f *fakeSignalCommand) signalCommand(_ context.Context, sig string) error { return f.Signal(sig) }

func TestForwardSignalsToCommand(t *testing.T) {
	cmd := &fakeSignalCommand{signals: make(chan string, 8)}
	sigs := make(chan os.Signal, 8)
	terminated := make(chan int, 1)

	go forwardSignalsToCommand(t.Context(), cmd.signalCommand, sigs, terminated)

	expectForward := func(sig os.Signal, want string) {
		t.Helper()

		sigs <- sig

		select {
		case got := <-cmd.signals:
			test.That(t, got, test.ShouldEqual, want)
		case <-time.After(5 * time.Second):
			t.Fatalf("%v was not forwarded", sig)
		}
	}

	// Every app-facing signal forwards to the command, like a local
	// foreground process, without ending the local wait.
	expectForward(syscall.SIGINT, SignalInterrupt)
	expectForward(syscall.SIGQUIT, SignalQuit)
	expectForward(syscall.SIGUSR1, SignalUser1)
	expectForward(syscall.SIGUSR2, SignalUser2)

	select {
	case <-terminated:
		t.Fatal("forwarded signals must not terminate the handler")
	default:
	}

	// SIGTERM forwards and also releases the handler so the CLI stays killable.
	expectForward(syscall.SIGTERM, SignalTerminate)

	select {
	case code := <-terminated:
		test.That(t, code, test.ShouldEqual, 143)
	case <-time.After(5 * time.Second):
		t.Fatal("SIGTERM did not release the handler")
	}

	close(sigs)
}

func TestForwardSignalsHangupDetachesWithoutForwarding(t *testing.T) {
	// The terminal going away is a detach: forwarding the HUP would kill a
	// kept command and defeat its persistence.
	cmd := &fakeSignalCommand{signals: make(chan string, 8)}
	sigs := make(chan os.Signal, 8)
	terminated := make(chan int, 1)

	go forwardSignalsToCommand(t.Context(), cmd.signalCommand, sigs, terminated)

	sigs <- syscall.SIGHUP

	select {
	case code := <-terminated:
		test.That(t, code, test.ShouldEqual, 129)
	case <-time.After(5 * time.Second):
		t.Fatal("SIGHUP did not release the handler")
	}

	select {
	case sig := <-cmd.signals:
		t.Fatalf("SIGHUP must not be forwarded, but %q was sent", sig)
	default:
	}

	close(sigs)
}

// endlessCommand is a running command that never exits and whose stdout never ends.
type endlessCommand struct {
	fakeSignalCommand

	stdout *io.PipeReader
	exit   chan struct{}
}

func (c *endlessCommand) Stdout() io.Reader { return c.stdout }
func (c *endlessCommand) Wait() (int, error) {
	<-c.exit

	return 0, nil
}

func TestRunCommandGRPCClientHandlerDetachKey(t *testing.T) {
	stdoutReader, stdoutWriter := io.Pipe()
	defer stdoutWriter.Close()

	handler := &RunCommandGRPCClientHandler{
		stdin:  strings.NewReader("ab\x1d"),
		stdout: io.Discard,
		stderr: io.Discard,
		runningCmd: &endlessCommand{
			fakeSignalCommand: fakeSignalCommand{signals: make(chan string, 8)},
			stdout:            stdoutReader,
			exit:              make(chan struct{}),
		},
		detachKey: true,
	}

	handleErr := make(chan error, 1)

	go func() {
		_, err := handler.Handle(t.Context())
		handleErr <- err
	}()

	// The detach key ends the attachment while the command runs and its output stays open.
	select {
	case err := <-handleErr:
		test.That(t, grpcstatus.Code(err), test.ShouldEqual, grpccodes.Aborted)
	case <-time.After(5 * time.Second):
		test.That(t, "Handle still waiting after the detach key", test.ShouldBeEmpty)
	}
}

func TestResolveEnvForwardNames(t *testing.T) {
	environ := []string{
		"FOO_API_KEY=abc123",
		"FOO_APP_KEY=def456",
		"OTHER_VAR=irrelevant",
		"malformed",
	}

	t.Run("no patterns matches nothing", func(t *testing.T) {
		got := resolveEnvForwardNames(nil, environ)
		test.That(t, got, test.ShouldBeEmpty)
	})

	t.Run("exact name matches only that var", func(t *testing.T) {
		got := resolveEnvForwardNames([]string{"FOO_API_KEY"}, environ)
		test.That(t, got, test.ShouldResemble, []string{"FOO_API_KEY=abc123"})
	})

	t.Run("glob pattern matches all names it covers", func(t *testing.T) {
		got := resolveEnvForwardNames([]string{"FOO_*"}, environ)
		test.That(t, got, test.ShouldResemble, []string{"FOO_API_KEY=abc123", "FOO_APP_KEY=def456"})
	})

	t.Run("pattern matching nothing returns empty", func(t *testing.T) {
		got := resolveEnvForwardNames([]string{"NOPE_*"}, environ)
		test.That(t, got, test.ShouldBeEmpty)
	})
}

func TestMergeEnvKeepFirst(t *testing.T) {
	t.Run("base entries win on key conflict", func(t *testing.T) {
		base := []string{"FOO_API_KEY=from-inline"}
		add := []string{"FOO_API_KEY=from-forward", "FOO_APP_KEY=from-forward"}

		got := mergeEnvKeepFirst(base, add)
		test.That(t, got, test.ShouldResemble, []string{"FOO_API_KEY=from-inline", "FOO_APP_KEY=from-forward"})
	})

	t.Run("empty base takes all of add", func(t *testing.T) {
		got := mergeEnvKeepFirst(nil, []string{"FOO_API_KEY=v1"})
		test.That(t, got, test.ShouldResemble, []string{"FOO_API_KEY=v1"})
	})

	t.Run("malformed entries in add are skipped", func(t *testing.T) {
		got := mergeEnvKeepFirst(nil, []string{"malformed"})
		test.That(t, got, test.ShouldBeEmpty)
	})
}

// oldRunServer starts commands without names, as a daemon does that does not know them.
type oldRunServer struct {
	graftv1.UnimplementedGraftServiceServer
}

func (oldRunServer) GetConnectionEnvForward(
	context.Context, *graftv1.GetConnectionEnvForwardRequest,
) (*graftv1.GetConnectionEnvForwardResponse, error) {
	return &graftv1.GetConnectionEnvForwardResponse{}, nil
}

func (oldRunServer) RunCommand(stream graftv1.GraftService_RunCommandServer) error {
	if _, err := stream.Recv(); err != nil {
		return err //nolint:wrapcheck // test fake
	}

	return stream.Send(&graftv1.RunCommandResponse{ //nolint:wrapcheck // test fake
		Data: &graftv1.RunCommandResponse_Started{Started: &graftv1.CommandStarted{CommandId: "abcd1234"}},
	})
}

func TestRunCommandDetachedSaysThatNameIsMissing(t *testing.T) {
	client, stdout := newTestLocalClient(t, oldRunServer{})

	var stderr bytes.Buffer

	client.errWriter = nopWriteCloser{&stderr}

	test.That(t, client.RunCommandDetached(t.Context(), "make", nil, "box", false, "build"), test.ShouldBeNil)
	test.That(t, stdout.String(), test.ShouldEqual, "abcd1234\n")
	test.That(t, stderr.String(), test.ShouldContainSubstring, "runs without the name build")
}

// The daemon can wait for a connection before it starts a command.
func TestInterruptBeforeTheCommandStarted(t *testing.T) {
	for _, detach := range []bool{false, true} {
		server := &slowStartServer{requested: make(chan struct{}), answer: make(chan struct{})}
		client, stdout := newTestLocalClient(t, server)
		ctx, interrupt := context.WithCancel(t.Context())

		go func() {
			<-server.requested
			interrupt()
		}()

		code, err := client.runCommand(ctx, RunCommandOptions{Command: "make", Detach: detach, ConnectionName: "dev"})
		test.That(t, err, test.ShouldBeNil)
		test.That(t, code, test.ShouldEqual, 130)
		test.That(t, stdout.String(), test.ShouldBeEmpty)
		close(server.answer)
	}
}

// A signal that comes while the command starts only ends the context of the CLI.
func TestSignalBeforeTheCommandStarted(t *testing.T) {
	for sig, want := range map[syscall.Signal]string{syscall.SIGINT: SignalInterrupt, syscall.SIGTERM: SignalTerminate} {
		t.Run(want, func(t *testing.T) {
			ctx, stop := signal.NotifyContext(t.Context(), sig)
			defer stop()

			test.That(t, syscall.Kill(os.Getpid(), sig), test.ShouldBeNil)
			<-ctx.Done()

			stream := newFakeRunStream(t.Context(), nil)
			forwarded := make(chan string, 1)
			handler := RunCommandGRPCClientHandler{
				stdin: strings.NewReader(""), stdout: io.Discard, stderr: io.Discard,
				runningCmd: NewRemoteRunningCommand(stream, true),
				signalCommand: func(_ context.Context, name string) error {
					forwarded <- name

					stream.recvCh <- exitResp(7)

					return nil
				},
			}

			_, err := handler.Handle(ctx)
			test.That(t, err, test.ShouldBeNil)
			test.That(t, <-forwarded, test.ShouldEqual, want)
		})
	}
}

// fakeTargetsServer has the connections down, early and echo. A command fails on the first, ends on the second without
// reading its stdin, and prints its stdin on the third.
type fakeTargetsServer struct {
	graftv1.UnimplementedGraftServiceServer
}

func (fakeTargetsServer) ListConnections(
	context.Context, *graftv1.ListConnectionsRequest,
) (*graftv1.ListConnectionsResponse, error) {
	return &graftv1.ListConnectionsResponse{
		Connections: map[string]*graftv1.ConnectionStatus{"down": {}, "early": {}, "echo": {}},
	}, nil
}

func (fakeTargetsServer) RunCommand(stream graftv1.GraftService_RunCommandServer) error {
	req, err := stream.Recv()
	if err != nil {
		return errors.Wrap(err)
	}

	name := req.GetStart().GetConnectionName()
	if name == "down" {
		return errors.Wrap(grpcstatus.Error(grpccodes.Unavailable, "not connected"))
	}

	if err := stream.Send(&graftv1.RunCommandResponse{Data: &graftv1.RunCommandResponse_Started{
		Started: &graftv1.CommandStarted{AcceptsStdinEof: true},
	}}); err != nil {
		return errors.Wrap(err)
	}

	for name == "echo" {
		req, err := stream.Recv()
		if err != nil {
			return errors.Wrap(err)
		}

		if req.GetStdinEof() != nil {
			break
		}

		if err := stream.Send(&graftv1.RunCommandResponse{
			Data: &graftv1.RunCommandResponse_Stdout{Stdout: req.GetStdin()},
		}); err != nil {
			return errors.Wrap(err)
		}
	}

	return errors.Wrap(stream.Send(&graftv1.RunCommandResponse{Data: &graftv1.RunCommandResponse_ExitStatus{}}))
}

func TestRunCommandMultiTargetGoesOnWithoutTheOthers(t *testing.T) {
	client, outBuf := newTestLocalClient(t, fakeTargetsServer{})
	client.stdin = strings.NewReader(strings.Repeat("line\n", 200_000))

	exitCode, err := client.RunCommandMultiTarget(t.Context(), "cat", nil, "*")
	test.That(t, err, test.ShouldBeNil)
	test.That(t, exitCode, test.ShouldEqual, 1)
	test.That(t, outBuf.String() == strings.Repeat("[echo] line\n", 200_000), test.ShouldBeTrue)
}

func TestRunCommandMultiTargetIsLikeRunCommand(t *testing.T) {
	t.Setenv("__INLINE_VARS", "INLINE")
	t.Setenv("INLINE", "value")

	server := &fakeRunCommandServer{startCommands: make(chan *graftv1.StartCommand, 1)}
	client, _ := newTestLocalClient(t, server)
	client.cwd = "/work"

	_, err := client.RunCommandMultiTarget(t.Context(), "true", []string{""}, "*")
	test.That(t, err, test.ShouldBeNil)

	multi := <-server.startCommands

	_, err = client.RunCommand(t.Context(), "true", []string{""}, "conn1")
	test.That(t, err, test.ShouldNotBeNil)

	single := <-server.startCommands
	test.That(t, multi.GetConnectionName(), test.ShouldEqual, single.GetConnectionName())
	test.That(t, multi.GetCwd(), test.ShouldEqual, "/work")
	test.That(t, multi.GetCwd(), test.ShouldEqual, single.GetCwd())
	test.That(t, multi.GetExtraEnv(), test.ShouldResemble, []string{"INLINE=value"})
	test.That(t, multi.GetExtraEnv(), test.ShouldResemble, single.GetExtraEnv())
	test.That(t, multi.GetArguments(), test.ShouldResemble, single.GetArguments())
}

func TestPrefixWriterWritesWholeLines(t *testing.T) {
	var (
		output bytes.Buffer
		mu     sync.Mutex
	)

	one := &prefixWriter{prefix: []byte("[one] "), w: &output, mu: &mu}
	two := &prefixWriter{prefix: []byte("[two] "), w: &output, mu: &mu}

	for _, write := range []struct {
		writer *prefixWriter
		text   string
	}{{one, "a\n\nb"}, {two, "c"}, {one, "b\nend"}, {two, "c\n"}} {
		n, err := write.writer.Write([]byte(write.text))
		test.That(t, err, test.ShouldBeNil)
		test.That(t, n, test.ShouldEqual, len(write.text))
	}

	one.finish()
	two.finish()
	test.That(t, output.String(), test.ShouldEqual, "[one] a\n[one] \n[one] bb\n[two] cc\n[one] end\n")

	// A program that never ends its line can not fill the memory.
	output.Reset()

	_, err := one.Write(bytes.Repeat([]byte("x"), maxHeldLine+1))
	test.That(t, err, test.ShouldBeNil)
	test.That(t, output.Len(), test.ShouldBeGreaterThan, maxHeldLine)
}
