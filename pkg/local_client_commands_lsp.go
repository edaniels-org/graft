package graft

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/exp/jsonrpc2"

	"github.com/edaniels/graft/errors"
	graftv1 "github.com/edaniels/graft/gen/proto/graft/v1"
)

// lspShutdownGrace is how long a language server gets to exit by itself once its stdin is closed.
const lspShutdownGrace = 5 * time.Second

// URI scheme, method, and capability names for serving remote-only file content.
// Files outside every path remapping (e.g. cargo registry or toolchain sources)
// that do not exist locally are exposed as graft://<connection>/<path> URIs whose
// content is served over the connection via the LSP 3.18
// workspace/textDocumentContent request instead of the local filesystem.
const (
	graftURIScheme                = "graft"
	fileURIScheme                 = "file"
	methodInitialize              = "initialize"
	methodTextDocumentContent     = "workspace/textDocumentContent"
	capTextDocumentContentFlat    = "textDocumentContentProvider"
	capTextDocumentContentNested  = "textDocumentContent"
	capTextDocumentContentSchemes = "schemes"
)

// ServeLSP serves a stdio LSP server forwarding responses from the session's connection.
// If the executable is not available on the remote (or there is no connection), it falls back
// to executing the local binary directly.
func (client *LocalClient) ServeLSP(ctx context.Context, executable string, arguments []string) error {
	client.logger.InfoContext(ctx, "serving LSP", "executable", executable)

	selectResp, err := client.selectConnection(ctx)
	if err != nil {
		client.logger.DebugContext(ctx, "error selecting connection for LSP", "cwd", client.cwd, "error", err)
		fmt.Fprintln(os.Stderr, "failed to select connection; running locally")

		return ExecLocalLSP(executable, arguments)
	}

	availResp, err := client.GetConnectionAvailableCommands(ctx,
		&graftv1.GetConnectionAvailableCommandsRequest{
			Pid:            client.ppid,
			Cwd:            client.cwd,
			ConnectionName: selectResp.GetConnectionName(),
		})
	if err != nil || !slices.ContainsFunc(availResp.GetCommands(), func(cmd string) bool {
		return filepath.Base(cmd) == executable
	}) {
		client.logger.DebugContext(ctx, "language server not available on connection",
			"executable", executable, "connection", selectResp.GetConnectionName(),
			"available_commands", len(availResp.GetCommands()), "error", err)
		fmt.Fprintln(os.Stderr, "failed to find remote lsp; running locally")

		return ExecLocalLSP(executable, arguments)
	}

	fmt.Fprintln(os.Stderr, "will run remote lsp")

	serverCommand := lspServerCommand(selectResp.GetConnectionName(), executable, arguments)

	var lspArgs lspRewriterArgs

	lspArgs.ConnectionName = selectResp.GetConnectionName()
	lspArgs.ClientSupportsContent = new(atomic.Bool)
	lspArgs.Remappings = selectResp.GetPathRemappings()

	if !connectionNameIsURIHostSafe(lspArgs.ConnectionName) {
		// Without a URI-host-safe name we cannot mint graft URIs that round
		// trip; path remapping still works, remote-only files just pass through.
		fmt.Fprintf(os.Stderr,
			"connection name %q cannot be used in URIs; remote-only files will not be served\n",
			lspArgs.ConnectionName)

		lspArgs.ConnectionName = ""
	}

	proxy := &lspProxy{
		args:     lspArgs,
		logger:   client.logger,
		toClient: jsonrpc2.HeaderFramer().Writer(client.outWriter),
		readFile: func(ctx context.Context, path string) (string, error) {
			return readRemoteFile(ctx, lspArgs.ConnectionName, path)
		},
	}

	if err := proxy.serve(ctx, serverCommand, os.Stdin, lspShutdownGrace); err != nil {
		return client.handleError(err)
	}

	return nil
}

// lspServerCommand returns the graft run invocation that starts a language server with exactly the given arguments.
//
// The connection is named because graft run would otherwise select one for
// its own parent, this process, which has none of the session's pins.
func lspServerCommand(connectionName, executable string, arguments []string) []string {
	return append([]string{os.Args[0], "run", "--to", connectionName, executable}, quoteArgumentsForRemoteShell(arguments)...)
}

// lspProxy relays messages between an LSP client and a language server.
//
// Each direction is a loop that reads one message, rewrites its paths, and
// writes it to the other side. Messages keep their order and their request IDs,
// so nothing is tracked about the requests in flight.
//
// LSP relies on both. A partial result must arrive before the final response, an
// edit before the response that depends on it, and a $/cancelRequest must name a
// request that its receiver knows. That is why neither side is a
// [jsonrpc2.Connection], which assigns its own IDs to calls and delivers
// responses ahead of queued requests.
type lspProxy struct {
	args     lspRewriterArgs
	logger   *slog.Logger
	readFile func(ctx context.Context, path string) (string, error)

	// toServer is only written to by the client's relay loop.
	toServer jsonrpc2.Writer

	// clientMu keeps frames from the server and from served file content whole.
	clientMu sync.Mutex
	toClient jsonrpc2.Writer

	// initializeID identifies the response that carries the server's capabilities.
	initializeID atomic.Pointer[jsonrpc2.ID]
}

// serve starts the language server and relays messages until it exits. When the
// client's stream ends the server's stdin is closed, and a server that is still
// running after shutdownGrace is terminated.
//
// An error is returned if the server fails while the client is still connected.
func (p *lspProxy) serve(ctx context.Context, command []string, fromClient io.Reader, shutdownGrace time.Duration) error {
	serverCtx, terminate := context.WithCancel(ctx)
	defer terminate()

	//nolint:gosec // input is trusted
	serverCmd := exec.CommandContext(serverCtx, command[0], command[1:]...)
	serverCmd.Stderr = os.Stderr
	// graft run forwards SIGTERM to the remote command.
	serverCmd.Cancel = func() error { return serverCmd.Process.Signal(syscall.SIGTERM) }
	serverCmd.WaitDelay = shutdownGrace

	serverIn, err := serverCmd.StdinPipe()
	if err != nil {
		return errors.Wrap(err)
	}

	serverOut, err := serverCmd.StdoutPipe()
	if err != nil {
		return errors.Wrap(err)
	}

	if err := serverCmd.Start(); err != nil {
		return errors.Wrap(err)
	}

	p.toServer = jsonrpc2.HeaderFramer().Writer(serverIn)

	stopServer := sync.OnceFunc(func() {
		errors.Unchecked(serverIn.Close())
		time.AfterFunc(shutdownGrace, terminate)
	})

	var clientGone atomic.Bool

	go func() {
		relayErr := relayLSPMessages(serverCtx, fromClient, p.handleClientMessage)
		p.logger.DebugContext(ctx, "LSP client stream ended", "error", relayErr)
		// An error can also mean that the server is the one that is gone.
		clientGone.Store(relayErr == nil)
		stopServer()
	}()

	// Wait closes stdout, so everything the server wrote is relayed first.
	relayErr := relayLSPMessages(serverCtx, serverOut, p.handleServerMessage)
	p.logger.DebugContext(ctx, "language server stream ended", "error", relayErr)
	stopServer()

	waitErr := serverCmd.Wait()
	p.logger.DebugContext(ctx, "language server exited", "error", waitErr)

	if clientGone.Load() || ctx.Err() != nil {
		return nil
	}

	if relayErr != nil {
		return relayErr
	}

	return errors.Wrap(waitErr)
}

// relayLSPMessages passes each message read from a stream to handle. It returns
// nil at the end of the stream.
func relayLSPMessages(
	ctx context.Context,
	from io.Reader,
	handle func(ctx context.Context, msg jsonrpc2.Message) error,
) error {
	reader := jsonrpc2.HeaderFramer().Reader(from)

	for {
		msg, _, err := reader.Read(ctx)
		if errors.Is(err, io.EOF) {
			return nil
		}

		if err != nil {
			return errors.Wrap(err)
		}

		if err := handle(ctx, msg); err != nil {
			return err
		}
	}
}

func (p *lspProxy) handleClientMessage(ctx context.Context, msg jsonrpc2.Message) error {
	switch v := msg.(type) {
	case *jsonrpc2.Request:
		params, err := decodeLSPValue(v.Params)
		if err != nil {
			return err
		}

		if p.answerForServer(ctx, v, params) {
			return nil
		}

		if v.Method == methodInitialize {
			p.noteInitialize(v.ID, params)
		}

		if v.Params, err = encodeLSPValue(rewriteForRemote(params, p.args)); err != nil {
			return err
		}
	case *jsonrpc2.Response:
		result, err := decodeLSPValue(v.Result)
		if err != nil {
			return err
		}

		if v.Result, err = encodeLSPValue(rewriteForRemote(result, p.args)); err != nil {
			return err
		}
	}

	_, err := p.toServer.Write(ctx, msg)

	return errors.Wrap(err)
}

func (p *lspProxy) handleServerMessage(ctx context.Context, msg jsonrpc2.Message) error {
	switch v := msg.(type) {
	case *jsonrpc2.Request:
		params, err := decodeLSPValue(v.Params)
		if err != nil {
			return err
		}

		if v.Params, err = encodeLSPValue(rewriteForLocal(params, p.args)); err != nil {
			return err
		}
	case *jsonrpc2.Response:
		result, err := decodeLSPValue(v.Result)
		if err != nil {
			return err
		}

		if id := p.initializeID.Load(); id != nil && *id == v.ID && p.args.canServeContent() {
			injectTextDocumentContentCapability(result)
		}

		if v.Result, err = encodeLSPValue(rewriteForLocal(result, p.args)); err != nil {
			return err
		}
	}

	return p.writeToClient(ctx, msg)
}

func (p *lspProxy) writeToClient(ctx context.Context, msg jsonrpc2.Message) error {
	p.clientMu.Lock()
	defer p.clientMu.Unlock()

	_, err := p.toClient.Write(ctx, msg)

	return errors.Wrap(err)
}

// answerForServer handles the client messages about graft documents that the
// language server must not see, and reports whether this was one. Edits to these
// read-only documents are dropped, and requests for their content are served
// from the remote. Content requests for other schemes are left to the server,
// which may support them natively.
func (p *lspProxy) answerForServer(ctx context.Context, req *jsonrpc2.Request, params any) bool {
	isEdit := isGraftDocumentEdit(req.Method, params)
	if !isEdit && (req.Method != methodTextDocumentContent || paramsURIScheme(params) != graftURIScheme) {
		return false
	}

	if !req.IsCall() {
		return true
	}

	// Answer off the relay loop so a slow transfer does not stall unrelated
	// client traffic behind it.
	go func() {
		var (
			result    any = json.RawMessage("null")
			answerErr error
		)

		if !isEdit {
			result, answerErr = handleTextDocumentContent(params, p.args, func(path string) (string, error) {
				return p.readFile(ctx, path)
			})
		}

		resp, err := jsonrpc2.NewResponse(req.ID, result, answerErr)
		if err == nil {
			err = p.writeToClient(ctx, resp)
		}

		p.logger.DebugContext(ctx, "answered LSP request for graft document",
			"method", req.Method, "answer_error", answerErr, "error", err)
	}()

	return true
}

// noteInitialize records what later messages need from the client's initialize
// request. It also clears processId, which servers poll to exit along with their
// client, because the client's process does not exist on the remote.
func (p *lspProxy) noteInitialize(id jsonrpc2.ID, params any) {
	p.initializeID.Store(&id)

	if clientDeclaresTextDocumentContent(params) {
		p.args.ClientSupportsContent.Store(true)
	}

	if paramsMap, ok := params.(map[string]any); ok {
		paramsMap["processId"] = nil
	}
}

// decodeLSPValue decodes the params or result of a message. An absent value,
// such as the params of a shutdown request, decodes to a nil [json.RawMessage]
// so that [encodeLSPValue] leaves it absent rather than null. Numbers keep their
// exact text.
func decodeLSPValue(raw json.RawMessage) (any, error) {
	if len(raw) == 0 {
		return raw, nil
	}

	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()

	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, errors.Wrap(err)
	}

	return value, nil
}

func encodeLSPValue(value any) (json.RawMessage, error) {
	if raw, ok := value.(json.RawMessage); ok {
		return raw, nil
	}

	encoded, err := json.Marshal(value)

	return encoded, errors.Wrap(err)
}

// rewriteForRemote rewrites the local paths in a decoded client message to the
// remote's, in place where possible, and returns the result.
func rewriteForRemote(value any, args lspRewriterArgs) any {
	return lspRewriter{uri: args.remoteURI, path: args.remotePath}.rewrite("", value)
}

// rewriteForLocal is the reverse of [rewriteForRemote], for server messages.
func rewriteForLocal(value any, args lspRewriterArgs) any {
	return lspRewriter{uri: args.localURI, path: args.localPath}.rewrite("", value)
}

// lspRewriter rewrites the paths found in a decoded message in one direction.
type lspRewriter struct {
	uri  func(uri string) string
	path func(path string) (string, bool)
}

// rewrite rewrites a value found under the given object key. The elements of an
// array count as being under the key of the array.
func (r lspRewriter) rewrite(key string, value any) any {
	switch v := value.(type) {
	case string:
		switch {
		case isURIKey(key):
			return r.uri(v)
		case key == "globPattern" || key == "rootPath":
			if path, ok := r.path(v); ok {
				return path
			}
		}
	case []any:
		for i, elem := range v {
			v[i] = r.rewrite(key, elem)
		}
	case map[string]any:
		for _, name := range slices.Collect(maps.Keys(v)) {
			elem := r.rewrite(name, v[name])

			// Objects such as WorkspaceEdit.changes are keyed by document URI.
			delete(v, name)
			v[r.uri(name)] = elem
		}
	}

	return value
}

// isURIKey reports whether strings under an object key are URIs when they look
// like one. Content such as document text is never under these keys. Command
// arguments are included since servers pass bare document URIs in them.
func isURIKey(key string) bool {
	lower := strings.ToLower(key)

	return strings.HasSuffix(lower, "uri") || strings.HasSuffix(lower, "uris") ||
		key == "target" || key == "arguments"
}

// parsePathURI parses a file or graft URI and reports whether it is one.
func parsePathURI(uri string) (*url.URL, bool) {
	// Most strings are not URIs at all.
	if !strings.Contains(uri, ":/") {
		return nil, false
	}

	parsed, err := url.Parse(uri)
	if err != nil {
		return nil, false
	}

	return parsed, parsed.Scheme == fileURIScheme || parsed.Scheme == graftURIScheme
}

// remoteURI returns the URI by which the language server knows a client's URI.
func (args lspRewriterArgs) remoteURI(uri string) string {
	parsed, ok := parsePathURI(uri)
	if !ok {
		return uri
	}

	if parsed.Scheme == graftURIScheme {
		// A URI we minted for a remote file outside every remapping; hand the
		// real path back to the server.
		if !strings.EqualFold(parsed.Host, args.ConnectionName) {
			return uri
		}

		parsed.Scheme = fileURIScheme
		parsed.Host = ""
		parsed.Path = stripRemotePathSegment(parsed.Path, args.ConnectionName)

		return parsed.String()
	}

	path, ok := args.remotePath(parsed.Path)
	if !ok {
		return uri
	}

	parsed.Path = path

	return parsed.String()
}

// localURI returns the URI by which the client can open a language server's URI.
func (args lspRewriterArgs) localURI(uri string) string {
	parsed, ok := parsePathURI(uri)
	if !ok || parsed.Scheme != fileURIScheme {
		return uri
	}

	if path, ok := args.localPath(parsed.Path); ok {
		parsed.Path = path

		return parsed.String()
	}

	if !args.canServeContent() || localPathExists(parsed.Path) {
		// Paths that exist locally stay file URIs: they may be the client's own
		// unmapped URIs echoed back (e.g. diagnostics for a file opened outside
		// the sync root), which the client can read directly.
		return uri
	}

	// A remote-only file outside every synced tree (e.g. cargo registry or
	// toolchain sources); point the client at our content provider.
	parsed.Scheme = graftURIScheme
	parsed.Host = args.ConnectionName
	parsed.Path = decorateRemotePathSegment(parsed.Path, args.ConnectionName)

	return parsed.String()
}

func (args lspRewriterArgs) remotePath(path string) (string, bool) {
	return remapPath(path, args.Remappings, (*graftv1.PathRemapping).GetFromPrefix, (*graftv1.PathRemapping).GetToPrefix)
}

func (args lspRewriterArgs) localPath(path string) (string, bool) {
	return remapPath(path, args.Remappings, (*graftv1.PathRemapping).GetToPrefix, (*graftv1.PathRemapping).GetFromPrefix)
}

// remapPath moves a path from under one side's prefix to under the other's,
// using the most specific remapping that contains it.
func remapPath(path string, remappings []*graftv1.PathRemapping, from, to func(*graftv1.PathRemapping) string) (string, bool) {
	var (
		remapped string
		longest  = -1
	)

	for _, remapping := range remappings {
		prefix := strings.TrimSuffix(from(remapping), "/")

		if after, ok := hasPathPrefix(path, prefix); ok && len(prefix) > longest {
			longest = len(prefix)
			remapped = filepath.Join(to(remapping), after)
		}
	}

	return remapped, longest >= 0
}

// injectTextDocumentContentCapability advertises that this proxy serves read-only
// file content for the graft URI scheme, keeping any schemes the server natively
// advertised. The nested form is the LSP 3.18 workspace/textDocumentContent
// server capability; the flat form is the name Sublime Text's LSP package reads.
func injectTextDocumentContentCapability(result any) {
	resultMap, ok := result.(map[string]any)
	if !ok {
		return
	}

	caps, ok := resultMap["capabilities"].(map[string]any)
	if !ok {
		return
	}

	workspace, ok := caps["workspace"].(map[string]any)
	if !ok {
		workspace = map[string]any{}
		caps["workspace"] = workspace
	}

	schemes := []any{}

	if existing, ok := workspace[capTextDocumentContentNested].(map[string]any); ok {
		if existingSchemes, ok := existing[capTextDocumentContentSchemes].([]any); ok {
			schemes = append(schemes, existingSchemes...)
		}
	}

	if !slices.Contains(schemes, any(graftURIScheme)) {
		schemes = append(schemes, graftURIScheme)
	}

	workspace[capTextDocumentContentNested] = map[string]any{capTextDocumentContentSchemes: schemes}
	caps[capTextDocumentContentFlat] = map[string]any{capTextDocumentContentSchemes: schemes}
}

// clientDeclaresTextDocumentContent reports whether initialize request params
// declare the LSP 3.18 workspace.textDocumentContent client capability, meaning
// the client can fetch content for non-file URI schemes.
func clientDeclaresTextDocumentContent(params any) bool {
	paramsMap, ok := params.(map[string]any)
	if !ok {
		return false
	}

	caps, ok := paramsMap["capabilities"].(map[string]any)
	if !ok {
		return false
	}

	workspace, ok := caps["workspace"].(map[string]any)
	if !ok {
		return false
	}

	_, declared := workspace[capTextDocumentContentNested]

	return declared
}

// paramsURIScheme extracts the scheme of a params.uri value, or empty if there
// is none.
func paramsURIScheme(params any) string {
	paramsMap, ok := params.(map[string]any)
	if !ok {
		return ""
	}

	uriStr, ok := paramsMap["uri"].(string)
	if !ok {
		return ""
	}

	parsedURL, err := url.Parse(uriStr)
	if err != nil {
		return ""
	}

	return parsedURL.Scheme
}

// connectionNameIsURIHostSafe reports whether a connection name round trips
// unchanged through the host component of a URI, which minted graft URIs
// require.
func connectionNameIsURIHostSafe(name string) bool {
	if name == "" {
		return false
	}

	minted := (&url.URL{Scheme: graftURIScheme, Host: name, Path: "/probe"}).String()

	parsed, err := url.Parse(minted)
	if err != nil {
		return false
	}

	return strings.EqualFold(parsed.Host, name)
}

// decorateRemotePathSegment marks the file name of a minted graft URI with the
// connection it came from, keeping the extension last so editors that infer a
// language from it keep working: /a/context.rs becomes /a/context@conn.rs.
// Editors title tabs for virtual documents with the last path segment, so the
// marker is what distinguishes a served remote file from a local one.
func decorateRemotePathSegment(path, connectionName string) string {
	slash := strings.LastIndexByte(path, '/')
	dir, name := path[:slash+1], path[slash+1:]

	if name == "" {
		return path
	}

	marker := "@" + connectionName

	ext := filepath.Ext(name)

	stem := strings.TrimSuffix(name, ext)
	if stem == "" {
		// Dotfiles and the like have no stem to mark; append instead.
		return dir + name + marker
	}

	return dir + stem + marker + ext
}

// stripRemotePathSegment undoes decorateRemotePathSegment, recovering the real
// remote path. Paths without the marker pass through unchanged.
func stripRemotePathSegment(path, connectionName string) string {
	slash := strings.LastIndexByte(path, '/')
	dir, name := path[:slash+1], path[slash+1:]
	marker := "@" + connectionName

	ext := filepath.Ext(name)

	stem := strings.TrimSuffix(name, ext)
	if cut, ok := strings.CutSuffix(stem, marker); ok && cut != "" {
		return dir + cut + ext
	}

	if cut, ok := strings.CutSuffix(name, marker); ok {
		return dir + cut
	}

	return path
}

func localPathExists(path string) bool {
	_, err := os.Stat(path)

	return err == nil
}

// handleTextDocumentContent serves a workspace/textDocumentContent request for a
// graft scheme URI by reading the file from the remote side of the connection.
func handleTextDocumentContent(
	params any,
	args lspRewriterArgs,
	readFile func(path string) (string, error),
) (any, error) {
	paramsMap, ok := params.(map[string]any)
	if !ok {
		return nil, errors.Errorf("expected map params for %s", methodTextDocumentContent)
	}

	uriStr, ok := paramsMap["uri"].(string)
	if !ok {
		return nil, errors.Errorf("expected string uri param for %s", methodTextDocumentContent)
	}

	parsedURL, err := url.Parse(uriStr)
	if err != nil {
		return nil, errors.Wrap(err)
	}

	if parsedURL.Scheme != graftURIScheme {
		return nil, errors.Errorf("unsupported scheme %q for %s", parsedURL.Scheme, methodTextDocumentContent)
	}

	if !strings.EqualFold(parsedURL.Host, args.ConnectionName) {
		return nil, errors.Errorf("URI is for connection %q but session is connected to %q",
			parsedURL.Host, args.ConnectionName)
	}

	text, err := readFile(stripRemotePathSegment(parsedURL.Path, args.ConnectionName))
	if err != nil {
		return nil, errors.Wrap(err)
	}

	return map[string]any{"text": text}, nil
}

// ExecLocalLSP replaces the current process with the given executable, passing
// through any arguments after "graft lsp <executable>".
func ExecLocalLSP(executable string, arguments []string) error {
	execPath, err := exec.LookPath(executable)
	if err != nil {
		return errors.Wrap(err)
	}

	return errors.Wrap(syscall.Exec(execPath, append([]string{executable}, arguments...), os.Environ()))
}

type lspRewriterArgs struct {
	ConnectionName string
	// ClientSupportsContent is set once the client's initialize request declares
	// the workspace.textDocumentContent capability; graft URIs are only minted
	// for clients that can fetch their content.
	ClientSupportsContent *atomic.Bool
	Remappings            []*graftv1.PathRemapping
}

// canServeContent reports whether the client can open remote-only files through us.
func (args lspRewriterArgs) canServeContent() bool {
	return args.ConnectionName != "" && args.ClientSupportsContent != nil && args.ClientSupportsContent.Load()
}

// remoteReadCommand builds the graft run invocation (argv, then stdin payload)
// used to read a remote file. The path travels NUL-terminated via stdin and is
// consumed by `xargs -0`, which passes it to cat as a single literal argument.
// It must not travel via argv: graft run wraps argv in a remote shell string,
// and a further shell layer would expand path characters like $, * and ; (a
// bare "$p" is expanded away by the wrapping shell before the inner shell runs).
func remoteReadCommand(connectionName, path string) ([]string, string, error) {
	if strings.ContainsRune(path, 0) {
		// Impossible in a real filesystem path; guard the delimiter anyway.
		return nil, "", errors.New("remote path contains a NUL byte")
	}

	return []string{
		"run", "--to", connectionName,
		"xargs", "-0", "cat", "--",
	}, path + "\x00", nil
}

// readRemoteFile reads a file from the remote side of the named connection
// through the same plumbing as graft run.
func readRemoteFile(ctx context.Context, connectionName, path string) (string, error) {
	args, stdin, err := remoteReadCommand(connectionName, path)
	if err != nil {
		return "", err
	}

	//nolint:gosec // the executable is ourselves and the argv is fixed; the path travels via stdin
	execCmd := exec.CommandContext(ctx, os.Args[0], args...)

	var stdout, stderr bytes.Buffer

	execCmd.Stdin = strings.NewReader(stdin)
	execCmd.Stdout = &stdout
	execCmd.Stderr = &stderr

	if err := execCmd.Run(); err != nil {
		return "", errors.Errorf("failed to read remote file %q: %w: %s",
			path, err, strings.TrimSpace(stderr.String()))
	}

	return stdout.String(), nil
}

// isGraftDocumentEdit reports whether a client message would modify a
// read-only graft document (content served via workspace/textDocumentContent).
// Conforming clients never edit such documents; dropping these protects the
// real remote file from a misbehaving one.
func isGraftDocumentEdit(method string, params any) bool {
	switch method {
	case "textDocument/didChange", "textDocument/didSave",
		"textDocument/willSave", "textDocument/willSaveWaitUntil":
	default:
		return false
	}

	paramsMap, ok := params.(map[string]any)
	if !ok {
		return false
	}

	return paramsURIScheme(paramsMap["textDocument"]) == graftURIScheme
}
