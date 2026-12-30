// Package http implements Streamable HTTP component clients.
package http

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/component"
	"github.com/obot-platform/mmmcp/config"
)

var (
	_ component.DoneRuntime = (*runtime)(nil)
)

// Factory creates isolated Streamable HTTP client sessions.
type Factory struct {
	HTTPClient   *http.Client
	OAuth        OAuthHandlerProvider
	ClientInfo   *mcp.Implementation
	WatchHeaders map[string]string
}

// FactoryOptions configures a Streamable HTTP component factory.
type FactoryOptions struct {
	HTTPClient *http.Client
	OAuth      OAuthHandlerProvider
	ClientInfo *mcp.Implementation
	// WatchHeaders are sent on every request of a watch stream.
	WatchHeaders map[string]string
}

type runtime struct {
	server  config.Server
	session *mcp.ClientSession
	// done closes when the SDK session ends, including after a permanent
	// transport failure such as a failed standalone SSE reconnect.
	done <-chan struct{}
}

type headerTransport struct {
	base               http.RoundTripper
	headers            map[string]string
	passthroughHeaders []string
}

type headerSchemaProperty struct {
	Header     json.RawMessage                 `json:"x-mcp-header"`
	Properties map[string]headerSchemaProperty `json:"properties"`
}

// callAttempt records the POSTs one runtime operation sends, so a failure can
// be classified as safe to replay on a new session. An operation can send
// several POSTs: multi-round-trip continuations reuse its context.
type callAttempt struct {
	sent          atomic.Bool // at least one POST reached the transport
	firstRejected atomic.Bool // the first POST was answered 404 for its session ID
}

type callAttemptKey struct{}

// responseFailure records the first failing response a discovery connection
// receives: the SDK reports only the status text, and the body may explain it.
type responseFailure struct {
	once   sync.Once
	status int
	detail string
}

type responseFailureKey struct{}

type readCloser struct {
	io.Reader
	io.Closer
}

// record keeps resp's status and a body excerpt, leaving the body readable for the SDK.
func (f *responseFailure) record(resp *http.Response) {
	f.once.Do(func() {
		f.status = resp.StatusCode
		// A body of unknown length may stream or never end; the SDK does not wait for transient
		// statuses, so neither should the excerpt.
		// shortcut: a declared-length body that stalls still blocks until the discovery timeout; add a read deadline if seen.
		if resp.ContentLength < 0 {
			return
		}
		peeked, _ := io.ReadAll(io.LimitReader(resp.Body, 513))
		resp.Body = readCloser{Reader: io.MultiReader(bytes.NewReader(peeked), resp.Body), Closer: resp.Body}
		f.detail = component.ResponseExcerpt(peeked)
	})
}

// NewFactory creates a Streamable HTTP component factory.
func NewFactory(opts FactoryOptions) *Factory {
	return &Factory{HTTPClient: opts.HTTPClient, OAuth: opts.OAuth, ClientInfo: opts.ClientInfo, WatchHeaders: opts.WatchHeaders}
}

// Discover connects to a component and exhausts the selected advertised feature lists.
func (f *Factory) Discover(ctx context.Context, server config.Server) (*component.Features, error) {
	ctx, cancel := withTimeout(ctx, server.Timeout)
	defer cancel()
	ctx = component.WithoutValues(ctx)

	failure := &responseFailure{}
	session, err := f.connect(context.WithValue(ctx, responseFailureKey{}, failure), server, component.Callbacks{})
	if err != nil {
		return nil, fmt.Errorf("component %q discovery: %w", server.Name, unavailable(ctx, server, failure, err))
	}

	defer session.Close()

	features := new(component.Features)
	var capabilities *mcp.ServerCapabilities
	if initialized := session.InitializeResult(); initialized != nil {
		features.ProtocolVersion = initialized.ProtocolVersion
		capabilities = initialized.Capabilities
		if initialized.ServerInfo != nil {
			features.ServerInfo = &mcp.Implementation{
				Name:    initialized.ServerInfo.Name,
				Version: initialized.ServerInfo.Version,
			}
		}
	}

	// Only list the features the component advertises. A component that omits
	// a capability may fail its list method with an error other than
	// method-not-found.
	if capabilities == nil {
		return features, nil
	}
	features.ListChanged = component.ListChangedFamilies{
		Tools:     capabilities.Tools != nil && capabilities.Tools.ListChanged,
		Prompts:   capabilities.Prompts != nil && capabilities.Prompts.ListChanged,
		Resources: capabilities.Resources != nil && capabilities.Resources.ListChanged,
	}
	// The smallest ttlMs of every page read, or -1 before the first; a negative ttlMs counts as 0.
	ttlMs := -1
	recordTTL := func(ms int) {
		if ms = max(ms, 0); ttlMs < 0 || ms < ttlMs {
			ttlMs = ms
		}
	}
	defer func() { features.TTL = time.Duration(max(ttlMs, 0)) * time.Millisecond }()

	if capabilities.Tools != nil && (server.DiscoveryMethod == "" || server.DiscoveryMethod == "tools") && !server.DisableTools {
		if err := paginate(server.Name, "tools/list", func(cursor string) (string, error) {
			result, err := session.ListTools(ctx, &mcp.ListToolsParams{Cursor: cursor})
			if err != nil {
				return "", err
			}

			features.Tools = append(features.Tools, result.Tools...)
			recordTTL(result.TTLMs)

			return result.NextCursor, nil
		}); err != nil {
			return nil, err
		}
	}

	if capabilities.Prompts != nil && (server.DiscoveryMethod == "" || server.DiscoveryMethod == "prompts") {
		if err := paginate(server.Name, "prompts/list", func(cursor string) (string, error) {
			result, err := session.ListPrompts(ctx, &mcp.ListPromptsParams{Cursor: cursor})
			if err != nil {
				return "", err
			}

			features.Prompts = append(features.Prompts, result.Prompts...)
			recordTTL(result.TTLMs)

			return result.NextCursor, nil
		}); err != nil {
			return nil, err
		}
	}

	if capabilities.Resources != nil && (server.DiscoveryMethod == "" || server.DiscoveryMethod == "resources") {
		if err := paginate(server.Name, "resources/list", func(cursor string) (string, error) {
			result, err := session.ListResources(ctx, &mcp.ListResourcesParams{Cursor: cursor})
			if err != nil {
				return "", err
			}

			features.Resources = append(features.Resources, result.Resources...)
			recordTTL(result.TTLMs)

			return result.NextCursor, nil
		}); err != nil {
			return nil, err
		}

		if err := paginate(server.Name, "resources/templates/list", func(cursor string) (string, error) {
			result, err := session.ListResourceTemplates(ctx, &mcp.ListResourceTemplatesParams{Cursor: cursor})
			if err != nil {
				return "", err
			}

			features.ResourceTemplates = append(features.ResourceTemplates, result.ResourceTemplates...)
			recordTTL(result.TTLMs)

			return result.NextCursor, nil
		}); err != nil {
			return nil, err
		}
	}

	return features, nil
}

// CallTool creates a fresh component session, invokes one tool, and closes it.
func (f *Factory) CallTool(ctx context.Context, server config.Server, params *mcp.CallToolParams) (*mcp.CallToolResult, error) {
	params = downstreamCallToolParams(params)
	return withSession(ctx, f, server, "call", func(ctx context.Context, session *mcp.ClientSession) (*mcp.CallToolResult, error) {
		return session.CallTool(ctx, params)
	})
}

// GetPrompt gets one component prompt in a fresh component session.
func (f *Factory) GetPrompt(ctx context.Context, server config.Server, params *mcp.GetPromptParams) (*mcp.GetPromptResult, error) {
	params = downstreamGetPromptParams(params)
	return withSession(ctx, f, server, "prompt", func(ctx context.Context, session *mcp.ClientSession) (*mcp.GetPromptResult, error) {
		return session.GetPrompt(ctx, params)
	})
}

// ReadResource reads one component resource in a fresh component session.
func (f *Factory) ReadResource(ctx context.Context, server config.Server, params *mcp.ReadResourceParams) (*mcp.ReadResourceResult, error) {
	params = downstreamReadResourceParams(params)
	return withSession(ctx, f, server, "resource", func(ctx context.Context, session *mcp.ClientSession) (*mcp.ReadResourceResult, error) {
		return session.ReadResource(ctx, params)
	})
}

// Subscribe forwards a resource subscription in a fresh component session.
func (f *Factory) Subscribe(ctx context.Context, server config.Server, params *mcp.SubscribeParams) error {
	_, err := withSession(ctx, f, server, "subscribe", func(ctx context.Context, session *mcp.ClientSession) (struct{}, error) {
		return struct{}{}, session.Subscribe(ctx, params)
	})
	return err
}

// Unsubscribe forwards a resource unsubscription in a fresh component session.
func (f *Factory) Unsubscribe(ctx context.Context, server config.Server, params *mcp.UnsubscribeParams) error {
	_, err := withSession(ctx, f, server, "unsubscribe", func(ctx context.Context, session *mcp.ClientSession) (struct{}, error) {
		return struct{}{}, session.Unsubscribe(ctx, params)
	})
	return err
}

// OpenRuntime opens one persistent downstream client session.
func (f *Factory) OpenRuntime(ctx context.Context, server config.Server, opts component.RuntimeOptions) (component.Runtime, error) {
	ctx, cancel := withTimeout(ctx, server.Timeout)
	defer cancel()
	ctx = component.WithoutValues(ctx)
	session, err := f.connectWithStandaloneSSE(ctx, server, !opts.DisableStandaloneSSE, opts.Callbacks)
	if err != nil {
		return nil, fmt.Errorf("component %q connect: %w", server.Name, err)
	}
	return &runtime{server: server, session: session, done: component.SessionDone(session)}, nil
}

func withSession[T any](ctx context.Context, f *Factory, server config.Server, operation string, call func(context.Context, *mcp.ClientSession) (T, error)) (T, error) {
	var zero T
	ctx, cancel := withTimeout(ctx, server.Timeout)
	defer cancel()
	ctx = component.WithoutValues(ctx)

	session, err := f.connect(ctx, server, component.Callbacks{Component: server.Name})
	if err != nil {
		return zero, fmt.Errorf("component %q %s: %w", server.Name, operation, err)
	}
	defer session.Close()
	return call(ctx, session)
}

func paginate(componentName, method string, page func(string) (string, error)) error {
	var cursor string
	seen := make(map[string]struct{})
	for {
		next, err := page(cursor)
		var rpcErr *jsonrpc.Error
		if errors.As(err, &rpcErr) && rpcErr.Code == jsonrpc.CodeMethodNotFound {
			return nil
		}
		if err != nil {
			return fmt.Errorf("component %q %s: %w", componentName, method, err)
		}
		if next == "" {
			return nil
		}
		if _, ok := seen[next]; ok {
			return fmt.Errorf("component %q %s returned repeated cursor %q", componentName, method, next)
		}
		seen[next] = struct{}{}
		cursor = next
	}
}

// Close releases factory-owned resources. HTTP sessions are request-scoped.
func (*Factory) Close() error { return nil }

func (f *Factory) connect(ctx context.Context, server config.Server, callbacks component.Callbacks) (*mcp.ClientSession, error) {
	return f.connectWithStandaloneSSE(ctx, server, false, callbacks)
}

func (f *Factory) connectWithStandaloneSSE(ctx context.Context, server config.Server, standaloneSSE bool, callbacks component.Callbacks) (*mcp.ClientSession, error) {
	if server.URL == "" {
		return nil, fmt.Errorf("component is not configured for HTTP")
	}
	oauthHandler, err := f.oauthHandler(ctx, server)
	if err != nil {
		return nil, err
	}
	return f.connectWith(ctx, server, standaloneSSE, callbacks, oauthHandler, nil)
}

// oauthHandler returns the handler that authenticates connections to server as ctx's request does.
func (f *Factory) oauthHandler(ctx context.Context, server config.Server) (auth.OAuthHandler, error) {
	if f.OAuth != nil {
		oauthHandler, err := f.OAuth.OAuthHandler(ctx, server)
		if err != nil {
			return nil, fmt.Errorf("OAuth handler: %w", err)
		}
		if oauthHandler != nil {
			return typedOAuthHandler{
				OAuthHandler: oauthHandler,
				server:       server,
			}, nil
		}
	}
	return authorizationErrorHandler{server: server}, nil
}

// connectWith connects to server with oauthHandler. A watch connection, given observe, marks its requests with the
// factory's watch headers, and observe sees every response it receives.
func (f *Factory) connectWith(ctx context.Context, server config.Server, standaloneSSE bool, callbacks component.Callbacks, oauthHandler auth.OAuthHandler, observe func(*http.Request, *http.Response)) (*mcp.ClientSession, error) {
	httpClient := clientWithHeaders(f.HTTPClient, server.Headers, server.PassthroughHeaders)
	if observe != nil {
		httpClient.Transport = watchTransport{base: httpClient.Transport, headers: f.WatchHeaders, observe: observe}
	}
	client := component.NewClient(f.clientInfo(ctx), callbacks)
	transport := &mcp.StreamableClientTransport{
		Endpoint:             server.URL,
		HTTPClient:           httpClient,
		DisableStandaloneSSE: !standaloneSSE,
		OAuthHandler:         oauthHandler,
	}

	return client.Connect(ctx, transport, nil)
}

// clientInfo returns the client identity connections send: the forwarded frontend client's, if any.
func (f *Factory) clientInfo(ctx context.Context) *mcp.Implementation {
	if forwarded := component.ClientInfoFromContext(ctx); forwarded != nil {
		return forwarded
	}
	return f.ClientInfo
}

// runtimeCall runs one operation on r's session within the server timeout,
// wrapping a failure that is safe to replay in component.ErrRuntimeEnded.
func runtimeCall[T any](ctx context.Context, r *runtime, call func(context.Context) (T, error)) (T, error) {
	ctx, cancel := withTimeout(ctx, r.server.Timeout)
	defer cancel()
	attempt := &callAttempt{}
	result, err := call(context.WithValue(component.WithoutValues(ctx), callAttemptKey{}, attempt))
	if err != nil && ctx.Err() == nil && attempt.replayable(err) {
		err = fmt.Errorf("%w: %w", component.ErrRuntimeEnded, err)
	}
	return result, err
}

// replayable reports whether a failed operation is known not to have run, so
// it can be retried on a new session without repeating side effects.
func (a *callAttempt) replayable(err error) bool {
	switch {
	case a.firstRejected.Load():
		// The component refused the operation's first POST for an unknown
		// session, so nothing ran.
		return true
	case a.sent.Load():
		// Some POST may have run the operation, or an earlier round of it.
		return false
	default:
		// Nothing was sent; replay only if the connection is dead. Right after a
		// session 404, unsent calls get ErrSessionMissing before the connection
		// finishes shutting down.
		return errors.Is(err, mcp.ErrConnectionClosed) || errors.Is(err, mcp.ErrSessionMissing)
	}
}

func (r *runtime) CallTool(ctx context.Context, params *mcp.CallToolParams) (*mcp.CallToolResult, error) {
	return runtimeCall(ctx, r, func(ctx context.Context) (*mcp.CallToolResult, error) {
		return r.session.CallTool(ctx, downstreamCallToolParams(params))
	})
}

func (r *runtime) GetPrompt(ctx context.Context, params *mcp.GetPromptParams) (*mcp.GetPromptResult, error) {
	return runtimeCall(ctx, r, func(ctx context.Context) (*mcp.GetPromptResult, error) {
		return r.session.GetPrompt(ctx, downstreamGetPromptParams(params))
	})
}

func (r *runtime) ReadResource(ctx context.Context, params *mcp.ReadResourceParams) (*mcp.ReadResourceResult, error) {
	return runtimeCall(ctx, r, func(ctx context.Context) (*mcp.ReadResourceResult, error) {
		return r.session.ReadResource(ctx, downstreamReadResourceParams(params))
	})
}

func (r *runtime) Subscribe(ctx context.Context, params *mcp.SubscribeParams) error {
	_, err := runtimeCall(ctx, r, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, r.session.Subscribe(ctx, params)
	})
	return err
}

func (r *runtime) Unsubscribe(ctx context.Context, params *mcp.UnsubscribeParams) error {
	_, err := runtimeCall(ctx, r, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, r.session.Unsubscribe(ctx, params)
	})
	return err
}

func (r *runtime) Done() <-chan struct{} { return r.done }

func (r *runtime) Close() error { return r.session.Close() }

func withTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, timeout)
}

// unavailable wraps a failed connection in component.UnavailableError when the
// component answered with an error status or could not be reached at all.
func unavailable(ctx context.Context, server config.Server, failure *responseFailure, err error) error {
	if ctx.Err() != nil || len(component.AuthorizationErrors(err)) > 0 {
		return err
	}
	if failure.status == 0 && !errors.As(err, new(*url.Error)) {
		return err
	}
	// Joined, not wrapped, so logs keep the SDK's message alongside the client-facing one.
	return errors.Join(&component.UnavailableError{Component: server.Name, StatusCode: failure.status, Detail: failure.detail}, err)
}

func clientWithHeaders(base *http.Client, headers map[string]string, passthroughHeaders []string) *http.Client {
	var client http.Client
	if base != nil {
		client = *base
	}
	transport := client.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	client.Transport = headerTransport{base: transport, headers: headers, passthroughHeaders: passthroughHeaders}
	return &client
}

func downstreamCallToolParams(params *mcp.CallToolParams) *mcp.CallToolParams {
	clone := *params
	clone.Meta = component.DownstreamMeta(params.Meta)
	return &clone
}

func downstreamGetPromptParams(params *mcp.GetPromptParams) *mcp.GetPromptParams {
	clone := *params
	clone.Meta = component.DownstreamMeta(params.Meta)
	return &clone
}

func downstreamReadResourceParams(params *mcp.ReadResourceParams) *mcp.ReadResourceParams {
	clone := *params
	clone.Meta = component.DownstreamMeta(params.Meta)
	return &clone
}
func (t headerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.Header = req.Header.Clone()
	incoming := component.RequestHeadersFromContext(req.Context())
	for _, name := range t.passthroughHeaders {
		values := incoming.Values(name)
		if len(values) == 0 {
			continue
		}
		clone.Header.Del(name)
		for _, value := range values {
			clone.Header.Add(name, value)
		}
	}
	for name, value := range t.headers {
		clone.Header.Set(name, value)
	}
	tool, arguments := component.ToolCallFromContext(req.Context())
	addToolParamHeaders(clone.Header, tool, arguments)

	attempt, _ := req.Context().Value(callAttemptKey{}).(*callAttempt)
	if attempt == nil || req.Method != http.MethodPost {
		resp, err := t.base.RoundTrip(clone)
		if failure, ok := req.Context().Value(responseFailureKey{}).(*responseFailure); ok && err == nil &&
			resp.StatusCode >= 400 && resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
			failure.record(resp)
		}
		return resp, err
	}
	first := !attempt.sent.Swap(true)
	resp, err := t.base.RoundTrip(clone)
	if err == nil && resp.StatusCode == http.StatusNotFound && req.Header.Get("Mcp-Session-Id") != "" {
		if first {
			attempt.firstRejected.Store(true)
		}
		// The SDK reads a JSON-RPC error body before the status, which would
		// make this a per-call rejection; drop it so the SDK records the lost
		// session and fails the connection.
		_ = resp.Body.Close()
		resp.Body = http.NoBody
		resp.ContentLength = 0
		resp.Header.Del("Content-Length")
	}
	return resp, err
}

func addToolParamHeaders(headers http.Header, tool *mcp.Tool, arguments []byte) {
	if tool == nil || len(arguments) == 0 {
		return
	}
	data, err := json.Marshal(tool.InputSchema)
	if err != nil {
		return
	}
	var schema struct {
		Properties map[string]headerSchemaProperty `json:"properties"`
	}
	var args map[string]json.RawMessage
	if json.Unmarshal(data, &schema) != nil || json.Unmarshal(arguments, &args) != nil {
		return
	}
	addAnnotatedHeaders(headers, schema.Properties, args)
}

func addAnnotatedHeaders(headers http.Header, properties map[string]headerSchemaProperty, arguments map[string]json.RawMessage) {
	for name, property := range properties {
		argument, ok := arguments[name]
		if !ok || string(argument) == "null" {
			continue
		}
		var header string
		if json.Unmarshal(property.Header, &header) == nil && header != "" {
			if value, ok := encodeParamHeader(argument); ok {
				headers.Set("Mcp-Param-"+header, value)
			}
		}
		if len(property.Properties) > 0 {
			var nested map[string]json.RawMessage
			if json.Unmarshal(argument, &nested) == nil {
				addAnnotatedHeaders(headers, property.Properties, nested)
			}
		}
	}
}

func encodeParamHeader(raw json.RawMessage) (string, bool) {
	var value any
	if json.Unmarshal(raw, &value) != nil {
		return "", false
	}
	var encoded string
	switch value := value.(type) {
	case string:
		encoded = value
	case bool:
		encoded = strconv.FormatBool(value)
	case float64:
		if value != math.Trunc(value) || value < -(1<<53-1) || value > 1<<53-1 {
			return "", false
		}
		encoded = strconv.FormatInt(int64(value), 10)
	default:
		return "", false
	}
	if strings.Trim(encoded, " \t") != encoded || (strings.HasPrefix(encoded, "=?base64?") && strings.HasSuffix(encoded, "?=")) {
		return "=?base64?" + base64.StdEncoding.EncodeToString([]byte(encoded)) + "?=", true
	}
	for _, char := range encoded {
		if char < 0x20 || char > 0x7e {
			return "=?base64?" + base64.StdEncoding.EncodeToString([]byte(encoded)) + "?=", true
		}
	}
	return encoded, true
}
