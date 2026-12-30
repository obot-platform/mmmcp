// Package component defines the downstream MCP boundary used by the catalog
// and composite server.
package component

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/config"
)

const (
	FeatureTools     FeatureFamily = "tools"
	FeaturePrompts   FeatureFamily = "prompts"
	FeatureResources FeatureFamily = "resources"
)

var (
	// ErrRuntimeEnded marks an operation that failed because the runtime's
	// downstream session ended before the request reached the component, so it
	// is safe to retry on a replacement runtime.
	ErrRuntimeEnded = errors.New("component runtime ended")

	// relayedClientCapabilities are the frontend client capabilities whose
	// requests a stateless frontend can answer: a component's input requests for
	// them cross the composite boundary unchanged in multi-round-trip results.
	relayedClientCapabilities = []string{"elicitation", "sampling", "roots"}
)

// Features is a complete component discovery snapshot.
type Features struct {
	// ProtocolVersion is the version negotiated for this discovery connection.
	ProtocolVersion   string
	ServerInfo        *mcp.Implementation
	Instructions      string
	Tools             []*mcp.Tool
	Prompts           []*mcp.Prompt
	Resources         []*mcp.Resource
	ResourceTemplates []*mcp.ResourceTemplate
	// TTL is the smallest ttlMs among the list results discovery read. It is zero when no list was read, or a result
	// carried a ttlMs of zero or none.
	TTL time.Duration
	// ListChanged is the families whose list_changed notifications the component declares it sends.
	ListChanged ListChangedFamilies
}

// Discoverer discovers every supported feature exposed by a component.
type Discoverer interface {
	// Discover may be called concurrently and must be safe for concurrent use.
	Discover(context.Context, config.Server) (*Features, error)
}

// Invoker invokes component operations in request-scoped runtimes.
type Invoker interface {
	CallTool(context.Context, config.Server, *mcp.CallToolParams) (*mcp.CallToolResult, error)
	GetPrompt(context.Context, config.Server, *mcp.GetPromptParams) (*mcp.GetPromptResult, error)
	ReadResource(context.Context, config.Server, *mcp.ReadResourceParams) (*mcp.ReadResourceResult, error)
	Subscribe(context.Context, config.Server, *mcp.SubscribeParams) error
	Unsubscribe(context.Context, config.Server, *mcp.UnsubscribeParams) error
}

// Runtime is one connected component session used for multiple operations.
type Runtime interface {
	CallTool(context.Context, *mcp.CallToolParams) (*mcp.CallToolResult, error)
	GetPrompt(context.Context, *mcp.GetPromptParams) (*mcp.GetPromptResult, error)
	ReadResource(context.Context, *mcp.ReadResourceParams) (*mcp.ReadResourceResult, error)
	Subscribe(context.Context, *mcp.SubscribeParams) error
	Unsubscribe(context.Context, *mcp.UnsubscribeParams) error
	Close() error
}

// RuntimeOptions controls the lifecycle of a stateful component runtime.
type RuntimeOptions struct {
	IdleTimeout      time.Duration
	FrontendActivity int
	Callbacks        Callbacks
	OnOpen           func()
	OnClose          func()
	// DisableStandaloneSSE opens no standalone server-to-client stream, for a runtime with no frontend to deliver
	// server-initiated messages to. Command runtimes ignore it.
	DisableStandaloneSSE bool
}

// FeatureFamily identifies a composite catalog family changed by a component.
type FeatureFamily string

// Callbacks binds one downstream session to its exact frontend session and
// configuration. A zero Frontend marks a stateless runtime, where direct
// server-to-client requests are rejected.
type Callbacks struct {
	Frontend       *mcp.ServerSession
	Component      string
	Progress       func(context.Context, *mcp.ProgressNotificationParams)
	Logging        func(context.Context, *mcp.LoggingMessageParams) //nolint:staticcheck // Required to proxy logging for legacy MCP versions.
	ListChanged    func(context.Context, FeatureFamily)
	ResourceUpdate func(context.Context, string)
}

type requestHeadersContextKey struct{}
type clientInfoContextKey struct{}
type toolCallContextKey struct{}

type toolCallContext struct {
	tool      *mcp.Tool
	arguments []byte
}

type valueSuppressingContext struct {
	context.Context
}

// FrontendActivityRuntime receives the number of active frontend HTTP
// requests associated with its stateful session.
type FrontendActivityRuntime interface {
	SetFrontendActivity(int)
}

// DoneRuntime is implemented by runtimes whose downstream session can end on
// its own, for example after a permanent transport failure. Done is closed
// once the runtime can no longer serve requests, so it must be replaced.
type DoneRuntime interface {
	Done() <-chan struct{}
}

// RuntimeFactory opens connected component sessions for stateful frontends.
type RuntimeFactory interface {
	OpenRuntime(context.Context, config.Server, RuntimeOptions) (Runtime, error)
}

// Factory provides discovery and invocation operations.
type Factory interface {
	Discoverer
	Invoker
	RuntimeFactory
	Close() error
}

// SessionDone returns a channel that closes when session ends.
func SessionDone(session *mcp.ClientSession) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		_ = session.Wait()
		close(done)
	}()
	return done
}

// Ended reports whether runtime implements DoneRuntime and has already ended.
func Ended(runtime Runtime) bool {
	done, ok := runtime.(DoneRuntime)
	if !ok {
		return false
	}
	select {
	case <-done.Done():
		return true
	default:
		return false
	}
}

// WithoutValues preserves cancellation and deadlines while preventing private
// values owned by an upstream SDK session from leaking into a downstream one.
func WithoutValues(ctx context.Context) context.Context {
	return valueSuppressingContext{Context: ctx}
}

// ContextWithRequestHeaders attaches an immutable snapshot of the headers from
// the frontend HTTP request. The snapshot is preserved by WithoutValues for
// downstream HTTP forwarding.
func ContextWithRequestHeaders(ctx context.Context, headers http.Header) context.Context {
	return context.WithValue(ctx, requestHeadersContextKey{}, headers.Clone())
}

// RequestHeadersFromContext returns a copy of the frontend request headers.
func RequestHeadersFromContext(ctx context.Context) http.Header {
	headers, _ := ctx.Value(requestHeadersContextKey{}).(http.Header)
	return headers.Clone()
}

// ContextWithToolCall attaches the routed tool definition and raw arguments
// needed to generate transport-level parameter headers downstream.
func ContextWithToolCall(ctx context.Context, tool *mcp.Tool, arguments []byte) context.Context {
	return context.WithValue(ctx, toolCallContextKey{}, toolCallContext{tool: tool, arguments: slices.Clone(arguments)})
}

// ToolCallFromContext returns the routed tool definition and raw arguments.
func ToolCallFromContext(ctx context.Context) (*mcp.Tool, []byte) {
	call, _ := ctx.Value(toolCallContextKey{}).(toolCallContext)
	return call.tool, slices.Clone(call.arguments)
}

// ContextWithClientInfo attaches an immutable snapshot of the frontend client identity for downstream connections.
func ContextWithClientInfo(ctx context.Context, info *mcp.Implementation) context.Context {
	if info == nil {
		return ctx
	}
	return context.WithValue(ctx, clientInfoContextKey{}, cloneClientInfo(*info))
}

// ClientInfoFromContext returns a copy of the frontend client identity, if present.
func ClientInfoFromContext(ctx context.Context) *mcp.Implementation {
	info, _ := ctx.Value(clientInfoContextKey{}).(mcp.Implementation)
	if info.Name == "" && info.Version == "" {
		return nil
	}
	info = cloneClientInfo(info)
	return &info
}

func cloneClientInfo(info mcp.Implementation) mcp.Implementation {
	info.Icons = slices.Clone(info.Icons)
	for i := range info.Icons {
		info.Icons[i].Sizes = slices.Clone(info.Icons[i].Sizes)
	}
	return info
}

func (c valueSuppressingContext) Value(key any) any {
	switch key.(type) {
	case requestHeadersContextKey, clientInfoContextKey, toolCallContextKey:
		return c.Context.Value(key)
	}
	return nil
}

// DownstreamMeta removes transport-owned frontend metadata while preserving
// application metadata forwarded to a downstream component. The downstream
// client session injects the protocol version and client info appropriate for
// its negotiated protocol. Of the frontend's client capabilities, it keeps the
// ones the composite relays, so a component asks for input only when the
// frontend can provide it, and asks when it can.
func DownstreamMeta(meta mcp.Meta) mcp.Meta {
	_, hasVersion := meta[mcp.MetaKeyProtocolVersion]
	_, hasInfo := meta[mcp.MetaKeyClientInfo]
	_, hasCapabilities := meta[mcp.MetaKeyClientCapabilities]
	if !hasVersion && !hasInfo && !hasCapabilities {
		return meta
	}
	clean := make(mcp.Meta, len(meta))
	for key, value := range meta {
		switch key {
		case mcp.MetaKeyProtocolVersion, mcp.MetaKeyClientInfo:
		case mcp.MetaKeyClientCapabilities:
			clean[key] = relayedCapabilities(value)
		default:
			clean[key] = value
		}
	}
	return clean
}

// relayedCapabilities returns the relayed subset of frontend client
// capabilities. The result is never nil: an empty object keeps the downstream
// session from advertising the composite's own capabilities instead.
func relayedCapabilities(value any) map[string]any {
	capabilities, ok := value.(map[string]any)
	if !ok {
		if data, err := json.Marshal(value); err == nil {
			_ = json.Unmarshal(data, &capabilities)
		}
	}
	relayed := make(map[string]any, len(relayedClientCapabilities))
	for _, name := range relayedClientCapabilities {
		if capability, ok := capabilities[name]; ok && capability != nil {
			relayed[name] = capability
		}
	}
	return relayed
}
