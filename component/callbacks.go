package component

import (
	"context"
	"fmt"
	"maps"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	// modernProtocolVersion is the first protocol version whose requests carry
	// client capabilities in _meta.
	modernProtocolVersion = "2026-07-28"
)

// NewClient creates a downstream client whose callbacks are bound to one
// frontend session. Multi-round-trip handling is deliberately disabled so
// continuation results can cross the composite boundary unchanged.
func NewClient(implementation *mcp.Implementation, callbacks Callbacks) *mcp.Client {
	if implementation == nil {
		implementation = &mcp.Implementation{Name: "mmmcp", Version: "dev"}
	}
	options := &mcp.ClientOptions{
		MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: callbacks.Frontend == nil},
	}
	if callbacks.Progress != nil {
		options.ProgressNotificationHandler = func(ctx context.Context, req *mcp.ProgressNotificationClientRequest) {
			if callbacks.Progress != nil && req != nil {
				callbacks.Progress(ctx, req.Params)
			}
		}
	}
	if callbacks.Logging != nil {
		options.LoggingMessageHandler = func(ctx context.Context, req *mcp.LoggingMessageRequest) { //nolint:staticcheck // Required to proxy logging for legacy MCP versions.
			if callbacks.Logging != nil && req != nil {
				callbacks.Logging(ctx, req.Params)
			}
		}
	}
	if callbacks.ListChanged != nil {
		options.ToolListChangedHandler = func(ctx context.Context, _ *mcp.ToolListChangedRequest) { callbacks.ListChanged(ctx, FeatureTools) }
		options.PromptListChangedHandler = func(ctx context.Context, _ *mcp.PromptListChangedRequest) { callbacks.ListChanged(ctx, FeaturePrompts) }
		options.ResourceListChangedHandler = func(ctx context.Context, _ *mcp.ResourceListChangedRequest) {
			callbacks.ListChanged(ctx, FeatureResources)
		}
	}
	if callbacks.ResourceUpdate != nil {
		options.ResourceUpdatedHandler = func(ctx context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
			if callbacks.ResourceUpdate != nil && req != nil && req.Params != nil {
				callbacks.ResourceUpdate(ctx, req.Params.URI)
			}
		}
	}
	if callbacks.Frontend != nil {
		// Advertise only what the frontend declared, so a component never
		// requests input the frontend cannot provide.
		frontend := frontendCapabilities(callbacks.Frontend)
		options.Capabilities = &mcp.ClientCapabilities{
			Roots:       frontend.Roots,    //nolint:staticcheck // Required to proxy roots for legacy MCP versions.
			RootsV2:     frontend.RootsV2,  //nolint:staticcheck // Required to proxy roots for legacy MCP versions.
			Sampling:    frontend.Sampling, //nolint:staticcheck // Required to proxy sampling for legacy MCP versions.
			Elicitation: formElicitation(frontend.Elicitation),
		}
		if frontend.Sampling != nil { //nolint:staticcheck // Required to proxy sampling for legacy MCP versions.
			options.CreateMessageWithToolsHandler = func(ctx context.Context, req *mcp.CreateMessageWithToolsRequest) (*mcp.CreateMessageWithToolsResult, error) { //nolint:staticcheck // Required to proxy sampling for legacy MCP versions.
				return callbacks.Frontend.CreateMessageWithTools(ctx, req.Params) //nolint:staticcheck // Required to proxy sampling for legacy MCP versions.
			}
		}
		if options.Capabilities.Elicitation != nil {
			options.ElicitationHandler = func(ctx context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
				return callbacks.Frontend.Elicit(ctx, req.Params)
			}
		}
	}

	client := mcp.NewClient(implementation, options)
	client.AddSendingMiddleware(withoutLegacyRelayedCapabilities)
	client.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if callbacks.Frontend == nil {
				switch method {
				case "roots/list", "sampling/createMessage", "elicitation/create":
					return nil, unsupportedDirectCallback(callbacks.Component, method)
				}
			}
			if method != "roots/list" {
				return next(ctx, method, req)
			}
			roots, ok := req.(*mcp.ListRootsRequest)
			if !ok {
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "invalid roots/list request"}
			}
			return callbacks.Frontend.ListRoots(ctx, roots.Params) //nolint:staticcheck // Required to proxy roots for legacy MCP versions.
		}
	})
	return client
}

// withoutLegacyRelayedCapabilities removes the frontend capabilities that
// DownstreamMeta relays from requests to a component that negotiated an older
// protocol. Such a component would read them as its own client's and send
// requests directly that a stateless frontend cannot answer; on those
// protocols the client declares its capabilities once, at initialization.
func withoutLegacyRelayedCapabilities(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		session, ok := req.GetSession().(*mcp.ClientSession)
		if !ok || session.InitializeResult() == nil || session.InitializeResult().ProtocolVersion >= modernProtocolVersion {
			return next(ctx, method, req)
		}
		if params := req.GetParams(); params != nil {
			if meta := params.GetMeta(); meta[mcp.MetaKeyClientCapabilities] != nil {
				meta = maps.Clone(meta)
				delete(meta, mcp.MetaKeyClientCapabilities)
				params.SetMeta(meta)
			}
		}
		return next(ctx, method, req)
	}
}

// formElicitation returns the form-mode part of a frontend's elicitation
// capability. URL mode is withheld: go-sdk cannot send the frontend the
// notifications/elicitation/complete that ends a component's URL flow. An
// empty capability means form mode, as it did before modes existed.
func formElicitation(frontend *mcp.ElicitationCapabilities) *mcp.ElicitationCapabilities {
	switch {
	case frontend == nil:
		return nil
	case frontend.Form != nil:
		return &mcp.ElicitationCapabilities{Form: frontend.Form}
	case frontend.URL == nil:
		return &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}}
	default:
		return nil
	}
}

// frontendCapabilities returns the client capabilities the frontend declared
// when it initialized its session, or none if it has not.
func frontendCapabilities(frontend *mcp.ServerSession) mcp.ClientCapabilities {
	if params := frontend.InitializeParams(); params != nil && params.Capabilities != nil {
		return *params.Capabilities
	}
	return mcp.ClientCapabilities{}
}

func unsupportedDirectCallback(componentName, method string) error {
	return &jsonrpc.Error{
		Code:    jsonrpc.CodeMethodNotFound,
		Message: fmt.Sprintf("component %q cannot use direct %s during a stateless modern call; return an MCP multi-round-trip input request instead", componentName, method),
	}
}
