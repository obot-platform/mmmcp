package mmmcp

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/catalog"
	"github.com/obot-platform/mmmcp/component"
	"github.com/obot-platform/mmmcp/config"
)

func (c *Composite) featureMiddleware(server *mcp.Server) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		// Each frontend server serves one session; retain its last config snapshot.
		var (
			mu                 sync.Mutex
			previous           *catalog.Catalog
			previousToolSearch bool
		)
		handler := func(ctx context.Context, method string, request mcp.Request) (mcp.Result, error) {
			cfg := c.configForRequest(ctx, request)
			compiled, fingerprint, err := c.catalogForRequest(ctx, request)
			if err != nil {
				return nil, err
			}
			if id, ok := ConfigIDFromContext(ctx); ok && fingerprint != "" {
				// The catalog may have left the cache since it was returned; recording it then would never be undone.
				c.registry.Track(fingerprint, func() { c.catalogConfigs.add(fingerprint, id) })
			}
			toolSearch := cfg.ToolSearch

			// A partial catalog does not describe additions or removals in the full tool list.
			// Deferred calls retain all components so authorization completion can notify clients.
			fullTools := !cfg.RequestScopedDiscovery || method == "tools/list" || method == subscriptionsListenMethod ||
				cfg.DeferAuthorization && method == "tools/call"
			if fullTools {
				if id, ok := ConfigIDFromContext(ctx); ok && request.GetSession().ID() == "" {
					if cleanup := c.toolSubscriptions.observe(id, method, server, compiled, fingerprint, toolSearch); cleanup != nil {
						defer cleanup()
					}
				} else {
					mu.Lock()
					toolsChanged := false
					setup := previous != nil && setupChanged(previous, compiled)
					// A recompile under the same fingerprint, after an expiry or invalidation, is a different catalog.
					if previous != nil && (previous != compiled || setup) {
						// In direct mode, compare definitions after frontend schema omission:
						// an upstream protocol change can hide or restore output schemas even
						// when the raw tool definitions are unchanged. Project each snapshot
						// using its own upstream versions to detect that visible change.
						previousTools := previous.Tools()
						if !previousToolSearch {
							previousTools = omitModernToolOutputSchemas(request, previousTools, previous)
						}
						currentTools := compiled.Tools()
						if !toolSearch {
							currentTools = omitModernToolOutputSchemas(request, currentTools, compiled)
						}
						toolsChanged = previousToolSearch != toolSearch || !reflect.DeepEqual(previousTools, currentTools)
					}
					previous, previousToolSearch = compiled, toolSearch
					mu.Unlock()
					if toolsChanged && method != "tools/list" {
						notifyFeatureChanged(server, component.FeatureTools)
					}
					if setup {
						notifySetupChanged(server)
					}
				}
			}

			switch method {
			case "tools/list":
				req, ok := request.(*mcp.ListToolsRequest)
				if !ok {
					return nil, invalidRequest(method)
				}
				if req.Params == nil {
					req.Params = &mcp.ListToolsParams{}
				}
				values, nextCursor, err := compiled.PageTools(req.Params.Cursor, c.pageSize)
				if err != nil {
					return nil, err
				}

				// Available tools depend on the request's selected configuration.
				return &mcp.ListToolsResult{
					CacheScope: "private",
					Tools:      omitModernToolOutputSchemas(request, values, compiled),
					NextCursor: nextCursor,
				}, nil
			case "prompts/list":
				req, ok := request.(*mcp.ListPromptsRequest)
				if !ok {
					return nil, invalidRequest(method)
				}
				if req.Params == nil {
					req.Params = &mcp.ListPromptsParams{}
				}
				values, nextCursor, err := compiled.PagePrompts(req.Params.Cursor, c.pageSize)
				if err != nil {
					return nil, err
				}
				return &mcp.ListPromptsResult{CacheScope: "public", Prompts: values, NextCursor: nextCursor}, nil
			case "resources/list":
				req, ok := request.(*mcp.ListResourcesRequest)
				if !ok {
					return nil, invalidRequest(method)
				}
				if req.Params == nil {
					req.Params = &mcp.ListResourcesParams{}
				}
				values, nextCursor, err := compiled.PageResources(req.Params.Cursor, c.pageSize)
				if err != nil {
					return nil, err
				}
				return &mcp.ListResourcesResult{CacheScope: "public", Resources: values, NextCursor: nextCursor}, nil
			case "resources/templates/list":
				req, ok := request.(*mcp.ListResourceTemplatesRequest)
				if !ok {
					return nil, invalidRequest(method)
				}
				if req.Params == nil {
					req.Params = &mcp.ListResourceTemplatesParams{}
				}
				values, nextCursor, err := compiled.PageResourceTemplates(req.Params.Cursor, c.pageSize)
				if err != nil {
					return nil, err
				}
				return &mcp.ListResourceTemplatesResult{CacheScope: "public", ResourceTemplates: values, NextCursor: nextCursor}, nil
			case "tools/call":
				if req, ok := request.(*mcp.CallToolRequest); ok && cfg.DeferAuthorization && req.Params != nil && req.Params.Name == catalog.AuthorizationToolName {
					return normalizeCallToolResult(request, c.authorizationStatus(ctx, compiled), "")
				}
				return c.callTool(ctx, request, compiled)
			case "prompts/get":
				return c.getPrompt(ctx, request, compiled)
			case "resources/read":
				return c.readResource(ctx, request, compiled)
			default:
				return next(ctx, method, request)
			}
		}
		return func(ctx context.Context, method string, request mcp.Request) (mcp.Result, error) {
			result, err := handler(ctx, method, request)
			c.captureAuthorizationError(ctx, request, err)
			return result, err
		}
	}
}

// setupChanged reports deferred authorization completing, which keeps the configuration fingerprint.
func setupChanged(previous, current *catalog.Catalog) bool {
	return len(previous.PendingAuthorization()) > 0 != (len(current.PendingAuthorization()) > 0)
}

// notifySetupChanged reports the prompts and resources that a pending catalog hides.
// Tool changes are compared separately; a tools/list request must not suppress these.
func notifySetupChanged(server *mcp.Server) {
	notifyFeatureChanged(server, component.FeaturePrompts)
	notifyFeatureChanged(server, component.FeatureResources)
}

// catalogForRequest reuses a pending catalog this HTTP request already discovered;
// pending catalogs are not cached, so another Get would rediscover every component.
func (c *Composite) catalogForRequest(ctx context.Context, request mcp.Request) (*catalog.Catalog, string, error) {
	if extra := request.GetExtra(); extra != nil && extra.Header != nil {
		if selection, ok := c.requestConfigs.get(extra.Header.Get(privateConfigHeader)); ok && selection.pending != nil {
			return selection.pending, selection.pendingFingerprint, nil
		}
	}

	cfg := c.configForRequest(ctx, request)
	if call, ok := request.(*mcp.CallToolRequest); ok && call.Params != nil {
		cfg = c.requestCatalogConfig(cfg, "tools/call", call.Params.Name, call.Params.Arguments)
	}

	return c.registry.Get(ctx, cfg)
}

func (c *Composite) configForRequest(ctx context.Context, request mcp.Request) *config.Config {
	if extra := request.GetExtra(); extra != nil && extra.Header != nil {
		if selection, ok := c.requestConfigs.get(extra.Header.Get(privateConfigHeader)); ok {
			if selection.useDefault {
				return c.defaultConfig
			}
			return selection.config
		}
	}
	return effectiveConfig(ctx, c.defaultConfig)
}

func (c *Composite) callTool(ctx context.Context, request mcp.Request, compiled *catalog.Catalog) (mcp.Result, error) {
	req, ok := request.(*mcp.CallToolRequest)
	if !ok || req.Params == nil {
		return nil, invalidRequest("tools/call")
	}
	call, ok, err := compiled.ResolveToolCall(ctx, req.Params.Name, req.Params.Arguments)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, unknown("tool", req.Params.Name)
	}
	if call.Result != nil {
		return normalizeCallToolResult(request, call.Result, "")
	}
	route := *call.Route
	ctx = component.ContextWithToolCall(ctx, route.Tool, call.Arguments)
	params := &mcp.CallToolParams{
		Meta:           component.DownstreamMeta(req.Params.Meta),
		Name:           route.Tool.Name,
		Arguments:      call.Arguments,
		InputResponses: req.Params.InputResponses,
		RequestState:   req.Params.RequestState,
	}
	result, err := invoke(ctx, c, request, route.Component,
		func(invoker component.Invoker) (*mcp.CallToolResult, error) {
			return invoker.CallTool(ctx, route.Component, params)
		},
		func(runtime component.Runtime) (*mcp.CallToolResult, error) {
			return runtime.CallTool(ctx, params)
		}, route.Prefix)
	if err != nil {
		return nil, err
	}
	return normalizeCallToolResult(request, compiled.RewriteCallToolResult(route.Prefix, result), route.ProtocolVersion)
}

func (c *Composite) getPrompt(ctx context.Context, request mcp.Request, compiled *catalog.Catalog) (mcp.Result, error) {
	req, ok := request.(*mcp.GetPromptRequest)
	if !ok || req.Params == nil {
		return nil, invalidRequest("prompts/get")
	}
	route, ok := compiled.RoutePrompt(req.Params.Name)
	if !ok {
		return nil, unknown("prompt", req.Params.Name)
	}
	params := *req.Params
	params.Name = route.OriginalName
	params.Meta = component.DownstreamMeta(params.Meta)
	result, err := invoke(ctx, c, request, route.Component,
		func(invoker component.Invoker) (*mcp.GetPromptResult, error) {
			return invoker.GetPrompt(ctx, route.Component, &params)
		},
		func(runtime component.Runtime) (*mcp.GetPromptResult, error) {
			return runtime.GetPrompt(ctx, &params)
		}, route.Prefix)
	if err != nil {
		return nil, err
	}
	return normalizeGetPromptResult(request, compiled.RewriteGetPromptResult(route.Prefix, result))
}

func (c *Composite) readResource(ctx context.Context, request mcp.Request, compiled *catalog.Catalog) (mcp.Result, error) {
	req, ok := request.(*mcp.ReadResourceRequest)
	if !ok || req.Params == nil {
		return nil, invalidRequest("resources/read")
	}
	route, ok := compiled.RouteResource(req.Params.URI)
	if !ok {
		return nil, mcp.ResourceNotFoundError(req.Params.URI)
	}
	params := *req.Params
	params.URI = route.OriginalURI
	params.Meta = component.DownstreamMeta(params.Meta)
	result, err := invoke(ctx, c, request, route.Component,
		func(invoker component.Invoker) (*mcp.ReadResourceResult, error) {
			return invoker.ReadResource(ctx, route.Component, &params)
		},
		func(runtime component.Runtime) (*mcp.ReadResourceResult, error) {
			return runtime.ReadResource(ctx, &params)
		}, route.Prefix)
	if err != nil {
		return nil, err
	}
	return normalizeReadResourceResult(request, compiled.RewriteReadResourceResult(route.Prefix, result))
}

func (c *Composite) subscribe(ctx context.Context, req *mcp.SubscribeRequest) (err error) {
	defer func() { c.captureAuthorizationError(ctx, req, err) }()
	if req == nil || req.Params == nil {
		return invalidRequest("resources/subscribe")
	}
	compiled, _, err := c.catalogForRequest(ctx, req)
	if err != nil {
		return err
	}
	route, ok := compiled.RouteResource(req.Params.URI)
	if !ok {
		return mcp.ResourceNotFoundError(req.Params.URI)
	}
	params := *req.Params
	params.URI = route.OriginalURI
	params.Meta = component.DownstreamMeta(params.Meta)
	_, err = invoke(ctx, c, req, route.Component, func(invoker component.Invoker) (struct{}, error) {
		return struct{}{}, invoker.Subscribe(ctx, route.Component, &params)
	}, func(runtime component.Runtime) (struct{}, error) {
		return struct{}{}, runtime.Subscribe(ctx, &params)
	}, route.Prefix)
	return err
}

func (c *Composite) unsubscribe(ctx context.Context, req *mcp.UnsubscribeRequest) (err error) {
	defer func() { c.captureAuthorizationError(ctx, req, err) }()
	if req == nil || req.Params == nil {
		return invalidRequest("resources/unsubscribe")
	}
	compiled, _, err := c.catalogForRequest(ctx, req)
	if err != nil {
		return err
	}
	route, ok := compiled.RouteResource(req.Params.URI)
	if !ok {
		return mcp.ResourceNotFoundError(req.Params.URI)
	}
	params := *req.Params
	params.URI = route.OriginalURI
	params.Meta = component.DownstreamMeta(params.Meta)
	_, err = invoke(ctx, c, req, route.Component, func(invoker component.Invoker) (struct{}, error) {
		return struct{}{}, invoker.Unsubscribe(ctx, route.Component, &params)
	}, func(runtime component.Runtime) (struct{}, error) {
		return struct{}{}, runtime.Unsubscribe(ctx, &params)
	}, route.Prefix)
	return err
}

// invoke runs one component operation: on the frontend session's pooled
// runtime when the frontend is stateful; on a runtime shared by the caller's
// stateless requests when the request carries a caller key; otherwise on a
// fresh session. A pooled operation that failed with component.ErrRuntimeEnded
// never reached the component, so it is retried once on a replacement runtime.
func invoke[T any](ctx context.Context, c *Composite, request mcp.Request, server config.Server, stateless func(component.Invoker) (T, error), stateful func(component.Runtime) (T, error), prefix string) (T, error) {
	if frontend, ok := request.GetSession().(*mcp.ServerSession); ok && frontend.ID() != "" {
		frontendActivity := c.bindFrontendActivity(frontend)
		return withPooledRuntime(ctx, func() (component.Runtime, func(), error) {
			return c.acquireRuntime(ctx, request, frontend, server, prefix, frontendActivity)
		}, stateful)
	}
	if key, ok := c.sharedRuntimeKey(ctx, request, server); ok {
		result, err := withPooledRuntime(ctx, func() (component.Runtime, func(), error) {
			return c.sharedPool.Acquire(ctx, key, server, component.RuntimeOptions{
				IdleTimeout:          c.configForRequest(ctx, request).IdleTimeout,
				Callbacks:            component.Callbacks{Component: server.Name},
				DisableStandaloneSSE: true,
			})
		}, stateful)
		// A caller over its client identities runs the request on a fresh session, which ends with the request.
		if !errors.Is(err, component.ErrTooManyClientIdentities) {
			return result, err
		}
	}
	return stateless(c.factory)
}

// withPooledRuntime runs operation on an acquired runtime, retrying once on a
// replacement when the runtime ended before the operation reached the component.
func withPooledRuntime[T any](ctx context.Context, acquire func() (component.Runtime, func(), error), operation func(component.Runtime) (T, error)) (T, error) {
	for attempt := 0; ; attempt++ {
		runtime, release, err := acquire()
		if err != nil {
			var zero T
			return zero, err
		}
		result, err := operation(runtime)
		release()
		if attempt > 0 || !errors.Is(err, component.ErrRuntimeEnded) {
			return result, err
		}
		// Wait for the runtime to report its end, so Acquire replaces it.
		if done, ok := runtime.(component.DoneRuntime); ok {
			select {
			case <-done.Done():
			case <-ctx.Done():
				return result, err
			}
		}
	}
}

// sharedRuntimeKey returns the key of the runtime a stateless request may share with the caller's other
// stateless requests, and false when it must use a fresh session: the embedding application supplied no caller
// key, the component isn't HTTP, the request subscribes or unsubscribes, whose resource update stream a
// stateless frontend has nowhere to deliver, or the client's name and version are longer than
// maxSharedClientInfoBytes, which a pooled runtime's key would keep until it idles out.
func (c *Composite) sharedRuntimeKey(ctx context.Context, request mcp.Request, server config.Server) (component.SharedKey, bool) {
	caller, ok := CallerKeyFromContext(ctx)
	if !ok || server.URL == "" {
		return component.SharedKey{}, false
	}
	switch request.(type) {
	case *mcp.SubscribeRequest, *mcp.UnsubscribeRequest:
		return component.SharedKey{}, false
	}
	fingerprint, err := catalog.Fingerprint(c.runtimeConfigForRequest(ctx, request))
	if err != nil {
		return component.SharedKey{}, false
	}
	key := component.SharedKey{
		Caller:      caller,
		Fingerprint: fingerprint,
		Component:   server.Name,
	}
	key.ConfigID, _ = ConfigIDFromContext(ctx)
	if info := component.ClientInfoFromContext(ctx); info != nil {
		if len(info.Name)+len(info.Version) > maxSharedClientInfoBytes {
			return component.SharedKey{}, false
		}
		key.ClientName, key.ClientVersion = info.Name, info.Version
	}
	return key, true
}

// runtimeConfigForRequest returns the configuration a request's component runtimes are opened for. Discovery
// selection changes catalog contents, not the user's upstream session.
func (c *Composite) runtimeConfigForRequest(ctx context.Context, request mcp.Request) *config.Config {
	if extra := request.GetExtra(); extra != nil && extra.Header != nil {
		if selection, ok := c.requestConfigs.get(extra.Header.Get(privateConfigHeader)); ok && selection.runtimeConfig != nil {
			return selection.runtimeConfig
		}
	}
	return c.configForRequest(ctx, request)
}

func (c *Composite) acquireRuntime(ctx context.Context, request mcp.Request, frontend *mcp.ServerSession, server config.Server, prefix string, activity int) (component.Runtime, func(), error) {
	cfg := c.runtimeConfigForRequest(ctx, request)
	fingerprint, err := catalog.Fingerprint(cfg)
	if err != nil {
		return nil, nil, err
	}

	return c.pool.Acquire(ctx, frontend, fingerprint, server, c.runtimeOptions(frontend, cfg, fingerprint, server, prefix, activity))
}

func (c *Composite) runtimeOptions(frontend *mcp.ServerSession, cfg *config.Config, fingerprint string, server config.Server, prefix string, frontendActivity int) component.RuntimeOptions {
	return component.RuntimeOptions{
		IdleTimeout:      cfg.IdleTimeout,
		FrontendActivity: frontendActivity,
		Callbacks:        c.callbacksForComponent(frontend, cfg, fingerprint, server.Name, prefix),
		OnOpen: func() {
			c.bindings.bind(frontend, fingerprint, server.Name)
		},
		OnClose: func() {
			c.bindings.unbind(frontend, fingerprint, server.Name)
		},
	}
}

func invalidRequest(method string) error {
	return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "invalid " + method + " request"}
}

func unknown(family, identity string) error {
	return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: fmt.Sprintf("unknown %s %q", family, identity)}
}
