package mmmcp

import (
	"context"
	"errors"
	"net/http"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/component"
)

type frontendImplementationContextKey struct{}

func (c *Composite) newHTTPHandler(opts Options) http.Handler {
	getServer := func(r *http.Request) *mcp.Server {
		return newFrontendServer(c, opts, frontendImplementationFromContext(r.Context()))
	}
	stateless := mcp.NewStreamableHTTPHandler(getServer, &mcp.StreamableHTTPOptions{
		Stateless:                    true,
		JSONResponse:                 true,
		Logger:                       opts.Logger,
		PropagateRequestCancellation: true,
	})
	stateful := mcp.NewStreamableHTTPHandler(getServer, &mcp.StreamableHTTPOptions{
		JSONResponse: true,
		Logger:       opts.Logger,
		EventStore:   c.events,
	})
	dispatch := &httpDispatcher{
		stateless: stateless,
		stateful:  stateful,
	}
	bridged := c.configBridge(c.selectFrontendImplementation(c.trackHTTPActivity(dispatch)))
	mcpHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.httpMu.Lock()
		if c.closed.Load() {
			c.httpMu.Unlock()
			http.Error(w, "composite server is closed", http.StatusServiceUnavailable)

			return
		}
		c.httpWG.Add(1)
		c.httpMu.Unlock()
		defer c.httpWG.Done()

		// Cancel HTTP streams as well as method handlers when the composite closes.
		ctx, cancel := context.WithCancel(r.Context())
		stop := context.AfterFunc(c.shutdownCtx, cancel)
		defer func() {
			stop()
			cancel()
		}()
		r = r.WithContext(ctx)

		forwardedHeaders := r.Header.Clone()
		forwardedHeaders.Del(authorizationErrorCaptureHeader)
		r = r.WithContext(component.ContextWithRequestHeaders(r.Context(), forwardedHeaders))
		if r.Method == http.MethodPost && !isSubscriptionsListenRequest(r) {
			c.serveBufferedAuthorizationResponse(w, r, bridged)

			return
		}

		if r.Method == http.MethodGet {
			c.notifyCursorStream(r.Header.Get("Mcp-Session-Id"))
		}
		c.serveStreamingAuthorizationResponse(w, r, bridged)
	})

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			c.serveHealth(w, r)
		case "/readyz":
			c.serveReady(w, r)
		default:
			mcpHandler.ServeHTTP(w, r)
		}
	})
}

func (c *Composite) selectFrontendImplementation(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			next.ServeHTTP(w, r)
			return
		}
		cfg := effectiveConfig(r.Context(), c.defaultConfig)
		compiled, fingerprint, err := c.registry.Get(r.Context(), cfg)
		if err != nil {
			// Discovery stops at the first failing component, so there is at most one.
			unavailable, isUnavailable := errors.AsType[*component.UnavailableError](err)
			if logger := c.serverOptions.Logger; logger != nil {
				attrs := []any{"error", err}
				if isUnavailable && unavailable.Detail != "" {
					attrs = append(attrs, "detail", unavailable.Detail)
				}
				logger.ErrorContext(r.Context(), "resolving frontend identity", attrs...)
			}
			c.captureAuthorizationError(r.Context(), nil, err)
			if isUnavailable && len(component.AuthorizationErrors(err)) == 0 {
				if c.serverOptions.UnavailableResponse != nil {
					c.serverOptions.UnavailableResponse(w, r, unavailable)
					return
				}
				http.Error(w, unavailable.Error(), http.StatusServiceUnavailable)
				return
			}
			http.Error(w, "frontend identity unavailable", http.StatusInternalServerError)
			return
		}
		if len(compiled.PendingAuthorization()) > 0 {
			c.requestConfigs.setPending(r.Header.Get(privateConfigHeader), compiled, fingerprint)
		}
		implementation := frontendImplementation(cfg, compiled)
		ctx := context.WithValue(r.Context(), frontendImplementationContextKey{}, implementation)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func frontendImplementationFromContext(ctx context.Context) mcp.Implementation {
	if implementation, ok := ctx.Value(frontendImplementationContextKey{}).(mcp.Implementation); ok {
		return implementation
	}
	return mcp.Implementation{Name: implementationName, Version: implementationVersion}
}
