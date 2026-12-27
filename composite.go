// Package mmmcp combines configured MCP components behind one server.
package mmmcp

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/catalog"
	"github.com/obot-platform/mmmcp/component"
	componenthttp "github.com/obot-platform/mmmcp/component/http"
	componentstdio "github.com/obot-platform/mmmcp/component/stdio"
	"github.com/obot-platform/mmmcp/config"
	"github.com/obot-platform/mmmcp/storage"
)

const (
	implementationName    = "mmmcp"
	implementationVersion = "dev"
)

// Composite is a reusable composite MCP server.
type Composite struct {
	defaultConfig             *config.Config
	registry                  *catalog.Registry
	factory                   component.Factory
	pool                      *component.Pool
	sharedPool                *component.SharedPool
	pageSize                  int
	handler                   http.Handler
	requestConfigs            requestConfigRegistry
	activity                  httpActivityRegistry
	bindings                  frontendBindings
	toolSubscriptions         configToolSubscriptions
	catalogConfigs            catalogConfigs
	authorizationErrors       sync.Map
	stores                    *storage.Registry
	defaultStore              storage.Store
	events                    *storage.EventAdapter
	serverOptions             Options
	startedAt                 time.Time
	defaultCatalogFingerprint string
	catalogDegraded           atomic.Bool
	stdioMu                   sync.Mutex
	stdioCancels              map[uint64]context.CancelFunc
	stdioNext                 uint64
	stdioWG                   sync.WaitGroup
	shutdownCtx               context.Context
	shutdownCancel            context.CancelFunc
	httpMu                    sync.Mutex
	httpWG                    sync.WaitGroup
	closed                    atomic.Bool
}

type frontendIdentity struct {
	implementation mcp.Implementation
	instructions   string
}

type clientInfoProvider interface {
	ClientInfo() *mcp.Implementation
}

// New discovers the configured components and creates a composite server.
func New(ctx context.Context, cfg *config.Config, opts Options) (*Composite, error) {
	if cfg == nil {
		return nil, errors.New("mmmcp: nil config")
	}
	stores := storage.NewRegistry(opts.Storage)
	defaultStore, err := stores.Get(ctx, opts.DSN)
	if err != nil {
		_ = stores.Close()
		return nil, err
	}
	httpFactory := componenthttp.NewFactory(componenthttp.FactoryOptions{
		HTTPClient:   opts.HTTPClient,
		OAuth:        opts.OAuth,
		ClientInfo:   opts.ClientInfo,
		WatchHeaders: opts.WatchHeaders,
	})
	stdioFactory := componentstdio.NewFactory(componentstdio.Options{
		Logger:            opts.Logger,
		LookupEnv:         opts.LookupEnv,
		TerminateDuration: opts.CommandTerminateDuration,
		ClientInfo:        opts.ClientInfo,
	})
	factory := component.NewRoutingFactory(httpFactory, stdioFactory)
	c := &Composite{
		defaultConfig: cfg,
		factory:       factory,
		pageSize:      opts.PageSize,
		stores:        stores,
		defaultStore:  defaultStore,
		serverOptions: opts,
		startedAt:     time.Now(),
		stdioCancels:  make(map[uint64]context.CancelFunc),
	}
	// The hooks use only fields that are ready as zero values, so they may run during the first Get.
	c.registry = catalog.NewRegistryWithHooks(factory, catalog.Hooks{
		CallerKey: CallerKeyFromContext,
		OnChanged: c.notifyCatalogChanged,
		OnRemoved: c.catalogConfigs.remove,
	})
	_, defaultCatalogFingerprint, err := c.registry.Get(ctx, cfg)
	if err != nil {
		c.registry.Close()
		_ = factory.Close()
		_ = stores.Close()
		return nil, err
	}
	c.defaultCatalogFingerprint = defaultCatalogFingerprint
	c.pool = component.NewPool(factory)
	c.sharedPool = component.NewSharedPool(factory, cmp.Or(opts.StatelessRuntimeIdleTimeout, defaultStatelessRuntimeIdleTimeout))
	c.events = storage.NewEventAdapter(stores, func(ctx context.Context) string {
		return effectiveDSN(ctx, c.serverOptions.DSN)
	})
	c.shutdownCtx, c.shutdownCancel = context.WithCancel(context.Background())
	c.handler = c.newHTTPHandler(opts)
	return c, nil
}

// HTTPHandler returns the Streamable HTTP MCP, health, and readiness handler.
func (c *Composite) HTTPHandler() http.Handler { return c.handler }

// ResolveToolCall resolves a call against the same current catalog used by the
// frontend. Callers can use the result for policy checks before forwarding the
// request; the frontend resolves the call again before invoking a component.
func (c *Composite) ResolveToolCall(ctx context.Context, cfg *config.Config, name string, arguments json.RawMessage) (catalog.ResolvedToolCall, bool, error) {
	if c == nil || c.closed.Load() {
		return catalog.ResolvedToolCall{}, false, errors.New("mmmcp: composite server is closed")
	}

	cfg = c.requestCatalogConfig(cfg, "tools/call", name, arguments)
	compiled, _, err := c.registry.Get(ctx, cfg)
	if err != nil {
		return catalog.ResolvedToolCall{}, false, err
	}

	// The authorization tool is answered locally, like the frontend does.
	if cfg.DeferAuthorization && name == catalog.AuthorizationToolName {
		return catalog.ResolvedToolCall{Result: c.authorizationStatus(ctx, compiled)}, true, nil
	}

	return compiled.ResolveToolCall(ctx, name, arguments)
}

// Refresh recompiles the default configuration's immutable catalog.
func (c *Composite) Refresh(ctx context.Context) error {
	if c == nil || c.closed.Load() {
		return errors.New("mmmcp: composite server is closed")
	}
	_, _, err := c.registry.Refresh(ctx, c.defaultConfig)
	c.catalogDegraded.Store(err != nil)
	return err
}

// Close cancels active requests, closes frontend sessions, and releases component resources.
// It waits for admitted HTTP requests and session handlers to finish before closing storage.
func (c *Composite) Close() error {
	if c == nil || !c.closed.CompareAndSwap(false, true) {
		return nil
	}

	// Stop admission before waiting so initialization cannot outlive session cleanup.
	c.httpMu.Lock()
	c.shutdownCancel()
	c.httpMu.Unlock()

	c.stdioMu.Lock()
	for _, cancel := range c.stdioCancels {
		cancel()
	}
	c.stdioMu.Unlock()
	c.stdioWG.Wait()
	c.httpWG.Wait()
	frontendErr := c.bindings.close()

	c.registry.Close()
	return errors.Join(frontendErr, c.pool.Close(), c.sharedPool.Close(), c.factory.Close(), c.stores.Close())
}

func newFrontendServer(c *Composite, opts Options, identity frontendIdentity) *mcp.Server {
	server := mcp.NewServer(&identity.implementation, &mcp.ServerOptions{
		Instructions: identity.instructions,
		Logger:       opts.Logger,
		Capabilities: &mcp.ServerCapabilities{
			Tools:     &mcp.ToolCapabilities{ListChanged: true},
			Prompts:   &mcp.PromptCapabilities{ListChanged: true},
			Resources: &mcp.ResourceCapabilities{Subscribe: true, ListChanged: true},
			Logging:   &mcp.LoggingCapabilities{}, //nolint:staticcheck // Advertise logging to supported legacy MCP clients.
		},
		SubscribeHandler:   c.subscribe,
		UnsubscribeHandler: c.unsubscribe,
	})
	server.AddReceivingMiddleware(c.bindFrontendServer(server), c.forwardClientInfoMiddleware(), c.configMiddleware(), c.featureMiddleware(server))
	return server
}

func (c *Composite) forwardClientInfoMiddleware() mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, request mcp.Request) (mcp.Result, error) {
			if !c.serverOptions.ForwardClientInfo {
				return next(ctx, method, request)
			}
			if request, ok := request.(clientInfoProvider); ok {
				ctx = component.ContextWithClientInfo(ctx, request.ClientInfo())
			}
			return next(ctx, method, request)
		}
	}
}

func frontendImplementation(cfg *config.Config, discovered *catalog.Catalog) frontendIdentity {
	implementation := mcp.Implementation{Name: implementationName, Version: implementationVersion}
	if len(cfg.Servers) == 1 {
		if serverInfo := discovered.ServerInfo(); serverInfo != nil {
			implementation.Name = serverInfo.Name
			implementation.Version = serverInfo.Version
		}
	} else {
		implementation.Name = cmp.Or(cfg.Name, implementation.Name)
		implementation.Version = cmp.Or(cfg.Version, implementation.Version)
	}
	return frontendIdentity{implementation: implementation, instructions: discovered.Instructions()}
}
