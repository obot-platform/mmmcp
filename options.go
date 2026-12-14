package mmmcp

import (
	"context"
	"log/slog"
	nethttp "net/http"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/component"
	"github.com/obot-platform/mmmcp/component/http"
	"github.com/obot-platform/mmmcp/storage"
)

const (
	defaultStatelessRuntimeIdleTimeout = 5 * time.Minute
	// maxSharedClientInfoBytes bounds the client name and version a shared runtime's key keeps. A request whose
	// client identity is longer runs on a session of its own.
	maxSharedClientInfoBytes = 256
)

// Options configures the composite runtime.
type Options struct {
	Logger     *slog.Logger
	HTTPClient *nethttp.Client

	// ClientInfo identifies mmmcp to downstream components. Nil uses mmmcp/dev.
	ClientInfo *mcp.Implementation
	// WatchHeaders are sent on every request of the streams that watch components for list changes, so a gateway
	// in front of a component can tell watching from use: for example, so that watching never wakes an idle server.
	WatchHeaders map[string]string

	// ForwardClientInfo forwards the frontend client identity to downstream components.
	// ClientInfo is used when the frontend identity is unavailable.
	ForwardClientInfo bool

	// OAuth supplies a component-specific OAuth handler for downstream HTTP clients.
	OAuth http.OAuthHandlerProvider

	// AuthorizationURLs supplies sign-in links for deferred component OAuth.
	// It runs with the current frontend request context, only while discovery needs authorization.
	AuthorizationURLs func(context.Context) ([]AuthorizationURL, error)

	// DSN selects the default event storage. An empty DSN selects SQLite.
	DSN string

	// AuthorizationResponse converts captured upstream challenges before response headers commit.
	AuthorizationResponse func(nethttp.ResponseWriter, *nethttp.Request, []*component.AuthorizationError)

	// UnavailableResponse writes the response when discovery fails because a component was unreachable or
	// answered with an error status. Nil writes 503 with the component's status but no upstream detail.
	UnavailableResponse func(nethttp.ResponseWriter, *nethttp.Request, *component.UnavailableError)

	// LookupEnv supplies the allow-listed baseline for command components.
	LookupEnv func(string) (string, bool)

	// CommandTerminateDuration controls each SDK command shutdown stage.
	CommandTerminateDuration time.Duration

	// PageSize limits each composite feature-list page. Zero returns a complete family.
	PageSize int

	// Storage controls SQL connection pools, data location, and event retention.
	Storage storage.Options

	// StatelessRuntimeIdleTimeout is how long a component connection that stateless requests share stays open
	// unused. Zero means five minutes. Requests share connections only when their context carries a caller key
	// (ContextWithCallerKey).
	StatelessRuntimeIdleTimeout time.Duration
}

// AuthorizationURL identifies a component sign-in link shown by the authorization tool.
type AuthorizationURL struct {
	Message string
	URL     string
}
