package http_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/component"
	componenthttp "github.com/obot-platform/mmmcp/component/http"
	"github.com/obot-platform/mmmcp/config"
	"github.com/obot-platform/mmmcp/testserver"
	"golang.org/x/oauth2"
)

type staticOAuthHandler struct {
	token *oauth2.Token
}

func TestFactorySendsHeadersAndUsesFreshCallSessions(t *testing.T) {
	fixture := testserver.New(t, testserver.Options{
		Headers: map[string]string{"Authorization": "Bearer token"},
		Tools: []testserver.Tool{{
			Definition: &mcp.Tool{Name: "echo", InputSchema: map[string]any{"type": "object"}},
			Handler: func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(req.Params.Arguments)}}}, nil
			},
		}},
	})
	factory := componenthttp.NewFactory(componenthttp.FactoryOptions{})
	server := config.Server{Name: "fixture", URL: fixture.URL, Headers: map[string]string{"Authorization": "Bearer token"}}

	if _, err := factory.Discover(t.Context(), server); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		result, err := factory.CallTool(t.Context(), server, &mcp.CallToolParams{Name: "echo", Arguments: json.RawMessage(`{"value":1}`)})
		if err != nil {
			t.Fatal(err)
		}
		if got := result.Content[0].(*mcp.TextContent).Text; !strings.Contains(got, `"value":1`) {
			t.Fatalf("result text = %q", got)
		}
	}
	if got := fixture.Discoveries(); got != 3 {
		t.Fatalf("downstream sessions = %d, want 3 (discovery plus two calls)", got)
	}
}

func TestFactoryPassesSelectedRequestHeadersAndStaticHeadersWin(t *testing.T) {
	fixture := testserver.New(t, testserver.Options{
		Headers: map[string]string{
			"Authorization": "Bearer configured",
			"X-Tenant":      "tenant-a",
		},
		Tools: []testserver.Tool{{
			Definition: &mcp.Tool{Name: "echo", InputSchema: map[string]any{"type": "object"}},
			Handler: func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return &mcp.CallToolResult{}, nil
			},
		}},
	})
	factory := componenthttp.NewFactory(componenthttp.FactoryOptions{})
	server := config.Server{
		Name:               "fixture",
		URL:                fixture.URL,
		Headers:            map[string]string{"Authorization": "Bearer configured"},
		PassthroughHeaders: []string{"Authorization", "X-Tenant"},
	}
	headers := make(http.Header)
	headers.Set("Authorization", "Bearer incoming")
	headers.Set("X-Tenant", "tenant-a")
	ctx := component.ContextWithRequestHeaders(t.Context(), headers)

	if _, err := factory.CallTool(ctx, server, &mcp.CallToolParams{Name: "echo"}); err != nil {
		t.Fatal(err)
	}
}

func TestFactoryUsesComponentOAuthHandler(t *testing.T) {
	fixture := testserver.New(t, testserver.Options{
		Headers: map[string]string{"Authorization": "Bearer oauth-token"},
	})
	var providedFor config.Server
	provider := componenthttp.OAuthHandlerProviderFunc(func(_ context.Context, server config.Server) (auth.OAuthHandler, error) {
		providedFor = server
		return staticOAuthHandler{token: &oauth2.Token{AccessToken: "oauth-token"}}, nil
	})
	factory := componenthttp.NewFactory(componenthttp.FactoryOptions{OAuth: provider})
	server := config.Server{Name: "oauth fixture", URL: fixture.URL}

	if _, err := factory.Discover(t.Context(), server); err != nil {
		t.Fatal(err)
	}
	if providedFor.Name != server.Name || providedFor.URL != server.URL {
		t.Fatalf("provider server = %+v, want %+v", providedFor, server)
	}
}

func TestFactoryDiscoverSkipsUnadvertisedFeatureLists(t *testing.T) {
	server := mcp.NewServer(&mcp.Implementation{Name: "tools-only", Version: "1.0.0"}, nil)
	server.AddTool(&mcp.Tool{Name: "echo", InputSchema: map[string]any{"type": "object"}}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{}, nil
	})
	server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			switch method {
			case "prompts/list", "resources/list", "resources/templates/list":
				return nil, fmt.Errorf("%s is not implemented", method)
			}
			return next(ctx, method, req)
		}
	})
	upstream := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true}))
	defer upstream.Close()

	features, err := componenthttp.NewFactory(componenthttp.FactoryOptions{}).Discover(t.Context(), config.Server{Name: "fixture", URL: upstream.URL})
	if err != nil {
		t.Fatal(err)
	}
	if len(features.Tools) != 1 || features.Tools[0].Name != "echo" {
		t.Fatalf("tools = %+v, want [echo]", features.Tools)
	}
	if len(features.Prompts) != 0 {
		t.Fatalf("prompts = %+v, want none", features.Prompts)
	}
	if len(features.Resources) != 0 {
		t.Fatalf("resources = %+v, want none", features.Resources)
	}
	if len(features.ResourceTemplates) != 0 {
		t.Fatalf("resource templates = %+v, want none", features.ResourceTemplates)
	}
}

func TestFactoryDiscoverSkipsUnadvertisedTools(t *testing.T) {
	server := mcp.NewServer(&mcp.Implementation{Name: "prompts-only", Version: "1.0.0"}, nil)
	server.AddPrompt(&mcp.Prompt{Name: "greet"}, func(context.Context, *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		return &mcp.GetPromptResult{}, nil
	})
	server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			switch method {
			case "tools/list", "resources/list", "resources/templates/list":
				return nil, fmt.Errorf("%s is not implemented", method)
			}
			return next(ctx, method, req)
		}
	})
	upstream := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true}))
	defer upstream.Close()

	features, err := componenthttp.NewFactory(componenthttp.FactoryOptions{}).Discover(t.Context(), config.Server{Name: "fixture", URL: upstream.URL})
	if err != nil {
		t.Fatal(err)
	}
	if len(features.Tools) != 0 {
		t.Fatalf("tools = %+v, want none", features.Tools)
	}
	if len(features.Prompts) != 1 || features.Prompts[0].Name != "greet" {
		t.Fatalf("prompts = %+v, want [greet]", features.Prompts)
	}
}

func (h staticOAuthHandler) TokenSource(context.Context) (oauth2.TokenSource, error) {
	return oauth2.StaticTokenSource(h.token), nil
}

func (staticOAuthHandler) Authorize(context.Context, *http.Request, *http.Response) error {
	return nil
}

func discover(t *testing.T, url string) error {
	t.Helper()
	factory := componenthttp.NewFactory(componenthttp.FactoryOptions{})
	_, err := factory.Discover(t.Context(), config.Server{Name: "deepwiki", URL: url})
	if err == nil {
		t.Fatal("Discover unexpectedly succeeded")
	}
	return err
}

func TestDiscoverReportsUnavailableComponent(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		body       string
		wantDetail string
	}{
		{
			name:       "tunnel disconnected",
			status:     http.StatusServiceUnavailable,
			body:       `tunnel "dev" is not connected`,
			wantDetail: `tunnel "dev" is not connected`,
		},
		{
			name:       "excerpt is one bounded line",
			status:     http.StatusBadGateway,
			body:       strings.Repeat("xxxxxxxxx\n", 200),
			wantDetail: strings.Repeat("xxxxxxxxx ", 51)[:510] + "xx",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(tt.body))
			}))
			t.Cleanup(srv.Close)
			err := discover(t, srv.URL)
			var unavailable *component.UnavailableError
			if !errors.As(err, &unavailable) {
				t.Fatalf("error = %v, want an UnavailableError", err)
			}
			if unavailable.Component != "deepwiki" || unavailable.StatusCode != tt.status || unavailable.Detail != tt.wantDetail {
				t.Fatalf("UnavailableError = %+v", unavailable)
			}
		})
	}
}

func TestDiscoverDoesNotWaitForStreamingErrorBody(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("partial"))
		w.(http.Flusher).Flush()
		// Never finish the chunked body until the test ends.
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })

	start := time.Now()
	err := discover(t, srv.URL)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Discover took %v, want it not to wait for the body", elapsed)
	}
	var unavailable *component.UnavailableError
	if !errors.As(err, &unavailable) || unavailable.StatusCode != http.StatusServiceUnavailable || unavailable.Detail != "" {
		t.Fatalf("error = %v, want a 503 UnavailableError without detail", err)
	}
}

func TestDiscoverKeepsJSONRPCErrorBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"bad init"}}`))
	}))
	t.Cleanup(srv.Close)
	if err := discover(t, srv.URL); !strings.Contains(err.Error(), "bad init") {
		t.Fatalf("error = %v, want the JSON-RPC error the SDK read", err)
	}
}

func TestDiscoverReportsConnectionFailure(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	var unavailable *component.UnavailableError
	if err := discover(t, srv.URL); !errors.As(err, &unavailable) || unavailable.StatusCode != 0 || unavailable.Detail != "" {
		t.Fatalf("error = %v, want an UnavailableError with no response", err)
	}
}
