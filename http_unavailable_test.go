package mmmcp_test

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/obot-platform/mmmcp"
	"github.com/obot-platform/mmmcp/component"
	"github.com/obot-platform/mmmcp/config"
)

// initializeThrough sends a raw initialize to a composite serving one component at upstream, the way Obot does.
func initializeThrough(t *testing.T, opts mmmcp.Options, upstream http.HandlerFunc) (int, string) {
	t.Helper()
	composite, err := mmmcp.New(t.Context(), &config.Config{}, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = composite.Close() })
	cfg := &config.Config{Servers: []config.Server{{Name: "deepwiki", URL: testHTTPServer(t, upstream).URL}}}
	handler := composite.HTTPHandler()
	frontend := testHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r.WithContext(mmmcp.ContextWithConfig(r.Context(), cfg)))
	}))

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, frontend.URL,
		strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	resp, err := frontend.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

func tunnelDown(w http.ResponseWriter, _ *http.Request) {
	http.Error(w, `tunnel "dev" is not connected`, http.StatusServiceUnavailable)
}

func TestFrontendReportsUnavailableComponentWithoutDetail(t *testing.T) {
	status, body := initializeThrough(t, mmmcp.Options{}, tunnelDown)
	if status != http.StatusServiceUnavailable || body != "component \"deepwiki\" unavailable: 503 Service Unavailable\n" {
		t.Fatalf("response = %d %q, want 503 without upstream detail", status, body)
	}
}

func TestFrontendUnavailableResponseHook(t *testing.T) {
	var got *component.UnavailableError
	status, _ := initializeThrough(t, mmmcp.Options{
		UnavailableResponse: func(w http.ResponseWriter, _ *http.Request, err *component.UnavailableError) {
			got = err
			http.Error(w, "custom", http.StatusTeapot)
		},
	}, tunnelDown)
	if status != http.StatusTeapot {
		t.Fatalf("status = %d, want the hook's %d", status, http.StatusTeapot)
	}
	if got == nil || got.Component != "deepwiki" || got.Detail != `tunnel "dev" is not connected` {
		t.Fatalf("hook received %+v", got)
	}
}

func TestFrontendKeepsAuthorizationChallenge(t *testing.T) {
	status, _ := initializeThrough(t, mmmcp.Options{}, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("WWW-Authenticate", `Bearer resource_metadata="https://mcp.example.com/.well-known/oauth-protected-resource"`)
		w.WriteHeader(http.StatusUnauthorized)
	})
	if status != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", status, http.StatusUnauthorized)
	}
}

// Errors reach MCP clients as JSON-RPC messages outside the 503 response, so they must not carry upstream bodies.
func TestResolveToolCallErrorOmitsUpstreamDetail(t *testing.T) {
	composite, err := mmmcp.New(t.Context(), &config.Config{}, mmmcp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = composite.Close() })
	cfg := &config.Config{Servers: []config.Server{{Name: "deepwiki", URL: testHTTPServer(t, http.HandlerFunc(tunnelDown)).URL}}}

	_, _, err = composite.ResolveToolCall(t.Context(), cfg, "deepwiki_tool", nil)
	if err == nil {
		t.Fatal("ResolveToolCall unexpectedly succeeded")
	}
	if strings.Contains(err.Error(), "tunnel") {
		t.Fatalf("error = %q, want no upstream detail", err)
	}
}
