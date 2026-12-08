package mmmcp_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp"
	"github.com/obot-platform/mmmcp/config"
)

// A catalog recompiled under the same fingerprint, as after an expiry or a refresh, is a different catalog: a stateful
// session's next request compares its tools with the ones it last saw, and tells its client when they changed. Nothing
// else notifies it here, because the component can't be watched.
func TestStatefulSessionSeesToolsOfARecompiledCatalog(t *testing.T) {
	component := mcp.NewServer(&mcp.Implementation{Name: "c", Version: "1"}, nil)
	addTool := func(name string) {
		component.AddTool(&mcp.Tool{Name: name, InputSchema: map[string]any{"type": "object"}}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{}, nil
		})
	}
	addTool("first")
	// A legacy component without a standalone stream can't be watched.
	componentHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return component }, nil)
	componentServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			http.Error(w, "no standalone stream", http.StatusMethodNotAllowed)
			return
		}
		componentHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(componentServer.Close)

	composite, err := mmmcp.New(t.Context(), &config.Config{Servers: []config.Server{{Name: "c", URL: componentServer.URL}}}, mmmcp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = composite.Close() })
	frontend := httptest.NewServer(composite.HTTPHandler())
	t.Cleanup(frontend.Close)

	changed := make(chan struct{}, 10)
	client := mcp.NewClient(&mcp.Implementation{Name: "client", Version: "1"}, &mcp.ClientOptions{
		ToolListChangedHandler: func(context.Context, *mcp.ToolListChangedRequest) { changed <- struct{}{} },
	})
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: frontend.URL, HTTPClient: frontend.Client()}, &mcp.ClientSessionOptions{ProtocolVersion: "2025-11-25"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	if session.ID() == "" {
		t.Fatal("the session is stateless; this test needs a stateful one")
	}
	if got := toolNames(t, session); !slices.Equal(got, []string{"first"}) {
		t.Fatalf("tools = %v, want [first]", got)
	}

	addTool("second")
	if err := composite.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-changed:
		t.Fatal("notified before the session's next request; something other than the recompiled catalog told it")
	case <-time.After(200 * time.Millisecond):
	}

	if _, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "first"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-changed:
	case <-time.After(5 * time.Second):
		t.Fatal("the session was not told that the recompiled catalog's tools changed")
	}
	if got := toolNames(t, session); !slices.Equal(got, []string{"first", "second"}) {
		t.Fatalf("tools after the change = %v, want [first second]", got)
	}
}
