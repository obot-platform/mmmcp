package mmmcp_test

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp"
	"github.com/obot-platform/mmmcp/config"
	"github.com/obot-platform/mmmcp/testserver"
)

// A component must see the frontend's elicitation support, not the
// composite's: a server that gates a tool on user confirmation refuses the
// call when the client appears unable to confirm, and asks a client that can.
func TestCompositeForwardsFrontendElicitationCapability(t *testing.T) {
	tests := []struct {
		name            string
		protocolVersion string
		elicitation     bool
	}{
		{
			name:            "stateless frontend that supports elicitation",
			protocolVersion: "2026-07-28",
			elicitation:     true,
		},
		{
			name:            "stateless frontend without elicitation",
			protocolVersion: "2026-07-28",
			elicitation:     false,
		},
		{
			name:            "stateful frontend that supports elicitation",
			protocolVersion: "2025-11-25",
			elicitation:     true,
		},
		{
			name:            "stateful frontend without elicitation",
			protocolVersion: "2025-11-25",
			elicitation:     false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fixture := testserver.New(t, testserver.Options{Tools: []testserver.Tool{{
				Definition: &mcp.Tool{Name: "capabilities", InputSchema: map[string]any{"type": "object"}},
				Handler: func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					text := "no elicitation"
					if caps := req.ClientCapabilities(); caps != nil && caps.Elicitation != nil {
						text = "elicitation"
					}
					return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: text}}}, nil
				},
			}}})
			composite, err := mmmcp.New(t.Context(), &config.Config{Servers: []config.Server{{Name: "fixture", URL: fixture.URL}}}, mmmcp.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer composite.Close()
			frontend := httptest.NewServer(composite.HTTPHandler())
			defer frontend.Close()

			options := &mcp.ClientOptions{MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true}}
			if tt.elicitation {
				options.ElicitationHandler = func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
					return &mcp.ElicitResult{Action: "decline"}, nil
				}
			}
			client := mcp.NewClient(&mcp.Implementation{Name: "capabilities-test", Version: "test"}, options)
			session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: frontend.URL, HTTPClient: frontend.Client(), DisableStandaloneSSE: true}, &mcp.ClientSessionOptions{ProtocolVersion: tt.protocolVersion})
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()

			result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "capabilities"})
			if err != nil {
				t.Fatal(err)
			}
			want := "no elicitation"
			if tt.elicitation {
				want = "elicitation"
			}
			if got := result.Content[0].(*mcp.TextContent).Text; got != want {
				t.Fatalf("component saw %q, want %q", got, want)
			}
		})
	}
}
