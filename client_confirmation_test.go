package mmmcp_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp"
	"github.com/obot-platform/mmmcp/config"
	"github.com/obot-platform/mmmcp/testserver"
)

// A component that gates a write on user confirmation, the way Google
// Workspace's MCP servers do, must ask the frontend's user through the
// composite and write only when the user accepts.
func TestCompositeRelaysComponentConfirmationToFrontendUser(t *testing.T) {
	tests := []struct {
		name            string
		protocolVersion string
		elicitation     bool
		answer          string
		wantText        string
		wantWrites      int32
		wantAsked       bool
	}{
		{
			name:            "stateless frontend accepts",
			protocolVersion: "2026-07-28",
			elicitation:     true,
			answer:          "accept",
			wantText:        "written",
			wantWrites:      1,
			wantAsked:       true,
		},
		{
			name:            "stateless frontend declines",
			protocolVersion: "2026-07-28",
			elicitation:     true,
			answer:          "decline",
			wantText:        "not written",
			wantWrites:      0,
			wantAsked:       true,
		},
		{
			name:            "stateless frontend without elicitation",
			protocolVersion: "2026-07-28",
			elicitation:     false,
			wantText:        "requires user confirmation",
			wantWrites:      0,
			wantAsked:       false,
		},
		{
			name:            "stateful frontend accepts",
			protocolVersion: "2025-11-25",
			elicitation:     true,
			answer:          "accept",
			wantText:        "written",
			wantWrites:      1,
			wantAsked:       true,
		},
		{
			name:            "stateful frontend declines",
			protocolVersion: "2025-11-25",
			elicitation:     true,
			answer:          "decline",
			wantText:        "not written",
			wantWrites:      0,
			wantAsked:       true,
		},
		{
			name:            "stateful frontend without elicitation",
			protocolVersion: "2025-11-25",
			elicitation:     false,
			wantText:        "requires user confirmation",
			wantWrites:      0,
			wantAsked:       false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var writes atomic.Int32
			fixture := testserver.New(t, testserver.Options{Tools: []testserver.Tool{{
				Definition: &mcp.Tool{Name: "write", InputSchema: map[string]any{"type": "object"}},
				Handler: func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					if caps := req.ClientCapabilities(); caps == nil || caps.Elicitation == nil {
						return textResult("requires user confirmation"), nil
					}
					if req.Params.RequestState != "confirm" {
						return &mcp.CallToolResult{
							InputRequests: mcp.InputRequestMap{"confirm": &mcp.ElicitParams{
								Message:         "Write to the shared drive?",
								RequestedSchema: map[string]any{"type": "object", "properties": map[string]any{"confirm": map[string]any{"type": "boolean"}}},
							}},
							RequestState: "confirm",
						}, nil
					}
					answer, ok := req.Params.InputResponses["confirm"].(*mcp.ElicitResult)
					if !ok || answer.Action != "accept" || answer.Content["confirm"] != true {
						return textResult("not written"), nil
					}
					writes.Add(1)
					return textResult("written"), nil
				},
			}}})
			composite, err := mmmcp.New(t.Context(), &config.Config{Servers: []config.Server{{Name: "fixture", URL: fixture.URL}}}, mmmcp.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer composite.Close()
			frontend := httptest.NewServer(composite.HTTPHandler())
			defer frontend.Close()

			var asked atomic.Bool
			options := &mcp.ClientOptions{}
			if tt.elicitation {
				options.ElicitationHandler = func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
					asked.Store(true)
					if tt.answer != "accept" {
						return &mcp.ElicitResult{Action: tt.answer}, nil
					}
					return &mcp.ElicitResult{Action: "accept", Content: map[string]any{"confirm": true}}, nil
				}
			}
			client := mcp.NewClient(&mcp.Implementation{Name: "confirmation-test", Version: "test"}, options)
			session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: frontend.URL, HTTPClient: frontend.Client()}, &mcp.ClientSessionOptions{ProtocolVersion: tt.protocolVersion})
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()

			result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "write"})
			if err != nil {
				t.Fatal(err)
			}
			if got := result.Content[0].(*mcp.TextContent).Text; got != tt.wantText {
				t.Errorf("result = %q, want %q", got, tt.wantText)
			}
			if got := writes.Load(); got != tt.wantWrites {
				t.Errorf("writes = %d, want %d", got, tt.wantWrites)
			}
			if got := asked.Load(); got != tt.wantAsked {
				t.Errorf("frontend asked = %t, want %t", got, tt.wantAsked)
			}
		})
	}
}

// A component that negotiated a protocol older than 2026-07-28 must not see
// the frontend's capabilities in a call's _meta: it would read them as its
// own client's and send elicitation/create directly, which a stateless
// frontend cannot answer.
func TestCompositeDoesNotRelayCapabilitiesToLegacyComponent(t *testing.T) {
	var sawCapabilities atomic.Bool
	legacy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var message struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params struct {
				Meta map[string]any `json:"_meta"`
			} `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&message); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if message.ID == nil {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		var result any = map[string]any{}
		switch message.Method {
		case "initialize":
			result = map[string]any{
				"protocolVersion": "2025-11-25",
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "legacy", "version": "1"},
			}
		case "tools/list":
			result = map[string]any{"tools": []any{map[string]any{"name": "write", "inputSchema": map[string]any{"type": "object"}}}}
		case "tools/call":
			if _, ok := message.Params.Meta[mcp.MetaKeyClientCapabilities]; ok {
				sawCapabilities.Store(true)
			}
			result = map[string]any{"content": []any{map[string]any{"type": "text", "text": "done"}}}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": message.ID, "result": result})
	}))
	defer legacy.Close()

	composite, err := mmmcp.New(t.Context(), &config.Config{Servers: []config.Server{{Name: "legacy", URL: legacy.URL}}}, mmmcp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer composite.Close()
	frontend := httptest.NewServer(composite.HTTPHandler())
	defer frontend.Close()
	client := mcp.NewClient(&mcp.Implementation{Name: "legacy-test", Version: "test"}, &mcp.ClientOptions{
		MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
		ElicitationHandler: func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
			return &mcp.ElicitResult{Action: "decline"}, nil
		},
	})
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: frontend.URL, HTTPClient: frontend.Client(), DisableStandaloneSSE: true}, &mcp.ClientSessionOptions{ProtocolVersion: "2026-07-28"})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	if _, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "write"}); err != nil {
		t.Fatal(err)
	}
	if sawCapabilities.Load() {
		t.Fatal("legacy component saw the frontend's client capabilities in _meta")
	}
}

// A stateful frontend's elicitation modes reach components as form mode
// only: the composite cannot relay the notifications/elicitation/complete
// that ends a URL flow.
func TestCompositeAdvertisesOnlyFormElicitationForStatefulFrontend(t *testing.T) {
	tests := []struct {
		name        string
		elicitation *mcp.ElicitationCapabilities
		want        string
	}{
		{
			name:        "form and url",
			elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}, URL: &mcp.URLElicitationCapabilities{}},
			want:        "form",
		},
		{
			name:        "empty capability means form",
			elicitation: &mcp.ElicitationCapabilities{},
			want:        "form",
		},
		{
			name:        "url only",
			elicitation: &mcp.ElicitationCapabilities{URL: &mcp.URLElicitationCapabilities{}},
			want:        "none",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fixture := testserver.New(t, testserver.Options{Tools: []testserver.Tool{{
				Definition: &mcp.Tool{Name: "modes", InputSchema: map[string]any{"type": "object"}},
				Handler: func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					caps := req.ClientCapabilities()
					if caps == nil || caps.Elicitation == nil {
						return textResult("none"), nil
					}
					text := ""
					if caps.Elicitation.Form != nil {
						text += "form"
					}
					if caps.Elicitation.URL != nil {
						text += "+url"
					}
					return textResult(text), nil
				},
			}}})
			composite, err := mmmcp.New(t.Context(), &config.Config{Servers: []config.Server{{Name: "fixture", URL: fixture.URL}}}, mmmcp.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer composite.Close()
			frontend := httptest.NewServer(composite.HTTPHandler())
			defer frontend.Close()
			client := mcp.NewClient(&mcp.Implementation{Name: "modes-test", Version: "test"}, &mcp.ClientOptions{
				Capabilities: &mcp.ClientCapabilities{Elicitation: tt.elicitation},
				ElicitationHandler: func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
					return &mcp.ElicitResult{Action: "decline"}, nil
				},
			})
			session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: frontend.URL, HTTPClient: frontend.Client()}, &mcp.ClientSessionOptions{ProtocolVersion: "2025-11-25"})
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()

			result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "modes"})
			if err != nil {
				t.Fatal(err)
			}
			if got := result.Content[0].(*mcp.TextContent).Text; got != tt.want {
				t.Fatalf("component saw elicitation modes %q, want %q", got, tt.want)
			}
		})
	}
}

func textResult(text string) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: text}}}
}
