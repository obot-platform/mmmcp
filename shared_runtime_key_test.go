package mmmcp

import (
	"context"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/component"
	"github.com/obot-platform/mmmcp/config"
)

func TestSharedRuntimeKey(t *testing.T) {
	httpServer := config.Server{Name: "comp", URL: "http://component.example/mcp"}
	withCaller := ContextWithConfigID(ContextWithCallerKey(context.Background(), "alice"), "config-1")
	withCaller = component.ContextWithClientInfo(withCaller, &mcp.Implementation{Name: "client", Version: "2"})

	tests := []struct {
		name    string
		ctx     context.Context
		request mcp.Request
		server  config.Server
		wantOK  bool
	}{
		{
			name:    "tool call with a caller key",
			ctx:     withCaller,
			request: &mcp.CallToolRequest{},
			server:  httpServer,
			wantOK:  true,
		},
		{
			name:    "no caller key",
			ctx:     context.Background(),
			request: &mcp.CallToolRequest{},
			server:  httpServer,
		},
		{
			name:    "command component",
			ctx:     withCaller,
			request: &mcp.CallToolRequest{},
			server:  config.Server{Name: "comp", Command: "component"},
		},
		{
			name:    "subscribe opens a stream a stateless frontend can't receive",
			ctx:     withCaller,
			request: &mcp.SubscribeRequest{},
			server:  httpServer,
		},
		{
			name:    "unsubscribe",
			ctx:     withCaller,
			request: &mcp.UnsubscribeRequest{},
			server:  httpServer,
		},
		{
			name:    "client identity too long to keep",
			ctx:     component.ContextWithClientInfo(withCaller, &mcp.Implementation{Name: strings.Repeat("x", maxSharedClientInfoBytes), Version: "2"}),
			request: &mcp.CallToolRequest{},
			server:  httpServer,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &Composite{defaultConfig: &config.Config{Servers: []config.Server{httpServer}}}
			key, ok := c.sharedRuntimeKey(tt.ctx, tt.request, tt.server)
			if ok != tt.wantOK {
				t.Fatalf("sharedRuntimeKey() ok = %v, want %v", ok, tt.wantOK)
			}
			if ok && (key.Caller != "alice" || key.Component != "comp" || key.Fingerprint == "" ||
				key.ConfigID != "config-1" || key.ClientName != "client" || key.ClientVersion != "2") {
				t.Fatalf("sharedRuntimeKey() = %+v, want the caller, component, fingerprint, config ID and client", key)
			}
		})
	}
}
