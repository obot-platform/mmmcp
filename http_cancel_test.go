package mmmcp_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp"
	"github.com/obot-platform/mmmcp/config"
)

type statusRecorder struct {
	http.ResponseWriter
	status int
}

// A stateless client cancels a call by closing its response stream; go-sdk's client also sends
// notifications/cancelled, which the composite accepts and ignores. The call, on the connection the caller's requests
// share, is still cancelled at the component.
func TestStatelessCancellationIsAcceptedAndStillCancels(t *testing.T) {
	started, cancelled := make(chan struct{}, 1), make(chan struct{}, 1)
	server := mcp.NewServer(&mcp.Implementation{Name: "c", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "block", InputSchema: map[string]any{"type": "object"}}, func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		started <- struct{}{}
		select {
		case <-ctx.Done():
			cancelled <- struct{}{}
		case <-time.After(10 * time.Second):
		}
		return &mcp.CallToolResult{}, nil
	})
	component := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil))
	t.Cleanup(component.Close)

	composite, err := mmmcp.New(t.Context(), &config.Config{}, mmmcp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = composite.Close() })
	cfg := &config.Config{RequestScopedDiscovery: true, Servers: []config.Server{{Name: "c", URL: component.URL}}}
	var (
		mu       sync.Mutex
		statuses []int
	)
	frontend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := mmmcp.ContextWithConfig(r.Context(), cfg)
		ctx = mmmcp.ContextWithConfigID(ctx, "id")
		ctx = mmmcp.ContextWithCallerKey(ctx, "caller")
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		composite.HTTPHandler().ServeHTTP(recorder, r.WithContext(ctx))
		if r.Header.Get("Mcp-Method") == "notifications/cancelled" {
			mu.Lock()
			statuses = append(statuses, recorder.status)
			mu.Unlock()
		}
	}))
	t.Cleanup(frontend.Close)

	session, err := mcp.NewClient(&mcp.Implementation{Name: "client", Version: "1"}, nil).Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: frontend.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	ctx, cancel := context.WithCancel(t.Context())
	go func() { <-started; cancel() }()
	if _, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "block"}); err == nil {
		t.Fatal("the cancelled call succeeded")
	}
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("the component's call was not cancelled")
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		got := append([]int(nil), statuses...)
		mu.Unlock()
		if len(got) > 0 {
			if got[0] != http.StatusAccepted {
				t.Fatalf("notifications/cancelled answered %v, want 202", got)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the client sent no notifications/cancelled")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Flush() {
	if flusher, ok := r.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}
