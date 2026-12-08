package http

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/component"
	"github.com/obot-platform/mmmcp/config"
	"golang.org/x/oauth2"
)

// tokenOAuth authenticates with a fixed token.
type tokenOAuth string

// watchEvents collects what a watch stream reports.
type watchEvents struct {
	acked   chan component.ListChangedFamilies
	changed chan component.FeatureFamily
}

func (t tokenOAuth) OAuthHandler(context.Context, config.Server) (auth.OAuthHandler, error) {
	return t, nil
}

func (t tokenOAuth) TokenSource(context.Context) (oauth2.TokenSource, error) {
	return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: string(t)}), nil
}

func (tokenOAuth) Authorize(context.Context, *http.Request, *http.Response) error {
	return errors.New("unauthorized")
}

func newWatchEvents() *watchEvents {
	return &watchEvents{acked: make(chan component.ListChangedFamilies, 10), changed: make(chan component.FeatureFamily, 10)}
}

func (e *watchEvents) handler() component.WatchHandler {
	return component.WatchHandler{
		Acknowledged: func(acked component.ListChangedFamilies) { e.acked <- acked },
		Changed:      func(family component.FeatureFamily) { e.changed <- family },
	}
}

func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// listTTL makes a server answer list requests with the given ttlMs.
func listTTL(ttls map[string]int) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			result, err := next(ctx, method, req)
			ttl, ok := ttls[method]
			if !ok || err != nil {
				return result, err
			}
			switch result := result.(type) {
			case *mcp.ListToolsResult:
				result.TTLMs = ttl
			case *mcp.ListPromptsResult:
				result.TTLMs = ttl
			}
			return result, err
		}
	}
}

// newWatchedServer returns a component, its server, the headers of its last listen request, and the X-Watch header of
// every request it received.
func newWatchedServer(t *testing.T, stateless bool) (*mcp.Server, *httptest.Server, *http.Header, func() []string) {
	t.Helper()
	server := mcp.NewServer(&mcp.Implementation{Name: "watched", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "echo", InputSchema: map[string]any{"type": "object"}}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{}, nil
	})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: stateless})
	var (
		mu     sync.Mutex
		listen http.Header
		marks  []string
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if r.Header.Get("Mcp-Method") == "subscriptions/listen" {
			listen = r.Header.Clone()
		}
		marks = append(marks, r.Header.Get("X-Watch"))
		mu.Unlock()
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	return server, ts, &listen, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(marks)
	}
}

func TestDiscoverRecordsTTLAndListChanged(t *testing.T) {
	tests := []struct {
		name string
		ttls map[string]int
		want time.Duration
	}{
		{
			name: "none given",
			want: 0,
		},
		{
			name: "smallest of every list",
			ttls: map[string]int{"tools/list": 5000, "prompts/list": 2000},
			want: 2 * time.Second,
		},
		{
			name: "negative counts as zero",
			ttls: map[string]int{"tools/list": -5, "prompts/list": 2000},
			want: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server, ts, _, _ := newWatchedServer(t, true)
			server.AddPrompt(&mcp.Prompt{Name: "greet"}, func(context.Context, *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
				return &mcp.GetPromptResult{}, nil
			})
			server.AddReceivingMiddleware(listTTL(tt.ttls))

			features, err := NewFactory(FactoryOptions{}).Discover(t.Context(), config.Server{Name: "watched", URL: ts.URL})
			if err != nil {
				t.Fatal(err)
			}
			if features.TTL != tt.want {
				t.Errorf("TTL = %s, want %s", features.TTL, tt.want)
			}
			if want := (component.ListChangedFamilies{Tools: true, Prompts: true}); features.ListChanged != want {
				t.Errorf("ListChanged = %+v, want %+v", features.ListChanged, want)
			}
		})
	}
}

func TestWatchListensForListChanges(t *testing.T) {
	server, ts, listenHeaders, _ := newWatchedServer(t, true)
	factory := NewFactory(FactoryOptions{OAuth: tokenOAuth("token"), WatchHeaders: map[string]string{"X-Watch": "yes"}})
	target := config.Server{Name: "watched", URL: ts.URL, PassthroughHeaders: []string{"X-Tenant"}}
	features, err := factory.Discover(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	if features.ProtocolVersion < listenProtocolVersion {
		t.Fatalf("protocol = %s, want one with subscriptions/listen", features.ProtocolVersion)
	}

	ctx, cancel := context.WithCancel(component.ContextWithRequestHeaders(t.Context(), http.Header{"X-Tenant": {"tenant-a"}}))
	stream, err := factory.NewWatch(ctx, target, features.ProtocolVersion, features.ListChanged)
	if err != nil {
		t.Fatal(err)
	}
	events := newWatchEvents()
	ended := make(chan error, 1)
	go func() { ended <- stream(ctx, events.handler()) }()

	if acked := receive(t, events.acked, "the acknowledgement"); !acked.Tools {
		t.Fatalf("acknowledged %+v, want tools", acked)
	}
	server.AddTool(&mcp.Tool{Name: "added", InputSchema: map[string]any{"type": "object"}}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{}, nil
	})
	if family := receive(t, events.changed, "tools/list_changed"); family != component.FeatureTools {
		t.Fatalf("changed %s, want tools", family)
	}

	for name, want := range map[string]string{
		"Authorization":        "Bearer token",
		"Mcp-Method":           "subscriptions/listen",
		"Mcp-Protocol-Version": features.ProtocolVersion,
		"X-Tenant":             "tenant-a",
		"X-Watch":              "yes",
	} {
		if got := listenHeaders.Get(name); got != want {
			t.Errorf("listen request %s = %q, want %q", name, got, want)
		}
	}

	cancel()
	if err := receive(t, ended, "the stream to end"); !errors.Is(err, context.Canceled) {
		t.Fatalf("stream after cancel = %v, want context.Canceled", err)
	}
}

func TestWatchListenOutcomes(t *testing.T) {
	ack := func(id, notifications string) string {
		return fmt.Sprintf("event: message\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/subscriptions/acknowledged\",\"params\":{\"_meta\":{%q:%s},\"notifications\":%s}}\n\n",
			mcp.MetaKeySubscriptionID, id, notifications)
	}
	changed := func(id, family string) string {
		return fmt.Sprintf("data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/%s/list_changed\",\"params\":{\"_meta\":{%q:%s}}}\n\n",
			family, mcp.MetaKeySubscriptionID, id)
	}

	tests := []struct {
		name        string
		status      int
		contentType string
		body        func(id string) string
		wantErr     func(error) bool
		wantChanged []component.FeatureFamily
	}{
		{
			name:    "unauthorized",
			status:  http.StatusUnauthorized,
			body:    func(string) string { return "" },
			wantErr: isAuthorizationError,
		},
		{
			name:    "forbidden without a challenge",
			status:  http.StatusForbidden,
			body:    func(string) string { return "" },
			wantErr: isAuthorizationError,
		},
		{
			name:    "not found",
			status:  http.StatusNotFound,
			body:    func(string) string { return "" },
			wantErr: isUnsupported,
		},
		{
			name:    "method not allowed",
			status:  http.StatusMethodNotAllowed,
			body:    func(string) string { return "" },
			wantErr: isUnsupported,
		},
		{
			name:        "method not found",
			status:      http.StatusOK,
			contentType: "application/json",
			body: func(id string) string {
				return `{"jsonrpc":"2.0","id":` + id + `,"error":{"code":-32601,"message":"no"}}`
			},
			wantErr: isUnsupported,
		},
		{
			name:    "unavailable",
			status:  http.StatusServiceUnavailable,
			body:    func(string) string { return "" },
			wantErr: func(err error) bool { return err != nil && !isUnsupported(err) && !isAuthorizationError(err) },
		},
		{
			name:        "nothing acknowledged",
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        func(id string) string { return ack(id, `{}`) },
			wantErr:     isUnsupported,
		},
		{
			name:        "notification before the acknowledgement",
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        func(id string) string { return changed(id, "tools") },
			wantErr:     func(err error) bool { return err != nil && strings.Contains(err.Error(), "before the acknowledgement") },
		},
		{
			name:        "graceful close ignoring comments and other subscriptions",
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body: func(id string) string {
				return ": keepalive\n\n" + ack(id, `{"toolsListChanged":true}`) + changed("999999", "tools") + ": keepalive\n\n" +
					changed(id, "tools") + "data: {\"jsonrpc\":\"2.0\",\"id\":" + id + ",\"result\":{}}\n\n"
			},
			wantErr:     func(err error) bool { return errors.Is(err, errStreamEnded) },
			wantChanged: []component.FeatureFamily{component.FeatureTools},
		},
		{
			name:        "end of stream",
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        func(id string) string { return ack(id, `{"toolsListChanged":true}`) },
			wantErr:     func(err error) bool { return errors.Is(err, io.EOF) },
		},
		{
			name:        "oversized event",
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body: func(id string) string {
				return ack(id, `{"toolsListChanged":true}`) + "data: " + strings.Repeat("x", maxListenEventSize) + "\n\n"
			},
			wantErr: func(err error) bool { return err != nil && strings.Contains(err.Error(), "larger than") },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request struct {
					ID json.RawMessage `json:"id"`
				}
				_ = json.NewDecoder(r.Body).Decode(&request)
				if tt.contentType != "" {
					w.Header().Set("Content-Type", tt.contentType)
				}
				w.WriteHeader(tt.status)
				_, _ = io.WriteString(w, tt.body(string(request.ID)))
			}))
			t.Cleanup(ts.Close)

			stream, err := NewFactory(FactoryOptions{}).NewWatch(t.Context(), config.Server{Name: "scripted", URL: ts.URL}, listenProtocolVersion, component.ListChangedFamilies{Tools: true})
			if err != nil {
				t.Fatal(err)
			}
			events := newWatchEvents()
			err = stream(t.Context(), events.handler())
			if !tt.wantErr(err) {
				t.Fatalf("stream error = %v", err)
			}
			close(events.changed)
			var got []component.FeatureFamily
			for family := range events.changed {
				got = append(got, family)
			}
			if fmt.Sprint(got) != fmt.Sprint(tt.wantChanged) {
				t.Errorf("changed = %v, want %v", got, tt.wantChanged)
			}
		})
	}
}

func TestWatchStandaloneStream(t *testing.T) {
	server, ts, _, marks := newWatchedServer(t, false)
	factory := NewFactory(FactoryOptions{WatchHeaders: map[string]string{"X-Watch": "yes"}})
	target := config.Server{Name: "legacy", URL: ts.URL}
	features, err := factory.Discover(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	discovery := len(marks())
	if features.ProtocolVersion >= listenProtocolVersion {
		t.Fatalf("protocol = %s, want one without subscriptions/listen", features.ProtocolVersion)
	}

	stream, err := factory.NewWatch(t.Context(), target, features.ProtocolVersion, features.ListChanged)
	if err != nil {
		t.Fatal(err)
	}
	events := newWatchEvents()
	ended := make(chan error, 1)
	go func() { ended <- stream(t.Context(), events.handler()) }()

	if acked := receive(t, events.acked, "the stream to open"); acked != features.ListChanged {
		t.Fatalf("acknowledged %+v, want the declared %+v", acked, features.ListChanged)
	}
	server.AddTool(&mcp.Tool{Name: "added", InputSchema: map[string]any{"type": "object"}}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{}, nil
	})
	if family := receive(t, events.changed, "tools/list_changed"); family != component.FeatureTools {
		t.Fatalf("changed %s, want tools", family)
	}
	// Only the watch session's requests are marked.
	for i, mark := range marks() {
		if want := map[bool]string{true: "", false: "yes"}[i < discovery]; mark != want {
			t.Fatalf("request %d X-Watch = %q, want %q", i, mark, want)
		}
	}

	// The component ending the session ends the watch.
	for session := range server.Sessions() {
		_ = session.Close()
	}
	if err := receive(t, ended, "the stream to end"); err == nil {
		t.Fatal("stream ended without an error")
	}
}

func TestWatchStandaloneStreamRefused(t *testing.T) {
	_, ts, _, _ := newWatchedServer(t, false)
	refusing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		ts.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(refusing.Close)

	stream, err := NewFactory(FactoryOptions{}).NewWatch(t.Context(), config.Server{Name: "legacy", URL: refusing.URL}, "2025-11-25", component.ListChangedFamilies{Tools: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := stream(t.Context(), newWatchEvents().handler()); !isUnsupported(err) {
		t.Fatalf("stream error = %v, want ErrWatchUnsupported", err)
	}
}

func isUnsupported(err error) bool {
	return errors.Is(err, component.ErrWatchUnsupported)
}

func isAuthorizationError(err error) bool {
	_, ok := errors.AsType[*component.AuthorizationError](err)
	return ok
}
