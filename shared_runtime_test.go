package mmmcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp"
	"github.com/obot-platform/mmmcp/component"
	componenthttp "github.com/obot-platform/mmmcp/component/http"
	"github.com/obot-platform/mmmcp/config"
	"golang.org/x/oauth2"
)

const (
	callerHeader = "X-Test-Caller"
)

// countingComponent is a component that records every HTTP request it receives.
type countingComponent struct {
	URL string

	mu       sync.Mutex
	requests []componentRequest
	// sessions are the session IDs the component has seen, and reaped those it forgot: it answers requests on them
	// with 404, as a component that reaps idle sessions does.
	sessions map[string]bool
	reaped   map[string]bool
	// waiting receives a value when a call to the wait tool starts.
	waiting chan struct{}
}

type componentRequest struct {
	httpMethod    string
	rpcMethod     string
	authorization string
	passthrough   string
	clientName    string
}

type staticTokenHandler struct{ token string }

type sharedRuntimeFixture struct {
	component *countingComponent
	frontend  *httptest.Server
}

// headerTransport adds fixed headers, and a per-request X-Passthrough header from the request context.
type headerTransport struct {
	headers http.Header
}

type passthroughKey struct{}

func newCountingComponent(t *testing.T, stateless bool) *countingComponent {
	t.Helper()

	c := &countingComponent{sessions: map[string]bool{}, reaped: map[string]bool{}, waiting: make(chan struct{}, 1)}
	server := mcp.NewServer(&mcp.Implementation{Name: "counting", Version: "1"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "echo", InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest, map[string]any) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil, nil
		})
	mcp.AddTool(server, &mcp.Tool{Name: "wait", InputSchema: map[string]any{"type": "object"}},
		func(ctx context.Context, _ *mcp.CallToolRequest, _ map[string]any) (*mcp.CallToolResult, any, error) {
			c.waiting <- struct{}{}
			<-ctx.Done()
			return nil, nil, ctx.Err()
		})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server },
		&mcp.StreamableHTTPOptions{Stateless: stateless})

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req := componentRequest{
			httpMethod:    r.Method,
			rpcMethod:     "-",
			authorization: r.Header.Get("Authorization"),
			passthrough:   r.Header.Get("X-Passthrough"),
		}
		if r.Method == http.MethodPost {
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			var msg struct {
				Method string `json:"method"`
				Params struct {
					ClientInfo *mcp.Implementation `json:"clientInfo"`
					Meta       map[string]any      `json:"_meta"`
				} `json:"params"`
			}
			_ = json.Unmarshal(body, &msg)
			req.rpcMethod = msg.Method
			if msg.Params.ClientInfo != nil {
				req.clientName = msg.Params.ClientInfo.Name
			} else if info, ok := msg.Params.Meta[mcp.MetaKeyClientInfo].(map[string]any); ok {
				req.clientName, _ = info["name"].(string)
			}
		}
		sessionID := r.Header.Get("Mcp-Session-Id")
		c.mu.Lock()
		c.requests = append(c.requests, req)
		if sessionID != "" {
			c.sessions[sessionID] = true
		}
		reaped := c.reaped[sessionID]
		c.mu.Unlock()
		if reaped {
			http.Error(w, "session not found", http.StatusNotFound)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	c.URL = ts.URL
	return c
}

func (c *countingComponent) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requests = nil
}

// reapSessions forgets every session the component has seen so far.
func (c *countingComponent) reapSessions() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id := range c.sessions {
		c.reaped[id] = true
	}
}

func (c *countingComponent) snapshot() []componentRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]componentRequest(nil), c.requests...)
}

// counts returns the number of requests per "HTTP-method rpc-method".
func (c *countingComponent) counts() map[string]int {
	counts := map[string]int{}
	for _, req := range c.snapshot() {
		counts[req.httpMethod+" "+req.rpcMethod]++
	}
	return counts
}

// callerTokenOAuth authenticates each component connection as the caller named by the request that opened it,
// the way an embedding application derives component credentials from the frontend request.
func callerTokenOAuth() componenthttp.OAuthHandlerProvider {
	return componenthttp.OAuthHandlerProviderFunc(func(ctx context.Context, _ config.Server) (auth.OAuthHandler, error) {
		caller := component.RequestHeadersFromContext(ctx).Get(callerHeader)
		return staticTokenHandler{token: "token-" + caller}, nil
	})
}

func (h staticTokenHandler) TokenSource(context.Context) (oauth2.TokenSource, error) {
	return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: h.token}), nil
}

func (staticTokenHandler) Authorize(context.Context, *http.Request, *http.Response) error {
	return errors.New("unauthorized")
}

// newSharedRuntimeFixture starts a composite with one component, behind a frontend that attaches the caller key
// named by each request's caller header, as an embedding application would. withCallerKey false attaches none.
func newSharedRuntimeFixture(t *testing.T, stateless, withCallerKey bool) *sharedRuntimeFixture {
	t.Helper()

	comp := newCountingComponent(t, stateless)
	cfg := &config.Config{Servers: []config.Server{{
		Name:               "comp",
		Prefix:             "comp",
		URL:                comp.URL,
		PassthroughHeaders: []string{"X-Passthrough", callerHeader},
	}}}
	composite, err := mmmcp.New(t.Context(), cfg, mmmcp.Options{
		OAuth:             callerTokenOAuth(),
		ForwardClientInfo: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = composite.Close() })

	frontend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if caller := r.Header.Get(callerHeader); withCallerKey && caller != "" {
			r = r.WithContext(mmmcp.ContextWithCallerKey(r.Context(), caller))
		}
		composite.HTTPHandler().ServeHTTP(w, r)
	}))
	t.Cleanup(frontend.Close)

	return &sharedRuntimeFixture{component: comp, frontend: frontend}
}

func (h headerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	maps.Copy(req.Header, h.headers)
	if value, ok := req.Context().Value(passthroughKey{}).(string); ok {
		req.Header.Set("X-Passthrough", value)
	}
	return http.DefaultTransport.RoundTrip(req)
}

// connect opens a stateless (2026-07-28) frontend client for caller, identifying itself as clientName.
func (f *sharedRuntimeFixture) connect(t *testing.T, caller, clientName string) *mcp.ClientSession {
	t.Helper()

	client := mcp.NewClient(&mcp.Implementation{Name: clientName, Version: "1"}, nil)
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{
		Endpoint:             f.frontend.URL,
		HTTPClient:           &http.Client{Transport: headerTransport{headers: http.Header{callerHeader: {caller}}}},
		DisableStandaloneSSE: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	if got := session.InitializeResult().ProtocolVersion; got < "2026-07-28" {
		t.Fatalf("frontend protocol = %s, want a stateless one", got)
	}
	return session
}

func callEcho(ctx context.Context, t *testing.T, session *mcp.ClientSession) {
	t.Helper()
	result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "comp__echo", Arguments: map[string]any{}})
	if err != nil {
		t.Fatalf("tools/call: %v", err)
	}
	if result.IsError {
		t.Fatalf("tools/call returned a tool error: %v", result.Content)
	}
}

func TestStatelessCallsShareComponentConnections(t *testing.T) {
	const calls = 5
	tests := []struct {
		name          string
		stateless     bool
		withCallerKey bool
		want          map[string]int
	}{
		{
			name:          "2026-07-28 component",
			stateless:     true,
			withCallerKey: true,
			want: map[string]int{
				"POST server/discover": 1,
				"POST tools/call":      calls,
			},
		},
		{
			name:          "older component",
			stateless:     false,
			withCallerKey: true,
			want: map[string]int{
				"POST server/discover":           1,
				"POST initialize":                1,
				"POST notifications/initialized": 1,
				"POST tools/call":                calls,
			},
		},
		{
			name:          "no caller key keeps a session per call",
			stateless:     false,
			withCallerKey: false,
			want: map[string]int{
				"POST server/discover":           calls,
				"POST initialize":                calls,
				"POST notifications/initialized": calls,
				"POST tools/call":                calls,
				"DELETE -":                       calls,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newSharedRuntimeFixture(t, tt.stateless, tt.withCallerKey)
			// Another caller's call compiles the catalog, which is shared, so only the calls' own traffic is counted.
			callEcho(t.Context(), t, f.connect(t, "warmup", "client-a"))
			f.component.reset()

			session := f.connect(t, "alice", "client-a")
			for range calls {
				callEcho(t.Context(), t, session)
			}

			if got := f.component.counts(); fmt.Sprint(got) != fmt.Sprint(tt.want) {
				t.Errorf("component requests = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestSharedComponentConnectionsKeepEachCallersIdentity(t *testing.T) {
	f := newSharedRuntimeFixture(t, false, true)
	callEcho(t.Context(), t, f.connect(t, "warmup", "client-a"))
	f.component.reset()

	sessions := map[string]*mcp.ClientSession{
		"alice/client-a": f.connect(t, "alice", "client-a"),
		"bob/client-a":   f.connect(t, "bob", "client-a"),
		"alice/client-b": f.connect(t, "alice", "client-b"),
	}
	for name, session := range sessions {
		for i := range 3 {
			ctx := context.WithValue(t.Context(), passthroughKey{}, fmt.Sprintf("%s-%d", name, i))
			callEcho(ctx, t, session)
		}
	}

	requests := f.component.snapshot()
	initializes, calls := map[string]int{}, map[string]bool{}
	for _, req := range requests {
		switch req.rpcMethod {
		case "initialize":
			initializes[req.authorization+" "+req.clientName]++
		case "tools/call":
			calls[req.passthrough] = true
			// The connection authenticates as the caller whose request opened it, never as another caller.
			caller, _, _ := strings.Cut(req.passthrough, "/")
			if want := "Bearer token-" + caller; req.authorization != want {
				t.Errorf("call %s reached the component as %q, want %q", req.passthrough, req.authorization, want)
			}
		}
	}

	wantInitializes := map[string]int{
		"Bearer token-alice client-a": 1,
		"Bearer token-bob client-a":   1,
		"Bearer token-alice client-b": 1,
	}
	if fmt.Sprint(initializes) != fmt.Sprint(wantInitializes) {
		t.Errorf("handshakes = %v, want one per caller and client: %v", initializes, wantInitializes)
	}
	// Each call carried its own passthrough header, not its connection opener's.
	for name := range sessions {
		for i := range 3 {
			if value := fmt.Sprintf("%s-%d", name, i); !calls[value] {
				t.Errorf("no call reached the component with passthrough header %q; saw %v", value, calls)
			}
		}
	}
}

// A caller that changes its client identity on every request can't keep a connection open for each: past the
// shared pool's bound of 4 identities per component, its calls still succeed, each on a session of its own, as
// without a caller key.
func TestCallerPastItsClientIdentitiesGetsASessionPerCall(t *testing.T) {
	f := newSharedRuntimeFixture(t, false, true)
	callEcho(t.Context(), t, f.connect(t, "warmup", "client-a"))
	f.component.reset()

	const identities, callsEach = 6, 2
	for i := range identities {
		session := f.connect(t, "alice", fmt.Sprintf("client-%d", i))
		for range callsEach {
			callEcho(t.Context(), t, session)
		}
	}

	initializes := map[string]int{}
	for _, req := range f.component.snapshot() {
		if req.rpcMethod == "initialize" {
			initializes[req.clientName]++
		}
	}
	want := map[string]int{"client-0": 1, "client-1": 1, "client-2": 1, "client-3": 1, "client-4": callsEach, "client-5": callsEach}
	if fmt.Sprint(initializes) != fmt.Sprint(want) {
		t.Errorf("handshakes per client = %v, want %v", initializes, want)
	}
}

func TestSharedComponentConnectionIsReplacedWhenTheComponentReapsIt(t *testing.T) {
	f := newSharedRuntimeFixture(t, false, true)
	session := f.connect(t, "alice", "client-a")
	callEcho(t.Context(), t, session)

	// The component forgets the shared connection's session; the next call is retried once on a new connection.
	f.component.reapSessions()
	f.component.reset()

	result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "comp__echo", Arguments: map[string]any{}})
	if err != nil {
		t.Fatalf("tools/call after the component reaped the session: %v", err)
	}
	if result.IsError {
		t.Fatalf("tools/call after the component reaped the session returned a tool error: %v", result.Content)
	}
	if got := f.component.counts()["POST initialize"]; got != 1 {
		t.Errorf("handshakes after the reap = %d, want 1 for the replacement connection", got)
	}
}

func TestCancelledCallLeavesTheSharedConnectionUsable(t *testing.T) {
	f := newSharedRuntimeFixture(t, false, true)
	session := f.connect(t, "alice", "client-a")
	callEcho(t.Context(), t, session)
	f.component.reset()

	// The cancelled call has a frontend session of its own: a stateless frontend refuses the client's
	// notifications/cancelled, which fails that client session. Both share alice's component connection.
	cancelled := f.connect(t, "alice", "client-a")
	ctx, cancel := context.WithCancel(t.Context())
	waited := make(chan error, 1)
	go func() {
		_, err := cancelled.CallTool(ctx, &mcp.CallToolParams{Name: "comp__wait", Arguments: map[string]any{}})
		waited <- err
	}()
	select {
	case <-f.component.waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("the wait call did not reach the component")
	}

	// Calls on the same connection proceed while another is in flight, and after it is cancelled.
	callEcho(t.Context(), t, session)
	cancel()
	select {
	case err := <-waited:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled call error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the cancelled call did not return")
	}
	callEcho(t.Context(), t, session)

	if got := f.component.counts()["POST initialize"]; got != 0 {
		t.Errorf("handshakes = %d, want 0: every call used the existing connection", got)
	}
}
