package mmmcp_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp"
	"github.com/obot-platform/mmmcp/config"
)

// gatedComponent is a stateless list-changed component whose tools/list requests wait while it is held. They are
// reported on listed as they arrive, and on served once answered.
type gatedComponent struct {
	server *mcp.Server
	url    string
	listed chan struct{}
	served chan struct{}

	mu   sync.Mutex
	gate chan struct{}
}

// newListChangedComponent returns a stateless component that notifies listeners when its tools change.
func newListChangedComponent(t *testing.T, tool string) (*mcp.Server, string) {
	t.Helper()
	server := mcp.NewServer(&mcp.Implementation{Name: tool, Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: tool, InputSchema: map[string]any{"type": "object"}}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{}, nil
	})
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true}))
	t.Cleanup(ts.Close)
	return server, ts.URL
}

// connectListening connects a stateless frontend client of configuration id, as caller, that reports tools/list_changed.
func connectListening(t *testing.T, composite *mmmcp.Composite, id, caller string, cfg *config.Config) (*mcp.ClientSession, <-chan struct{}) {
	t.Helper()
	frontend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := mmmcp.ContextWithConfig(r.Context(), cfg)
		ctx = mmmcp.ContextWithConfigID(ctx, id)
		ctx = mmmcp.ContextWithCallerKey(ctx, caller)
		composite.HTTPHandler().ServeHTTP(w, r.WithContext(ctx))
	}))
	t.Cleanup(frontend.Close)
	changed := make(chan struct{}, 10)
	client := mcp.NewClient(&mcp.Implementation{Name: "client", Version: "1"}, &mcp.ClientOptions{
		ToolListChangedHandler: func(context.Context, *mcp.ToolListChangedRequest) { changed <- struct{}{} },
	})
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: frontend.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session, changed
}

func toolNames(t *testing.T, session *mcp.ClientSession) []string {
	t.Helper()
	result, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tool := range result.Tools {
		names = append(names, tool.Name)
	}
	return names
}

func TestComponentListChangesReachStatelessListeners(t *testing.T) {
	watched, watchedURL := newListChangedComponent(t, "watched")
	_, otherURL := newListChangedComponent(t, "other")
	composite, err := mmmcp.New(t.Context(), &config.Config{}, mmmcp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = composite.Close() })

	listener, changed := connectListening(t, composite, "config-1", "caller-1", &config.Config{
		RequestScopedDiscovery: true,
		Servers:                []config.Server{{Name: "watched", URL: watchedURL}},
	})
	_, otherChanged := connectListening(t, composite, "config-2", "caller-2", &config.Config{
		RequestScopedDiscovery: true,
		Servers:                []config.Server{{Name: "other", URL: otherURL}},
	})
	if got := toolNames(t, listener); !slices.Equal(got, []string{"watched"}) {
		t.Fatalf("tools = %v, want [watched]", got)
	}

	// The composite's watch stream opens in the background; change the component until a change is seen.
	deadline := time.After(10 * time.Second)
	var added string
	for notified := false; !notified; {
		added = fmt.Sprintf("added-%d", time.Now().UnixNano())
		watched.AddTool(&mcp.Tool{Name: added, InputSchema: map[string]any{"type": "object"}}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{}, nil
		})
		select {
		case <-changed:
			notified = true
		case <-time.After(200 * time.Millisecond):
		case <-deadline:
			t.Fatal("the listener was not told that the component's tools changed")
		}
	}

	if got := toolNames(t, listener); !slices.Contains(got, added) {
		t.Fatalf("tools after the change = %v, want %s among them", got, added)
	}
	select {
	case <-otherChanged:
		t.Fatal("a listener of another configuration was told of the change")
	case <-time.After(200 * time.Millisecond):
	}
}

func newGatedComponent(t *testing.T, tool string) *gatedComponent {
	t.Helper()
	server, _ := newListChangedComponent(t, tool)
	c := &gatedComponent{server: server, listed: make(chan struct{}, 100), served: make(chan struct{}, 100)}
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		listing := bytes.Contains(body, []byte(`"method":"tools/list"`))
		if listing {
			c.listed <- struct{}{}
			c.mu.Lock()
			gate := c.gate
			c.mu.Unlock()
			if gate != nil {
				select {
				case <-gate:
				case <-r.Context().Done():
					return
				}
			}
		}
		handler.ServeHTTP(w, r)
		if listing {
			select {
			case c.served <- struct{}{}:
			default:
			}
		}
	}))
	t.Cleanup(ts.Close)
	c.url = ts.URL
	return c
}

// hold makes tools/list requests wait until the returned function is called.
func (c *gatedComponent) hold() func() {
	gate := make(chan struct{})
	c.mu.Lock()
	c.gate = gate
	c.mu.Unlock()
	return sync.OnceFunc(func() {
		c.mu.Lock()
		c.gate = nil
		c.mu.Unlock()
		close(gate)
	})
}

func (c *gatedComponent) addTool(name string) {
	c.server.AddTool(&mcp.Tool{Name: name, InputSchema: map[string]any{"type": "object"}}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{}, nil
	})
}

// A tool call resolves against the one catalog it waits on. A change that arrives while that catalog compiles has
// no catalog to invalidate yet, and the call gets no second look, so the compile itself must return the change.
func TestChangeDuringACompileReachesAToolCall(t *testing.T) {
	watched, slow := newGatedComponent(t, "watched"), newGatedComponent(t, "slow")
	_, otherURL := newListChangedComponent(t, "other")
	composite, err := mmmcp.New(t.Context(), &config.Config{}, mmmcp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = composite.Close() })
	ctx := mmmcp.ContextWithCallerKey(t.Context(), "caller-1")
	resolves := func(cfg *config.Config, name string) bool {
		t.Helper()
		_, ok, err := composite.ResolveToolCall(ctx, cfg, name, nil)
		if err != nil {
			t.Fatalf("ResolveToolCall(%s) error = %v", name, err)
		}
		return ok
	}
	// waitResolves waits until cfg's cached catalog has name, which only a change heard by the watch puts there.
	waitResolves := func(cfg *config.Config, name string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !resolves(cfg, name) {
			if time.Now().After(deadline) {
				t.Fatalf("%s never resolved: the change was not heard", name)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	// The caller watches watched through another configuration. Change it until that configuration's catalog
	// hears of it, so the watch stream is known to be up.
	other := &config.Config{Servers: []config.Server{{Name: "watched", URL: watched.url}, {Name: "other", URL: otherURL}}}
	if !resolves(other, "watched__watched") {
		t.Fatal("watched's tool did not resolve")
	}
	deadline := time.Now().Add(10 * time.Second)
	for i := 0; ; i++ {
		name := fmt.Sprintf("first-%d", i)
		watched.addTool(name)
		time.Sleep(200 * time.Millisecond)
		if resolves(other, "watched__"+name) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the watch stream never reported a change")
		}
	}
	// Each listing's served may come after its client has its answer, so wait for it.
	for len(watched.listed) > 0 {
		<-watched.listed
		<-watched.served
	}

	// The call's catalog waits on slow, so the change arrives while it compiles, after watched was discovered.
	both := &config.Config{Servers: []config.Server{{Name: "watched", URL: watched.url}, {Name: "slow", URL: slow.url}}}
	release := slow.hold()
	t.Cleanup(release)
	type result struct {
		ok  bool
		err error
	}
	call := make(chan result, 1)
	go func() {
		_, ok, err := composite.ResolveToolCall(ctx, both, "watched__second", nil)
		call <- result{ok: ok, err: err}
	}()
	for _, c := range []*gatedComponent{watched, slow} {
		select {
		case <-c.listed:
		case <-time.After(10 * time.Second):
			t.Fatal("the compile did not discover both components")
		}
	}
	// Once watched has answered the compile's discovery, change it, and wait until the caller's watcher has heard.
	select {
	case <-watched.served:
	case <-time.After(10 * time.Second):
		t.Fatal("watched did not answer the compile's discovery")
	}
	watched.addTool("second")
	waitResolves(other, "watched__second")
	release()

	got := <-call
	if got.err != nil {
		t.Fatalf("ResolveToolCall() error = %v", got.err)
	}
	if !got.ok {
		t.Fatal("the call did not resolve the tool added while its catalog compiled")
	}
}
