package mmmcp_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp"
	"github.com/obot-platform/mmmcp/config"
)

func TestNotifyToolsChangedReachesOpenSessionsOfConfig(t *testing.T) {
	fixture := namedToolFixture(t, "fixture")
	cfg := &config.Config{Servers: []config.Server{{Name: "fixture", URL: fixture.URL}}}
	composite, err := mmmcp.New(t.Context(), cfg, mmmcp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer composite.Close()
	frontend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r = r.WithContext(mmmcp.ContextWithConfigID(r.Context(), r.URL.Path))
		r = r.WithContext(mmmcp.ContextWithConfig(r.Context(), cfg))
		composite.HTTPHandler().ServeHTTP(w, r)
	}))
	defer frontend.Close()
	connect := func(path string) (*mcp.ClientSession, chan struct{}) {
		changed := make(chan struct{}, 10)
		client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, &mcp.ClientOptions{
			ToolListChangedHandler: func(context.Context, *mcp.ToolListChangedRequest) { changed <- struct{}{} },
		})
		session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: frontend.URL + path, HTTPClient: frontend.Client()}, &mcp.ClientSessionOptions{ProtocolVersion: "2025-11-25"})
		if err != nil {
			t.Fatal(err)
		}
		// A request binds the session to its configuration ID.
		if err := session.Ping(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		return session, changed
	}
	expect := func(ch chan struct{}, want bool) {
		t.Helper()
		timeout := 200 * time.Millisecond
		if want {
			timeout = 5 * time.Second
		}
		select {
		case <-ch:
			if !want {
				t.Fatal("unexpected tool list changed notification")
			}
		case <-time.After(timeout):
			if want {
				t.Fatal("missing tool list changed notification")
			}
		}
	}

	first, firstChanged := connect("/shared")
	defer first.Close()
	second, secondChanged := connect("/shared")
	defer second.Close()
	other, otherChanged := connect("/other")
	defer other.Close()

	// No open session: nothing to do, and no error.
	composite.NotifyToolsChanged("/unknown")

	composite.NotifyToolsChanged("/shared")
	expect(firstChanged, true)
	expect(secondChanged, true)
	expect(otherChanged, false)

	// A closed session is no longer notified.
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	composite.NotifyToolsChanged("/shared")
	expect(secondChanged, true)
	expect(firstChanged, false)
}

// Cursor reuses the tool list from an earlier session, so it is told the list changed whenever it
// opens a session's SSE stream.
func TestCursorIsToldToolsChangedWhenItOpensTheSSEStream(t *testing.T) {
	fixture := namedToolFixture(t, "fixture")
	cfg := &config.Config{Servers: []config.Server{{Name: "fixture", URL: fixture.URL}}}
	composite, err := mmmcp.New(t.Context(), cfg, mmmcp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer composite.Close()
	frontend := httptest.NewServer(composite.HTTPHandler())
	defer frontend.Close()

	for _, tt := range []struct {
		clientName string
		want       bool
	}{
		{
			clientName: "cursor-vscode",
			want:       true,
		},
		{
			clientName: "other",
			want:       false,
		},
	} {
		t.Run(tt.clientName, func(t *testing.T) {
			changed := make(chan struct{}, 10)
			client := mcp.NewClient(&mcp.Implementation{Name: tt.clientName, Version: "1"}, &mcp.ClientOptions{
				ToolListChangedHandler: func(context.Context, *mcp.ToolListChangedRequest) { changed <- struct{}{} },
			})
			// The client opens the standalone SSE stream once it is initialized.
			session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: frontend.URL, HTTPClient: frontend.Client()}, &mcp.ClientSessionOptions{ProtocolVersion: "2025-11-25"})
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()

			timeout := 500 * time.Millisecond
			if tt.want {
				timeout = 5 * time.Second
			}
			select {
			case <-changed:
				if !tt.want {
					t.Fatal("unexpected tool list changed notification")
				}
			case <-time.After(timeout):
				if tt.want {
					t.Fatal("missing tool list changed notification")
				}
			}
		})
	}
}
