package mmmcp_test

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/glebarez/go-sqlite"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp"
	"github.com/obot-platform/mmmcp/config"
	"github.com/obot-platform/mmmcp/storage"
	"github.com/obot-platform/mmmcp/testserver"
)

func TestStatefulSSEReplayPersistsInSQLiteAndCleansUp(t *testing.T) {
	var progress atomic.Int32
	fixture := testserver.New(t, testserver.Options{
		Stateful: true,
		Tools: []testserver.Tool{{
			Definition: &mcp.Tool{Name: "progress", InputSchema: map[string]any{"type": "object"}},
			Handler: func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				value := progress.Add(1)
				if err := req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
					ProgressToken: "token",
					Progress:      float64(value),
					Message:       "progress-" + strconv.Itoa(int(value)),
				}); err != nil {
					return nil, err
				}
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil
			},
		}},
	})
	dsn := t.TempDir() + "/replay.db"
	composite, err := mmmcp.New(t.Context(), &config.Config{
		Servers: []config.Server{{Name: "fixture", URL: fixture.URL}},
	}, mmmcp.Options{DSN: dsn})
	if err != nil {
		t.Fatal(err)
	}
	defer composite.Close()
	frontend := httptest.NewServer(composite.HTTPHandler())
	defer frontend.Close()

	currentClient := mcp.NewClient(&mcp.Implementation{Name: "current-test", Version: "1.0.0"}, nil)
	current, err := currentClient.Connect(t.Context(), &mcp.StreamableClientTransport{
		Endpoint:             frontend.URL,
		HTTPClient:           frontend.Client(),
		DisableStandaloneSSE: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := current.ListTools(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if err := current.Close(); err != nil {
		t.Fatal(err)
	}
	if got := countEventStreams(t, dsn); got != 0 {
		t.Fatalf("stateless current-protocol stream count = %d, want 0", got)
	}

	legacy := connectLegacy(t, frontend, frontend.Client())
	sessionID := legacy.ID()
	response, cancel := openSSE(t, frontend.Client(), frontend.URL, sessionID, "")
	if _, err := legacy.CallTool(t.Context(), &mcp.CallToolParams{Name: "progress"}); err != nil {
		cancel()
		response.Body.Close()
		t.Fatal(err)
	}
	firstID, firstData := readSSEMessage(t, response.Body)
	if firstID == "" || !strings.Contains(string(firstData), "progress-1") {
		cancel()
		response.Body.Close()
		t.Fatalf("first SSE event id=%q data=%s", firstID, firstData)
	}
	cancel()
	response.Body.Close()

	if _, err := legacy.CallTool(t.Context(), &mcp.CallToolParams{Name: "progress"}); err != nil {
		t.Fatal(err)
	}
	replayed, cancelReplay := openSSE(t, frontend.Client(), frontend.URL, sessionID, firstID)
	secondID, secondData := readSSEMessage(t, replayed.Body)
	if secondID == firstID || !strings.Contains(string(secondData), "progress-2") {
		cancelReplay()
		replayed.Body.Close()
		t.Fatalf("replayed SSE event id=%q data=%s", secondID, secondData)
	}
	var message struct {
		Method string `json:"method"`
	}
	if err := json.Unmarshal(secondData, &message); err != nil || message.Method != "notifications/progress" {
		cancelReplay()
		replayed.Body.Close()
		t.Fatalf("replayed JSON-RPC message = %s, error = %v", secondData, err)
	}
	cancelReplay()
	replayed.Body.Close()

	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return countEventStreams(t, dsn) == 0 })
}

func TestStatefulReplayStoreRemainsBoundToOpeningDSN(t *testing.T) {
	fixture := namedToolFixture(t, "ok")
	firstDSN := t.TempDir() + "/first.db"
	secondDSN := t.TempDir() + "/second.db"
	firstConfig := &config.Config{Servers: []config.Server{{Name: "fixture", URL: fixture.URL}}}
	secondConfig := &config.Config{Servers: []config.Server{{Name: "fixture", URL: fixture.URL}}}
	composite, err := mmmcp.New(t.Context(), firstConfig, mmmcp.Options{DSN: firstDSN})
	if err != nil {
		t.Fatal(err)
	}
	defer composite.Close()

	var selected atomic.Pointer[config.Config]
	selected.Store(firstConfig)
	var selectedDSN atomic.Pointer[string]
	selectedDSN.Store(&firstDSN)
	frontend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if cfg := selected.Load(); cfg != nil {
			r = r.WithContext(mmmcp.ContextWithConfig(r.Context(), cfg))
		}
		if dsn := selectedDSN.Load(); dsn != nil {
			r = r.WithContext(mmmcp.ContextWithDSN(r.Context(), *dsn))
		}
		composite.HTTPHandler().ServeHTTP(w, r)
	}))
	defer frontend.Close()
	legacy := connectLegacy(t, frontend, frontend.Client())
	defer legacy.Close()

	selected.Store(secondConfig)
	selectedDSN.Store(&secondDSN)
	if _, err := legacy.ListTools(t.Context(), &mcp.ListToolsParams{}); err != nil {
		t.Fatal(err)
	}
	if got := countEventStreams(t, firstDSN); got < 2 {
		t.Fatalf("opening store stream count = %d, want at least 2", got)
	}
	if _, err := os.Stat(secondDSN); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("later request unexpectedly opened second store: %v", err)
	}
}

// Once the store's size bound prunes a session's standalone stream, a GET without Last-Event-ID
// (Cursor's reconnect after a token refresh) must still open it, and a later GET that resumes from
// the event ID it was given (Cursor's reconnect after a network drop) must work too.
func TestStandaloneStreamOpensAndResumesAfterItWasPruned(t *testing.T) {
	large := strings.Repeat("x", 8<<10)
	fixture := testserver.New(t, testserver.Options{Tools: []testserver.Tool{{
		Definition: &mcp.Tool{Name: "large", InputSchema: map[string]any{"type": "object"}},
		Handler: func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: large}}}, nil
		},
	}}})
	composite, err := mmmcp.New(t.Context(), &config.Config{
		Servers: []config.Server{{Name: "fixture", URL: fixture.URL}},
	}, mmmcp.Options{
		DSN:     t.TempDir() + "/replay.db",
		Storage: storage.Options{MaxEventBytes: 4 << 10},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer composite.Close()
	frontend := httptest.NewServer(composite.HTTPHandler())
	defer frontend.Close()

	cursor, err := mcp.NewClient(&mcp.Implementation{Name: "cursor-vscode", Version: "1"}, nil).Connect(t.Context(),
		&mcp.StreamableClientTransport{Endpoint: frontend.URL, HTTPClient: frontend.Client(), DisableStandaloneSSE: true},
		&mcp.ClientSessionOptions{ProtocolVersion: "2025-11-25"})
	if err != nil {
		t.Fatal(err)
	}
	defer cursor.Close()
	// Each open stores a tools/list_changed for Cursor and returns the first event replayed.
	open := func(lastEventID string) string {
		t.Helper()
		response, cancel := openSSE(t, frontend.Client(), frontend.URL, cursor.ID(), lastEventID)
		defer response.Body.Close()
		defer cancel()
		id, data := readSSEMessage(t, response.Body)
		if !strings.Contains(string(data), "notifications/tools/list_changed") {
			t.Fatalf("standalone stream message = %s, want tools/list_changed", data)
		}
		return id
	}
	// Several stored events, so the pruned prefix is longer than what is left afterwards. The
	// pause keeps the SDK from coalescing the list_changed notifications of back-to-back opens.
	for range 3 {
		open("")
		time.Sleep(100 * time.Millisecond)
	}

	// Another session's tool results exceed the bound, which prunes the oldest events first.
	other := connectLegacy(t, frontend, frontend.Client())
	defer other.Close()
	for range 3 {
		if _, err := other.CallTool(t.Context(), &mcp.CallToolParams{Name: "large"}); err != nil {
			t.Fatal(err)
		}
	}

	id := open("")
	if id != "_0" {
		t.Fatalf("fresh open event id = %q, want _0", id)
	}
	if resumed := open(id); resumed != "_1" {
		t.Fatalf("resumed event id = %q, want _1", resumed)
	}
}

// When a session's standalone stream expires (EventTTL without an append) while its GET stays
// attached, Cursor's reconnect after a network drop resumes with the Last-Event-ID it was given.
// That resume must reopen the stream, and later events must line up with the IDs go-sdk hands out.
func TestStandaloneStreamResumesAfterItExpired(t *testing.T) {
	fixture := testserver.New(t, testserver.Options{})
	var now atomic.Int64
	now.Store(time.Now().UnixNano())
	composite, err := mmmcp.New(t.Context(), &config.Config{
		Servers: []config.Server{{Name: "fixture", URL: fixture.URL}},
	}, mmmcp.Options{
		DSN: t.TempDir() + "/replay.db",
		Storage: storage.Options{
			EventTTL: time.Hour,
			Now:      func() time.Time { return time.Unix(0, now.Load()) },
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer composite.Close()
	frontend := httptest.NewServer(composite.HTTPHandler())
	defer frontend.Close()

	cursor, err := mcp.NewClient(&mcp.Implementation{Name: "cursor-vscode", Version: "1"}, nil).Connect(t.Context(),
		&mcp.StreamableClientTransport{Endpoint: frontend.URL, HTTPClient: frontend.Client(), DisableStandaloneSSE: true},
		&mcp.ClientSessionOptions{ProtocolVersion: "2025-11-25"})
	if err != nil {
		t.Fatal(err)
	}
	defer cursor.Close()
	response, cancel := openSSE(t, frontend.Client(), frontend.URL, cursor.ID(), "")
	id, _ := readSSEMessage(t, response.Body)
	response.Body.Close()
	cancel()
	if id != "_0" {
		t.Fatalf("first event id = %q, want _0", id)
	}

	// Another session's write after EventTTL prunes the expired standalone stream.
	now.Add(int64(2 * time.Hour))
	other := connectLegacy(t, frontend, frontend.Client())
	defer other.Close()

	// The resume finds the stream gone. Cursor's notification for it was dropped with the stream,
	// so the reopened stream has no events yet.
	response, cancel = openSSE(t, frontend.Client(), frontend.URL, cursor.ID(), id)
	response.Body.Close()
	cancel()

	// The next resume is told the tool list changed, numbered right after the ID it resumed from.
	response, cancel = openSSE(t, frontend.Client(), frontend.URL, cursor.ID(), id)
	defer response.Body.Close()
	defer cancel()
	if next, data := readSSEMessage(t, response.Body); next != "_1" || !strings.Contains(string(data), "notifications/tools/list_changed") {
		t.Fatalf("event after reopened stream = %q %s, want _1 tools/list_changed", next, data)
	}
}

func openSSE(t *testing.T, client *http.Client, endpoint, sessionID, lastEventID string) (*http.Response, context.CancelFunc) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		ctx, cancel := context.WithCancel(t.Context())
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		request.Header.Set("Accept", "text/event-stream")
		request.Header.Set("Mcp-Session-Id", sessionID)
		request.Header.Set("Mcp-Protocol-Version", "2025-11-25")
		if lastEventID != "" {
			request.Header.Set("Last-Event-ID", lastEventID)
		}
		response, err := client.Do(request)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		if response.StatusCode == http.StatusOK {
			return response, cancel
		}
		body, _ := io.ReadAll(response.Body)
		response.Body.Close()
		cancel()
		if response.StatusCode != http.StatusConflict || time.Now().After(deadline) {
			t.Fatalf("open SSE status = %d, body = %s", response.StatusCode, body)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func readSSEMessage(t *testing.T, body io.Reader) (string, []byte) {
	t.Helper()
	reader := bufio.NewReader(body)
	var id string
	var data []string
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if len(data) > 0 {
				return id, []byte(strings.Join(data, "\n"))
			}
			id = ""
			continue
		}
		if value, ok := strings.CutPrefix(line, "id:"); ok {
			id = strings.TrimSpace(value)
		}
		if value, ok := strings.CutPrefix(line, "data:"); ok {
			data = append(data, strings.TrimSpace(value))
		}
	}
}

func countEventStreams(t *testing.T, dsn string) int {
	t.Helper()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM mmmcp_event_streams`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}
