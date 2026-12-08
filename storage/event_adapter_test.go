package storage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestEventAdapterStandaloneReplayRestartsPrunedOrExpiredStream(t *testing.T) {
	// pruned stores a, b and keep on the standalone stream, then lets another session's traffic
	// push a and b past the byte budget.
	pruned := func(t *testing.T, events *EventAdapter, clock *time.Time) {
		t.Helper()
		for _, value := range []string{"aaaaaaaaaaaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbbbbbbbbbbb", "keep"} {
			appendEvent(t, events, "session", "", value)
			// Pruning deletes by created_at, so each event must be newer than the last.
			*clock = clock.Add(time.Second)
		}
		if err := events.Open(t.Context(), "other", "post"); err != nil {
			t.Fatal(err)
		}
		appendEvent(t, events, "other", "post", strings.Repeat("c", 50))
	}
	// expired lets the stream outlive EventTTL without an append.
	expired := func(t *testing.T, events *EventAdapter, clock *time.Time) {
		t.Helper()
		appendEvent(t, events, "session", "", "seen")
		*clock = clock.Add(2 * time.Hour)
		// Any write prunes expired streams.
		if err := events.Open(t.Context(), "other", "post"); err != nil {
			t.Fatal(err)
		}
	}
	for _, tt := range []struct {
		name    string
		prepare func(t *testing.T, events *EventAdapter, clock *time.Time)
		// after is the replay's starting point: -1 for a GET without Last-Event-ID, otherwise the
		// index in its Last-Event-ID.
		after int
		want  []string
	}{
		{name: "fresh GET, pruned", prepare: pruned, after: -1, want: []string{"keep"}},
		{name: "fresh GET, expired", prepare: expired, after: -1},
		{name: "resume, pruned", prepare: pruned, after: 0, want: []string{"keep"}},
		{name: "resume, expired", prepare: expired, after: 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clock := time.Unix(1000, 0)
			registry := NewRegistry(Options{
				DataDirectory: t.TempDir(),
				MaxEventBytes: 60,
				EventTTL:      time.Hour,
				Now:           func() time.Time { return clock },
			})
			t.Cleanup(func() { _ = registry.Close() })
			events := NewEventAdapter(registry, nil)
			ctx := t.Context()
			if err := events.Open(ctx, "session", ""); err != nil {
				t.Fatal(err)
			}
			tt.prepare(t, events, &clock)

			got, err := collectEvents(events.After(ctx, "session", "", tt.after))
			if err != nil {
				t.Fatalf("replay: %v", err)
			}
			if fmt.Sprint(eventStrings(got)) != fmt.Sprint(tt.want) {
				t.Fatalf("replay = %q, want %q", eventStrings(got), tt.want)
			}

			// go-sdk numbered the replay after+1, after+2, ...; a new event must follow it.
			appendEvent(t, events, "session", "", "next")
			got, err = collectEvents(events.After(ctx, "session", "", tt.after+len(tt.want)))
			if err != nil {
				t.Fatalf("resume after replay: %v", err)
			}
			if fmt.Sprint(eventStrings(got)) != "[next]" {
				t.Fatalf("resume after replay = %q, want [next]", eventStrings(got))
			}
		})
	}
}

func TestEventAdapterHugeLastEventIDStaysPurged(t *testing.T) {
	registry := NewRegistry(Options{DataDirectory: t.TempDir()})
	t.Cleanup(func() { _ = registry.Close() })
	events := NewEventAdapter(registry, nil)
	ctx := t.Context()
	if err := events.Open(ctx, "session", ""); err != nil {
		t.Fatal(err)
	}
	appendEvent(t, events, "session", "", "kept")

	// go-sdk accepts any non-negative Last-Event-ID index. index+1 overflows, so the store reports
	// the events purged; restarting from there would overflow the stream's indexes.
	if _, err := collectEvents(events.After(ctx, "session", "", math.MaxInt)); !errors.Is(err, mcp.ErrEventsPurged) {
		t.Fatalf("resume from math.MaxInt: err = %v, want ErrEventsPurged", err)
	}
	got, err := collectEvents(events.After(ctx, "session", "", -1))
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(eventStrings(got)) != "[kept]" {
		t.Fatalf("fresh replay after huge resume = %q, want [kept]", eventStrings(got))
	}
}

func TestEventAdapterRequestStreamResumeStillFailsWhenPruned(t *testing.T) {
	registry := NewRegistry(Options{DataDirectory: t.TempDir(), MaxEventBytes: 8})
	t.Cleanup(func() { _ = registry.Close() })
	events := NewEventAdapter(registry, nil)
	ctx := t.Context()
	if err := events.Open(ctx, "session", "request"); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"aaaaaaaa", "bbbbbbbb", "cccccccc"} {
		appendEvent(t, events, "session", "request", value)
	}
	if _, err := collectEvents(events.After(ctx, "session", "request", 0)); !errors.Is(err, mcp.ErrEventsPurged) {
		t.Fatalf("request stream resume error = %v, want ErrEventsPurged", err)
	}
}

func TestEventAdapterFreshReplayFailsAfterSessionClosed(t *testing.T) {
	registry := NewRegistry(Options{DataDirectory: t.TempDir()})
	t.Cleanup(func() { _ = registry.Close() })
	events := NewEventAdapter(registry, nil)
	ctx := context.Background()
	if err := events.Open(ctx, "session", ""); err != nil {
		t.Fatal(err)
	}
	if err := events.SessionClosed(ctx, "session"); err != nil {
		t.Fatal(err)
	}
	if _, err := collectEvents(events.After(ctx, "session", "", -1)); err == nil {
		t.Fatal("replay after session close unexpectedly succeeded")
	}
}

func appendEvent(t *testing.T, events *EventAdapter, session, stream, value string) {
	t.Helper()
	if err := events.Append(t.Context(), session, stream, []byte(value)); err != nil {
		t.Fatal(err)
	}
}

func eventStrings(values [][]byte) []string {
	var result []string
	for _, value := range values {
		result = append(result, string(value))
	}
	return result
}
