//go:build integration

package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestEventStoreIntegrationContract(t *testing.T) {
	tests := []struct {
		name    string
		dsn     func(*testing.T) string
		dialect Dialect
	}{
		{name: "SQLite", dsn: func(t *testing.T) string { return t.TempDir() + "/integration.db" }, dialect: DialectSQLite},
		{name: "PostgreSQL", dsn: integrationDSN("MMMCP_TEST_POSTGRES_DSN"), dialect: DialectPostgres},
		{name: "MySQL", dsn: integrationDSN("MMMCP_TEST_MYSQL_DSN"), dialect: DialectMySQL},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dsn := test.dsn(t)
			store, err := Open(t.Context(), dsn, Options{MaxEventBytes: 4, MaxOpenConns: 4, MaxIdleConns: 2})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			if store.Dialect() != test.dialect {
				t.Fatalf("dialect = %q, want %q", store.Dialect(), test.dialect)
			}

			ctx := t.Context()
			sessionID := fmt.Sprintf("integration-%d", time.Now().UnixNano())
			if err := store.Open(ctx, sessionID, "stream"); err != nil {
				t.Fatal(err)
			}
			for _, value := range [][]byte{nil, {}, []byte("aaaa"), []byte("bbbb")} {
				if err := store.Append(ctx, sessionID, "stream", value); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := collectEvents(store.After(ctx, sessionID, "stream", -1)); !errors.Is(err, mcp.ErrEventsPurged) {
				t.Fatalf("purged replay error = %v, want ErrEventsPurged", err)
			}
			values, err := collectEvents(store.After(ctx, sessionID, "stream", 2))
			if err != nil {
				t.Fatal(err)
			}
			if len(values) != 1 || string(values[0]) != "bbbb" {
				t.Fatalf("retained values = %q, want [bbbb]", values)
			}
			if err := store.SessionClosed(ctx, sessionID); err != nil {
				t.Fatal(err)
			}
			if err := store.SessionClosed(ctx, sessionID); err != nil {
				t.Fatalf("idempotent session cleanup: %v", err)
			}

			concurrentStore, err := Open(ctx, dsn, Options{MaxEventBytes: 1 << 20, MaxOpenConns: 4, MaxIdleConns: 2})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = concurrentStore.Close() })
			concurrentSession := sessionID + "-concurrent"
			if err := concurrentStore.Open(ctx, concurrentSession, "stream"); err != nil {
				t.Fatal(err)
			}
			const eventCount = 24
			var wg sync.WaitGroup
			errs := make(chan error, eventCount)
			for i := range eventCount {
				wg.Add(1)
				go func() {
					defer wg.Done()
					errs <- concurrentStore.Append(ctx, concurrentSession, "stream", []byte(fmt.Sprintf("event-%d", i)))
				}()
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				if err != nil {
					t.Fatal(err)
				}
			}
			values, err = collectEvents(concurrentStore.After(ctx, concurrentSession, "stream", -1))
			if err != nil {
				t.Fatal(err)
			}
			if len(values) != eventCount {
				t.Fatalf("concurrent event count = %d, want %d", len(values), eventCount)
			}
			if err := concurrentStore.SessionClosed(ctx, concurrentSession); err != nil {
				t.Fatal(err)
			}

			restartSession := sessionID + "-restart"
			t.Cleanup(func() { _ = concurrentStore.SessionClosed(context.Background(), restartSession) })
			if err := concurrentStore.Open(ctx, restartSession, ""); err != nil {
				t.Fatal(err)
			}
			for _, value := range [][]byte{nil, []byte("aaaa")} {
				if err := concurrentStore.Append(ctx, restartSession, "", value); err != nil {
					t.Fatal(err)
				}
			}
			createdAt := eventCreatedAt(t, concurrentStore, restartSession)
			values, err = concurrentStore.Restart(ctx, restartSession, "", 4)
			if err != nil {
				t.Fatalf("restart: %v", err)
			}
			if len(values) != 2 || values[0] != nil || string(values[1]) != "aaaa" {
				t.Fatalf("restarted values = %q, want [nil aaaa]", values)
			}
			if got := eventCreatedAt(t, concurrentStore, restartSession); fmt.Sprint(got) != fmt.Sprint(createdAt) {
				t.Fatalf("created_at after restart = %v, want %v", got, createdAt)
			}
			if _, err := collectEvents(concurrentStore.After(ctx, restartSession, "", 3)); !errors.Is(err, mcp.ErrEventsPurged) {
				t.Fatalf("replay before restarted range: err = %v, want ErrEventsPurged", err)
			}
			if err := concurrentStore.Append(ctx, restartSession, "", []byte("next")); err != nil {
				t.Fatal(err)
			}
			values, err = collectEvents(concurrentStore.After(ctx, restartSession, "", 6))
			if err != nil {
				t.Fatal(err)
			}
			if len(values) != 1 || string(values[0]) != "next" {
				t.Fatalf("values after restarted range = %q, want [next]", values)
			}

			// Restarting a stream that expired recreates it.
			expiredSession := sessionID + "-expired"
			t.Cleanup(func() { _ = concurrentStore.SessionClosed(context.Background(), expiredSession) })
			if values, err = concurrentStore.Restart(ctx, expiredSession, "", 2); err != nil || len(values) != 0 {
				t.Fatalf("restart of missing stream = %q, %v; want no values", values, err)
			}
			if err := concurrentStore.Append(ctx, expiredSession, "", []byte("next")); err != nil {
				t.Fatal(err)
			}
			values, err = collectEvents(concurrentStore.After(ctx, expiredSession, "", 2))
			if err != nil {
				t.Fatal(err)
			}
			if len(values) != 1 || string(values[0]) != "next" {
				t.Fatalf("values after recreated stream = %q, want [next]", values)
			}
		})
	}
}

// An append that prunes must not fail when other transactions delete events while the prune waits
// for a lock. The prune's byte total was read before those deletions, so it can run out of rows
// while it still looks over the bound.
func TestEventStoreIntegrationPruneSurvivesConcurrentDelete(t *testing.T) {
	for _, test := range []struct {
		name        string
		environment string
	}{
		{name: "PostgreSQL", environment: "MMMCP_TEST_POSTGRES_DSN"},
		{name: "MySQL", environment: "MMMCP_TEST_MYSQL_DSN"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			dsn := integrationDSN(test.environment)(t)
			// roomy writes the older events without pruning; store prunes at 100 bytes.
			roomy, err := Open(ctx, dsn, Options{MaxEventBytes: 1 << 20, MaxOpenConns: 2, MaxIdleConns: 1})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = roomy.Close() })
			store, err := Open(ctx, dsn, Options{MaxEventBytes: 100, MaxOpenConns: 4, MaxIdleConns: 2})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			sessionID := fmt.Sprintf("prune-race-%d", time.Now().UnixNano())
			t.Cleanup(func() { _ = store.SessionClosed(context.Background(), sessionID) })
			for _, streamID := range []string{"old", "new"} {
				if err := store.Open(ctx, sessionID, streamID); err != nil {
					t.Fatal(err)
				}
			}
			for range 2 {
				if err := roomy.Append(ctx, sessionID, "old", make([]byte, 60)); err != nil {
					t.Fatal(err)
				}
			}

			// Hold the older events' locks, as a concurrent prune or session cleanup would. READ
			// COMMITTED keeps MySQL from also locking the gaps around them, which would block the
			// append's INSERT before its prune ever runs. MySQL's prune locks the created_at index
			// entry before the row, so lock through that index too, or deleting the rows below
			// deadlocks with the waiting prune.
			tx, err := store.DB().BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()
			forceIndex := ""
			if store.Dialect() == DialectMySQL {
				forceIndex = "FORCE INDEX (mmmcp_event_log_created_idx)"
			}
			if _, err := tx.ExecContext(ctx, store.bind(`
				SELECT event_index FROM mmmcp_event_log `+forceIndex+`
				WHERE session_id = ? AND stream_id = ?
				FOR UPDATE`), sessionID, "old"); err != nil {
				t.Fatal(err)
			}

			// 130 bytes over a 100-byte bound: the prune waits for the oldest event's lock.
			appended := make(chan error, 1)
			go func() { appended <- store.Append(ctx, sessionID, "new", make([]byte, 10)) }()
			waitForBlockedEventQuery(t, store)

			// Once both older events are gone, the prune deletes the append's own event and still
			// counts 120 bytes, then finds no row left.
			if _, err := tx.ExecContext(ctx, store.bind(`
				DELETE FROM mmmcp_event_log
				WHERE session_id = ? AND stream_id = ?`), sessionID, "old"); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := <-appended; err != nil {
				t.Fatalf("append whose prune ran out of rows: %v", err)
			}
		})
	}
}

// waitForBlockedEventQuery waits until another connection is waiting on a row lock in the event
// log. The CI MySQL user cannot read lock tables, but sees its own connections' statements;
// the driver runs statements with arguments as prepared statements (Execute).
func waitForBlockedEventQuery(t *testing.T, store *SQLStore) {
	t.Helper()
	query := `SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%mmmcp_event_log%'`
	if store.Dialect() == DialectMySQL {
		query = `
			SELECT COUNT(*) FROM information_schema.PROCESSLIST
			WHERE COMMAND IN ('Query', 'Execute') AND ID <> CONNECTION_ID() AND INFO LIKE '%mmmcp_event_log%'`
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		var waiting int
		if err := store.DB().QueryRowContext(t.Context(), query).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("append never waited for the held lock")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func eventCreatedAt(t *testing.T, store *SQLStore, sessionID string) []int64 {
	t.Helper()
	rows, err := store.DB().QueryContext(t.Context(), store.bind(`
		SELECT created_at FROM mmmcp_event_log
		WHERE session_id = ? AND stream_id = ?
		ORDER BY event_index`), sessionID, "")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var result []int64
	for rows.Next() {
		var createdAt int64
		if err := rows.Scan(&createdAt); err != nil {
			t.Fatal(err)
		}
		result = append(result, createdAt)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return result
}

func integrationDSN(environment string) func(*testing.T) string {
	return func(t *testing.T) string {
		dsn := os.Getenv(environment)
		if dsn == "" {
			// CI starts the databases; a missing DSN there means the test would silently not run.
			if os.Getenv("CI") != "" {
				t.Fatalf("%s is not set", environment)
			}
			t.Skipf("%s is not set", environment)
		}
		return dsn
	}
}
