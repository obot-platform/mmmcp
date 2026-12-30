package component

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/config"
)

type (
	openFunc        func(context.Context) (Runtime, error)
	closableRuntime struct{ Runtime }
)

func (f openFunc) OpenRuntime(ctx context.Context, _ config.Server, _ RuntimeOptions) (Runtime, error) {
	return f(ctx)
}

func (closableRuntime) Close() error { return nil }

// slowPool returns a pool whose opens take a second unless their context ends first, and a
// frontend session it does not watch.
func slowPool(opens *int) (*Pool, *mcp.ServerSession) {
	pool := NewPool(openFunc(func(ctx context.Context) (Runtime, error) {
		*opens++
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
			return closableRuntime{}, nil
		}
	}))
	frontend := &mcp.ServerSession{}
	pool.watched[frontend] = struct{}{}
	return pool, frontend
}

// Two calls share the connection being opened. Cancelling the one that started it must end
// only that call.
func TestPoolCancelledOpenerDoesNotFailWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var opens int
		pool, frontend := slowPool(&opens)
		server := config.Server{Name: "slow"}
		ctx, cancel := context.WithCancel(t.Context())
		first, second := make(chan error, 1), make(chan error, 1)
		go func() {
			_, _, err := pool.Acquire(ctx, frontend, "f", server, RuntimeOptions{})
			first <- err
		}()
		synctest.Wait()
		go func() {
			_, _, err := pool.Acquire(t.Context(), frontend, "f", server, RuntimeOptions{})
			second <- err
		}()
		synctest.Wait()

		started := time.Now()
		cancel()
		if err := <-first; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled call returned %v", err)
		}
		if waited := time.Since(started); waited != 0 {
			t.Fatalf("cancelled call waited %s for the open", waited)
		}
		if err := <-second; err != nil {
			t.Fatalf("the other call failed because the first was cancelled: %v", err)
		}
		if opens != 1 {
			t.Fatalf("opens = %d, want 1", opens)
		}
	})
}

// The open goes on when the only call waiting for it is cancelled, however long it takes for a
// component without a timeout. The next call uses its runtime.
func TestPoolReusesRuntimeOpenedForCancelledCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var opens, opened int
		pool := NewPool(openFunc(func(ctx context.Context) (Runtime, error) {
			opens++
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Hour):
				return closableRuntime{}, nil
			}
		}))
		frontend := &mcp.ServerSession{}
		pool.watched[frontend] = struct{}{}
		server := config.Server{Name: "slow"}
		opts := RuntimeOptions{OnOpen: func() { opened++ }}
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() {
			_, _, err := pool.Acquire(ctx, frontend, "f", server, opts)
			result <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled call returned %v", err)
		}
		time.Sleep(time.Hour)
		synctest.Wait()

		started := time.Now()
		runtime, release, err := pool.Acquire(t.Context(), frontend, "f", server, opts)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		if runtime == nil {
			t.Fatal("Acquire returned no runtime")
		}
		if waited := time.Since(started); waited != 0 {
			t.Fatalf("the next call waited %s for a runtime already open", waited)
		}
		if opens != 1 || opened != 1 {
			t.Fatalf("opens = %d, OnOpen calls = %d, want 1 and 1", opens, opened)
		}
	})
}

// Ending the frontend session ends an open in progress instead of waiting for it.
func TestPoolSessionEndCancelsOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var opens int
		pool, frontend := slowPool(&opens)
		result := make(chan error, 1)
		go func() {
			_, _, err := pool.Acquire(t.Context(), frontend, "f", config.Server{Name: "slow"}, RuntimeOptions{})
			result <- err
		}()
		synctest.Wait()

		started := time.Now()
		pool.closeSession(frontend)
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("Acquire returned %v", err)
		}
		if waited := time.Since(started); waited != 0 {
			t.Fatalf("session end waited %s for the open", waited)
		}
	})
}

// Closing cancels every open in progress at once, rather than each one after the previous has
// finished unwinding.
func TestPoolCloseCancelsAllOpensTogether(t *testing.T) {
	for name, closePool := range map[string]func(*Pool, *mcp.ServerSession){
		"session end": func(pool *Pool, frontend *mcp.ServerSession) { pool.closeSession(frontend) },
		"pool close":  func(pool *Pool, _ *mcp.ServerSession) { _ = pool.Close() },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pool := NewPool(openFunc(func(ctx context.Context) (Runtime, error) {
					<-ctx.Done()
					time.Sleep(time.Second) // unwinding after the cancellation
					return nil, ctx.Err()
				}))
				frontend := &mcp.ServerSession{}
				pool.watched[frontend] = struct{}{}
				names := []string{"a", "b", "c"}
				result := make(chan error, len(names))
				for _, name := range names {
					go func() {
						_, _, err := pool.Acquire(t.Context(), frontend, "f", config.Server{Name: name}, RuntimeOptions{})
						result <- err
					}()
				}
				synctest.Wait()

				started := time.Now()
				closePool(pool, frontend)
				if waited := time.Since(started); waited != time.Second {
					t.Fatalf("closing waited %s for the opens, want 1s", waited)
				}
				for range names {
					if err := <-result; !errors.Is(err, context.Canceled) {
						t.Fatalf("Acquire returned %v", err)
					}
				}
			})
		})
	}
}

// A pooled runtime outlives the request that opened it, so it must not keep that request's
// context, which carries its headers and arguments.
func TestPoolDropsOpenContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var opens int
		pool, frontend := slowPool(&opens)
		_, release, err := pool.Acquire(t.Context(), frontend, "f", config.Server{Name: "slow"}, RuntimeOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		pool.mu.Lock()
		defer pool.mu.Unlock()
		if len(pool.entries) != 1 {
			t.Fatalf("entries = %d, want 1", len(pool.entries))
		}
		for _, entry := range pool.entries {
			if entry.cancel != nil {
				t.Fatal("the entry still holds the context of the request that opened it")
			}
		}
	})
}
