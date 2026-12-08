package component

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/config"
)

// fakeSharedFactory opens fakeSharedRuntimes, failing while fail is set and blocking each open until release
// is closed, when it isn't nil.
type fakeSharedFactory struct {
	opens   atomic.Int64
	fail    atomic.Bool
	release chan struct{}
}

type fakeSharedRuntime struct {
	id     int64
	done   chan struct{}
	closed atomic.Int32
}

func (*fakeSharedRuntime) CallTool(context.Context, *mcp.CallToolParams) (*mcp.CallToolResult, error) {
	return &mcp.CallToolResult{}, nil
}

func (*fakeSharedRuntime) GetPrompt(context.Context, *mcp.GetPromptParams) (*mcp.GetPromptResult, error) {
	return &mcp.GetPromptResult{}, nil
}

func (*fakeSharedRuntime) ReadResource(context.Context, *mcp.ReadResourceParams) (*mcp.ReadResourceResult, error) {
	return &mcp.ReadResourceResult{}, nil
}

func (*fakeSharedRuntime) Subscribe(context.Context, *mcp.SubscribeParams) error     { return nil }
func (*fakeSharedRuntime) Unsubscribe(context.Context, *mcp.UnsubscribeParams) error { return nil }
func (r *fakeSharedRuntime) Done() <-chan struct{}                                   { return r.done }

func (r *fakeSharedRuntime) Close() error {
	r.closed.Add(1)
	return nil
}

func (f *fakeSharedFactory) OpenRuntime(ctx context.Context, _ config.Server, _ RuntimeOptions) (Runtime, error) {
	id := f.opens.Add(1)
	if f.release != nil {
		select {
		case <-f.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if f.fail.Load() {
		return nil, errors.New("open failed")
	}
	return &fakeSharedRuntime{id: id, done: make(chan struct{})}, nil
}

func testSharedKey() SharedKey {
	return SharedKey{
		Caller:        "caller",
		ConfigID:      "config",
		ClientName:    "client",
		ClientVersion: "1",
		Fingerprint:   "fingerprint",
		Component:     "component",
	}
}

func acquireShared(t *testing.T, p *SharedPool, key SharedKey) (*fakeSharedRuntime, func()) {
	t.Helper()
	runtime, release, err := p.Acquire(t.Context(), key, config.Server{Name: key.Component}, RuntimeOptions{})
	if err != nil {
		t.Fatalf("Acquire() error = %v", err)
	}
	return runtime.(*fakeSharedRuntime), release
}

func TestSharedPoolSharesOneOpenAcrossConcurrentAcquires(t *testing.T) {
	factory := &fakeSharedFactory{release: make(chan struct{})}
	p := NewSharedPool(factory, time.Hour)
	t.Cleanup(func() { _ = p.Close() })

	const acquirers = 50
	runtimes := make(chan Runtime, acquirers)
	var wg sync.WaitGroup
	for range acquirers {
		wg.Go(func() {
			runtime, release, err := p.Acquire(t.Context(), testSharedKey(), config.Server{}, RuntimeOptions{})
			if err != nil {
				t.Errorf("Acquire() error = %v", err)
				return
			}
			defer release()
			runtimes <- runtime
		})
	}
	// Let the acquirers queue behind the first open before it completes.
	time.Sleep(50 * time.Millisecond)
	close(factory.release)
	wg.Wait()
	close(runtimes)

	if got := factory.opens.Load(); got != 1 {
		t.Fatalf("opens = %d, want 1", got)
	}
	var first Runtime
	for runtime := range runtimes {
		if first == nil {
			first = runtime
		}
		if runtime != first {
			t.Fatal("acquirers of one key got different runtimes")
		}
	}
}

func TestSharedPoolOpenOutlivesTheAcquirerThatStartedIt(t *testing.T) {
	factory := &fakeSharedFactory{release: make(chan struct{})}
	p := NewSharedPool(factory, time.Hour)
	t.Cleanup(func() { _ = p.Close() })
	refs := func() int {
		p.mu.Lock()
		defer p.mu.Unlock()
		if entry := p.entries[testSharedKey()]; entry != nil {
			return entry.refs
		}
		return 0
	}

	firstCtx, cancelFirst := context.WithCancel(t.Context())
	firstErr := make(chan error, 1)
	go func() {
		_, _, err := p.Acquire(firstCtx, testSharedKey(), config.Server{}, RuntimeOptions{})
		firstErr <- err
	}()
	// The first acquirer must be the one that starts the open.
	waitUntil(t, func() bool { return factory.opens.Load() == 1 })
	type result struct {
		runtime Runtime
		release func()
		err     error
	}
	second := make(chan result, 1)
	go func() {
		runtime, release, err := p.Acquire(t.Context(), testSharedKey(), config.Server{}, RuntimeOptions{})
		second <- result{runtime: runtime, release: release, err: err}
	}()
	waitUntil(t, func() bool { return refs() == 2 })

	cancelFirst()
	if err := <-firstErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled acquirer error = %v, want context.Canceled", err)
	}
	if got := refs(); got != 1 {
		t.Fatalf("refs after the cancelled acquirer left = %d, want 1", got)
	}

	close(factory.release)
	got := <-second
	if got.err != nil {
		t.Fatalf("waiter error = %v, want the runtime the cancelled acquirer started opening", got.err)
	}
	got.release()
	if opens := factory.opens.Load(); opens != 1 {
		t.Errorf("opens = %d, want 1", opens)
	}
}

func waitUntil(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within 5s")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestSharedPoolReplacesEndedRuntime(t *testing.T) {
	p := NewSharedPool(&fakeSharedFactory{}, time.Hour)
	t.Cleanup(func() { _ = p.Close() })

	ended, release := acquireShared(t, p, testSharedKey())
	release()
	close(ended.done)

	replacement, release := acquireShared(t, p, testSharedKey())
	release()
	if replacement == ended {
		t.Fatal("an ended runtime was handed out again")
	}
	// The stale runtime closes in the background; Close waits for it.
	if err := p.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if got := ended.closed.Load(); got != 1 {
		t.Errorf("ended runtime closed %d times, want 1", got)
	}
}

func TestSharedPoolDoesNotCacheOpenFailures(t *testing.T) {
	factory := &fakeSharedFactory{}
	p := NewSharedPool(factory, time.Hour)
	t.Cleanup(func() { _ = p.Close() })

	factory.fail.Store(true)
	if _, _, err := p.Acquire(t.Context(), testSharedKey(), config.Server{}, RuntimeOptions{}); err == nil {
		t.Fatal("Acquire() error = nil, want the open error")
	}
	if got := p.Len(); got != 0 {
		t.Fatalf("entries after a failed open = %d, want 0", got)
	}

	factory.fail.Store(false)
	_, release := acquireShared(t, p, testSharedKey())
	release()
	if got := factory.opens.Load(); got != 2 {
		t.Errorf("opens = %d, want 2: the failure must not be cached", got)
	}
}

func TestSharedPoolEvictsOnlyIdleUnheldRuntimes(t *testing.T) {
	p := NewSharedPool(&fakeSharedFactory{}, time.Minute)
	t.Cleanup(func() { _ = p.Close() })
	now := time.Now()
	p.mu.Lock()
	p.now = func() time.Time { return now }
	p.mu.Unlock()

	idleKey, heldKey := testSharedKey(), testSharedKey()
	heldKey.Component = "held"
	idle, releaseIdle := acquireShared(t, p, idleKey)
	releaseIdle()
	held, releaseHeld := acquireShared(t, p, heldKey)

	// Both are past the TTL, but one is still in use.
	now = now.Add(2 * time.Minute)
	p.evictIdle()
	if got := idle.closed.Load(); got != 1 {
		t.Fatalf("idle runtime closed %d times, want 1", got)
	}
	if got := held.closed.Load(); got != 0 {
		t.Fatalf("held runtime closed %d times, want 0", got)
	}

	// Once released, it is idle from the release on.
	releaseHeld()
	now = now.Add(30 * time.Second)
	p.evictIdle()
	if got := held.closed.Load(); got != 0 {
		t.Fatalf("runtime released 30s ago closed %d times, want 0", got)
	}
	now = now.Add(time.Minute)
	p.evictIdle()
	if got := held.closed.Load(); got != 1 {
		t.Fatalf("runtime idle past the TTL closed %d times, want 1", got)
	}
	if got := p.Len(); got != 0 {
		t.Fatalf("entries after eviction = %d, want 0", got)
	}
}

func TestSharedPoolCloseClosesEverything(t *testing.T) {
	p := NewSharedPool(&fakeSharedFactory{}, time.Hour)
	first, release := acquireShared(t, p, testSharedKey())
	release()
	otherKey := testSharedKey()
	otherKey.Caller = "other"
	second, release := acquireShared(t, p, otherKey)
	release()

	if err := p.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if first.closed.Load() != 1 || second.closed.Load() != 1 {
		t.Fatalf("closed = %d, %d; want every runtime closed once", first.closed.Load(), second.closed.Load())
	}
	if _, _, err := p.Acquire(t.Context(), testSharedKey(), config.Server{}, RuntimeOptions{}); err == nil {
		t.Fatal("Acquire() after Close succeeded")
	}
	if err := p.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
}

// A caller that changes its client identity on every request keeps at most maxClientIdentities runtimes open per
// component. The bound counts identities, so an identity already held still shares its runtime, and one freed by
// eviction or a failed open makes room for another.
func TestSharedPoolCapsClientIdentitiesPerCallerAndComponent(t *testing.T) {
	factory := &fakeSharedFactory{}
	p := NewSharedPool(factory, time.Minute)
	t.Cleanup(func() { _ = p.Close() })
	now := time.Now()
	p.mu.Lock()
	p.now = func() time.Time { return now }
	p.mu.Unlock()
	withClient := func(version string) SharedKey {
		key := testSharedKey()
		key.ClientVersion = version
		return key
	}
	refused := func(key SharedKey) {
		t.Helper()
		if _, _, err := p.Acquire(t.Context(), key, config.Server{Name: key.Component}, RuntimeOptions{}); !errors.Is(err, ErrTooManyClientIdentities) {
			t.Fatalf("Acquire(%s) error = %v, want ErrTooManyClientIdentities", key.ClientVersion, err)
		}
	}

	first, release := acquireShared(t, p, withClient("0"))
	release()
	for i := 1; i < maxClientIdentities; i++ {
		_, release := acquireShared(t, p, withClient(fmt.Sprint(i)))
		release()
	}
	opens := factory.opens.Load()
	refused(withClient("new"))
	if got := factory.opens.Load(); got != opens {
		t.Fatalf("opens = %d after a refused acquire, want %d", got, opens)
	}

	// Held identities still share, and other components and callers have bounds of their own.
	if again, release := acquireShared(t, p, withClient("0")); again != first {
		t.Fatal("an identity under the bound didn't share its runtime")
	} else {
		release()
	}
	otherComponent, otherCaller := withClient("new"), withClient("new")
	otherComponent.Component, otherCaller.Caller = "other", "other"
	for _, key := range []SharedKey{otherComponent, otherCaller} {
		_, release := acquireShared(t, p, key)
		release()
	}

	// Replacing an ended runtime keeps its identity, without counting it twice.
	close(first.done)
	_, release = acquireShared(t, p, withClient("0"))
	release()
	refused(withClient("new"))

	// A failed open frees its identity.
	now = now.Add(2 * time.Minute)
	p.evictIdle()
	factory.fail.Store(true)
	if _, _, err := p.Acquire(t.Context(), withClient("failing"), config.Server{Name: "component"}, RuntimeOptions{}); err == nil {
		t.Fatal("Acquire() error = nil, want the open failure")
	}
	factory.fail.Store(false)
	for i := range maxClientIdentities {
		_, release := acquireShared(t, p, withClient(fmt.Sprint("after-", i)))
		release()
	}
	refused(withClient("new"))

	// Eviction frees every identity it closes.
	now = now.Add(2 * time.Minute)
	p.evictIdle()
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.identities) != 0 {
		t.Errorf("identities after evicting everything = %v, want none", p.identities)
	}
}
