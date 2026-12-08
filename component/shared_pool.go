package component

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/obot-platform/mmmcp/config"
)

const (
	// defaultOpenTimeout bounds opening a shared runtime for a component without a configured timeout. The open is
	// detached from the requests that wait on it, so without a bound a component that never answers would hold its
	// key until Close.
	defaultOpenTimeout = 30 * time.Second
	// maxClientIdentities bounds the runtimes one caller holds for one component, one per client identity. The
	// identity is the frontend client's name and version, which a stateless client sends with every request: without
	// a bound, a caller changing it on each request would keep a new connection open per request until it idles out.
	// A real client has one identity, or two while it upgrades.
	maxClientIdentities = 4
)

var (
	// ErrTooManyClientIdentities is returned by SharedPool.Acquire when the caller already holds runtimes for
	// maxClientIdentities client identities of the component. The request should run on a session of its own
	// instead.
	ErrTooManyClientIdentities = errors.New("component: caller holds shared runtimes for too many client identities")
)

// SharedKey identifies a component runtime that stateless frontend requests may share. Every field a connection's
// identity depends on is part of the key: requests that differ in any of them never share a runtime.
type SharedKey struct {
	// Caller identifies everything the connection's authentication depends on. The embedding application supplies
	// it; requests without one never share a runtime.
	Caller string
	// ConfigID is the frontend configuration ID, if any.
	ConfigID string
	// ClientName and ClientVersion are the forwarded frontend client identity, which a connection sends once and
	// reuses for every request on it.
	ClientName    string
	ClientVersion string
	// Fingerprint identifies the configuration the runtime was opened for.
	Fingerprint string
	// Component is the component's name.
	Component string
}

// SharedPool owns component runtimes that stateless frontend requests share across requests. Unlike Pool, which
// closes a frontend session's runtimes when that session ends, it closes runtimes that nobody used for its idle
// TTL.
type SharedPool struct {
	factory RuntimeFactory
	idleTTL time.Duration
	now     func() time.Time

	// ctx is cancelled by Close, which ends the sweeper and any open in progress.
	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	entries map[SharedKey]*sharedEntry
	// identities counts the entries of each caller's component: entries keyed by its key without the client
	// identity (withoutClient).
	identities map[SharedKey]int
	closed     bool
	sweeper    sync.WaitGroup
	// cleanup counts detached opens and closes, so Close can wait for them.
	cleanup         sync.WaitGroup
	cleanupErr      error
	cleanupFailures uint64
}

type sharedEntry struct {
	ready    chan struct{}
	runtime  Runtime
	err      error
	refs     int
	lastUsed time.Time
}

// NewSharedPool creates a shared runtime pool that closes runtimes idle for longer than idleTTL.
func NewSharedPool(factory RuntimeFactory, idleTTL time.Duration) *SharedPool {
	ctx, cancel := context.WithCancel(context.Background())
	p := &SharedPool{
		factory:    factory,
		idleTTL:    idleTTL,
		now:        time.Now,
		ctx:        ctx,
		cancel:     cancel,
		entries:    make(map[SharedKey]*sharedEntry),
		identities: make(map[SharedKey]int),
	}
	p.sweeper.Go(p.sweep)
	return p
}

// Acquire returns the runtime for key, opening it with server and opts if there is none, or if the one there has
// ended. Concurrent acquirers of a missing key wait for one open, which no acquirer's cancellation ends: it keeps
// ctx's values, and is bounded by server.Timeout, or defaultOpenTimeout without one, and by Close. A failed open is
// not cached. It returns ErrTooManyClientIdentities, opening nothing, when key's client identity would be one too many
// for its caller and component. The returned release function must be called after the operation finishes.
func (p *SharedPool) Acquire(ctx context.Context, key SharedKey, server config.Server, opts RuntimeOptions) (Runtime, func(), error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, nil, errors.New("component: shared pool is closed")
	}
	var stale *sharedEntry
	switch entry := p.entries[key]; {
	case entry != nil && entry.ended():
		// Replaced below, under the same key, so its client identity stays counted.
		stale = entry
		// Close waits for the stale runtime's detached Close below.
		p.cleanup.Add(1)
	case entry != nil:
		entry.refs++
		p.mu.Unlock()
		return p.wait(ctx, entry)
	case p.identities[key.withoutClient()] >= maxClientIdentities:
		p.mu.Unlock()
		return nil, nil, ErrTooManyClientIdentities
	default:
		p.identities[key.withoutClient()]++
	}
	entry := &sharedEntry{ready: make(chan struct{}), refs: 1, lastUsed: p.now()}
	p.entries[key] = entry
	p.cleanup.Add(1)
	p.mu.Unlock()

	if stale != nil {
		// Closing the dead runtime can wait on its transport, so it runs detached.
		go func() {
			defer p.cleanup.Done()
			p.recordCleanupErr(stale.runtime.Close())
		}()
	}

	go func() {
		defer p.cleanup.Done()
		timeout := server.Timeout
		if timeout <= 0 {
			timeout = defaultOpenTimeout
		}
		openCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		defer cancel()
		stop := context.AfterFunc(p.ctx, cancel)
		defer stop()

		runtime, err := p.factory.OpenRuntime(openCtx, server, opts)
		p.mu.Lock()
		entry.runtime, entry.err = runtime, err
		close(entry.ready)
		if err != nil && p.entries[key] == entry {
			p.remove(key)
		}
		p.mu.Unlock()
	}()
	return p.wait(ctx, entry)
}

// wait returns entry's runtime once its open finishes, holding the reference the caller took, or gives that
// reference back if the open fails or ctx ends first. A runtime nobody waits for any more stays pooled until idle.
func (p *SharedPool) wait(ctx context.Context, entry *sharedEntry) (Runtime, func(), error) {
	select {
	case <-entry.ready:
		if entry.err != nil {
			p.release(entry)
			return nil, nil, entry.err
		}
		return entry.runtime, p.releaseFunc(entry), nil
	case <-ctx.Done():
		p.release(entry)
		return nil, nil, ctx.Err()
	}
}

func (p *SharedPool) releaseFunc(entry *sharedEntry) func() {
	var once sync.Once
	return func() { once.Do(func() { p.release(entry) }) }
}

func (p *SharedPool) release(entry *sharedEntry) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if entry.refs > 0 {
		entry.refs--
	}
	entry.lastUsed = p.now()
}

// sweep closes idle runtimes until the pool closes.
func (p *SharedPool) sweep() {
	interval := max(p.idleTTL/2, time.Second)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
			p.evictIdle()
		}
	}
}

// evictIdle closes every ready runtime that nobody holds and nobody used for the idle TTL.
func (p *SharedPool) evictIdle() {
	var idle []*sharedEntry
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	cutoff := p.now().Add(-p.idleTTL)
	for key, entry := range p.entries {
		select {
		case <-entry.ready:
		default:
			continue
		}
		if entry.refs == 0 && entry.lastUsed.Before(cutoff) {
			idle = append(idle, entry)
			p.remove(key)
		}
	}
	if len(idle) > 0 {
		p.cleanup.Add(1)
	}
	p.mu.Unlock()

	if len(idle) == 0 {
		return
	}
	defer p.cleanup.Done()
	for _, entry := range idle {
		p.recordCleanupErr(entry.runtime.Close())
	}
}

// remove deletes key's entry, which must exist, and uncounts its client identity. The caller holds p.mu.
func (p *SharedPool) remove(key SharedKey) {
	delete(p.entries, key)
	group := key.withoutClient()
	if p.identities[group]--; p.identities[group] <= 0 {
		delete(p.identities, group)
	}
}

// withoutClient returns k without its client identity: the key of k's caller and component.
func (k SharedKey) withoutClient() SharedKey {
	k.ClientName, k.ClientVersion = "", ""
	return k
}

// Len returns the number of runtimes in the pool, open or opening.
func (p *SharedPool) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.entries)
}

// ended reports whether entry's runtime is ready but its downstream session has already ended.
func (e *sharedEntry) ended() bool {
	select {
	case <-e.ready:
		return e.err == nil && Ended(e.runtime)
	default:
		return false
	}
}

func (p *SharedPool) recordCleanupErr(err error) {
	if err == nil {
		return
	}
	p.mu.Lock()
	p.cleanupErr = err
	p.cleanupFailures++
	p.mu.Unlock()
}

// Close closes every runtime, waits for detached cleanup, and prevents future acquisitions.
func (p *SharedPool) Close() error {
	if p == nil {
		return nil
	}
	var entries []*sharedEntry
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	p.cancel()
	for key, entry := range p.entries {
		entries = append(entries, entry)
		p.remove(key)
	}
	p.mu.Unlock()
	p.sweeper.Wait()

	var result error
	for _, entry := range entries {
		<-entry.ready
		if entry.runtime != nil {
			result = errors.Join(result, entry.runtime.Close())
		}
	}
	p.cleanup.Wait()

	p.mu.Lock()
	if p.cleanupErr != nil {
		result = errors.Join(result, fmt.Errorf("%d shared runtime cleanup failures; last error: %w", p.cleanupFailures, p.cleanupErr))
	}
	p.mu.Unlock()

	return result
}
