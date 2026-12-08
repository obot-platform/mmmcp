package catalog

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/obot-platform/mmmcp/component"
	"github.com/obot-platform/mmmcp/config"
)

type callerContextKey struct{}

// fakeClock is a registry clock that tests advance.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

// watchingDiscoverer discovers configured features per component and opens fake watch streams.
type watchingDiscoverer struct {
	mu          sync.Mutex
	features    map[string]*component.Features
	failing     map[string]bool
	discoveries map[string]int
	// gates hold a component's discoveries until they are closed.
	gates map[string]chan struct{}
	// needsCaller fails a component's discoveries that carry no caller, as one needing the request's credentials.
	needsCaller map[string]bool
	// denied holds, by component, a caller whose discoveries of it fail authorization.
	denied  map[string]string
	watches int
	streams chan *fakeStream
}

// fakeStream is one open watch stream, which the test drives.
type fakeStream struct {
	// name is the watched component's.
	name string
	ctx  context.Context
	h    component.WatchHandler
	end  chan error
}

// hookRecorder records registry hook calls.
type hookRecorder struct {
	mu      sync.Mutex
	changed []changeCall
	removed []string
}

type changeCall struct {
	fingerprints []string
	family       component.FeatureFamily
	// notified is set once the function OnChanged returned has run.
	notified bool
}

type getResult struct {
	catalog *Catalog
	err     error
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newWatchingDiscoverer() *watchingDiscoverer {
	return &watchingDiscoverer{
		features:    make(map[string]*component.Features),
		failing:     make(map[string]bool),
		discoveries: make(map[string]int),
		gates:       make(map[string]chan struct{}),
		needsCaller: make(map[string]bool),
		denied:      make(map[string]string),
		streams:     make(chan *fakeStream, 10),
	}
}

func (d *watchingDiscoverer) set(name string, ttl time.Duration, listChanged component.ListChangedFamilies, tools ...string) {
	features := &component.Features{ProtocolVersion: "2026-07-28", TTL: ttl, ListChanged: listChanged}
	for _, tool := range tools {
		features.Tools = append(features.Tools, &mcp.Tool{Name: tool, InputSchema: map[string]any{"type": "object"}})
	}
	features.Prompts = []*mcp.Prompt{{Name: name + "-prompt"}}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.features[name] = features
}

func (d *watchingDiscoverer) fail(name string, failing bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.failing[name] = failing
}

// hold makes discoveries of a component wait until the returned function is called.
func (d *watchingDiscoverer) hold(name string) func() {
	gate := make(chan struct{})
	d.mu.Lock()
	d.gates[name] = gate
	d.mu.Unlock()
	return sync.OnceFunc(func() {
		d.mu.Lock()
		if d.gates[name] == gate {
			delete(d.gates, name)
		}
		d.mu.Unlock()
		close(gate)
	})
}

func (d *watchingDiscoverer) count(name string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.discoveries[name]
}

func (d *watchingDiscoverer) watchCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.watches
}

func (d *watchingDiscoverer) Discover(ctx context.Context, server config.Server) (*component.Features, error) {
	d.mu.Lock()
	d.discoveries[server.Name]++
	gate := d.gates[server.Name]
	d.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.needsCaller[server.Name] && ctx.Value(callerContextKey{}) == nil {
		return nil, errors.New("no caller credentials")
	}
	if caller, ok := ctx.Value(callerContextKey{}).(string); ok && d.denied[server.Name] == caller {
		return nil, &component.AuthorizationError{Component: server.Name, StatusCode: http.StatusUnauthorized}
	}
	if d.failing[server.Name] {
		return nil, errors.New("discovery failed")
	}
	features := *d.features[server.Name]
	switch server.DiscoveryMethod {
	case "tools":
		features.Prompts = nil
	case "prompts":
		features.Tools = nil
	}
	return &features, nil
}

func (d *watchingDiscoverer) NewWatch(_ context.Context, server config.Server, _ string, _ component.ListChangedFamilies) (component.WatchStream, error) {
	d.mu.Lock()
	d.watches++
	d.mu.Unlock()
	return func(ctx context.Context, h component.WatchHandler) error {
		stream := &fakeStream{name: server.Name, ctx: ctx, h: h, end: make(chan error, 1)}
		d.streams <- stream
		select {
		case err := <-stream.end:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}, nil
}

func (d *watchingDiscoverer) nextStream(t *testing.T) *fakeStream {
	t.Helper()
	select {
	case stream := <-d.streams:
		return stream
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a watch stream")
		return nil
	}
}

// nextStreams returns the next n watch streams opened, by component, whatever order they opened in.
func (d *watchingDiscoverer) nextStreams(t *testing.T, n int) map[string]*fakeStream {
	t.Helper()
	streams := make(map[string]*fakeStream, n)
	for range n {
		stream := d.nextStream(t)
		streams[stream.name] = stream
	}
	return streams
}

func (h *hookRecorder) hooks() Hooks {
	return Hooks{
		CallerKey: func(ctx context.Context) (string, bool) {
			caller, ok := ctx.Value(callerContextKey{}).(string)
			return caller, ok
		},
		OnChanged: func(fingerprints []string, family component.FeatureFamily) func() {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.changed = append(h.changed, changeCall{fingerprints: slices.Clone(fingerprints), family: family})
			i := len(h.changed) - 1
			return func() {
				h.mu.Lock()
				defer h.mu.Unlock()
				h.changed[i].notified = true
			}
		},
		OnRemoved: func(fingerprint string) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.removed = append(h.removed, fingerprint)
		},
	}
}

func (h *hookRecorder) changes() []changeCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.changed)
}

func (h *hookRecorder) removals() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.removed)
}

func newFreshnessRegistry(t *testing.T, discoverer component.Discoverer) (*Registry, *fakeClock, *hookRecorder) {
	t.Helper()
	clock := &fakeClock{now: time.Now()}
	recorder := &hookRecorder{}
	r := NewRegistryWithHooks(discoverer, recorder.hooks())
	r.mu.Lock()
	r.now = clock.Now
	r.backoff = func(int) time.Duration { return 0 }
	r.mu.Unlock()
	t.Cleanup(r.Close)
	return r, clock, recorder
}

func asCaller(t *testing.T, caller string) context.Context {
	t.Helper()
	return context.WithValue(t.Context(), callerContextKey{}, caller)
}

// familyConfig is the configuration of one discovery method's catalog, as requestCatalogConfig makes them.
func familyConfig(family string, names ...string) *config.Config {
	cfg := &config.Config{}
	for _, name := range names {
		cfg.Servers = append(cfg.Servers, config.Server{Name: name, URL: "https://" + name + ".test/mcp", DiscoveryMethod: family})
	}
	return cfg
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

// getAsync starts a Get and returns where its result arrives.
func getAsync(ctx context.Context, r *Registry, cfg *config.Config) <-chan getResult {
	result := make(chan getResult, 1)
	go func() {
		compiled, _, err := r.Get(ctx, cfg)
		result <- getResult{catalog: compiled, err: err}
	}()
	return result
}

func mustGet(ctx context.Context, t *testing.T, r *Registry, cfg *config.Config) (*Catalog, string) {
	t.Helper()
	compiled, fingerprint, err := r.Get(ctx, cfg)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	return compiled, fingerprint
}

func cached(t *testing.T, r *Registry, cfg *config.Config) bool {
	t.Helper()
	_, ok := r.Cached(cfg)
	return ok
}

func TestFreshFor(t *testing.T) {
	tests := []struct {
		name    string
		ttl     time.Duration
		family  string
		watched bool
		want    time.Duration
	}{
		{
			name:   "no ttl, unwatched",
			family: "tools",
			want:   freshnessFloor,
		},
		{
			name:   "ttl between the bounds, unwatched",
			ttl:    5 * time.Minute,
			family: "tools",
			want:   5 * time.Minute,
		},
		{
			name:   "ttl above the ceiling, unwatched",
			ttl:    2 * time.Hour,
			family: "tools",
			want:   freshnessCeiling,
		},
		{
			name:    "no ttl, watched",
			family:  "tools",
			watched: true,
			want:    freshnessCeiling,
		},
		{
			name:    "ttl below the floor, watched",
			ttl:     time.Millisecond,
			family:  "",
			watched: true,
			want:    freshnessFloor,
		},
		{
			name:   "initialize lists nothing",
			family: "initialize",
			want:   freshnessCeiling,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := freshFor(tt.ttl, tt.family, tt.watched); got != tt.want {
				t.Errorf("freshFor() = %s, want %s", got, tt.want)
			}
		})
	}
}

func TestExpiryRediscoversOnlyExpiredComponents(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 10*time.Minute, component.ListChangedFamilies{}, "one")
	d.set("b", 0, component.ListChangedFamilies{}, "two")
	r, clock, _ := newFreshnessRegistry(t, d)
	cfg := familyConfig("tools", "a", "b")

	first, _ := mustGet(t.Context(), t, r, cfg)
	clock.Advance(2 * time.Minute)
	second, _ := mustGet(t.Context(), t, r, cfg)
	if got := [2]int{d.count("a"), d.count("b")}; got != [2]int{1, 2} {
		t.Fatalf("discoveries (a, b) = %v, want [1 2]: only b's floor expired", got)
	}
	if first == second {
		t.Fatal("an expired catalog was served again")
	}

	clock.Advance(9 * time.Minute)
	mustGet(t.Context(), t, r, cfg)
	if got := [2]int{d.count("a"), d.count("b")}; got != [2]int{2, 3} {
		t.Fatalf("discoveries (a, b) = %v, want [2 3]", got)
	}
}

func TestExpiredRediscoveryFailureFailsTheRequest(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", time.Hour, component.ListChangedFamilies{}, "one")
	d.set("b", 0, component.ListChangedFamilies{}, "two")
	r, clock, _ := newFreshnessRegistry(t, d)
	cfg := familyConfig("tools", "a", "b")

	mustGet(t.Context(), t, r, cfg)
	d.fail("b", true)
	clock.Advance(2 * time.Minute)
	if _, _, err := r.Get(t.Context(), cfg); err == nil {
		t.Fatal("Get() served a catalog without its expired component")
	}
}

func TestIdleCatalogsAreEvicted(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 2*time.Hour, component.ListChangedFamilies{}, "one")
	r, clock, recorder := newFreshnessRegistry(t, d)
	used, idle := familyConfig("tools", "a"), familyConfig("prompts", "a")

	mustGet(t.Context(), t, r, used)
	_, idleFingerprint := mustGet(t.Context(), t, r, idle)
	clock.Advance(20 * time.Minute)
	mustGet(t.Context(), t, r, used)
	clock.Advance(15 * time.Minute)
	r.evictIdle()

	if !cached(t, r, used) {
		t.Error("a catalog used within the idle TTL was evicted")
	}
	if cached(t, r, idle) {
		t.Error("an idle catalog was not evicted")
	}
	if got := recorder.removals(); !slices.Equal(got, []string{idleFingerprint}) {
		t.Errorf("OnRemoved = %v, want the idle catalog's fingerprint", got)
	}
}

func TestWatchersAreSharedPerCallerAndComponent(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{Tools: true, Prompts: true}, "one")
	r, _, _ := newFreshnessRegistry(t, d)
	candidate := familyConfig("tools", "a")
	candidate.Servers[0].Prefix = "a"

	for _, cfg := range []*config.Config{familyConfig("tools", "a"), familyConfig("prompts", "a"), familyConfig("", "a"), candidate} {
		mustGet(asCaller(t, "first"), t, r, cfg)
	}
	d.nextStream(t)
	select {
	case <-d.streams:
		t.Fatal("one caller opened two streams to one component")
	case <-time.After(100 * time.Millisecond):
	}
	// Callers' configurations differ, as Obot's per-user revision makes them.
	other := familyConfig("tools", "a")
	other.Servers[0].Headers = map[string]string{"X-Caller": "second"}
	mustGet(asCaller(t, "second"), t, r, other)
	d.nextStream(t)
	if got := d.watchCount(); got != 2 {
		t.Fatalf("watches for two callers = %d, want 2", got)
	}
}

func TestWatcherChangeInvalidatesOnlyItsCallersFamily(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{Tools: true, Prompts: true}, "one")
	r, _, recorder := newFreshnessRegistry(t, d)
	tools, prompts := familyConfig("tools", "a"), familyConfig("prompts", "a")

	_, toolsFingerprint := mustGet(asCaller(t, "first"), t, r, tools)
	mustGet(asCaller(t, "first"), t, r, prompts)
	first := d.nextStream(t)
	first.h.Acknowledged(component.ListChangedFamilies{Tools: true, Prompts: true})

	// Callers' configurations differ, as Obot's per-user revision makes them.
	otherTools := familyConfig("tools", "a")
	otherTools.Servers[0].Headers = map[string]string{"X-Caller": "second"}
	mustGet(asCaller(t, "second"), t, r, otherTools)
	d.nextStream(t)

	first.h.Changed(component.FeatureTools)

	if got := recorder.changes(); len(got) != 1 || !slices.Equal(got[0].fingerprints, []string{toolsFingerprint}) || got[0].family != component.FeatureTools {
		t.Fatalf("OnChanged = %+v, want only the first caller's tools catalog", got)
	}
	if cached(t, r, tools) {
		t.Error("the changed family's catalog is still cached")
	}
	if !cached(t, r, prompts) {
		t.Error("another family's catalog was invalidated")
	}
	if !cached(t, r, otherTools) {
		t.Error("another caller's catalog was invalidated")
	}
	if got := recorder.removals(); !slices.Equal(got, []string{toolsFingerprint}) {
		t.Errorf("OnRemoved = %v, want the invalidated catalog", got)
	}
}

func TestWatchedFreshnessFollowsTheConnection(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one")
	r, clock, _ := newFreshnessRegistry(t, d)
	cfg := familyConfig("tools", "a")

	// Discovered before its stream was acknowledged: a change in between would be missed, so it is unwatched.
	mustGet(t.Context(), t, r, cfg)
	stream := d.nextStream(t)
	stream.h.Acknowledged(component.ListChangedFamilies{Tools: true})
	clock.Advance(2 * time.Minute)
	mustGet(t.Context(), t, r, cfg)
	if got := d.count("a"); got != 2 {
		t.Fatalf("discoveries = %d, want 2: the unwatched floor expired", got)
	}

	clock.Advance(30 * time.Minute)
	mustGet(t.Context(), t, r, cfg)
	if got := d.count("a"); got != 2 {
		t.Fatalf("discoveries = %d, want 2: a watched component stays fresh", got)
	}

	stream.end <- errors.New("dropped")
	d.nextStream(t) // reconnecting, not yet acknowledged
	clock.Advance(2 * time.Minute)
	mustGet(t.Context(), t, r, cfg)
	if got := d.count("a"); got != 3 {
		t.Fatalf("discoveries = %d, want 3: a disconnected watcher's components are fresh only for the floor", got)
	}
}

func TestUnsupportedWatchIsNotRetried(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one")
	r, clock, _ := newFreshnessRegistry(t, d)
	cfg := familyConfig("tools", "a")

	mustGet(t.Context(), t, r, cfg)
	d.nextStream(t).end <- component.ErrWatchUnsupported
	select {
	case <-d.streams:
		t.Fatal("an unsupported watch was reopened")
	case <-time.After(100 * time.Millisecond):
	}

	// Support doesn't depend on credentials, so the next rebuild doesn't watch again either.
	clock.Advance(2 * time.Minute)
	mustGet(t.Context(), t, r, cfg)
	if got := d.count("a"); got != 2 {
		t.Fatalf("discoveries = %d, want 2: the catalog must have been rebuilt", got)
	}
	select {
	case <-d.streams:
		t.Fatal("a rebuild reopened an unsupported watch")
	case <-time.After(100 * time.Millisecond):
	}
}

// A watch refused for good, as for a credential that expired, must not stay cached: the next catalog installed
// with the component watches it again, with that request's credentials.
func TestRefusedWatchIsStartedAgainByTheNextCatalog(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one")
	r, clock, _ := newFreshnessRegistry(t, d)
	cfg := familyConfig("tools", "a")

	mustGet(t.Context(), t, r, cfg)
	refused := d.nextStream(t)
	refused.end <- &component.AuthorizationError{Component: "a", StatusCode: http.StatusUnauthorized}
	var cancelled error
	waitUntil(t, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		// Read in the hold that first sees it gone: forgetWatcher cancels it in the hold that removes it.
		cancelled = refused.ctx.Err()
		return len(r.watchers) == 0
	})
	if cancelled == nil {
		t.Error("a refused watcher was gone but not yet cancelled")
	}

	// The refused watcher left its component unwatched, so the catalog expires with the floor.
	clock.Advance(2 * time.Minute)
	mustGet(t.Context(), t, r, cfg)
	stream := d.nextStream(t)
	stream.h.Acknowledged(component.ListChangedFamilies{Tools: true})
	if got := d.watchCount(); got != 2 {
		t.Fatalf("watches = %d, want 2: the component must be watched again", got)
	}
	clock.Advance(2 * time.Minute)
	mustGet(t.Context(), t, r, cfg)
	clock.Advance(30 * time.Minute)
	mustGet(t.Context(), t, r, cfg)
	if got := d.count("a"); got != 3 {
		t.Fatalf("discoveries = %d, want 3: once watched again, the component stays fresh", got)
	}
}

// A component reused by an expiry recompile has no catalog to invalidate while the recompile runs. A change it
// reports then must still reach the next request and the catalog's listeners.
func TestChangeDuringAnExpiryRecompileIsNotLost(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one")
	d.set("b", 0, component.ListChangedFamilies{}, "two")
	r, clock, recorder := newFreshnessRegistry(t, d)
	cfg := familyConfig("tools", "a", "b")

	mustGet(t.Context(), t, r, cfg)
	stream := d.nextStream(t)
	stream.h.Acknowledged(component.ListChangedFamilies{Tools: true})
	// Discovered again while watched, a stays fresh until the ceiling, and unwatched b until the floor.
	clock.Advance(2 * time.Minute)
	mustGet(t.Context(), t, r, cfg)
	if got := [2]int{d.count("a"), d.count("b")}; got != [2]int{2, 2} {
		t.Fatalf("discoveries (a, b) = %v, want [2 2]", got)
	}

	release := d.hold("b")
	t.Cleanup(release)
	clock.Advance(2 * time.Minute)
	recompiled := getAsync(t.Context(), r, cfg)
	waitUntil(t, func() bool { return d.count("b") == 3 })
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one", "three")
	stream.h.Changed(component.FeatureTools)
	release()
	got := <-recompiled
	if got.err != nil {
		t.Fatalf("Get() error = %v", got.err)
	}

	// The compile discovered a again before releasing its waiters, so they already have the change.
	if names := toolNames(got.catalog.Tools()); !slices.Contains(names, "a__three") {
		t.Fatalf("tools = %v, want a's tool added during the recompile", names)
	}
	if got := d.count("a"); got != 3 {
		t.Fatalf("discoveries of a = %d, want 3: one more for the change", got)
	}
	if got := recorder.changes(); len(got) != 0 {
		t.Fatalf("OnChanged = %+v, want none: nothing installed missed the change", got)
	}
}

// A component reused by an expiry recompile has no entry referencing its watcher while the recompile runs, so a
// stream dropping then clamps nothing, and a change made while it is down goes unheard. Whether the stream is back
// before the install or not, the component gets only unwatched freshness.
func TestStreamDropDuringARecompileLimitsReusedFreshness(t *testing.T) {
	tests := []struct {
		name             string
		reconnectedFirst bool
	}{
		{
			name:             "reconnected before the install",
			reconnectedFirst: true,
		},
		{
			name:             "reconnected after the install",
			reconnectedFirst: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := newWatchingDiscoverer()
			d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one")
			d.set("b", 0, component.ListChangedFamilies{}, "two")
			r, clock, _ := newFreshnessRegistry(t, d)
			cfg := familyConfig("tools", "a", "b")

			mustGet(t.Context(), t, r, cfg)
			stream := d.nextStream(t)
			stream.h.Acknowledged(component.ListChangedFamilies{Tools: true})
			clock.Advance(2 * time.Minute)
			mustGet(t.Context(), t, r, cfg)

			// b has expired and a, watched, hasn't, so the recompile reuses a.
			release := d.hold("b")
			t.Cleanup(release)
			clock.Advance(2 * time.Minute)
			recompiled := getAsync(t.Context(), r, cfg)
			waitUntil(t, func() bool { return d.count("b") == 3 })
			stream.end <- errors.New("dropped")
			stream = d.nextStream(t)
			d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one", "three")
			if tt.reconnectedFirst {
				stream.h.Acknowledged(component.ListChangedFamilies{Tools: true})
			}
			release()
			if got := <-recompiled; got.err != nil {
				t.Fatalf("Get() error = %v", got.err)
			}
			if !tt.reconnectedFirst {
				stream.h.Acknowledged(component.ListChangedFamilies{Tools: true})
			}

			clock.Advance(2 * time.Minute)
			compiled, _ := mustGet(t.Context(), t, r, cfg)
			if names := toolNames(compiled.Tools()); !slices.Contains(names, "a__three") {
				t.Fatalf("tools = %v, want a rediscovered within its unwatched freshness", names)
			}
		})
	}
}

// A stream acknowledged while another of its caller's catalogs compiles, as on a cold start that lists every family
// at once, is not a change: the compile discovers nothing again, so cannot fail for it. Its discoveries may predate
// the stream, so they get unwatched freshness.
func TestAcknowledgementDuringACompileIsNotAChange(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one")
	d.set("b", 0, component.ListChangedFamilies{}, "two")
	r, clock, _ := newFreshnessRegistry(t, d)
	ctx := asCaller(t, "caller")
	both := familyConfig("tools", "a", "b")

	mustGet(ctx, t, r, familyConfig("tools", "a"))
	stream := d.nextStream(t)
	release := d.hold("b")
	t.Cleanup(release)
	compiling := getAsync(ctx, r, both)
	waitUntil(t, func() bool { return d.count("a") == 2 && d.count("b") == 1 })
	d.fail("a", true)
	stream.h.Acknowledged(component.ListChangedFamilies{Tools: true})
	release()

	if got := <-compiling; got.err != nil {
		t.Fatalf("Get() error = %v, want the compile's first pass to stand", got.err)
	}
	if got := d.count("a"); got != 2 {
		t.Fatalf("discoveries of a = %d, want 2: an acknowledgement is not a change", got)
	}
	d.fail("a", false)
	clock.Advance(2 * time.Minute)
	mustGet(ctx, t, r, both)
	if got := d.count("a"); got != 3 {
		t.Fatalf("discoveries of a = %d, want 3: discovered before the acknowledgement, a was unwatched", got)
	}
}

// A request waiting on a compile that ended needing authorization compiles again with its own credentials, reusing
// what that compile discovered, and publishes the result. A change on the caller's watcher meanwhile has no catalog
// to invalidate, and nobody tracks the configuration yet to be told of it, so the retry itself must return it. One
// that changes again even then is published expired, and its listeners are told.
func TestChangeDuringAnAuthorizationRetryIsNotLost(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one")
	d.set("b", 0, component.ListChangedFamilies{}, "two")
	d.denied["b"] = "denied"
	r, clock, recorder := newFreshnessRegistry(t, d)
	ctx := asCaller(t, "caller")
	cfg := familyConfig("tools", "a", "b")
	fingerprint, err := Fingerprint(cfg)
	if err != nil {
		t.Fatal(err)
	}

	// The caller watches a through another catalog.
	mustGet(ctx, t, r, familyConfig("tools", "a"))
	stream := d.nextStream(t)
	stream.h.Acknowledged(component.ListChangedFamilies{Tools: true})

	// The denied caller's compile keeps a and fails on b, with the caller waiting on it.
	releaseFirst := d.hold("b")
	t.Cleanup(releaseFirst)
	denied := getAsync(asCaller(t, "denied"), r, cfg)
	waitUntil(t, func() bool { return d.count("b") == 1 })
	clock.Advance(time.Second)
	waiting := getAsync(ctx, r, cfg)
	waitUntil(t, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.entries[fingerprint] != nil && r.entries[fingerprint].lastUsed.Equal(clock.Now())
	})

	// The caller's retry reuses a, kept from the denied compile, and discovers b; a changes meanwhile, and again
	// while the retry discovers it once more.
	releaseRetry := d.hold("b")
	t.Cleanup(releaseRetry)
	releaseFirst()
	if got := <-denied; len(component.AuthorizationErrors(got.err)) == 0 {
		t.Fatalf("denied Get() error = %v, want an authorization error", got.err)
	}
	waitUntil(t, func() bool { return d.count("b") == 2 })
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one", "three")
	stream.h.Changed(component.FeatureTools)
	releaseA := d.hold("a")
	t.Cleanup(releaseA)
	releaseRetry()
	waitUntil(t, func() bool { return d.count("a") == 3 })
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one", "three", "four")
	stream.h.Changed(component.FeatureTools)
	releaseA()
	got := <-waiting
	if got.err != nil {
		t.Fatalf("Get() error = %v", got.err)
	}

	if names := toolNames(got.catalog.Tools()); !slices.Contains(names, "a__three") {
		t.Fatalf("tools = %v, want the retry to return a's tool added while it compiled", names)
	}
	if !slices.ContainsFunc(recorder.changes(), func(c changeCall) bool {
		return slices.Equal(c.fingerprints, []string{fingerprint}) && c.notified
	}) {
		t.Fatalf("OnChanged = %+v, want the published catalog's listeners told", recorder.changes())
	}
	compiled, _ := mustGet(ctx, t, r, cfg)
	if names := toolNames(compiled.Tools()); !slices.Contains(names, "a__four") {
		t.Fatalf("tools = %v, want a, published expired, discovered again", names)
	}
}

// Features kept from a compile that ended needing authorization are as old as that compile. A change heard after
// it, on a watcher that references no catalog of the configuration, leaves them in place, so the next compile that
// reuses them must count changes from when they were discovered.
func TestKeptFeaturesCountChangesFromTheirDiscovery(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one")
	d.set("b", 0, component.ListChangedFamilies{}, "two")
	d.denied["b"] = "denied"
	r, _, _ := newFreshnessRegistry(t, d)
	ctx := asCaller(t, "caller")
	cfg := familyConfig("tools", "a", "b")

	// The caller watches a through another catalog.
	mustGet(ctx, t, r, familyConfig("tools", "a"))
	stream := d.nextStream(t)
	stream.h.Acknowledged(component.ListChangedFamilies{Tools: true})

	if _, _, err := r.Get(asCaller(t, "denied"), cfg); len(component.AuthorizationErrors(err)) == 0 {
		t.Fatalf("denied Get() error = %v, want an authorization error", err)
	}
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one", "three")
	stream.h.Changed(component.FeatureTools)

	compiled, _ := mustGet(ctx, t, r, cfg)
	if names := toolNames(compiled.Tools()); !slices.Contains(names, "a__three") {
		t.Fatalf("tools = %v, want a's tool added after it was kept", names)
	}
}

// A compile that reuses a still-fresh component and ends needing authorization does not keep the reused features:
// a later compile could not tell how old they are. A change its stream missed while down would otherwise be served,
// watched, for up to the ceiling.
func TestReusedFeaturesAreNotKept(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one")
	d.set("b", 0, component.ListChangedFamilies{}, "two")
	d.denied["b"] = "denied"
	r, clock, _ := newFreshnessRegistry(t, d)
	ctx := asCaller(t, "caller")
	cfg := familyConfig("tools", "a", "b")

	mustGet(ctx, t, r, cfg)
	stream := d.nextStream(t)
	stream.h.Acknowledged(component.ListChangedFamilies{Tools: true})
	clock.Advance(2 * time.Minute)
	mustGet(ctx, t, r, cfg)

	// a's stream drops, which leaves a fresh for the floor, and a changes unheard before it is back.
	clock.Advance(30 * time.Second)
	stream.end <- errors.New("dropped")
	stream = d.nextStream(t)
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one", "three")
	stream.h.Acknowledged(component.ListChangedFamilies{Tools: true})

	// b has expired and a hasn't: the denied caller's recompile reuses a, and ends needing authorization.
	clock.Advance(45 * time.Second)
	discoveries := d.count("a")
	if _, _, err := r.Get(asCaller(t, "denied"), cfg); len(component.AuthorizationErrors(err)) == 0 {
		t.Fatalf("denied Get() error = %v, want an authorization error", err)
	}
	if got := d.count("a"); got != discoveries {
		t.Fatalf("discoveries of a = %d, want %d: the denied recompile reuses a", got, discoveries)
	}

	compiled, _ := mustGet(ctx, t, r, cfg)
	if names := toolNames(compiled.Tools()); !slices.Contains(names, "a__three") {
		t.Fatalf("tools = %v, want a discovered again rather than reused from the denied compile", names)
	}
}

// A second pass moves a compile's since forward, after which nothing would show that a component's stream was
// acknowledged after the component's features were read. Whether discovered by the first pass or reused, such a
// component is discovered again by the second pass.
func TestSecondPassRediscoversComponentsAcknowledgedSince(t *testing.T) {
	t.Run("discovered", func(t *testing.T) {
		d := newWatchingDiscoverer()
		d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one")
		d.set("b", 0, component.ListChangedFamilies{}, "two")
		d.set("c", 0, component.ListChangedFamilies{Tools: true}, "c-one")
		r, _, _ := newFreshnessRegistry(t, d)
		ctx := asCaller(t, "caller")

		// The caller watches a, not yet acknowledged, and c through other catalogs.
		mustGet(ctx, t, r, familyConfig("tools", "a"))
		streamA := d.nextStream(t)
		mustGet(ctx, t, r, familyConfig("tools", "c"))
		streamC := d.nextStream(t)
		streamC.h.Acknowledged(component.ListChangedFamilies{Tools: true})

		release := d.hold("b")
		t.Cleanup(release)
		compiling := getAsync(ctx, r, familyConfig("tools", "a", "b", "c"))
		waitUntil(t, func() bool { return d.count("a") == 2 && d.count("b") == 1 && d.count("c") == 2 })
		// a changes before its stream is established, unheard; c's change forces the second pass.
		d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one", "three")
		streamA.h.Acknowledged(component.ListChangedFamilies{Tools: true})
		d.set("c", 0, component.ListChangedFamilies{Tools: true}, "c-one", "c-two")
		streamC.h.Changed(component.FeatureTools)
		release()

		got := <-compiling
		if got.err != nil {
			t.Fatalf("Get() error = %v", got.err)
		}
		if names := toolNames(got.catalog.Tools()); !slices.Contains(names, "a__three") {
			t.Fatalf("tools = %v, want a discovered again", names)
		}
	})

	t.Run("reused", func(t *testing.T) {
		d := newWatchingDiscoverer()
		d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one")
		d.set("b", 0, component.ListChangedFamilies{}, "two")
		d.set("c", 0, component.ListChangedFamilies{Tools: true}, "c-one")
		r, clock, _ := newFreshnessRegistry(t, d)
		cfg := familyConfig("tools", "a", "b", "c")

		mustGet(t.Context(), t, r, cfg)
		streams := d.nextStreams(t, 2)
		for _, stream := range streams {
			stream.h.Acknowledged(component.ListChangedFamilies{Tools: true})
		}
		clock.Advance(2 * time.Minute)
		mustGet(t.Context(), t, r, cfg)

		// b has expired and a and c, watched, haven't, so the recompile reuses them. a's stream drops, a changes
		// unheard, and the stream is back before c's change forces the second pass.
		release := d.hold("b")
		t.Cleanup(release)
		clock.Advance(2 * time.Minute)
		recompiled := getAsync(t.Context(), r, cfg)
		waitUntil(t, func() bool { return d.count("b") == 3 })
		streams["a"].end <- errors.New("dropped")
		d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one", "three")
		d.nextStream(t).h.Acknowledged(component.ListChangedFamilies{Tools: true})
		d.set("c", 0, component.ListChangedFamilies{Tools: true}, "c-one", "c-two")
		streams["c"].h.Changed(component.FeatureTools)
		release()

		got := <-recompiled
		if got.err != nil {
			t.Fatalf("Get() error = %v", got.err)
		}
		if names := toolNames(got.catalog.Tools()); !slices.Contains(names, "a__three") {
			t.Fatalf("tools = %v, want a discovered again", names)
		}
	})
}

// An explicit Refresh replaces the cached catalog with what it discovered. A change on a component's watcher while
// it discovers has no catalog of the refresh's to invalidate, and must still reach the catalog's listeners.
func TestChangeDuringARefreshIsNotLost(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one")
	d.set("b", 0, component.ListChangedFamilies{}, "two")
	r, _, recorder := newFreshnessRegistry(t, d)
	ctx := asCaller(t, "caller")
	cfg := familyConfig("tools", "a", "b")

	// The caller watches a through another catalog.
	mustGet(ctx, t, r, familyConfig("tools", "a"))
	stream := d.nextStream(t)
	stream.h.Acknowledged(component.ListChangedFamilies{Tools: true})

	release := d.hold("b")
	t.Cleanup(release)
	refreshed := make(chan error, 1)
	go func() {
		_, _, err := r.Refresh(ctx, cfg)
		refreshed <- err
	}()
	waitUntil(t, func() bool { return d.count("a") == 2 && d.count("b") == 1 })
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one", "three")
	stream.h.Changed(component.FeatureTools)
	release()
	if err := <-refreshed; err != nil {
		t.Fatalf("Refresh() error = %v", err)
	}

	fingerprint, err := Fingerprint(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(recorder.changes(), func(c changeCall) bool {
		return slices.Equal(c.fingerprints, []string{fingerprint}) && c.notified
	}) {
		t.Fatalf("OnChanged = %+v, want the refreshed catalog's listeners told", recorder.changes())
	}
	compiled, _ := mustGet(ctx, t, r, cfg)
	if names := toolNames(compiled.Tools()); !slices.Contains(names, "a__three") {
		t.Fatalf("tools = %v, want a's tool added during the refresh", names)
	}
}

// A component that changes again while the compile discovers it a second time is installed expired, and its
// change is reported, so the next request discovers it again.
func TestChangeDuringTheSecondDiscoveryExpiresTheComponent(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one")
	d.set("b", 0, component.ListChangedFamilies{}, "two")
	r, clock, recorder := newFreshnessRegistry(t, d)
	cfg := familyConfig("tools", "a", "b")

	mustGet(t.Context(), t, r, cfg)
	stream := d.nextStream(t)
	stream.h.Acknowledged(component.ListChangedFamilies{Tools: true})
	clock.Advance(2 * time.Minute)
	_, fingerprint := mustGet(t.Context(), t, r, cfg)

	stream.h.Changed(component.FeatureTools)
	releaseB := d.hold("b")
	t.Cleanup(releaseB)
	recompiled := getAsync(t.Context(), r, cfg)
	waitUntil(t, func() bool { return d.count("a") == 3 && d.count("b") == 3 })
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one", "three")
	stream.h.Changed(component.FeatureTools)
	releaseA := d.hold("a")
	t.Cleanup(releaseA)
	releaseB()
	waitUntil(t, func() bool { return d.count("a") == 4 })
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one", "four")
	stream.h.Changed(component.FeatureTools)
	releaseA()
	if got := <-recompiled; got.err != nil {
		t.Fatalf("Get() error = %v", got.err)
	}

	if got := recorder.changes(); len(got) != 2 || !slices.Equal(got[1].fingerprints, []string{fingerprint}) || got[1].family != component.FeatureTools {
		t.Fatalf("OnChanged = %+v, want the invalidation and then the change during the second discovery", got)
	}
	compiled, _ := mustGet(t.Context(), t, r, cfg)
	if got := d.count("a"); got != 5 {
		t.Fatalf("discoveries of a = %d, want 5: the next request must discover it again", got)
	}
	if names := toolNames(compiled.Tools()); !slices.Contains(names, "a__four") {
		t.Fatalf("tools = %v, want a's latest tool", names)
	}
}

// A reused component's watcher may have been forgotten, and replaced for the same caller by another catalog. A
// change the replacement reports during the recompile must still be seen.
func TestChangeOnAReplacementWatcherDuringARecompileIsSeen(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{Tools: true, Prompts: true}, "one")
	d.set("b", 0, component.ListChangedFamilies{}, "two")
	r, clock, _ := newFreshnessRegistry(t, d)
	ctx := asCaller(t, "caller")
	tools, prompts := familyConfig("tools", "a", "b"), familyConfig("prompts", "a")

	mustGet(ctx, t, r, tools)
	first := d.nextStream(t)
	first.h.Acknowledged(component.ListChangedFamilies{Tools: true, Prompts: true})
	clock.Advance(2 * time.Minute)
	mustGet(ctx, t, r, tools)

	// The watch is refused, so a stays fresh only for the floor from now, b a little less.
	clock.Advance(30 * time.Second)
	first.end <- &component.AuthorizationError{Component: "a", StatusCode: http.StatusUnauthorized}
	waitUntil(t, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.watchers) == 0
	})
	// The caller's prompts catalog starts a replacement watcher.
	mustGet(ctx, t, r, prompts)
	replacement := d.nextStream(t)
	replacement.h.Acknowledged(component.ListChangedFamilies{Tools: true, Prompts: true})

	// b has expired and a hasn't, so the recompile reuses a with its forgotten watcher.
	clock.Advance(40 * time.Second)
	release := d.hold("b")
	t.Cleanup(release)
	recompiled := getAsync(ctx, r, tools)
	waitUntil(t, func() bool { return d.count("b") == 3 })
	d.set("a", 0, component.ListChangedFamilies{Tools: true, Prompts: true}, "one", "three")
	replacement.h.Changed(component.FeatureTools)
	release()

	got := <-recompiled
	if got.err != nil {
		t.Fatalf("Get() error = %v", got.err)
	}
	if names := toolNames(got.catalog.Tools()); !slices.Contains(names, "a__three") {
		t.Fatalf("tools = %v, want a's tool added during the recompile", names)
	}
}

// A search catalog whose refresh failed, as one compiled without the request's credentials does, must recover by
// expiring: the first request after its components expire compiles it with its own credentials.
func TestFailedSearchRefreshRecoversOnExpiry(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{}, "one")
	d.needsCaller["a"] = true
	r, clock, _ := newFreshnessRegistry(t, d)
	ctx := asCaller(t, "caller")
	cfg := familyConfig("tools", "a")
	cfg.ToolSearch = true

	_, fingerprint := mustGet(ctx, t, r, cfg)
	refreshed := make(chan bool, 1)
	r.RequestRefresh(fingerprint, func(ok bool) { refreshed <- ok })
	select {
	case ok := <-refreshed:
		if ok {
			t.Fatal("a refresh without the caller's credentials succeeded")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the refresh's callback never ran")
	}

	clock.Advance(2 * time.Minute)
	if _, _, err := r.Get(ctx, cfg); err != nil {
		t.Fatalf("Get() after expiry error = %v, want a catalog compiled with the request's credentials", err)
	}
}

// An expiry while a notification refresh waits out its debounce leaves the entry for the refresh, which then runs.
func TestExpiryWaitsForAPendingRefresh(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", time.Hour, component.ListChangedFamilies{}, "one")
	d.set("b", 0, component.ListChangedFamilies{}, "two")
	r, clock, _ := newFreshnessRegistry(t, d)
	r.mu.Lock()
	r.debounce = time.Hour
	r.mu.Unlock()
	cfg := familyConfig("tools", "a", "b")

	_, fingerprint := mustGet(t.Context(), t, r, cfg)
	d.set("a", time.Hour, component.ListChangedFamilies{}, "one", "new")
	refreshed := make(chan bool, 1)
	r.RequestRefresh(fingerprint, func(ok bool) { refreshed <- ok })

	clock.Advance(2 * time.Minute)
	mustGet(t.Context(), t, r, cfg)
	if got := d.count("b"); got != 1 {
		t.Fatalf("discoveries of b = %d, want 1: the entry must wait for its refresh", got)
	}

	r.mu.Lock()
	r.entries[fingerprint].timer.Reset(0)
	r.mu.Unlock()
	select {
	case ok := <-refreshed:
		if !ok {
			t.Fatal("the refresh failed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the refresh's callback never ran")
	}
	compiled, _ := mustGet(t.Context(), t, r, cfg)
	if names := toolNames(compiled.Tools()); !slices.Contains(names, "a__new") {
		t.Fatalf("tools = %v, want a's refreshed tools", names)
	}
}

// A refresh discovers every component again, so an expired one is fresh after it.
func TestRefreshFreshensItsComponents(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", time.Hour, component.ListChangedFamilies{}, "one")
	d.set("b", 0, component.ListChangedFamilies{}, "two")
	r, clock, _ := newFreshnessRegistry(t, d)
	cfg := familyConfig("tools", "a", "b")

	_, fingerprint := mustGet(t.Context(), t, r, cfg)
	clock.Advance(2 * time.Minute)
	refreshed := make(chan bool, 1)
	r.RequestRefresh(fingerprint, func(ok bool) { refreshed <- ok })
	select {
	case ok := <-refreshed:
		if !ok {
			t.Fatal("the refresh failed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the refresh's callback never ran")
	}

	mustGet(t.Context(), t, r, cfg)
	if got := [2]int{d.count("a"), d.count("b")}; got != [2]int{2, 2} {
		t.Fatalf("discoveries (a, b) = %v, want [2 2]: the refresh's discoveries are fresh", got)
	}
}

// An entry whose notification refresh is pending or running must not be replaced by an expiry: the replacement
// would reuse the changed component's features from before the change, and drop the refresh with its callbacks.
func TestExpiryWaitsForARunningRefresh(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", time.Hour, component.ListChangedFamilies{}, "one")
	d.set("b", 0, component.ListChangedFamilies{}, "two")
	r, clock, _ := newFreshnessRegistry(t, d)
	cfg := familyConfig("tools", "a", "b")

	_, fingerprint := mustGet(t.Context(), t, r, cfg)
	d.set("a", time.Hour, component.ListChangedFamilies{}, "one", "new")
	release := d.hold("a")
	t.Cleanup(release)
	refreshed := make(chan bool, 1)
	r.RequestRefresh(fingerprint, func(ok bool) { refreshed <- ok })
	waitUntil(t, func() bool { return d.count("a") == 2 })

	// b expires while the refresh runs.
	clock.Advance(2 * time.Minute)
	mustGet(t.Context(), t, r, cfg)
	release()
	select {
	case ok := <-refreshed:
		if !ok {
			t.Fatal("the refresh failed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the refresh's callback never ran")
	}

	compiled, _ := mustGet(t.Context(), t, r, cfg)
	if names := toolNames(compiled.Tools()); !slices.Contains(names, "a__new") {
		t.Fatalf("tools = %v, want a's refreshed tools", names)
	}
}

// A request waiting for a search refresh must never get a catalog that isn't compiled yet when the refreshing entry
// is dropped and another request has already replaced it, as after a watcher change or InvalidateComponent.
func TestSearchRefreshWaiterWaitsForTheReplacementEntry(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{}, "one")
	r, _, _ := newFreshnessRegistry(t, d)
	cfg := familyConfig("tools", "a")
	cfg.ToolSearch = true

	_, fingerprint := mustGet(t.Context(), t, r, cfg)
	release := d.hold("a")
	t.Cleanup(release)
	r.RequestRefresh(fingerprint, nil)
	waitUntil(t, func() bool { return d.count("a") == 2 })

	type result struct {
		catalog *Catalog
		err     error
	}
	waiter := make(chan result, 1)
	go func() {
		compiled, _, err := r.Get(t.Context(), cfg)
		waiter <- result{catalog: compiled, err: err}
	}()
	// Let it start waiting for the refresh.
	time.Sleep(50 * time.Millisecond)

	// Drop the refreshing entry and replace it in one hold, so the waiter wakes to an entry still compiling.
	r.mu.Lock()
	old := r.entries[fingerprint]
	r.dropEntryLocked(old)
	replacement := r.newEntryLocked(fingerprint, cfg)
	r.entries[fingerprint] = replacement
	r.mu.Unlock()
	select {
	case got := <-waiter:
		t.Fatalf("Get() returned (%v, %v) before the replacement compiled", got.catalog, got.err)
	case <-time.After(100 * time.Millisecond):
	}

	r.mu.Lock()
	replacement.catalog = old.catalog
	close(replacement.ready)
	r.mu.Unlock()
	if got := <-waiter; got.catalog != old.catalog || got.err != nil {
		t.Fatalf("Get() = (%p, %v), want the replacement's catalog", got.catalog, got.err)
	}
}

// A watch's change drops a catalog, with no replacement, while a request waits for its search refresh. Nothing
// failed, so the request compiles the catalog again instead of failing with ErrCatalogUnavailable.
func TestSearchRefreshWaiterRecompilesADroppedCatalog(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one")
	r, _, _ := newFreshnessRegistry(t, d)
	cfg := familyConfig("tools", "a")
	cfg.ToolSearch = true

	_, fingerprint := mustGet(t.Context(), t, r, cfg)
	stream := d.nextStream(t)
	stream.h.Acknowledged(component.ListChangedFamilies{Tools: true})
	release := d.hold("a")
	t.Cleanup(release)
	r.RequestRefresh(fingerprint, nil)
	waitUntil(t, func() bool { return d.count("a") == 2 })

	type result struct {
		catalog *Catalog
		err     error
	}
	waiter := make(chan result, 1)
	go func() {
		compiled, _, err := r.Get(t.Context(), cfg)
		waiter <- result{catalog: compiled, err: err}
	}()
	// Let it start waiting for the refresh.
	time.Sleep(50 * time.Millisecond)

	stream.h.Changed(component.FeatureTools)
	select {
	case got := <-waiter:
		t.Fatalf("Get() = (%v, %v) after the drop, want it to compile the catalog again", got.catalog, got.err)
	case <-time.After(100 * time.Millisecond):
	}
	// The waiter compiles again, and that discovery waits for the hold too.
	waitUntil(t, func() bool { return d.count("a") == 3 })
	release()
	if got := <-waiter; got.err != nil || got.catalog == nil {
		t.Fatalf("Get() = (%v, %v), want the recompiled catalog", got.catalog, got.err)
	}
}

func TestRemovedCatalogsReleaseTheirWatcher(t *testing.T) {
	tests := []struct {
		name   string
		remove func(*Registry, *fakeClock)
	}{
		{
			name: "eviction",
			remove: func(r *Registry, clock *fakeClock) {
				clock.Advance(idleCatalogTTL)
				r.evictIdle()
			},
		},
		{
			name: "component invalidation",
			remove: func(r *Registry, _ *fakeClock) {
				r.InvalidateComponent("a")
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := newWatchingDiscoverer()
			d.set("a", 2*time.Hour, component.ListChangedFamilies{Tools: true}, "one")
			r, clock, _ := newFreshnessRegistry(t, d)

			mustGet(t.Context(), t, r, familyConfig("tools", "a"))
			stream := d.nextStream(t)
			tt.remove(r, clock)
			r.evictIdle()
			if stream.ctx.Err() != nil {
				t.Fatal("a watcher was closed with no grace for a recompile to reuse it")
			}

			clock.Advance(sweepInterval)
			r.evictIdle()
			select {
			case <-stream.ctx.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("an unreferenced watcher stayed open")
			}
		})
	}
}

func TestCloseStopsWatchers(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 0, component.ListChangedFamilies{Tools: true}, "one")
	r, _, _ := newFreshnessRegistry(t, d)

	mustGet(t.Context(), t, r, familyConfig("tools", "a"))
	stream := d.nextStream(t)
	r.Close()
	if stream.ctx.Err() == nil {
		t.Fatal("Close returned with a watcher still open")
	}
}

// Track records only catalogs that are still cached, and OnRemoved runs under the same lock, so whatever Track
// recorded about a catalog is always undone when it leaves the cache, however the two race.
func TestTrackedCatalogsAreForgottenWithTheCache(t *testing.T) {
	d := newWatchingDiscoverer()
	d.set("a", 2*time.Hour, component.ListChangedFamilies{}, "one")
	tracked := make(map[string]bool)
	var r *Registry
	r = NewRegistryWithHooks(d, Hooks{OnRemoved: func(fingerprint string) {
		if r.mu.TryLock() {
			r.mu.Unlock()
			t.Error("OnRemoved ran without the registry's lock")
		}
		delete(tracked, fingerprint)
	}})
	clock := &fakeClock{now: time.Now()}
	r.mu.Lock()
	r.now = clock.Now
	r.mu.Unlock()
	t.Cleanup(r.Close)

	_, fingerprint := mustGet(t.Context(), t, r, familyConfig("tools", "a"))
	r.Track("not-cached", func() { tracked["not-cached"] = true })
	r.Track(fingerprint, func() { tracked[fingerprint] = true })
	if !tracked[fingerprint] || tracked["not-cached"] {
		t.Fatalf("tracked = %v, want only the cached catalog", tracked)
	}

	clock.Advance(idleCatalogTTL)
	r.evictIdle()
	// A request that got the catalog before it was evicted tracks it only now.
	r.Track(fingerprint, func() { tracked[fingerprint] = true })
	if len(tracked) != 0 {
		t.Errorf("tracked = %v after the catalog left the cache, want nothing", tracked)
	}
}
