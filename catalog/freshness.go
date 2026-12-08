package catalog

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/obot-platform/mmmcp/component"
	"github.com/obot-platform/mmmcp/config"
)

const (
	// idleCatalogTTL is how long a catalog nobody uses stays cached. Active callers never reach it; catalogs that a
	// configuration or credential change orphaned leave within it.
	idleCatalogTTL = 30 * time.Minute
	// sweepInterval is how often idle catalogs and unreferenced watchers are removed. A watcher nobody references
	// lives at least this long, so a catalog recompiled right after its invalidation reuses its stream.
	sweepInterval = time.Minute

	// freshnessFloor is the shortest freshness of any component, watched or not, and how long one nothing watches
	// stays fresh when it gives no ttlMs: a component sending go-sdk's default ttlMs of 0, or a tiny one, is
	// rediscovered at most this often per caller and family.
	freshnessFloor = time.Minute
	// freshnessCeiling bounds every component's freshness, watched or not: the backstop for notifications a
	// watcher missed and for very large ttlMs.
	freshnessCeiling = time.Hour

	// watchBackoffMax bounds the wait before reopening a dropped watch stream.
	watchBackoffMax = 5 * time.Minute
	// watchStableAfter is how long a stream must have lived for its drop to restart the backoff.
	watchStableAfter = time.Minute
)

// Hooks connect a Registry to its owner.
type Hooks struct {
	// CallerKey returns the identity component connections opened for ctx's request authenticate as. A caller's
	// catalogs share one watcher per component; without a caller key, each configuration has its own.
	CallerKey func(context.Context) (string, bool)
	// OnChanged is called when a component's family changed for the catalogs with these fingerprints. It is called
	// in two cases. When a watcher invalidates catalogs, it runs before OnRemoved reports the ones that left the
	// cache. When a component changed while a catalog compiled, the catalog is installed with that component
	// expired, so the next request rediscovers it. OnChanged is then called for it, and no OnRemoved follows. A
	// compile for waiters first discovers the component again, and does this only if it changed again during that
	// discovery. OnChanged runs with the registry's lock held and must not call the registry. The function it
	// returns, if any, runs once the lock is released.
	OnChanged func(fingerprints []string, family component.FeatureFamily) func()
	// OnRemoved is called after the catalog with this fingerprint left the cache, with the registry's lock held: it
	// must not call the registry.
	OnRemoved func(fingerprint string)
}

// componentState is what an installed catalog keeps about one of its components.
type componentState struct {
	// key is the component's serverKey.
	key        string
	features   *component.Features
	freshUntil time.Time
	// watcher is nil when nothing watches the component for its entry's family.
	watcher *watcher
}

// watchKey identifies a watcher: one per caller and component.
type watchKey struct {
	caller    string
	component string
}

// watcher keeps one list-changed notification stream to a component open for one caller, shared by every cached
// catalog of that caller with the component. Its fields other than key, server, families, ctx and cancel are
// guarded by the registry's mutex.
type watcher struct {
	key      watchKey
	server   config.Server
	families component.ListChangedFamilies
	ctx      context.Context
	cancel   context.CancelFunc

	refs map[*registryEntry]struct{}
	// orphanedAt is when refs last became empty, and zero while it isn't.
	orphanedAt time.Time
	// connected is set while a stream is established, and acked is what its component agreed to notify.
	connected bool
	acked     component.ListChangedFamilies
	// ackedAt is the registry's seq when the latest stream was acknowledged.
	ackedAt uint64
	// changedAt is the registry's seq when each family last changed, including changes no catalog was there to
	// hear: a compile compares it with the seq it started at.
	changedAt map[component.FeatureFamily]uint64
}

// freshFor returns how long a component's discovery for family stays fresh: its ttlMs clamped between the floor and
// the ceiling, or the ceiling while watched without a ttlMs. Watching never shortens freshness.
func freshFor(ttl time.Duration, family string, watched bool) time.Duration {
	switch {
	case !listsFeatures(family), watched && ttl <= 0:
		return freshnessCeiling
	default:
		return min(max(ttl, freshnessFloor), freshnessCeiling)
	}
}

// listsFeatures reports whether a discovery method lists any family: initialize lists none.
func listsFeatures(family string) bool {
	switch family {
	case "", string(component.FeatureTools), string(component.FeaturePrompts), string(component.FeatureResources):
		return true
	default:
		return false
	}
}

// neededFamilies returns the families whose changes an entry for discovery method family must hear of to stay
// current: its own family, or for a catalog of every family, those the component listed anything for.
func neededFamilies(family string, features *component.Features) component.ListChangedFamilies {
	switch family {
	case string(component.FeatureTools):
		return component.ListChangedFamilies{Tools: true}
	case string(component.FeaturePrompts):
		return component.ListChangedFamilies{Prompts: true}
	case string(component.FeatureResources):
		return component.ListChangedFamilies{Resources: true}
	case "":
		if features == nil {
			return component.ListChangedFamilies{}
		}
		return component.ListChangedFamilies{
			Tools:     len(features.Tools) > 0,
			Prompts:   len(features.Prompts) > 0,
			Resources: len(features.Resources)+len(features.ResourceTemplates) > 0,
		}
	default:
		return component.ListChangedFamilies{}
	}
}

// covers reports whether have contains every family in need.
func covers(have, need component.ListChangedFamilies) bool {
	return have.Intersect(need) == need
}

// familiesOf returns the families a discovery method lists.
func familiesOf(method string) []component.FeatureFamily {
	if method == "" {
		return []component.FeatureFamily{component.FeatureTools, component.FeaturePrompts, component.FeatureResources}
	}
	return []component.FeatureFamily{component.FeatureFamily(method)}
}

// changedSince returns the families of discovery method that w reported changed after seq since. w may be nil.
// The caller holds r.mu.
func (w *watcher) changedSince(method string, since uint64) []component.FeatureFamily {
	var changed []component.FeatureFamily
	for _, family := range familiesOf(method) {
		if w != nil && w.changedAt[family] > since {
			changed = append(changed, family)
		}
	}
	return changed
}

// watchedLocked reports whether cs, discovered by a discovery that started at seq since, is watched for its entry's
// family. It isn't when its stream was acknowledged after since: the discovery may predate a change made before
// the stream was established. The caller holds r.mu.
func (cs componentState) watchedLocked(family string, since uint64) bool {
	w := cs.watcher
	return w != nil && w.connected && w.ackedAt <= since && covers(w.acked, neededFamilies(family, cs.features)) &&
		len(w.changedSince(family, since)) == 0
}

// expiredLocked reports whether any component of a ready entry is past its freshness. The caller holds r.mu.
func (r *Registry) expiredLocked(entry *registryEntry) bool {
	now := r.now()
	for _, cs := range entry.components {
		if !now.Before(cs.freshUntil) {
			return true
		}
	}
	return false
}

// freshComponents returns the components of entry that are still fresh, by key.
func (entry *registryEntry) freshComponents(now time.Time) map[string]componentState {
	fresh := make(map[string]componentState, len(entry.components))
	for _, cs := range entry.components {
		if now.Before(cs.freshUntil) {
			fresh[cs.key] = cs
		}
	}
	return fresh
}

// changedLocked returns the families of entry's discovery method that changed since entry.since, as reported by the
// watcher a reused component was installed with, or by the caller's current watcher of server, which differs from it
// when that one was forgotten and replaced. ctx is the compile's, for its caller. The caller holds r.mu.
func (r *Registry) changedLocked(ctx context.Context, entry *registryEntry, server config.Server, reused *watcher) []component.FeatureFamily {
	wk, _ := r.watchKey(ctx, entry.fingerprint, server)
	changed := reused.changedSince(entry.family, entry.since)
	if current := r.watchers[wk]; current != reused {
		changed = append(changed, current.changedSince(entry.family, entry.since)...)
	}
	return changed
}

// installLocked records the components of entry's ready catalog, which compiled with fresh's still-fresh
// components and discovered the others, and watches those whose changes it must hear of. A component that changed
// since entry.since is installed expired, and OnChanged is called for it. The caller holds r.mu, and calls the
// function returned, if any, once it is released.
func (r *Registry) installLocked(ctx context.Context, entry *registryEntry, fresh map[string]componentState) (notify func()) {
	discovered := entry.catalog.discovered
	if r.closed || len(discovered) != len(entry.config.Servers) {
		return nil
	}
	var changed []component.FeatureFamily
	now := r.now()
	entry.components = make([]componentState, len(discovered))
	for i, server := range entry.config.Servers {
		cs := componentState{key: serverKey(server), features: discovered[i]}
		if need := neededFamilies(entry.family, cs.features); need.Any() && covers(cs.features.ListChanged, need) && r.watch != nil {
			cs.watcher = r.acquireWatcherLocked(ctx, entry, server, cs.features)
		}
		if previous, ok := fresh[cs.key]; ok {
			cs.freshUntil = previous.freshUntil
			// Its stream may have dropped while no entry referenced the watcher, so watcherLost clamped nothing.
			if !cs.watchedLocked(entry.family, entry.since) {
				cs.freshUntil = minTime(cs.freshUntil, now.Add(freshFor(cs.features.TTL, entry.family, false)))
			}
		} else {
			cs.freshUntil = now.Add(freshFor(cs.features.TTL, entry.family, cs.watchedLocked(entry.family, entry.since)))
		}
		// The features may predate the change, whether reused or discovered before it: expire them, so the next
		// request discovers them again.
		if families := r.changedLocked(ctx, entry, server, fresh[cs.key].watcher); len(families) > 0 {
			cs.freshUntil = now
			changed = append(changed, families...)
		}
		entry.components[i] = cs
	}
	if r.hooks.OnChanged == nil {
		return nil
	}
	var notifies []func()
	for _, family := range slices.Compact(slices.Sorted(slices.Values(changed))) {
		if notify := r.hooks.OnChanged([]string{entry.fingerprint}, family); notify != nil {
			notifies = append(notifies, notify)
		}
	}
	if len(notifies) == 0 {
		return nil
	}
	return func() {
		for _, notify := range notifies {
			notify()
		}
	}
}

// watchKey returns the key of ctx's caller's watcher of server in the configuration with fingerprint, and the
// server as that watcher connects to it.
func (r *Registry) watchKey(ctx context.Context, fingerprint string, server config.Server) (watchKey, config.Server) {
	// Neither changes the connection: requestCatalogConfig sets both per request.
	server.DiscoveryMethod, server.Prefix = "", ""
	key := watchKey{caller: "fp:" + fingerprint, component: serverKey(server)}
	if r.hooks.CallerKey != nil {
		if caller, ok := r.hooks.CallerKey(ctx); ok {
			key.caller = caller
		}
	}
	return key, server
}

// acquireWatcherLocked returns the caller's watcher of server, starting it if there is none, referenced by entry.
// The caller holds r.mu.
func (r *Registry) acquireWatcherLocked(ctx context.Context, entry *registryEntry, server config.Server, features *component.Features) *watcher {
	key, server := r.watchKey(ctx, entry.fingerprint, server)
	w := r.watchers[key]
	if w == nil {
		// The watcher keeps the request's values, including the headers that authenticate it, but not its
		// cancellation: it is cancelled when its last reference goes, or by Close.
		watchCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		stop := context.AfterFunc(r.ctx, cancel)
		w = &watcher{
			key:       key,
			server:    server,
			families:  features.ListChanged,
			ctx:       watchCtx,
			cancel:    func() { stop(); cancel() },
			refs:      make(map[*registryEntry]struct{}),
			changedAt: make(map[component.FeatureFamily]uint64),
		}
		r.watchers[key] = w
		r.watches.Add(1)
		go r.runWatcher(w, features.ProtocolVersion)
	}
	w.refs[entry] = struct{}{}
	w.orphanedAt = time.Time{}
	return w
}

// releaseLocked removes entry's watcher references. The caller holds r.mu.
func (r *Registry) releaseLocked(entry *registryEntry) {
	for _, cs := range entry.components {
		if cs.watcher == nil {
			continue
		}
		delete(cs.watcher.refs, entry)
		if len(cs.watcher.refs) == 0 && cs.watcher.orphanedAt.IsZero() {
			cs.watcher.orphanedAt = r.now()
		}
	}
}

// dropEntryLocked takes entry out of the cache and releases what it holds, and reports whether it was the cached
// entry for its fingerprint. The caller holds r.mu.
func (r *Registry) dropEntryLocked(entry *registryEntry) bool {
	cached := r.entries[entry.fingerprint] == entry
	if cached {
		delete(r.entries, entry.fingerprint)
	}
	entry.catalog.StopSearchIndex()
	if entry.timer != nil {
		entry.timer.Stop()
		entry.timer = nil
	}
	if entry.refreshDone != nil {
		close(entry.refreshDone)
		entry.refreshDone = nil
	}
	r.releaseLocked(entry)
	return cached
}

// notifyRemovedLocked reports catalogs that left the cache. The caller holds r.mu, so that a Track of the same
// fingerprint runs entirely before or after the removal.
func (r *Registry) notifyRemovedLocked(fingerprints []string) {
	if r.hooks.OnRemoved == nil {
		return
	}
	for _, fingerprint := range fingerprints {
		r.hooks.OnRemoved(fingerprint)
	}
}

// runWatcher keeps w's stream open, reopening it with backoff after each drop, until w is cancelled or its
// component cannot be watched.
func (r *Registry) runWatcher(w *watcher, protocolVersion string) {
	defer r.watches.Done()
	stream, err := r.watch.NewWatch(w.ctx, w.server, protocolVersion, w.families)
	if err != nil {
		r.watcherLost(w)
		if w.ctx.Err() == nil && !errors.Is(err, component.ErrWatchUnsupported) {
			r.forgetWatcher(w)
		}
		return
	}
	handler := component.WatchHandler{
		Acknowledged: func(acked component.ListChangedFamilies) { r.watcherAcknowledged(w, acked) },
		Changed:      func(family component.FeatureFamily) { r.watcherChanged(w, family) },
	}
	for attempt := 0; ; attempt++ {
		started := time.Now()
		err := stream(w.ctx, handler)
		if w.ctx.Err() != nil {
			return
		}
		r.watcherLost(w)
		// Either way its catalogs fall back to their components' TTLs, and an authorization failure surfaces on the
		// caller's next discovery, as it always has.
		if _, denied := errors.AsType[*component.AuthorizationError](err); denied {
			r.forgetWatcher(w)
			return
		}
		if errors.Is(err, component.ErrWatchUnsupported) {
			// Kept, unlike a refused watcher: support doesn't depend on credentials, so a new watch would fail
			// the same way on every rebuild. It is swept once its catalogs go.
			return
		}
		if time.Since(started) >= watchStableAfter {
			attempt = 0
		}
		select {
		case <-time.After(r.backoff(attempt)):
		case <-w.ctx.Done():
			return
		}
	}
}

// forgetWatcher removes w, which stopped in a way a later watch may not, so that the next catalog installed with
// its component starts a new watch with that request's credentials: one refused, such as for an expired
// credential, may be accepted later. Entries that still reference w treat it as unwatched.
func (r *Registry) forgetWatcher(w *watcher) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.watchers[w.key] == w {
		delete(r.watchers, w.key)
	}
	// Cancelled in the same lock hold that removes it, as the sweeper does, so anyone who sees it gone from
	// r.watchers also sees it cancelled. This also releases its registration on r.ctx, which the sweeper no longer
	// will.
	w.cancel()
}

// watchBackoff returns a full-jitter backoff for a reconnect attempt: random in [0, min(5m, 1s·2^attempt)).
func watchBackoff(attempt int) time.Duration {
	return rand.N(min(watchBackoffMax, time.Second<<min(attempt, 20)))
}

// watcherAcknowledged marks w connected. Changes made before its stream was established went unheard, so a
// component discovered or reused across the acknowledgement gets unwatched freshness; see watchedLocked.
func (r *Registry) watcherAcknowledged(w *watcher, acked component.ListChangedFamilies) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seq++
	w.connected, w.acked, w.ackedAt = true, acked, r.seq
}

// watcherChanged invalidates w's catalogs that list family, and only those: the caller's other catalogs, and
// other callers', are untouched.
func (r *Registry) watcherChanged(w *watcher, family component.FeatureFamily) {
	var fingerprints, removed []string
	r.mu.Lock()
	r.seq++
	w.changedAt[family] = r.seq
	// A compile in progress must not keep features from before the change.
	r.invalidations++
	for entry := range w.refs {
		if entry.family != "" && entry.family != string(family) {
			continue
		}
		fingerprints = append(fingerprints, entry.fingerprint)
		if r.dropEntryLocked(entry) {
			removed = append(removed, entry.fingerprint)
		}
		delete(r.kept, entry.fingerprint)
	}
	var notify func()
	if len(fingerprints) > 0 && r.hooks.OnChanged != nil {
		notify = r.hooks.OnChanged(fingerprints, family)
	}
	r.notifyRemovedLocked(removed)
	r.mu.Unlock()

	if notify != nil {
		notify()
	}
}

// watcherLost marks w disconnected, so the components it watched are fresh only as long as unwatched ones.
func (r *Registry) watcherLost(w *watcher) {
	r.mu.Lock()
	defer r.mu.Unlock()
	w.connected = false
	now := r.now()
	for entry := range w.refs {
		for i := range entry.components {
			cs := &entry.components[i]
			if cs.watcher == w {
				cs.freshUntil = minTime(cs.freshUntil, now.Add(freshFor(cs.features.TTL, entry.family, false)))
			}
		}
	}
}

func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

// sweep removes idle catalogs and unreferenced watchers until the registry closes.
func (r *Registry) sweep() {
	ticker := time.NewTicker(sweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
			r.evictIdle()
		}
	}
}

// evictIdle removes ready catalogs nobody used for the idle TTL and expired failures, kept discoveries as old
// whose catalog is gone, and watchers nobody has referenced for a sweep interval.
func (r *Registry) evictIdle() {
	var removed []string
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	now := r.now()
	for fingerprint, entry := range r.entries {
		select {
		case <-entry.ready:
		default:
			continue
		}
		if now.Sub(entry.lastUsed) < r.idleTTL && !r.failureExpired(entry) {
			continue
		}
		r.dropEntryLocked(entry)
		delete(r.kept, fingerprint)
		removed = append(removed, fingerprint)
	}
	for fingerprint, kept := range r.kept {
		if r.entries[fingerprint] == nil && now.Sub(kept.keptAt) >= r.idleTTL {
			delete(r.kept, fingerprint)
		}
	}
	for key, w := range r.watchers {
		if len(w.refs) == 0 && !w.orphanedAt.IsZero() && now.Sub(w.orphanedAt) >= sweepInterval {
			w.cancel()
			delete(r.watchers, key)
		}
	}
	r.notifyRemovedLocked(removed)
	r.mu.Unlock()
}
