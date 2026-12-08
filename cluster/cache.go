package cluster

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultInstanceCacheTTL is how long a cached instance list is served before the
// next lookup refreshes it. A few hundred milliseconds is short enough that a
// worker joining or leaving is picked up almost immediately, and long enough that
// routing stops costing one registry round trip per record.
const DefaultInstanceCacheTTL = 250 * time.Millisecond

// cacheResult is one published answer for a service. It is never mutated after it
// has been stored, which is what lets the read path hand it out without taking the
// mutex.
type cacheResult struct {
	instances []ServiceInstance
	fetchedAt time.Time
	err       error
}

// clone returns a copy the caller owns. Instances is on the per-record routing
// path, so the cached list must not be reachable through the value handed out:
// a caller that rewrites an element (or an instance's Labels) would otherwise
// poison every later caller for a whole TTL.
func (r *cacheResult) clone() ([]ServiceInstance, error) {
	if r == nil {
		return nil, nil
	}
	return cloneInstances(r.instances), r.err
}

type cacheEntry struct {
	// result is the last published answer for this service. Readers load it
	// without the mutex; writers replace it under the mutex.
	result atomic.Pointer[cacheResult]
	// inflight is closed when the refresh that owns this entry finishes, so
	// concurrent lookups wait for one round trip instead of each issuing their own.
	inflight chan struct{}
	// invalidated records that a registration event landed while a refresh was in
	// flight. The refresh must then leave its answer expired instead of stamping it
	// fresh, or the event is lost inside the refresh window.
	invalidated bool
}

// CachingCoordinator serves Instances from a short-lived cache. Distributed
// routing calls Instances once per record, so an uncached coordinator turns every
// record into an etcd quorum read, a MySQL SELECT, or 1+N redis round trips: the
// pipeline tops out at a few thousand records a second and the registry takes the
// load of the whole data path. Writes pass straight through — only reads are
// cached, and only for TTL.
type CachingCoordinator struct {
	inner Coordinator
	ttl   time.Duration
	now   func() time.Time

	// mu guards entries and the fields of the entries inside it. It is taken on
	// the miss path only: a cache hit is served from snapshot and the entry's
	// atomic result.
	mu      sync.Mutex
	entries map[string]*cacheEntry
	// snapshot is the lock-free read view of entries. The map it points at is
	// replaced, never mutated in place, so a reader may hold an old one safely.
	snapshot atomic.Pointer[map[string]*cacheEntry]
}

// NewCachingCoordinator wraps a coordinator so repeated Instances calls for the
// same service collapse into one lookup per ttl. A ttl of zero or less uses
// DefaultInstanceCacheTTL.
func NewCachingCoordinator(inner Coordinator, ttl time.Duration) *CachingCoordinator {
	if ttl <= 0 {
		ttl = DefaultInstanceCacheTTL
	}
	entries := make(map[string]*cacheEntry)
	c := &CachingCoordinator{inner: inner, ttl: ttl, now: time.Now, entries: entries}
	c.snapshot.Store(&entries)
	return c
}

func (c *CachingCoordinator) Register(ctx context.Context, instance ServiceInstance) error {
	if err := c.inner.Register(ctx, instance); err != nil {
		return err
	}
	// A registration this process just made should be visible to it immediately;
	// serving a cached list that predates it would route the instance's own keys
	// somewhere else for up to a TTL.
	c.invalidate(instance.Service)
	return nil
}

func (c *CachingCoordinator) Heartbeat(ctx context.Context, id string) error {
	return c.inner.Heartbeat(ctx, id)
}

// HeartbeatInstance forwards the fast renewal path when the wrapped coordinator
// has one, so wrapping a backend in the cache does not quietly downgrade its
// heartbeats to the O(cluster size) scan.
func (c *CachingCoordinator) HeartbeatInstance(ctx context.Context, instance ServiceInstance) error {
	if fast, ok := c.inner.(InstanceHeartbeater); ok {
		return fast.HeartbeatInstance(ctx, instance)
	}
	return c.inner.Heartbeat(ctx, instance.ID)
}

// UnregisterInstance forwards the fast removal path when the wrapped coordinator
// has one, and invalidates only the service the instance belonged to.
func (c *CachingCoordinator) UnregisterInstance(ctx context.Context, instance ServiceInstance) error {
	fast, ok := c.inner.(InstanceUnregistrar)
	if !ok {
		return c.Unregister(ctx, instance.ID)
	}
	if err := fast.UnregisterInstance(ctx, instance); err != nil {
		return err
	}
	c.invalidate(instance.Service)
	return nil
}

// RegistrationTTL forwards the wrapped backend's registration lifetime so
// Registration still derives its heartbeat interval from the real TTL.
func (c *CachingCoordinator) RegistrationTTL() time.Duration {
	if reporter, ok := c.inner.(ttlReporter); ok {
		return reporter.RegistrationTTL()
	}
	return 0
}

func (c *CachingCoordinator) Unregister(ctx context.Context, id string) error {
	if err := c.inner.Unregister(ctx, id); err != nil {
		return err
	}
	// Which service the id belonged to is not in the signature, so drop everything
	// rather than keep serving an instance that is gone.
	c.Invalidate()
	return nil
}

func (c *CachingCoordinator) Instances(ctx context.Context, service string) ([]ServiceInstance, error) {
	for {
		// The hit path stays off the mutex: Route calls this once per record, so a
		// process-wide lock here is a process-wide lock on the data path.
		if entry := c.lookup(service); entry != nil {
			if result := entry.result.Load(); result != nil && c.now().Sub(result.fetchedAt) < c.ttl {
				return result.clone()
			}
		}
		entry, wait, own := c.claim(service)
		if wait != nil {
			// Someone else is already fetching this service. Wait for their result
			// instead of piling another request onto the registry.
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if !own {
			// claim only returns !own for an entry whose result is still fresh, and
			// entries are never deleted while they are, so the result is there.
			result := entry.result.Load()
			if result == nil {
				continue
			}
			return result.clone()
		}
		return c.refresh(ctx, service, entry)
	}
}

// lookup reads the entry for service without taking the mutex.
func (c *CachingCoordinator) lookup(service string) *cacheEntry {
	if entries := c.snapshot.Load(); entries != nil {
		return (*entries)[service]
	}
	return nil
}

// claim returns a fresh entry to serve, a channel to wait on while another caller
// refreshes, or the entry this caller now owns the refresh for.
func (c *CachingCoordinator) claim(service string) (entry *cacheEntry, wait chan struct{}, own bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	existing, ok := c.entries[service]
	if ok {
		if existing.inflight != nil {
			return nil, existing.inflight, false
		}
		if result := existing.result.Load(); result != nil && c.now().Sub(result.fetchedAt) < c.ttl {
			return existing, nil, false
		}
	}
	fresh := &cacheEntry{inflight: make(chan struct{})}
	if ok {
		// Keep the previous result: if the refresh fails, stale routing beats no
		// routing at all.
		fresh.result.Store(existing.result.Load())
	}
	c.entries = c.withEntry(service, fresh)
	return fresh, nil, true
}

// withEntry publishes a copy of the entry map with service set to entry (nil
// removes it) and returns it. The published map is never mutated again, so the
// lock-free readers holding the previous one are safe.
func (c *CachingCoordinator) withEntry(service string, entry *cacheEntry) map[string]*cacheEntry {
	next := make(map[string]*cacheEntry, len(c.entries)+1)
	for key, value := range c.entries {
		if key != service {
			next[key] = value
		}
	}
	if entry != nil {
		next[service] = entry
	}
	c.snapshot.Store(&next)
	return next
}

func (c *CachingCoordinator) refresh(ctx context.Context, service string, entry *cacheEntry) ([]ServiceInstance, error) {
	fetched, err := c.inner.Instances(ctx, service)
	now := c.now()

	c.mu.Lock()
	previous := entry.result.Load()
	// An invalidation that landed while this lookup was in flight has to outlive it,
	// so the answer is stored expired and the next caller refreshes again.
	stamp := now
	if entry.invalidated {
		stamp = time.Time{}
	}
	instances := fetched
	switch {
	case err == nil:
		// Store a copy of what the backend handed over: a backend that reuses its
		// slice would otherwise let its own later writes reach into the cache.
		instances = cloneInstances(fetched)
		entry.result.Store(&cacheResult{instances: instances, fetchedAt: stamp})
	case ctx.Err() != nil:
		// The caller's own context was cancelled or timed out, which says nothing
		// about the registry. Cache nothing: answer this caller alone and leave the
		// entry expired, so the next caller — and the callers that waited behind
		// this refresh — retry instead of inheriting someone else's cancellation.
		err = ctx.Err()
		instances = nil
	default:
		if previous != nil && previous.instances != nil {
			// Serve the last known good list and let the next call retry, so one blip in
			// the registry does not stop routing cluster-wide.
			entry.result.Store(&cacheResult{instances: previous.instances, fetchedAt: stamp})
			instances, err = previous.instances, nil
		} else {
			// Nothing to fall back on. Remember the failure for one TTL: the callers
			// waiting behind this refresh get an answer instead of each issuing their own
			// request to a registry that is already failing.
			entry.result.Store(&cacheResult{err: err, fetchedAt: stamp})
		}
	}
	inflight := entry.inflight
	entry.inflight = nil
	c.mu.Unlock()
	close(inflight)
	return cloneInstances(instances), err
}

func (c *CachingCoordinator) invalidate(service string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expireLocked(service)
	// Lookups for "all services" include this one, so they have to go too.
	if service != "" {
		c.expireLocked("")
	}
}

func (c *CachingCoordinator) expireLocked(service string) {
	entry, ok := c.entries[service]
	if !ok {
		return
	}
	if entry.inflight != nil {
		// A refresh is in flight; deleting the entry would strand the callers
		// waiting on it, so flag it instead and let the refresh store its answer
		// already expired. The result it published before the event has to stop
		// looking fresh too, or a lock-free reader would keep serving the list the
		// event was about.
		entry.invalidated = true
		expireResult(entry)
		return
	}
	c.entries = c.withEntry(service, nil)
}

// expireResult republishes an entry's answer with a zero timestamp. A result is
// immutable once stored, so the reader that already loaded the previous pointer
// keeps what it has and every later reader sees the entry as expired.
func expireResult(entry *cacheEntry) {
	previous := entry.result.Load()
	if previous == nil {
		return
	}
	entry.result.Store(&cacheResult{instances: previous.instances, err: previous.err})
}

// Invalidate drops every cached list, forcing the next lookup to hit the backend.
func (c *CachingCoordinator) Invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = c.withoutEntries()
}

// withoutEntries publishes an entry map holding only the entries that still have
// a refresh in flight, and returns it. Those entries cannot be dropped yet — the
// callers waiting on them would lose their answer — so they are flagged instead
// and the refresh in flight stores its result already expired.
func (c *CachingCoordinator) withoutEntries() map[string]*cacheEntry {
	next := make(map[string]*cacheEntry, len(c.entries))
	for service, entry := range c.entries {
		if entry.inflight != nil {
			entry.invalidated = true
			expireResult(entry)
			next[service] = entry
		}
	}
	c.snapshot.Store(&next)
	return next
}
