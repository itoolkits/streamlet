package cluster

import (
	"context"
	"sync"
	"time"
)

// DefaultInstanceCacheTTL is how long a cached instance list is served before the
// next lookup refreshes it. A few hundred milliseconds is short enough that a
// worker joining or leaving is picked up almost immediately, and long enough that
// routing stops costing one registry round trip per record.
const DefaultInstanceCacheTTL = 250 * time.Millisecond

type cacheEntry struct {
	instances []ServiceInstance
	fetchedAt time.Time
	// inflight is closed when the refresh that owns this entry finishes, so
	// concurrent lookups wait for one round trip instead of each issuing their own.
	inflight chan struct{}
	err      error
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

	mu      sync.Mutex
	entries map[string]*cacheEntry
}

// NewCachingCoordinator wraps a coordinator so repeated Instances calls for the
// same service collapse into one lookup per ttl. A ttl of zero or less uses
// DefaultInstanceCacheTTL.
func NewCachingCoordinator(inner Coordinator, ttl time.Duration) *CachingCoordinator {
	if ttl <= 0 {
		ttl = DefaultInstanceCacheTTL
	}
	return &CachingCoordinator{inner: inner, ttl: ttl, now: time.Now, entries: make(map[string]*cacheEntry)}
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
			return entry.instances, entry.err
		}
		return c.refresh(ctx, service, entry)
	}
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
		if c.now().Sub(existing.fetchedAt) < c.ttl {
			return existing, nil, false
		}
	}
	fresh := &cacheEntry{inflight: make(chan struct{})}
	if ok {
		// Keep the previous result: if the refresh fails, stale routing beats no
		// routing at all.
		fresh.instances = existing.instances
		fresh.fetchedAt = existing.fetchedAt
	}
	c.entries[service] = fresh
	return fresh, nil, true
}

func (c *CachingCoordinator) refresh(ctx context.Context, service string, entry *cacheEntry) ([]ServiceInstance, error) {
	instances, err := c.inner.Instances(ctx, service)
	c.mu.Lock()
	switch {
	case err == nil:
		entry.instances = instances
		entry.err = nil
	case entry.instances != nil:
		// Serve the last known good list and let the next call retry, so one blip in
		// the registry does not stop routing cluster-wide.
		instances, err = entry.instances, nil
		entry.err = nil
	default:
		// Nothing to fall back on. Remember the failure for one TTL: the callers
		// waiting behind this refresh get an answer instead of each issuing their own
		// request to a registry that is already failing.
		entry.err = err
	}
	entry.fetchedAt = c.now()
	inflight := entry.inflight
	entry.inflight = nil
	c.mu.Unlock()
	close(inflight)
	return instances, err
}

func (c *CachingCoordinator) invalidate(service string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry, ok := c.entries[service]; ok && entry.inflight == nil {
		delete(c.entries, service)
	} else if ok {
		// A refresh is in flight; expiring the timestamp makes its result stale
		// immediately instead of dropping the entry other callers are waiting on.
		entry.fetchedAt = time.Time{}
	}
	// Lookups for "all services" include this one, so they have to go too.
	if entry, ok := c.entries[""]; ok && service != "" {
		if entry.inflight == nil {
			delete(c.entries, "")
		} else {
			entry.fetchedAt = time.Time{}
		}
	}
}

// Invalidate drops every cached list, forcing the next lookup to hit the backend.
func (c *CachingCoordinator) Invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for service, entry := range c.entries {
		if entry.inflight == nil {
			delete(c.entries, service)
			continue
		}
		entry.fetchedAt = time.Time{}
	}
}
