package cluster

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countingCoordinator records how often the backend is actually consulted, which
// is the whole point of the cache: routing calls Instances once per record.
type countingCoordinator struct {
	mu        sync.Mutex
	calls     int
	instances []ServiceInstance
	err       error
	block     chan struct{}
	// observe, when set, receives the context of each lookup as it starts, so a
	// test can act inside the refresh window without sleeping on a guess.
	observe chan context.Context
}

func (c *countingCoordinator) Register(_ context.Context, instance ServiceInstance) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.instances = append(c.instances, instance)
	return nil
}

func (c *countingCoordinator) Heartbeat(context.Context, string) error { return nil }

func (c *countingCoordinator) Unregister(context.Context, string) error { return nil }

func (c *countingCoordinator) Instances(ctx context.Context, _ string) ([]ServiceInstance, error) {
	c.mu.Lock()
	c.calls++
	block := c.block
	observe := c.observe
	instances := append([]ServiceInstance(nil), c.instances...)
	err := c.err
	c.mu.Unlock()
	if observe != nil {
		select {
		case observe <- ctx:
		default:
		}
	}
	if block != nil {
		// A backend that is mid-round-trip still notices the caller giving up, so
		// the fake does too.
		select {
		case <-block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	return instances, err
}

func (c *countingCoordinator) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func (c *countingCoordinator) setErr(err error) {
	c.mu.Lock()
	c.err = err
	c.mu.Unlock()
}

func TestCachingCoordinatorServesRepeatedLookupsFromOneFetch(t *testing.T) {
	inner := &countingCoordinator{instances: []ServiceInstance{{ID: "a", Service: "agg"}}}
	cache := NewCachingCoordinator(inner, time.Minute)
	for range 100 {
		instances, err := cache.Instances(context.Background(), "agg")
		if err != nil {
			t.Fatalf("instances: %v", err)
		}
		if len(instances) != 1 || instances[0].ID != "a" {
			t.Fatalf("instances = %#v, want the registered instance", instances)
		}
	}
	if got := inner.count(); got != 1 {
		t.Fatalf("backend lookups = %d, want 1 for 100 cached reads", got)
	}
}

func TestCachingCoordinatorRefreshesAfterTTL(t *testing.T) {
	inner := &countingCoordinator{instances: []ServiceInstance{{ID: "a", Service: "agg"}}}
	cache := NewCachingCoordinator(inner, time.Minute)
	clock := time.Unix(1000, 0)
	cache.now = func() time.Time { return clock }

	if _, err := cache.Instances(context.Background(), "agg"); err != nil {
		t.Fatalf("instances: %v", err)
	}
	clock = clock.Add(time.Minute + time.Second)
	if _, err := cache.Instances(context.Background(), "agg"); err != nil {
		t.Fatalf("instances: %v", err)
	}
	if got := inner.count(); got != 2 {
		t.Fatalf("backend lookups = %d, want a refresh once the entry aged out", got)
	}
}

func TestCachingCoordinatorKeepsServicesSeparate(t *testing.T) {
	inner := &countingCoordinator{}
	cache := NewCachingCoordinator(inner, time.Minute)
	for _, service := range []string{"agg", "sink", "agg", "sink"} {
		if _, err := cache.Instances(context.Background(), service); err != nil {
			t.Fatalf("instances: %v", err)
		}
	}
	if got := inner.count(); got != 2 {
		t.Fatalf("backend lookups = %d, want one per distinct service", got)
	}
}

func TestCachingCoordinatorRegisterMakesTheNewInstanceVisible(t *testing.T) {
	inner := &countingCoordinator{}
	cache := NewCachingCoordinator(inner, time.Minute)
	if _, err := cache.Instances(context.Background(), "agg"); err != nil {
		t.Fatalf("instances: %v", err)
	}
	if err := cache.Register(context.Background(), ServiceInstance{ID: "a", Service: "agg"}); err != nil {
		t.Fatalf("register: %v", err)
	}
	// Routing this process's own keys to someone else for a whole TTL after it
	// registered would be worse than the extra lookup.
	instances, err := cache.Instances(context.Background(), "agg")
	if err != nil {
		t.Fatalf("instances: %v", err)
	}
	if len(instances) != 1 {
		t.Fatalf("instances = %#v, want the just-registered instance", instances)
	}
}

func TestCachingCoordinatorUnregisterDropsEveryEntry(t *testing.T) {
	inner := &countingCoordinator{instances: []ServiceInstance{{ID: "a", Service: "agg"}}}
	cache := NewCachingCoordinator(inner, time.Minute)
	if _, err := cache.Instances(context.Background(), "agg"); err != nil {
		t.Fatalf("instances: %v", err)
	}
	if err := cache.Unregister(context.Background(), "a"); err != nil {
		t.Fatalf("unregister: %v", err)
	}
	if _, err := cache.Instances(context.Background(), "agg"); err != nil {
		t.Fatalf("instances: %v", err)
	}
	if got := inner.count(); got != 2 {
		t.Fatalf("backend lookups = %d, want the cache dropped after Unregister", got)
	}
}

func TestCachingCoordinatorServesStaleListWhenBackendFails(t *testing.T) {
	inner := &countingCoordinator{instances: []ServiceInstance{{ID: "a", Service: "agg"}}}
	cache := NewCachingCoordinator(inner, time.Minute)
	clock := time.Unix(1000, 0)
	cache.now = func() time.Time { return clock }
	if _, err := cache.Instances(context.Background(), "agg"); err != nil {
		t.Fatalf("instances: %v", err)
	}

	inner.setErr(errors.New("registry unreachable"))
	clock = clock.Add(2 * time.Minute)
	// One blip in the registry must not stop routing cluster-wide.
	instances, err := cache.Instances(context.Background(), "agg")
	if err != nil {
		t.Fatalf("instances = %v, want the stale list served instead", err)
	}
	if len(instances) != 1 || instances[0].ID != "a" {
		t.Fatalf("instances = %#v, want the last known good list", instances)
	}
}

func TestCachingCoordinatorSurfacesFailureWithNothingCached(t *testing.T) {
	inner := &countingCoordinator{err: errors.New("registry unreachable")}
	cache := NewCachingCoordinator(inner, time.Minute)
	if _, err := cache.Instances(context.Background(), "agg"); err == nil {
		t.Fatal("Instances() = nil error, want the backend failure with no cache to fall back on")
	}
}

func TestCachingCoordinatorCollapsesConcurrentLookups(t *testing.T) {
	inner := &countingCoordinator{
		instances: []ServiceInstance{{ID: "a", Service: "agg"}},
		block:     make(chan struct{}),
	}
	cache := NewCachingCoordinator(inner, time.Minute)

	var wg sync.WaitGroup
	var seen atomic.Int64
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			instances, err := cache.Instances(context.Background(), "agg")
			if err != nil {
				t.Errorf("instances: %v", err)
				return
			}
			seen.Add(int64(len(instances)))
		}()
	}
	// Let the first fetch finish only after the others have had a chance to pile up
	// behind it.
	time.Sleep(20 * time.Millisecond)
	close(inner.block)
	wg.Wait()

	if got := inner.count(); got != 1 {
		t.Fatalf("backend lookups = %d, want 16 concurrent readers to share one fetch", got)
	}
	if got := seen.Load(); got != 16 {
		t.Fatalf("total instances seen = %d, want every caller to get the list", got)
	}
}

func TestCachingCoordinatorRespectsContextWhileWaiting(t *testing.T) {
	inner := &countingCoordinator{block: make(chan struct{})}
	cache := NewCachingCoordinator(inner, time.Minute)
	started := make(chan struct{})
	go func() {
		close(started)
		_, _ = cache.Instances(context.Background(), "agg")
	}()
	<-started
	time.Sleep(20 * time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := cache.Instances(ctx, "agg"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Instances() = %v, want context.Canceled while waiting on another fetch", err)
	}
	close(inner.block)
}

// TestCachingCoordinatorDoesNotCacheTheCallersCancellation pins K-2: one caller
// giving up must not turn into a cluster-wide failure for a whole TTL.
func TestCachingCoordinatorDoesNotCacheTheCallersCancellation(t *testing.T) {
	inner := &countingCoordinator{instances: []ServiceInstance{{ID: "a", Service: "agg"}}}
	cache := NewCachingCoordinator(inner, time.Minute)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := cache.Instances(ctx, "agg"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Instances() = %v, want the caller's context.Canceled", err)
	}

	// Nobody else may inherit that cancellation: the next caller gets a real lookup.
	instances, err := cache.Instances(context.Background(), "agg")
	if err != nil {
		t.Fatalf("instances: %v", err)
	}
	if len(instances) != 1 || instances[0].ID != "a" {
		t.Fatalf("instances = %#v, want the registered instance", instances)
	}
	if got := inner.count(); got != 2 {
		t.Fatalf("backend lookups = %d, want the cancelled call not to have cached anything", got)
	}
}

// TestCachingCoordinatorWaitersRetryAfterAnOwnersCancellation pins the second half
// of K-2: a caller that was queued behind a refresh whose owner gave up must
// retry rather than read the owner's cancellation out of the entry.
func TestCachingCoordinatorWaitersRetryAfterAnOwnersCancellation(t *testing.T) {
	inner := &countingCoordinator{
		instances: []ServiceInstance{{ID: "a", Service: "agg"}},
		block:     make(chan struct{}),
		observe:   make(chan context.Context, 8),
	}
	cache := NewCachingCoordinator(inner, time.Minute)

	ownerCtx, cancelOwner := context.WithCancel(context.Background())
	ownerDone := make(chan error, 1)
	go func() {
		_, err := cache.Instances(ownerCtx, "agg")
		ownerDone <- err
	}()
	<-inner.observe // the owner's lookup is in flight

	waiterDone := make(chan error, 1)
	go func() {
		_, err := cache.Instances(context.Background(), "agg")
		waiterDone <- err
	}()
	// Let the waiter queue behind the owner's refresh before the owner gives up.
	time.Sleep(20 * time.Millisecond)
	cancelOwner()
	if err := <-ownerDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("owner Instances() = %v, want context.Canceled", err)
	}
	close(inner.block)

	select {
	case err := <-waiterDone:
		if err != nil {
			t.Fatalf("waiter Instances() = %v, want it to retry instead of inheriting the cancellation", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waiter never returned")
	}
	if got := inner.count(); got != 2 {
		t.Fatalf("backend lookups = %d, want the waiter to issue its own lookup", got)
	}
}

// TestCachingCoordinatorReturnsCopies pins K-1: a caller that rewrites what it got
// back must not poison the cache for the next one.
func TestCachingCoordinatorReturnsCopies(t *testing.T) {
	inner := &countingCoordinator{instances: []ServiceInstance{{
		ID: "a", Service: "agg",
		Labels: map[string]string{"zone": "a"},
		Meta:   map[string]string{"metrics_url": "http://a"},
	}}}
	cache := NewCachingCoordinator(inner, time.Minute)

	first, err := cache.Instances(context.Background(), "agg")
	if err != nil {
		t.Fatalf("instances: %v", err)
	}
	first[0].ID = "hijacked"
	first[0].Labels["zone"] = "hijacked"
	first[0].Meta["metrics_url"] = "http://hijacked"
	first = append(first, ServiceInstance{ID: "injected"})

	second, err := cache.Instances(context.Background(), "agg")
	if err != nil {
		t.Fatalf("instances: %v", err)
	}
	if len(second) != 1 {
		t.Fatalf("instances = %#v, want the cached list unchanged", second)
	}
	if second[0].ID != "a" {
		t.Fatalf("instance id = %q, want the cached a", second[0].ID)
	}
	if second[0].Labels["zone"] != "a" || second[0].Meta["metrics_url"] != "http://a" {
		t.Fatalf("labels/meta = %v/%v, want the cached values", second[0].Labels, second[0].Meta)
	}
}

// TestCachingCoordinatorServesTheCacheHitWithoutTheMutex pins K-3: Route calls
// Instances once per record, so a hit that takes the process-wide lock is a
// process-wide lock on the data path.
func TestCachingCoordinatorServesTheCacheHitWithoutTheMutex(t *testing.T) {
	inner := &countingCoordinator{instances: []ServiceInstance{{ID: "a", Service: "agg"}}}
	cache := NewCachingCoordinator(inner, time.Minute)
	if _, err := cache.Instances(context.Background(), "agg"); err != nil {
		t.Fatalf("instances: %v", err)
	}

	held := make(chan struct{})
	release := make(chan struct{})
	go func() {
		cache.mu.Lock()
		close(held)
		<-release
		cache.mu.Unlock()
	}()
	<-held

	done := make(chan error, 1)
	go func() {
		_, err := cache.Instances(context.Background(), "agg")
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("instances: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a cache hit blocked on the coordinator mutex")
	}
	close(release)
	if got := inner.count(); got != 1 {
		t.Fatalf("backend lookups = %d, want the hit served from the cache", got)
	}
}

// TestCachingCoordinatorKeepsAnInvalidationThatLandedDuringARefresh pins K-4: an
// event that arrives while a lookup is in flight must not be stamped over when the
// lookup finishes.
func TestCachingCoordinatorKeepsAnInvalidationThatLandedDuringARefresh(t *testing.T) {
	inner := &countingCoordinator{
		instances: []ServiceInstance{{ID: "a", Service: "agg"}},
		block:     make(chan struct{}),
		observe:   make(chan context.Context, 8),
	}
	cache := NewCachingCoordinator(inner, time.Minute)

	first := make(chan error, 1)
	go func() {
		_, err := cache.Instances(context.Background(), "agg")
		first <- err
	}()
	<-inner.observe

	// The registration lands inside the refresh window.
	if err := cache.Register(context.Background(), ServiceInstance{ID: "b", Service: "agg"}); err != nil {
		t.Fatalf("register: %v", err)
	}
	close(inner.block)
	if err := <-first; err != nil {
		t.Fatalf("instances: %v", err)
	}

	// The event must still be visible, so the next lookup refreshes instead of
	// serving the list the refresh was already fetching when it arrived.
	if _, err := cache.Instances(context.Background(), "agg"); err != nil {
		t.Fatalf("instances: %v", err)
	}
	if got := inner.count(); got != 2 {
		t.Fatalf("backend lookups = %d, want the invalidation to survive the refresh", got)
	}
}

func TestCachingCoordinatorForwardsHeartbeatFastPathAndTTL(t *testing.T) {
	fast := &fastCoordinator{recordingCoordinator: newRecordingCoordinator()}
	cache := NewCachingCoordinator(fast, time.Minute)
	if err := cache.HeartbeatInstance(context.Background(), ServiceInstance{ID: "a"}); err != nil {
		t.Fatalf("heartbeat instance: %v", err)
	}
	// Wrapping a backend must not silently downgrade its O(1) renewal to the scan.
	if beats, _ := fast.counts2(); beats != 1 {
		t.Fatalf("HeartbeatInstance calls = %d, want the fast path forwarded", beats)
	}
	if _, idBeats, _ := fast.counts(); idBeats != 0 {
		t.Fatalf("id-only Heartbeat calls = %d, want 0", idBeats)
	}

	// A backend without the fast path still gets renewed, just by id.
	plain := NewCachingCoordinator(newRecordingCoordinator(), time.Minute)
	if err := plain.HeartbeatInstance(context.Background(), ServiceInstance{ID: "a"}); !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("HeartbeatInstance() = %v, want the wrapped Heartbeat's ErrNotRegistered", err)
	}

	if got := NewCachingCoordinator(NewMemoryCoordinator(45*time.Second), time.Minute).RegistrationTTL(); got != 45*time.Second {
		t.Fatalf("RegistrationTTL() = %v, want the wrapped backend's 45s", got)
	}
	if got := NewCachingCoordinator(&countingCoordinator{}, time.Minute).RegistrationTTL(); got != 0 {
		t.Fatalf("RegistrationTTL() = %v, want 0 when the backend reports none", got)
	}
}

func TestCachingCoordinatorKeepsRegistrationVisibleAcrossRefreshes(t *testing.T) {
	// End to end: the cache must not be what makes an instance disappear.
	cache := NewCachingCoordinator(NewMemoryCoordinator(time.Minute), time.Millisecond)
	reg, err := Register(context.Background(), cache, ServiceInstance{ID: "a", Service: "agg"}, WithHeartbeatInterval(time.Millisecond))
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	defer reg.Close()
	deadline := time.After(time.Second)
	for {
		instances, err := cache.Instances(context.Background(), "agg")
		if err != nil {
			t.Fatalf("instances: %v", err)
		}
		if len(instances) == 1 && instances[0].ID == "a" {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("instances = %#v, want the registered instance", instances)
		case <-time.After(time.Millisecond):
		}
	}
}
