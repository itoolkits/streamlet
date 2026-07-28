package etcd

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// fakeKeeper stands in for clientv3's lease API so the cache can be tested
// without a cluster.
type fakeKeeper struct {
	mu        sync.Mutex
	grants    int
	revokes   []clientv3.LeaseID
	ttls      []int64
	streams   map[clientv3.LeaseID]chan *clientv3.LeaseKeepAliveResponse
	grantErr  error
	keepErr   error
	nextID    clientv3.LeaseID
	keepCalls int
}

func newFakeKeeper() *fakeKeeper {
	return &fakeKeeper{streams: make(map[clientv3.LeaseID]chan *clientv3.LeaseKeepAliveResponse)}
}

func (k *fakeKeeper) Grant(_ context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.grants++
	k.ttls = append(k.ttls, ttl)
	if k.grantErr != nil {
		return nil, k.grantErr
	}
	k.nextID++
	return &clientv3.LeaseGrantResponse{ID: k.nextID, TTL: ttl}, nil
}

func (k *fakeKeeper) KeepAlive(ctx context.Context, id clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	k.mu.Lock()
	k.keepCalls++
	err := k.keepErr
	if err != nil {
		k.mu.Unlock()
		return nil, err
	}
	ch := make(chan *clientv3.LeaseKeepAliveResponse, 8)
	k.streams[id] = ch
	k.mu.Unlock()
	// Real clientv3 closes the channel when the caller's context is cancelled.
	go func() {
		<-ctx.Done()
		k.closeStream(id)
	}()
	return ch, nil
}

func (k *fakeKeeper) Revoke(_ context.Context, id clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.revokes = append(k.revokes, id)
	return &clientv3.LeaseRevokeResponse{}, nil
}

func (k *fakeKeeper) closeStream(id clientv3.LeaseID) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if ch, ok := k.streams[id]; ok {
		delete(k.streams, id)
		close(ch)
	}
}

func (k *fakeKeeper) stats() (int, int, []clientv3.LeaseID) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.grants, k.keepCalls, append([]clientv3.LeaseID(nil), k.revokes...)
}

func TestLeaseCacheReusesOneLeasePerTTL(t *testing.T) {
	keeper := newFakeKeeper()
	cache := newLeaseCache(context.Background(), keeper)
	defer cache.close()

	first, err := cache.get(context.Background(), 30*time.Second)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	for range 5 {
		id, err := cache.get(context.Background(), 30*time.Second)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if id != first {
			t.Fatalf("lease id = %d, want the cached %d", id, first)
		}
	}
	grants, keeps, _ := keeper.stats()
	if grants != 1 {
		t.Fatalf("grants = %d, want 1 lease for six writes", grants)
	}
	if keeps != 1 {
		t.Fatalf("KeepAlive calls = %d, want 1", keeps)
	}
}

func TestLeaseCacheKeepsOneLeasePerDistinctTTL(t *testing.T) {
	keeper := newFakeKeeper()
	cache := newLeaseCache(context.Background(), keeper)
	defer cache.close()

	short, err := cache.get(context.Background(), 10*time.Second)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	long, err := cache.get(context.Background(), 30*time.Second)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if short == long {
		t.Fatal("two different TTLs must not share a lease")
	}
	if grants, _, _ := keeper.stats(); grants != 2 {
		t.Fatalf("grants = %d, want one per TTL", grants)
	}
}

func TestLeaseCacheRegrantsAfterKeepAliveEnds(t *testing.T) {
	keeper := newFakeKeeper()
	cache := newLeaseCache(context.Background(), keeper)
	defer cache.close()

	first, err := cache.get(context.Background(), 30*time.Second)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	// etcd dropped the lease: the keep-alive stream closes, and the cache must not
	// keep handing out an id the server has forgotten.
	keeper.closeStream(first)

	deadline := time.After(2 * time.Second)
	for {
		id, err := cache.get(context.Background(), 30*time.Second)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if id != first {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("lease id = %d, want a fresh grant after the stream closed", id)
		case <-time.After(time.Millisecond):
		}
	}
}

func TestLeaseCacheCloseRevokesAndRejects(t *testing.T) {
	keeper := newFakeKeeper()
	cache := newLeaseCache(context.Background(), keeper)
	id, err := cache.get(context.Background(), 30*time.Second)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if err := cache.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	_, _, revokes := keeper.stats()
	if len(revokes) != 1 || revokes[0] != id {
		t.Fatalf("revokes = %v, want the held lease %d", revokes, id)
	}
	if _, err := cache.get(context.Background(), 30*time.Second); !errors.Is(err, errLeaseCacheClosed) {
		t.Fatalf("get after close = %v, want errLeaseCacheClosed", err)
	}
	if err := cache.close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
}

func TestLeaseCacheRevokesWhenKeepAliveFails(t *testing.T) {
	keeper := newFakeKeeper()
	keeper.keepErr = errors.New("no stream")
	cache := newLeaseCache(context.Background(), keeper)
	defer cache.close()

	if _, err := cache.get(context.Background(), 30*time.Second); err == nil {
		t.Fatal("get() = nil error, want the KeepAlive failure")
	}
	// A lease nobody can renew must not be left behind holding keys alive.
	if _, _, revokes := keeper.stats(); len(revokes) != 1 {
		t.Fatalf("revokes = %v, want the unrenewable lease revoked", revokes)
	}
}

func TestLeaseCacheInvalidateForcesFreshGrant(t *testing.T) {
	keeper := newFakeKeeper()
	cache := newLeaseCache(context.Background(), keeper)
	defer cache.close()

	first, err := cache.get(context.Background(), 30*time.Second)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	cache.invalidate(30 * time.Second)
	second, err := cache.get(context.Background(), 30*time.Second)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if second == first {
		t.Fatalf("lease id = %d, want a new lease after invalidate", second)
	}
}

func TestLeaseCacheGetIsSafeUnderConcurrency(t *testing.T) {
	keeper := newFakeKeeper()
	cache := newLeaseCache(context.Background(), keeper)
	defer cache.close()

	var wg sync.WaitGroup
	ids := make([]clientv3.LeaseID, 16)
	for i := range ids {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id, err := cache.get(context.Background(), 30*time.Second)
			if err != nil {
				t.Errorf("get: %v", err)
				return
			}
			ids[i] = id
		}(i)
	}
	wg.Wait()
	// Racing writers may each grant, but only one lease may survive in the cache
	// and the losers must be revoked rather than orphaned.
	grants, _, revokes := keeper.stats()
	if grants-len(revokes) != 1 {
		t.Fatalf("grants = %d, revokes = %d, want exactly one surviving lease", grants, len(revokes))
	}
	for _, id := range ids[1:] {
		if id != ids[0] {
			t.Fatalf("ids = %v, want every caller to see the same lease", ids)
		}
	}
}

func TestLeaseSecondsRoundsUpAndFloorsAtOne(t *testing.T) {
	cases := []struct {
		ttl  time.Duration
		want int64
	}{
		// The old int64(ttl.Seconds()) turned these into 0, which etcd reads as a
		// lease that never expires.
		{time.Millisecond, 1},
		{999 * time.Millisecond, 1},
		{0, 1},
		{-time.Second, 1},
		{time.Second, 1},
		{1500 * time.Millisecond, 2},
		{30 * time.Second, 30},
	}
	for _, tc := range cases {
		if got := leaseSeconds(tc.ttl); got != tc.want {
			t.Fatalf("leaseSeconds(%v) = %d, want %d", tc.ttl, got, tc.want)
		}
	}
}

func TestIsLeaseNotFoundMatchesEtcdMessage(t *testing.T) {
	if !isLeaseNotFound(errors.New("etcdserver: requested lease not found")) {
		t.Fatal("want the etcd lease-not-found message to be recognised")
	}
	if isLeaseNotFound(nil) || isLeaseNotFound(errors.New("context deadline exceeded")) {
		t.Fatal("want unrelated errors left alone")
	}
}
