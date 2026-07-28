package etcd

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// leaseKeeper is the part of clientv3.Lease the lease cache uses. It exists so
// the cache can be tested without a live etcd cluster.
type leaseKeeper interface {
	Grant(ctx context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error)
	KeepAlive(ctx context.Context, id clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error)
	Revoke(ctx context.Context, id clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error)
}

var errLeaseCacheClosed = errors.New("streamlet etcd: client is closed")

type cachedLease struct {
	id     clientv3.LeaseID
	cancel context.CancelFunc
}

// leaseCache holds one lease per TTL and renews it in the background. Granting a
// fresh lease on every write, as this client used to, leaks one lease per
// heartbeat: etcd tracks each of them until it expires, so a node beating every
// ten seconds leaves hundreds of live leases behind, and none of them is ever
// renewed. Keeping one lease per TTL and running KeepAlive on it means a
// registration stays visible while the process runs and disappears a TTL after
// it dies.
type leaseCache struct {
	keeper leaseKeeper
	parent context.Context

	mu     sync.Mutex
	leases map[int64]cachedLease
	closed bool
}

func newLeaseCache(parent context.Context, keeper leaseKeeper) *leaseCache {
	if parent == nil {
		parent = context.Background()
	}
	return &leaseCache{keeper: keeper, parent: parent, leases: make(map[int64]cachedLease)}
}

func (c *leaseCache) get(ctx context.Context, ttl time.Duration) (clientv3.LeaseID, error) {
	seconds := leaseSeconds(ttl)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return 0, errLeaseCacheClosed
	}
	if lease, ok := c.leases[seconds]; ok {
		c.mu.Unlock()
		return lease.id, nil
	}
	c.mu.Unlock()

	// Grant outside the lock: it is a round trip to etcd, and holding the mutex
	// across it would serialise every other writer behind a slow cluster.
	grant, err := c.keeper.Grant(ctx, seconds)
	if err != nil {
		return 0, err
	}
	// The keep-alive stream has to outlive the write that created it, so it hangs
	// off the client's context rather than the caller's request.
	keepCtx, cancel := context.WithCancel(c.parent)
	responses, err := c.keeper.KeepAlive(keepCtx, grant.ID)
	if err != nil {
		cancel()
		_ = c.revoke(grant.ID)
		return 0, err
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		cancel()
		_ = c.revoke(grant.ID)
		return 0, errLeaseCacheClosed
	}
	if lease, ok := c.leases[seconds]; ok {
		// Another writer granted first. Drop ours instead of letting it sit
		// unreferenced until it expires.
		c.mu.Unlock()
		cancel()
		_ = c.revoke(grant.ID)
		return lease.id, nil
	}
	c.leases[seconds] = cachedLease{id: grant.ID, cancel: cancel}
	c.mu.Unlock()
	go c.drain(grant.ID, responses)
	return grant.ID, nil
}

// drain consumes the keep-alive responses. clientv3 stops renewing a lease whose
// responses nobody reads, so an undrained channel silently expires exactly the
// registration it was supposed to keep alive.
func (c *leaseCache) drain(id clientv3.LeaseID, responses <-chan *clientv3.LeaseKeepAliveResponse) {
	for range responses {
	}
	// A closed channel means the lease is gone: revoked, expired, or the stream
	// broke. Forget it so the next write grants a new one and rewrites its keys,
	// instead of failing against a lease etcd no longer knows about.
	c.forget(id)
}

func (c *leaseCache) forget(id clientv3.LeaseID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for seconds, lease := range c.leases {
		if lease.id == id {
			delete(c.leases, seconds)
			lease.cancel()
			return
		}
	}
}

// invalidate drops the lease cached for ttl without touching etcd, so a caller
// that just saw "lease not found" can retry on a fresh one.
func (c *leaseCache) invalidate(ttl time.Duration) {
	seconds := leaseSeconds(ttl)
	c.mu.Lock()
	lease, ok := c.leases[seconds]
	delete(c.leases, seconds)
	c.mu.Unlock()
	if ok {
		lease.cancel()
	}
}

func (c *leaseCache) close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	leases := make([]cachedLease, 0, len(c.leases))
	for seconds, lease := range c.leases {
		leases = append(leases, lease)
		delete(c.leases, seconds)
	}
	c.mu.Unlock()

	var firstErr error
	for _, lease := range leases {
		lease.cancel()
		// Revoking makes the keys vanish now rather than a TTL from now, which is
		// what a shutdown wants: peers should stop routing here immediately.
		if err := c.revoke(lease.id); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (c *leaseCache) revoke(id clientv3.LeaseID) error {
	// Revoke needs a live context of its own: the usual caller is a shutdown path
	// whose context is already cancelled.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := c.keeper.Revoke(ctx, id)
	return err
}

// leaseSeconds converts a TTL to the whole seconds etcd expresses leases in.
// Truncating turned any sub-second TTL into 0, which etcd reads as "no expiry" —
// the opposite of what a short TTL asks for — so round up with a one second floor.
func leaseSeconds(ttl time.Duration) int64 {
	seconds := int64(ttl / time.Second)
	if ttl%time.Second != 0 {
		seconds++
	}
	if seconds < 1 {
		seconds = 1
	}
	return seconds
}

type ClientV3 struct {
	Client *clientv3.Client

	once   sync.Once
	leases *leaseCache
}

func NewClientV3(client *clientv3.Client) *ClientV3 {
	return &ClientV3{Client: client}
}

func (c *ClientV3) cache() *leaseCache {
	c.once.Do(func() {
		c.leases = newLeaseCache(c.Client.Ctx(), c.Client.Lease)
	})
	return c.leases
}

func (c *ClientV3) Put(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if c.Client == nil {
		return errors.New("streamlet etcd: client is required")
	}
	if ttl <= 0 {
		_, err := c.Client.Put(ctx, key, string(value))
		return err
	}
	err := c.put(ctx, key, value, ttl)
	if isLeaseNotFound(err) {
		// The cached lease expired or was revoked between the last renewal and this
		// write. Grant a new one and retry once, rather than leaving this process
		// unable to register for the rest of its life.
		c.cache().invalidate(ttl)
		err = c.put(ctx, key, value, ttl)
	}
	return err
}

func (c *ClientV3) put(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	id, err := c.cache().get(ctx, ttl)
	if err != nil {
		return err
	}
	_, err = c.Client.Put(ctx, key, string(value), clientv3.WithLease(id))
	return err
}

func (c *ClientV3) Delete(ctx context.Context, key string) error {
	if c.Client == nil {
		return errors.New("streamlet etcd: client is required")
	}
	_, err := c.Client.Delete(ctx, key)
	return err
}

func (c *ClientV3) GetPrefix(ctx context.Context, prefix string) ([]KV, error) {
	if c.Client == nil {
		return nil, errors.New("streamlet etcd: client is required")
	}
	resp, err := c.Client.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	items := make([]KV, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		items = append(items, KV{Key: string(kv.Key), Value: append([]byte(nil), kv.Value...)})
	}
	return items, nil
}

// Close stops renewing and revokes the leases this client holds. It leaves the
// underlying clientv3.Client alone; that belongs to whoever opened it.
func (c *ClientV3) Close() error {
	if c.Client == nil {
		return nil
	}
	return c.cache().close()
}

// isLeaseNotFound spots the one failure a reused lease can cause. etcd reports it
// as a gRPC status on some paths and as an rpctypes error on others; both carry
// the same message, which is cheaper to match than depending on the server's
// error package.
func isLeaseNotFound(err error) bool {
	return err != nil && strings.Contains(err.Error(), "lease not found")
}
