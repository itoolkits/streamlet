package cluster

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrNotRegistered reports that the instance a heartbeat named is no longer in
// the registry. Backends expire registrations on their own (lease, TTL, session),
// so after a network partition the supervisor's own entry may be gone while the
// process is still healthy. Returning nil there would hide exactly the signal
// that says "re-register": callers cannot distinguish "renewed" from "renewed
// nothing", and the instance stays invisible until it restarts.
var ErrNotRegistered = errors.New("streamlet cluster: instance is not registered")

// DefaultHeartbeatTTL is the registration lifetime assumed when a coordinator
// does not report one.
const DefaultHeartbeatTTL = 30 * time.Second

// InstanceHeartbeater is the fast path for renewing a registration. Heartbeat
// only carries an ID, so key-value backends have to scan and decode the whole
// registry to find the one record they already know: cost is O(cluster size) per
// node per interval, which is quadratic across the cluster. A backend that
// implements this renews from the instance it is handed instead.
type InstanceHeartbeater interface {
	HeartbeatInstance(ctx context.Context, instance ServiceInstance) error
}

// InstanceUnregistrar is the fast path for removing a registration. Unregister
// only carries an ID, so key-value backends have to read and decode the whole
// service prefix to find the one key they already know: cost is O(cluster size)
// per shutdown. A backend that implements this deletes the instance's own key
// from the instance it is handed instead. Unregister(ctx, id) stays for callers
// that only have the ID.
type InstanceUnregistrar interface {
	UnregisterInstance(ctx context.Context, instance ServiceInstance) error
}

// ttlReporter lets a backend state its own registration lifetime so the default
// heartbeat interval tracks it instead of being guessed twice.
type ttlReporter interface {
	RegistrationTTL() time.Duration
}

// Registration keeps one instance visible in a coordinator: it registers once,
// renews on an interval, re-registers when the backend says the entry expired,
// and unregisters on Close. Without it a Register call is a one-shot write that
// every TTL-based backend garbage-collects after about 30 seconds, which is what
// silently turned distributed routing into local-only delivery.
type Registration struct {
	coordinator Coordinator
	instance    ServiceInstance
	interval    time.Duration
	onError     func(error)

	cancel context.CancelFunc
	done   chan struct{}

	mu      sync.Mutex
	lastErr error
	closed  bool
}

type RegistrationOption func(*Registration)

// WithHeartbeatInterval overrides the renewal period. The default is a third of
// the backend's TTL, which tolerates two lost heartbeats before the entry expires.
func WithHeartbeatInterval(interval time.Duration) RegistrationOption {
	return func(r *Registration) {
		if interval > 0 {
			r.interval = interval
		}
	}
}

// WithHeartbeatErrorHandler installs a callback for renewal failures. The loop
// keeps running either way; without a handler the last error is only readable
// through Err.
func WithHeartbeatErrorHandler(fn func(error)) RegistrationOption {
	return func(r *Registration) {
		if fn != nil {
			r.onError = fn
		}
	}
}

// Register writes the instance to the coordinator and starts renewing it. The
// initial write is synchronous so a misconfigured backend fails the caller
// instead of failing quietly inside a goroutine.
func Register(ctx context.Context, coordinator Coordinator, instance ServiceInstance, opts ...RegistrationOption) (*Registration, error) {
	if coordinator == nil {
		return nil, errors.New("streamlet cluster: coordinator is required")
	}
	if instance.ID == "" {
		return nil, errors.New("streamlet cluster: instance id is required")
	}
	r := &Registration{
		coordinator: coordinator,
		instance:    instance,
		interval:    defaultInterval(coordinator),
		done:        make(chan struct{}),
	}
	for _, opt := range opts {
		opt(r)
	}
	if err := coordinator.Register(ctx, instance); err != nil {
		return nil, err
	}
	// The loop outlives the call that started it, so it gets its own context
	// rather than one that dies when the caller's request does.
	loopCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	r.cancel = cancel
	go r.loop(loopCtx)
	return r, nil
}

// Err reports the most recent renewal failure, or nil if the last attempt
// succeeded. A supervisor can poll this to decide the instance is unhealthy
// without having to install a callback.
func (r *Registration) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastErr
}

// Instance returns the registered instance.
func (r *Registration) Instance() ServiceInstance {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.instance
}

// Close stops renewing and removes the instance from the coordinator. It is safe
// to call more than once.
func (r *Registration) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.mu.Unlock()

	r.cancel()
	<-r.done
	// Unregister has to run on a live context: the usual caller is a shutdown
	// path whose context is already cancelled, and skipping it would leave a
	// stale entry that peers keep routing to until the TTL expires.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	instance := r.Instance()
	if fast, ok := r.coordinator.(InstanceUnregistrar); ok {
		return fast.UnregisterInstance(ctx, instance)
	}
	return r.coordinator.Unregister(ctx, instance.ID)
}

func (r *Registration) loop(ctx context.Context) {
	defer close(r.done)
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.beat(ctx)
		}
	}
}

// beat renews the registration, re-registering when the backend reports the entry
// is gone. A transient failure is recorded and retried on the next tick, because
// dropping out of the loop would turn one failed request into a permanently
// invisible instance.
func (r *Registration) beat(ctx context.Context) {
	err := r.heartbeat(ctx)
	if errors.Is(err, ErrNotRegistered) {
		err = r.coordinator.Register(ctx, r.current())
	}
	if errors.Is(err, context.Canceled) {
		return
	}
	r.mu.Lock()
	r.lastErr = err
	handler := r.onError
	r.mu.Unlock()
	if err != nil && handler != nil {
		handler(err)
	}
}

func (r *Registration) heartbeat(ctx context.Context) error {
	if fast, ok := r.coordinator.(InstanceHeartbeater); ok {
		return fast.HeartbeatInstance(ctx, r.current())
	}
	return r.coordinator.Heartbeat(ctx, r.instance.ID)
}

// current returns the instance to write back, with a fresh timestamp. Every
// backend only fills in UpdatedAt when it is zero, so re-registering the
// construction-time value after an expiry writes a registration that is already
// older than the TTL: the instance comes back and is filtered out of routing
// again immediately.
func (r *Registration) current() ServiceInstance {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.instance.UpdatedAt = time.Now()
	return r.instance
}

func defaultInterval(coordinator Coordinator) time.Duration {
	ttl := DefaultHeartbeatTTL
	if reporter, ok := coordinator.(ttlReporter); ok {
		if reported := reporter.RegistrationTTL(); reported > 0 {
			ttl = reported
		}
	}
	interval := ttl / 3
	if interval < 100*time.Millisecond {
		interval = 100 * time.Millisecond
	}
	return interval
}
