package cluster

import (
	"context"
	"sort"
	"sync"
	"time"
)

type MemoryCoordinator struct {
	mu        sync.RWMutex
	ttl       time.Duration
	clock     func() time.Time
	instances map[string]ServiceInstance
}

func NewMemoryCoordinator(ttl time.Duration) *MemoryCoordinator {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	return &MemoryCoordinator{ttl: ttl, clock: time.Now, instances: make(map[string]ServiceInstance)}
}

func (c *MemoryCoordinator) Register(ctx context.Context, instance ServiceInstance) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if instance.UpdatedAt.IsZero() {
		instance.UpdatedAt = c.clock()
	}
	c.instances[instance.ID] = cloneInstance(instance)
	return nil
}

func (c *MemoryCoordinator) Heartbeat(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	instance, ok := c.instances[id]
	if !ok {
		return ErrNotRegistered
	}
	instance.UpdatedAt = c.clock()
	c.instances[id] = instance
	return nil
}

// RegistrationTTL reports the lifetime a registration gets, so Registration can
// derive its heartbeat interval from the backend instead of guessing.
func (c *MemoryCoordinator) RegistrationTTL() time.Duration { return c.ttl }

func (c *MemoryCoordinator) Unregister(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.instances, id)
	return nil
}

// Instances lists the live instances of a service and drops the ones whose
// registration aged out. Expiry has to delete the entry, not merely hide it:
// every heartbeat writes a fresh instance here and nothing else ever removes one,
// so a long-running coordinator would otherwise keep one map entry per instance
// that ever registered.
func (c *MemoryCoordinator) Instances(ctx context.Context, service string) ([]ServiceInstance, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock()
	out := make([]ServiceInstance, 0, len(c.instances))
	for id, instance := range c.instances {
		expired := c.ttl > 0 && now.Sub(instance.UpdatedAt) > c.ttl
		if expired {
			delete(c.instances, id)
		}
		if service != "" && instance.Service != service {
			continue
		}
		if expired {
			continue
		}
		out = append(out, cloneInstance(instance))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (c *MemoryCoordinator) setClock(clock func() time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.clock = clock
}

func cloneInstance(instance ServiceInstance) ServiceInstance {
	clone := instance
	if len(instance.Labels) > 0 {
		clone.Labels = make(map[string]string, len(instance.Labels))
		for k, v := range instance.Labels {
			clone.Labels[k] = v
		}
	}
	if len(instance.Meta) > 0 {
		clone.Meta = make(map[string]string, len(instance.Meta))
		for k, v := range instance.Meta {
			clone.Meta[k] = v
		}
	}
	return clone
}

// cloneInstances copies a slice and every instance in it, so a caller owns what it
// got back and cannot reach into a cached list through the elements.
func cloneInstances(instances []ServiceInstance) []ServiceInstance {
	if instances == nil {
		return nil
	}
	out := make([]ServiceInstance, len(instances))
	for i := range instances {
		out[i] = cloneInstance(instances[i])
	}
	return out
}
