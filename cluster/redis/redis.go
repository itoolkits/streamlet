package redis

import (
	"context"
	"time"

	"github.com/itoolkits/streamlet/cluster"
)

type Client interface {
	Set(ctx context.Context, key string, value []byte, ttl time.Duration) error
	Get(ctx context.Context, key string) ([]byte, bool, error)
	Delete(ctx context.Context, key string) error
	SAdd(ctx context.Context, key string, members ...string) error
	SRem(ctx context.Context, key string, members ...string) error
	SMembers(ctx context.Context, key string) ([]string, error)
}

type Coordinator struct {
	Client Client
	Prefix string
	TTL    time.Duration
}

func NewCoordinator(client Client, prefix string, ttl time.Duration) *Coordinator {
	if prefix == "" {
		prefix = "streamlet"
	}
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	return &Coordinator{Client: client, Prefix: prefix, TTL: ttl}
}

func (c *Coordinator) Register(ctx context.Context, instance cluster.ServiceInstance) error {
	if instance.UpdatedAt.IsZero() {
		instance.UpdatedAt = time.Now()
	}
	data, err := cluster.MarshalInstance(instance)
	if err != nil {
		return err
	}
	if err := c.Client.Set(ctx, c.instanceKey(instance.ID), data, c.TTL); err != nil {
		return err
	}
	if err := c.Client.SAdd(ctx, c.serviceKey(instance.Service), instance.ID); err != nil {
		_ = c.Client.Delete(ctx, c.instanceKey(instance.ID))
		return err
	}
	return nil
}

func (c *Coordinator) Heartbeat(ctx context.Context, id string) error {
	data, ok, err := c.Client.Get(ctx, c.instanceKey(id))
	if err != nil {
		return err
	}
	if !ok {
		// The TTL already collected this entry. Saying nil here would tell the
		// caller its registration is alive when nothing in redis points at it.
		return cluster.ErrNotRegistered
	}
	instance, err := cluster.UnmarshalInstance(data)
	if err != nil {
		return err
	}
	instance.UpdatedAt = time.Now()
	return c.Register(ctx, instance)
}

// HeartbeatInstance renews without the read: the caller already has the instance,
// and re-registering is what refreshes both the key TTL and the service set.
func (c *Coordinator) HeartbeatInstance(ctx context.Context, instance cluster.ServiceInstance) error {
	instance.UpdatedAt = time.Now()
	return c.Register(ctx, instance)
}

// RegistrationTTL reports the key lifetime registrations get.
func (c *Coordinator) RegistrationTTL() time.Duration { return c.TTL }

func (c *Coordinator) Unregister(ctx context.Context, id string) error {
	data, ok, err := c.Client.Get(ctx, c.instanceKey(id))
	if err != nil {
		return err
	}
	if ok {
		instance, err := cluster.UnmarshalInstance(data)
		if err == nil {
			if err := c.Client.SRem(ctx, c.serviceKey(instance.Service), id); err != nil {
				return err
			}
		}
	}
	return c.Client.Delete(ctx, c.instanceKey(id))
}

func (c *Coordinator) Instances(ctx context.Context, service string) ([]cluster.ServiceInstance, error) {
	ids, err := c.Client.SMembers(ctx, c.serviceKey(service))
	if err != nil {
		return nil, err
	}
	instances := make([]cluster.ServiceInstance, 0, len(ids))
	for _, id := range ids {
		data, ok, err := c.Client.Get(ctx, c.instanceKey(id))
		if err != nil {
			return nil, err
		}
		if !ok {
			_ = c.Client.SRem(ctx, c.serviceKey(service), id)
			continue
		}
		instance, err := cluster.UnmarshalInstance(data)
		if err != nil {
			// Skip the unreadable record instead of failing the lookup for every
			// healthy instance behind it.
			continue
		}
		instances = append(instances, instance)
	}
	return cluster.FilterExpired(instances, c.TTL, time.Now()), nil
}

func (c *Coordinator) instanceKey(id string) string {
	return c.Prefix + ":instance:" + id
}

func (c *Coordinator) serviceKey(service string) string {
	return c.Prefix + ":service:" + service
}
