package etcd

import (
	"context"
	"strings"
	"time"

	"github.com/itoolkits/streamlet/cluster"
)

type KV struct {
	Key   string
	Value []byte
}

type Client interface {
	Put(ctx context.Context, key string, value []byte, ttl time.Duration) error
	Delete(ctx context.Context, key string) error
	GetPrefix(ctx context.Context, prefix string) ([]KV, error)
}

type Coordinator struct {
	Client Client
	Prefix string
	TTL    time.Duration
}

func NewCoordinator(client Client, prefix string, ttl time.Duration) *Coordinator {
	if prefix == "" {
		prefix = "/streamlet"
	}
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	return &Coordinator{Client: client, Prefix: strings.TrimRight(prefix, "/"), TTL: ttl}
}

func (c *Coordinator) Register(ctx context.Context, instance cluster.ServiceInstance) error {
	if instance.UpdatedAt.IsZero() {
		instance.UpdatedAt = time.Now()
	}
	data, err := cluster.MarshalInstance(instance)
	if err != nil {
		return err
	}
	return c.Client.Put(ctx, c.instanceKey(instance.Service, instance.ID), data, c.TTL)
}

func (c *Coordinator) Heartbeat(ctx context.Context, id string) error {
	items, err := c.Client.GetPrefix(ctx, c.Prefix+"/services/")
	if err != nil {
		return err
	}
	for _, item := range items {
		instance, err := cluster.UnmarshalInstance(item.Value)
		if err != nil {
			// One corrupt value must not hide every other registration: the
			// instance being renewed may well be further down the list.
			continue
		}
		if instance.ID != id {
			continue
		}
		instance.UpdatedAt = time.Now()
		return c.Register(ctx, instance)
	}
	return cluster.ErrNotRegistered
}

// HeartbeatInstance renews from the instance the caller already holds, so a renewal
// costs one Put instead of reading and decoding the whole registry.
func (c *Coordinator) HeartbeatInstance(ctx context.Context, instance cluster.ServiceInstance) error {
	instance.UpdatedAt = time.Now()
	return c.Register(ctx, instance)
}

// RegistrationTTL reports the lease lifetime registrations get.
func (c *Coordinator) RegistrationTTL() time.Duration { return c.TTL }

func (c *Coordinator) Unregister(ctx context.Context, id string) error {
	items, err := c.Client.GetPrefix(ctx, c.Prefix+"/services/")
	if err != nil {
		return err
	}
	for _, item := range items {
		instance, err := cluster.UnmarshalInstance(item.Value)
		if err != nil {
			continue
		}
		if instance.ID == id {
			return c.Client.Delete(ctx, item.Key)
		}
	}
	return nil
}

// UnregisterInstance deletes the instance's own key from the instance the caller
// already holds, so closing a registration costs one delete instead of reading
// and decoding the whole service prefix.
func (c *Coordinator) UnregisterInstance(ctx context.Context, instance cluster.ServiceInstance) error {
	return c.Client.Delete(ctx, c.instanceKey(instance.Service, instance.ID))
}

func (c *Coordinator) Instances(ctx context.Context, service string) ([]cluster.ServiceInstance, error) {
	items, err := c.Client.GetPrefix(ctx, c.servicePrefix(service))
	if err != nil {
		return nil, err
	}
	instances := make([]cluster.ServiceInstance, 0, len(items))
	for _, item := range items {
		instance, err := cluster.UnmarshalInstance(item.Value)
		if err != nil {
			// A single unreadable record used to fail the whole lookup, which
			// takes down routing for every healthy instance too. Skip it.
			continue
		}
		instances = append(instances, instance)
	}
	// etcd expires the lease on its own, but a key can outlive its TTL between
	// revisions, so apply the same filter the other backends use.
	return cluster.FilterExpired(instances, c.TTL, time.Now()), nil
}

func (c *Coordinator) servicePrefix(service string) string {
	if service == "" {
		return c.Prefix + "/services/"
	}
	return c.Prefix + "/services/" + service + "/"
}

func (c *Coordinator) instanceKey(service, id string) string {
	return c.Prefix + "/services/" + service + "/" + id
}
