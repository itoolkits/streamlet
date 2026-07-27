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
			return err
		}
		if instance.ID != id {
			continue
		}
		instance.UpdatedAt = time.Now()
		return c.Register(ctx, instance)
	}
	return nil
}

func (c *Coordinator) Unregister(ctx context.Context, id string) error {
	items, err := c.Client.GetPrefix(ctx, c.Prefix+"/services/")
	if err != nil {
		return err
	}
	for _, item := range items {
		instance, err := cluster.UnmarshalInstance(item.Value)
		if err != nil {
			return err
		}
		if instance.ID == id {
			return c.Client.Delete(ctx, item.Key)
		}
	}
	return nil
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
			return nil, err
		}
		instances = append(instances, instance)
	}
	return instances, nil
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
