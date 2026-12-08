package zookeeper

import (
	"context"
	"strings"
	"time"

	"github.com/itoolkits/streamlet/cluster"
)

type Client interface {
	EnsurePath(ctx context.Context, path string) error
	CreateEphemeral(ctx context.Context, path string, value []byte) error
	Set(ctx context.Context, path string, value []byte) error
	Delete(ctx context.Context, path string) error
	Children(ctx context.Context, path string) ([]string, error)
	Get(ctx context.Context, path string) ([]byte, bool, error)
}

type Coordinator struct {
	Client Client
	Prefix string
}

func NewCoordinator(client Client, prefix string) *Coordinator {
	if prefix == "" {
		prefix = "/streamlet"
	}
	return &Coordinator{Client: client, Prefix: strings.TrimRight(prefix, "/")}
}

func (c *Coordinator) Register(ctx context.Context, instance cluster.ServiceInstance) error {
	if instance.UpdatedAt.IsZero() {
		instance.UpdatedAt = time.Now()
	}
	path := c.servicePath(instance.Service)
	if err := c.Client.EnsurePath(ctx, path); err != nil {
		return err
	}
	data, err := cluster.MarshalInstance(instance)
	if err != nil {
		return err
	}
	return c.Client.CreateEphemeral(ctx, c.instancePath(instance.Service, instance.ID), data)
}

func (c *Coordinator) Heartbeat(ctx context.Context, id string) error {
	services, err := c.Client.Children(ctx, c.Prefix+"/services")
	if err != nil {
		return err
	}
	for _, service := range services {
		path := c.instancePath(service, id)
		data, ok, err := c.Client.Get(ctx, path)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		instance, err := cluster.UnmarshalInstance(data)
		if err != nil {
			continue
		}
		instance.UpdatedAt = time.Now()
		data, err = cluster.MarshalInstance(instance)
		if err != nil {
			return err
		}
		return c.Client.Set(ctx, path, data)
	}
	// The ephemeral node is gone, which means the session that owned it expired.
	// Only a fresh Register can bring the instance back.
	return cluster.ErrNotRegistered
}

// HeartbeatInstance refreshes the node the caller already knows about, so renewal
// no longer walks every service to find one instance.
func (c *Coordinator) HeartbeatInstance(ctx context.Context, instance cluster.ServiceInstance) error {
	path := c.instancePath(instance.Service, instance.ID)
	if _, ok, err := c.Client.Get(ctx, path); err != nil {
		return err
	} else if !ok {
		return cluster.ErrNotRegistered
	}
	instance.UpdatedAt = time.Now()
	data, err := cluster.MarshalInstance(instance)
	if err != nil {
		return err
	}
	return c.Client.Set(ctx, path, data)
}

func (c *Coordinator) Unregister(ctx context.Context, id string) error {
	services, err := c.Client.Children(ctx, c.Prefix+"/services")
	if err != nil {
		return err
	}
	for _, service := range services {
		path := c.instancePath(service, id)
		_, ok, err := c.Client.Get(ctx, path)
		if err != nil {
			return err
		}
		if ok {
			return c.Client.Delete(ctx, path)
		}
	}
	return nil
}

// UnregisterInstance deletes the instance's own node from the instance the caller
// already holds, so closing a registration costs one delete instead of walking
// every service to find it.
func (c *Coordinator) UnregisterInstance(ctx context.Context, instance cluster.ServiceInstance) error {
	return c.Client.Delete(ctx, c.instancePath(instance.Service, instance.ID))
}

func (c *Coordinator) Instances(ctx context.Context, service string) ([]cluster.ServiceInstance, error) {
	if service == "" {
		return c.allInstances(ctx)
	}
	ids, err := c.Client.Children(ctx, c.servicePath(service))
	if err != nil {
		return nil, err
	}
	instances := make([]cluster.ServiceInstance, 0, len(ids))
	for _, id := range ids {
		data, ok, err := c.Client.Get(ctx, c.instancePath(service, id))
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		instance, err := cluster.UnmarshalInstance(data)
		if err != nil {
			// One bad node must not hide the rest of the service.
			continue
		}
		instances = append(instances, instance)
	}
	return instances, nil
}

func (c *Coordinator) allInstances(ctx context.Context) ([]cluster.ServiceInstance, error) {
	services, err := c.Client.Children(ctx, c.Prefix+"/services")
	if err != nil {
		return nil, err
	}
	instances := make([]cluster.ServiceInstance, 0)
	for _, service := range services {
		items, err := c.Instances(ctx, service)
		if err != nil {
			return nil, err
		}
		instances = append(instances, items...)
	}
	return instances, nil
}

func (c *Coordinator) servicePath(service string) string {
	return c.Prefix + "/services/" + service
}

func (c *Coordinator) instancePath(service, id string) string {
	return c.servicePath(service) + "/" + id
}
