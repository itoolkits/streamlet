package cluster

import (
	"context"
	"time"
)

type ServiceInstance struct {
	ID        string            `json:"id"`
	Service   string            `json:"service"`
	Address   string            `json:"address,omitempty"`
	RPCAddr   string            `json:"rpcAddr,omitempty"`
	Labels    map[string]string `json:"labels,omitempty"`
	Meta      map[string]string `json:"meta,omitempty"`
	UpdatedAt time.Time         `json:"updatedAt"`
}

type Coordinator interface {
	Register(ctx context.Context, instance ServiceInstance) error
	Heartbeat(ctx context.Context, id string) error
	Unregister(ctx context.Context, id string) error
	Instances(ctx context.Context, service string) ([]ServiceInstance, error)
}

type Partitioner interface {
	Pick(key string, instances []ServiceInstance) (ServiceInstance, bool)
}
