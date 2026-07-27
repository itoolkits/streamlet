package streamlet

import (
	"context"
	"errors"

	"github.com/itoolkits/streamlet/cluster"
)

const EdgeDistributedHash EdgeMode = "distributed_hash"

var ErrNoDistributedTransport = errors.New("streamlet: no distributed transport configured")

type RecordEnvelope struct {
	Job     string `json:"job"`
	From    string `json:"from"`
	To      string `json:"to"`
	Service string `json:"service,omitempty"`
	Record  Record `json:"record"`
}

type DistributedRouteRequest struct {
	Job     string
	From    string
	To      string
	Service string
	HashKey string
	Record  Record
}

type DistributedRouter interface {
	Route(ctx context.Context, req DistributedRouteRequest) (cluster.ServiceInstance, bool, error)
	IsLocal(instance cluster.ServiceInstance) bool
	Send(ctx context.Context, instance cluster.ServiceInstance, envelope RecordEnvelope) error
}

type ClusterRouter struct {
	Coordinator cluster.Coordinator
	Partitioner cluster.Partitioner
	LocalID     string
}

func NewClusterRouter(coordinator cluster.Coordinator, partitioner cluster.Partitioner, localID string) *ClusterRouter {
	if partitioner == nil {
		partitioner = cluster.NewConsistentHashPartitioner(64)
	}
	return &ClusterRouter{Coordinator: coordinator, Partitioner: partitioner, LocalID: localID}
}

func (r *ClusterRouter) Route(ctx context.Context, req DistributedRouteRequest) (cluster.ServiceInstance, bool, error) {
	if r == nil || r.Coordinator == nil || r.Partitioner == nil {
		return cluster.ServiceInstance{}, false, nil
	}
	instances, err := r.Coordinator.Instances(ctx, req.Service)
	if err != nil {
		return cluster.ServiceInstance{}, false, err
	}
	key := dispatchKey(req.Record, req.HashKey)
	instance, ok := r.Partitioner.Pick(key, instances)
	return instance, ok, nil
}

func (r *ClusterRouter) IsLocal(instance cluster.ServiceInstance) bool {
	return r != nil && r.LocalID != "" && instance.ID == r.LocalID
}

func (r *ClusterRouter) Send(ctx context.Context, instance cluster.ServiceInstance, envelope RecordEnvelope) error {
	return ErrNoDistributedTransport
}
