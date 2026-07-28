package rpc

import (
	"context"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/itoolkits/streamlet/cluster"
)

// Router is the locator paired with the RPC transport, which is what makes it
// usable as a streamlet.DistributedRouter.
type Router struct {
	*streamlet.ClusterRouter
	Pool *ClientPool
}

var _ streamlet.DistributedRouter = (*Router)(nil)

func NewRouter(coordinator cluster.Coordinator, partitioner cluster.Partitioner, localID string) *Router {
	return &Router{ClusterRouter: streamlet.NewClusterRouter(coordinator, partitioner, localID), Pool: NewClientPool()}
}

func (r *Router) Send(ctx context.Context, instance cluster.ServiceInstance, envelope streamlet.RecordEnvelope) error {
	return r.Pool.Send(ctx, instance, envelope)
}

func (r *Router) Close() error {
	return r.Pool.Close()
}
