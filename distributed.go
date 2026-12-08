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
	// HashKey is the hash key of the edge the record travels on. The receiving
	// runtime shards on it, so a record that was sent across the network lands on
	// the same shard it would have landed on had the target been local.
	HashKey string `json:"hashKey,omitempty"`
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

// Locator answers the two questions that only need the registry: which instance
// owns a record, and whether that instance is this process.
type Locator interface {
	Route(ctx context.Context, req DistributedRouteRequest) (cluster.ServiceInstance, bool, error)
	IsLocal(instance cluster.ServiceInstance) bool
}

// Transport delivers a record to another instance. It is a separate interface from
// Locator on purpose: ClusterRouter used to satisfy the whole DistributedRouter
// contract with a Send that unconditionally returned ErrNoDistributedTransport, so
// a job wired with routing but no transport compiled cleanly and then failed on
// every remote record at runtime. Now a caller has to supply a Transport to get a
// DistributedRouter at all, and forgetting one is a compile error.
type Transport interface {
	Send(ctx context.Context, instance cluster.ServiceInstance, envelope RecordEnvelope) error
}

// DistributedRouter is what the runtime needs: somewhere to route to, and a way to
// get there.
type DistributedRouter interface {
	Locator
	Transport
}

type distributedRouter struct {
	Locator
	Transport
}

// NewDistributedRouter pairs a locator with the transport that carries whatever it
// routes away from this process.
func NewDistributedRouter(locator Locator, transport Transport) DistributedRouter {
	if transport == nil {
		// Nothing can be delivered, but failing here would be worse than failing at
		// the send: the error names the missing piece.
		transport = missingTransport{}
	}
	return distributedRouter{Locator: locator, Transport: transport}
}

type missingTransport struct{}

func (missingTransport) Send(context.Context, cluster.ServiceInstance, RecordEnvelope) error {
	return ErrNoDistributedTransport
}

type ClusterRouter struct {
	Coordinator cluster.Coordinator
	Partitioner cluster.Partitioner
	LocalID     string
}

// ClusterRouter is a Locator, not a DistributedRouter: it can decide who owns a
// record but has no way to reach them. Pair it with a Transport — see
// transport/rpc.NewRouter — to get a router the runtime accepts.
var _ Locator = (*ClusterRouter)(nil)

// NewClusterRouter builds a locator over a coordinator. The coordinator is wrapped
// in a short-lived read cache: Route runs once per record, so an uncached backend
// turns every record into a registry round trip and caps throughput at a few
// thousand records a second. Pass an already-wrapped
// cluster.CachingCoordinator to choose the TTL, or build a ClusterRouter literal to
// opt out entirely.
func NewClusterRouter(coordinator cluster.Coordinator, partitioner cluster.Partitioner, localID string) *ClusterRouter {
	if partitioner == nil {
		partitioner = cluster.NewConsistentHashPartitioner(64)
	}
	if coordinator != nil {
		if _, cached := coordinator.(*cluster.CachingCoordinator); !cached {
			coordinator = cluster.NewCachingCoordinator(coordinator, 0)
		}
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
