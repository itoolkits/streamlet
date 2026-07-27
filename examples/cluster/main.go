package main

import (
	"context"
	"fmt"
	"log"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/itoolkits/streamlet/cluster"
)

func main() {
	ctx := context.Background()
	coordinator := cluster.NewMemoryCoordinator(30 * time.Second)
	instances := []cluster.ServiceInstance{
		{ID: "worker-a", Service: "agg", RPCAddr: "127.0.0.1:9001"},
		{ID: "worker-b", Service: "agg", RPCAddr: "127.0.0.1:9002"},
	}
	for _, instance := range instances {
		if err := coordinator.Register(ctx, instance); err != nil {
			log.Fatal(err)
		}
	}

	partitioner := cluster.NewConsistentHashPartitioner(16)
	router := &printingRouter{ClusterRouter: streamlet.NewClusterRouter(coordinator, partitioner, "worker-a")}

	job := streamlet.NewJob("distributed-hash-example").
		AddSource("events", streamlet.SliceSource("events", []string{"alice", "bob", "carol"}, func(v string) string { return v })).
		AddSink("aggregate", streamlet.NewDiscardSink("aggregate")).
		Connect("events", "aggregate", streamlet.WithEdgeMode(streamlet.EdgeDistributedHash), streamlet.WithHashKey("key"), streamlet.WithService("agg"))

	if err := streamlet.NewRuntime(job, streamlet.WithDistributedRouter(router)).Run(ctx); err != nil {
		log.Fatal(err)
	}
}

type printingRouter struct {
	*streamlet.ClusterRouter
}

func (r *printingRouter) Send(ctx context.Context, instance cluster.ServiceInstance, envelope streamlet.RecordEnvelope) error {
	fmt.Printf("remote send to %s (%s): key=%s value=%v\n", instance.ID, instance.RPCAddr, envelope.Record.Key, envelope.Record.Value)
	return nil
}
