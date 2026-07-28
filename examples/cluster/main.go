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
		// cluster.Register, not coordinator.Register: the returned Registration
		// renews the entry so it survives the coordinator's TTL, and Close takes it
		// back out again when the worker stops.
		registration, err := cluster.Register(ctx, coordinator, instance)
		if err != nil {
			log.Fatal(err)
		}
		defer registration.Close()
	}

	partitioner := cluster.NewConsistentHashPartitioner(16)
	// The locator decides who owns a key; the transport is what actually carries the
	// record there. They are separate arguments so a job cannot be wired for
	// distributed routing while silently having no way to deliver anything.
	locator := streamlet.NewClusterRouter(coordinator, partitioner, "worker-a")
	router := streamlet.NewDistributedRouter(locator, printingTransport{})

	job := streamlet.NewJob("distributed-hash-example").
		AddSource("events", streamlet.SliceSource("events", []string{"alice", "bob", "carol"}, func(v string) string { return v })).
		AddSink("aggregate", streamlet.NewDiscardSink("aggregate")).
		Connect("events", "aggregate", streamlet.WithEdgeMode(streamlet.EdgeDistributedHash), streamlet.WithHashKey("key"), streamlet.WithService("agg"))

	if err := streamlet.NewRuntime(job, streamlet.WithDistributedRouter(router)).Run(ctx); err != nil {
		log.Fatal(err)
	}
}

type printingTransport struct{}

func (printingTransport) Send(_ context.Context, instance cluster.ServiceInstance, envelope streamlet.RecordEnvelope) error {
	fmt.Printf("remote send to %s (%s): key=%s value=%v\n", instance.ID, instance.RPCAddr, envelope.Record.Key, envelope.Record.Value)
	return nil
}
