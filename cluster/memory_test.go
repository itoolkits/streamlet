package cluster

import (
	"context"
	"testing"
	"time"
)

func TestMemoryCoordinatorFiltersExpiredInstances(t *testing.T) {
	now := time.Unix(100, 0)
	coordinator := NewMemoryCoordinator(10 * time.Second)
	coordinator.setClock(func() time.Time { return now })
	if err := coordinator.Register(context.Background(), ServiceInstance{ID: "a", Service: "agg"}); err != nil {
		t.Fatalf("register a: %v", err)
	}
	now = now.Add(11 * time.Second)
	if err := coordinator.Register(context.Background(), ServiceInstance{ID: "b", Service: "agg"}); err != nil {
		t.Fatalf("register b: %v", err)
	}
	instances, err := coordinator.Instances(context.Background(), "agg")
	if err != nil {
		t.Fatalf("list instances: %v", err)
	}
	if len(instances) != 1 || instances[0].ID != "b" {
		t.Fatalf("instances = %#v, want only b", instances)
	}
}

func TestMemoryCoordinatorHeartbeatRefreshesInstance(t *testing.T) {
	now := time.Unix(100, 0)
	coordinator := NewMemoryCoordinator(10 * time.Second)
	coordinator.setClock(func() time.Time { return now })
	if err := coordinator.Register(context.Background(), ServiceInstance{ID: "a", Service: "agg"}); err != nil {
		t.Fatalf("register: %v", err)
	}
	now = now.Add(9 * time.Second)
	if err := coordinator.Heartbeat(context.Background(), "a"); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	now = now.Add(9 * time.Second)
	instances, err := coordinator.Instances(context.Background(), "agg")
	if err != nil {
		t.Fatalf("list instances: %v", err)
	}
	if len(instances) != 1 || instances[0].ID != "a" {
		t.Fatalf("instances = %#v, want refreshed a", instances)
	}
}

func TestConsistentHashPartitionerKeepsSameKeyOnSameInstance(t *testing.T) {
	partitioner := NewConsistentHashPartitioner(32)
	instances := []ServiceInstance{
		{ID: "a", Service: "agg"},
		{ID: "b", Service: "agg"},
		{ID: "c", Service: "agg"},
	}
	first, ok := partitioner.Pick("user-1", instances)
	if !ok {
		t.Fatal("expected first placement")
	}
	for i := 0; i < 20; i++ {
		next, ok := partitioner.Pick("user-1", instances)
		if !ok {
			t.Fatal("expected next placement")
		}
		if next.ID != first.ID {
			t.Fatalf("same key routed to %q then %q", first.ID, next.ID)
		}
	}
}

func TestConsistentHashPartitionerRoundRobinsEmptyKeys(t *testing.T) {
	partitioner := NewConsistentHashPartitioner(32)
	instances := []ServiceInstance{{ID: "a"}, {ID: "b"}}
	first, ok := partitioner.Pick("", instances)
	if !ok {
		t.Fatal("expected first placement")
	}
	second, ok := partitioner.Pick("", instances)
	if !ok {
		t.Fatal("expected second placement")
	}
	if first.ID == second.ID {
		t.Fatalf("empty keys should round-robin, got %q twice", first.ID)
	}
}
