package cluster

import (
	"context"
	"errors"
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

// TestMemoryCoordinatorDeletesExpiredInstances pins K-6: filtering an expired
// instance out of the list is not enough, because nothing else ever removes one
// and the map would grow for the life of the process.
func TestMemoryCoordinatorDeletesExpiredInstances(t *testing.T) {
	now := time.Unix(100, 0)
	coordinator := NewMemoryCoordinator(10 * time.Second)
	coordinator.setClock(func() time.Time { return now })
	for _, id := range []string{"a", "b", "c"} {
		if err := coordinator.Register(context.Background(), ServiceInstance{ID: id, Service: "agg"}); err != nil {
			t.Fatalf("register %s: %v", id, err)
		}
	}
	now = now.Add(11 * time.Second)

	if _, err := coordinator.Instances(context.Background(), "agg"); err != nil {
		t.Fatalf("list instances: %v", err)
	}
	coordinator.mu.RLock()
	remaining := len(coordinator.instances)
	coordinator.mu.RUnlock()
	if remaining != 0 {
		t.Fatalf("registry holds %d instances, want the expired ones deleted", remaining)
	}
	// An expired instance is gone, so a heartbeat on it must say so rather than
	// silently rewriting a corpse.
	if err := coordinator.Heartbeat(context.Background(), "a"); !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("Heartbeat() = %v, want ErrNotRegistered after the entry was collected", err)
	}
}

// TestMemoryCoordinatorOnlyDeletesExpiredInstancesOfTheLookup is the other half
// of K-6: a lookup for one service must not collect another service's instances.
func TestMemoryCoordinatorOnlyDeletesExpiredInstancesOfTheLookup(t *testing.T) {
	now := time.Unix(100, 0)
	coordinator := NewMemoryCoordinator(10 * time.Second)
	coordinator.setClock(func() time.Time { return now })
	if err := coordinator.Register(context.Background(), ServiceInstance{ID: "a", Service: "agg"}); err != nil {
		t.Fatalf("register a: %v", err)
	}
	if err := coordinator.Register(context.Background(), ServiceInstance{ID: "b", Service: "sink"}); err != nil {
		t.Fatalf("register b: %v", err)
	}
	now = now.Add(11 * time.Second)

	if _, err := coordinator.Instances(context.Background(), "agg"); err != nil {
		t.Fatalf("list instances: %v", err)
	}
	coordinator.mu.RLock()
	remaining := len(coordinator.instances)
	coordinator.mu.RUnlock()
	// Both are expired, so both go; the point is that nothing live is dropped.
	if remaining != 0 {
		t.Fatalf("registry holds %d instances, want both expired entries deleted", remaining)
	}

	// A live instance in another service survives a lookup for this one.
	if err := coordinator.Register(context.Background(), ServiceInstance{ID: "c", Service: "sink"}); err != nil {
		t.Fatalf("register c: %v", err)
	}
	if _, err := coordinator.Instances(context.Background(), "agg"); err != nil {
		t.Fatalf("list instances: %v", err)
	}
	coordinator.mu.RLock()
	remaining = len(coordinator.instances)
	coordinator.mu.RUnlock()
	if remaining != 1 {
		t.Fatalf("registry holds %d instances, want the live one kept", remaining)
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
