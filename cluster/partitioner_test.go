package cluster

import (
	"fmt"
	"hash/fnv"
	"sync"
	"testing"
	"time"
)

func TestConsistentHashPartitionerReusesTheRing(t *testing.T) {
	partitioner := NewConsistentHashPartitioner(8)
	instances := []ServiceInstance{{ID: "a"}, {ID: "b"}, {ID: "c"}}
	if _, ok := partitioner.Pick("user-1", instances); !ok {
		t.Fatal("first pick failed")
	}
	first := partitioner.ring.Load()
	if first == nil {
		t.Fatal("the first pick did not cache a ring")
	}
	for range 50 {
		if _, ok := partitioner.Pick("user-1", instances); !ok {
			t.Fatal("pick failed")
		}
	}
	if partitioner.ring.Load() != first {
		t.Fatal("an unchanged instance set rebuilt the ring")
	}
}

func TestConsistentHashPartitionerIgnoresOrderAndHeartbeats(t *testing.T) {
	partitioner := NewConsistentHashPartitioner(8)
	instances := []ServiceInstance{{ID: "a"}, {ID: "b"}, {ID: "c"}}
	if _, ok := partitioner.Pick("user-1", instances); !ok {
		t.Fatal("first pick failed")
	}
	ring := partitioner.ring.Load()

	// The registry is free to return the same set in a different order, and a
	// heartbeat only bumps UpdatedAt. Neither is a membership change.
	shuffled := []ServiceInstance{{ID: "c", UpdatedAt: time.Now()}, {ID: "a"}, {ID: "b", UpdatedAt: time.Now()}}
	if _, ok := partitioner.Pick("user-1", shuffled); !ok {
		t.Fatal("pick on the reordered set failed")
	}
	if partitioner.ring.Load() != ring {
		t.Fatal("reordering the same instances rebuilt the ring")
	}
}

func TestConsistentHashPartitionerRebuildsOnMembershipChange(t *testing.T) {
	partitioner := NewConsistentHashPartitioner(8)
	before := []ServiceInstance{{ID: "a"}, {ID: "b"}}
	if _, ok := partitioner.Pick("user-1", before); !ok {
		t.Fatal("first pick failed")
	}
	ring := partitioner.ring.Load()

	for _, tc := range []struct {
		name      string
		instances []ServiceInstance
	}{
		{"added", []ServiceInstance{{ID: "a"}, {ID: "b"}, {ID: "c"}}},
		{"removed", []ServiceInstance{{ID: "a"}}},
		{"renamed", []ServiceInstance{{ID: "a"}, {ID: "z"}}},
		{"moved", []ServiceInstance{{ID: "a"}, {ID: "b", RPCAddr: "127.0.0.1:9002"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			partitioner.ring.Store(ring)
			if _, ok := partitioner.Pick("user-1", tc.instances); !ok {
				t.Fatal("pick failed")
			}
			if partitioner.ring.Load() == ring {
				t.Fatal("a changed instance set kept the old ring")
			}
		})
	}
}

// TestConsistentHashPartitionerKeepsPlacementAcrossTheRewrite pins the wire
// behaviour of the ring: a key must land on the same instance as it did when
// every virtual node was named with fmt.Sprintf and hashed through hash/fnv,
// otherwise upgrading one worker reshuffles every key in the cluster.
func TestConsistentHashPartitionerKeepsPlacementAcrossTheRewrite(t *testing.T) {
	instances := []ServiceInstance{{ID: "worker-a"}, {ID: "worker-b"}, {ID: "worker-c"}, {ID: "worker-d"}}
	partitioner := NewConsistentHashPartitioner(64)
	for _, key := range []string{"user-1", "user-2", "user-3", "order-42", "", "a", "很长的中文 key"} {
		if key == "" {
			continue
		}
		want := legacyPick(key, instances, 64)
		got, ok := partitioner.Pick(key, instances)
		if !ok {
			t.Fatalf("pick %q failed", key)
		}
		if got.ID != want {
			t.Fatalf("key %q routed to %q, want %q (the pre-rewrite placement)", key, got.ID, want)
		}
	}
}

// legacyPick is the ring the partitioner used to build on every call, kept here as
// the oracle for the placement test.
func legacyPick(key string, instances []ServiceInstance, replicas int) string {
	type point struct {
		hash uint64
		id   string
	}
	legacyHash := func(value string) uint64 {
		h := fnv.New64a()
		_, _ = h.Write([]byte(value))
		return h.Sum64()
	}
	ordered := append([]ServiceInstance(nil), instances...)
	for i := 1; i < len(ordered); i++ {
		for j := i; j > 0 && ordered[j].ID < ordered[j-1].ID; j-- {
			ordered[j], ordered[j-1] = ordered[j-1], ordered[j]
		}
	}
	ring := make([]point, 0, len(ordered)*replicas)
	for _, instance := range ordered {
		identity := instanceIdentity(instance)
		for i := range replicas {
			ring = append(ring, point{hash: legacyHash(fmt.Sprintf("%s#%d", identity, i)), id: instance.ID})
		}
	}
	for i := 1; i < len(ring); i++ {
		for j := i; j > 0 && ring[j].hash < ring[j-1].hash; j-- {
			ring[j], ring[j-1] = ring[j-1], ring[j]
		}
	}
	target := legacyHash(key)
	for _, p := range ring {
		if p.hash >= target {
			return p.id
		}
	}
	return ring[0].id
}

func TestConsistentHashPartitionerIsSafeUnderConcurrentPicks(t *testing.T) {
	partitioner := NewConsistentHashPartitioner(16)
	sets := [][]ServiceInstance{
		{{ID: "a"}, {ID: "b"}},
		{{ID: "a"}, {ID: "b"}, {ID: "c"}},
		{{ID: "a"}},
	}
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				if _, ok := partitioner.Pick("user-1", sets[i%len(sets)]); !ok {
					t.Error("pick failed")
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestConsistentHashPartitionerRoundRobinIsStableAcrossOrderings(t *testing.T) {
	partitioner := NewConsistentHashPartitioner(4)
	forward := []ServiceInstance{{ID: "a"}, {ID: "b"}}
	reverse := []ServiceInstance{{ID: "b"}, {ID: "a"}}
	seen := make(map[string]int)
	for i := range 8 {
		set := forward
		if i%2 == 1 {
			set = reverse
		}
		instance, ok := partitioner.Pick("", set)
		if !ok {
			t.Fatal("round-robin pick failed")
		}
		seen[instance.ID]++
	}
	// The ring sorts by ID, so alternating the input order must not skew the
	// distribution the way indexing into the caller's slice would.
	if seen["a"] != 4 || seen["b"] != 4 {
		t.Fatalf("round-robin distribution = %v, want 4 each", seen)
	}
}

func TestConsistentHashPartitionerFallsBackToAddressIdentity(t *testing.T) {
	partitioner := NewConsistentHashPartitioner(4)
	instances := []ServiceInstance{{RPCAddr: "127.0.0.1:9001"}, {Address: "127.0.0.1:9002"}}
	first, ok := partitioner.Pick("user-1", instances)
	if !ok {
		t.Fatal("pick with ID-less instances failed")
	}
	for range 10 {
		next, _ := partitioner.Pick("user-1", instances)
		if next.RPCAddr != first.RPCAddr || next.Address != first.Address {
			t.Fatalf("ID-less instances routed to %#v then %#v", first, next)
		}
	}
}

func TestHashStringMatchesFNV1a(t *testing.T) {
	for _, value := range []string{"", "a", "user-1", "very long key with spaces", "中文"} {
		h := fnv.New64a()
		_, _ = h.Write([]byte(value))
		if got := HashString(value); got != h.Sum64() {
			t.Fatalf("HashString(%q) = %d, want %d", value, got, h.Sum64())
		}
		if got := HashBytes([]byte(value)); got != h.Sum64() {
			t.Fatalf("HashBytes(%q) = %d, want %d", value, got, h.Sum64())
		}
	}
}

func TestFingerprintSeparatesReplicaCounts(t *testing.T) {
	instances := []ServiceInstance{{ID: "a"}, {ID: "b"}}
	if fingerprint(instances, 8) == fingerprint(instances, 16) {
		t.Fatal("two replica counts share a fingerprint, so changing Replicas would reuse a stale ring")
	}
}

func BenchmarkConsistentHashPartitionerPick(b *testing.B) {
	partitioner := NewConsistentHashPartitioner(64)
	instances := make([]ServiceInstance, 0, 10)
	for i := range 10 {
		instances = append(instances, ServiceInstance{ID: fmt.Sprintf("worker-%d", i), Service: "agg"})
	}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		if _, ok := partitioner.Pick("user-1", instances); !ok {
			b.Fatal("pick failed")
		}
	}
}
