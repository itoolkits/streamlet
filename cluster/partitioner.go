package cluster

import (
	"slices"
	"strconv"
	"sync/atomic"
)

type ConsistentHashPartitioner struct {
	Replicas int
	next     atomic.Uint64
	// ring holds the last ring that was built. Pick is called once per record, and
	// rebuilding the ring there meant hashing Replicas × len(instances) freshly
	// formatted strings and sorting the result — for 64 replicas and 10 instances,
	// 640 allocations and an O(n log n) sort per record. The instance set changes
	// only when the registry does, so the ring is rebuilt only when a fingerprint
	// of that set changes.
	ring atomic.Pointer[hashRing]
}

func NewConsistentHashPartitioner(replicas int) *ConsistentHashPartitioner {
	if replicas <= 0 {
		replicas = 64
	}
	return &ConsistentHashPartitioner{Replicas: replicas}
}

func (p *ConsistentHashPartitioner) Pick(key string, instances []ServiceInstance) (ServiceInstance, bool) {
	if len(instances) == 0 {
		return ServiceInstance{}, false
	}
	ring := p.ringFor(instances)
	if key == "" {
		// No key: round-robin over the ring's own ordering, which is stable across
		// calls even when the registry hands back the instances in a different order.
		idx := p.next.Add(1) - 1
		return ring.instances[int(idx%uint64(len(ring.instances)))], true
	}
	return ring.pick(key), true
}

func (p *ConsistentHashPartitioner) replicas() int {
	if p.Replicas > 0 {
		return p.Replicas
	}
	return 64
}

// ringFor returns a ring for instances, reusing the cached one when the instance
// set is unchanged. Two callers racing on a changed set both build, and the last
// one to store wins; either ring is correct, so that costs a little work rather
// than needing a lock on the read path.
func (p *ConsistentHashPartitioner) ringFor(instances []ServiceInstance) *hashRing {
	replicas := p.replicas()
	print := fingerprint(instances, replicas)
	if cached := p.ring.Load(); cached != nil && cached.fingerprint == print {
		return cached
	}
	ring := buildRing(instances, replicas, print)
	p.ring.Store(ring)
	return ring
}

// ringFingerprint identifies an instance set independently of the order it was
// listed in. It covers the identity and the addresses, so a peer that moves to a
// new address rebuilds the ring; a heartbeat that only bumps UpdatedAt does not.
type ringFingerprint struct {
	count    int
	replicas int
	sum      uint64
	xor      uint64
}

func fingerprint(instances []ServiceInstance, replicas int) ringFingerprint {
	print := ringFingerprint{count: len(instances), replicas: replicas}
	for i := range instances {
		h := HashString(instances[i].ID)
		h = HashStep(h, instances[i].RPCAddr)
		h = HashStep(h, instances[i].Address)
		// Sum and xor are both order-independent; taking the two together makes a
		// set that hashes the same by accident far less likely than either alone.
		print.sum += h
		print.xor ^= h
	}
	return print
}

type hashRing struct {
	fingerprint ringFingerprint
	instances   []ServiceInstance
	points      []ringPoint
}

// ringPoint is one virtual node. It stores an index into the ring's instance
// slice rather than a ServiceInstance: a full copy per replica meant carrying the
// Labels and Meta maps 64 times over, and the ring is only ever read through the
// slice anyway.
type ringPoint struct {
	hash  uint64
	owner int32
}

func buildRing(instances []ServiceInstance, replicas int, print ringFingerprint) *hashRing {
	ordered := make([]ServiceInstance, len(instances))
	copy(ordered, instances)
	slices.SortFunc(ordered, func(a, b ServiceInstance) int {
		switch {
		case a.ID < b.ID:
			return -1
		case a.ID > b.ID:
			return 1
		default:
			return 0
		}
	})
	ring := &hashRing{fingerprint: print, instances: ordered, points: make([]ringPoint, 0, len(ordered)*replicas)}
	// One buffer for every replica name: the hash is of the same bytes the old
	// fmt.Sprintf produced, so an existing key keeps landing on the same instance.
	buf := make([]byte, 0, 64)
	for i := range ordered {
		identity := instanceIdentity(ordered[i])
		for replica := range replicas {
			buf = append(buf[:0], identity...)
			buf = append(buf, '#')
			buf = strconv.AppendInt(buf, int64(replica), 10)
			ring.points = append(ring.points, ringPoint{hash: HashBytes(buf), owner: int32(i)})
		}
	}
	slices.SortFunc(ring.points, func(a, b ringPoint) int {
		switch {
		case a.hash < b.hash:
			return -1
		case a.hash > b.hash:
			return 1
		default:
			return 0
		}
	})
	return ring
}

func (r *hashRing) pick(key string) ServiceInstance {
	target := HashString(key)
	idx, _ := slices.BinarySearchFunc(r.points, target, func(point ringPoint, target uint64) int {
		switch {
		case point.hash < target:
			return -1
		case point.hash > target:
			return 1
		default:
			return 0
		}
	})
	if idx == len(r.points) {
		idx = 0
	}
	return r.instances[r.points[idx].owner]
}

func instanceIdentity(instance ServiceInstance) string {
	if instance.ID != "" {
		return instance.ID
	}
	if instance.RPCAddr != "" {
		return instance.RPCAddr
	}
	return instance.Address
}

// FNV-1a, spelled out. hash/fnv allocates a hash.Hash64 behind an interface and
// takes a []byte, so hashing a string there costs an allocation for the copy and
// another for the escaping hasher — on a path that runs once per record plus once
// per virtual node.
const (
	fnvOffset64 = 14695981039346656037
	fnvPrime64  = 1099511628211
)

func HashString(value string) uint64 {
	return HashStep(fnvOffset64, value)
}

func HashBytes(value []byte) uint64 {
	hash := uint64(fnvOffset64)
	for _, b := range value {
		hash ^= uint64(b)
		hash *= fnvPrime64
	}
	return hash
}

// HashStep continues a hash over more input, which is how a fingerprint covers
// several fields without concatenating them into a throwaway string.
func HashStep(hash uint64, value string) uint64 {
	for i := range len(value) {
		hash ^= uint64(value[i])
		hash *= fnvPrime64
	}
	return hash
}
