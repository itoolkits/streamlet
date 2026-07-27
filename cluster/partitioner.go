package cluster

import (
	"fmt"
	"hash/fnv"
	"sort"
	"sync/atomic"
)

type ConsistentHashPartitioner struct {
	Replicas int
	next     atomic.Uint64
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
	ordered := append([]ServiceInstance(nil), instances...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].ID < ordered[j].ID })
	if key == "" {
		idx := p.next.Add(1) - 1
		return ordered[int(idx%uint64(len(ordered)))], true
	}
	replicas := p.Replicas
	if replicas <= 0 {
		replicas = 64
	}
	ring := make([]ringPoint, 0, len(ordered)*replicas)
	for _, instance := range ordered {
		identity := instanceIdentity(instance)
		for i := 0; i < replicas; i++ {
			ring = append(ring, ringPoint{hash: hashString(fmt.Sprintf("%s#%d", identity, i)), instance: instance})
		}
	}
	sort.Slice(ring, func(i, j int) bool { return ring[i].hash < ring[j].hash })
	target := hashString(key)
	idx := sort.Search(len(ring), func(i int) bool { return ring[i].hash >= target })
	if idx == len(ring) {
		idx = 0
	}
	return ring[idx].instance, true
}

type ringPoint struct {
	hash     uint64
	instance ServiceInstance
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

func hashString(value string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(value))
	return h.Sum64()
}
