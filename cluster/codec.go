package cluster

import (
	"encoding/json"
	"time"
)

func MarshalInstance(instance ServiceInstance) ([]byte, error) {
	return json.Marshal(instance)
}

func UnmarshalInstance(data []byte) (ServiceInstance, error) {
	var instance ServiceInstance
	err := json.Unmarshal(data, &instance)
	return instance, err
}

// FilterExpired drops instances whose last update is older than ttl. Backends
// expire entries themselves, but not at the same instant and not all of them at
// all: without a shared filter the same stale-but-present registration was
// visible through etcd, redis and zookeeper while mysql and memory hid it, so
// two workers reading the same registry could disagree about who owns a key.
func FilterExpired(instances []ServiceInstance, ttl time.Duration, now time.Time) []ServiceInstance {
	if ttl <= 0 {
		return instances
	}
	out := make([]ServiceInstance, 0, len(instances))
	for _, instance := range instances {
		// A zero timestamp means the backend does not track one; trust its own
		// expiry rather than discarding a live instance.
		if !instance.UpdatedAt.IsZero() && now.Sub(instance.UpdatedAt) > ttl {
			continue
		}
		out = append(out, instance)
	}
	return out
}
