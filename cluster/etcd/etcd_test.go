package etcd

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/itoolkits/streamlet/cluster"
)

func TestCoordinatorRegistersHeartbeatsAndListsInstances(t *testing.T) {
	client := newFakeClient()
	coordinator := NewCoordinator(client, "/test", time.Minute)
	if err := coordinator.Register(context.Background(), cluster.ServiceInstance{ID: "a", Service: "agg", Address: "127.0.0.1"}); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := coordinator.Heartbeat(context.Background(), "a"); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	instances, err := coordinator.Instances(context.Background(), "agg")
	if err != nil {
		t.Fatalf("instances: %v", err)
	}
	if len(instances) != 1 || instances[0].ID != "a" || instances[0].Address != "127.0.0.1" {
		t.Fatalf("instances = %#v, want registered instance", instances)
	}
}

func TestCoordinatorUnregisterDeletesInstanceKey(t *testing.T) {
	client := newFakeClient()
	coordinator := NewCoordinator(client, "/test", time.Minute)
	if err := coordinator.Register(context.Background(), cluster.ServiceInstance{ID: "a", Service: "agg"}); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := coordinator.Unregister(context.Background(), "a"); err != nil {
		t.Fatalf("unregister: %v", err)
	}
	instances, err := coordinator.Instances(context.Background(), "agg")
	if err != nil {
		t.Fatalf("instances: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("instances = %#v, want none", instances)
	}
}

// TestCoordinatorUnregisterInstanceSkipsThePrefixScan pins the fast path: closing
// a registration must not read and decode every key under the service prefix.
func TestCoordinatorUnregisterInstanceSkipsThePrefixScan(t *testing.T) {
	client := newFakeClient()
	coordinator := NewCoordinator(client, "/test", time.Minute)
	instance := cluster.ServiceInstance{ID: "a", Service: "agg"}
	if err := coordinator.Register(context.Background(), instance); err != nil {
		t.Fatalf("register: %v", err)
	}
	client.prefixReads = 0
	if err := coordinator.UnregisterInstance(context.Background(), instance); err != nil {
		t.Fatalf("unregister instance: %v", err)
	}
	if client.prefixReads != 0 {
		t.Fatalf("UnregisterInstance scanned the prefix %d times, want 0", client.prefixReads)
	}
	instances, err := coordinator.Instances(context.Background(), "agg")
	if err != nil {
		t.Fatalf("instances: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("instances = %#v, want none", instances)
	}
}

type fakeClient struct {
	values      map[string][]byte
	prefixReads int
}

func newFakeClient() *fakeClient {
	return &fakeClient{values: make(map[string][]byte)}
}

func (f *fakeClient) Put(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.values[key] = append([]byte(nil), value...)
	return nil
}

func (f *fakeClient) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	delete(f.values, key)
	return nil
}

func (f *fakeClient) GetPrefix(ctx context.Context, prefix string) ([]KV, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.prefixReads++
	out := make([]KV, 0)
	for key, value := range f.values {
		if strings.HasPrefix(key, prefix) {
			out = append(out, KV{Key: key, Value: append([]byte(nil), value...)})
		}
	}
	return out, nil
}
