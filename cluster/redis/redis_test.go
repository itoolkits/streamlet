package redis

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/itoolkits/streamlet/cluster"
)

func TestCoordinatorRegistersHeartbeatsAndListsInstances(t *testing.T) {
	client := newFakeClient()
	coordinator := NewCoordinator(client, "test", time.Minute)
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

func TestCoordinatorRemovesStaleServiceMembers(t *testing.T) {
	client := newFakeClient()
	coordinator := NewCoordinator(client, "test", time.Minute)
	if err := client.SAdd(context.Background(), coordinator.serviceKey("agg"), "missing"); err != nil {
		t.Fatalf("seed stale member: %v", err)
	}
	instances, err := coordinator.Instances(context.Background(), "agg")
	if err != nil {
		t.Fatalf("instances: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("instances = %#v, want none", instances)
	}
	members, err := client.SMembers(context.Background(), coordinator.serviceKey("agg"))
	if err != nil {
		t.Fatalf("members: %v", err)
	}
	if len(members) != 0 {
		t.Fatalf("members = %v, want stale member removed", members)
	}
}

func TestCoordinatorRollsBackInstanceWhenServiceIndexFails(t *testing.T) {
	client := newFakeClient()
	client.saddErr = errors.New("sadd failed")
	coordinator := NewCoordinator(client, "test", time.Minute)
	if err := coordinator.Register(context.Background(), cluster.ServiceInstance{ID: "a", Service: "agg"}); err == nil {
		t.Fatal("expected register to fail")
	}
	if _, ok, err := client.Get(context.Background(), coordinator.instanceKey("a")); err != nil || ok {
		t.Fatalf("instance ok=%v err=%v, want rollback", ok, err)
	}
}

// TestCoordinatorListsEveryServiceWhenTheServiceIsEmpty pins K-7: the empty
// service means "no filter" in every other backend, so redis has to agree.
func TestCoordinatorListsEveryServiceWhenTheServiceIsEmpty(t *testing.T) {
	client := newFakeClient()
	coordinator := NewCoordinator(client, "test", time.Minute)
	for _, instance := range []cluster.ServiceInstance{
		{ID: "a", Service: "agg"},
		{ID: "b", Service: "agg"},
		{ID: "c", Service: "sink"},
	} {
		if err := coordinator.Register(context.Background(), instance); err != nil {
			t.Fatalf("register %s: %v", instance.ID, err)
		}
	}
	instances, err := coordinator.Instances(context.Background(), "")
	if err != nil {
		t.Fatalf("instances: %v", err)
	}
	got := map[string]bool{}
	for _, instance := range instances {
		got[instance.ID] = true
	}
	if len(instances) != 3 || !got["a"] || !got["b"] || !got["c"] {
		t.Fatalf("instances = %#v, want every service's instances", instances)
	}
	// A service with no instances yet must not break the fan-out either.
	if _, err := coordinator.Instances(context.Background(), "unknown"); err != nil {
		t.Fatalf("instances for an unknown service: %v", err)
	}
}

// TestCoordinatorUnregisterInstanceSkipsTheRead pins the fast path: closing a
// registration must not need to read and decode the instance back first.
func TestCoordinatorUnregisterInstanceSkipsTheRead(t *testing.T) {
	client := newFakeClient()
	coordinator := NewCoordinator(client, "test", time.Minute)
	instance := cluster.ServiceInstance{ID: "a", Service: "agg"}
	if err := coordinator.Register(context.Background(), instance); err != nil {
		t.Fatalf("register: %v", err)
	}
	client.gets = 0
	if err := coordinator.UnregisterInstance(context.Background(), instance); err != nil {
		t.Fatalf("unregister instance: %v", err)
	}
	if client.gets != 0 {
		t.Fatalf("UnregisterInstance read the registry %d times, want 0", client.gets)
	}
	instances, err := coordinator.Instances(context.Background(), "agg")
	if err != nil {
		t.Fatalf("instances: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("instances = %#v, want none", instances)
	}
	members, err := client.SMembers(context.Background(), coordinator.serviceKey("agg"))
	if err != nil {
		t.Fatalf("members: %v", err)
	}
	if len(members) != 0 {
		t.Fatalf("members = %v, want the service index cleaned too", members)
	}
}

type fakeClient struct {
	values  map[string][]byte
	sets    map[string]map[string]struct{}
	saddErr error
	gets    int
}

func newFakeClient() *fakeClient {
	return &fakeClient{values: make(map[string][]byte), sets: make(map[string]map[string]struct{})}
}

func (f *fakeClient) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.values[key] = append([]byte(nil), value...)
	return nil
}

func (f *fakeClient) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	f.gets++
	value, ok := f.values[key]
	return append([]byte(nil), value...), ok, nil
}

func (f *fakeClient) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	delete(f.values, key)
	return nil
}

func (f *fakeClient) SAdd(ctx context.Context, key string, members ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.saddErr != nil {
		return f.saddErr
	}
	set := f.sets[key]
	if set == nil {
		set = make(map[string]struct{})
		f.sets[key] = set
	}
	for _, member := range members {
		set[member] = struct{}{}
	}
	return nil
}

func (f *fakeClient) SRem(ctx context.Context, key string, members ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	set := f.sets[key]
	for _, member := range members {
		delete(set, member)
	}
	return nil
}

func (f *fakeClient) SMembers(ctx context.Context, key string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	set := f.sets[key]
	out := make([]string, 0, len(set))
	for member := range set {
		out = append(out, member)
	}
	return out, nil
}
