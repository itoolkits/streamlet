package zookeeper

import (
	"context"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/itoolkits/streamlet/cluster"
)

func TestCoordinatorRegistersHeartbeatsAndListsInstances(t *testing.T) {
	client := newFakeClient()
	coordinator := NewCoordinator(client, "/test")
	instance := cluster.ServiceInstance{ID: "a", Service: "agg", Address: "127.0.0.1"}
	if err := coordinator.Register(context.Background(), instance); err != nil {
		t.Fatalf("register: %v", err)
	}
	// HeartbeatInstance rewrites the node from the instance it is handed, so the
	// renewal carries the same instance the registration did.
	if err := coordinator.HeartbeatInstance(context.Background(), instance); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	instances, err := coordinator.Instances(context.Background(), "agg")
	if err != nil {
		t.Fatalf("instances: %v", err)
	}
	if len(instances) != 1 || instances[0].ID != "a" || instances[0].Address != "127.0.0.1" {
		t.Fatalf("instances = %#v, want the registered instance", instances)
	}
}

func TestCoordinatorHeartbeatReportsAnExpiredNode(t *testing.T) {
	client := newFakeClient()
	coordinator := NewCoordinator(client, "/test")
	err := coordinator.HeartbeatInstance(context.Background(), cluster.ServiceInstance{ID: "gone", Service: "agg"})
	if err != cluster.ErrNotRegistered {
		t.Fatalf("HeartbeatInstance() = %v, want cluster.ErrNotRegistered", err)
	}
	if err := coordinator.Heartbeat(context.Background(), "gone"); err != cluster.ErrNotRegistered {
		t.Fatalf("Heartbeat() = %v, want cluster.ErrNotRegistered", err)
	}
}

func TestCoordinatorUnregisterDeletesInstanceNode(t *testing.T) {
	client := newFakeClient()
	coordinator := NewCoordinator(client, "/test")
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

// TestCoordinatorUnregisterInstanceSkipsTheServiceWalk pins the fast path:
// closing a registration must not walk every service to find one node.
func TestCoordinatorUnregisterInstanceSkipsTheServiceWalk(t *testing.T) {
	client := newFakeClient()
	coordinator := NewCoordinator(client, "/test")
	instance := cluster.ServiceInstance{ID: "a", Service: "agg"}
	if err := coordinator.Register(context.Background(), instance); err != nil {
		t.Fatalf("register: %v", err)
	}
	client.childrenReads = 0
	if err := coordinator.UnregisterInstance(context.Background(), instance); err != nil {
		t.Fatalf("unregister instance: %v", err)
	}
	if client.childrenReads != 0 {
		t.Fatalf("UnregisterInstance walked the services %d times, want 0", client.childrenReads)
	}
	instances, err := coordinator.Instances(context.Background(), "agg")
	if err != nil {
		t.Fatalf("instances: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("instances = %#v, want none", instances)
	}
}

// TestCoordinatorUnregisterInstanceIsIdempotent covers a Close that races the
// session expiry that already removed the node.
func TestCoordinatorUnregisterInstanceIsIdempotent(t *testing.T) {
	client := newFakeClient()
	coordinator := NewCoordinator(client, "/test")
	instance := cluster.ServiceInstance{ID: "a", Service: "agg"}
	if err := coordinator.Register(context.Background(), instance); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := coordinator.UnregisterInstance(context.Background(), instance); err != nil {
		t.Fatalf("first unregister: %v", err)
	}
	if err := coordinator.UnregisterInstance(context.Background(), instance); err != nil {
		t.Fatalf("second unregister: %v", err)
	}
}

// fakeClient is an in-memory stand-in for the zookeeper client the Coordinator
// is written against: paths, ephemeral nodes and children, no sessions.
type fakeClient struct {
	mu            sync.Mutex
	nodes         map[string][]byte
	childrenReads int
}

func newFakeClient() *fakeClient {
	return &fakeClient{nodes: make(map[string][]byte)}
}

func (f *fakeClient) EnsurePath(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	parts := strings.Split(strings.Trim(path, "/"), "/")
	current := ""
	for _, part := range parts {
		current += "/" + part
		if _, ok := f.nodes[current]; !ok {
			f.nodes[current] = nil
		}
	}
	return nil
}

func (f *fakeClient) CreateEphemeral(ctx context.Context, path string, value []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nodes[path] = append([]byte(nil), value...)
	return nil
}

func (f *fakeClient) Set(ctx context.Context, path string, value []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.nodes[path]; !ok {
		return errNoNode
	}
	f.nodes[path] = append([]byte(nil), value...)
	return nil
}

func (f *fakeClient) Delete(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.nodes, path)
	return nil
}

func (f *fakeClient) Children(ctx context.Context, path string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.childrenReads++
	prefix := strings.TrimRight(path, "/") + "/"
	seen := make(map[string]struct{})
	for node := range f.nodes {
		if !strings.HasPrefix(node, prefix) {
			continue
		}
		rest := strings.TrimPrefix(node, prefix)
		if rest == "" || strings.Contains(rest, "/") {
			continue
		}
		seen[rest] = struct{}{}
	}
	children := make([]string, 0, len(seen))
	for child := range seen {
		children = append(children, child)
	}
	sort.Strings(children)
	return children, nil
}

func (f *fakeClient) Get(ctx context.Context, path string) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	value, ok := f.nodes[path]
	return append([]byte(nil), value...), ok, nil
}

var errNoNode = errNoNodeType{}

type errNoNodeType struct{}

func (errNoNodeType) Error() string { return "zk: node does not exist" }

// The Coordinator must keep satisfying the interfaces it is written against.
var (
	_ Client                      = (*fakeClient)(nil)
	_ cluster.Coordinator         = (*Coordinator)(nil)
	_ cluster.InstanceHeartbeater = (*Coordinator)(nil)
	_ cluster.InstanceUnregistrar = (*Coordinator)(nil)
)
