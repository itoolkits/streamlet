package streamlet

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/itoolkits/streamlet/cluster"
)

// TestClusterRouterIsLocatorOnly is the point of splitting the interfaces:
// ClusterRouter can decide who owns a key but cannot deliver anything, so it must
// not satisfy DistributedRouter on its own. When it did, a job wired for
// distributed routing without a transport compiled fine and then failed on every
// remote record at runtime.
func TestClusterRouterIsLocatorOnly(t *testing.T) {
	var locator any = NewClusterRouter(cluster.NewMemoryCoordinator(time.Minute), nil, "local")
	if _, ok := locator.(Locator); !ok {
		t.Fatal("ClusterRouter must be a Locator")
	}
	if _, ok := locator.(Transport); ok {
		t.Fatal("ClusterRouter must not satisfy Transport: it has no way to send")
	}
	if _, ok := locator.(DistributedRouter); ok {
		t.Fatal("ClusterRouter must not satisfy DistributedRouter without a transport")
	}
}

func TestNewDistributedRouterUsesTheSuppliedTransport(t *testing.T) {
	coordinator := cluster.NewMemoryCoordinator(time.Minute)
	instance := cluster.ServiceInstance{ID: "remote", Service: "agg", RPCAddr: "127.0.0.1:9001"}
	if err := coordinator.Register(context.Background(), instance); err != nil {
		t.Fatalf("register: %v", err)
	}
	transport := &recordingTransport{}
	router := NewDistributedRouter(NewClusterRouter(coordinator, nil, "local"), transport)

	picked, ok, err := router.Route(context.Background(), DistributedRouteRequest{Service: "agg", HashKey: "key", Record: Record{Key: "alice"}})
	if err != nil {
		t.Fatalf("route: %v", err)
	}
	if !ok || picked.ID != "remote" {
		t.Fatalf("Route() = %#v, %v, want the registered instance", picked, ok)
	}
	if router.IsLocal(picked) {
		t.Fatal("IsLocal() = true for a peer instance")
	}
	if err := router.Send(context.Background(), picked, RecordEnvelope{To: "agg"}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if len(transport.sent) != 1 {
		t.Fatalf("transport saw %d envelopes, want 1", len(transport.sent))
	}
}

// TestNewDistributedRouterWithoutTransportFailsAtSend keeps the nil case honest:
// passing no transport is still reachable through a nil interface value, and it has
// to name what is missing rather than panic.
func TestNewDistributedRouterWithoutTransportFailsAtSend(t *testing.T) {
	router := NewDistributedRouter(NewClusterRouter(cluster.NewMemoryCoordinator(time.Minute), nil, "local"), nil)
	err := router.Send(context.Background(), cluster.ServiceInstance{ID: "remote"}, RecordEnvelope{})
	if !errors.Is(err, ErrNoDistributedTransport) {
		t.Fatalf("Send() = %v, want ErrNoDistributedTransport", err)
	}
}

type recordingTransport struct {
	sent []RecordEnvelope
}

func (t *recordingTransport) Send(_ context.Context, _ cluster.ServiceInstance, envelope RecordEnvelope) error {
	t.sent = append(t.sent, envelope)
	return nil
}
