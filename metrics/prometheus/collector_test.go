package prometheus

import (
	"net/http/httptest"
	"strings"
	"testing"

	streamlet "github.com/itoolkits/streamlet"
)

type fakeSnapshotter struct {
	snapshot streamlet.RuntimeSnapshot
}

func (f fakeSnapshotter) Snapshot() streamlet.RuntimeSnapshot {
	return f.snapshot
}

func TestHandlerExportsRuntimeSnapshot(t *testing.T) {
	snapshotter := fakeSnapshotter{snapshot: streamlet.RuntimeSnapshot{
		Job: streamlet.JobSnapshot{
			Name: "orders",
			Nodes: []streamlet.NodeSnapshot{
				{
					Name:        "source",
					Kind:        streamlet.NodeSource,
					Parallelism: 2,
					QueueSize:   64,
					Labels:      map[string]string{"zone": "az-a", "ignored": "x"},
					In:          3,
					Out:         4,
					Errors:      1,
					QueueDepth:  5,
					State:       streamlet.StateRunning,
				},
			},
			Edges: []streamlet.EdgeSnapshot{{From: "source", To: "sink"}},
		},
		Running: true,
		Distributed: []streamlet.DistributedMetricSnapshot{
			{Job: "orders", From: "source", To: "sink", Service: "agg", Action: "route", Result: "remote", Count: 7},
		},
	}}

	recorder := httptest.NewRecorder()
	NewHandler(snapshotter, WithConstLabels(map[string]string{"instance": "worker-a"}), WithNodeLabelKeys("zone")).ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	body := recorder.Body.String()

	containsAll(t, body,
		`streamlet_runtime_running{instance="worker-a",job="orders"} 1`,
		`streamlet_runtime_node_count{instance="worker-a",job="orders"} 1`,
		`streamlet_runtime_edge_count{instance="worker-a",job="orders"} 1`,
		`streamlet_node_in_total{instance="worker-a",job="orders",kind="source",label_zone="az-a",node="source"} 3`,
		`streamlet_node_queue_depth{instance="worker-a",job="orders",kind="source",label_zone="az-a",node="source"} 5`,
		`streamlet_node_state{instance="worker-a",job="orders",kind="source",label_zone="az-a",node="source",state="running"} 1`,
		`streamlet_distributed_records_total{action="route",from="source",instance="worker-a",job="orders",result="remote",service="agg",to="sink"} 7`,
	)
	if strings.Contains(body, "label_ignored") {
		t.Fatalf("unexpected unallowlisted node label in metrics:\n%s", body)
	}
}

func containsAll(t *testing.T, body string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics output missing %q\n%s", want, body)
		}
	}
}
