package prometheus

import (
	"net/http/httptest"
	"strings"
	"testing"

	streamlet "github.com/itoolkits/streamlet"
)

type fakeMultiSnapshotter struct {
	snapshots []streamlet.RuntimeSnapshot
}

func (f fakeMultiSnapshotter) Snapshots() []streamlet.RuntimeSnapshot {
	return append([]streamlet.RuntimeSnapshot(nil), f.snapshots...)
}

func TestMultiHandlerExportsAllRuntimeSnapshots(t *testing.T) {
	snapshotter := fakeMultiSnapshotter{snapshots: []streamlet.RuntimeSnapshot{
		{Job: streamlet.JobSnapshot{Name: "orders", Nodes: []streamlet.NodeSnapshot{{Name: "source", Kind: streamlet.NodeSource, State: streamlet.StateRunning}}}, Running: true},
		{Job: streamlet.JobSnapshot{Name: "payments", Nodes: []streamlet.NodeSnapshot{{Name: "sink", Kind: streamlet.NodeSink, State: streamlet.StateRunning}}}, Running: true},
	}}

	recorder := httptest.NewRecorder()
	NewMultiHandler(snapshotter, WithConstLabels(map[string]string{"instance": "worker-a"})).ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	body := recorder.Body.String()

	containsAll(t, body,
		`streamlet_runtime_running{instance="worker-a",job="orders"} 1`,
		`streamlet_runtime_running{instance="worker-a",job="payments"} 1`,
		`streamlet_runtime_node_count{instance="worker-a",job="orders"} 1`,
		`streamlet_runtime_node_count{instance="worker-a",job="payments"} 1`,
	)
}

func TestMultiHandlerWithoutSnapshotterReturnsUnavailable(t *testing.T) {
	recorder := httptest.NewRecorder()
	NewMultiHandler(nil).ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	if recorder.Code != 503 {
		t.Fatalf("GET /metrics = %d, want 503", recorder.Code)
	}
	if !strings.Contains(recorder.Body.String(), "metrics not configured") {
		t.Fatalf("GET /metrics body %q does not explain missing metrics", recorder.Body.String())
	}
}
