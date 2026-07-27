package dashboard

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

type staticSnapshotter struct {
	snapshot streamlet.RuntimeSnapshot
}

func (s staticSnapshotter) Snapshot() streamlet.RuntimeSnapshot {
	return s.snapshot
}

func TestHandlerRendersTopologyAndJSON(t *testing.T) {
	handler := New(staticSnapshotter{snapshot: streamlet.RuntimeSnapshot{
		Job: streamlet.JobSnapshot{
			Name: "demo",
			Nodes: []streamlet.NodeSnapshot{
				{Name: "source", Kind: streamlet.NodeSource, State: streamlet.StateRunning, In: 2, Out: 2, QueueDepth: 0, Parallelism: 1, QueueSize: 8},
				{Name: "sink", Kind: streamlet.NodeSink, State: streamlet.StateStopped, In: 2, Out: 0, QueueDepth: 0, Parallelism: 1, QueueSize: 8},
			},
			Edges: []streamlet.EdgeSnapshot{{From: "source", To: "sink", Mode: streamlet.EdgeForward}},
		},
		StartedAt: time.Unix(100, 0),
		Running:   true,
	}})

	htmlReq := httptest.NewRequest(http.MethodGet, "/", nil)
	htmlRec := httptest.NewRecorder()
	handler.ServeHTTP(htmlRec, htmlReq)
	if htmlRec.Code != http.StatusOK {
		t.Fatalf("html status = %d", htmlRec.Code)
	}
	body := htmlRec.Body.String()
	if !strings.Contains(body, "demo") || !strings.Contains(body, "source") || !strings.Contains(body, "sink") {
		t.Fatalf("html body missing topology data: %s", body)
	}

	jsonReq := httptest.NewRequest(http.MethodGet, "/api/runtime", nil)
	jsonRec := httptest.NewRecorder()
	handler.ServeHTTP(jsonRec, jsonReq)
	if jsonRec.Code != http.StatusOK {
		t.Fatalf("json status = %d", jsonRec.Code)
	}
	if !strings.Contains(jsonRec.Body.String(), "\"running\": true") {
		t.Fatalf("json body missing runtime status: %s", jsonRec.Body.String())
	}
}
