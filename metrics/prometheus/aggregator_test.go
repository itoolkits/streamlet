package prometheus

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/itoolkits/streamlet/cluster"
)

func TestAggregatorScrapesDiscoveredInstances(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("peer_metric{instance=\"worker-a\"} 1\n"))
	}))
	defer server.Close()

	coordinator := cluster.NewMemoryCoordinator(time.Minute)
	if err := coordinator.Register(context.Background(), cluster.ServiceInstance{ID: "worker-a", Service: "agg", Meta: map[string]string{"metrics_url": server.URL + "/metrics"}}); err != nil {
		t.Fatalf("register worker-a: %v", err)
	}
	if err := coordinator.Register(context.Background(), cluster.ServiceInstance{ID: "worker-b", Service: "agg", Address: "127.0.0.1:1"}); err != nil {
		t.Fatalf("register worker-b: %v", err)
	}

	recorder := httptest.NewRecorder()
	NewAggregator(AggregatorConfig{Coordinator: coordinator, Service: "agg", Timeout: 100 * time.Millisecond}).ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	body := recorder.Body.String()

	containsAll(t, body,
		`peer_metric{instance="worker-a"} 1`,
		`streamlet_metrics_scrape_error{service="agg",instance="worker-a",status="success"} 0`,
		`streamlet_metrics_scrape_error{service="agg",instance="worker-b",status="error"} 1`,
	)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d body = %s", recorder.Code, body)
	}
	if strings.Contains(body, "worker-c") {
		t.Fatalf("unexpected instance in body: %s", body)
	}
}
