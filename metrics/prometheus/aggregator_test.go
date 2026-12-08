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
	NewAggregator(AggregatorConfig{Coordinator: coordinator, Service: "agg", Timeout: 100 * time.Millisecond, AllowedHosts: []string{"127.0.0.1"}}).ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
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

// TestAggregatorRefusesBlockedTargets pins the SSRF guard: the instance list is
// registration data, so a metrics_url pointing at the metadata service or a
// loopback port must be refused, not fetched and echoed into /metrics.
func TestAggregatorRefusesBlockedTargets(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("secret_metric 1\n"))
	}))
	defer server.Close()

	coordinator := cluster.NewMemoryCoordinator(time.Minute)
	ctx := context.Background()
	for id, target := range map[string]string{
		"worker-a": server.URL + "/metrics",
		"worker-b": "http://169.254.169.254/latest/meta-data/",
		"worker-c": "file:///etc/passwd",
	} {
		if err := coordinator.Register(ctx, cluster.ServiceInstance{ID: id, Service: "agg", Meta: map[string]string{"metrics_url": target}}); err != nil {
			t.Fatalf("register %s: %v", id, err)
		}
	}

	recorder := httptest.NewRecorder()
	NewAggregator(AggregatorConfig{Coordinator: coordinator, Service: "agg", Timeout: 100 * time.Millisecond}).ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	body := recorder.Body.String()
	if strings.Contains(body, "secret_metric") {
		t.Fatalf("loopback target was scraped: %s", body)
	}
	for _, id := range []string{"worker-a", "worker-b", "worker-c"} {
		want := `streamlet_metrics_scrape_error{service="agg",instance="` + id + `",status="error"} 1`
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q\n%s", want, body)
		}
	}
}

// TestAggregatorBoundsResponseBody pins that one instance cannot exhaust memory
// by answering with an unbounded body.
func TestAggregatorBoundsResponseBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		chunk := strings.Repeat("x", 4096)
		for i := 0; i < 64; i++ {
			_, _ = w.Write([]byte(chunk))
		}
	}))
	defer server.Close()

	coordinator := cluster.NewMemoryCoordinator(time.Minute)
	if err := coordinator.Register(context.Background(), cluster.ServiceInstance{ID: "worker-a", Service: "agg", Meta: map[string]string{"metrics_url": server.URL + "/metrics"}}); err != nil {
		t.Fatalf("register worker-a: %v", err)
	}
	recorder := httptest.NewRecorder()
	NewAggregator(AggregatorConfig{Coordinator: coordinator, Service: "agg", Timeout: time.Second, AllowedHosts: []string{"127.0.0.1"}, MaxBodyBytes: 1024}).ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	body := recorder.Body.String()
	if strings.Contains(body, "xxxx") {
		t.Fatalf("oversized body was forwarded: %d bytes", len(body))
	}
	if !strings.Contains(body, `instance="worker-a",status="error"} 1`) {
		t.Fatalf("expected an error metric for the oversized body:\n%s", body)
	}
}

// TestAggregatorSlowInstanceDoesNotBlockOthers pins that a slow peer is bounded
// by the timeout while the healthy ones still report.
func TestAggregatorSlowInstanceDoesNotBlockOthers(t *testing.T) {
	fast := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("fast_metric 1\n"))
	}))
	defer fast.Close()
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * time.Second)
		_, _ = w.Write([]byte("slow_metric 1\n"))
	}))
	defer slow.Close()

	coordinator := cluster.NewMemoryCoordinator(time.Minute)
	ctx := context.Background()
	if err := coordinator.Register(ctx, cluster.ServiceInstance{ID: "slow", Service: "agg", Meta: map[string]string{"metrics_url": slow.URL + "/metrics"}}); err != nil {
		t.Fatalf("register slow: %v", err)
	}
	if err := coordinator.Register(ctx, cluster.ServiceInstance{ID: "fast", Service: "agg", Meta: map[string]string{"metrics_url": fast.URL + "/metrics"}}); err != nil {
		t.Fatalf("register fast: %v", err)
	}

	recorder := httptest.NewRecorder()
	started := time.Now()
	NewAggregator(AggregatorConfig{Coordinator: coordinator, Service: "agg", Timeout: 200 * time.Millisecond, AllowedHosts: []string{"127.0.0.1"}}).ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	elapsed := time.Since(started)
	body := recorder.Body.String()
	if elapsed > time.Second {
		t.Fatalf("scrape took %s, want it bounded by the per-instance timeout", elapsed)
	}
	if !strings.Contains(body, "fast_metric 1") {
		t.Fatalf("healthy instance missing:\n%s", body)
	}
	if strings.Contains(body, "slow_metric") {
		t.Fatalf("slow instance answered after the timeout:\n%s", body)
	}
	if !strings.Contains(body, `instance="slow",status="error"} 1`) {
		t.Fatalf("expected an error metric for the slow instance:\n%s", body)
	}
}
