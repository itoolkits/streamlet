package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/itoolkits/streamlet/internal/safeurl"
)

// idleSource is a source that stays alive until its context is cancelled.
func idleSource() streamlet.Source {
	return streamlet.NewSource("test-source", func(ctx context.Context, emit func(streamlet.Record) error) error {
		<-ctx.Done()
		return ctx.Err()
	})
}

func discardSink() streamlet.Sink {
	return streamlet.NewSink("capture", func(context.Context, streamlet.Record) error { return nil })
}

// fakeEngine is an engine whose source and sink need nothing external and whose
// connectivity probes are driven by the test.
func fakeEngine(t *testing.T, repo Repository) *Engine {
	t.Helper()
	engine := NewEngine(repo, func(ClusterConfig) streamlet.Source { return idleSource() }, func(ClusterConfig, Rule) streamlet.Sink { return discardSink() })
	engine.probeSource = func(context.Context, ClusterConfig) probeResult { return probeResult{Detail: "broker reachable"} }
	engine.probeSink = func(context.Context, ClusterConfig) probeResult { return probeResult{Detail: "table reachable"} }
	t.Cleanup(func() { _ = engine.Shutdown(context.Background()) })
	return engine
}

func seedCluster(t *testing.T, repo Repository, cluster ClusterConfig) ClusterConfig {
	t.Helper()
	saved, err := repo.SaveCluster(context.Background(), cluster)
	if err != nil {
		t.Fatalf("save cluster %q: %v", cluster.ID, err)
	}
	return saved
}

func seedRule(t *testing.T, repo Repository, rule Rule) Rule {
	t.Helper()
	saved, err := repo.SaveRule(context.Background(), rule)
	if err != nil {
		t.Fatalf("save rule %q: %v", rule.ID, err)
	}
	return saved
}

func decodeBody[T any](t *testing.T, resp *httptest.ResponseRecorder) T {
	t.Helper()
	var value T
	if err := json.Unmarshal(resp.Body.Bytes(), &value); err != nil {
		t.Fatalf("decode response %s: %v", resp.Body.String(), err)
	}
	return value
}

// TestRuleWithoutWindowSizeExplainsWriteMode pins the message for the request
// that used to be answered with `invalid windowSize ""`: an operator who wants
// direct writes has to be told that the field they never filled in is what
// failed, and which other field makes it unnecessary.
func TestRuleWithoutWindowSizeExplainsWriteMode(t *testing.T) {
	repo := NewMemoryRepository()
	seedCluster(t, repo, testCluster())
	app := NewApp(repo, fakeEngine(t, repo)).Routes()
	resp := requestJSON(t, app, http.MethodPost, "/api/rules", `{"clusterID":"cluster-1","name":"raw","metrics":["inbps"]}`)
	if resp.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400, body = %s", resp.Code, resp.Body.String())
	}
	body := resp.Body.String()
	if !strings.Contains(body, "windowSize is required") || !strings.Contains(body, "writeMode") {
		t.Fatalf("message does not explain the field: %s", body)
	}
	// A malformed value still gets the generic message, and direct mode still
	// needs no window at all.
	if resp := requestJSON(t, app, http.MethodPost, "/api/rules", `{"clusterID":"cluster-1","name":"bad","metrics":["inbps"],"windowSize":"soon"}`); resp.Code != http.StatusBadRequest ||
		!strings.Contains(resp.Body.String(), "invalid windowSize") {
		t.Fatalf("malformed windowSize = %d %s", resp.Code, resp.Body.String())
	}
	if resp := requestJSON(t, app, http.MethodPost, "/api/rules", `{"clusterID":"cluster-1","name":"raw","metrics":["inbps"],"writeMode":"direct"}`); resp.Code != http.StatusCreated {
		t.Fatalf("direct rule = %d %s", resp.Code, resp.Body.String())
	}
}

// TestBulkRuleChangeRestartsClusterOnce is the reason the bulk endpoint exists:
// saving rules one at a time restarted a running cluster once per rule.
func TestBulkRuleChangeRestartsClusterOnce(t *testing.T) {
	repo := NewMemoryRepository()
	seedCluster(t, repo, testCluster())
	for _, id := range []string{"rule-1", "rule-2", "rule-3"} {
		seedRule(t, repo, testRule(id, "cluster-1"))
	}
	var sinks atomic.Int64
	engine := NewEngine(repo, func(ClusterConfig) streamlet.Source { return idleSource() }, func(ClusterConfig, Rule) streamlet.Sink {
		sinks.Add(1)
		return discardSink()
	})
	engine.probeSource = func(context.Context, ClusterConfig) probeResult { return probeResult{} }
	engine.probeSink = func(context.Context, ClusterConfig) probeResult { return probeResult{} }
	t.Cleanup(func() { _ = engine.Shutdown(context.Background()) })
	app := NewApp(repo, engine).Routes()

	if resp := requestJSON(t, app, http.MethodPost, "/api/clusters/cluster-1/start", ""); resp.Code != http.StatusOK {
		t.Fatalf("start = %d %s", resp.Code, resp.Body.String())
	}
	if got := sinks.Load(); got != 3 {
		t.Fatalf("sink factories after start = %d, want 3", got)
	}

	// Two of three rules change, one id does not exist: the batch applies what
	// it can, reports the rest, and restarts the cluster exactly once.
	resp := requestJSON(t, app, http.MethodPost, "/api/rules/bulk", `{"ids":["rule-1","rule-2","rule-missing"],"action":"disable"}`)
	if resp.Code != http.StatusOK {
		t.Fatalf("bulk disable = %d %s", resp.Code, resp.Body.String())
	}
	got := decodeBody[rulesBulkResponse](t, resp)
	if got.Changed != 2 || len(got.Failed) != 1 || got.Failed[0].ID != "rule-missing" {
		t.Fatalf("unexpected bulk result: %+v", got)
	}
	if len(got.Restarted) != 1 || got.Restarted[0] != "cluster-1" {
		t.Fatalf("restarted = %v, want one restart of cluster-1", got.Restarted)
	}
	if n := sinks.Load(); n != 4 {
		t.Fatalf("sink factories after bulk disable = %d, want 4 (one restart with one rule left enabled; per-rule saves would be 5)", n)
	}
	for _, id := range []string{"rule-1", "rule-2"} {
		rule, err := repo.GetRule(context.Background(), id)
		if err != nil || rule.Enabled {
			t.Fatalf("rule %s = %+v, %v; want disabled", id, rule, err)
		}
	}

	// A rule that is already in the requested state changes nothing and must not
	// restart the cluster again.
	resp = requestJSON(t, app, http.MethodPost, "/api/rules/bulk", `{"ids":["rule-1"],"action":"disable"}`)
	if got := decodeBody[rulesBulkResponse](t, resp); got.Changed != 0 || len(got.Restarted) != 0 {
		t.Fatalf("no-op bulk = %+v, want nothing changed and no restart", got)
	}
	if n := sinks.Load(); n != 4 {
		t.Fatalf("sink factories after no-op = %d, want 4", n)
	}

	// Deleting the last enabled rule leaves the cluster with none; the restart
	// fails for that reason and the batch says so instead of reporting success.
	resp = requestJSON(t, app, http.MethodPost, "/api/rules/bulk", `{"ids":["rule-1","rule-2"],"action":"enable"}`)
	if got := decodeBody[rulesBulkResponse](t, resp); got.Changed != 2 || len(got.Restarted) != 1 {
		t.Fatalf("bulk enable = %+v", got)
	}
	if n := sinks.Load(); n != 7 {
		t.Fatalf("sink factories after bulk enable = %d, want 7", n)
	}
	resp = requestJSON(t, app, http.MethodPost, "/api/rules/bulk", `{"ids":["rule-1","rule-2","rule-3"],"action":"delete"}`)
	got = decodeBody[rulesBulkResponse](t, resp)
	if got.Changed != 3 {
		t.Fatalf("bulk delete = %+v", got)
	}
	if len(got.RestartErrors) != 1 || !strings.Contains(got.RestartErrors["cluster-1"], "no enabled rules") {
		t.Fatalf("restart errors = %v, want the empty-cluster reason", got.RestartErrors)
	}
}

func TestBulkRequestValidation(t *testing.T) {
	repo := NewMemoryRepository()
	app := NewApp(repo, fakeEngine(t, repo)).Routes()
	cases := []struct {
		path string
		body string
	}{
		{"/api/rules/bulk", `{"ids":[],"action":"enable"}`},
		{"/api/rules/bulk", `{"ids":["a b"],"action":"enable"}`},
		{"/api/rules/bulk", `{"ids":["rule-1"],"action":"archive"}`},
		{"/api/rules/bulk", `{"action":"enable"}`},
		{"/api/clusters/bulk", `{"ids":["cluster-1"],"action":"restart"}`},
		{"/api/clusters/bulk", `{"ids":[],"action":"start"}`},
	}
	for _, tc := range cases {
		if resp := requestJSON(t, app, http.MethodPost, tc.path, tc.body); resp.Code != http.StatusBadRequest {
			t.Fatalf("POST %s %s = %d, want 400", tc.path, tc.body, resp.Code)
		}
	}
	many := make([]string, maxBulkIDs+1)
	for i := range many {
		many[i] = fmt.Sprintf("rule-%d", i)
	}
	body, _ := json.Marshal(bulkRequest{IDs: many, Action: "enable"})
	if resp := requestJSON(t, app, http.MethodPost, "/api/rules/bulk", string(body)); resp.Code != http.StatusBadRequest {
		t.Fatalf("oversized bulk = %d, want 400", resp.Code)
	}
}

// TestBulkClusterStartStopReportsEachCluster pins that one cluster's ordinary
// refusal (no enabled rule) does not stop the others, and that stopping a
// cluster that was never running is the requested end state, not a failure.
func TestBulkClusterStartStopReportsEachCluster(t *testing.T) {
	repo := NewMemoryRepository()
	seedCluster(t, repo, testCluster())
	empty := testCluster()
	empty.ID = "cluster-2"
	empty.Name = "empty"
	seedCluster(t, repo, empty)
	seedRule(t, repo, testRule("rule-1", "cluster-1"))
	app := NewApp(repo, fakeEngine(t, repo)).Routes()

	resp := requestJSON(t, app, http.MethodPost, "/api/clusters/bulk", `{"ids":["cluster-1","cluster-2"],"action":"start"}`)
	if resp.Code != http.StatusOK {
		t.Fatalf("bulk start = %d %s", resp.Code, resp.Body.String())
	}
	got := decodeBody[clustersBulkResponse](t, resp)
	if len(got.Results) != 2 || !got.Results[0].OK || got.Results[0].Status != "started" {
		t.Fatalf("cluster-1 result = %+v", got.Results)
	}
	if got.Results[1].OK || !strings.Contains(got.Results[1].Error, "no enabled rules") {
		t.Fatalf("cluster-2 result = %+v, want the no-rules reason", got.Results[1])
	}

	resp = requestJSON(t, app, http.MethodPost, "/api/clusters/bulk", `{"ids":["cluster-1","cluster-2"],"action":"stop"}`)
	got = decodeBody[clustersBulkResponse](t, resp)
	if !got.Results[0].OK || got.Results[0].Status != "stopped" || !got.Results[1].OK || got.Results[1].Status != "not running" {
		t.Fatalf("bulk stop = %+v", got)
	}
}

// TestAuditRecordsMutationsAndDenials pins what the operation log is for: after
// a refresh the page can still show who changed what, and an attempt that was
// rejected for want of a token is recorded too.
func TestAuditRecordsMutationsAndDenials(t *testing.T) {
	repo := NewMemoryRepository()
	app := NewApp(repo, fakeEngine(t, repo), WithSecurity(SecurityOptions{AuthToken: "secret"})).Routes()
	clusterBody := `{"id":"cluster-1","name":"prod","kafkaBrokers":["127.0.0.1:9092"],"kafkaTopics":["metric-test-1"],"kafkaConsumerGroup":"streamlet","dorisFEURL":"http://doris","dorisDatabase":"ods","dorisTable":"metrics","enabled":true}`

	if resp := requestJSON(t, app, http.MethodPost, "/api/clusters", clusterBody); resp.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated create = %d, want 401", resp.Code)
	}
	authorized := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer secret")
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		app.ServeHTTP(rec, req)
		return rec
	}
	if resp := authorized(http.MethodPost, "/api/clusters", clusterBody); resp.Code != http.StatusCreated {
		t.Fatalf("create = %d %s", resp.Code, resp.Body.String())
	}
	if resp := authorized(http.MethodDelete, "/api/clusters/cluster-1", ""); resp.Code != http.StatusOK {
		t.Fatalf("delete = %d %s", resp.Code, resp.Body.String())
	}
	// Reads are not state changes and must not fill the log.
	if resp := authorized(http.MethodGet, "/api/clusters", ""); resp.Code != http.StatusOK {
		t.Fatalf("list = %d", resp.Code)
	}

	resp := authorized(http.MethodGet, "/api/audit?limit=10", "")
	if resp.Code != http.StatusOK {
		t.Fatalf("audit = %d %s", resp.Code, resp.Body.String())
	}
	payload := decodeBody[struct {
		Entries  []AuditEntry `json:"entries"`
		Capacity int          `json:"capacity"`
	}](t, resp)
	if len(payload.Entries) != 3 {
		t.Fatalf("entries = %+v, want three", payload.Entries)
	}
	newest := payload.Entries[0]
	if newest.Action != "cluster.delete" || newest.Target != "cluster-1" || !newest.OK || newest.Status != http.StatusOK {
		t.Fatalf("newest entry = %+v", newest)
	}
	if payload.Entries[1].Action != "cluster.create" || !payload.Entries[1].OK {
		t.Fatalf("create entry = %+v", payload.Entries[1])
	}
	denied := payload.Entries[2]
	if denied.OK || denied.Status != http.StatusUnauthorized || denied.RemoteAddr != "192.0.2.1" {
		t.Fatalf("denied entry = %+v", denied)
	}
	if resp := authorized(http.MethodGet, "/api/audit?limit=0", ""); resp.Code != http.StatusBadRequest {
		t.Fatalf("limit=0 = %d, want 400", resp.Code)
	}
}

func TestAuditActionNaming(t *testing.T) {
	cases := []struct {
		method, path, action, target string
	}{
		{http.MethodPost, "/api/clusters", "cluster.create", ""},
		{http.MethodPost, "/api/clusters/c1/start", "cluster.start", "c1"},
		{http.MethodPost, "/api/clusters/c1/stop", "cluster.stop", "c1"},
		{http.MethodPost, "/api/clusters/c1/restart", "cluster.restart", "c1"},
		{http.MethodPost, "/api/clusters/c1/test", "cluster.test", "c1"},
		{http.MethodPost, "/api/clusters/test", "cluster.test", ""},
		{http.MethodPost, "/api/clusters/bulk", "cluster.bulk", ""},
		{http.MethodPut, "/api/clusters/c1", "cluster.update", "c1"},
		{http.MethodDelete, "/api/clusters/c1", "cluster.delete", "c1"},
		{http.MethodPost, "/api/rules", "rule.create", ""},
		{http.MethodPut, "/api/rules/r1", "rule.update", "r1"},
		{http.MethodDelete, "/api/rules/r1", "rule.delete", "r1"},
		{http.MethodPost, "/api/rules/bulk", "rule.bulk", ""},
		{http.MethodPost, "/api/clusters/c1/explode", "POST /api/clusters/c1/explode", ""},
	}
	for _, tc := range cases {
		action, target := auditAction(tc.method, tc.path)
		if action != tc.action || target != tc.target {
			t.Fatalf("auditAction(%s %s) = %q, %q; want %q, %q", tc.method, tc.path, action, target, tc.action, tc.target)
		}
	}
}

// TestConnectionTestChecksUnsavedConfig pins the "test before you save" path:
// the probes see the configuration from the request, an omitted password means
// the stored one, and an invalid configuration never reaches a probe.
func TestConnectionTestChecksUnsavedConfig(t *testing.T) {
	repo := NewMemoryRepository()
	engine := fakeEngine(t, repo)
	var seen atomic.Pointer[ClusterConfig]
	engine.probeSink = func(_ context.Context, cluster ClusterConfig) probeResult {
		seen.Store(&cluster)
		return probeResult{Err: errors.New("dial tcp 10.0.0.9:8030: connect: connection refused")}
	}
	application := NewApp(repo, engine)
	app := application.Routes()
	seedCluster(t, repo, ClusterConfig{ID: "cluster-1", Name: "prod", KafkaBrokers: []string{"127.0.0.1:9092"}, KafkaTopics: []string{"t"}, KafkaConsumerGroup: "g", DorisFEURL: "http://doris", DorisDatabase: "ods", DorisTable: "metrics", DorisUser: "root", DorisPassword: "s3cr3t", Enabled: true})

	body := `{"id":"cluster-1","name":"prod","kafkaBrokers":["127.0.0.1:9092"],"kafkaTopics":["t"],"kafkaConsumerGroup":"g","dorisFEURL":"http://doris","dorisDatabase":"ods","dorisTable":"metrics","dorisUser":"root","enabled":true}`
	resp := requestJSON(t, app, http.MethodPost, "/api/clusters/test", body)
	if resp.Code != http.StatusOK {
		t.Fatalf("test = %d %s", resp.Code, resp.Body.String())
	}
	health := decodeBody[ClusterHealth](t, resp)
	if !health.Kafka.OK || health.Kafka.Detail == "" {
		t.Fatalf("kafka health = %+v", health.Kafka)
	}
	if health.Doris.OK || !strings.Contains(health.Doris.Error, "connection refused") {
		t.Fatalf("doris health = %+v", health.Doris)
	}
	if health.Doris.LastSuccess.IsZero() != true {
		t.Fatalf("a failed one-off test must not report a last success: %+v", health.Doris)
	}
	if got := seen.Load(); got == nil || got.DorisPassword != "s3cr3t" {
		t.Fatalf("probe saw %+v, want the stored password", got)
	}

	if resp := requestJSON(t, app, http.MethodPost, "/api/clusters/test", `{"name":"prod"}`); resp.Code != http.StatusBadRequest {
		t.Fatalf("incomplete config = %d, want 400", resp.Code)
	}
	if resp := requestJSON(t, app, http.MethodPost, "/api/clusters/cluster-1/test", ""); resp.Code != http.StatusOK {
		t.Fatalf("stored test = %d %s", resp.Code, resp.Body.String())
	}
	if resp := requestJSON(t, app, http.MethodPost, "/api/clusters/missing/test", ""); resp.Code != http.StatusNotFound {
		t.Fatalf("missing cluster test = %d, want 404", resp.Code)
	}
	// The probe must not have run for the rejected configuration: only the two
	// accepted requests above reached it.
	if n := len(application.audit.recent(0)); n != 4 {
		t.Fatalf("audit entries = %d, want 4", n)
	}
}

// TestHealthDistinguishesUnreachableFromIdle is the core of the first finding:
// a runtime whose Kafka is unreachable keeps reporting "running" with zero
// traffic, which is indistinguishable from a healthy idle cluster.
func TestHealthDistinguishesUnreachableFromIdle(t *testing.T) {
	repo := NewMemoryRepository()
	seedCluster(t, repo, testCluster())
	seedRule(t, repo, testRule("rule-1", "cluster-1"))
	engine := fakeEngine(t, repo)
	engine.probeSource = func(context.Context, ClusterConfig) probeResult {
		return probeResult{Err: errors.New("dial tcp 127.0.0.1:1: connect: connection refused")}
	}
	app := NewApp(repo, engine).Routes()
	if resp := requestJSON(t, app, http.MethodPost, "/api/clusters/cluster-1/start", ""); resp.Code != http.StatusOK {
		t.Fatalf("start = %d %s", resp.Code, resp.Body.String())
	}

	var detail RuntimeDetail
	deadline := time.Now().Add(2 * time.Second)
	for {
		resp := requestJSON(t, app, http.MethodGet, "/api/clusters/cluster-1/runtime/detail", "")
		if resp.Code != http.StatusOK {
			t.Fatalf("detail = %d %s", resp.Code, resp.Body.String())
		}
		detail = decodeBody[RuntimeDetail](t, resp)
		if detail.Health != nil && !detail.Health.Kafka.CheckedAt.IsZero() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("health was never probed")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !detail.Running {
		t.Fatal("runtime should still be running")
	}
	if detail.Health.Kafka.OK || !strings.Contains(detail.Health.Kafka.Error, "connection refused") {
		t.Fatalf("kafka health = %+v, want the dial failure", detail.Health.Kafka)
	}
	if !detail.Health.Doris.OK || detail.Health.Doris.LastSuccess.IsZero() {
		t.Fatalf("doris health = %+v, want reachable with a last success", detail.Health.Doris)
	}

	summaries := decodeBody[[]RuntimeSummary](t, requestJSON(t, app, http.MethodGet, "/api/runtime", ""))
	if len(summaries) != 1 || summaries[0].Health == nil || summaries[0].Health.Kafka.OK {
		t.Fatalf("summary health = %+v", summaries)
	}

	if resp := requestJSON(t, app, http.MethodPost, "/api/clusters/cluster-1/stop", ""); resp.Code != http.StatusOK {
		t.Fatalf("stop = %d", resp.Code)
	}
	stopped := decodeBody[RuntimeDetail](t, requestJSON(t, app, http.MethodGet, "/api/clusters/cluster-1/runtime/detail", ""))
	if stopped.Health != nil {
		t.Fatalf("a stopped cluster has no live health: %+v", stopped.Health)
	}
}

// TestTrafficHistorySurvivesThePage pins the server-side history: the chart is
// built from samples the engine keeps, so a refresh or a second browser starts
// with the last ten minutes instead of an empty chart.
func TestTrafficHistorySurvivesThePage(t *testing.T) {
	repo := NewMemoryRepository()
	seedCluster(t, repo, testCluster())
	seedRule(t, repo, testRule("rule-1", "cluster-1"))
	engine := NewEngine(repo, func(ClusterConfig) streamlet.Source {
		return streamlet.NewSource("test-source", func(ctx context.Context, emit func(streamlet.Record) error) error {
			ticker := time.NewTicker(2 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-ticker.C:
					envelope := MetricEnvelope{Topic: "metric-test-1", Svc: "ip-metric", Data: []MetricPoint{
						{Time: "2023-01-01 12:00:00", Tag: map[string]string{"tag1": "ip"}, Metric: map[string]float64{"inbps": 1}},
						{Time: "2023-01-01 12:00:01", Tag: map[string]string{"tag1": "ip"}, Metric: map[string]float64{"inbps": 2}},
					}}
					if err := emit(streamlet.Data("env", envelope)); err != nil {
						return err
					}
				}
			}
		})
	}, func(ClusterConfig, Rule) streamlet.Sink { return discardSink() })
	engine.probeSource = func(context.Context, ClusterConfig) probeResult { return probeResult{} }
	engine.probeSink = func(context.Context, ClusterConfig) probeResult { return probeResult{} }
	engine.sampleInterval = 20 * time.Millisecond
	t.Cleanup(func() { _ = engine.Shutdown(context.Background()) })
	app := NewApp(repo, engine).Routes()

	if resp := requestJSON(t, app, http.MethodPost, "/api/clusters/cluster-1/start", ""); resp.Code != http.StatusOK {
		t.Fatalf("start = %d %s", resp.Code, resp.Body.String())
	}
	var samples []TrafficSample
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(30 * time.Millisecond)
		resp := requestJSON(t, app, http.MethodGet, "/api/clusters/cluster-1/runtime/history", "")
		if resp.Code != http.StatusOK {
			t.Fatalf("history = %d %s", resp.Code, resp.Body.String())
		}
		samples = decodeBody[struct {
			Samples []TrafficSample `json:"samples"`
		}](t, resp).Samples
		if len(samples) >= 3 && samples[len(samples)-1].In > 0 {
			break
		}
	}
	if len(samples) < 3 {
		t.Fatalf("samples = %+v, want at least three", samples)
	}
	last := samples[len(samples)-1]
	if !last.Running || last.In <= 0 || last.Mid <= 0 {
		t.Fatalf("last sample = %+v, want running with inbound messages and points", last)
	}
	// Two points per message: Mid is the expanded point rate, In the message rate.
	if last.Mid < last.In {
		t.Fatalf("point rate %v is below the message rate %v", last.Mid, last.In)
	}
	for i := 1; i < len(samples); i++ {
		if samples[i].T.Before(samples[i-1].T) {
			t.Fatalf("samples are not ordered oldest first: %+v", samples)
		}
	}

	if resp := requestJSON(t, app, http.MethodPost, "/api/clusters/cluster-1/stop", ""); resp.Code != http.StatusOK {
		t.Fatalf("stop = %d", resp.Code)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
		samples = decodeBody[struct {
			Samples []TrafficSample `json:"samples"`
		}](t, requestJSON(t, app, http.MethodGet, "/api/clusters/cluster-1/runtime/history", "")).Samples
		if len(samples) > 0 && !samples[len(samples)-1].Running {
			break
		}
	}
	if len(samples) == 0 || samples[len(samples)-1].Running {
		t.Fatalf("history does not end with a stopped sample: %+v", samples)
	}
	if resp := requestJSON(t, app, http.MethodGet, "/api/clusters/missing/runtime/history", ""); resp.Code != http.StatusNotFound {
		t.Fatalf("history of a missing cluster = %d, want 404", resp.Code)
	}
}

func TestTrafficCounters(t *testing.T) {
	snapshot := streamlet.RuntimeSnapshot{Job: streamlet.JobSnapshot{
		Nodes: []streamlet.NodeSnapshot{
			{Name: "kafka", Kind: streamlet.NodeSource, In: 0, Out: 10, Errors: 1},
			{Name: "expand", Kind: streamlet.NodeProcessor, In: 10, Out: 25, Errors: 2},
			{Name: "match", Kind: streamlet.NodeProcessor, In: 25, Out: 4},
			{Name: "doris", Kind: streamlet.NodeSink, In: 4, Out: 3},
		},
		Edges: []streamlet.EdgeSnapshot{
			{From: "kafka", To: "expand"},
			{From: "expand", To: "match"},
			{From: "match", To: "doris"},
		},
	}}
	got := trafficCounters(snapshot)
	want := TrafficCounters{In: 10, Mid: 25, Out: 3, Errors: 3}
	if got != want {
		t.Fatalf("trafficCounters = %+v, want %+v", got, want)
	}
}

func TestTrafficRingRatesAndStop(t *testing.T) {
	ring := &trafficRing{}
	start := time.Unix(1000, 0)
	ring.add(start, true, TrafficCounters{In: 100})
	ring.add(start.Add(5*time.Second), true, TrafficCounters{In: 150, Out: 20})
	ring.add(start.Add(10*time.Second), true, TrafficCounters{In: 150, Out: 30})
	ring.add(start.Add(15*time.Second), false, TrafficCounters{})
	ring.add(start.Add(20*time.Second), false, TrafficCounters{})
	if len(ring.samples) != 4 {
		t.Fatalf("samples = %+v, want four (one per running tick plus one stop marker)", ring.samples)
	}
	if ring.samples[0].In != 0 {
		t.Fatalf("first sample has no baseline and must be zero: %+v", ring.samples[0])
	}
	if ring.samples[1].In != 10 || ring.samples[1].Out != 4 {
		t.Fatalf("second sample = %+v, want 10/s in and 4/s out", ring.samples[1])
	}
	if ring.samples[2].In != 0 || ring.samples[2].Out != 2 {
		t.Fatalf("third sample = %+v, want 0/s in and 2/s out", ring.samples[2])
	}
	if ring.samples[3].Running {
		t.Fatalf("stop marker = %+v", ring.samples[3])
	}
	for i := 0; i < trafficCapacity+10; i++ {
		ring.add(start.Add(time.Duration(30+i)*time.Second), true, TrafficCounters{})
	}
	if len(ring.samples) != trafficCapacity {
		t.Fatalf("ring holds %d samples, want %d", len(ring.samples), trafficCapacity)
	}
}

// TestConnectionFailureClassification pins which errors are reported as a
// connectivity problem. Only typed errors qualify: a storage layer that returns
// the same text as a plain string must keep the generic answer, because that
// text can carry a DSN or an internal address.
func TestConnectionFailureClassification(t *testing.T) {
	dialErr := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	cases := []struct {
		name   string
		err    error
		reason string
	}{
		{"dial refused", dialErr, "connection refused"},
		{"wrapped", fmt.Errorf("start cluster: %w", dialErr), "connection refused"},
		{"dns", &net.DNSError{Err: "no such host", Name: "kafka"}, "host could not be resolved"},
		{"timeout", &net.OpError{Op: "read", Err: os.ErrDeadlineExceeded}, "timed out"},
		{"plain text", errors.New(internalDetail), ""},
		{"nil", nil, ""},
	}
	for _, tc := range cases {
		reason, ok := connectionFailure(tc.err)
		if ok != (tc.reason != "") || reason != tc.reason {
			t.Fatalf("%s: connectionFailure = %q, %v; want %q", tc.name, reason, ok, tc.reason)
		}
	}

	rec := httptest.NewRecorder()
	writeEngineError(rec, dialErr)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("dial failure status = %d, want 502", rec.Code)
	}
	if body := rec.Body.String(); !strings.Contains(body, "connection refused") || strings.Contains(body, "10.0.0.5") {
		t.Fatalf("dial failure body = %s", body)
	}
	rec = httptest.NewRecorder()
	writeEngineError(rec, errors.New(internalDetail))
	if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "internal error") {
		t.Fatalf("plain failure = %d %s, want 500 internal error", rec.Code, rec.Body.String())
	}
}

// TestPipelineErrorNamesTheEndpoint pins the prefix that turns a raw connector
// error into something an operator can act on.
func TestPipelineErrorNamesTheEndpoint(t *testing.T) {
	snapshot := streamlet.RuntimeSnapshot{Job: streamlet.JobSnapshot{Nodes: []streamlet.NodeSnapshot{
		{Name: "kafka", Kind: streamlet.NodeSource},
		{Name: "doris-rule-1", Kind: streamlet.NodeSink, LastError: "connection refused"},
	}}}
	if got := pipelineErrorText(snapshot, "connection refused"); got != "doris: connection refused" {
		t.Fatalf("pipelineErrorText = %q", got)
	}
	if got := pipelineErrorText(snapshot, ""); got != "" {
		t.Fatalf("empty error = %q", got)
	}
	snapshot.Job.Nodes[1].LastError = ""
	snapshot.Job.Nodes[0].LastError = "no route to host"
	if got := pipelineErrorText(snapshot, "no route to host"); got != "kafka: no route to host" {
		t.Fatalf("source attribution = %q", got)
	}
}

// TestProbeDoris checks the Doris probe against a stand-in FE: a valid schema
// answer is reachable, bad credentials and a non-JSON body are not, and the
// configured password is the one that is sent.
func TestProbeDoris(t *testing.T) {
	var gotUser, gotPassword, gotPath string
	var status atomic.Int64
	var body atomic.Pointer[string]
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUser, gotPassword, _ = r.BasicAuth()
		gotPath = r.URL.Path
		code := int(status.Load())
		w.WriteHeader(code)
		if text := body.Load(); text != nil {
			_, _ = w.Write([]byte(*text))
		}
	}))
	defer server.Close()

	previousPolicy := dorisURLPolicy
	dorisURLPolicy = safeurl.Policy{AllowPrivate: true, AllowedHosts: []string{"127.0.0.1"}}
	dorisClientOnce = sync.Once{}
	t.Cleanup(func() {
		dorisURLPolicy = previousPolicy
		dorisClientOnce = sync.Once{}
	})

	cluster := ClusterConfig{DorisFEURL: server.URL, DorisDatabase: "ods", DorisTable: "metrics", DorisUser: "root", DorisPassword: "s3cr3t"}
	ok := `{"msg":"success","code":0,"data":{}}`
	body.Store(&ok)
	status.Store(http.StatusOK)
	if result := probeDoris(t.Context(), cluster); result.Err != nil {
		t.Fatalf("healthy probe: %v", result.Err)
	}
	if gotUser != "root" || gotPassword != "s3cr3t" || gotPath != "/api/ods/metrics/_schema" {
		t.Fatalf("probe sent user=%q password=%q path=%q", gotUser, gotPassword, gotPath)
	}

	status.Store(http.StatusUnauthorized)
	if result := probeDoris(t.Context(), cluster); result.Err == nil || !strings.Contains(result.Err.Error(), "credentials") {
		t.Fatalf("401 probe = %+v", result.Err)
	}
	status.Store(http.StatusOK)
	html := "<html>proxy</html>"
	body.Store(&html)
	if result := probeDoris(t.Context(), cluster); result.Err == nil || !strings.Contains(result.Err.Error(), "non-JSON") {
		t.Fatalf("html probe = %+v", result.Err)
	}
	missing := `{"status":1,"msg":"table not found"}`
	body.Store(&missing)
	if result := probeDoris(t.Context(), cluster); result.Err == nil || !strings.Contains(result.Err.Error(), "table not found") {
		t.Fatalf("missing table probe = %+v", result.Err)
	}
	if result := probeDoris(t.Context(), ClusterConfig{DorisFEURL: server.URL}); result.Err == nil {
		t.Fatal("incomplete configuration must fail")
	}
}

func TestProbeKafkaReportsUnreachableBroker(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if result := probeKafka(ctx, ClusterConfig{KafkaBrokers: []string{"127.0.0.1:1"}, KafkaTopics: []string{"t"}}); result.Err == nil {
		t.Fatal("an unreachable broker must fail the probe")
	}
	if result := probeKafka(ctx, ClusterConfig{KafkaTopics: []string{"t"}}); result.Err == nil {
		t.Fatal("a configuration without brokers must fail the probe")
	}
}

func TestProbeTextIsOneShortLine(t *testing.T) {
	long := strings.Repeat("x", maxProbeDetail*2)
	got := probeText("line one\nline two\twith   spaces\r\n" + long)
	if strings.ContainsAny(got, "\n\r\t") || len([]rune(got)) > maxProbeDetail+1 {
		t.Fatalf("probeText = %q", got)
	}
	if !strings.Contains(got, "line one line two with spaces") {
		t.Fatalf("probeText did not collapse whitespace: %q", got)
	}
}
