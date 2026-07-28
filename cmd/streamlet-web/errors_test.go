package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

// internalDetail stands in for the kind of text a storage failure carries: a DSN,
// a host and a port. None of it may reach an HTTP client.
const internalDetail = "dial tcp 10.0.0.5:3306: connection refused"

// failingRepository makes every read fail the way a dead MySQL does, so the
// status mapping and the redaction of internal text can be asserted.
type failingRepository struct {
	Repository
	err error
}

func (r failingRepository) ListClusters(context.Context) ([]ClusterConfig, error) {
	return nil, r.err
}

func (r failingRepository) GetCluster(context.Context, string) (ClusterConfig, error) {
	return ClusterConfig{}, r.err
}

// TestStorageFailureIsFiveHundredWithoutInternalText pins the mapping that used to
// answer "400 dial tcp ...": a storage fault is a server fault, and its message
// stays in the log.
func TestStorageFailureIsFiveHundredWithoutInternalText(t *testing.T) {
	repo := failingRepository{Repository: NewMemoryRepository(), err: errors.New(internalDetail)}
	app := NewApp(repo, NewEngine(repo, nil, nil)).Routes()
	for _, path := range []string{"/api/clusters", "/api/clusters/cluster-1", "/api/runtime"} {
		resp := requestJSON(t, app, http.MethodGet, path, "")
		if resp.Code != http.StatusInternalServerError {
			t.Fatalf("GET %s = %d, want 500", path, resp.Code)
		}
		if body := resp.Body.String(); strings.Contains(body, internalDetail) {
			t.Fatalf("GET %s leaked internal error: %s", path, body)
		}
		assertErrorMessage(t, resp, "internal error")
	}
}

// TestValidationFailureKeepsItsMessage is the other half: errors the caller can
// act on must stay actionable instead of collapsing into "internal error".
func TestValidationFailureKeepsItsMessage(t *testing.T) {
	repo := NewMemoryRepository()
	app := NewApp(repo, NewEngine(repo, nil, nil)).Routes()
	resp := requestJSON(t, app, http.MethodPost, "/api/clusters", `{"name":"prod"}`)
	if resp.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.Code)
	}
	if body := resp.Body.String(); !strings.Contains(body, "kafka broker") {
		t.Fatalf("validation message lost: %s", body)
	}
}

// TestMissingClusterIsNotFound keeps ErrNotFound on 404 after the remapping.
func TestMissingClusterIsNotFound(t *testing.T) {
	repo := NewMemoryRepository()
	app := NewApp(repo, NewEngine(repo, nil, nil)).Routes()
	if resp := requestJSON(t, app, http.MethodGet, "/api/clusters/cluster-404", ""); resp.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", resp.Code)
	}
}

// TestStartDisabledClusterIsBadRequest covers the lifecycle mapping: "disabled"
// and "no enabled rules" are caller mistakes, a broken repository behind the same
// call is not.
func TestStartDisabledClusterIsBadRequest(t *testing.T) {
	repo := NewMemoryRepository()
	cluster := testCluster()
	cluster.Enabled = false
	if _, err := repo.SaveCluster(t.Context(), cluster); err != nil {
		t.Fatalf("save cluster: %v", err)
	}
	app := NewApp(repo, NewEngine(repo, nil, nil)).Routes()
	resp := requestJSON(t, app, http.MethodPost, "/api/clusters/cluster-1/start", "")
	if resp.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400, body = %s", resp.Code, resp.Body.String())
	}
	if body := resp.Body.String(); !strings.Contains(body, "disabled") {
		t.Fatalf("start error lost its reason: %s", body)
	}
}

// TestRestartFailureIsReportedNotSwallowed pins the bug this task exists for: the
// config was stored, the restart failed, and the API still answered a bare 200 —
// leaving the cluster running the previous rules with nothing in the response to
// say so.
func TestRestartFailureIsReportedNotSwallowed(t *testing.T) {
	repo := NewMemoryRepository()
	cluster := testCluster()
	if _, err := repo.SaveCluster(t.Context(), cluster); err != nil {
		t.Fatalf("save cluster: %v", err)
	}
	if _, err := repo.SaveRule(t.Context(), testRule("rule-1", cluster.ID)); err != nil {
		t.Fatalf("save rule: %v", err)
	}
	engine := NewEngine(repo, blockingSource(nil), captureSink())
	if err := engine.StartCluster(t.Context(), cluster.ID); err != nil {
		t.Fatalf("start cluster: %v", err)
	}
	t.Cleanup(func() { _ = engine.Shutdown(context.Background()) })

	app := NewApp(repo, engine).Routes()
	// Disabling a running cluster makes the follow-up start refuse, which is exactly
	// the "saved but not applied" state the response has to disclose.
	body := `{"name":"prod","kafkaBrokers":["127.0.0.1:9092"],"kafkaTopics":["metric-test-1"],"kafkaConsumerGroup":"streamlet","dorisFEURL":"http://doris","dorisDatabase":"ods","dorisTable":"metrics","dorisFormat":"json","enabled":false}`
	resp := requestJSON(t, app, http.MethodPut, "/api/clusters/cluster-1", body)
	if resp.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", resp.Code, resp.Body.String())
	}
	var response struct {
		ID           string `json:"id"`
		RestartError string `json:"restartError"`
	}
	if err := json.Unmarshal(resp.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if response.ID != "cluster-1" {
		t.Fatalf("response lost the inlined cluster: %s", resp.Body.String())
	}
	if !strings.Contains(response.RestartError, "disabled") {
		t.Fatalf("restartError = %q, want the refused start", response.RestartError)
	}
}

// TestDeleteKeepsConfigWhenStopFails guards the ordering rule: dropping the config
// while the runtime is still draining would orphan a pipeline that Summaries can no
// longer list and nothing can stop.
func TestDeleteKeepsConfigWhenStopFails(t *testing.T) {
	repo := NewMemoryRepository()
	cluster := testCluster()
	if _, err := repo.SaveCluster(t.Context(), cluster); err != nil {
		t.Fatalf("save cluster: %v", err)
	}
	if _, err := repo.SaveRule(t.Context(), testRule("rule-1", cluster.ID)); err != nil {
		t.Fatalf("save rule: %v", err)
	}
	released := make(chan struct{})
	engine := NewEngine(repo, blockingSource(released), captureSink())
	if err := engine.StartCluster(t.Context(), cluster.ID); err != nil {
		t.Fatalf("start cluster: %v", err)
	}
	app := NewApp(repo, engine).Routes()

	// A request context that expires while the source is still draining is what turns
	// the stop into a failure the handler must not ignore.
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	req := httptest.NewRequest(http.MethodDelete, "/api/clusters/cluster-1", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	close(released)

	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409, body = %s", rec.Code, rec.Body.String())
	}
	if _, err := repo.GetCluster(context.Background(), cluster.ID); err != nil {
		t.Fatalf("cluster was deleted despite a failed stop: %v", err)
	}
}

// TestRestartSurvivesClientCancellation pins the detached restart: the config is
// already stored when the browser walks away, so cancelling the request must not
// abandon the running pipeline on the old rules.
func TestRestartSurvivesClientCancellation(t *testing.T) {
	repo := NewMemoryRepository()
	cluster := testCluster()
	if _, err := repo.SaveCluster(t.Context(), cluster); err != nil {
		t.Fatalf("save cluster: %v", err)
	}
	if _, err := repo.SaveRule(t.Context(), testRule("rule-1", cluster.ID)); err != nil {
		t.Fatalf("save rule: %v", err)
	}
	tracker := &sourceTracker{}
	engine := NewEngine(repo, func(ClusterConfig) streamlet.Source {
		return streamlet.NewSource("blocking", func(ctx context.Context, emit func(streamlet.Record) error) error {
			tracker.started.Add(1)
			defer tracker.stopped.Add(1)
			<-ctx.Done()
			return ctx.Err()
		})
	}, captureSink())
	if err := engine.StartCluster(t.Context(), cluster.ID); err != nil {
		t.Fatalf("start cluster: %v", err)
	}
	t.Cleanup(func() { _ = engine.Shutdown(context.Background()) })
	tracker.awaitStarted(t, 1)

	app := NewApp(repo, engine)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := app.restartIfRunning(ctx, cluster.ID); err != nil {
		t.Fatalf("restart with a cancelled request context: %v", err)
	}
	tracker.awaitStarted(t, 2)
	if _, ok := engine.Snapshot(cluster.ID); !ok {
		t.Fatal("cluster is not running after the restart")
	}
}

// blockingSource builds a source that parks until cancelled, then optionally waits
// for release so a stop can be observed timing out.
func blockingSource(released chan struct{}) SourceFactory {
	return func(ClusterConfig) streamlet.Source {
		return streamlet.NewSource("blocking", func(ctx context.Context, emit func(streamlet.Record) error) error {
			<-ctx.Done()
			if released != nil {
				<-released
			}
			return ctx.Err()
		})
	}
}

func captureSink() SinkFactory {
	return func(ClusterConfig, Rule) streamlet.Sink {
		return streamlet.NewSink("capture", func(context.Context, streamlet.Record) error { return nil })
	}
}

func assertErrorMessage(t *testing.T, resp *httptest.ResponseRecorder, want string) {
	t.Helper()
	var payload map[string]string
	if err := json.Unmarshal(resp.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode error payload: %v", err)
	}
	if payload["error"] != want {
		t.Fatalf("error = %q, want %q", payload["error"], want)
	}
}
