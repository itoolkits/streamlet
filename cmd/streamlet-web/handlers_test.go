package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAppClusterAndRuleCRUD(t *testing.T) {
	repo := NewMemoryRepository()
	engine := NewEngine(repo, nil, nil)
	app := NewApp(repo, engine).Routes()

	clusterBody := `{"id":"cluster-1","name":"prod","kafkaBrokers":["127.0.0.1:9092"],"kafkaTopics":["metric-test-1"],"kafkaConsumerGroup":"streamlet","dorisFEURL":"http://doris","dorisDatabase":"ods","dorisTable":"metrics","enabled":true}`
	resp := requestJSON(t, app, http.MethodPost, "/api/clusters", clusterBody)
	if resp.Code != http.StatusCreated {
		t.Fatalf("create cluster status = %d, body = %s", resp.Code, resp.Body.String())
	}
	ruleBody := `{"id":"rule-1","clusterID":"cluster-1","name":"sum inbps","topic":"metric-test-1","service":"ip-metric","metrics":["inbps","outbps"],"tagKeys":["tag1"],"aggregation":"sum","windowType":"tumbling","windowSize":"1m","enabled":true}`
	resp = requestJSON(t, app, http.MethodPost, "/api/rules", ruleBody)
	if resp.Code != http.StatusCreated {
		t.Fatalf("create rule status = %d, body = %s", resp.Code, resp.Body.String())
	}
	resp = requestJSON(t, app, http.MethodGet, "/api/rules?clusterID=cluster-1", "")
	if resp.Code != http.StatusOK {
		t.Fatalf("list rules status = %d", resp.Code)
	}
	var rules []Rule
	if err := json.Unmarshal(resp.Body.Bytes(), &rules); err != nil {
		t.Fatalf("decode rules: %v", err)
	}
	if len(rules) != 1 || rules[0].ID != "rule-1" {
		t.Fatalf("unexpected rules: %+v", rules)
	}
	resp = requestJSON(t, app, http.MethodGet, "/api/runtime", "")
	if resp.Code != http.StatusOK || !strings.Contains(resp.Body.String(), "cluster-1") {
		t.Fatalf("runtime response = %d %s", resp.Code, resp.Body.String())
	}
}

func TestAppRuntimeDetailEndpoint(t *testing.T) {
	repo := NewMemoryRepository()
	cluster := testCluster()
	if _, err := repo.SaveCluster(t.Context(), cluster); err != nil {
		t.Fatalf("save cluster: %v", err)
	}
	app := NewApp(repo, NewEngine(repo, nil, nil)).Routes()
	resp := requestJSON(t, app, http.MethodGet, "/api/clusters/cluster-1/runtime/detail", "")
	if resp.Code != http.StatusOK {
		t.Fatalf("runtime detail status = %d, body = %s", resp.Code, resp.Body.String())
	}
	var detail RuntimeDetail
	if err := json.Unmarshal(resp.Body.Bytes(), &detail); err != nil {
		t.Fatalf("decode runtime detail: %v", err)
	}
	if detail.ClusterID != cluster.ID || detail.Name != cluster.Name {
		t.Fatalf("unexpected runtime detail: %+v", detail)
	}
}

func TestAppAcceptsDirectRule(t *testing.T) {
	repo := NewMemoryRepository()
	cluster := testCluster()
	if _, err := repo.SaveCluster(t.Context(), cluster); err != nil {
		t.Fatalf("save cluster: %v", err)
	}
	app := NewApp(repo, NewEngine(repo, nil, nil)).Routes()
	resp := requestJSON(t, app, http.MethodPost, "/api/rules", `{"clusterID":"cluster-1","name":"raw","metrics":["inbps","outbps"],"tagKeys":["tag1","tag2"],"writeMode":"direct","enabled":true}`)
	if resp.Code != http.StatusCreated {
		t.Fatalf("create direct rule status = %d, body = %s", resp.Code, resp.Body.String())
	}
	var rule Rule
	if err := json.Unmarshal(resp.Body.Bytes(), &rule); err != nil {
		t.Fatalf("decode direct rule: %v", err)
	}
	if rule.writeMode() != "direct" || len(rule.Metrics) != 2 {
		t.Fatalf("unexpected direct rule: %+v", rule)
	}
}

func TestAppRejectsInvalidRule(t *testing.T) {
	repo := NewMemoryRepository()
	cluster := testCluster()
	if _, err := repo.SaveCluster(t.Context(), cluster); err != nil {
		t.Fatalf("save cluster: %v", err)
	}
	app := NewApp(repo, NewEngine(repo, nil, nil)).Routes()
	resp := requestJSON(t, app, http.MethodPost, "/api/rules", `{"clusterID":"cluster-1","name":"bad","metrics":["inbps","outbps"],"aggregation":"median","windowType":"tumbling","windowSize":"1m"}`)
	if resp.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.Code)
	}
}

func requestJSON(t *testing.T, handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	var reader *bytes.Reader
	if body == "" {
		reader = bytes.NewReader(nil)
	} else {
		reader = bytes.NewReader([]byte(body))
	}
	req := httptest.NewRequest(method, path, reader)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

// TestDecodeJSONRejectsTrailingContent pins one JSON document per request:
// "{...}{...}" used to be accepted with the second object silently ignored.
func TestDecodeJSONRejectsTrailingContent(t *testing.T) {
	repo := NewMemoryRepository()
	app := NewApp(repo, NewEngine(repo, nil, nil)).Routes()
	valid := `{"id":"cluster-1","name":"prod","kafkaBrokers":["127.0.0.1:9092"],"kafkaTopics":["metric-test-1"],"kafkaConsumerGroup":"streamlet","dorisFEURL":"http://doris","dorisDatabase":"ods","dorisTable":"metrics","enabled":true}`
	for _, body := range []string{valid + `{"name":"second"}`, valid + ` garbage`, valid + `{}`} {
		resp := requestJSON(t, app, http.MethodPost, "/api/clusters", body)
		if resp.Code != http.StatusBadRequest {
			t.Fatalf("POST %q = %d, want 400", body[len(valid):], resp.Code)
		}
	}
	if resp := requestJSON(t, app, http.MethodPost, "/api/clusters", valid+"\n"); resp.Code != http.StatusCreated {
		t.Fatalf("valid POST = %d, body = %s", resp.Code, resp.Body.String())
	}
}

// TestBodyIDsAreValidated pins that an ID from the body gets the same shape
// check as one from the URL: it is stored, and later used to build URLs.
func TestBodyIDsAreValidated(t *testing.T) {
	repo := NewMemoryRepository()
	cluster := testCluster()
	if _, err := repo.SaveCluster(t.Context(), cluster); err != nil {
		t.Fatalf("save cluster: %v", err)
	}
	app := NewApp(repo, NewEngine(repo, nil, nil)).Routes()

	clusterBody := `{"id":%q,"name":"prod","kafkaBrokers":["127.0.0.1:9092"],"kafkaTopics":["metric-test-1"],"kafkaConsumerGroup":"streamlet","dorisFEURL":"http://doris","dorisDatabase":"ods","dorisTable":"metrics","enabled":true}`
	for _, id := range []string{"a b", "a/b", "a.b", "a\nb", strings.Repeat("x", 129)} {
		resp := requestJSON(t, app, http.MethodPost, "/api/clusters", fmt.Sprintf(clusterBody, id))
		if resp.Code != http.StatusBadRequest {
			t.Fatalf("POST cluster with id %q = %d, want 400", id, resp.Code)
		}
	}
	ruleBody := `{"id":%q,"clusterID":"cluster-1","name":"raw","metrics":["inbps"],"writeMode":"direct","enabled":true}`
	for _, id := range []string{"a b", "a/b", "a.b"} {
		resp := requestJSON(t, app, http.MethodPost, "/api/rules", fmt.Sprintf(ruleBody, id))
		if resp.Code != http.StatusBadRequest {
			t.Fatalf("POST rule with id %q = %d, want 400", id, resp.Code)
		}
	}
	// A rule cannot point at a cluster ID that could never appear in a URL.
	resp := requestJSON(t, app, http.MethodPost, "/api/rules", `{"clusterID":"cluster 1","name":"raw","metrics":["inbps"],"writeMode":"direct","enabled":true}`)
	if resp.Code != http.StatusBadRequest {
		t.Fatalf("POST rule with clusterID %q = %d, want 400", "cluster 1", resp.Code)
	}
	// An omitted ID is still generated server-side.
	resp = requestJSON(t, app, http.MethodPost, "/api/rules", `{"clusterID":"cluster-1","name":"raw","metrics":["inbps"],"writeMode":"direct","enabled":true}`)
	if resp.Code != http.StatusCreated {
		t.Fatalf("POST rule without id = %d, body = %s", resp.Code, resp.Body.String())
	}
}

// TestStopOfStoppedClusterIsNotFound pins that "was not running" is not
// reported as "stopped": a client that retries on failure has to tell them apart.
func TestStopOfStoppedClusterIsNotFound(t *testing.T) {
	repo := NewMemoryRepository()
	cluster := testCluster()
	if _, err := repo.SaveCluster(t.Context(), cluster); err != nil {
		t.Fatalf("save cluster: %v", err)
	}
	app := NewApp(repo, NewEngine(repo, nil, nil)).Routes()
	resp := requestJSON(t, app, http.MethodPost, "/api/clusters/cluster-1/stop", "")
	if resp.Code != http.StatusNotFound {
		t.Fatalf("stop of a stopped cluster = %d, want 404, body = %s", resp.Code, resp.Body.String())
	}
	// Deleting a cluster that is not running stays idempotent.
	resp = requestJSON(t, app, http.MethodDelete, "/api/clusters/cluster-1", "")
	if resp.Code != http.StatusOK {
		t.Fatalf("delete = %d, body = %s", resp.Code, resp.Body.String())
	}
}
