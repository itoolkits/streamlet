package main

import (
	"encoding/json"
	"net/http"
	"testing"
)

// TestAuditNamesTheObjectOfCreateAndBulk pins what the request path cannot tell
// the audit log: a create carries its object in the body, and a bulk request
// changes many objects at once, so its entry has to say how many and how it
// went. The note is a shared value in the request context, because a handler
// cannot hand a new context back to the middleware that writes the entry.
func TestAuditNamesTheObjectOfCreateAndBulk(t *testing.T) {
	repo := NewMemoryRepository()
	application := NewApp(repo, fakeEngine(t, repo))
	app := application.Routes()

	clusterBody := `{"id":"cluster-1","name":"prod","kafkaBrokers":["127.0.0.1:9092"],"kafkaTopics":["t"],` +
		`"kafkaConsumerGroup":"g","dorisFEURL":"http://doris","dorisDatabase":"ods","dorisTable":"metrics","enabled":true}`
	if resp := requestJSON(t, app, http.MethodPost, "/api/clusters", clusterBody); resp.Code != http.StatusCreated {
		t.Fatalf("create cluster = %d %s", resp.Code, resp.Body.String())
	}
	ruleBody := `{"id":"rule-1","clusterID":"cluster-1","name":"sum","topic":"t","service":"s","metrics":["inbps"],` +
		`"tagKeys":["tag1"],"aggregation":"sum","windowType":"tumbling","windowSize":"1m","enabled":true}`
	if resp := requestJSON(t, app, http.MethodPost, "/api/rules", ruleBody); resp.Code != http.StatusCreated {
		t.Fatalf("create rule = %d %s", resp.Code, resp.Body.String())
	}
	// Stopping a cluster that is not running counts as the requested state, so
	// this bulk request succeeds without starting anything.
	if resp := requestJSON(t, app, http.MethodPost, "/api/clusters/bulk", `{"ids":["cluster-1"],"action":"stop"}`); resp.Code != http.StatusOK {
		t.Fatalf("bulk stop = %d %s", resp.Code, resp.Body.String())
	}
	if resp := requestJSON(t, app, http.MethodPost, "/api/rules/bulk", `{"ids":["rule-1","missing"],"action":"disable"}`); resp.Code != http.StatusOK {
		t.Fatalf("bulk disable = %d %s", resp.Code, resp.Body.String())
	}

	resp := requestJSON(t, app, http.MethodGet, "/api/audit", "")
	if resp.Code != http.StatusOK {
		t.Fatalf("audit = %d %s", resp.Code, resp.Body.String())
	}
	var payload struct {
		Entries []AuditEntry `json:"entries"`
	}
	if err := json.Unmarshal(resp.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode audit: %v", err)
	}
	// Newest first. The ids of a bulk request are sorted by the decoder.
	want := []AuditEntry{
		{Action: "rule.bulk", Target: "missing,rule-1", Detail: "1 of 2 succeeded"},
		{Action: "cluster.bulk", Target: "cluster-1", Detail: "1 of 1 succeeded"},
		{Action: "rule.create", Target: "rule-1"},
		{Action: "cluster.create", Target: "cluster-1"},
	}
	if len(payload.Entries) != len(want) {
		t.Fatalf("audit entries = %d, want %d: %+v", len(payload.Entries), len(want), payload.Entries)
	}
	for i, expected := range want {
		got := payload.Entries[i]
		if got.Action != expected.Action || got.Target != expected.Target || got.Detail != expected.Detail {
			t.Fatalf("entry %d = %+v, want action %q target %q detail %q",
				i, got, expected.Action, expected.Target, expected.Detail)
		}
		if !got.OK || got.Status != http.StatusOK && got.Status != http.StatusCreated {
			t.Fatalf("entry %d = %+v, want a successful status", i, got)
		}
	}
}
