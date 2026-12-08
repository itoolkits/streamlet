package main

import (
	"net/http"
	"strings"
	"testing"
)

const clusterWithPassword = `{"id":"cluster-1","name":"prod","kafkaBrokers":["127.0.0.1:9092"],"kafkaTopics":["metric-test-1"],"kafkaConsumerGroup":"streamlet","dorisFEURL":"http://doris","dorisDatabase":"ods","dorisTable":"metrics","dorisUser":"root","dorisPassword":"s3cr3t","enabled":true}`

// TestClusterResponsesNeverIncludePassword pins the write-only contract: every
// handler that returns a cluster must go through Redacted, so the secret cannot
// leak back to a browser that only needs to know whether one is set.
func TestClusterResponsesNeverIncludePassword(t *testing.T) {
	repo := NewMemoryRepository()
	app := NewApp(repo, NewEngine(repo, nil, nil)).Routes()

	create := requestJSON(t, app, http.MethodPost, "/api/clusters", clusterWithPassword)
	if create.Code != http.StatusCreated {
		t.Fatalf("create status = %d, body = %s", create.Code, create.Body.String())
	}
	for _, path := range []string{"/api/clusters", "/api/clusters/cluster-1"} {
		resp := requestJSON(t, app, http.MethodGet, path, "")
		if resp.Code != http.StatusOK {
			t.Fatalf("%s status = %d", path, resp.Code)
		}
		assertRedacted(t, path, resp.Body.String())
	}
	assertRedacted(t, "POST /api/clusters", create.Body.String())

	stored, err := repo.GetCluster(t.Context(), "cluster-1")
	if err != nil {
		t.Fatalf("get cluster: %v", err)
	}
	if stored.DorisPassword != "s3cr3t" {
		t.Fatalf("stored password = %q, want it persisted", stored.DorisPassword)
	}
	if stored.DorisPasswordSet {
		t.Fatal("dorisPasswordSet was persisted; it must be derived on the way out")
	}
}

// TestSaveClusterKeepsExistingPassword covers the other half of the contract:
// because the API never hands the password back, a client editing any other
// field omits it, and that must not wipe the stored one.
func TestSaveClusterKeepsExistingPassword(t *testing.T) {
	repo := NewMemoryRepository()
	app := NewApp(repo, NewEngine(repo, nil, nil)).Routes()
	if resp := requestJSON(t, app, http.MethodPost, "/api/clusters", clusterWithPassword); resp.Code != http.StatusCreated {
		t.Fatalf("create status = %d, body = %s", resp.Code, resp.Body.String())
	}

	withoutPassword := `{"id":"cluster-1","name":"prod-renamed","kafkaBrokers":["127.0.0.1:9092"],"kafkaTopics":["metric-test-1"],"kafkaConsumerGroup":"streamlet","dorisFEURL":"http://doris","dorisDatabase":"ods","dorisTable":"metrics","dorisUser":"root","enabled":true}`
	resp := requestJSON(t, app, http.MethodPut, "/api/clusters/cluster-1", withoutPassword)
	if resp.Code != http.StatusOK {
		t.Fatalf("update status = %d, body = %s", resp.Code, resp.Body.String())
	}
	stored, err := repo.GetCluster(t.Context(), "cluster-1")
	if err != nil {
		t.Fatalf("get cluster: %v", err)
	}
	if stored.Name != "prod-renamed" {
		t.Fatalf("name = %q, want the update applied", stored.Name)
	}
	if stored.DorisPassword != "s3cr3t" {
		t.Fatalf("password = %q, want the stored one kept", stored.DorisPassword)
	}

	rotated := strings.Replace(withoutPassword, `"dorisUser":"root"`, `"dorisUser":"root","dorisPassword":"rotated"`, 1)
	if resp := requestJSON(t, app, http.MethodPut, "/api/clusters/cluster-1", rotated); resp.Code != http.StatusOK {
		t.Fatalf("rotate status = %d, body = %s", resp.Code, resp.Body.String())
	}
	stored, err = repo.GetCluster(t.Context(), "cluster-1")
	if err != nil {
		t.Fatalf("get cluster: %v", err)
	}
	if stored.DorisPassword != "rotated" {
		t.Fatalf("password = %q, want the explicit new value", stored.DorisPassword)
	}
}

// TestUnsafeIDsAre404 keeps hostile identifiers from reaching storage or the
// rendered dashboard, and answers with 404 so probing cannot tell invalid from
// missing.
func TestUnsafeIDsAre404(t *testing.T) {
	repo := NewMemoryRepository()
	app := NewApp(repo, NewEngine(repo, nil, nil)).Routes()
	paths := []string{
		"/api/clusters/%3Cscript%3Ealert(1)%3C/script%3E",
		"/api/clusters/cluster%201",
		"/api/clusters/cluster%271",
		"/api/rules/%3Cimg%20src=x%20onerror=alert(1)%3E",
	}
	for _, path := range paths {
		for _, method := range []string{http.MethodGet, http.MethodDelete} {
			resp := requestJSON(t, app, method, path, "")
			if resp.Code != http.StatusNotFound {
				t.Fatalf("%s %s = %d, want 404", method, path, resp.Code)
			}
		}
	}
}

// TestIndexSetsSecurityHeaders guards the second line of defence behind the
// escaping: even if a payload made it into the page, the CSP blocks external
// script and form targets.
func TestIndexSetsSecurityHeaders(t *testing.T) {
	repo := NewMemoryRepository()
	app := NewApp(repo, NewEngine(repo, nil, nil)).Routes()
	resp := requestJSON(t, app, http.MethodGet, "/", "")
	if resp.Code != http.StatusOK {
		t.Fatalf("index status = %d", resp.Code)
	}
	csp := resp.Header().Get("Content-Security-Policy")
	for _, want := range []string{"default-src 'self'", "connect-src 'self'", "form-action 'self'", "base-uri 'none'"} {
		if !strings.Contains(csp, want) {
			t.Fatalf("CSP %q is missing %q", csp, want)
		}
	}
	if got := resp.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options = %q", got)
	}
	if got := resp.Header().Get("Referrer-Policy"); got != "no-referrer" {
		t.Fatalf("Referrer-Policy = %q", got)
	}
}

// TestIndexCSPPinsTheInlineBlocks is the guard for the hash-based policy: the
// page is only allowed to run the two blocks it was assembled with, which holds
// only while the hashes in the header are those of the bytes actually served.
func TestIndexCSPPinsTheInlineBlocks(t *testing.T) {
	for _, block := range []struct {
		tag       string
		directive string
	}{
		{"script", "script-src"},
		{"style", "style-src"},
	} {
		open := "<" + block.tag + ">"
		start := strings.Index(indexHTML, open)
		end := strings.Index(indexHTML, "</"+block.tag+">")
		if start < 0 || end < start {
			t.Fatalf("index has no <%s> block", block.tag)
		}
		want := block.directive + " 'sha256-" + inlineHash([]byte(indexHTML[start+len(open):end])) + "'"
		if !strings.Contains(indexCSP, want) {
			t.Fatalf("CSP %q does not pin the served <%s> block (%q)", indexCSP, block.tag, want)
		}
	}
	if strings.Contains(indexCSP, "unsafe-inline") {
		t.Fatalf("CSP %q still allows unsafe-inline", indexCSP)
	}
}

// TestIndexHasNoInlineEventHandlers is the structural guard for the XSS fix: row
// actions must stay data attributes dispatched by one delegated listener, so a
// crafted id can never land in an event-handler attribute.
func TestIndexHasNoInlineEventHandlers(t *testing.T) {
	for _, attr := range []string{"onclick=", "onchange=", "onerror=", "onload=", "javascript:", " style="} {
		if strings.Contains(indexHTML, attr) {
			t.Fatalf("index template still contains %q", attr)
		}
	}
	if !strings.Contains(indexHTML, "data-action") {
		t.Fatal("index template lost the data-action dispatch")
	}
}

func assertRedacted(t *testing.T, label, body string) {
	t.Helper()
	if strings.Contains(body, "s3cr3t") {
		t.Fatalf("%s leaked the password: %s", label, body)
	}
	if strings.Contains(body, "dorisPassword\"") {
		t.Fatalf("%s still serves a dorisPassword field: %s", label, body)
	}
	if !strings.Contains(body, `"dorisPasswordSet":true`) {
		t.Fatalf("%s does not report dorisPasswordSet: %s", label, body)
	}
}
