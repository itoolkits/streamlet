package main

import (
	"bytes"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func securedApp(t *testing.T, opts SecurityOptions) http.Handler {
	t.Helper()
	repo := NewMemoryRepository()
	if _, err := repo.SaveCluster(t.Context(), testCluster()); err != nil {
		t.Fatalf("save cluster: %v", err)
	}
	return NewApp(repo, NewEngine(repo, nil, nil), WithSecurity(opts)).Routes()
}

// TestAuthTokenGuardsEveryEndpoint pins that the credential check sits in front
// of the mux, not per handler: DELETE and start/stop drive a live Kafka consumer
// and Doris writer, so none of them may be reachable without the token.
func TestAuthTokenGuardsEveryEndpoint(t *testing.T) {
	app := securedApp(t, SecurityOptions{AuthToken: "s3cret-token"})
	requests := []struct{ method, path string }{
		{http.MethodGet, "/api/clusters"},
		{http.MethodGet, "/api/clusters/cluster-1"},
		{http.MethodDelete, "/api/clusters/cluster-1"},
		{http.MethodPost, "/api/clusters/cluster-1/start"},
		{http.MethodPost, "/api/clusters/cluster-1/stop"},
		{http.MethodGet, "/api/rules"},
		{http.MethodGet, "/api/runtime"},
	}
	for _, want := range requests {
		resp := requestJSON(t, app, want.method, want.path, "")
		if resp.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s = %d, want 401", want.method, want.path, resp.Code)
		}
		if got := resp.Header().Get("WWW-Authenticate"); !strings.Contains(got, "Bearer") {
			t.Fatalf("%s %s WWW-Authenticate = %q", want.method, want.path, got)
		}
	}

	// The shell page carries no data and only exists to prompt for the token, so it
	// stays reachable; everything it then fetches is guarded above.
	if shell := requestJSON(t, app, http.MethodGet, "/", ""); shell.Code != http.StatusOK {
		t.Fatalf("dashboard shell = %d, want 200", shell.Code)
	}

	authed := requestWith(t, app, http.MethodGet, "/api/clusters", "", func(r *http.Request) {
		r.Header.Set("Authorization", "Bearer s3cret-token")
	})
	if authed.Code != http.StatusOK {
		t.Fatalf("authenticated request = %d, body = %s", authed.Code, authed.Body.String())
	}

	wrong := requestWith(t, app, http.MethodGet, "/api/clusters", "", func(r *http.Request) {
		r.Header.Set("Authorization", "Bearer s3cret-toke")
	})
	if wrong.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token = %d, want 401", wrong.Code)
	}
}

// TestCrossSiteMutationsRejected is the CSRF guard: a browser will send a
// cross-site form POST on its own, and every mutating endpoint here is dangerous.
func TestCrossSiteMutationsRejected(t *testing.T) {
	app := securedApp(t, SecurityOptions{})
	blocked := []func(*http.Request){
		func(r *http.Request) { r.Header.Set("Sec-Fetch-Site", "cross-site") },
		func(r *http.Request) { r.Header.Set("Origin", "http://evil.example") },
	}
	for _, mutate := range blocked {
		resp := requestWith(t, app, http.MethodDelete, "/api/clusters/cluster-1", "", mutate)
		if resp.Code != http.StatusForbidden {
			t.Fatalf("cross-site delete = %d, want 403", resp.Code)
		}
	}
	// GET is safe and must stay reachable from anywhere the token allows.
	resp := requestWith(t, app, http.MethodGet, "/api/clusters", "", func(r *http.Request) {
		r.Header.Set("Sec-Fetch-Site", "cross-site")
	})
	if resp.Code != http.StatusOK {
		t.Fatalf("cross-site GET = %d, want 200", resp.Code)
	}
	// Same-origin is what the dashboard itself sends.
	same := requestWith(t, app, http.MethodDelete, "/api/clusters/cluster-1", "", func(r *http.Request) {
		r.Header.Set("Origin", "http://example.com")
		r.Host = "example.com"
	})
	if same.Code != http.StatusOK {
		t.Fatalf("same-origin delete = %d, body = %s", same.Code, same.Body.String())
	}
}

func TestTrustedOriginIsAllowed(t *testing.T) {
	app := securedApp(t, SecurityOptions{TrustedOrigins: []string{"https://console.internal"}})
	resp := requestWith(t, app, http.MethodDelete, "/api/clusters/cluster-1", "", func(r *http.Request) {
		r.Header.Set("Origin", "https://console.internal")
	})
	if resp.Code != http.StatusOK {
		t.Fatalf("trusted origin delete = %d, body = %s", resp.Code, resp.Body.String())
	}
}

// TestNonJSONBodyRejected keeps the API off the list of endpoints a plain HTML
// form can submit, since forms cannot send application/json.
func TestNonJSONBodyRejected(t *testing.T) {
	app := securedApp(t, SecurityOptions{})
	resp := requestWith(t, app, http.MethodPost, "/api/clusters", `{"name":"x"}`, func(r *http.Request) {
		r.Header.Set("Content-Type", "text/plain")
	})
	if resp.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("text/plain POST = %d, want 415", resp.Code)
	}
	withCharset := requestWith(t, app, http.MethodPost, "/api/rules", `{"clusterID":"cluster-1","name":"r","metrics":["inbps"],"writeMode":"direct","enabled":true}`, func(r *http.Request) {
		r.Header.Set("Content-Type", "application/json; charset=utf-8")
	})
	if withCharset.Code != http.StatusCreated {
		t.Fatalf("json with charset = %d, body = %s", withCharset.Code, withCharset.Body.String())
	}
}

// TestOversizedBodyRejected stops an unauthenticated POST from being decoded
// into memory in full, and answers 413 so a client can tell "too big" from
// "malformed JSON".
func TestOversizedBodyRejected(t *testing.T) {
	app := securedApp(t, SecurityOptions{})
	topics := make([]string, 0, 40000)
	for i := range 40000 {
		topics = append(topics, "topic-"+string(rune('a'+i%26)))
	}
	body := `{"name":"huge","kafkaTopics":["` + strings.Join(topics, `","`) + `"]}`
	if len(body) <= MaxRequestBody {
		t.Fatalf("test payload is only %d bytes, needs to exceed %d", len(body), MaxRequestBody)
	}
	resp := requestJSON(t, app, http.MethodPost, "/api/clusters", body)
	if resp.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized POST = %d, want 413", resp.Code)
	}
	if !strings.Contains(resp.Body.String(), "too large") {
		t.Fatalf("oversized POST body = %s, want the size error", resp.Body.String())
	}

	// A chunked body declares no length, so it is only caught while decoding.
	chunked := httptest.NewRequest(http.MethodPost, "/api/clusters", strings.NewReader(body))
	chunked.Header.Set("Content-Type", "application/json")
	chunked.ContentLength = -1
	recorder := httptest.NewRecorder()
	app.ServeHTTP(recorder, chunked)
	if recorder.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized chunked POST = %d, want 413", recorder.Code)
	}
}

func TestAccessLogRecordsStatus(t *testing.T) {
	var sink bytes.Buffer
	app := securedApp(t, SecurityOptions{AuthToken: "tok", Logger: log.New(&sink, "", 0)})
	requestJSON(t, app, http.MethodGet, "/api/clusters", "")
	line := sink.String()
	if !strings.Contains(line, "GET /api/clusters 401") {
		t.Fatalf("access log = %q, want the rejected request with its status", line)
	}
}

func TestLoopbackDetection(t *testing.T) {
	cases := map[string]bool{
		"127.0.0.1:8080": true,
		"localhost:8080": true,
		"[::1]:8080":     true,
		"0.0.0.0:8080":   false,
		":8080":          false,
		"10.0.0.5:8080":  false,
	}
	for addr, want := range cases {
		if got := isLoopbackAddr(addr); got != want {
			t.Fatalf("isLoopbackAddr(%q) = %v, want %v", addr, got, want)
		}
		err := requireAuthOffLoopback(config{HTTPAddr: addr})
		if want && err != nil {
			t.Fatalf("requireAuthOffLoopback(%q) = %v, want nil", addr, err)
		}
		if !want && err == nil {
			t.Fatalf("requireAuthOffLoopback(%q) = nil, want a refusal", addr)
		}
		if err := requireAuthOffLoopback(config{HTTPAddr: addr, AuthToken: "tok"}); err != nil {
			t.Fatalf("requireAuthOffLoopback(%q) with a token = %v", addr, err)
		}
	}
}

func requestWith(t *testing.T, handler http.Handler, method, path, body string, mutate func(*http.Request)) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, bytes.NewReader([]byte(body)))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if mutate != nil {
		mutate(req)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

// TestBearerSchemeIsCaseInsensitive pins RFC 7235: the scheme is not
// case-sensitive, so "bearer <token>" must not look like a wrong token.
func TestBearerSchemeIsCaseInsensitive(t *testing.T) {
	app := securedApp(t, SecurityOptions{AuthToken: "s3cret-token"})
	for _, header := range []string{"Bearer s3cret-token", "bearer s3cret-token", "BEARER s3cret-token", "Bearer  s3cret-token", "  Bearer s3cret-token  "} {
		resp := requestJSON(t, app, http.MethodGet, "/api/clusters", "")
		if resp.Code != http.StatusUnauthorized {
			t.Fatalf("baseline without header = %d, want 401", resp.Code)
		}
		resp = requestWith(t, app, http.MethodGet, "/api/clusters", "", func(r *http.Request) {
			r.Header.Set("Authorization", header)
		})
		if resp.Code != http.StatusOK {
			t.Fatalf("Authorization %q = %d, want 200", header, resp.Code)
		}
	}
	for _, header := range []string{"Basic s3cret-token", "s3cret-token", "Bearer", "Bearer wrong", "Bearer s3cret-token extra"} {
		resp := requestWith(t, app, http.MethodGet, "/api/clusters", "", func(r *http.Request) {
			r.Header.Set("Authorization", header)
		})
		if resp.Code != http.StatusUnauthorized {
			t.Fatalf("Authorization %q = %d, want 401", header, resp.Code)
		}
	}
}
