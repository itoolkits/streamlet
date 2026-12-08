package main

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestOperationalEndpointsArePublicWithAuthToken(t *testing.T) {
	repo := NewMemoryRepository()
	app := NewApp(repo, NewEngine(repo, nil, nil),
		WithSecurity(SecurityOptions{AuthToken: "s3cret-token"}),
		WithMetricsHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
			_, _ = w.Write([]byte("# HELP streamlet_test_metric test\nstreamlet_test_metric 1\n"))
		})),
	).Routes()

	requests := []struct {
		path string
		want string
	}{
		{path: "/healthz", want: "ok"},
		{path: "/readyz", want: "ok"},
	}
	for _, tt := range requests {
		resp := httptest.NewRecorder()
		app.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, tt.path, nil))
		if resp.Code != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", tt.path, resp.Code)
		}
		if !strings.Contains(resp.Body.String(), tt.want) {
			t.Fatalf("GET %s body %q does not contain %q", tt.path, resp.Body.String(), tt.want)
		}
	}
}

// TestMetricsRequiresTheToken pins that /metrics is not a public endpoint: it
// carries cluster and rule labels, which is the internal topology.
func TestMetricsRequiresTheToken(t *testing.T) {
	repo := NewMemoryRepository()
	app := NewApp(repo, NewEngine(repo, nil, nil),
		WithSecurity(SecurityOptions{AuthToken: "s3cret-token"}),
		WithMetricsHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("streamlet_test_metric 1\n"))
		})),
	).Routes()

	anonymous := httptest.NewRecorder()
	app.ServeHTTP(anonymous, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if anonymous.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous GET /metrics = %d, want 401", anonymous.Code)
	}
	if strings.Contains(anonymous.Body.String(), "streamlet_test_metric") {
		t.Fatalf("anonymous GET /metrics leaked metrics: %s", anonymous.Body.String())
	}

	authorized := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	authorized.Header.Set("Authorization", "bearer s3cret-token")
	recorder := httptest.NewRecorder()
	app.ServeHTTP(recorder, authorized)
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), "streamlet_test_metric 1") {
		t.Fatalf("authorized GET /metrics = %d, body %q", recorder.Code, recorder.Body.String())
	}
}

func TestReadyzReportsReadinessFailure(t *testing.T) {
	repo := NewMemoryRepository()
	var logged bytes.Buffer
	app := NewApp(repo, NewEngine(repo, nil, nil),
		WithSecurity(SecurityOptions{Logger: log.New(&logged, "", 0)}),
		WithReadinessCheck(func(context.Context) error {
			return errors.New("dial tcp 10.0.0.5:3306: connection refused")
		}),
	).Routes()

	resp := httptest.NewRecorder()
	app.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if resp.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz = %d, want 503", resp.Code)
	}
	// The probe is unauthenticated, so the reason stays on the server.
	if strings.Contains(resp.Body.String(), "10.0.0.5") || !strings.Contains(resp.Body.String(), "not ready") {
		t.Fatalf("GET /readyz body %q must be generic", resp.Body.String())
	}
	if !strings.Contains(logged.String(), "10.0.0.5") {
		t.Fatalf("readiness failure was not logged: %q", logged.String())
	}
}
