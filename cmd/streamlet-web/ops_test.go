package main

import (
	"context"
	"errors"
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
		{path: "/metrics", want: "streamlet_test_metric 1"},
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

func TestReadyzReportsReadinessFailure(t *testing.T) {
	repo := NewMemoryRepository()
	app := NewApp(repo, NewEngine(repo, nil, nil),
		WithReadinessCheck(func(context.Context) error { return errors.New("database unavailable") }),
	).Routes()

	resp := httptest.NewRecorder()
	app.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if resp.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz = %d, want 503", resp.Code)
	}
	if !strings.Contains(resp.Body.String(), "database unavailable") {
		t.Fatalf("GET /readyz body %q does not include readiness error", resp.Body.String())
	}
}
