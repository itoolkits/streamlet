package main

import (
	"context"
	"net/http"
)

// ReadinessCheck reports whether the service is ready to accept traffic.
type ReadinessCheck func(context.Context) error

// WithReadinessCheck installs the readiness probe used by /readyz.
func WithReadinessCheck(check ReadinessCheck) AppOption {
	return func(a *App) {
		a.readinessCheck = check
	}
}

// WithMetricsHandler installs the handler used by /metrics.
func WithMetricsHandler(handler http.Handler) AppOption {
	return func(a *App) {
		a.metricsHandler = handler
	}
}

// isPublicEndpoint lists the endpoints that answer without a bearer token: the
// dashboard shell and the two probes. Everything else — including /metrics,
// which carries cluster and rule labels and therefore the internal topology —
// needs the token, so a Prometheus scrape has to be configured with it.
func isPublicEndpoint(r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	switch r.URL.Path {
	case "/", "/healthz", "/readyz":
		return true
	default:
		return false
	}
}

func (a *App) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (a *App) handleReady(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	check := a.readinessCheck
	if check == nil {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
		return
	}
	if err := check(r.Context()); err != nil {
		// The probe is unauthenticated, so its answer must not carry the reason:
		// a failed MySQL ping used to hand out the DSN host and port.
		if a.security.Logger != nil {
			a.security.Logger.Printf("readiness check failed: %v", err)
		}
		writeError(w, http.StatusServiceUnavailable, "not ready")
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (a *App) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if a.metricsHandler == nil {
		writeError(w, http.StatusServiceUnavailable, "metrics not configured")
		return
	}
	a.metricsHandler.ServeHTTP(w, r)
}
