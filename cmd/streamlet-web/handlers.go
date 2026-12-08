package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"
)

type App struct {
	repo           Repository
	engine         *Engine
	security       SecurityOptions
	readinessCheck ReadinessCheck
	metricsHandler http.Handler
	audit          *auditLog
}

func NewApp(repo Repository, engine *Engine, opts ...AppOption) *App {
	app := &App{repo: repo, engine: engine}
	for _, opt := range opts {
		opt(app)
	}
	if app.readinessCheck == nil {
		app.readinessCheck = func(context.Context) error { return nil }
	}
	app.audit = newAuditLog(app.security.Logger)
	return app
}

func (a *App) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", a.handleIndex)
	mux.HandleFunc("/api/clusters", a.handleClusters)
	mux.HandleFunc("/api/clusters/", a.handleCluster)
	mux.HandleFunc("/api/rules", a.handleRules)
	mux.HandleFunc("/api/rules/", a.handleRule)
	mux.HandleFunc("/api/runtime", a.handleRuntime)
	mux.HandleFunc("/api/audit", a.handleAudit)
	mux.HandleFunc("/healthz", a.handleHealth)
	mux.HandleFunc("/readyz", a.handleReady)
	mux.HandleFunc("/metrics", a.handleMetrics)
	return a.secure(mux)
}

func (a *App) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	// The page ships its own inline <style>/<script> and talks only to itself, so
	// the policy pins those two blocks by hash instead of allowing 'unsafe-inline':
	// nothing else can run a script or a style, and no form can post elsewhere.
	w.Header().Set("Content-Security-Policy", indexCSP)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "no-referrer")
	_, _ = io.WriteString(w, indexHTML)
}

func (a *App) handleClusters(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		clusters, err := a.repo.ListClusters(r.Context())
		if err != nil {
			writeRepositoryError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, RedactClusters(clusters))
	case http.MethodPost:
		var cluster ClusterConfig
		if !decodeJSON(w, r, &cluster) {
			return
		}
		saved, err := a.repo.SaveCluster(r.Context(), cluster)
		if err != nil {
			writeRepositoryError(w, err)
			return
		}
		r = withAuditNote(r, saved.ID, "")
		writeJSON(w, http.StatusCreated, saved.Redacted())
	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (a *App) handleCluster(w http.ResponseWriter, r *http.Request) {
	parts := pathParts(strings.TrimPrefix(r.URL.Path, "/api/clusters/"))
	if len(parts) == 0 {
		http.NotFound(w, r)
		return
	}
	// The two collection-level POSTs sit under /api/clusters/ so they share the
	// prefix, and neither can collide with a cluster: creating a cluster is
	// POST /api/clusters, and every other method on /api/clusters/{id} still
	// addresses a cluster whose id happens to be "bulk" or "test".
	if len(parts) == 1 && parts[0] == "bulk" && r.Method == http.MethodPost {
		a.handleClustersBulk(w, r)
		return
	}
	if len(parts) == 1 && parts[0] == "test" && r.Method == http.MethodPost {
		a.handleClusterConfigTest(w, r)
		return
	}
	id := parts[0]
	if !validID(w, r, id) {
		return
	}
	if len(parts) == 3 && parts[1] == "runtime" && parts[2] == "detail" {
		a.handleClusterRuntimeDetail(w, r, id)
		return
	}
	if len(parts) == 3 && parts[1] == "runtime" && parts[2] == "history" {
		a.handleClusterTrafficHistory(w, r, id)
		return
	}
	if len(parts) == 2 {
		a.handleClusterAction(w, r, id, parts[1])
		return
	}
	if len(parts) != 1 {
		http.NotFound(w, r)
		return
	}
	switch r.Method {
	case http.MethodGet:
		cluster, err := a.repo.GetCluster(r.Context(), id)
		if err != nil {
			writeRepositoryError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, cluster.Redacted())
	case http.MethodPut:
		var cluster ClusterConfig
		if !decodeJSON(w, r, &cluster) {
			return
		}
		cluster.ID = id
		saved, err := a.repo.SaveCluster(r.Context(), cluster)
		if err != nil {
			writeRepositoryError(w, err)
			return
		}
		// The config is saved either way; report a failed restart instead of
		// answering 200 while the cluster is silently down. The cluster stays inlined
		// so the response shape does not change for existing clients.
		response := clusterResponse{ClusterConfig: saved.Redacted()}
		if err := a.restartIfRunning(r.Context(), id); err != nil {
			response.RestartError = restartMessage(err)
		}
		writeJSON(w, http.StatusOK, response)
	case http.MethodDelete:
		// Stop first: dropping the config while the runtime lives would leave an
		// orphan that Summaries (which iterates the repo) can no longer show or stop.
		if err := a.engine.StopCluster(r.Context(), id); err != nil && !errors.Is(err, ErrNotFound) {
			writeError(w, http.StatusConflict, "cluster is still stopping: "+publicMessage(err))
			return
		}
		if err := a.repo.DeleteCluster(r.Context(), id); err != nil {
			writeRepositoryError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "deleted"})
	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (a *App) handleClusterAction(w http.ResponseWriter, r *http.Request, id, action string) {
	if r.Method != http.MethodPost && action != "runtime" {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	switch action {
	case "start":
		if err := a.engine.StartCluster(r.Context(), id); err != nil {
			writeEngineError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "started"})
	case "stop":
		// ErrNotFound is a 404, not a success: "was not running" and "stopped"
		// are different answers, and a client that retries on failure has to be
		// able to tell them apart.
		if err := a.engine.StopCluster(r.Context(), id); err != nil {
			writeEngineError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "stopped"})
	case "restart":
		if err := a.engine.RestartCluster(r.Context(), id); err != nil {
			writeEngineError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "restarted"})
	case "runtime":
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		snapshot, ok := a.engine.Snapshot(id)
		if !ok {
			writeError(w, http.StatusNotFound, "runtime not found")
			return
		}
		writeJSON(w, http.StatusOK, snapshot)
	case "test":
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		cluster, err := a.repo.GetCluster(r.Context(), id)
		if err != nil {
			writeRepositoryError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, a.engine.TestConnection(r.Context(), cluster))
	default:
		http.NotFound(w, r)
	}
}

// handleClusterConfigTest checks a configuration that has not been saved yet,
// which is the point: the answer tells the operator whether Kafka and Doris are
// reachable before anything is stored or started. An empty password means "the
// one already stored for this id", exactly as it does on save.
func (a *App) handleClusterConfigTest(w http.ResponseWriter, r *http.Request) {
	var cluster ClusterConfig
	if !decodeJSON(w, r, &cluster) {
		return
	}
	cluster.Normalize(time.Now())
	if cluster.DorisPassword == "" && cluster.ID != "" {
		if stored, err := a.repo.GetCluster(r.Context(), cluster.ID); err == nil {
			cluster.DorisPassword = stored.DorisPassword
		}
	}
	// The same validation a save goes through, so the probe cannot be used to
	// reach an address a saved cluster would have been refused.
	if err := cluster.Validate(); err != nil {
		writeRepositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, a.engine.TestConnection(r.Context(), cluster))
}

func (a *App) handleRules(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		rules, err := a.repo.ListRules(r.Context(), r.URL.Query().Get("clusterID"))
		if err != nil {
			writeRepositoryError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, rules)
	case http.MethodPost:
		var rule Rule
		if !decodeJSON(w, r, &rule) {
			return
		}
		saved, err := a.repo.SaveRule(r.Context(), rule)
		if err != nil {
			writeRepositoryError(w, err)
			return
		}
		response := ruleResponse{Rule: saved}
		if err := a.restartIfRunning(r.Context(), saved.ClusterID); err != nil {
			response.RestartError = restartMessage(err)
		}
		r = withAuditNote(r, saved.ID, "")
		writeJSON(w, http.StatusCreated, response)
	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (a *App) handleRule(w http.ResponseWriter, r *http.Request) {
	parts := pathParts(strings.TrimPrefix(r.URL.Path, "/api/rules/"))
	if len(parts) == 1 && parts[0] == "bulk" && r.Method == http.MethodPost {
		a.handleRulesBulk(w, r)
		return
	}
	if len(parts) != 1 {
		http.NotFound(w, r)
		return
	}
	id := parts[0]
	if !validID(w, r, id) {
		return
	}
	switch r.Method {
	case http.MethodGet:
		rule, err := a.repo.GetRule(r.Context(), id)
		if err != nil {
			writeRepositoryError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, rule)
	case http.MethodPut:
		var rule Rule
		if !decodeJSON(w, r, &rule) {
			return
		}
		rule.ID = id
		saved, err := a.repo.SaveRule(r.Context(), rule)
		if err != nil {
			writeRepositoryError(w, err)
			return
		}
		response := ruleResponse{Rule: saved}
		if err := a.restartIfRunning(r.Context(), saved.ClusterID); err != nil {
			response.RestartError = restartMessage(err)
		}
		writeJSON(w, http.StatusOK, response)
	case http.MethodDelete:
		rule, err := a.repo.GetRule(r.Context(), id)
		if err != nil {
			writeRepositoryError(w, err)
			return
		}
		if err := a.repo.DeleteRule(r.Context(), id); err != nil {
			writeRepositoryError(w, err)
			return
		}
		response := map[string]string{"status": "deleted"}
		if err := a.restartIfRunning(r.Context(), rule.ClusterID); err != nil {
			response["restartError"] = restartMessage(err)
		}
		writeJSON(w, http.StatusOK, response)
	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (a *App) handleRuntime(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	summaries, err := a.engine.Summaries(r.Context())
	if err != nil {
		writeRepositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, summaries)
}

func (a *App) handleClusterRuntimeDetail(w http.ResponseWriter, r *http.Request, id string) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	detail, err := a.engine.RuntimeDetail(r.Context(), id)
	if err != nil {
		writeRepositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

// clusterResponse and ruleResponse inline the saved object so the JSON stays flat
// for existing clients, and add restartError for the "config saved but the running
// pipeline could not pick it up" case, which used to be silently dropped.
type clusterResponse struct {
	ClusterConfig
	RestartError string `json:"restartError,omitempty"`
}

type ruleResponse struct {
	Rule
	RestartError string `json:"restartError,omitempty"`
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dest any) bool {
	defer r.Body.Close()
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dest); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return false
		}
		writeError(w, http.StatusBadRequest, err.Error())
		return false
	}
	// One JSON document per request: without this, "{...}{...}" or a trailing
	// "garbage" was accepted and the extra content silently ignored, which hides
	// a client bug until it shows up as a field that never took effect.
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "request body must contain a single JSON object")
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

// writeRepositoryError maps a storage error onto a status code. Only errors the
// caller can act on carry their message; anything else is a server fault and gets
// a generic body so a DSN, a hostname or a SQL statement cannot leak.
func writeRepositoryError(w http.ResponseWriter, err error) {
	writeError(w, statusFor(err), publicMessage(err))
}

// writeEngineError is the same mapping for lifecycle calls, plus the two states
// that are conflicts rather than bad requests: a cluster that refused to stop in
// time and an engine that is already draining. A failure to reach Kafka or Doris
// is answered as a gateway error with the reason (connection refused, timed
// out, ...) rather than the generic 500: it is the most common way a start goes
// wrong, and "internal error" told the operator nothing they could act on.
func writeEngineError(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrEngineClosed) || errors.Is(err, context.DeadlineExceeded) {
		writeError(w, http.StatusConflict, publicMessage(err))
		return
	}
	if reason, ok := connectionFailure(err); ok {
		writeError(w, http.StatusBadGateway, "could not reach an external service: "+reason)
		return
	}
	writeError(w, statusFor(err), publicMessage(err))
}

func statusFor(err error) int {
	switch {
	case errors.Is(err, ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, ErrInvalid):
		return http.StatusBadRequest
	default:
		return http.StatusInternalServerError
	}
}

// publicMessage returns text safe to hand to a client: the real message for
// request-caused errors, a fixed string otherwise. Before the split, a MySQL dial
// failure answered "dial tcp 10.0.0.5:3306: connection refused" to anyone.
func publicMessage(err error) string {
	if err == nil {
		return ""
	}
	switch {
	case errors.Is(err, ErrNotFound), errors.Is(err, ErrInvalid), errors.Is(err, ErrEngineClosed):
		return err.Error()
	case errors.Is(err, context.DeadlineExceeded):
		return "operation timed out"
	default:
		return "internal error"
	}
}

// restartMessage is the text for a restartError: the configuration was stored
// but the running pipeline could not be restarted. A connection failure is the
// usual cause and gets the same readable reason a failed start gets.
func restartMessage(err error) string {
	if reason, ok := connectionFailure(err); ok {
		return "could not reach an external service: " + reason
	}
	return publicMessage(err)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func pathParts(path string) []string {
	raw := strings.Split(strings.Trim(path, "/"), "/")
	parts := raw[:0]
	for _, part := range raw {
		if part != "" {
			parts = append(parts, part)
		}
	}
	return parts
}

// idPattern is the shape every generated ID has (newID produces
// "cluster-<unixnano>"). Rejecting anything else at the edge keeps odd values
// out of storage and out of the rendered dashboard.
var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// validID reports whether id is safe to use as a resource identifier, writing a
// 404 when it is not so probing cannot distinguish invalid from missing.
func validID(w http.ResponseWriter, r *http.Request, id string) bool {
	if idPattern.MatchString(id) {
		return true
	}
	http.NotFound(w, r)
	return false
}
