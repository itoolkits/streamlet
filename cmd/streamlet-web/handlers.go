package main

import (
	"context"
	"encoding/json"
	"errors"
	"html/template"
	"net/http"
	"strings"
	"time"
)

type App struct {
	repo   Repository
	engine *Engine
	tpl    *template.Template
}

func NewApp(repo Repository, engine *Engine) *App {
	return &App{repo: repo, engine: engine, tpl: template.Must(template.New("index").Parse(indexHTML))}
}

func (a *App) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", a.handleIndex)
	mux.HandleFunc("/api/clusters", a.handleClusters)
	mux.HandleFunc("/api/clusters/", a.handleCluster)
	mux.HandleFunc("/api/rules", a.handleRules)
	mux.HandleFunc("/api/rules/", a.handleRule)
	mux.HandleFunc("/api/runtime", a.handleRuntime)
	return mux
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
	_ = a.tpl.Execute(w, map[string]any{"Title": "Streamlet Web"})
}

func (a *App) handleClusters(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		clusters, err := a.repo.ListClusters(r.Context())
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, clusters)
	case http.MethodPost:
		var cluster ClusterConfig
		if !decodeJSON(w, r, &cluster) {
			return
		}
		saved, err := a.repo.SaveCluster(r.Context(), cluster)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusCreated, saved)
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
	id := parts[0]
	if len(parts) == 3 && parts[1] == "runtime" && parts[2] == "detail" {
		a.handleClusterRuntimeDetail(w, r, id)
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
		writeJSON(w, http.StatusOK, cluster)
	case http.MethodPut:
		var cluster ClusterConfig
		if !decodeJSON(w, r, &cluster) {
			return
		}
		cluster.ID = id
		saved, err := a.repo.SaveCluster(r.Context(), cluster)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		_ = a.restartIfRunning(r.Context(), id)
		writeJSON(w, http.StatusOK, saved)
	case http.MethodDelete:
		_ = a.engine.StopCluster(r.Context(), id)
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
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "started"})
	case "stop":
		if err := a.engine.StopCluster(r.Context(), id); err != nil && !errors.Is(err, ErrNotFound) {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "stopped"})
	case "restart":
		if err := a.engine.RestartCluster(r.Context(), id); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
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
	default:
		http.NotFound(w, r)
	}
}

func (a *App) handleRules(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		rules, err := a.repo.ListRules(r.Context(), r.URL.Query().Get("clusterID"))
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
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
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		_ = a.restartIfRunning(r.Context(), saved.ClusterID)
		writeJSON(w, http.StatusCreated, saved)
	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (a *App) handleRule(w http.ResponseWriter, r *http.Request) {
	parts := pathParts(strings.TrimPrefix(r.URL.Path, "/api/rules/"))
	if len(parts) != 1 {
		http.NotFound(w, r)
		return
	}
	id := parts[0]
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
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		_ = a.restartIfRunning(r.Context(), saved.ClusterID)
		writeJSON(w, http.StatusOK, saved)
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
		_ = a.restartIfRunning(r.Context(), rule.ClusterID)
		writeJSON(w, http.StatusOK, map[string]string{"status": "deleted"})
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
		writeError(w, http.StatusInternalServerError, err.Error())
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

func (a *App) restartIfRunning(ctx context.Context, clusterID string) error {
	if _, ok := a.engine.Snapshot(clusterID); !ok {
		return nil
	}
	restartCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return a.engine.RestartCluster(restartCtx, clusterID)
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dest any) bool {
	defer r.Body.Close()
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dest); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeRepositoryError(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrNotFound) {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	writeError(w, http.StatusInternalServerError, err.Error())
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
