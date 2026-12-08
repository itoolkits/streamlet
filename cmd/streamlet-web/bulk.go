package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"
)

// maxBulkIDs bounds one bulk request. The work is done one object at a time, so
// the cap is what keeps a single request from holding a connection while it
// walks thousands of rules.
const maxBulkIDs = 200

type bulkRequest struct {
	IDs    []string `json:"ids"`
	Action string   `json:"action"`
}

// bulkFailure is one object a bulk request could not change. The rest of the
// request still applies: a bulk action that aborts on the first failure leaves
// the operator with a half-applied change and no way to tell what went in.
type bulkFailure struct {
	ID    string `json:"id"`
	Error string `json:"error"`
}

type rulesBulkResponse struct {
	Action        string            `json:"action"`
	Changed       int               `json:"changed"`
	Failed        []bulkFailure     `json:"failed"`
	Restarted     []string          `json:"restarted"`
	RestartErrors map[string]string `json:"restartErrors,omitempty"`
}

type clusterBulkResult struct {
	ID     string `json:"id"`
	OK     bool   `json:"ok"`
	Status string `json:"status,omitempty"`
	Error  string `json:"error,omitempty"`
}

type clustersBulkResponse struct {
	Action  string              `json:"action"`
	Results []clusterBulkResult `json:"results"`
}

func decodeBulk(w http.ResponseWriter, r *http.Request) (bulkRequest, bool) {
	var req bulkRequest
	if !decodeJSON(w, r, &req) {
		return req, false
	}
	req.IDs = cleanStrings(req.IDs)
	if len(req.IDs) == 0 {
		writeError(w, http.StatusBadRequest, "ids is required")
		return req, false
	}
	if len(req.IDs) > maxBulkIDs {
		writeError(w, http.StatusBadRequest, "too many ids: at most 200 per request")
		return req, false
	}
	for _, id := range req.IDs {
		if !idPattern.MatchString(id) {
			writeError(w, http.StatusBadRequest, "invalid id: use 1-128 letters, digits, '-' or '_'")
			return req, false
		}
	}
	return req, true
}

// handleRulesBulk enables, disables or deletes several rules in one request.
// The point of the endpoint is the restart: saving rules one by one restarts a
// running cluster once per rule, so a ten-rule change meant ten pipeline
// restarts. Here every affected cluster is restarted once, after all the rules
// are stored.
func (a *App) handleRulesBulk(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	req, ok := decodeBulk(w, r)
	if !ok {
		return
	}
	var wantEnabled bool
	switch req.Action {
	case "enable":
		wantEnabled = true
	case "disable":
		wantEnabled = false
	case "delete":
	default:
		writeError(w, http.StatusBadRequest, `action must be "enable", "disable" or "delete"`)
		return
	}

	ctx := r.Context()
	response := rulesBulkResponse{Action: req.Action, Failed: []bulkFailure{}, Restarted: []string{}}
	affected := make(map[string]struct{})
	for _, id := range req.IDs {
		rule, err := a.repo.GetRule(ctx, id)
		if err != nil {
			response.Failed = append(response.Failed, bulkFailure{ID: id, Error: publicMessage(err)})
			continue
		}
		switch req.Action {
		case "delete":
			err = a.repo.DeleteRule(ctx, id)
		default:
			if rule.Enabled == wantEnabled {
				// Already in the requested state: nothing to store, and no
				// reason to restart a cluster over it.
				continue
			}
			rule.Enabled = wantEnabled
			_, err = a.repo.SaveRule(ctx, rule)
		}
		if err != nil {
			response.Failed = append(response.Failed, bulkFailure{ID: id, Error: publicMessage(err)})
			continue
		}
		response.Changed++
		affected[rule.ClusterID] = struct{}{}
	}

	clusterIDs := make([]string, 0, len(affected))
	for id := range affected {
		clusterIDs = append(clusterIDs, id)
	}
	sort.Strings(clusterIDs)
	for _, id := range clusterIDs {
		if _, running := a.engine.Snapshot(id); !running {
			continue
		}
		if err := a.restartIfRunning(ctx, id); err != nil {
			if response.RestartErrors == nil {
				response.RestartErrors = make(map[string]string)
			}
			response.RestartErrors[id] = restartMessage(err)
			continue
		}
		response.Restarted = append(response.Restarted, id)
	}
	detail := fmt.Sprintf("%d of %d succeeded", response.Changed, len(req.IDs))
	if len(response.RestartErrors) > 0 {
		detail += fmt.Sprintf("; %d clusters failed to restart", len(response.RestartErrors))
	}
	r = withAuditNote(r, strings.Join(req.IDs, ","), detail)
	writeJSON(w, http.StatusOK, response)
}

// handleClustersBulk starts or stops several clusters. Each cluster reports its
// own outcome, because "start" fails for ordinary reasons (disabled, no enabled
// rule) that must not stop the others from starting.
func (a *App) handleClustersBulk(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	req, ok := decodeBulk(w, r)
	if !ok {
		return
	}
	if req.Action != "start" && req.Action != "stop" {
		writeError(w, http.StatusBadRequest, `action must be "start" or "stop"`)
		return
	}
	response := clustersBulkResponse{Action: req.Action, Results: make([]clusterBulkResult, 0, len(req.IDs))}
	for _, id := range req.IDs {
		result := clusterBulkResult{ID: id}
		switch req.Action {
		case "start":
			if err := a.engine.StartCluster(r.Context(), id); err != nil {
				result.Error = publicMessage(err)
			} else {
				result.OK = true
				result.Status = "started"
			}
		case "stop":
			err := a.engine.StopCluster(r.Context(), id)
			switch {
			case err == nil:
				result.OK = true
				result.Status = "stopped"
			case errors.Is(err, ErrNotFound):
				// Stopping something that was not running is the state the
				// caller asked for, not a failure of the batch.
				result.OK = true
				result.Status = "not running"
			default:
				result.Error = publicMessage(err)
			}
		}
		response.Results = append(response.Results, result)
	}
	succeeded := 0
	for _, result := range response.Results {
		if result.OK {
			succeeded++
		}
	}
	r = withAuditNote(r, strings.Join(req.IDs, ","), fmt.Sprintf("%d of %d succeeded", succeeded, len(req.IDs)))
	writeJSON(w, http.StatusOK, response)
}

// handleClusterTrafficHistory serves the server-side traffic samples. The chart
// used to live only in the page, so a refresh or a second browser started from
// an empty chart; the sampler keeps the last ten minutes regardless of who is
// looking.
func (a *App) handleClusterTrafficHistory(w http.ResponseWriter, r *http.Request, id string) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if _, err := a.repo.GetCluster(r.Context(), id); err != nil {
		writeRepositoryError(w, err)
		return
	}
	samples := a.engine.TrafficHistory(id)
	if samples == nil {
		samples = []TrafficSample{}
	}
	interval := a.engine.sampleInterval
	if interval <= 0 {
		interval = defaultSampleInterval
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"clusterID":       id,
		"intervalSeconds": int(interval / time.Second),
		"samples":         samples,
	})
}

// restartIfRunning restarts a cluster that is currently running so it picks up
// the configuration just stored.
func (a *App) restartIfRunning(ctx context.Context, clusterID string) error {
	if _, ok := a.engine.Snapshot(clusterID); !ok {
		return nil
	}
	// Detach from the request: once the config is stored the restart has to finish
	// on its own budget, otherwise a browser that navigates away mid-request leaves
	// the cluster running the previous rules with no one left to retry.
	restartCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	return a.engine.RestartCluster(restartCtx, clusterID)
}
