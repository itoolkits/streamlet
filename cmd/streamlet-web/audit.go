package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// auditCapacity is how many state-changing requests are remembered. The log is
// in memory: it answers "who stopped this cluster just now", which is what the
// console needs after a refresh, and every entry is also written to the server
// log for the longer-term record.
const auditCapacity = 500

// AuditEntry is one state-changing request and how it ended.
type AuditEntry struct {
	Time       time.Time `json:"time"`
	Action     string    `json:"action"`
	Target     string    `json:"target,omitempty"`
	Detail     string    `json:"detail,omitempty"`
	Status     int       `json:"status"`
	OK         bool      `json:"ok"`
	RemoteAddr string    `json:"remoteAddr"`
}

// auditNote is what a handler can add to the entry for its own request. The
// path says which object a request acted on, except for the requests whose
// object is in the body (a create, a bulk request); those handlers name it here.
//
// The middleware creates one note per request and puts it in the request
// context before calling the handler; the handler fills in the same note. A
// handler cannot hand a new context back to the middleware, so the note has to
// be a shared value rather than something the handler stores. It is written
// once, before the response is written, and read after the handler returns.
type auditNote struct {
	target string
	detail string
}

type auditNoteKey struct{}

// withAuditNote records the target and a short outcome for the audit entry of
// this request. It is a no-op when the request did not come through
// auditRequests, which is the case in tests that call a handler directly.
func withAuditNote(r *http.Request, target, detail string) *http.Request {
	if note, ok := r.Context().Value(auditNoteKey{}).(*auditNote); ok && note != nil {
		note.target = target
		note.detail = detail
	}
	return r
}

// auditLog is a bounded, in-memory record of state-changing requests.
type auditLog struct {
	mu      sync.Mutex
	entries []AuditEntry
	logger  *log.Logger
	now     func() time.Time
}

func newAuditLog(logger *log.Logger) *auditLog {
	return &auditLog{logger: logger, now: time.Now}
}

func (l *auditLog) add(entry AuditEntry) {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.entries = append(l.entries, entry)
	if len(l.entries) > auditCapacity {
		l.entries = l.entries[len(l.entries)-auditCapacity:]
	}
	logger := l.logger
	l.mu.Unlock()
	if logger != nil {
		logger.Printf("audit: action=%s target=%s detail=%s status=%d ok=%t remote=%s",
			entry.Action, entry.Target, entry.Detail, entry.Status, entry.OK, entry.RemoteAddr)
	}
}

// recent returns up to limit entries, newest first.
func (l *auditLog) recent(limit int) []AuditEntry {
	if l == nil {
		return nil
	}
	if limit <= 0 || limit > auditCapacity {
		limit = auditCapacity
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]AuditEntry, 0, limit)
	for i := len(l.entries) - 1; i >= 0 && len(out) < limit; i-- {
		out = append(out, l.entries[i])
	}
	return out
}

// auditRequests records every non-GET request under /api, including the ones
// the security chain rejects: a 401 or a 403 on "stop cluster" is exactly the
// kind of attempt an operator wants to see. It is the outermost wrapper so it
// sees the status the client got.
func (a *App) auditRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodOptions ||
			!strings.HasPrefix(r.URL.Path, "/api/") {
			next.ServeHTTP(w, r)
			return
		}
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		note := &auditNote{}
		next.ServeHTTP(recorder, r.WithContext(context.WithValue(r.Context(), auditNoteKey{}, note)))
		action, target := auditAction(r.Method, r.URL.Path)
		detail := note.detail
		if note.target != "" {
			target = note.target
		}
		a.audit.add(AuditEntry{
			Time:       a.audit.now(),
			Action:     action,
			Target:     target,
			Detail:     detail,
			Status:     recorder.status,
			OK:         recorder.status >= 200 && recorder.status < 300,
			RemoteAddr: remoteHost(r.RemoteAddr),
		})
	})
}

// auditAction turns a method and path into a stable action name and the object
// it acted on. Anything that does not match a known route is recorded verbatim,
// so a new endpoint is audited before anyone remembers to name it.
func auditAction(method, path string) (string, string) {
	parts := pathParts(strings.TrimPrefix(path, "/api/"))
	fallback := method + " " + path
	if len(parts) == 0 {
		return fallback, ""
	}
	switch parts[0] {
	case "clusters":
		switch {
		case len(parts) == 1 && method == http.MethodPost:
			return "cluster.create", ""
		case len(parts) == 2 && parts[1] == "bulk":
			return "cluster.bulk", ""
		case len(parts) == 2 && parts[1] == "test":
			return "cluster.test", ""
		case len(parts) == 2 && method == http.MethodPut:
			return "cluster.update", parts[1]
		case len(parts) == 2 && method == http.MethodDelete:
			return "cluster.delete", parts[1]
		case len(parts) == 3 && parts[2] == "test":
			return "cluster.test", parts[1]
		case len(parts) == 3 && parts[2] == "start":
			return "cluster.start", parts[1]
		case len(parts) == 3 && parts[2] == "stop":
			return "cluster.stop", parts[1]
		case len(parts) == 3 && parts[2] == "restart":
			return "cluster.restart", parts[1]
		}
	case "rules":
		switch {
		case len(parts) == 1 && method == http.MethodPost:
			return "rule.create", ""
		case len(parts) == 2 && parts[1] == "bulk":
			return "rule.bulk", ""
		case len(parts) == 2 && method == http.MethodPut:
			return "rule.update", parts[1]
		case len(parts) == 2 && method == http.MethodDelete:
			return "rule.delete", parts[1]
		}
	}
	return fallback, ""
}

// remoteHost is the caller's address without the source port. The address comes
// from the connection, never from a forwarded header, so it cannot be spoofed
// by the client.
func remoteHost(remoteAddr string) string {
	if host, _, err := net.SplitHostPort(remoteAddr); err == nil {
		return host
	}
	return remoteAddr
}

func (a *App) handleAudit(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	limit := auditCapacity
	if raw := r.URL.Query().Get("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			writeError(w, http.StatusBadRequest, "limit must be a positive integer")
			return
		}
		limit = parsed
	}
	entries := a.audit.recent(limit)
	if entries == nil {
		entries = []AuditEntry{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": entries, "capacity": auditCapacity})
}
