package main

import (
	"crypto/subtle"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// MaxRequestBody bounds every request body. The payloads here are small config
// documents, so a few hundred KB is generous, and the limit is what keeps an
// oversized kafkaTopics array from being decoded straight into memory.
const MaxRequestBody = 256 << 10

// SecurityOptions configures the middleware chain around Routes.
type SecurityOptions struct {
	// AuthToken, when set, is required as "Authorization: Bearer <token>" on every
	// request. Empty means the API is open, which main only permits on loopback.
	AuthToken string
	// TrustedOrigins are the extra origins allowed to make state-changing requests.
	// Same-origin requests are always allowed; anything else is rejected, which is
	// what stops a cross-site form from starting or deleting a cluster.
	TrustedOrigins []string
	// Logger receives one line per request. Nil disables access logging.
	Logger *log.Logger
}

type AppOption func(*App)

// WithSecurity installs the credential, origin and access-log policy.
func WithSecurity(opts SecurityOptions) AppOption {
	return func(a *App) { a.security = opts }
}

// secure wraps next with the full chain. Order matters: reject unauthenticated
// and cross-site requests before touching the body, and log everything.
func (a *App) secure(next http.Handler) http.Handler {
	handler := next
	handler = a.enforceContentType(handler)
	handler = a.limitBody(handler)
	handler = a.enforceOrigin(handler)
	handler = a.authenticate(handler)
	handler = a.logRequests(handler)
	handler = a.auditRequests(handler)
	return handler
}

func (a *App) authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if a.security.AuthToken == "" || isPublicEndpoint(r) {
			next.ServeHTTP(w, r)
			return
		}
		token := bearerToken(r.Header.Get("Authorization"))
		// Constant-time compare so a wrong token cannot be recovered by timing.
		if subtle.ConstantTimeCompare([]byte(token), []byte(a.security.AuthToken)) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="streamlet"`)
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// bearerToken extracts the credential from an Authorization header. RFC 7235
// makes the scheme case-insensitive, so "bearer <token>" is as valid as
// "Bearer <token>"; comparing the prefix literally turned a working client into
// a 401 that looked like a wrong token.
func bearerToken(header string) string {
	header = strings.TrimSpace(header)
	scheme, rest, found := strings.Cut(header, " ")
	if !found || !strings.EqualFold(scheme, "Bearer") {
		return ""
	}
	return strings.TrimSpace(rest)
}

// enforceOrigin is the CSRF guard. Cookies are not used, but a browser will
// happily send a cross-site form POST, and every mutating endpoint here drives a
// real Kafka consumer or Doris writer.
func (a *App) enforceOrigin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodOptions {
			next.ServeHTTP(w, r)
			return
		}
		if !a.originAllowed(r) {
			writeError(w, http.StatusForbidden, "cross-site request rejected")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *App) originAllowed(r *http.Request) bool {
	// Fetch metadata is the reliable signal when the browser sends it.
	switch r.Header.Get("Sec-Fetch-Site") {
	case "same-origin", "none":
		return true
	case "cross-site", "same-site":
		return false
	}
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		// No Origin at all means a non-browser client (curl, the CLI); the bearer
		// token is the control there.
		return true
	}
	parsed, err := url.Parse(origin)
	if err != nil {
		return false
	}
	if strings.EqualFold(parsed.Host, r.Host) {
		return true
	}
	for _, trusted := range a.security.TrustedOrigins {
		if strings.EqualFold(strings.TrimSpace(trusted), origin) {
			return true
		}
	}
	return false
}

func (a *App) limitBody(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// A declared length over the cap is refused before anything is read; a
		// chunked body has no length to check and is caught by the reader, which
		// decodeJSON turns into the same 413.
		if r.ContentLength > MaxRequestBody {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, MaxRequestBody)
		}
		next.ServeHTTP(w, r)
	})
}

// enforceContentType keeps the API off the list of endpoints a plain HTML form
// can submit: forms can only send urlencoded, multipart or text/plain. A body-less
// POST (the start/stop/restart actions) carries nothing to mistype, and the origin
// check already covers it, so only requests that actually send a body are checked.
func (a *App) enforceContentType(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost, http.MethodPut, http.MethodPatch:
		default:
			next.ServeHTTP(w, r)
			return
		}
		if r.ContentLength == 0 && r.Header.Get("Content-Type") == "" {
			next.ServeHTTP(w, r)
			return
		}
		mediaType := r.Header.Get("Content-Type")
		if index := strings.IndexByte(mediaType, ';'); index >= 0 {
			mediaType = mediaType[:index]
		}
		if !strings.EqualFold(strings.TrimSpace(mediaType), "application/json") {
			writeError(w, http.StatusUnsupportedMediaType, "content-type must be application/json")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *App) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if a.security.Logger == nil {
			next.ServeHTTP(w, r)
			return
		}
		started := time.Now()
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(recorder, r)
		// The path is logged raw but only as a log field; nothing renders it back.
		a.security.Logger.Printf("%s %s %d %s %s", r.Method, r.URL.Path, recorder.status, time.Since(started).Round(time.Millisecond), r.RemoteAddr)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status  int
	written bool
}

func (s *statusRecorder) WriteHeader(status int) {
	if !s.written {
		s.status = status
		s.written = true
	}
	s.ResponseWriter.WriteHeader(status)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	s.written = true
	return s.ResponseWriter.Write(b)
}
