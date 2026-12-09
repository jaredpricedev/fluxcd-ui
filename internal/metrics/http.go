package metrics

import (
	"net/http"
	"strconv"
	"time"
)

// RouteUnmatched labels requests that no route pattern matched, so that
// arbitrary paths never become label values.
const RouteUnmatched = "unmatched"

// Instrument counts and times the requests served by next. route names the
// route a request matches, from a bounded set (such as the ServeMux
// pattern); when nil, or when it returns "", the pattern the ServeMux
// recorded in the request (Request.Pattern) is used, and failing that
// RouteUnmatched.
func (m *Metrics) Instrument(next http.Handler, route func(*http.Request) string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &statusWriter{ResponseWriter: w}
		defer func() {
			name := ""
			if route != nil {
				name = route(r)
			}
			if name == "" {
				name = r.Pattern
			}
			if name == "" {
				name = RouteUnmatched
			}
			code := rw.status
			if code == 0 {
				code = http.StatusOK
			}
			method := normalizeMethod(r.Method)
			m.requests.WithLabelValues(method, strconv.Itoa(code), name).Inc()
			m.duration.WithLabelValues(method, name).Observe(time.Since(start).Seconds())
		}()
		next.ServeHTTP(rw, r)
	})
}

// normalizeMethod keeps the method label bounded.
func normalizeMethod(m string) string {
	switch m {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodOptions:
		return m
	default:
		return "OTHER"
	}
}

// statusWriter records the status code written. Unwrap lets
// http.ResponseController reach the underlying writer's Flush, which the
// server-sent event stream needs.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	if w.status == 0 && code >= 200 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
