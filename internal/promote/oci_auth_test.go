package promote

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// A8: a quoted value keeps its commas, so a pull,push scope reaches the
// token service whole.
func TestParseAuthParams(t *testing.T) {
	got := parseAuthParams(`realm="https://gitlab.example/jwt/auth", service="container_registry",scope="repository:org/app:pull,push", error=insufficient_scope, note="say \"hi\""`)
	want := map[string]string{
		"realm":   "https://gitlab.example/jwt/auth",
		"service": "container_registry",
		"scope":   "repository:org/app:pull,push",
		"error":   "insufficient_scope",
		"note":    `say "hi"`,
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q", k, got[k], v)
		}
	}
	if len(got) != len(want) {
		t.Errorf("got %d params %v, want %d", len(got), got, len(want))
	}
}

// tokenRegistry is a registry whose token service counts requests and
// issues a new token each time, valid for expiresIn seconds.
type tokenRegistry struct {
	mu        sync.Mutex
	issued    int
	valid     map[string]bool
	scopes    []string
	expiresIn int
}

func (r *tokenRegistry) server(t *testing.T) *httptest.Server {
	t.Helper()
	var srvURL string
	mux := http.NewServeMux()
	mux.HandleFunc("/token", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		r.issued++
		tok := "tok-" + string(rune('a'+r.issued))
		r.valid[tok] = true
		r.scopes = append(r.scopes, req.URL.Query().Get("scope"))
		r.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"token": tok, "expires_in": r.expiresIn})
	})
	mux.HandleFunc("/v2/org/app/manifests/", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		ok := r.valid[strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer ")]
		r.mu.Unlock()
		if !ok {
			w.Header().Set("WWW-Authenticate", `Bearer realm="`+srvURL+`/token",service="reg",scope="repository:org/app:pull,push"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Docker-Content-Digest", "sha256:abc")
		w.WriteHeader(http.StatusOK)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	srvURL = srv.URL
	return srv
}

// A11: a token is reused until it expires, renewed after, and dropped when
// the registry refuses it.
func TestOCITokenCache(t *testing.T) {
	reg := &tokenRegistry{valid: map[string]bool{}, expiresIn: 300}
	srv := reg.server(t)
	p := NewOCIPromoter(OCIConfig{Username: "reader", Password: "pw", Insecure: true})
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	p.now = func() time.Time { return now }
	url := "oci://" + strings.TrimPrefix(srv.URL, "http://") + "/org/app"
	head := func() {
		t.Helper()
		m, err := p.HeadManifest(context.Background(), url, "1.0.0-dev1")
		if err != nil || m.Digest != "sha256:abc" {
			t.Fatalf("HeadManifest = %+v, %v", m, err)
		}
	}
	issued := func() int { reg.mu.Lock(); defer reg.mu.Unlock(); return reg.issued }

	for range 5 {
		head()
	}
	if n := issued(); n != 1 {
		t.Fatalf("5 checks asked for %d tokens, want 1", n)
	}
	if got := reg.scopes[0]; got != "repository:org/app:pull,push" {
		t.Fatalf("token service got scope %q (A8)", got)
	}

	now = now.Add(295 * time.Second) // inside the 10s renewal margin
	head()
	if n := issued(); n != 2 {
		t.Fatalf("after expiry, %d tokens issued, want 2", n)
	}

	reg.mu.Lock()
	clear(reg.valid) // the registry revokes every token
	reg.mu.Unlock()
	head()
	if n := issued(); n != 3 {
		t.Fatalf("after a refused token, %d tokens issued, want 3", n)
	}
}
