package promote

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestOCIPromoterRetagWithBearerAuth(t *testing.T) {
	var pushedTag, pushedCT, pushedBody string
	var srvURL string

	mux := http.NewServeMux()
	mux.HandleFunc("/token", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"token": "tok-123"})
	})
	mux.HandleFunc("/v2/org/app/manifests/", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok-123" {
			w.Header().Set("WWW-Authenticate", `Bearer realm="`+srvURL+`/token",service="reg",scope="repository:org/app:pull,push"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		tag := strings.TrimPrefix(r.URL.Path, "/v2/org/app/manifests/")
		switch r.Method {
		case http.MethodGet:
			if tag != "1.5.0" {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
			w.Header().Set("Docker-Content-Digest", "sha256:abcdef123456")
			_, _ = w.Write([]byte(`{"schemaVersion":2}`))
		case http.MethodPut:
			pushedTag = tag
			pushedCT = r.Header.Get("Content-Type")
			b, _ := io.ReadAll(r.Body)
			pushedBody = string(b)
			w.WriteHeader(http.StatusCreated)
		}
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()
	srvURL = srv.URL

	host := strings.TrimPrefix(srv.URL, "http://")
	p := NewOCIPromoter(OCIConfig{Username: "bot", Password: "pw", Insecure: true})
	dig, err := p.Retag(context.Background(), "oci://"+host+"/org/app", "1.5.0", "staging")
	if err != nil {
		t.Fatal(err)
	}
	if dig != "sha256:abcdef123456" || pushedTag != "staging" || pushedCT != "application/vnd.oci.image.manifest.v1+json" || pushedBody != `{"schemaVersion":2}` {
		t.Fatalf("unexpected push: dig=%q tag=%q ct=%q body=%q", dig, pushedTag, pushedCT, pushedBody)
	}
}

func TestGitHubPRPromoter(t *testing.T) {
	var createdBranch, prTitle string
	mux := http.NewServeMux()
	mux.HandleFunc("/repos/org/fleet/git/ref/heads/main", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"object": map[string]string{"sha": "deadbeef"}})
	})
	mux.HandleFunc("/repos/org/fleet/git/refs", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		createdBranch = body["ref"]
		w.WriteHeader(http.StatusCreated)
	})
	mux.HandleFunc("/repos/org/fleet/contents/clusters/prod/payments-api.yaml", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusCreated)
	})
	mux.HandleFunc("/repos/org/fleet/pulls", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		prTitle = body["title"]
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"html_url": "https://github.com/org/fleet/pull/42", "number": 42})
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	gp, err := NewGitPRPromoter(GitConfig{Provider: "github", BaseURL: srv.URL, Token: "ghp_test"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := gp.OpenPromotionPR(context.Background(), &Plan{
		Kind: "OCIRepository", Namespace: "flux-system", Name: "payments-api",
		FromCluster: "staging", ToCluster: "prod", ToTier: "prod",
		FromVersion: "1.5.0", ToVersion: "1.4.2", BumpType: "minor",
		GitRepo: "org/fleet", GitBranch: "main", GitPath: "clusters/prod/",
		ProposedYAML: "spec:\n  ref:\n    tag: \"1.5.0\"\n",
	}, "jared")
	if err != nil {
		t.Fatal(err)
	}
	if res.Number != 42 || res.URL != "https://github.com/org/fleet/pull/42" {
		t.Fatalf("pr = %+v", res)
	}
	if createdBranch != "refs/heads/promote/prod-payments-api-1.5.0" || !strings.Contains(prTitle, "1.5.0") {
		t.Fatalf("branch=%q title=%q", createdBranch, prTitle)
	}
}

func TestOCIPromoterHeadAndInspectManifest(t *testing.T) {
	var headCalls, getCalls int
	mux := http.NewServeMux()
	mux.HandleFunc("/v2/org/app/manifests/", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			headCalls++
			w.Header().Set("Docker-Content-Digest", "sha256:9999aaaa")
			w.Header().Set("Last-Modified", "Wed, 09 Dec 2026 12:00:00 GMT")
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			getCalls++
			w.Header().Set("Docker-Content-Digest", "sha256:9999aaaa")
			_, _ = w.Write([]byte(`{"schemaVersion":2,"annotations":{"org.opencontainers.image.revision":"commit-abc","org.opencontainers.image.created":"2026-12-09T12:00:00Z"}}`))
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	host := strings.TrimPrefix(srv.URL, "http://")
	p := NewOCIPromoter(OCIConfig{Insecure: true})

	head, err := p.HeadManifest(context.Background(), "oci://"+host+"/org/app", "1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	if headCalls != 1 || getCalls != 0 || head.Digest != "sha256:9999aaaa" || head.LastModified.IsZero() {
		t.Fatalf("HeadManifest = %+v (head=%d get=%d)", head, headCalls, getCalls)
	}

	inspected, err := p.InspectManifest(context.Background(), "oci://"+host+"/org/app", head.Digest)
	if err != nil {
		t.Fatal(err)
	}
	if getCalls != 1 || inspected.Revision != "commit-abc" || inspected.Created.IsZero() {
		t.Fatalf("InspectManifest = %+v (get=%d)", inspected, getCalls)
	}
}
