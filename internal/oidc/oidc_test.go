package oidc

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
)

func TestExtractGroupsKeycloakFormats(t *testing.T) {
	claims := map[string]any{
		"groups": []any{"/k8s-engineers", "/platform/sre", "k8s-engineers"},
		"realm_access": map[string]any{
			"roles": []any{"flux-admin", "offline_access"},
		},
		"resource_access": map[string]any{
			"fluxcd-ui": map[string]any{
				"roles": []any{"operator"},
			},
		},
	}
	got := extractGroups(claims, "groups", "fluxcd-ui")
	want := []string{"flux-admin", "k8s-engineers", "offline_access", "operator", "platform/sre"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("groups = %v, want %v", got, want)
	}
}

func TestOIDCFullFlowAndKeycloakGroupGate(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signJWT := func(claims map[string]any) string {
		hdr, _ := json.Marshal(map[string]string{"alg": "RS256", "kid": "k1"})
		pay, _ := json.Marshal(claims)
		unsigned := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(pay)
		h := sha256.Sum256([]byte(unsigned))
		sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, h[:])
		if err != nil {
			t.Fatal(err)
		}
		return unsigned + "." + base64.RawURLEncoding.EncodeToString(sig)
	}

	var idpURL string
	var issuedGroups []string
	var lastNonce string

	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(discoveryDoc{
			Issuer:                idpURL,
			AuthorizationEndpoint: idpURL + "/auth",
			TokenEndpoint:         idpURL + "/token",
			JWKSURI:               idpURL + "/jwks",
			EndSessionEndpoint:    idpURL + "/logout",
		})
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(jwksDoc{Keys: []jwkKey{{
			Kty: "RSA", Kid: "k1", Use: "sig", Alg: "RS256",
			N: base64.RawURLEncoding.EncodeToString(priv.PublicKey.N.Bytes()),
			E: base64.RawURLEncoding.EncodeToString(big.NewInt(int64(priv.PublicKey.E)).Bytes()),
		}}})
	})
	mux.HandleFunc("/token", func(w http.ResponseWriter, _ *http.Request) {
		idTok := signJWT(map[string]any{
			"iss":                idpURL,
			"aud":                "fluxcd-ui",
			"exp":                time.Now().Add(time.Hour).Unix(),
			"nonce":              lastNonce,
			"preferred_username": "jared",
			"email":              "jared@example.com",
			"groups":             issuedGroups,
		})
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  "at-123",
			"token_type":    "Bearer",
			"expires_in":    3600,
			"refresh_token": "rt-123",
			"id_token":      idTok,
		})
	})

	idp := httptest.NewServer(mux)
	defer idp.Close()
	idpURL = idp.URL

	prov, err := New(context.Background(), Config{
		IssuerURL:     idpURL,
		ClientID:      "fluxcd-ui",
		ClientSecret:  "secret",
		AllowedGroups: []string{"k8s-engineers"},
		SessionSecret: "test-secret-key-for-unit-tests",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	var gotID authz.Identity
	protected := prov.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotID, _ = authz.IdentityFromContext(r.Context())
		_, _ = w.Write([]byte("ok:" + gotID.User))
	}))

	// 1. Unauthenticated redirects to /auth/login.
	rec := httptest.NewRecorder()
	protected.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/promotions", nil))
	if rec.Code != http.StatusFound || !strings.HasPrefix(rec.Header().Get("Location"), "/auth/login?next=") {
		t.Fatalf("unauthenticated = %d %q", rec.Code, rec.Header().Get("Location"))
	}

	// Helper to run login + callback with given groups.
	loginWith := func(groups []string) []*http.Cookie {
		issuedGroups = groups
		loginRec := httptest.NewRecorder()
		protected.ServeHTTP(loginRec, httptest.NewRequest(http.MethodGet, "/auth/login?next=/promotions", nil))
		if loginRec.Code != http.StatusFound {
			t.Fatalf("login status = %d", loginRec.Code)
		}
		loc, _ := url.Parse(loginRec.Header().Get("Location"))
		state := loc.Query().Get("state")
		lastNonce = loc.Query().Get("nonce")

		cbReq := httptest.NewRequest(http.MethodGet, "/auth/callback?code=abc&state="+state, nil)
		for _, c := range loginRec.Result().Cookies() {
			cbReq.AddCookie(c)
		}
		cbRec := httptest.NewRecorder()
		protected.ServeHTTP(cbRec, cbReq)
		if cbRec.Code != http.StatusFound || cbRec.Header().Get("Location") != "/promotions" {
			t.Fatalf("callback = %d %q body=%s", cbRec.Code, cbRec.Header().Get("Location"), cbRec.Body.String())
		}
		return cbRec.Result().Cookies()
	}

	// 2. Non-k8s-engineer user gets 403 Access Denied.
	deniedCookies := loginWith([]string{"/marketing"})
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	for _, c := range deniedCookies {
		req.AddCookie(c)
	}
	rec = httptest.NewRecorder()
	protected.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "Access Denied") {
		t.Fatalf("non-member status = %d", rec.Code)
	}

	// 3. Keycloak "/k8s-engineers" member is allowed and identity is injected.
	okCookies := loginWith([]string{"/k8s-engineers"})
	req = httptest.NewRequest(http.MethodGet, "/", nil)
	for _, c := range okCookies {
		req.AddCookie(c)
	}
	rec = httptest.NewRecorder()
	protected.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "ok:jared" {
		t.Fatalf("member = %d %q", rec.Code, rec.Body.String())
	}
	if !authz.HasAnyGroup(gotID.Groups, []string{"k8s-engineers"}) {
		t.Fatalf("groups not propagated: %v", gotID.Groups)
	}

	// 4. Logout clears session and redirects to Keycloak end_session_endpoint.
	outReq := httptest.NewRequest(http.MethodGet, "/auth/logout", nil)
	for _, c := range okCookies {
		outReq.AddCookie(c)
	}
	outRec := httptest.NewRecorder()
	protected.ServeHTTP(outRec, outReq)
	if outRec.Code != http.StatusFound || !strings.HasPrefix(outRec.Header().Get("Location"), idpURL+"/logout?") {
		t.Fatalf("logout = %d %q", outRec.Code, outRec.Header().Get("Location"))
	}
}
