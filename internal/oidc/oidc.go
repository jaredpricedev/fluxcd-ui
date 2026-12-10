// Package oidc implements native OpenID Connect authentication with PKCE,
// JWKS ID-token verification, AES-GCM encrypted session cookies, automatic
// refresh-token rotation, and Keycloak group/role extraction.
package oidc

import (
	"context"
	"crypto"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"

	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
)

const (
	sessionCookieName = "fluxcd_ui_session"
	txnCookieName     = "fluxcd_ui_oidc_txn"
	defaultSessionTTL = 8 * time.Hour
	txnTTL            = 10 * time.Minute
	jwksCacheTTL      = 15 * time.Minute
)

// Config configures native OIDC (optimized for Keycloak and standard OIDC IdPs).
type Config struct {
	IssuerURL          string
	ClientID           string
	ClientSecret       string
	ClientSecretFile   string
	PublicURL          string   // e.g. https://flux.example.com (optional; derived from request if empty)
	Scopes             []string // defaults to openid, profile, email, groups
	UsernameClaim      string   // defaults to preferred_username
	GroupsClaim        string   // defaults to groups
	AllowedGroups      []string // if non-empty, only members of these groups can access the UI
	SessionSecret      string   // 32+ byte secret for cookie encryption (random ephemeral key if empty)
	SessionTTL         time.Duration
	InsecureSkipVerify bool
}

type discoveryDoc struct {
	Issuer                string `json:"issuer"`
	AuthorizationEndpoint string `json:"authorization_endpoint"`
	TokenEndpoint         string `json:"token_endpoint"`
	UserinfoEndpoint      string `json:"userinfo_endpoint"`
	JWKSURI               string `json:"jwks_uri"`
	EndSessionEndpoint    string `json:"end_session_endpoint"`
}

type jwksDoc struct {
	Keys []jwkKey `json:"keys"`
}

type jwkKey struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

type sessionPayload struct {
	User         string    `json:"u"`
	Email        string    `json:"e,omitempty"`
	Groups       []string  `json:"g,omitempty"`
	IDTokenHint  string    `json:"idh,omitempty"`
	RefreshToken string    `json:"rt,omitempty"`
	ExpiresAt    time.Time `json:"exp"`
	SessionEnd   time.Time `json:"end"`
}

type txnPayload struct {
	State        string    `json:"s"`
	Nonce        string    `json:"n"`
	CodeVerifier string    `json:"v"`
	Next         string    `json:"next"`
	ExpiresAt    time.Time `json:"exp"`
}

// Provider handles OIDC login, callback, logout, session validation, and
// Keycloak group gating.
type Provider struct {
	cfg    Config
	doc    discoveryDoc
	http   *http.Client
	aead   cipher.AEAD
	log    *slog.Logger
	now    func() time.Time

	jwksMu      sync.RWMutex
	jwksKeys    map[string]crypto.PublicKey
	jwksFetched time.Time
}

// New discovers the OIDC provider endpoints and prepares cookie encryption.
func New(ctx context.Context, cfg Config, log *slog.Logger) (*Provider, error) {
	if strings.TrimSpace(cfg.IssuerURL) == "" {
		return nil, errors.New("oidc issuer URL is required")
	}
	if strings.TrimSpace(cfg.ClientID) == "" {
		return nil, errors.New("oidc client ID is required")
	}
	if cfg.ClientSecret == "" && cfg.ClientSecretFile != "" {
		raw, err := os.ReadFile(cfg.ClientSecretFile)
		if err != nil {
			return nil, fmt.Errorf("reading oidc client secret file: %w", err)
		}
		cfg.ClientSecret = strings.TrimSpace(string(raw))
	}
	if len(cfg.Scopes) == 0 {
		cfg.Scopes = []string{"openid", "profile", "email"}
	}
	if cfg.UsernameClaim == "" {
		cfg.UsernameClaim = "preferred_username"
	}
	if cfg.GroupsClaim == "" {
		cfg.GroupsClaim = "groups"
	}
	if cfg.SessionTTL <= 0 {
		cfg.SessionTTL = defaultSessionTTL
	}
	if log == nil {
		log = slog.Default()
	}

	key := deriveKey(cfg.SessionSecret)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	// The AEAD draws each cookie's nonce itself and puts it in front of
	// the ciphertext, as FIPS 140-3 asks (GODEBUG=fips140=only refuses
	// nonces the caller makes); cookies sealed before keep that layout.
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	if cfg.InsecureSkipVerify {
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // explicit opt-in flag
	}
	hc := &http.Client{Timeout: 15 * time.Second, Transport: transport}

	p := &Provider{
		cfg:      cfg,
		http:     hc,
		aead:     aead,
		log:      log,
		now:      time.Now,
		jwksKeys: map[string]crypto.PublicKey{},
	}
	if err := p.discover(ctx); err != nil {
		return nil, err
	}
	return p, nil
}

func deriveKey(secret string) []byte {
	if secret != "" {
		sum := sha256.Sum256([]byte(secret))
		return sum[:]
	}
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return b
}

func (p *Provider) discover(ctx context.Context) error {
	wellKnown := strings.TrimRight(p.cfg.IssuerURL, "/") + "/.well-known/openid-configuration"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, wellKnown, nil)
	if err != nil {
		return err
	}
	resp, err := p.http.Do(req)
	if err != nil {
		return fmt.Errorf("fetching oidc discovery %s: %w", wellKnown, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("oidc discovery %s returned %s", wellKnown, resp.Status)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&p.doc); err != nil {
		return fmt.Errorf("decoding oidc discovery: %w", err)
	}
	if p.doc.AuthorizationEndpoint == "" || p.doc.TokenEndpoint == "" || p.doc.JWKSURI == "" {
		return errors.New("oidc discovery document missing required endpoints")
	}
	return nil
}

// Middleware enforces OIDC authentication and AllowedGroups membership on all
// protected routes, injecting the verified authz.Identity into the context.
func (p *Provider) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz", "/readyz":
			next.ServeHTTP(w, r)
			return
		case "/auth/login":
			p.handleLogin(w, r)
			return
		case "/auth/callback":
			p.handleCallback(w, r)
			return
		case "/auth/logout":
			p.handleLogout(w, r)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/static/") {
			next.ServeHTTP(w, r)
			return
		}

		sess, err := p.readSession(r)
		if err != nil {
			p.requireLogin(w, r)
			return
		}

		// Refresh access/ID token & groups when expired and a refresh token exists.
		if p.now().After(sess.ExpiresAt) {
			if sess.RefreshToken == "" {
				p.clearCookie(w, r, sessionCookieName)
				p.requireLogin(w, r)
				return
			}
			refreshed, err := p.refreshSession(r.Context(), r, sess)
			if err != nil {
				p.log.Warn("oidc session refresh failed", "user", sess.User, "err", err)
				p.clearCookie(w, r, sessionCookieName)
				p.requireLogin(w, r)
				return
			}
			sess = refreshed
			p.writeCookie(w, r, sessionCookieName, sess, time.Until(sess.SessionEnd))
		}

		if len(p.cfg.AllowedGroups) > 0 && !authz.HasAnyGroup(sess.Groups, p.cfg.AllowedGroups) {
			p.renderForbidden(w, sess)
			return
		}

		id := authz.Identity{User: sess.User, Email: sess.Email, Groups: sess.Groups}
		next.ServeHTTP(w, r.WithContext(authz.WithIdentity(r.Context(), id)))
	})
}

func (p *Provider) requireLogin(w http.ResponseWriter, r *http.Request) {
	loginURL := "/auth/login?next=" + url.QueryEscape(safeNext(r.URL.RequestURI()))
	if r.Header.Get("HX-Request") == "true" {
		w.Header().Set("HX-Redirect", loginURL)
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
		http.Error(w, "authentication required", http.StatusUnauthorized)
		return
	}
	http.Redirect(w, r, loginURL, http.StatusFound)
}

func (p *Provider) handleLogin(w http.ResponseWriter, r *http.Request) {
	state := randomToken(24)
	nonce := randomToken(24)
	verifier := randomToken(32)
	next := safeNext(r.URL.Query().Get("next"))

	txn := txnPayload{
		State:        state,
		Nonce:        nonce,
		CodeVerifier: verifier,
		Next:         next,
		ExpiresAt:    p.now().Add(txnTTL),
	}
	p.writeCookie(w, r, txnCookieName, txn, txnTTL)

	oc := p.oauthConfig(r)
	challenge := pkceChallenge(verifier)
	authURL := oc.AuthCodeURL(state,
		oauth2.SetAuthURLParam("nonce", nonce),
		oauth2.SetAuthURLParam("code_challenge", challenge),
		oauth2.SetAuthURLParam("code_challenge_method", "S256"),
	)
	http.Redirect(w, r, authURL, http.StatusFound)
}

func (p *Provider) handleCallback(w http.ResponseWriter, r *http.Request) {
	if errMsg := r.URL.Query().Get("error"); errMsg != "" {
		desc := r.URL.Query().Get("error_description")
		http.Error(w, fmt.Sprintf("OIDC sign-in failed: %s %s", errMsg, desc), http.StatusUnauthorized)
		return
	}
	var txn txnPayload
	if err := p.readCookie(r, txnCookieName, &txn); err != nil || p.now().After(txn.ExpiresAt) {
		http.Error(w, "OIDC login session expired; please try signing in again.", http.StatusBadRequest)
		return
	}
	p.clearCookie(w, r, txnCookieName)

	if r.URL.Query().Get("state") == "" || r.URL.Query().Get("state") != txn.State {
		http.Error(w, "OIDC state mismatch.", http.StatusBadRequest)
		return
	}
	code := r.URL.Query().Get("code")
	if code == "" {
		http.Error(w, "Missing OIDC authorization code.", http.StatusBadRequest)
		return
	}

	ctx := context.WithValue(r.Context(), oauth2.HTTPClient, p.http)
	oc := p.oauthConfig(r)
	tok, err := oc.Exchange(ctx, code, oauth2.SetAuthURLParam("code_verifier", txn.CodeVerifier))
	if err != nil {
		p.log.Warn("oidc token exchange failed", "err", err)
		http.Error(w, "OIDC token exchange failed.", http.StatusUnauthorized)
		return
	}

	sess, err := p.buildSession(r.Context(), tok, txn.Nonce, p.now().Add(p.cfg.SessionTTL))
	if err != nil {
		p.log.Warn("oidc id token verification failed", "err", err)
		http.Error(w, "OIDC token verification failed: "+err.Error(), http.StatusUnauthorized)
		return
	}
	p.writeCookie(w, r, sessionCookieName, sess, p.cfg.SessionTTL)
	p.log.Info("oidc user signed in", "user", sess.User, "groups", sess.Groups)
	http.Redirect(w, r, safeNext(txn.Next), http.StatusFound)
}

func (p *Provider) handleLogout(w http.ResponseWriter, r *http.Request) {
	var idHint string
	if sess, err := p.readSession(r); err == nil {
		idHint = sess.IDTokenHint
	}
	p.clearCookie(w, r, sessionCookieName)
	p.clearCookie(w, r, txnCookieName)

	if p.doc.EndSessionEndpoint != "" {
		u, err := url.Parse(p.doc.EndSessionEndpoint)
		if err == nil {
			q := u.Query()
			if idHint != "" {
				q.Set("id_token_hint", idHint)
			}
			q.Set("post_logout_redirect_uri", p.baseURL(r)+"/")
			u.RawQuery = q.Encode()
			http.Redirect(w, r, u.String(), http.StatusFound)
			return
		}
	}
	http.Redirect(w, r, "/", http.StatusFound)
}

func (p *Provider) refreshSession(ctx context.Context, r *http.Request, prev sessionPayload) (sessionPayload, error) {
	ctx = context.WithValue(ctx, oauth2.HTTPClient, p.http)
	oc := p.oauthConfig(r)
	src := oc.TokenSource(ctx, &oauth2.Token{RefreshToken: prev.RefreshToken})
	tok, err := src.Token()
	if err != nil {
		return sessionPayload{}, err
	}
	if tok.RefreshToken == "" {
		tok.RefreshToken = prev.RefreshToken
	}
	return p.buildSession(ctx, tok, "", prev.SessionEnd)
}

func (p *Provider) buildSession(ctx context.Context, tok *oauth2.Token, expectedNonce string, sessionEnd time.Time) (sessionPayload, error) {
	rawID, _ := tok.Extra("id_token").(string)
	if rawID == "" {
		return sessionPayload{}, errors.New("provider did not return an id_token")
	}
	claims, err := p.verifyIDToken(ctx, rawID, expectedNonce)
	if err != nil {
		return sessionPayload{}, err
	}
	user := extractUsername(claims, p.cfg.UsernameClaim)
	email, _ := claims["email"].(string)
	groups := extractGroups(claims, p.cfg.GroupsClaim, p.cfg.ClientID)

	// Keycloak setups frequently place group mappers only on the UserInfo
	// endpoint; query it if groups were absent from the ID token.
	if len(groups) == 0 && p.doc.UserinfoEndpoint != "" && tok.AccessToken != "" {
		if ui, err := p.fetchUserInfo(ctx, tok.AccessToken); err == nil {
			if user == "" {
				user = extractUsername(ui, p.cfg.UsernameClaim)
			}
			if email == "" {
				email, _ = ui["email"].(string)
			}
			groups = extractGroups(ui, p.cfg.GroupsClaim, p.cfg.ClientID)
		}
	}
	if user == "" {
		return sessionPayload{}, errors.New("could not determine username from OIDC claims")
	}

	exp := tok.Expiry
	if exp.IsZero() || exp.After(sessionEnd) {
		exp = p.now().Add(15 * time.Minute)
	}
	if exp.After(sessionEnd) {
		exp = sessionEnd
	}
	// Avoid storing huge tokens if not needed; keep refresh token for rotation.
	hint := rawID
	if len(hint) > 2048 {
		hint = ""
	}
	return sessionPayload{
		User:         user,
		Email:        email,
		Groups:       groups,
		IDTokenHint:  hint,
		RefreshToken: tok.RefreshToken,
		ExpiresAt:    exp,
		SessionEnd:   sessionEnd,
	}, nil
}

func (p *Provider) fetchUserInfo(ctx context.Context, accessToken string) (map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.doc.UserinfoEndpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	resp, err := p.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("userinfo status %s", resp.Status)
	}
	var claims map[string]any
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&claims); err != nil {
		return nil, err
	}
	return claims, nil
}

func (p *Provider) verifyIDToken(ctx context.Context, rawJWT, expectedNonce string) (map[string]any, error) {
	parts := strings.Split(rawJWT, ".")
	if len(parts) != 3 {
		return nil, errors.New("malformed JWT")
	}
	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, fmt.Errorf("decoding JWT header: %w", err)
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, fmt.Errorf("decoding JWT payload: %w", err)
	}
	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, fmt.Errorf("decoding JWT signature: %w", err)
	}

	var hdr struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
	}
	if err := json.Unmarshal(headerBytes, &hdr); err != nil {
		return nil, fmt.Errorf("parsing JWT header: %w", err)
	}

	pub, err := p.jwksKey(ctx, hdr.Kid)
	if err != nil {
		return nil, err
	}
	signingInput := []byte(parts[0] + "." + parts[1])
	if err := verifySignature(hdr.Alg, pub, signingInput, sigBytes); err != nil {
		return nil, err
	}

	var claims map[string]any
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return nil, fmt.Errorf("parsing JWT claims: %w", err)
	}

	wantIss := strings.TrimRight(p.doc.Issuer, "/")
	gotIss, _ := claims["iss"].(string)
	if strings.TrimRight(gotIss, "/") != wantIss {
		return nil, fmt.Errorf("issuer mismatch: got %q, want %q", gotIss, wantIss)
	}
	if !audienceMatches(claims["aud"], claims["azp"], p.cfg.ClientID) {
		return nil, errors.New("audience mismatch")
	}
	expFloat, ok := claims["exp"].(float64)
	if !ok || p.now().Unix() > int64(expFloat)+30 {
		return nil, errors.New("token expired")
	}
	if expectedNonce != "" {
		gotNonce, _ := claims["nonce"].(string)
		if gotNonce != expectedNonce {
			return nil, errors.New("nonce mismatch")
		}
	}
	return claims, nil
}

func (p *Provider) jwksKey(ctx context.Context, kid string) (crypto.PublicKey, error) {
	p.jwksMu.RLock()
	if time.Since(p.jwksFetched) < jwksCacheTTL {
		if k, ok := lookupKey(p.jwksKeys, kid); ok {
			p.jwksMu.RUnlock()
			return k, nil
		}
	}
	p.jwksMu.RUnlock()

	if err := p.refreshJWKS(ctx); err != nil {
		return nil, err
	}
	p.jwksMu.RLock()
	defer p.jwksMu.RUnlock()
	k, ok := lookupKey(p.jwksKeys, kid)
	if !ok {
		return nil, fmt.Errorf("signing key %q not found in JWKS", kid)
	}
	return k, nil
}

func lookupKey(keys map[string]crypto.PublicKey, kid string) (crypto.PublicKey, bool) {
	if kid != "" {
		k, ok := keys[kid]
		return k, ok
	}
	for _, k := range keys {
		return k, true
	}
	return nil, false
}

func (p *Provider) refreshJWKS(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.doc.JWKSURI, nil)
	if err != nil {
		return err
	}
	resp, err := p.http.Do(req)
	if err != nil {
		return fmt.Errorf("fetching JWKS: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("JWKS endpoint returned %s", resp.Status)
	}
	var doc jwksDoc
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&doc); err != nil {
		return fmt.Errorf("decoding JWKS: %w", err)
	}
	parsed := map[string]crypto.PublicKey{}
	for _, k := range doc.Keys {
		if k.Use != "" && k.Use != "sig" {
			continue
		}
		pub, err := parseJWK(k)
		if err != nil {
			continue
		}
		parsed[k.Kid] = pub
	}
	p.jwksMu.Lock()
	p.jwksKeys = parsed
	p.jwksFetched = time.Now()
	p.jwksMu.Unlock()
	return nil
}

func parseJWK(k jwkKey) (crypto.PublicKey, error) {
	switch k.Kty {
	case "RSA":
		nb, err := base64.RawURLEncoding.DecodeString(k.N)
		if err != nil {
			return nil, err
		}
		eb, err := base64.RawURLEncoding.DecodeString(k.E)
		if err != nil {
			return nil, err
		}
		n := new(big.Int).SetBytes(nb)
		e := int(new(big.Int).SetBytes(eb).Int64())
		return &rsa.PublicKey{N: n, E: e}, nil
	case "EC":
		var curve elliptic.Curve
		switch k.Crv {
		case "P-256":
			curve = elliptic.P256()
		case "P-384":
			curve = elliptic.P384()
		case "P-521":
			curve = elliptic.P521()
		default:
			return nil, fmt.Errorf("unsupported curve %q", k.Crv)
		}
		xb, err := base64.RawURLEncoding.DecodeString(k.X)
		if err != nil {
			return nil, err
		}
		yb, err := base64.RawURLEncoding.DecodeString(k.Y)
		if err != nil {
			return nil, err
		}
		return &ecdsa.PublicKey{Curve: curve, X: new(big.Int).SetBytes(xb), Y: new(big.Int).SetBytes(yb)}, nil
	default:
		return nil, fmt.Errorf("unsupported JWK type %q", k.Kty)
	}
}

func verifySignature(alg string, pub crypto.PublicKey, msg, sig []byte) error {
	switch alg {
	case "RS256", "RS384", "RS512":
		rk, ok := pub.(*rsa.PublicKey)
		if !ok {
			return errors.New("expected RSA public key")
		}
		h := hashFor(alg)
		d := h.New()
		d.Write(msg)
		return rsa.VerifyPKCS1v15(rk, h, d.Sum(nil), sig)
	case "ES256", "ES384", "ES512":
		ek, ok := pub.(*ecdsa.PublicKey)
		if !ok {
			return errors.New("expected ECDSA public key")
		}
		h := hashFor(alg)
		d := h.New()
		d.Write(msg)
		keyBytes := (ek.Curve.Params().BitSize + 7) / 8
		if len(sig) != 2*keyBytes {
			return errors.New("invalid ECDSA signature length")
		}
		r := new(big.Int).SetBytes(sig[:keyBytes])
		s := new(big.Int).SetBytes(sig[keyBytes:])
		if !ecdsa.Verify(ek, d.Sum(nil), r, s) {
			return errors.New("invalid ECDSA signature")
		}
		return nil
	default:
		return fmt.Errorf("unsupported JWT algorithm %q", alg)
	}
}

func hashFor(alg string) crypto.Hash {
	switch alg {
	case "RS384", "ES384":
		return crypto.SHA384
	case "RS512", "ES512":
		return crypto.SHA512
	default:
		return crypto.SHA256
	}
}

func audienceMatches(aud, azp any, clientID string) bool {
	switch v := aud.(type) {
	case string:
		if v == clientID {
			return true
		}
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok && s == clientID {
				return true
			}
		}
	}
	if s, ok := azp.(string); ok && s == clientID {
		return true
	}
	return false
}

func extractUsername(claims map[string]any, claim string) string {
	for _, k := range []string{claim, "preferred_username", "email", "sub"} {
		if v, ok := claims[k].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// extractGroups reads groups from the configured claim plus Keycloak's
// realm_access.roles and resource_access.<clientID>.roles, normalizing leading
// slashes ("/k8s-engineers" -> "k8s-engineers").
func extractGroups(claims map[string]any, claim, clientID string) []string {
	seen := map[string]bool{}
	var out []string
	add := func(g string) {
		g = authz.NormalizeGroup(g)
		if g != "" && !seen[g] {
			seen[g] = true
			out = append(out, g)
		}
	}
	addSlice := func(v any) {
		switch items := v.(type) {
		case []any:
			for _, it := range items {
				if s, ok := it.(string); ok {
					add(s)
				}
			}
		case []string:
			for _, s := range items {
				add(s)
			}
		case string:
			for part := range strings.SplitSeq(items, ",") {
				add(part)
			}
		}
	}

	addSlice(claims[claim])
	if ra, ok := claims["realm_access"].(map[string]any); ok {
		addSlice(ra["roles"])
	}
	if res, ok := claims["resource_access"].(map[string]any); ok {
		if client, ok := res[clientID].(map[string]any); ok {
			addSlice(client["roles"])
		}
	}
	slices.Sort(out)
	return out
}

func (p *Provider) oauthConfig(r *http.Request) *oauth2.Config {
	return &oauth2.Config{
		ClientID:     p.cfg.ClientID,
		ClientSecret: p.cfg.ClientSecret,
		RedirectURL:  p.baseURL(r) + "/auth/callback",
		Scopes:       p.cfg.Scopes,
		Endpoint: oauth2.Endpoint{
			AuthURL:  p.doc.AuthorizationEndpoint,
			TokenURL: p.doc.TokenEndpoint,
		},
	}
}

func (p *Provider) baseURL(r *http.Request) string {
	if p.cfg.PublicURL != "" {
		return strings.TrimRight(p.cfg.PublicURL, "/")
	}
	scheme := "http"
	if r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") {
		scheme = "https"
	}
	return scheme + "://" + r.Host
}

func (p *Provider) readSession(r *http.Request) (sessionPayload, error) {
	var sess sessionPayload
	if err := p.readCookie(r, sessionCookieName, &sess); err != nil {
		return sess, err
	}
	if p.now().After(sess.SessionEnd) || sess.User == "" {
		return sessionPayload{}, errors.New("session expired")
	}
	return sess, nil
}

func (p *Provider) writeCookie(w http.ResponseWriter, r *http.Request, name string, payload any, ttl time.Duration) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	sealed := p.aead.Seal(nil, nil, raw, nil)
	secure := r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") || strings.HasPrefix(p.cfg.PublicURL, "https://")
	http.SetCookie(w, &http.Cookie{
		Name:     name,
		Value:    base64.RawURLEncoding.EncodeToString(sealed),
		Path:     "/",
		MaxAge:   max(int(ttl.Seconds()), 1),
		HttpOnly: true,
		Secure:   secure,
		SameSite: http.SameSiteLaxMode,
	})
}

func (p *Provider) readCookie(r *http.Request, name string, dst any) error {
	c, err := r.Cookie(name)
	if err != nil {
		return err
	}
	sealed, err := base64.RawURLEncoding.DecodeString(c.Value)
	if err != nil {
		return err
	}
	if len(sealed) < p.aead.Overhead() {
		return errors.New("cookie too short")
	}
	plain, err := p.aead.Open(nil, nil, sealed, nil)
	if err != nil {
		return err
	}
	return json.Unmarshal(plain, dst)
}

func (p *Provider) clearCookie(w http.ResponseWriter, r *http.Request, name string) {
	secure := r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") || strings.HasPrefix(p.cfg.PublicURL, "https://")
	http.SetCookie(w, &http.Cookie{
		Name:     name,
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		HttpOnly: true,
		Secure:   secure,
		SameSite: http.SameSiteLaxMode,
	})
}

func (p *Provider) renderForbidden(w http.ResponseWriter, sess sessionPayload) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusForbidden)
	groups := "none"
	if len(sess.Groups) > 0 {
		groups = strings.Join(sess.Groups, ", ")
	}
	_, _ = fmt.Fprintf(w, `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Access Denied — Flux</title>
<link rel="stylesheet" href="/static/css/app.css"></head>
<body class="flex min-h-screen items-center justify-center bg-slate-950 p-6 text-slate-100">
<div class="w-full max-w-md rounded-2xl border border-slate-800 bg-slate-900 p-8 shadow-2xl">
  <p class="text-xs font-semibold tracking-wider text-red-400 uppercase">Access Denied</p>
  <h1 class="mt-2 text-xl font-semibold">Not authorized for Flux Control Plane</h1>
  <p class="mt-3 text-sm text-slate-400">Signed in as <span class="font-mono text-slate-200">%s</span>, but your account is not a member of an authorized Keycloak group (<span class="font-mono text-slate-200">%s</span>).</p>
  <p class="mt-2 text-xs text-slate-500">Your groups: <span class="font-mono">%s</span></p>
  <div class="mt-6 flex items-center gap-3">
    <a href="/auth/logout" class="rounded-lg bg-indigo-600 px-4 py-2 text-sm font-medium text-white hover:bg-indigo-500">Sign out</a>
  </div>
</div></body></html>`,
		html.EscapeString(sess.User),
		html.EscapeString(strings.Join(p.cfg.AllowedGroups, ", ")),
		html.EscapeString(groups),
	)
}

func randomToken(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

func pkceChallenge(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func safeNext(next string) string {
	if next == "" || !strings.HasPrefix(next, "/") || strings.HasPrefix(next, "//") || strings.HasPrefix(next, "/auth/") {
		return "/"
	}
	return next
}
