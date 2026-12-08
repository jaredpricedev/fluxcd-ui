package promote

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// OCIConfig configures credentials for OCI Distribution v2 registry re-tagging
// (works with GHCR, Harbor, ECR, ACR, Zot, and standard OCI registries).
type OCIConfig struct {
	Username string
	Password string
	Insecure bool
}

// OCIPromoter re-tags immutable OCI manifests across environment channels
// (e.g. copying the digest deployed in dev onto the "staging" or "prod" tag).
type OCIPromoter struct {
	cfg  OCIConfig
	http *http.Client
}

// NewOCIPromoter creates an OCIPromoter.
func NewOCIPromoter(cfg OCIConfig) *OCIPromoter {
	return &OCIPromoter{
		cfg:  cfg,
		http: &http.Client{Timeout: 30 * time.Second},
	}
}

// Ready reports whether registry promotion is configured.
func (p *OCIPromoter) Ready() bool { return p != nil }

// Retag copies the manifest identified by srcRef (tag or sha256 digest) in
// ociURL (e.g. "oci://ghcr.io/org/platform-manifests") onto dstTag.
func (p *OCIPromoter) Retag(ctx context.Context, ociURL, srcRef, dstTag string) (string, error) {
	registry, repo, err := parseOCIURL(ociURL)
	if err != nil {
		return "", err
	}
	if srcRef == "" || dstTag == "" {
		return "", errors.New("source ref and destination tag are required")
	}
	scheme := "https"
	if p.cfg.Insecure {
		scheme = "http"
	}

	srcURL := fmt.Sprintf("%s://%s/v2/%s/manifests/%s", scheme, registry, repo, url.PathEscape(srcRef))
	manifestBytes, mediaType, digest, err := p.fetchManifest(ctx, srcURL)
	if err != nil {
		return "", fmt.Errorf("fetching OCI manifest %s:%s: %w", ociURL, srcRef, err)
	}

	dstURL := fmt.Sprintf("%s://%s/v2/%s/manifests/%s", scheme, registry, repo, url.PathEscape(dstTag))
	if err := p.putManifest(ctx, dstURL, mediaType, manifestBytes); err != nil {
		return "", fmt.Errorf("pushing OCI tag %s:%s: %w", ociURL, dstTag, err)
	}
	return digest, nil
}

const acceptManifestHeaders = "application/vnd.oci.image.manifest.v1+json, application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.v2+json, application/vnd.docker.distribution.manifest.list.v2+json"

func (p *OCIPromoter) fetchManifest(ctx context.Context, endpoint string) ([]byte, string, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, "", "", err
	}
	req.Header.Set("Accept", acceptManifestHeaders)
	resp, err := p.doWithAuth(ctx, req, nil)
	if err != nil {
		return nil, "", "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, "", "", fmt.Errorf("registry returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, "", "", err
	}
	ct := resp.Header.Get("Content-Type")
	if ct == "" {
		ct = "application/vnd.oci.image.manifest.v1+json"
	}
	return raw, ct, resp.Header.Get("Docker-Content-Digest"), nil
}

func (p *OCIPromoter) putManifest(ctx context.Context, endpoint, mediaType string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", mediaType)
	resp, err := p.doWithAuth(ctx, req, body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("registry returned %s: %s", resp.Status, strings.TrimSpace(string(msg)))
	}
	return nil
}

// doWithAuth executes req and handles standard OCI WWW-Authenticate Bearer
// token challenges automatically.
func (p *OCIPromoter) doWithAuth(ctx context.Context, req *http.Request, body []byte) (*http.Response, error) {
	if p.cfg.Username != "" {
		req.SetBasicAuth(p.cfg.Username, p.cfg.Password)
	}
	resp, err := p.http.Do(req)
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		return resp, err
	}
	challenge := resp.Header.Get("WWW-Authenticate")
	_ = resp.Body.Close()
	if !strings.HasPrefix(strings.ToLower(challenge), "bearer ") {
		return nil, errors.New("registry authentication required (401)")
	}
	token, err := p.fetchBearerToken(ctx, challenge[7:])
	if err != nil {
		return nil, err
	}
	retry := req.Clone(ctx)
	if body != nil {
		retry.Body = io.NopCloser(bytes.NewReader(body))
		retry.ContentLength = int64(len(body))
	}
	retry.Header.Del("Authorization")
	retry.Header.Set("Authorization", "Bearer "+token)
	return p.http.Do(retry)
}

func (p *OCIPromoter) fetchBearerToken(ctx context.Context, params string) (string, error) {
	kv := parseAuthParams(params)
	realm := kv["realm"]
	if realm == "" {
		return "", errors.New("registry bearer challenge missing realm")
	}
	u, err := url.Parse(realm)
	if err != nil {
		return "", err
	}
	q := u.Query()
	if s := kv["service"]; s != "" {
		q.Set("service", s)
	}
	if s := kv["scope"]; s != "" {
		q.Set("scope", s)
	}
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return "", err
	}
	if p.cfg.Username != "" {
		req.SetBasicAuth(p.cfg.Username, p.cfg.Password)
	}
	resp, err := p.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("token endpoint returned %s", resp.Status)
	}
	var tok struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&tok); err != nil {
		return "", err
	}
	if tok.Token != "" {
		return tok.Token, nil
	}
	if tok.AccessToken != "" {
		return tok.AccessToken, nil
	}
	return "", errors.New("empty registry bearer token")
}

func parseAuthParams(s string) map[string]string {
	out := map[string]string{}
	for part := range strings.SplitSeq(s, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if ok {
			out[strings.ToLower(strings.TrimSpace(k))] = strings.Trim(strings.TrimSpace(v), `"`)
		}
	}
	return out
}

func parseOCIURL(raw string) (registry, repo string, err error) {
	clean := strings.TrimPrefix(strings.TrimSpace(raw), "oci://")
	reg, path, ok := strings.Cut(clean, "/")
	if !ok || reg == "" || path == "" {
		return "", "", fmt.Errorf("invalid OCI URL %q", raw)
	}
	return reg, strings.Trim(path, "/"), nil
}
