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
	Username  string
	Password  string
	Insecure  bool
	Transport http.RoundTripper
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
		http: &http.Client{Timeout: 30 * time.Second, Transport: cfg.Transport},
	}
}

// Ready reports whether registry promotion is configured.
func (p *OCIPromoter) Ready() bool { return p != nil }

// OCIManifestMeta holds lightweight metadata returned by an OCI registry HEAD
// (or manifest inspect) without downloading image/artifact layers.
type OCIManifestMeta struct {
	Digest       string
	LastModified time.Time
	Revision     string // org.opencontainers.image.revision annotation, when inspected
	Created      time.Time
}

// HeadManifest queries the registry for the current digest and Last-Modified
// timestamp of ref in ociURL using a lightweight HTTP HEAD request. If the
// registry does not support HEAD or omits Docker-Content-Digest, it falls back
// to GET on the manifest descriptor (still without downloading any blobs).
func (p *OCIPromoter) HeadManifest(ctx context.Context, ociURL, ref string) (OCIManifestMeta, error) {
	registry, repo, err := parseOCIURL(ociURL)
	if err != nil {
		return OCIManifestMeta{}, err
	}
	if ref == "" {
		return OCIManifestMeta{}, errors.New("manifest ref is required")
	}
	scheme := "https"
	if p.cfg.Insecure {
		scheme = "http"
	}
	endpoint := fmt.Sprintf("%s://%s/v2/%s/manifests/%s", scheme, registry, repo, url.PathEscape(ref))
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, endpoint, nil)
	if err != nil {
		return OCIManifestMeta{}, err
	}
	req.Header.Set("Accept", acceptManifestHeaders)
	resp, err := p.doWithAuth(ctx, req, nil)
	if err != nil {
		return OCIManifestMeta{}, fmt.Errorf("HEAD OCI manifest %s:%s: %w", ociURL, ref, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		meta := OCIManifestMeta{Digest: strings.TrimSpace(resp.Header.Get("Docker-Content-Digest"))}
		if lm := strings.TrimSpace(resp.Header.Get("Last-Modified")); lm != "" {
			if t, err := http.ParseTime(lm); err == nil {
				meta.LastModified = t.UTC()
			}
		}
		if meta.Digest != "" {
			return meta, nil
		}
	} else if resp.StatusCode != http.StatusMethodNotAllowed {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return OCIManifestMeta{}, fmt.Errorf("HEAD OCI manifest %s:%s: registry returned %s: %s", ociURL, ref, resp.Status, strings.TrimSpace(string(body)))
	}

	// Fallback: GET manifest JSON (small descriptor, no layers).
	raw, _, digest, err := p.fetchManifest(ctx, endpoint)
	if err != nil {
		return OCIManifestMeta{}, fmt.Errorf("fetching OCI manifest %s:%s: %w", ociURL, ref, err)
	}
	meta := OCIManifestMeta{Digest: strings.TrimSpace(digest)}
	populateManifestAnnotations(&meta, raw)
	return meta, nil
}

// InspectManifest fetches the small OCI manifest JSON for ref (typically a
// digest) and extracts OCI standard annotations such as
// org.opencontainers.image.revision and org.opencontainers.image.created.
func (p *OCIPromoter) InspectManifest(ctx context.Context, ociURL, ref string) (OCIManifestMeta, error) {
	registry, repo, err := parseOCIURL(ociURL)
	if err != nil {
		return OCIManifestMeta{}, err
	}
	if ref == "" {
		return OCIManifestMeta{}, errors.New("manifest ref is required")
	}
	scheme := "https"
	if p.cfg.Insecure {
		scheme = "http"
	}
	endpoint := fmt.Sprintf("%s://%s/v2/%s/manifests/%s", scheme, registry, repo, url.PathEscape(ref))
	raw, _, digest, err := p.fetchManifest(ctx, endpoint)
	if err != nil {
		return OCIManifestMeta{}, fmt.Errorf("inspecting OCI manifest %s@%s: %w", ociURL, ref, err)
	}
	meta := OCIManifestMeta{Digest: strings.TrimSpace(digest)}
	populateManifestAnnotations(&meta, raw)
	return meta, nil
}

func populateManifestAnnotations(meta *OCIManifestMeta, raw []byte) {
	var doc struct {
		Annotations map[string]string `json:"annotations"`
	}
	if json.Unmarshal(raw, &doc) != nil || len(doc.Annotations) == 0 {
		return
	}
	meta.Revision = strings.TrimSpace(doc.Annotations["org.opencontainers.image.revision"])
	if created := strings.TrimSpace(doc.Annotations["org.opencontainers.image.created"]); created != "" {
		if t, err := time.Parse(time.RFC3339, created); err == nil {
			meta.Created = t.UTC()
		}
	}
}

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
