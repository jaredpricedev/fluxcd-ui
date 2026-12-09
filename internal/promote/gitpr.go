package promote

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
)

// GitConfig configures GitOps Pull Request promotions against GitHub, GitLab,
// or Gitea/Forgejo.
type GitConfig struct {
	Provider  string // "github", "gitlab", "gitea"
	BaseURL   string // defaults: https://api.github.com, https://gitlab.com/api/v4
	Token     string
	TokenFile string
}

// PRResult summarizes an opened promotion Pull Request.
type PRResult struct {
	URL    string
	Number int
	Branch string
	Title  string
}

// GitPRPromoter opens GitOps promotion PRs bumping OCIRepository/HelmRelease
// SemVer versions or tags.
type GitPRPromoter struct {
	cfg  GitConfig
	http *http.Client
}

// NewGitPRPromoter initializes a GitPRPromoter from cfg (returns nil if unconfigured).
func NewGitPRPromoter(cfg GitConfig) (*GitPRPromoter, error) {
	cfg.Provider = strings.ToLower(strings.TrimSpace(cfg.Provider))
	if cfg.Token == "" && cfg.TokenFile != "" {
		raw, err := os.ReadFile(cfg.TokenFile)
		if err != nil {
			return nil, fmt.Errorf("reading git token file: %w", err)
		}
		cfg.Token = strings.TrimSpace(string(raw))
	}
	if cfg.Provider == "" || cfg.Token == "" {
		return nil, nil
	}
	if cfg.BaseURL == "" {
		switch cfg.Provider {
		case "github":
			cfg.BaseURL = "https://api.github.com"
		case "gitlab":
			cfg.BaseURL = "https://gitlab.com/api/v4"
		default:
			return nil, fmt.Errorf("git-base-url is required for provider %q", cfg.Provider)
		}
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	return &GitPRPromoter{
		cfg:  cfg,
		http: &http.Client{Timeout: 30 * time.Second},
	}, nil
}

// Ready reports whether Git PR promotion is configured.
func (g *GitPRPromoter) Ready() bool { return g != nil && g.cfg.Token != "" }

// OpenPromotionPR creates a branch, updates the target manifest (or writes a
// promotion patch file at plan.GitPath), and opens a Pull Request.
func (g *GitPRPromoter) OpenPromotionPR(ctx context.Context, plan *Plan, user string) (*PRResult, error) {
	if !g.Ready() {
		return nil, errors.New("git PR promotion is not configured (set --git-provider and --git-token)")
	}
	if plan.GitRepo == "" {
		return nil, fmt.Errorf("target cluster %q has no gitRepo configured", plan.ToCluster)
	}
	baseBranch := plan.GitBranch
	if baseBranch == "" {
		baseBranch = "main"
	}
	branch := fmt.Sprintf("promote/%s-%s-%s", sanitizeBranch(plan.ToCluster), sanitizeBranch(plan.Name), sanitizeBranch(plan.FromVersion))
	if plan.FromDigest != "" && plan.FromVersion == plan.ToVersion {
		// The tag was pushed again: name the branch after the new digest.
		branch += "-" + sanitizeBranch(shortDigest(plan.FromDigest))
	}
	title := fmt.Sprintf("Promote %s %s/%s to %s in %s", plan.Kind, plan.Namespace, plan.Name, plan.FromVersion, plan.ToCluster)
	body := fmt.Sprintf(`### FluxCD UI Promotion

| Field | Value |
|---|---|
| **Resource** | %s %s/%s |
| **Source Cluster** | %s |
| **Target Cluster** | %s (%s) |
| **Version** | %s → **%s** (%s) |
| **Digest** | %s |
| **Promoted By** | %s |
`, plan.Kind, plan.Namespace, plan.Name, plan.FromCluster, plan.ToCluster, plan.ToTier,
		orDash(plan.ToVersion), plan.FromVersion, orDash(plan.BumpType), orDash(plan.FromDigest), orDash(user))

	filePath := strings.TrimPrefix(plan.GitPath, "/")
	if filePath == "" || strings.HasSuffix(filePath, "/") {
		filePath = strings.TrimSuffix(filePath, "/") + "/" + plan.Name + ".yaml"
		filePath = strings.TrimPrefix(filePath, "/")
	}

	switch g.cfg.Provider {
	case "github":
		return g.openGitHubPR(ctx, plan, baseBranch, branch, filePath, title, body)
	case "gitea":
		return g.openGiteaPR(ctx, plan, baseBranch, branch, filePath, title, body)
	case "gitlab":
		return g.openGitLabMR(ctx, plan, baseBranch, branch, filePath, title, body)
	default:
		return nil, fmt.Errorf("unsupported git provider %q", g.cfg.Provider)
	}
}

func (g *GitPRPromoter) openGitHubPR(ctx context.Context, plan *Plan, base, branch, filePath, title, body string) (*PRResult, error) {
	// 1. Get base branch SHA.
	var refResp struct {
		Object struct {
			SHA string `json:"sha"`
		} `json:"object"`
	}
	if err := g.apiJSON(ctx, http.MethodGet, fmt.Sprintf("%s/repos/%s/git/ref/heads/%s", g.cfg.BaseURL, plan.GitRepo, url.PathEscape(base)), nil, &refResp); err != nil {
		return nil, fmt.Errorf("getting base branch %s: %w", base, err)
	}

	// 2. Create branch (ignore 422 if branch already exists).
	_ = g.apiJSON(ctx, http.MethodPost, fmt.Sprintf("%s/repos/%s/git/refs", g.cfg.BaseURL, plan.GitRepo), map[string]string{
		"ref": "refs/heads/" + branch,
		"sha": refResp.Object.SHA,
	}, nil)

	// 3. Read existing file if present to patch version in place, otherwise write ProposedYAML.
	content := plan.ProposedYAML
	var existingSHA string
	var fileResp struct {
		SHA     string `json:"sha"`
		Content string `json:"content"`
	}
	if err := g.apiJSON(ctx, http.MethodGet, fmt.Sprintf("%s/repos/%s/contents/%s?ref=%s", g.cfg.BaseURL, plan.GitRepo, filePath, url.QueryEscape(branch)), nil, &fileResp); err == nil {
		existingSHA = fileResp.SHA
		if decoded, err := base64.StdEncoding.DecodeString(strings.ReplaceAll(fileResp.Content, "\n", "")); err == nil {
			content = rewriteManifest(string(decoded), plan)
		}
	}

	// 4. Commit updated manifest.
	putBody := map[string]any{
		"message": title,
		"content": base64.StdEncoding.EncodeToString([]byte(content)),
		"branch":  branch,
	}
	if existingSHA != "" {
		putBody["sha"] = existingSHA
	}
	if err := g.apiJSON(ctx, http.MethodPut, fmt.Sprintf("%s/repos/%s/contents/%s", g.cfg.BaseURL, plan.GitRepo, filePath), putBody, nil); err != nil {
		return nil, fmt.Errorf("updating %s: %w", filePath, err)
	}

	// 5. Open Pull Request.
	var prResp struct {
		HTMLURL string `json:"html_url"`
		Number  int    `json:"number"`
	}
	if err := g.apiJSON(ctx, http.MethodPost, fmt.Sprintf("%s/repos/%s/pulls", g.cfg.BaseURL, plan.GitRepo), map[string]string{
		"title": title,
		"body":  body,
		"head":  branch,
		"base":  base,
	}, &prResp); err != nil {
		return nil, fmt.Errorf("creating GitHub PR: %w", err)
	}
	return &PRResult{URL: prResp.HTMLURL, Number: prResp.Number, Branch: branch, Title: title}, nil
}

func (g *GitPRPromoter) openGiteaPR(ctx context.Context, plan *Plan, base, branch, filePath, title, body string) (*PRResult, error) {
	// Gitea API: create branch, update/create file, create pull.
	_ = g.apiJSON(ctx, http.MethodPost, fmt.Sprintf("%s/api/v1/repos/%s/branches", g.cfg.BaseURL, plan.GitRepo), map[string]string{
		"new_branch_name": branch,
		"old_branch_name": base,
	}, nil)
	content := plan.ProposedYAML
	var existing struct {
		SHA     string `json:"sha"`
		Content string `json:"content"`
	}
	method := http.MethodPost
	payload := map[string]any{
		"branch":  branch,
		"message": title,
		"content": base64.StdEncoding.EncodeToString([]byte(content)),
	}
	if err := g.apiJSON(ctx, http.MethodGet, fmt.Sprintf("%s/api/v1/repos/%s/contents/%s?ref=%s", g.cfg.BaseURL, plan.GitRepo, filePath, url.QueryEscape(branch)), nil, &existing); err == nil && existing.SHA != "" {
		method = http.MethodPut
		if decoded, err := base64.StdEncoding.DecodeString(strings.ReplaceAll(existing.Content, "\n", "")); err == nil {
			payload["content"] = base64.StdEncoding.EncodeToString([]byte(rewriteManifest(string(decoded), plan)))
		}
		payload["sha"] = existing.SHA
	}
	if err := g.apiJSON(ctx, method, fmt.Sprintf("%s/api/v1/repos/%s/contents/%s", g.cfg.BaseURL, plan.GitRepo, filePath), payload, nil); err != nil {
		return nil, fmt.Errorf("committing %s in Gitea: %w", filePath, err)
	}
	var pr struct {
		HTMLURL string `json:"html_url"`
		Number  int    `json:"number"`
	}
	if err := g.apiJSON(ctx, http.MethodPost, fmt.Sprintf("%s/api/v1/repos/%s/pulls", g.cfg.BaseURL, plan.GitRepo), map[string]string{
		"title": title,
		"body":  body,
		"head":  branch,
		"base":  base,
	}, &pr); err != nil {
		return nil, fmt.Errorf("creating Gitea PR: %w", err)
	}
	return &PRResult{URL: pr.HTMLURL, Number: pr.Number, Branch: branch, Title: title}, nil
}

func (g *GitPRPromoter) openGitLabMR(ctx context.Context, plan *Plan, base, branch, filePath, title, body string) (*PRResult, error) {
	proj := url.PathEscape(plan.GitRepo)
	_ = g.apiJSON(ctx, http.MethodPost, fmt.Sprintf("%s/projects/%s/repository/branches?branch=%s&ref=%s", g.cfg.BaseURL, proj, url.QueryEscape(branch), url.QueryEscape(base)), nil, nil)
	encodedPath := url.PathEscape(filePath)
	content := plan.ProposedYAML
	action := http.MethodPost
	var existing struct {
		Content string `json:"content"`
	}
	if err := g.apiJSON(ctx, http.MethodGet, fmt.Sprintf("%s/projects/%s/repository/files/%s?ref=%s", g.cfg.BaseURL, proj, encodedPath, url.QueryEscape(branch)), nil, &existing); err == nil {
		action = http.MethodPut
		if decoded, err := base64.StdEncoding.DecodeString(existing.Content); err == nil {
			content = rewriteManifest(string(decoded), plan)
		}
	}
	if err := g.apiJSON(ctx, action, fmt.Sprintf("%s/projects/%s/repository/files/%s", g.cfg.BaseURL, proj, encodedPath), map[string]string{
		"branch":         branch,
		"commit_message": title,
		"content":        content,
	}, nil); err != nil {
		return nil, fmt.Errorf("updating %s in GitLab: %w", filePath, err)
	}
	var mr struct {
		WebURL string `json:"web_url"`
		IID    int    `json:"iid"`
	}
	if err := g.apiJSON(ctx, http.MethodPost, fmt.Sprintf("%s/projects/%s/merge_requests", g.cfg.BaseURL, proj), map[string]string{
		"source_branch": branch,
		"target_branch": base,
		"title":         title,
		"description":   body,
	}, &mr); err != nil {
		return nil, fmt.Errorf("creating GitLab MR: %w", err)
	}
	return &PRResult{URL: mr.WebURL, Number: mr.IID, Branch: branch, Title: title}, nil
}

func (g *GitPRPromoter) apiJSON(ctx context.Context, method, endpoint string, body any, dst any) error {
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	switch g.cfg.Provider {
	case "github":
		req.Header.Set("Authorization", "Bearer "+g.cfg.Token)
		req.Header.Set("Accept", "application/vnd.github+json")
	case "gitlab":
		req.Header.Set("PRIVATE-TOKEN", g.cfg.Token)
	case "gitea":
		req.Header.Set("Authorization", "token "+g.cfg.Token)
	}
	resp, err := g.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("%s %s: %s %s", method, endpoint, resp.Status, strings.TrimSpace(string(msg)))
	}
	if dst != nil {
		return json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(dst)
	}
	return nil
}

var versionFieldRE = regexp.MustCompile(`(?m)^(\s*(?:tag|version|semver):\s*)["']?([^"'\s#]+)["']?(.*)$`)

// RewriteVersionInYAML updates the old version or first tag/version field in
// YAML content to newVer while preserving formatting and comments.
func RewriteVersionInYAML(content, oldVer, newVer string) string {
	if oldVer != "" && strings.Contains(content, oldVer) {
		return strings.Replace(content, oldVer, newVer, 1)
	}
	return versionFieldRE.ReplaceAllString(content, `${1}"`+newVer+`"${3}`)
}

var digestFieldRE = regexp.MustCompile(`(?m)^(\s*digest:\s*)["']?([^"'\s#]+)["']?(.*)$`)
var tagFieldRE = regexp.MustCompile(`(?m)^(\s*)tag:\s*["']?[^"'\s#]+["']?.*$`)

// PinDigestInYAML sets the digest an OCIRepository's ref points at: it
// replaces a digest field, or adds one next to the tag field. Flux pulls
// the digest when both are set, so the tag stays as a readable label.
func PinDigestInYAML(content, digest string) string {
	if digest == "" {
		return content
	}
	if digestFieldRE.MatchString(content) {
		return digestFieldRE.ReplaceAllString(content, `${1}"`+digest+`"${3}`)
	}
	loc := tagFieldRE.FindStringSubmatchIndex(content)
	if loc == nil {
		return content
	}
	indent := content[loc[2]:loc[3]]
	return content[:loc[1]] + "\n" + indent + `digest: "` + digest + `"` + content[loc[1]:]
}

// rewriteManifest moves a manifest to the plan's version and, for an
// OCIRepository, pins the tested digest so a tag pushed again later does
// not reach the target unpromoted.
func rewriteManifest(content string, plan *Plan) string {
	content = RewriteVersionInYAML(content, plan.ToVersion, plan.FromVersion)
	if plan.KindID == "ocirepositories" {
		content = PinDigestInYAML(content, plan.FromDigest)
	}
	return content
}

func shortDigest(d string) string {
	if i := strings.Index(d, ":"); i >= 0 {
		d = d[i+1:]
	}
	if len(d) > 12 {
		d = d[:12]
	}
	return d
}

var unsafeBranchRE = regexp.MustCompile(`[^a-zA-Z0-9._-]+`)

func sanitizeBranch(s string) string {
	s = unsafeBranchRE.ReplaceAllString(strings.TrimSpace(s), "-")
	return strings.Trim(s, "-")
}

func orDash(s string) string {
	if s == "" {
		return "—"
	}
	return s
}
