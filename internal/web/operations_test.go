package web

import (
	"encoding/csv"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
)

func TestActionReviewHasNoWritesAndRejectsDrift(t *testing.T) {
	srv, g := newGateTestServer(t, gateDemo)
	const path = "/clusters/dev1/freeze"
	const form = "reason=drill&namespaces=cluster-dev1-central&duration=2h"
	res, body := doAsOIDC(srv, "POST", "/preview"+path, form, fleetAdmin)
	key := res.Header.Get("X-Flux-Preview")
	if res.StatusCode != 200 || key == "" || !strings.Contains(body, "helmreleases/cluster-dev1-central/gitlab") || strings.Contains(body, "helmreleases/cert-manager/") || g.Manager.FreezeOf("dev1").Active {
		t.Fatalf("unexpected review %d: %s", res.StatusCode, body)
	}
	if res, _ := doAsOIDC(srv, "POST", "/preview"+path, form, authz.Identity{User: "visitor"}); res.StatusCode == 200 {
		t.Fatal("unauthorized preview")
	}
	apply := func(data string) int {
		req := httptest.NewRequest("POST", path, strings.NewReader(data))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("X-Flux-Preview", key)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req.WithContext(authz.WithIdentity(req.Context(), fleetAdmin)))
		return rec.Code
	}
	if apply("reason=different") != http.StatusConflict || g.Manager.FreezeOf("dev1").Active {
		t.Fatal("stale review applied")
	}
	if apply(form) != 200 || !g.Manager.FreezeOf("dev1").Active {
		t.Fatal("reviewed change was not applied")
	}
	res, body = doAsOIDC(srv, "POST", "/preview/clusters/dev1/unfreeze", "", fleetAdmin)
	if res.StatusCode != 200 || !strings.Contains(body, "cluster-dev1-central/gitlab") || !g.Manager.FreezeOf("dev1").Active {
		t.Fatalf("bad unfreeze plan: %s", body)
	}
	res, body = doAsOIDC(srv, "POST", "/clusters/dev1/unfreeze", "", fleetAdmin)
	if res.StatusCode != 200 {
		t.Fatal(body)
	}
	_, body = doAsOIDC(srv, "GET", "/audit?all=1&q=cluster-dev1-central&part=results", "", fleetAdmin)
	assertContains(t, body, "Unfroze dev1", "cluster-dev1-central")
	assertNotContains(t, body, "<html")
}

func TestReviewBulkGateAndSource(t *testing.T) {
	srv, _ := newGateTestServer(t, gateDemo)
	const obj = "kustomizations/flux-system/checkout-dev1-east"
	res, body := doAsOIDC(srv, "POST", "/preview/objects/bulk/suspend?cluster=dev1", "item="+obj, fleetAdmin)
	if res.StatusCode != 200 {
		t.Fatal(body)
	}
	assertContains(t, body, "spec.suspend", `"Before":"false"`, `"After":"true"`)
	res, body = doAsOIDC(srv, "POST", "/preview/objects/"+obj+"/reconcile-with-source?cluster=dev1", "", fleetAdmin)
	if res.StatusCode != 200 {
		t.Fatal(body)
	}
	assertContains(t, body, "OCIRepository", "Kustomization", "reconcile.fluxcd.io/requestedAt")
	res, _ = doAsOIDC(srv, "POST", "/preview/objects/bulk/resume?cluster=dev1", "item=ocirepositories/flux-system/payments-2.0.0-dev1", fleetAdmin)
	if res.StatusCode == 200 {
		t.Fatal("gate bypass offered")
	}
	res, _ = doAsOIDC(srv, "POST", "/promotions/execute", "kind=ocirepositories&name=payments-2.0.0-dev1&ns=flux-system&from=dev2&to=dev1&mode=freeze-gate&reviewed=old", fleetAdmin)
	if res.StatusCode != 409 {
		t.Fatalf("outdated promotion preview: %d", res.StatusCode)
	}
}

func TestActivityAndRecovery(t *testing.T) {
	srv, _ := newGateTestServer(t, gateDemo)
	srv.opts.Audit.Record(audit.Entry{User: "test-operator", Cluster: "dev1", Target: "OCIRepository flux-system/gitlab-1.0.0-dev1 in dev1", Action: "promote", Status: audit.StatusOK})
	srv.opts.Audit.Record(audit.Entry{User: "other-operator", Cluster: "dev2", Target: "OCIRepository flux-system/gitlab-1.0.0-dev1", Action: "promote", Status: audit.StatusOK})
	_, body := doAsOIDC(srv, "GET", "/apps/gitlab/activity?fragment=1", "", fleetAdmin)
	assertContains(t, body, "test-operator", "spec.ref.digest", "spec.suspend", "Controller events")
	if strings.Contains(body, "other-operator") || strings.Contains(body, "<html") {
		t.Fatal("unrelated activity or page shell in fragment")
	}
	if err := srv.opts.Release.Rollouts.Block(t.Context(), "ocirepositories/flux-system/gitlab-1.0.0-dev1", release.Block{Cluster: "dev1", Version: "1.0.0-dev1", Digest: "sha256:bad", Reason: "missing chart"}); err != nil {
		t.Fatal(err)
	}
	_, body = doAsOIDC(srv, "GET", "/recovery", "", fleetAdmin)
	assertContains(t, body, "Emergency operations", "missing chart", "sha256:bad", "/promotions/unblock", "/clusters/dev1/freeze", "</html>")
	res, body := doAsOIDC(srv, "POST", "/preview/promotions/unblock", "object=ocirepositories/flux-system/gitlab-1.0.0-dev1&version=1.0.0-dev1&digest=sha256:bad", fleetAdmin)
	if res.StatusCode != 200 {
		t.Fatal(body)
	}
	assertContains(t, body, "Eligible for promotion", "missing chart")
}

func TestRetainedReportsAndSafeExport(t *testing.T) {
	srv, _ := newGateTestServer(t, gateDemo)
	day := time.Date(2026, 10, 2, 23, 59, 59, 0, time.UTC)
	for _, cl := range []string{"dev1", "dev2"} {
		srv.opts.Audit.Record(audit.Entry{Time: day, User: "=formula", Cluster: cl, Action: "freeze", Status: audit.StatusOK, Detail: "Review, Drill"})
		_, err := srv.opts.Release.History.Add(t.Context(), release.Deployment{Time: day, By: "lead", Cluster: cl, KindID: "ocirepositories", Namespace: "flux-system", Name: "payments", Version: "2.0", Digest: "sha256:abc", Result: release.ResultFailed})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, item := range []struct{ query, value string }{
		{"q=drill+FREEZE&status=ok", "'=formula"},
		{"tab=releases&q=pay+abc&status=failed", "sha256:abc"},
	} {
		path := "/audit?cluster=dev1&start=2026-10-02&end=2026-10-02&" + item.query
		_, page := doAsOIDC(srv, "GET", path, "", fleetAdmin)
		assertContains(t, page, "Export CSV", "</html>")
		res, body := doAsOIDC(srv, "GET", path+"&format=csv", "", fleetAdmin)
		rows, err := csv.NewReader(strings.NewReader(body)).ReadAll()
		if res.StatusCode != 200 || err != nil || len(rows) != 2 || !strings.Contains(body, item.value) || strings.Contains(body, "dev2") {
			t.Fatalf("export %s: %v %s", path, err, body)
		}
	}
	res, _ := doAsOIDC(srv, "GET", "/audit?start=2026-10-02&end=2026-10-01", "", fleetAdmin)
	if res.StatusCode != 400 {
		t.Fatal("invalid date range accepted")
	}
}

func TestWorkdayNavigation(t *testing.T) {
	srv, _ := newGateTestServer(t, gateDemo)
	getPage := func(path string) string {
		t.Helper()
		res, body := doAsOIDC(srv, "GET", path, "", fleetAdmin)
		if res.StatusCode != 200 {
			t.Fatalf("%s returned %d", path, res.StatusCode)
		}
		return body
	}
	assertContains(t, getPage("/apps/gitlab"), "every 10s", `href="/audit?all=1"`, "/apps/gitlab?fragment=1")
	for _, env := range []string{"dev1", "dev2"} {
		body := getPage("/compare?kind=ocirepositories&ns=flux-system&name=gitlab-1.0.0-" + env)
		assertContains(t, body, "Running in 2 of 2 clusters", "gitlab-1.0.0-dev2", "gitlab-1.0.0-dev1", "Commit match unknown", "/flux-system/gitlab-1.0.0-dev2")
		assertNotContains(t, body, "nothing to compare")
	}
	assertContains(t, getPage("/compare"), "gitlab-1.0.0-dev1", "cluster-dev2-central")
	for _, path := range []string{"helmreleases&ns=cluster-dev2-central&name=gitlab", "helmreleases&ns=cluster-dev1-east&name=payments", "kustomizations&ns=flux-system&name=gitlab-dev2-central"} {
		body := getPage("/compare?kind=" + path)
		assertContains(t, body, "Running in 2 of 2 clusters", "Workload comparison")
		assertNotContains(t, body, "nothing to compare", "Commit match unknown")
	}
	fragment := getPage("/apps/gitlab?fragment=1")
	assertContains(t, fragment, "Checked", "Path to production")
	assertNotContains(t, fragment, "<html")
	recovery := getPage("/recovery?fragment=1")
	assertContains(t, recovery, "Diagnose", "cluster-dev2-east/checkout", "CHECKOUT_PAYMENTS_URL")
	assertNotContains(t, recovery, "No failing release paths", "<html")
	home := getPage("/")
	assertNotContains(t, home, "New build waiting at the dev1 gate for payments")
}

func TestApprovalEvidenceAndCommitHistory(t *testing.T) {
	srv, g := newGateTestServer(t, gateDemo)
	ctx := t.Context()
	if _, err := g.PushBuild(ctx, "gitlab"); err != nil {
		t.Fatal(err)
	}
	srv.opts.Release.InvalidateHeadCache()
	form := "kind=ocirepositories&ns=flux-system&name=gitlab-1.0.0-dev1&to=dev1&mode=freeze-gate"
	if res, body := doAsOIDC(srv, "POST", "/promotions/execute", form, fleetAdmin); res.StatusCode != http.StatusAccepted {
		t.Fatal(body)
	}
	reqs, err := srv.opts.Release.Requests.List(ctx)
	if err != nil || len(reqs) != 1 || reqs[0].TargetCommit == "" {
		t.Fatalf("expected one attributed request: %v %v", reqs, err)
	}
	req := reqs[0]
	path := "/promotions/requests/" + req.ID + "/approve"
	_, body := doAsOIDC(srv, "GET", "/promotions", "", fleetAdmin)
	assertContains(t, body, `id="request-`+req.ID, `data-digest="`+req.TargetDigest, `data-draft="decision"`)
	_, body = doAsOIDC(srv, "POST", "/preview"+path, "comment=checked", fleetAdmin)
	assertContains(t, body, "Manifest found", "dev1-central", "Matching commit", req.TargetCommit, "Decision comment", "checked")
	if res, body := doAsOIDC(srv, "POST", path, "comment=checked", fleetAdmin); res.StatusCode != 200 {
		t.Fatal(body)
	}
	if res, body := doAsOIDC(srv, "POST", "/promotions/requests/"+req.ID+"/break-glass", "reason=lab", fleetAdmin); res.StatusCode != 200 {
		t.Fatal(body)
	}
	q := "/audit?tab=releases&all=1&q=" + req.TargetCommit
	_, body = doAsOIDC(srv, "GET", q, "", fleetAdmin)
	assertContains(t, body, "1 results", req.TargetCommit, req.TargetDigest, "Link to this release")
	_, body = doAsOIDC(srv, "GET", q+"&format=csv", "", fleetAdmin)
	assertContains(t, body, "Commit", req.TargetCommit, req.TargetDigest, req.ID)
	deps, err := srv.opts.Release.History.List(ctx)
	if err != nil || len(deps) != 1 || deps[0].RequestID != req.ID {
		t.Fatalf("deployment link: %v %+v", err, deps)
	}
	for _, id := range []string{deps[0].ID, req.ID, req.TargetCommit} {
		_, body = doAsOIDC(srv, "GET", "/audit?format=csv&all=1&q="+id, "", fleetAdmin)
		assertContains(t, body, "checked", req.ID, deps[0].ID, req.TargetCommit, "approve", "promote")
	}
}

func TestProtectionOnlyReleases(t *testing.T) {
	srv, g := newGateTestServer(t, gateDemo)
	for i := range g.Policy.Pipelines {
		g.Policy.Pipelines[i].ProvingCluster = "dev2"
	}
	if err := g.Policy.Normalize(); err != nil {
		t.Fatal(err)
	}
	_, body := doAsOIDC(srv, "GET", "/promotions", "", fleetAdmin)
	assertContains(t, body, "GitLab deployments", "dev2 → dev1", "approval required", "automatic", "proving", "protected")
	assertNotContains(t, body, "Manual release…", "/promotions/preview?", "OCI Re-Tag", "GitOps PR")
	_, body = doAsOIDC(srv, "GET", "/apps/payments", "", fleetAdmin)
	assertContains(t, body, "Deployment protection", "dev2 → dev1")
	assertNotContains(t, body, "/promotions/preview?")
	form := "kind=ocirepositories&name=payments-2.0.0-dev1&ns=flux-system&from=dev2&to=dev1&mode=freeze-gate&override_gates=1"
	res, body := doAsOIDC(srv, "POST", "/promotions/execute", form, fleetAdmin)
	if res.StatusCode != http.StatusConflict || !strings.Contains(body, "GitLab initiates") {
		t.Fatalf("manual release %d %s", res.StatusCode, body)
	}
}
