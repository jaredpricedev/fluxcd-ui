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
