package web

import (
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

func TestPreviewDoesNotOfferDirectPatchOfKustomizationAppliedObjects(t *testing.T) {
	demo.AppliedBy["staging/flux-system/payments-api"] = "flux-system/infra-core"
	t.Cleanup(func() { delete(demo.AppliedBy, "staging/flux-system/payments-api") })
	broker := store.NewBroker(time.Millisecond)
	auditLog := audit.New(100, nil)
	log := slog.New(slog.DiscardHandler)
	mgr, err := demo.BuildManager(broker, auditLog, log)
	if err != nil {
		t.Fatal(err)
	}
	gr := authz.NewGroupRoles(authz.GroupRoleConfig{AdminGroups: []string{"k8s-admins"}})
	rel := release.NewService(&release.Policy{}, mgr, &release.Executor{Clusters: mgr}, state.NewMemory(), auditLog, log)
	cl, _ := mgr.Get("dev")
	srv, err := New(cl.Store, broker, Options{
		Version: "test", Actions: true, OIDCEnabled: true, Authorizer: gr, GroupRoles: gr,
		Clusters: mgr, Audit: auditLog, Release: rel,
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	admin := authz.Identity{User: "jared", Groups: []string{"k8s-admins"}}

	_, body := doAsOIDC(srv, http.MethodGet, "/promotions/preview?kind=ocirepositories&ns=flux-system&name=payments-api&from=dev&to=staging", "", admin)
	assertContains(t, body, "data-direct-patch-blocked", "Kustomization <span class=\"font-mono\">flux-system/infra-core</span>")
	if strings.Contains(body, `value="cluster-patch"`) {
		t.Fatal("the preview offers a direct patch of an object a Kustomization applies")
	}
	// Another object in the same cluster is still patched directly.
	_, body = doAsOIDC(srv, http.MethodGet, "/promotions/preview?kind=ocirepositories&ns=flux-system&name=checkout-ui&from=dev&to=staging", "", admin)
	if !strings.Contains(body, `value="cluster-patch"`) || strings.Contains(body, "data-direct-patch-blocked") {
		t.Fatal("checkout-ui must still offer a direct patch")
	}

	// Posting the form anyway is refused, and audited.
	form := url.Values{"kind": {"ocirepositories"}, "ns": {"flux-system"}, "name": {"payments-api"},
		"from": {"dev"}, "to": {"staging"}, "mode": {"cluster-patch"}}.Encode()
	res, body := doAsOIDC(srv, http.MethodPost, "/promotions/execute", form, admin)
	if res.StatusCode != http.StatusConflict || !strings.Contains(body, "applied by Kustomization flux-system/infra-core") {
		t.Fatalf("execute = %d %s", res.StatusCode, body)
	}
}
