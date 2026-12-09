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

func TestPipelineRolloutsOnPromotionsPage(t *testing.T) {
	broker := store.NewBroker(time.Millisecond)
	auditLog := audit.New(100, nil)
	log := slog.New(slog.DiscardHandler)
	mgr, err := demo.BuildManager(broker, auditLog, log)
	if err != nil {
		t.Fatal(err)
	}
	gr := authz.NewGroupRoles(authz.GroupRoleConfig{AdminGroups: []string{"k8s-admins"}, OperatorGroups: []string{"k8s-engineers"}, ViewerGroups: []string{"k8s-viewers"}})
	rel := release.NewService(demo.Policy(), mgr, &release.Executor{Clusters: mgr}, state.NewMemory(), auditLog, log)
	now := time.Now()
	rel.SetClock(func() time.Time { return now })
	cl, _ := mgr.Get("dev")
	srv, err := New(cl.Store, broker, Options{
		Version: "test", Actions: true, OIDCEnabled: true, Authorizer: gr, GroupRoles: gr,
		Clusters: mgr, Audit: auditLog, Release: rel,
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	eng := authz.Identity{User: "alex", Groups: []string{"k8s-engineers"}}
	viewer := authz.Identity{User: "vic", Groups: []string{"k8s-viewers"}}

	// The demo pipeline promotes what passed dev into staging; checkout-ui
	// 2.1.0 crash-loops there and is rolled back.
	ctx := t.Context()
	rel.Reconcile(ctx)
	_, body := doAsOIDC(srv, http.MethodGet, "/promotions", "", eng)
	assertContains(t, body, `id="rollouts"`, `data-phase="verifying"`, "pipeline:apps")
	for _, step := range []time.Duration{0, 2 * time.Minute, 2 * time.Minute} {
		now = now.Add(step)
		rel.Reconcile(ctx)
	}
	_, body = doAsOIDC(srv, http.MethodGet, "/promotions", "", eng)
	assertContains(t, body, `data-phase="rolled-back"`, `data-phase="succeeded"`,
		`data-blocked="ocirepositories/flux-system/checkout-ui@2.1.0"`, "⛔ Blocked", "/promotions/unblock")
	if !strings.Contains(body, "Promote 2.1.0 from dev") {
		t.Error("the blocked version can still be promoted by hand")
	}

	form := url.Values{"object": {"ocirepositories/flux-system/checkout-ui"}, "version": {"2.1.0"}}.Encode()
	if res, _ := doAsOIDC(srv, http.MethodPost, "/promotions/unblock", form, viewer); res.StatusCode != http.StatusForbidden {
		t.Fatalf("viewer unblock = %d, want 403", res.StatusCode)
	}
	if res, body := doAsOIDC(srv, http.MethodPost, "/promotions/unblock", form, eng); res.StatusCode != http.StatusOK {
		t.Fatalf("engineer unblock (staging) = %d: %s", res.StatusCode, body)
	}
	if _, blocked := rel.Rollouts.BlockedVersion(ctx, "ocirepositories/flux-system/checkout-ui", "2.1.0", ""); blocked {
		t.Fatal("still blocked")
	}
}
