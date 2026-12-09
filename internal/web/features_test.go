package web

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/fluxcd/pkg/apis/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

func newDemoTestServer(t *testing.T) *Server {
	t.Helper()
	broker := store.NewBroker(time.Millisecond)
	auditLog := audit.New(100, nil)
	mgr, err := demo.BuildManager(broker, auditLog, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	gr := authz.NewGroupRoles(authz.GroupRoleConfig{
		AdminGroups:    []string{"k8s-admins"},
		OperatorGroups: []string{"k8s-engineers"},
		ViewerGroups:   []string{"k8s-viewers"},
	})
	cl, _ := mgr.Get("dev")
	srv, err := New(cl.Store, broker, Options{
		Version:        "test",
		Actions:        true,
		OIDCEnabled:    true,
		Authorizer:     gr,
		GroupRoles:     gr,
		Clusters:       mgr,
		Audit:          auditLog,
		Logs:           true,
		Diff:           true,
		YAMLView:       true,
		ReleaseContent: true,
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

func doAsOIDC(srv http.Handler, method, target, formBody string, id authz.Identity) (*http.Response, string) {
	var req *http.Request
	if formBody != "" {
		req = httptest.NewRequest(method, target, strings.NewReader(formBody))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	} else {
		req = httptest.NewRequest(method, target, nil)
	}
	req = req.WithContext(authz.WithIdentity(req.Context(), id))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec.Result(), rec.Body.String()
}

func TestMultiClusterViewsAndPromotions(t *testing.T) {
	srv := newDemoTestServer(t)
	admin := authz.Identity{User: "jared", Groups: []string{"/k8s-admins", "/k8s-engineers"}}
	eng := authz.Identity{User: "alex", Groups: []string{"/k8s-engineers"}}

	// 1. Overview shows cluster switcher, role pill, and staging attention panel.
	res, body := doAsOIDC(srv, http.MethodGet, "/resources?cluster=staging", "", admin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("overview status = %d", res.StatusCode)
	}
	assertContains(t, body, "staging", "prod", "admin", "/auth/logout", "Needs Attention", "billing-oci", "Diagnose")

	// 2. Topology renders SVG DAG with blast radius, minimap, lineage data, and Stacks Map.
	res, body = doAsOIDC(srv, http.MethodGet, "/topology?cluster=staging&owners=1", "", admin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("topology status = %d", res.StatusCode)
	}
	assertContains(t, body, `id="topology-svg"`, `id="topology-minimap-svg"`, `id="topology-inspector"`, "data-lineage=", "billing-app", "billing-oci", "Blast radius only", "Applies edges")
	if strings.Contains(body, "%26cluster%3d") {
		t.Fatalf("topology hrefs double-encoded &cluster= query separator")
	}

	res, body = doAsOIDC(srv, http.MethodGet, "/topology?focus=ocirepositories/flux-system/billing-oci&cluster=staging", "", admin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("topology focus status = %d", res.StatusCode)
	}
	assertContains(t, body, `id="topology-svg"`, "billing-oci", "billing-app")

	res, body = doAsOIDC(srv, http.MethodGet, "/topology?cluster=staging&view=map", "", admin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("topology map status = %d", res.StatusCode)
	}
	assertContains(t, body, "Stacks Map", "data-stack-tab", "billing-app")

	// 3. Promotions matrix compares dev -> staging -> prod SemVer.
	res, body = doAsOIDC(srv, http.MethodGet, "/promotions", "", admin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("promotions status = %d", res.StatusCode)
	}
	assertContains(t, body, "payments-api", "1.5.0", "1.4.2", "1.4.0", "minor behind", "patch behind", "Promote 1.5.0 from dev")

	// 4. Pre-flight promotion preview & prod guard (engineer blocked from prod, admin allowed).
	res, body = doAsOIDC(srv, http.MethodGet, "/promotions/preview?kind=ocirepositories&ns=flux-system&name=payments-api&from=staging&to=prod", "", eng)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("preview status = %d", res.StatusCode)
	}
	assertContains(t, body, "do not have permission to promote to")

	form := url.Values{
		"kind": {"ocirepositories"}, "ns": {"flux-system"}, "name": {"payments-api"},
		"from": {"staging"}, "to": {"prod"}, "mode": {"cluster-patch"},
	}.Encode()
	res, _ = doAsOIDC(srv, http.MethodPost, "/promotions/execute", form, eng)
	if res.StatusCode != http.StatusForbidden {
		t.Fatalf("engineer prod promote status = %d, want 403", res.StatusCode)
	}

	// 5. Freeze blocks promotion until unfrozen; admin can freeze & unfreeze.
	res, body = doAsOIDC(srv, http.MethodPost, "/clusters/prod/freeze", "reason=Release+freeze&duration=2h", admin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("freeze status = %d: %s", res.StatusCode, body)
	}
	res, body = doAsOIDC(srv, http.MethodPost, "/promotions/execute", form, admin)
	if res.StatusCode != http.StatusConflict {
		t.Fatalf("frozen promote status = %d, want 409: %s", res.StatusCode, body)
	}
	res, _ = doAsOIDC(srv, http.MethodPost, "/clusters/prod/unfreeze", "", admin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("unfreeze status = %d", res.StatusCode)
	}
	res, body = doAsOIDC(srv, http.MethodPost, "/promotions/execute", form, admin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("admin promote after unfreeze status = %d: %s", res.StatusCode, body)
	}

	// 6. Automation & Audit & Cmd+K search API.
	res, body = doAsOIDC(srv, http.MethodGet, "/automation?cluster=dev", "", admin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("automation status = %d", res.StatusCode)
	}
	assertContains(t, body, "ImageRepositories", "ImagePolicies", "FluxInstances", "slack-platform")

	res, body = doAsOIDC(srv, http.MethodGet, "/audit?all=1", "", admin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("audit status = %d", res.StatusCode)
	}
	assertContains(t, body, "Operator Audit Trail", "freeze", "unfreeze", "promote")

	res, body = doAsOIDC(srv, http.MethodGet, "/api/search?cluster=staging&q=billing", "", admin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("search status = %d", res.StatusCode)
	}
	assertContains(t, body, `"billing-app"`, `"billing-oci"`)
}

func TestPromotionRequestsNeedApproval(t *testing.T) {
	broker := store.NewBroker(time.Millisecond)
	auditLog := audit.New(100, nil)
	log := slog.New(slog.DiscardHandler)
	mgr, err := demo.BuildManager(broker, auditLog, log)
	if err != nil {
		t.Fatal(err)
	}
	gr := authz.NewGroupRoles(authz.GroupRoleConfig{AdminGroups: []string{"k8s-admins"}, OperatorGroups: []string{"k8s-engineers"}})
	rel := release.NewService(demo.Policy(), mgr, &release.Executor{Clusters: mgr}, state.NewMemory(), auditLog, log)
	cl, _ := mgr.Get("dev")
	srv, err := New(cl.Store, broker, Options{
		Version: "test", Actions: true, OIDCEnabled: true, Authorizer: gr, GroupRoles: gr,
		Clusters: mgr, Audit: auditLog, Release: rel,
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	admin := authz.Identity{User: "jared", Groups: []string{"k8s-admins"}}
	eng := authz.Identity{User: "alex", Groups: []string{"k8s-engineers"}}

	_, body := doAsOIDC(srv, http.MethodGet, "/promotions/preview?kind=ocirepositories&ns=flux-system&name=payments-api&from=staging&to=prod", "", eng)
	assertContains(t, body, "Pipeline apps", "Needs 1 approval", "Request promotion (direct patch of prod)")

	form := url.Values{"kind": {"ocirepositories"}, "ns": {"flux-system"}, "name": {"payments-api"},
		"from": {"staging"}, "to": {"prod"}, "mode": {"cluster-patch"}}.Encode()
	res, body := doAsOIDC(srv, http.MethodPost, "/promotions/execute", form, eng)
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("engineer prod promotion = %d, want 202 (a request): %s", res.StatusCode, body)
	}
	reqs, _ := rel.Requests.List(t.Context())
	if len(reqs) != 1 || reqs[0].RequestedBy != "alex" {
		t.Fatalf("requests = %+v", reqs)
	}
	id := reqs[0].ID

	_, body = doAsOIDC(srv, http.MethodGet, "/promotions", "", admin)
	assertContains(t, body, "Promotion requests", "/promotions/requests/"+id+"/approve")

	if res, _ := doAsOIDC(srv, http.MethodPost, "/promotions/requests/"+id+"/approve", "comment=x", eng); res.StatusCode != http.StatusForbidden {
		t.Fatalf("engineer approving prod = %d, want 403", res.StatusCode)
	}
	res, body = doAsOIDC(srv, http.MethodPost, "/promotions/requests/"+id+"/approve", "comment=ship+it", admin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("admin approve = %d: %s", res.StatusCode, body)
	}
	if r, _ := rel.Requests.Get(t.Context(), id); r.Status != release.RequestExecuted {
		t.Fatalf("request after approval = %s (%s)", r.Status, r.Result)
	}

	// Staging has a 1m soak but no approval: dev's 1.5.0 has soaked 3m.
	form = url.Values{"kind": {"ocirepositories"}, "ns": {"flux-system"}, "name": {"payments-api"},
		"from": {"dev"}, "to": {"staging"}, "mode": {"cluster-patch"}}.Encode()
	if res, body := doAsOIDC(srv, http.MethodPost, "/promotions/execute", form, eng); res.StatusCode != http.StatusOK {
		t.Fatalf("soaked staging promotion = %d: %s", res.StatusCode, body)
	}
}

func TestRemoteTargetKubeConfigGuardrails(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	ks := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "spoke-apps"},
		Spec: kustomizev1.KustomizationSpec{
			SourceRef:  kustomizev1.CrossNamespaceSourceReference{Kind: "GitRepository", Name: "fleet"},
			KubeConfig: &meta.KubeConfigReference{SecretRef: &meta.SecretKeyReference{Name: "spoke-01-kubeconfig"}},
		},
		Status: kustomizev1.KustomizationStatus{
			Inventory: &kustomizev1.ResourceInventory{
				Entries: []kustomizev1.ResourceRef{{ID: "apps_web_apps_Deployment", Version: "v1"}},
			},
		},
	}
	hr := &helmv2.HelmRelease{
		ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "spoke-ingress"},
		Spec: helmv2.HelmReleaseSpec{
			KubeConfig: &meta.KubeConfigReference{SecretRef: &meta.SecretKeyReference{Name: "spoke-01-kubeconfig"}},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ks, hr).Build()
	broker := store.NewBroker(time.Millisecond)
	st := store.New(c, broker, "kustomizations", "helmreleases")
	srv, err := New(st, broker, Options{
		Version: "test", Diff: true, ManagedStatus: true, ReleaseContent: true,
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	id := authz.Identity{User: "jared"}

	// Overview table shows the remote badge.
	_, body := doAsOIDC(srv, http.MethodGet, "/resources", "", id)
	assertContains(t, body, "spoke-apps", "↗ remote", "spoke-01-kubeconfig")

	// Drawer shows remote target pill, skips live inventory auto-fetch & workload links, and explains diff skip.
	_, body = doAsOIDC(srv, http.MethodGet, "/objects/kustomizations/flux-system/spoke-apps", "", id)
	assertContains(t, body, "↗ remote: spoke-01-kubeconfig", "live diff against the management cluster is skipped")
	if strings.Contains(body, "/inventory") || strings.Contains(body, "/workloads/Deployment/apps/web") {
		t.Fatalf("remote Kustomization drawer should not query mgmt inventory or workloads")
	}

	// Direct /diff and /release calls return clear remote explanations.
	_, body = doAsOIDC(srv, http.MethodGet, "/objects/kustomizations/flux-system/spoke-apps/diff", "", id)
	assertContains(t, body, "spoke-01-kubeconfig", "remote cluster")

	_, body = doAsOIDC(srv, http.MethodGet, "/objects/helmreleases/flux-system/spoke-ingress/release", "", id)
	assertContains(t, body, "spoke-01-kubeconfig", "stored on the target cluster")

	// Topology tooltip & card mark remote target.
	_, body = doAsOIDC(srv, http.MethodGet, "/topology", "", id)
	assertContains(t, body, "remote target (spoke-01-kubeconfig)")
}
