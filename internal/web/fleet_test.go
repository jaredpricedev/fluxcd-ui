package web

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/fluxcd/pkg/apis/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

var fleetAdmin = authz.Identity{User: "ada", Email: "ada@example.com", Groups: []string{"k8s-admins"}}

// newFleetTestServer is the demo fleet as --demo runs it: release policy,
// pipelines and seeded deployment history.
func newFleetTestServer(t *testing.T) *Server {
	t.Helper()
	broker := store.NewBroker(time.Millisecond)
	auditLog := audit.New(100, nil)
	log := slog.New(slog.DiscardHandler)
	mgr, err := demo.BuildManager(broker, auditLog, log)
	if err != nil {
		t.Fatal(err)
	}
	gr := authz.NewGroupRoles(authz.GroupRoleConfig{AdminGroups: []string{"k8s-admins"}, OperatorGroups: []string{"k8s-engineers"}})
	rel := release.NewService(demo.Policy(), mgr, &release.Executor{Clusters: mgr}, state.NewMemory(), auditLog, log)
	if err := demo.SeedHistory(t.Context(), rel.History); err != nil {
		t.Fatal(err)
	}
	cl, _ := mgr.Get("dev")
	srv, err := New(cl.Store, broker, Options{
		Version: "test", Actions: true, OIDCEnabled: true, Authorizer: gr, GroupRoles: gr,
		Clusters: mgr, Audit: auditLog, Release: rel,
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

func TestTargetName(t *testing.T) {
	for in, want := range map[string]string{
		"prod-euw1-kubeconfig":   "prod-euw1",
		"kubeconfig-edge":        "edge",
		"cluster-a-kube-config":  "cluster-a",
		"plain":                  "plain",
		"-kubeconfig":            "-kubeconfig",
		"stg-kubeconfig-secret":  "stg",
		"cluster-west-kubecfg":   "cluster-west",
		"kubeconfig-cluster-foo": "cluster-foo",
		"edge-cluster":           "edge-cluster",
	} {
		if got := targetName(in); got != want {
			t.Errorf("targetName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestVersionLabel(t *testing.T) {
	for in, want := range map[string]string{
		"1.4.2@sha256:abcdef0123456789": "1.4.2",
		"v3.2.0":                        "v3.2.0",
		"main@sha1:0123456789abcdef":    flux.ShortRevision("main@sha1:0123456789abcdef"),
		"staging@sha256:38bfe0194521a5": "sha256:38bfe01",
		"sha256:38bfe0194521a5":         "sha256:38bfe01",
		"":                              "",
	} {
		if got := versionLabel(in); got != want {
			t.Errorf("versionLabel(%q) = %q, want %q", in, got, want)
		}
	}
}

// Names carrying the environment or the workload cluster line up as one app.
func TestAppNamerStripsEnvironmentAndWorkload(t *testing.T) {
	n := newAppNamer(nil)
	n.add("prod-euw1", "PROD-euw1", "")
	for in, want := range map[string]string{
		"payments-api-prod": "payments-api",
		"prod-euw1-infra":   "infra",
		"staging-billing":   "billing",
		"Checkout-UI":       "checkout-ui",
		"prod":              "prod",
		"api-production":    "api",
	} {
		if got := n.key(in); got != want {
			t.Errorf("key(%q) = %q, want %q", in, got, want)
		}
	}
}

// The fleet model joins each management cluster's Flux objects to the
// workload clusters they deploy to, and lines apps up across environments.
func TestFleetModel(t *testing.T) {
	srv := newFleetTestServer(t)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req = req.WithContext(authz.WithIdentity(req.Context(), fleetAdmin))
	f := srv.buildFleet(req.Context())

	if len(f.Clusters) != 3 {
		t.Fatalf("%d management clusters, want 3", len(f.Clusters))
	}
	if f.Workloads != 4 {
		t.Errorf("%d workload clusters, want 4", f.Workloads)
	}
	if f.Remote == 0 || f.Local == 0 {
		t.Errorf("remote %d, local %d: want both", f.Remote, f.Local)
	}
	for _, c := range f.Clusters {
		if !c.Reachable {
			t.Errorf("%s unreachable: %v", c.Info.Name, c.Err)
		}
		var declared, local int
		for _, tg := range c.Targets {
			if tg.Declared {
				declared++
			}
			if tg.Local {
				local++
			}
		}
		if declared != len(c.Info.Workloads) || local != 1 {
			t.Errorf("%s: %d declared targets, %d local, want %d and 1", c.Info.Name, declared, local, len(c.Info.Workloads))
		}
	}

	pay, ok := f.App("payments-api")
	if !ok {
		t.Fatal("no payments-api app")
	}
	if pay.Platform {
		t.Error("payments-api is not platform")
	}
	if !pay.runsOn("prod-euw1") || !pay.runsOn("dev-usw2") {
		t.Errorf("payments-api targets %v", pay.Targets)
	}
	inv, ok := f.App("inventory-svc")
	if !ok {
		t.Fatal("no inventory-svc app")
	}
	if !inv.Drift() || inv.Latest() != "3.2.0" {
		t.Errorf("inventory-svc versions %v, latest %q: want drift with 3.2.0 newest", inv.Versions, inv.Latest())
	}
	// Monitoring runs on the management clusters themselves.
	prom, ok := f.App("kube-prometheus-stack")
	if !ok {
		t.Fatal("no kube-prometheus-stack app")
	}
	for _, d := range prom.Deployments {
		if !d.Local {
			t.Errorf("kube-prometheus-stack deploys remotely: %s", d.Ref())
		}
	}
	// inventory-svc, checkout-ui and payments-api run older versions in prod.
	if n, apps := f.DriftCount(), f.AppCount(); n != 3 || apps != 4 {
		t.Errorf("%d of %d apps drifting, want 3 of 4", n, apps)
	}
}

func TestHomePage(t *testing.T) {
	srv := newFleetTestServer(t)
	resp, body := doAsOIDC(srv, http.MethodGet, "/", "", fleetAdmin)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	assertContains(t, body,
		`id="home-body"`, "Needs attention", "Release flow",
		"Prod mgmt (us-east-1)", "prod-euw1", "eu-west-1",
		`href="/apps/payments-api"`,
		`hx-get="/fragments/home"`,
		`href="/" class="navlink" aria-current="page"`,
	)
	// billing fails on staging: the inbox names the root cause.
	if !strings.Contains(body, "billing") {
		t.Error("home does not mention the failing billing chain")
	}

	resp, frag := doAsOIDC(srv, http.MethodGet, "/fragments/home", "", fleetAdmin)
	if resp.StatusCode != http.StatusOK || strings.Contains(frag, "<html") || !strings.Contains(frag, "Needs attention") {
		t.Errorf("fragment: status %d, full page %v", resp.StatusCode, strings.Contains(frag, "<html"))
	}

	// Old explorer links with filters still work from /.
	resp, body = doAsOIDC(srv, http.MethodGet, "/?q=podinfo", "", fleetAdmin)
	if resp.StatusCode != http.StatusOK || !strings.Contains(body, `id="content"`) {
		t.Errorf("/?q=: status %d, explorer %v", resp.StatusCode, strings.Contains(body, `id="content"`))
	}
}

func TestAppsPage(t *testing.T) {
	srv := newFleetTestServer(t)
	resp, body := doAsOIDC(srv, http.MethodGet, "/apps", "", fleetAdmin)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	assertContains(t, body, `id="apps-results"`, "payments-api", "checkout-ui", "inventory-svc", "Platform")

	_, body = doAsOIDC(srv, http.MethodGet, "/apps?target=prod-euw1", "", fleetAdmin)
	if !strings.Contains(body, `href="/apps/checkout-ui"`) || strings.Contains(body, `href="/apps/inventory-svc"`) {
		t.Errorf("target=prod-euw1 should list checkout-ui and not inventory-svc")
	}
	_, body = doAsOIDC(srv, http.MethodGet, "/apps?health=failing", "", fleetAdmin)
	if !strings.Contains(body, "billing") || strings.Contains(body, `href="/apps/inventory-svc"`) {
		t.Errorf("health=failing should list billing and not inventory-svc")
	}
	_, body = doAsOIDC(srv, http.MethodGet, "/apps?q=zzz-nothing", "", fleetAdmin)
	if strings.Contains(body, `href="/apps/payments-api"`) {
		t.Error("q filter did not narrow the list")
	}
}

func TestAppPage(t *testing.T) {
	srv := newFleetTestServer(t)
	resp, body := doAsOIDC(srv, http.MethodGet, "/apps/payments-api", "", fleetAdmin)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	assertContains(t, body, "payments-api", "Path to production", "Where it runs", "prod-euw1", `href="/apps"`)

	resp, _ = doAsOIDC(srv, http.MethodGet, "/apps/no-such-app", "", fleetAdmin)
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown app: status %d, want 404", resp.StatusCode)
	}
}

func TestPaletteAPI(t *testing.T) {
	srv := newDemoTestServer(t)
	resp, body := doAsOIDC(srv, http.MethodGet, "/api/palette?q=pay", "", fleetAdmin)
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
		t.Fatalf("status %d, type %q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	var res struct {
		Apps []struct {
			Key, URL string
		}
		Objects []struct {
			Name, Cluster, URL string
		}
	}
	if err := json.Unmarshal([]byte(body), &res); err != nil {
		t.Fatal(err)
	}
	if len(res.Apps) == 0 || res.Apps[0].Key != "payments-api" || res.Apps[0].URL != "/apps/payments-api" {
		t.Errorf("apps %+v", res.Apps)
	}
	clusters := map[string]bool{}
	for _, o := range res.Objects {
		clusters[o.Cluster] = true
	}
	if len(clusters) < 2 {
		t.Errorf("objects from %d clusters, want the whole fleet: %+v", len(clusters), res.Objects)
	}
}

// Each app has one lane, whether or not a pipeline matches it, and no lane
// offers to promote before its gate is ready.
func TestPromotionsLanes(t *testing.T) {
	for name, srv := range map[string]*Server{"pipelines": newFleetTestServer(t), "no policy": newDemoTestServer(t)} {
		t.Run(name, func(t *testing.T) {
			resp, body := doAsOIDC(srv, http.MethodGet, "/promotions", "", fleetAdmin)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status %d", resp.StatusCode)
			}
			assertContains(t, body, "In flight", "Awaiting approval", "inventory-svc", `id="freeze"`)

			req := httptest.NewRequest(http.MethodGet, "/promotions", nil)
			req = req.WithContext(authz.WithIdentity(req.Context(), fleetAdmin))
			lanes := primaryLanes(srv.buildLanes(req, srv.buildMatrix(req), srv.buildFleet(req.Context())))
			seen := map[string]int{}
			for _, l := range lanes {
				seen[l.App]++
				if len(l.Stages) == 0 {
					t.Errorf("lane %s has no stages", l.Name)
				}
				if a := l.NextAction(); a != nil && !a.Transition.Ready && a.Transition.Kind != "held" {
					t.Errorf("lane %s offers %q before its gate is ready", l.Name, a.Transition.ActionLabel())
				}
			}
			for app, n := range seen {
				if n > 1 {
					t.Errorf("%s has %d primary lanes", app, n)
				}
			}
			for _, app := range []string{"payments-api", "checkout-ui"} {
				if l := laneFor(lanes, app); l == nil || l.Row.KindID != "ocirepositories" {
					t.Errorf("%s: lane %+v, want its OCIRepository's", app, l)
				}
			}
			if inv := laneFor(lanes, "inventory-svc"); inv == nil || !inv.InFlight {
				t.Errorf("inventory-svc 3.2.0 is not in prod yet; lane %+v", inv)
			}
		})
	}
}

func TestComparePicker(t *testing.T) {
	srv := newDemoTestServer(t)
	resp, body := doAsOIDC(srv, http.MethodGet, "/compare", "", fleetAdmin)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	assertContains(t, body, "/compare?kind=")
}

// The activity feed and an app's history lead with the latest deployment.
func TestActivityAndHistoryNewestFirst(t *testing.T) {
	srv := newFleetTestServer(t)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req = req.WithContext(authz.WithIdentity(req.Context(), fleetAdmin))
	deps, err := srv.opts.Release.History.List(req.Context())
	if err != nil || len(deps) == 0 {
		t.Fatalf("history: %d, %v", len(deps), err)
	}
	newest := deps[0]
	for _, d := range deps {
		if d.Time.After(newest.Time) {
			newest = d
		}
	}

	items := srv.activity(req.Context(), srv.buildFleet(req.Context()), 14)
	for i := 1; i < len(items); i++ {
		if items[i].Time.After(items[i-1].Time) {
			t.Fatalf("activity out of order at %d: %s after %s", i, items[i].Time, items[i-1].Time)
		}
	}
	found := false
	for _, it := range items {
		found = found || it.Time.Equal(newest.Time) && it.Cluster == newest.Cluster
	}
	if !found {
		t.Errorf("activity misses the latest deployment, %s %s in %s", newest.Name, newest.Version, newest.Cluster)
	}

	// checkout-ui's history: its latest deployment, a minute old, comes
	// before the first one, months old.
	var latest, oldest *release.Deployment
	for i := range deps {
		if deps[i].Name != "checkout-ui" {
			continue
		}
		if latest == nil || deps[i].Time.After(latest.Time) {
			latest = &deps[i]
		}
		if oldest == nil || deps[i].Time.Before(oldest.Time) {
			oldest = &deps[i]
		}
	}
	if latest == nil || latest == oldest {
		t.Fatal("checkout-ui has no deployment history")
	}
	_, body := doAsOIDC(srv, http.MethodGet, "/apps/checkout-ui", "", fleetAdmin)
	at := func(d *release.Deployment) int {
		return strings.Index(body, `datetime="`+timestamp(d.Time)+`"`)
	}
	if a, b := at(latest), at(oldest); a < 0 || b < 0 || a > b {
		t.Errorf("app history: latest at %d, oldest at %d; want both, latest first", a, b)
	}
}

// With no workload clusters declared, a release named after the workload
// cluster it deploys to still lines up with the app, and the cluster is
// named after its kubeconfig Secret.
func TestUndeclaredWorkloadFoldsAppName(t *testing.T) {
	ks := func(name, secret string) *kustomizev1.Kustomization {
		k := &kustomizev1.Kustomization{
			ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: name},
			Spec: kustomizev1.KustomizationSpec{
				SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: "GitRepository", Name: "flux-system"},
				Path:      "./web",
			},
		}
		if secret != "" {
			k.Spec.KubeConfig = &meta.KubeConfigReference{SecretRef: &meta.SecretKeyReference{Name: secret}}
		}
		return k
	}
	srv, _, _ := newTestServerWith(t, false, Options{Version: "test"},
		ks("web-shop", "shop-east-kubeconfig"), ks("web-shop-shop-west", "shop-west-kubeconfig"))
	f := srv.buildFleet(t.Context())
	a, ok := f.App("web-shop")
	if !ok || len(a.Deployments) != 2 {
		t.Fatalf("web-shop: %+v", a)
	}
	if !a.runsOn("shop-east") || !a.runsOn("shop-west") {
		t.Errorf("web-shop runs on %v, want shop-east and shop-west", a.Targets)
	}
}

// An artifact promoted by re-tagging is one version wherever it runs: the
// version it was pushed as when its source says so, whichever tag or digest
// each deployment applied.
func TestNameVersionsByDigest(t *testing.T) {
	const a, b = "sha256:1900858dd5b95cfc68d9", "sha256:38bfe0194521a59bc82a"
	dep := func(cluster, rev string) *appDeployment {
		return &appDeployment{Cluster: cluster, Namespace: "flux-system", SourceKind: "OCIRepository", SourceName: "web-app",
			Revision: rev, Version: versionLabel(rev), Digest: revisionDigest(rev)}
	}
	deps := []*appDeployment{
		dep("dev1", "dev1@"+a),       // its source is labelled 1.3.0
		dep("dev2", "dev2@"+a),       // same digest, source not labelled
		dep("staging", "staging@"+b), // older artifact, source labelled 1.1.0
		dep("prod", "prod@"+a),       // source labelled, but it applied another digest
	}
	labels := map[string]flux.Row{
		"dev1/OCIRepository/flux-system/web-app":    {Revision: "dev1@" + a, Label: "1.3.0@sha1:451484e"},
		"staging/OCIRepository/flux-system/web-app": {Revision: "staging@" + b, Label: "1.1.0@sha1:0463e1b"},
		"prod/OCIRepository/flux-system/web-app":    {Revision: "prod@sha256:ffff", Label: "1.4.0"},
	}
	nameVersions(deps, labels)
	for i, want := range []string{"1.3.0", "1.3.0", "1.1.0", "1.3.0"} {
		if deps[i].Version != want {
			t.Errorf("%s: version %q, want %q", deps[i].Cluster, deps[i].Version, want)
		}
	}
}

func TestSourceVersion(t *testing.T) {
	for in, want := range map[string]string{
		"1.3.0@sha1:451484e": "1.3.0",
		"1.3.0/1796790109":   "1.3.0",
		"v2.0.1":             "v2.0.1",
		"main@sha1:451484e":  "main@sha1:451484e",
		"release/1.2":        "release/1.2",
	} {
		if got := sourceVersion(in); got != want {
			t.Errorf("sourceVersion(%q) = %q, want %q", in, got, want)
		}
	}
}

// htmx evaluates trigger filters ("every 30s [!document.hidden]") as
// JavaScript, which allowEval:false and the CSP forbid: the trigger then
// throws on every tick instead of firing. No template may use one.
func TestNoEvalTriggerFilters(t *testing.T) {
	files, err := filepath.Glob("templates/*.html")
	if err != nil || len(files) == 0 {
		t.Fatalf("templates: %v %v", files, err)
	}
	attr := regexp.MustCompile(`hx-trigger="[^"]*\[[^"]*"`)
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range attr.FindAllString(string(b), -1) {
			t.Errorf("%s: %s needs eval", f, m)
		}
	}
}

func TestOverviewLinks(t *testing.T) {
	srv := newFleetTestServer(t)
	_, body := doAsOIDC(srv, http.MethodGet, "/", "", fleetAdmin)
	assertContains(t, body,
		`href="/resources?cluster=staging&amp;status=failing"`,
		`href="/topology?failing=1&amp;cluster=staging"`,
		`href="/apps?target=prod-euw1"`,
		`href="/insights?window=7d&amp;tier=prod"`,
		`href="/audit?all=1"`,
	)
	for _, page := range []string{"/insights", "/audit"} {
		_, body := doAsOIDC(srv, http.MethodGet, page, "", fleetAdmin)
		assertNotContains(t, body, `id="live"`)
	}
}

func TestHomeDeployStats(t *testing.T) {
	// The clocks move forward on March 8. Monday midnight is only
	// 23 hours after Sunday midnight.
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	h := homeData{Generated: time.Date(2026, 3, 11, 10, 0, 0, 0, loc)}
	monday := time.Date(2026, 3, 9, 0, 10, 0, 0, loc)
	h.deployStats([]release.Deployment{
		{Time: monday, Tier: "prod", Result: release.ResultFailed},
		{Time: monday, Tier: "dev", Result: release.ResultSucceeded},
		{Time: monday, Tier: "prod", Trigger: release.TriggerRollback},
		{Time: h.Generated.Add(time.Hour), Tier: "prod"},
		{Time: monday.AddDate(0, 0, -7), Tier: "prod", Result: release.ResultSucceeded},
	})
	if h.Deploys != 2 || h.Failed != 1 || h.Spark[4].Total != 2 || h.DORATier != "prod" || h.FailRate != "100%" {
		t.Fatalf("deployment summary = %+v", h)
	}
}

func TestFailureCardsWithDependencyCycle(t *testing.T) {
	dep := func(name, parent string) *kustomizev1.Kustomization {
		return &kustomizev1.Kustomization{
			ObjectMeta: metav1.ObjectMeta{Namespace: "team", Name: name},
			Spec:       kustomizev1.KustomizationSpec{DependsOn: []kustomizev1.DependencyReference{{Name: parent}}},
			Status:     kustomizev1.KustomizationStatus{Conditions: failed("blocked by " + parent)},
		}
	}
	srv, _, _ := newTestServerWith(t, false, Options{}, dep("a", "b"), dep("b", "a"), dep("c", "a"))
	cards := srv.failureCards(t.Context(), srv.buildFleet(t.Context()))
	for _, c := range cards {
		if strings.HasPrefix(c.Title, "team/") && len(c.Impacts) == 2 {
			return
		}
	}
	t.Fatalf("missing grouped dependency cycle: %+v", cards)
}

func TestLiveResourceContext(t *testing.T) {
	srv := newFleetTestServer(t)
	_, summary := doAsOIDC(srv, http.MethodGet, "/fragments/summary?cluster=staging", "", fleetAdmin)
	assertContains(t, summary, `id="resource-attention"`, "billing-oci?cluster=staging")
	_, rows := doAsOIDC(srv, http.MethodGet, "/fragments/rows/helmreleases?cluster=staging", "", fleetAdmin)
	assertContains(t, rows, "data-bulk-item", "checkout-ui?cluster=staging")
	_, automation := doAsOIDC(srv, http.MethodGet, "/automation?cluster=staging", "", fleetAdmin)
	assertNotContains(t, automation, "data-bulk-item")
	assertContains(t, automation, `/fragments/rows/imagerepositories?cluster=staging`, "payments-api?cluster=staging")
	_, rows = doAsOIDC(srv, http.MethodGet, "/fragments/rows/imagerepositories?view=automation&cluster=staging", "", fleetAdmin)
	assertContains(t, rows, "payments-api?cluster=staging")
	assertNotContains(t, rows, "data-bulk-item")
}
