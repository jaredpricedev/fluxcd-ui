package web

import (
	"log/slog"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// newGateTestServer serves the gate demo: a fleet in kmbldr's shape.
func newGateTestServer(t testing.TB, build func(*store.Broker, *slog.Logger) (*demo.GateDemo, error)) (*Server, *demo.GateDemo) {
	t.Helper()
	broker := store.NewBroker(time.Millisecond)
	log := slog.New(slog.DiscardHandler)
	g, err := build(broker, log)
	if err != nil {
		t.Fatal(err)
	}
	g.FetchDelay = 0
	auditLog := audit.New(100, nil)
	rel := release.NewService(g.Policy, g.Manager, &release.Executor{Clusters: g.Manager, OCI: g.OCIPromoter}, state.NewMemory(), auditLog, log)
	gr := authz.NewGroupRoles(authz.GroupRoleConfig{AdminGroups: []string{"k8s-admins"}, OperatorGroups: []string{"k8s-engineers"}})
	cl, _ := g.Manager.Get(demo.GatePrimary)
	srv, err := New(cl.Store, broker, Options{
		Version: "test", Actions: true, OIDCEnabled: true, Authorizer: gr, GroupRoles: gr,
		Clusters: g.Manager, Audit: auditLog, Release: rel, OCIPromoter: g.OCIPromoter,
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	return srv, g
}

func gateDemo(broker *store.Broker, log *slog.Logger) (*demo.GateDemo, error) {
	return demo.BuildGateDemo(broker, nil, log)
}

func TestAppNamerFoldsVariantNames(t *testing.T) {
	n := newAppNamer([]fleetSource{{Info: clusterInfo("dev1")}, {Info: clusterInfo("dev2")}})
	for in, want := range map[string]string{
		"gitlab-1.0.0-dev1":   "gitlab",
		"gitlab-1.0.0-dev2":   "gitlab",
		"x-2.0.0-dev1":        "x",
		"x-2.0.0-prod7":       "x", // an env no cluster here is named after
		"gitlab-app-8.6.1":    "gitlab-app",
		"gitlab-config-1.0.0": "gitlab-config",
		"payments-api-prod":   "payments-api",
		"redis":               "redis",
	} {
		if got := n.key(in); got != want {
			t.Errorf("key(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{"2.0.0-dev1": "2.0.0", "2.0.0-rc1": "2.0.0-rc1", "1.4.2": "1.4.2", "sha256:abc": "sha256:abc"} {
		if got := n.version(in); got != want {
			t.Errorf("version(%q) = %q, want %q", in, got, want)
		}
	}
}

// The gate demo is kmbldr's fleet: Kustomizations on the management cluster
// with no kubeConfig, HelmReleases in cluster-<name> namespaces that carry
// it (every Secret named kubeconfig), one variant source per app and
// environment feeding six Kustomizations. The fleet view must show one app
// per variant, running on the workload clusters the HelmReleases name.
func TestFleetTakesTargetsFromHelmReleases(t *testing.T) {
	srv, _ := newGateTestServer(t, gateDemo)
	f := srv.buildFleet(t.Context())

	var keys []string
	for _, a := range f.Apps {
		keys = append(keys, a.Key)
	}
	slices.Sort(keys)
	want := []string{"cert-manager", "checkout", "gitlab", "inventory", "keycloak", "notifications", "orders", "payments"}
	if !slices.Equal(keys, want) {
		t.Fatalf("apps = %v, want %v", keys, want)
	}

	a, _ := f.App("payments")
	for _, col := range a.Columns {
		if len(col.Delivery) != 6 {
			t.Errorf("%s: %d delivery Kustomizations, want 6 (5 sites + payments-shared)", col.Cluster.Name, len(col.Delivery))
		}
		if len(col.Deps) != 10 {
			t.Errorf("%s: %d deployments, want 10 HelmReleases", col.Cluster.Name, len(col.Deps))
		}
		for _, d := range col.Deps {
			if d.Kind != "HelmRelease" || d.Local || !strings.HasPrefix(d.TargetName, col.Cluster.Name+"-") {
				t.Errorf("%s: deployment %s %s/%s → %q (local=%v)", col.Cluster.Name, d.Kind, d.Namespace, d.Name, d.TargetName, d.Local)
			}
		}
		if got := col.Version(); got != "2.0.0" {
			t.Errorf("%s version = %q, want build stream 2.0.0", col.Cluster.Name, got)
		}
		if got := col.DeliverySource(); got != "payments-2.0.0-"+col.Cluster.Name {
			t.Errorf("%s delivery source = %q", col.Cluster.Name, got)
		}
	}
	if a.Drift() {
		t.Errorf("payments drifts: %v (both environments run stream 2.0.0)", a.Versions)
	}

	for _, fc := range f.Clusters {
		var names []string
		for _, tg := range fc.Targets {
			if tg.Local {
				if len(tg.Apps) != 1 || tg.Apps[0].App != "cert-manager" {
					t.Errorf("%s runs %d deployments itself, want only cert-manager", fc.Info.Name, len(tg.Apps))
				}
				continue
			}
			if !tg.Declared {
				t.Errorf("%s: target %q (key %q) was not matched to its declared workload", fc.Info.Name, tg.Name, tg.Key)
			}
			// Not every app runs everywhere, and dev1 mirrors dev2.
			site := strings.TrimPrefix(tg.Name, fc.Info.Name+"-")
			want := map[string]int{"east": 6, "west": 5, "north": 5, "south": 4, "central": 5}[site]
			if len(tg.Apps) != 2*want {
				t.Errorf("%s → %s: %d deployments, want %d (%d apps × 2 HelmReleases)", fc.Info.Name, tg.Name, len(tg.Apps), 2*want, want)
			}
			names = append(names, tg.Name)
		}
		if len(names) != 5 {
			t.Errorf("%s targets = %v, want 5 workload clusters", fc.Info.Name, names)
		}
	}
	if f.Workloads != 10 {
		t.Errorf("workloads = %d, want 10", f.Workloads)
	}

	// gitlab runs on one workload cluster, the same one in each environment.
	g, _ := f.App("gitlab")
	for _, col := range g.Columns {
		var targets []string
		for _, d := range col.Deps {
			targets = append(targets, d.TargetName)
		}
		slices.Sort(targets)
		targets = slices.Compact(targets)
		if len(col.Delivery) != 2 || len(col.Deps) != 2 || !slices.Equal(targets, []string{col.Cluster.Name + "-central"}) {
			t.Errorf("gitlab in %s: %d delivery, %d deployments on %v; want 2, 2 on %s-central", col.Cluster.Name, len(col.Delivery), len(col.Deps), targets, col.Cluster.Name)
		}
	}
}

// A generic Secret name names no cluster: the namespace does.
func TestRemoteKeyForGenericSecret(t *testing.T) {
	k, n := remoteKey(flux.Row{Namespace: "cluster-dev1-east", RemoteTarget: "kubeconfig"})
	if k != "cluster-dev1-east/kubeconfig" || n != "dev1-east" {
		t.Fatalf("remoteKey = %q, %q", k, n)
	}
	k, n = remoteKey(flux.Row{Namespace: "apps", RemoteTarget: "prod-euw1-kubeconfig"})
	if k != "prod-euw1-kubeconfig" || n != "prod-euw1" {
		t.Fatalf("remoteKey = %q, %q", k, n)
	}
}

// Each app is one lane: the dev2 variant's row folds into the dev1
// variant's, whose name differs by its suffix.
func TestPairedVariantsMakeOneLane(t *testing.T) {
	srv, _ := newGateTestServer(t, gateDemo)
	srv.opts.Release.Reconcile(t.Context())
	r := httptest.NewRequest("GET", "/promotions", nil)
	r = r.WithContext(authz.WithIdentity(r.Context(), fleetAdmin))
	f := srv.buildFleet(r.Context())
	lanes := srv.buildLanes(r, srv.buildMatrix(r), f)
	byApp := map[string][]*lane{}
	for _, l := range lanes {
		if l.Row.KindID == "ocirepositories" && l.Pipeline != "" {
			byApp[l.App] = append(byApp[l.App], l)
		}
	}
	if len(byApp) != 7 {
		t.Fatalf("pipeline lanes by app = %d, want 7: %v", len(byApp), byApp)
	}
	pay := byApp["payments"]
	if len(pay) != 1 {
		t.Fatalf("payments has %d lanes, want 1", len(pay))
	}
	l := pay[0]
	if l.Name != "payments-2.0.0-dev1" || !slices.Equal(l.Paired, []string{"payments-2.0.0-dev2"}) {
		t.Fatalf("lane %q paired with %v", l.Name, l.Paired)
	}
	if len(l.Stages) != 2 || !l.Stages[0].Cell.Present || l.Stages[0].Cell.Object != "payments-2.0.0-dev2" || !l.Stages[1].Cell.GateHeld {
		t.Fatalf("stages = %+v", l.Stages)
	}
	if len(l.Stages[0].Targets) != 5 || len(l.Stages[1].Targets) != 5 {
		t.Errorf("stage targets = %v / %v, want the 5 workload clusters of each", l.Stages[0].Targets, l.Stages[1].Targets)
	}
	if l.Row.HasDrift {
		t.Errorf("paired row drifts: 2.0.0-dev2 and 2.0.0-dev1 are one stream")
	}

	// An app on one workload cluster: each stage targets just that one.
	if g := byApp["gitlab"]; len(g) != 1 || len(g[0].Stages) != 2 || len(g[0].Stages[0].Targets) != 1 || len(g[0].Stages[1].Targets) != 1 {
		t.Errorf("gitlab lanes = %+v, want one lane targeting one workload cluster per stage", g)
	}
}

func clusterInfo(name string) cluster.Info { return cluster.Info{Name: name} }

func TestOneLanePerProtectedTarget(t *testing.T) {
	srv, g := newGateTestServer(t, gateDemo)
	policy, err := release.LoadPolicy("../../docs/gitlab-protection.yaml")
	if err != nil {
		t.Fatal(err)
	}
	g.Policy.Pipelines = policy.Pipelines
	r := httptest.NewRequest("GET", "/promotions", nil)
	row := promote.MatrixRow{Key: "ocirepositories/flux-system/payments", KindID: "ocirepositories", Kind: "OCIRepository", Namespace: "flux-system", Name: "payments"}
	for _, name := range []string{"dev1", "dev2", "dev3", "dev4"} {
		row.Cells = append(row.Cells, promote.Cell{Cluster: name, Pipeline: "payments", Present: true, ProtectionOnly: true, AutoPromote: true, GateHeld: name != "dev2", Behind: name != "dev2", PromoteFrom: "dev2"})
	}
	lanes := primaryLanes(srv.buildLanes(r, &promote.Matrix{Rows: []promote.MatrixRow{row}}, srv.buildFleet(r.Context())))
	if len(lanes) != 3 {
		t.Fatalf("got %d lanes", len(lanes))
	}
	seen := map[string]bool{}
	for _, l := range lanes {
		if seen[l.ID] || len(l.Stages) != 2 || l.Stages[0].Info.Name != "dev2" || l.Stages[1].Info.Name != l.ProtectedCluster || l.NextAction() != nil {
			t.Fatalf("wrong gate %+v", l)
		}
		seen[l.ID] = true
		want := map[string]string{"dev1": "healthy for 1m · automatic", "dev3": "healthy for 30m · automatic", "dev4": "healthy for 1m · approval required"}
		if rule := l.ProtectionRule(); rule != "dev2 → "+l.ProtectedCluster+" · "+want[l.ProtectedCluster] {
			t.Fatal(rule)
		}
	}
}
