package demo

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// The gate demo's management clusters: kmbldr pushes a build and the backup
// pulls it at once; the primary fetches it only once the backup has stayed
// healthy for the soak.
const (
	GateBackup  = "dev2"
	GatePrimary = "dev1"
	gateReg     = "registry.demo.local"
)

// gateSites are the workload clusters each management cluster delivers to.
var gateSites = []string{"east", "west", "north", "south", "central"}

// GateDemo is a live freeze-gate demo in the shape of a kmbldr fleet. Each
// management cluster delivers to five workload clusters. Every app has a
// variant source <app>-<ver>-<env> following tag <ver>-<env>, which feeds six
// Kustomizations on the management cluster: one per workload cluster, plus
// <app>-shared, which creates the app's chart sources (<app>-app-<chart
// version>, and <app>-config-1.0.0 for its custom chart). The Kustomizations
// have no kubeConfig: they apply HelmReleases into cluster-<name>
// namespaces, and those carry the kubeConfig and take their chart through a
// cross-namespace chartRef. Seed builds have no timestamps or revision
// annotations. Interactive pushes include an explicit commit on both variants
// so the demo exercises both time-based and commit-based proof.
type GateDemo struct {
	Manager     *cluster.Manager
	Policy      *release.Policy
	OCIPromoter *promote.OCIPromoter
	Apps        []string

	reg      *mockOCIRegistry
	clis     map[string]client.Client
	apps     map[string]gateApp
	broker   *store.Broker
	buildSeq atomic.Int64
	// FetchDelay is how long the primary takes to pull a released build.
	FetchDelay time.Duration
}

// gateApp is one app of the demo fleet.
type gateApp struct {
	Name     string
	Ver      string // build stream: the variant tag is <ver>-<env>
	ChartVer string
	Commit   string // what both environments' registry tags hold
	// BackupCommit and PrimaryCommit are what each environment runs; the
	// backup is ahead when it pulled a build the primary waits for.
	BackupCommit, PrimaryCommit string
	BackupAge                   time.Duration // since the backup pulled its build
	PrimaryAge                  time.Duration
	FailSites                   []string // workload clusters where the backup's build fails
	FailMsg                     string
	Approval                    bool
	// Sites are the workload clusters the app runs on, the same in both
	// environments (dev1 and dev2 mirror each other); none means all.
	Sites []string
}

func (a gateApp) sites() []string {
	if len(a.Sites) == 0 {
		return gateSites
	}
	return a.Sites
}

func (a gateApp) variant(env string) string { return a.Name + "-" + a.Ver + "-" + env }
func (a gateApp) tag(env string) string     { return a.Ver + "-" + env }
func (a gateApp) repo() string              { return "kmbldr/" + a.Name }
func (a gateApp) chartSource() string       { return a.Name + "-app-" + a.ChartVer }
func (a gateApp) configSource() string      { return a.Name + "-config-1.0.0" }

// gateFleet describes a demo fleet: its apps, and what else a management
// cluster holds.
type gateFleet struct {
	Apps []gateApp
	// GroupSources is how many other OCIRepositories each management
	// cluster holds (the root source and group sources).
	GroupSources int
	// LocalApps run on the management clusters themselves.
	LocalApps []string
}

func gateDigest(env, app, commit string) string {
	sum := sha256.Sum256([]byte(env + ":" + app + ":" + commit))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func workloadName(env, site string) string { return env + "-" + site }

// mockOCIRegistry is an in-process HTTP RoundTripper speaking OCI
// Distribution v2 (HEAD/GET /v2/<repo>/manifests/<tag>) so
// OCIPromoter.HeadManifest works without opening a loopback socket. Like
// kmbldr's registry, it gives a digest and nothing to date it by.
type mockOCIRegistry struct {
	mu        sync.RWMutex
	tags      map[string]string // repo:tag or repo:digest -> digest
	revisions map[string]string // digest -> commit on interactive pushes
}

func (m *mockOCIRegistry) set(repo, tag, digest, revision string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tags[repo+":"+tag] = digest
	m.tags[repo+":"+digest] = digest
	if revision != "" {
		m.revisions[digest] = revision
	}
}

func (m *mockOCIRegistry) metadata(digest string) map[string]string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if rev := m.revisions[digest]; rev != "" {
		return map[string]string{"org.opencontainers.image.revision": rev}
	}
	return nil
}

func (m *mockOCIRegistry) get(repo, tag string) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	d, ok := m.tags[repo+":"+tag]
	return d, ok
}

func (m *mockOCIRegistry) RoundTrip(req *http.Request) (*http.Response, error) {
	notFound := func(msg string) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(msg)), Request: req}, nil
	}
	repo, ref, ok := strings.Cut(strings.TrimPrefix(req.URL.Path, "/v2/"), "/manifests/")
	if !ok {
		return notFound("not found")
	}
	digest, found := m.get(repo, ref)
	if !found {
		return notFound("manifest not found")
	}
	hdr := http.Header{
		"Content-Type":          []string{"application/vnd.oci.image.manifest.v1+json"},
		"Docker-Content-Digest": []string{digest},
	}
	var body []byte
	if req.Method != http.MethodHead {
		body, _ = json.Marshal(map[string]any{"schemaVersion": 2, "mediaType": "application/vnd.oci.image.manifest.v1+json", "annotations": m.metadata(digest)})
	}
	return &http.Response{StatusCode: http.StatusOK, Header: hdr, Body: io.NopCloser(bytes.NewReader(body)), Request: req}, nil
}

// --- objects ---

func gateVariantObj(env string, a gateApp, digest string, pulledAgo time.Duration, held bool) *sourcev1.OCIRepository {
	rev := a.tag(env) + "@" + digest
	o := &sourcev1.OCIRepository{
		ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: a.variant(env), Generation: 2},
		Spec: sourcev1.OCIRepositorySpec{
			URL:       "oci://" + gateReg + "/" + a.repo(),
			Interval:  metav1.Duration{Duration: time.Minute},
			Suspend:   held,
			Reference: &sourcev1.OCIRepositoryRef{Tag: a.tag(env)},
		},
		Status: sourcev1.OCIRepositoryStatus{
			ObservedGeneration: 2,
			Artifact: &meta.Artifact{
				Revision: rev, Digest: digest,
				LastUpdateTime: metav1.NewTime(time.Now().Add(-pulledAgo)),
			},
			Conditions: readyCond("stored artifact for "+rev[:len(a.tag(env))+15], pulledAgo),
		},
	}
	if held {
		raw, _ := json.Marshal(store.GateHoldState{
			State: store.GateStateHeld, SourceCluster: GateBackup, SourceObject: "flux-system/" + a.variant(GateBackup),
		})
		o.Annotations = map[string]string{store.GateHoldAnnotation: string(raw)}
	}
	return o
}

// gateChartObj is a chart (or group) source; appliedBy names the
// Kustomization that created it, if one did.
func gateChartObj(name, chart, tag, appliedBy string, age time.Duration) *sourcev1.OCIRepository {
	digest := gateDigest("chart", name, tag)
	rev := tag + "@" + digest
	var labels map[string]string
	if appliedBy != "" {
		labels = map[string]string{flux.KustomizeNameLabel: appliedBy, flux.KustomizeNamespaceLabel: "flux-system"}
	}
	return &sourcev1.OCIRepository{
		ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: name, Generation: 1, Labels: labels},
		Spec: sourcev1.OCIRepositorySpec{
			URL:       "oci://" + gateReg + "/charts/" + chart,
			Interval:  metav1.Duration{Duration: 10 * time.Minute},
			Reference: &sourcev1.OCIRepositoryRef{Tag: tag},
		},
		Status: sourcev1.OCIRepositoryStatus{
			ObservedGeneration: 1,
			Artifact:           &meta.Artifact{Revision: rev, Digest: digest, LastUpdateTime: metav1.NewTime(time.Now().Add(-age))},
			Conditions:         readyCond("stored artifact for "+tag, age),
		},
	}
}

// gateKSObj is a Kustomization on the management cluster: no kubeConfig; it
// applies HelmReleases into cluster-<name> (or, for <app>-shared, the
// app's chart sources).
func gateKSObj(env, site string, a gateApp, rev string, ago time.Duration, failMsg string) *kustomizev1.Kustomization {
	name, path := a.Name+"-shared", "./shared"
	var inv []kustomizev1.ResourceRef
	if site == "" {
		for _, src := range []string{a.chartSource(), a.configSource()} {
			inv = append(inv, kustomizev1.ResourceRef{ID: "flux-system_" + src + "_source.toolkit.fluxcd.io_OCIRepository", Version: "v1"})
		}
	} else {
		wl := workloadName(env, site)
		name, path = a.Name+"-"+wl, "./clusters/"+wl
		for _, hr := range []string{a.Name, a.Name + "-config"} {
			inv = append(inv, kustomizev1.ResourceRef{ID: "cluster-" + wl + "_" + hr + "_helm.toolkit.fluxcd.io_HelmRelease", Version: "v2"})
		}
	}
	conds, applied := readyCond("Applied revision: "+rev, ago), rev
	if failMsg != "" {
		conds, applied = failCond("HealthCheckFailed", "health check failed after 5m0s: HelmRelease/cluster-"+workloadName(env, site)+"/"+a.Name+" status: 'Failed'", ago), ""
	}
	return &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: name, Generation: 2},
		Spec: kustomizev1.KustomizationSpec{
			Interval:  metav1.Duration{Duration: 5 * time.Minute},
			Path:      path,
			Prune:     true,
			Wait:      true,
			SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: a.variant(env)},
		},
		Status: kustomizev1.KustomizationStatus{
			ObservedGeneration:    2,
			LastAppliedRevision:   applied,
			LastAttemptedRevision: rev,
			Conditions:            conds,
			Inventory:             &kustomizev1.ResourceInventory{Entries: inv},
		},
	}
}

// gateHRObj is a HelmRelease the site's Kustomization applied into
// cluster-<name>: it reads that namespace's kubeconfig Secret and takes its
// chart from a source in flux-system.
func gateHRObj(env, site, name, chartSource, chart, chartVer, appVer string, ago time.Duration, failMsg string) *helmv2.HelmRelease {
	wl := workloadName(env, site)
	conds := readyCond("Helm upgrade succeeded for release "+name+" with chart "+chart+"@"+chartVer, ago)
	status := "deployed"
	if failMsg != "" {
		conds, status = failCond("UpgradeFailed", failMsg, ago), "failed"
	}
	hr := helmRel("cluster-"+wl, name, chart, chartSource, chartVer, appVer, conds, helmv2.Snapshots{
		{Version: 3, ChartName: chart, ChartVersion: chartVer, AppVersion: appVer, Status: status, Action: "upgrade", LastDeployed: metav1.NewTime(time.Now().Add(-ago))},
	})
	hr.Labels = map[string]string{flux.KustomizeNameLabel: strings.TrimSuffix(name, "-config") + "-" + wl, flux.KustomizeNamespaceLabel: "flux-system"}
	hr.Spec.KubeConfig = &meta.KubeConfigReference{SecretRef: &meta.SecretKeyReference{Name: "kubeconfig", Key: "value"}}
	return hr
}

// gateClusterObjs is everything one management cluster holds.
func gateClusterObjs(env string, spec gateFleet) []client.Object {
	var objs []client.Object
	primary := env == GatePrimary
	for _, a := range spec.Apps {
		commit, age := a.BackupCommit, a.BackupAge
		if primary {
			commit, age = a.PrimaryCommit, a.PrimaryAge
		}
		digest := gateDigest(env, a.Name, commit)
		rev := a.tag(env) + "@" + digest
		objs = append(objs,
			gateVariantObj(env, a, digest, age, primary),
			gateChartObj(a.chartSource(), a.Name, a.ChartVer, a.Name+"-shared", 30*24*time.Hour),
			gateChartObj(a.configSource(), a.Name+"-config", "1.0.0", a.Name+"-shared", 30*24*time.Hour),
			gateKSObj(env, "", a, rev, age, ""),
		)
		for _, site := range a.sites() {
			fail := ""
			if !primary && slices.Contains(a.FailSites, site) {
				fail = a.FailMsg
			}
			objs = append(objs,
				gateKSObj(env, site, a, rev, age, fail),
				gateHRObj(env, site, a.Name, a.chartSource(), a.Name, a.ChartVer, a.Ver, age, fail),
				gateHRObj(env, site, a.Name+"-config", a.configSource(), a.Name+"-config", "1.0.0", a.Ver, age, ""),
			)
		}
	}
	for i := range spec.GroupSources {
		name := "flux-system"
		if i > 0 {
			name = fmt.Sprintf("group-%02d", i)
		}
		objs = append(objs, gateChartObj(name, "kmbldr/"+env+"/"+name, "latest", "", time.Duration(i+1)*time.Hour))
	}
	for _, app := range spec.LocalApps {
		src := app + "-app-1.0.0"
		hr := helmRel(app, app, app, src, "1.0.0", "1.0.0", readyCond("Helm install succeeded", 72*time.Hour), helmv2.Snapshots{
			{Version: 1, ChartName: app, ChartVersion: "1.0.0", AppVersion: "1.0.0", Status: "deployed", Action: "install", LastDeployed: metav1.NewTime(time.Now().Add(-72 * time.Hour))},
		})
		objs = append(objs, gateChartObj(src, app, "1.0.0", "", 72*time.Hour), hr)
	}
	return objs
}

// gateClusterConfig declares a management cluster and its workload
// clusters. Every target's Secret is named kubeconfig, one in each
// cluster-<name> namespace, so the targets are declared as namespace/name.
func gateClusterConfig(env string) cluster.ClusterConfig {
	cfg := cluster.ClusterConfig{Name: env, Order: 1, Tier: "dev", DisplayName: env + " (Backup / Proving)"}
	if env == GatePrimary {
		cfg.Order, cfg.Tier, cfg.DisplayName = 2, "staging", env+" (Primary / Gated)"
	}
	regions := map[string]string{"east": "us-east-1", "west": "us-west-2", "north": "ca-central-1", "south": "sa-east-1", "central": "eu-central-1"}
	for _, site := range gateSites {
		wl := workloadName(env, site)
		cfg.Workloads = append(cfg.Workloads, cluster.WorkloadConfig{Name: wl, SecretRef: "cluster-" + wl + "/kubeconfig", Region: regions[site]})
	}
	return cfg
}

// --- the demo ---

// gateDemoFleet is the live demo: apps whose backup is ahead (pulled a
// build the primary waits for), one whose new build fails in the backup,
// one in step, and two that need an approval.
func gateDemoFleet() gateFleet {
	app := func(name, ver, chartVer string, backupAge time.Duration) gateApp {
		return gateApp{Name: name, Ver: ver, ChartVer: chartVer, Commit: "d42e901", BackupCommit: "d42e901", PrimaryCommit: "c10a001", BackupAge: backupAge, PrimaryAge: 2 * time.Hour}
	}
	notifications := app("notifications", "1.0.0", "1.8.2", 25*time.Second)
	payments := app("payments", "2.0.0", "3.4.1", 15*time.Second)
	orders := app("orders", "2.0.0", "2.9.0", 5*time.Second)
	checkout := app("checkout", "2.0.0", "4.1.0", 20*time.Second)
	checkout.Commit, checkout.BackupCommit = "bad9901", "bad9901"
	checkout.FailSites = []string{"east", "west"}
	checkout.FailMsg = "Helm upgrade failed for release checkout with chart checkout@4.1.0: context deadline exceeded: pod checkout-7d9f8c6b5-x2kqp is in CrashLoopBackOff: panic: missing required env CHECKOUT_PAYMENTS_URL"
	inventory := app("inventory", "1.0.0", "1.2.0", 45*time.Minute)
	inventory.Commit, inventory.BackupCommit, inventory.PrimaryCommit, inventory.PrimaryAge = "c10a001", "c10a001", "c10a001", 44*time.Minute
	gitlab := app("gitlab", "1.0.0", "8.6.1", 20*time.Second)
	gitlab.Commit, gitlab.BackupCommit, gitlab.Approval = "f7b90c4", "f7b90c4", true
	keycloak := app("keycloak", "1.0.0", "24.2.0", 10*time.Second)
	keycloak.Commit, keycloak.BackupCommit, keycloak.Approval = "e2a41b8", "e2a41b8", true
	// Not every app runs on every workload cluster: gitlab runs on one,
	// a few on some. Each environment places them the same way.
	gitlab.Sites = []string{"central"}
	keycloak.Sites = []string{"central", "east"}
	notifications.Sites = []string{"east", "west", "north"}
	checkout.Sites = []string{"east", "west", "north", "south"}
	return gateFleet{
		Apps:         []gateApp{notifications, payments, orders, checkout, inventory, gitlab, keycloak},
		GroupSources: 3,
		LocalApps:    []string{"cert-manager"},
	}
}

// gatePolicy pairs each app's variants by suffix: x-<ver>-dev1 waits on
// x-<ver>-dev2. The match names each app (R3: start with a few), with a
// version glob that cannot catch an app whose name starts the same.
func gatePolicy(spec gateFleet) *release.Policy {
	pair := release.FreezeGate{
		SourceSuffix: "-" + GateBackup, TargetSuffix: "-" + GatePrimary,
		BuildSkew: metav1.Duration{Duration: 40 * time.Second}, FetchTimeout: metav1.Duration{Duration: time.Minute},
	}
	verify := release.Verify{HealthyFor: metav1.Duration{Duration: 10 * time.Second}, Timeout: metav1.Duration{Duration: 2 * time.Minute}}
	var auto, approval []string
	for _, a := range spec.Apps {
		glob := a.Name + "-[0-9]*-dev[12]"
		if a.Approval {
			approval = append(approval, glob)
		} else {
			auto = append(auto, glob)
		}
	}
	var pls []release.Pipeline
	if len(approval) > 0 {
		pls = append(pls, release.Pipeline{
			Name:  "critical-approval",
			Match: release.Match{Kinds: []string{"OCIRepository"}, Names: approval},
			Stages: []release.Stage{
				{Cluster: GateBackup, Verify: release.Verify{Disabled: true}},
				{
					Cluster: GatePrimary, Mode: release.ModeFreezeGate, AutoPromote: true,
					Soak:     metav1.Duration{Duration: 60 * time.Second},
					Approval: release.Approval{Required: true, MinApprovals: 1, AllowSelfApproval: true},
					Verify:   verify, FreezeGate: pair,
				},
			},
		})
	}
	if len(auto) > 0 {
		pls = append(pls, release.Pipeline{
			Name:  "apps-auto",
			Match: release.Match{Kinds: []string{"OCIRepository"}, Names: auto},
			Stages: []release.Stage{
				{Cluster: GateBackup, Verify: release.Verify{Disabled: true}},
				{
					Cluster: GatePrimary, Mode: release.ModeFreezeGate, AutoPromote: true,
					Soak:   metav1.Duration{Duration: 75 * time.Second},
					Verify: verify, FreezeGate: pair,
				},
			},
		})
	}
	pol := &release.Policy{Pipelines: pls}
	_ = pol.Normalize()
	return pol
}

// BuildGateDemo creates the live freeze-gate demo (see GateDemo).
func BuildGateDemo(broker *store.Broker, auditLog *audit.Log, log *slog.Logger) (*GateDemo, error) {
	g, err := buildGateFleet(broker, log, gateDemoFleet())
	if err != nil {
		return nil, err
	}
	if auditLog != nil {
		auditLog.Record(audit.Entry{
			Time: time.Now().Add(-44 * time.Minute), User: "pipeline:apps-auto",
			Cluster: GatePrimary, Action: "auto-promote", Target: "OCIRepository flux-system/inventory-1.0.0-" + GatePrimary,
			Detail: "passed " + GateBackup + " (healthy 1m15s): released freeze-gate on OCIRepository flux-system/inventory-1.0.0-" + GatePrimary, Status: audit.StatusOK,
		})
	}
	return g, nil
}

// ScaleFleet builds a gate fleet of real size: each management cluster holds
// 103 OCIRepositories, 144 Kustomizations and 244 HelmReleases (24 apps
// delivered to five workload clusters, two HelmReleases each, plus four
// apps on the management cluster and 27 root and group sources).
func ScaleFleet(broker *store.Broker, log *slog.Logger) (*GateDemo, error) {
	spec := gateFleet{GroupSources: 27, LocalApps: []string{"cert-manager", "ingress-nginx", "external-secrets", "kyverno"}}
	for i := range 24 {
		a := gateApp{
			Name: fmt.Sprintf("svc%02d", i), Ver: "2.0.0", ChartVer: fmt.Sprintf("1.%d.0", i),
			Commit: "d42e901", BackupCommit: "d42e901", PrimaryCommit: "c10a001",
			BackupAge: time.Duration(i+1) * time.Second, PrimaryAge: 2 * time.Hour, Approval: i%4 == 0,
		}
		if i%6 == 5 {
			a.PrimaryCommit, a.BackupAge = a.Commit, time.Hour // in step
		}
		if i%8 == 3 {
			a.FailSites, a.FailMsg = []string{"east"}, "Helm upgrade failed: context deadline exceeded"
		}
		spec.Apps = append(spec.Apps, a)
	}
	return buildGateFleet(broker, log, spec)
}

func buildGateFleet(broker *store.Broker, log *slog.Logger, spec gateFleet) (*GateDemo, error) {
	g := &GateDemo{
		Manager: cluster.NewManager(broker, log),
		Policy:  gatePolicy(spec),
		reg:     &mockOCIRegistry{tags: map[string]string{}, revisions: map[string]string{}},
		clis:    map[string]client.Client{},
		apps:    map[string]gateApp{},
		broker:  broker,
	}
	g.OCIPromoter = promote.NewOCIPromoter(promote.OCIConfig{Insecure: true, Transport: g.reg})
	for _, a := range spec.Apps {
		g.Apps = append(g.Apps, a.Name)
		g.apps[a.Name] = a
		for _, env := range []string{GateBackup, GatePrimary} {
			g.reg.set(a.repo(), a.tag(env), gateDigest(env, a.Name, a.Commit), "")
			// Retain the previous primary manifest for rollback checks.
			if env == GatePrimary {
				previous := gateDigest(env, a.Name, a.PrimaryCommit)
				g.reg.set(a.repo(), previous, previous, "")
			}
		}
	}
	for _, env := range []string{GateBackup, GatePrimary} {
		scheme, err := flux.NewScheme()
		if err != nil {
			return nil, err
		}
		if err := corev1.AddToScheme(scheme); err != nil {
			return nil, err
		}
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(gateClusterObjs(env, spec)...).Build()
		st := store.New(c, broker, "ocirepositories", "kustomizations", "helmreleases")
		if env == GatePrimary {
			st.OnPatch(g.fetchOnRelease)
		}
		g.clis[env] = c
		g.Manager.Add(gateClusterConfig(env), st, nil)
	}
	g.buildSeq.Store(100)
	g.FetchDelay = 2500 * time.Millisecond
	return g, nil
}

// fetchOnRelease plays source-controller and kustomize-controller on the
// primary: 2.5s after the gate resumes a variant, it pulls what the tag
// holds and its Kustomizations apply it, so you can watch releasing ->
// held -> verifying -> succeeded.
func (g *GateDemo) fetchOnRelease(ctx context.Context, cli client.Client, ref store.ObjectRef) {
	if ref.Kind != sourcev1.OCIRepositoryKind {
		return
	}
	oci := &sourcev1.OCIRepository{}
	if cli.Get(ctx, client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}, oci) != nil {
		return
	}
	gh := store.ParseGateHold(oci.Annotations)
	if oci.Spec.Suspend || gh == nil || gh.State != store.GateStateReleasing || oci.Spec.Reference == nil {
		return
	}
	ns, name, tag, pin := oci.Namespace, oci.Name, oci.Spec.Reference.Tag, oci.Spec.Reference.Digest
	repo := strings.TrimPrefix(oci.Spec.URL, "oci://"+gateReg+"/")
	fetch := func() {
		digest, ok := g.reg.get(repo, tag)
		if pin != "" {
			// source-controller pulls a pinned digest whatever the tag holds.
			digest, ok = pin, true
		}
		if !ok {
			return
		}
		bg := context.Background()
		cur := &sourcev1.OCIRepository{}
		if cli.Get(bg, client.ObjectKey{Namespace: ns, Name: name}, cur) != nil || cur.Spec.Suspend {
			return
		}
		g.pull(bg, cli, cur, digest)
	}
	// A zero-delay demo is deterministic. Let the fake controller finish
	// before re-holding the source so its write cannot race the hold.
	if g.FetchDelay <= 0 {
		fetch()
	} else {
		time.AfterFunc(g.FetchDelay, fetch)
	}
}

// pull makes a management cluster fetch digest for a variant and apply it
// with all its Kustomizations, which upgrade their HelmReleases: the new
// build is healthy everywhere.
func (g *GateDemo) pull(ctx context.Context, cli client.Client, oci *sourcev1.OCIRepository, digest string) {
	now := metav1.Now()
	rev := oci.Spec.Reference.Tag + "@" + digest
	oci.Status.Artifact = &meta.Artifact{Revision: rev, Digest: digest, LastUpdateTime: now, Metadata: g.reg.metadata(digest)}
	oci.Status.Conditions = readyCond("stored artifact for "+rev, 0)
	_ = cli.Update(ctx, oci)

	applied := map[string]bool{}
	var list kustomizev1.KustomizationList
	_ = cli.List(ctx, &list, client.InNamespace("flux-system"))
	for i := range list.Items {
		ks := &list.Items[i]
		if ks.Spec.SourceRef.Kind != sourcev1.OCIRepositoryKind || ks.Spec.SourceRef.Name != oci.Name {
			continue
		}
		applied[ks.Name] = true
		ks.Status.LastAttemptedRevision, ks.Status.LastAppliedRevision = rev, rev
		ks.Status.Conditions = readyCond("Applied revision: "+rev, 0)
		_ = cli.Update(ctx, ks)
	}
	var hrs helmv2.HelmReleaseList
	_ = cli.List(ctx, &hrs)
	for i := range hrs.Items {
		hr := &hrs.Items[i]
		if !applied[hr.Labels[flux.KustomizeNameLabel]] {
			continue
		}
		hr.Status.Conditions = readyCond("Helm upgrade succeeded for release "+hr.Name, 0)
		for _, snap := range hr.Status.History {
			if snap != nil {
				snap.Status, snap.LastDeployed = "deployed", now
				break
			}
		}
		_ = cli.Update(ctx, hr)
	}
	g.broker.Notify(store.TopicChanged, "ocirepositories", "kustomizations", "helmreleases")
}

// PushBuild plays a kmbldr push: a new commit for each app (or the one
// named), a new build on both environments' tags, and the backup pulling
// its build at once. The primary stays held until the backup has soaked it.
func (g *GateDemo) PushBuild(ctx context.Context, target string) (string, error) {
	return g.pushBuild(ctx, target, true)
}

// PushUndatedBuild simulates a registry with neither commit nor timestamp
// metadata, where the gate has to rely on first observation.
func (g *GateDemo) PushUndatedBuild(ctx context.Context, target string) (string, error) {
	return g.pushBuild(ctx, target, false)
}

func (g *GateDemo) pushBuild(ctx context.Context, target string, stamp bool) (string, error) {
	seq := g.buildSeq.Add(1)
	commit := fmt.Sprintf("b%06x", seq*0x9e377&0xffffff)
	revision := ""
	if stamp {
		revision = commit
	}
	names := g.Apps
	if target != "" && target != "all" {
		names = []string{target}
	}
	pushed := 0
	for _, name := range names {
		a, ok := g.apps[name]
		if !ok {
			continue
		}
		for _, env := range []string{GateBackup, GatePrimary} {
			g.reg.set(a.repo(), a.tag(env), gateDigest(env, a.Name, commit), revision)
		}
		cli := g.clis[GateBackup]
		oci := &sourcev1.OCIRepository{}
		if err := cli.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: a.variant(GateBackup)}, oci); err != nil {
			continue
		}
		g.pull(ctx, cli, oci, gateDigest(GateBackup, a.Name, commit))
		pushed++
	}
	if pushed == 0 {
		return "", fmt.Errorf("unknown demo app %q", target)
	}
	if len(names) == 1 {
		return fmt.Sprintf("kmbldr pushed commit %s for %s · %s pulled %s · %s pending %s", commit, target, GateBackup, gateDigest(GateBackup, target, commit)[:19], GatePrimary, gateDigest(GatePrimary, target, commit)[:19]), nil
	}
	return fmt.Sprintf("kmbldr pushed commit %s for %d app(s): %s pulled it at once; %s stays held until %s has soaked it.",
		commit, pushed, GateBackup, GatePrimary, GateBackup), nil
}
