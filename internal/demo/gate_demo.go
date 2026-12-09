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
	"strings"
	"sync"
	"sync/atomic"
	"time"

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

// GateDemo bundles a live 2-cluster (dev1 -> dev2) OCIRepository freeze-gate
// demo where every app uses an overwritten "1.0.0" tag and is tracked strictly
// by digest and org.opencontainers.image.revision commit.
type GateDemo struct {
	Manager     *cluster.Manager
	Policy      *release.Policy
	OCIPromoter *promote.OCIPromoter
	Apps        []string

	reg      *mockOCIRegistry
	dev1Cli  client.Client
	dev2Cli  client.Client
	broker   *store.Broker
	buildSeq atomic.Int64
}

type mockManifest struct {
	Digest  string
	Commit  string
	Created time.Time
}

// mockOCIRegistry is an in-process HTTP RoundTripper speaking OCI Distribution v2
// (HEAD/GET /v2/<repo>/manifests/<tag>) so OCIPromoter.HeadManifest works
// without opening a loopback socket.
type mockOCIRegistry struct {
	mu    sync.RWMutex
	repos map[string]mockManifest // keyed by repo path, e.g. "kmbldr/dev2/app-payments"
}

func (m *mockOCIRegistry) set(repo string, man mockManifest) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.repos[repo] = man
}

func (m *mockOCIRegistry) get(repo string) (mockManifest, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	man, ok := m.repos[repo]
	return man, ok
}

func (m *mockOCIRegistry) RoundTrip(req *http.Request) (*http.Response, error) {
	path := strings.TrimPrefix(req.URL.Path, "/v2/")
	repo, _, ok := strings.Cut(path, "/manifests/")
	if !ok {
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader("not found")),
			Request:    req,
		}, nil
	}
	man, found := m.get(repo)
	if !found {
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader("manifest not found")),
			Request:    req,
		}, nil
	}
	hdr := http.Header{
		"Content-Type":          []string{"application/vnd.oci.image.manifest.v1+json"},
		"Docker-Content-Digest": []string{man.Digest},
		"Last-Modified":         []string{man.Created.UTC().Format(http.TimeFormat)},
	}
	if req.Method == http.MethodHead {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     hdr,
			Body:       io.NopCloser(bytes.NewReader(nil)),
			Request:    req,
		}, nil
	}
	body, _ := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"annotations": map[string]string{
			"org.opencontainers.image.revision": man.Commit,
			"org.opencontainers.image.created":  man.Created.UTC().Format(time.RFC3339),
		},
	})
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     hdr,
		Body:       io.NopCloser(bytes.NewReader(body)),
		Request:    req,
	}, nil
}

func gateDigest(clusterName, app, commit string) string {
	sum := sha256.Sum256([]byte(clusterName + ":" + app + ":" + commit))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func gateOCIObj(ns, name, url, digest, commit string, updatedAgo time.Duration, held bool) *sourcev1.OCIRepository {
	ts := time.Now().Add(-updatedAgo)
	o := &sourcev1.OCIRepository{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:  ns,
			Name:       name,
			Generation: 2,
		},
		Spec: sourcev1.OCIRepositorySpec{
			URL:       url,
			Interval:  metav1.Duration{Duration: time.Minute},
			Suspend:   held,
			Reference: &sourcev1.OCIRepositoryRef{Tag: "1.0.0"},
		},
		Status: sourcev1.OCIRepositoryStatus{
			ObservedGeneration: 2,
			Artifact: &meta.Artifact{
				Revision:       "1.0.0@" + digest,
				Digest:         digest,
				LastUpdateTime: metav1.NewTime(ts),
				Metadata: map[string]string{
					"org.opencontainers.image.revision": commit,
					"org.opencontainers.image.created":  ts.UTC().Format(time.RFC3339),
				},
			},
			Conditions: readyCond("stored artifact for 1.0.0@"+digest[:15], updatedAgo),
		},
	}
	if held {
		holdRaw, _ := json.Marshal(store.GateHoldState{
			State:         store.GateStateHeld,
			SourceCluster: "dev1",
			SourceObject:  ns + "/" + name,
		})
		o.Annotations = map[string]string{store.GateHoldAnnotation: string(holdRaw)}
	}
	return o
}

func gateKSObj(ns, name, srcName, rev, workloadSecret string, updatedAgo time.Duration, failMsg string) *kustomizev1.Kustomization {
	conds := readyCond("Applied revision: "+rev, updatedAgo)
	lastApplied := rev
	if failMsg != "" {
		conds = failCond("HealthCheckFailed", failMsg, updatedAgo)
		lastApplied = ""
	}
	ks := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Generation: 2},
		Spec: kustomizev1.KustomizationSpec{
			Interval:  metav1.Duration{Duration: time.Minute},
			Path:      "./",
			Prune:     true,
			SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: srcName},
		},
		Status: kustomizev1.KustomizationStatus{
			ObservedGeneration:    2,
			LastAppliedRevision:   lastApplied,
			LastAttemptedRevision: rev,
			Conditions:            conds,
			Inventory: &kustomizev1.ResourceInventory{Entries: []kustomizev1.ResourceRef{
				{ID: "apps_" + name + "_apps_Deployment", Version: "v1"},
				{ID: "apps_" + name + "__Service", Version: "v1"},
			}},
		},
	}
	if workloadSecret != "" {
		onWorkload(ks, workloadSecret)
	}
	return ks
}

// BuildGateDemo creates a live 2-cluster (dev1 -> dev2) OCIRepository
// freeze-gate showcase with auto-promote apps, a failing build blocked in dev1,
// and approval-gated apps — all using overwritten tag "1.0.0" differentiated
// strictly by digest + commit.
func BuildGateDemo(broker *store.Broker, auditLog *audit.Log, log *slog.Logger) (*GateDemo, error) {
	mgr := cluster.NewManager(broker, log)
	reg := &mockOCIRegistry{repos: map[string]mockManifest{}}

	type appSpec struct {
		name         string
		oldCommit    string
		newCommit    string // empty means already in sync on oldCommit
		dev1Age      time.Duration
		dev2Age      time.Duration
		dev1FailMsg  string
		needsApprove bool
	}
	apps := []appSpec{
		// Auto-promote apps (soak = 45s) staggered so you watch each stage live:
		{name: "app-notifications", oldCommit: "c10a001", newCommit: "d42e901", dev1Age: 50 * time.Second, dev2Age: 2 * time.Hour},
		{name: "app-payments", oldCommit: "c10a001", newCommit: "d42e901", dev1Age: 20 * time.Second, dev2Age: 2 * time.Hour},
		{name: "app-orders", oldCommit: "c10a001", newCommit: "d42e901", dev1Age: 5 * time.Second, dev2Age: 2 * time.Hour},
		{
			name:        "app-checkout",
			oldCommit:   "c10a001",
			newCommit:   "bad9901",
			dev1Age:     3 * time.Minute,
			dev2Age:     2 * time.Hour,
			dev1FailMsg: "Deployment/app-checkout: pod app-checkout-7d9f8c6b5-x2kqp is in CrashLoopBackOff (back-off 40s restarting failed container): panic: missing required env CHECKOUT_PAYMENTS_URL",
		},
		{name: "app-inventory", oldCommit: "c10a001", newCommit: "", dev1Age: 45 * time.Minute, dev2Age: 44 * time.Minute},
		// Approval-gated apps (soak = 30s):
		{name: "gitlab", oldCommit: "c10a001", newCommit: "f7b90c4", dev1Age: 90 * time.Second, dev2Age: 3 * time.Hour, needsApprove: true},
		{name: "keycloak", oldCommit: "c10a001", newCommit: "e2a41b8", dev1Age: 10 * time.Second, dev2Age: 3 * time.Hour, needsApprove: true},
	}

	var dev1Objs, dev2Objs []client.Object
	appNames := make([]string, 0, len(apps))
	for _, a := range apps {
		appNames = append(appNames, a.name)
		d1Commit := a.oldCommit
		if a.newCommit != "" {
			d1Commit = a.newCommit
		}
		d1Digest := gateDigest("dev1", a.name, d1Commit)
		d2CurDigest := gateDigest("dev2", a.name, a.oldCommit)
		d2RegCommit := d1Commit
		d2RegDigest := gateDigest("dev2", a.name, d2RegCommit)

		repo1 := "kmbldr/dev1/" + a.name
		repo2 := "kmbldr/dev2/" + a.name
		url1 := "oci://registry.demo.local/" + repo1
		url2 := "oci://registry.demo.local/" + repo2

		reg.set(repo1, mockManifest{Digest: d1Digest, Commit: d1Commit, Created: time.Now().Add(-a.dev1Age)})
		reg.set(repo2, mockManifest{Digest: d2RegDigest, Commit: d2RegCommit, Created: time.Now().Add(-a.dev1Age)})

		dev1Objs = append(dev1Objs,
			gateOCIObj("flux-system", a.name, url1, d1Digest, d1Commit, a.dev1Age, false),
			gateKSObj("flux-system", a.name, a.name, "1.0.0@"+d1Digest, "dev1-wl-kubeconfig", a.dev1Age, a.dev1FailMsg),
		)
		dev2Objs = append(dev2Objs,
			gateOCIObj("flux-system", a.name, url2, d2CurDigest, a.oldCommit, a.dev2Age, true),
			gateKSObj("flux-system", a.name, a.name, "1.0.0@"+d2CurDigest, "dev2-wl-kubeconfig", a.dev2Age, ""),
		)
	}

	installed := []string{"ocirepositories", "kustomizations", "helmreleases"}
	buildCluster := func(cfg cluster.ClusterConfig, objs []client.Object, isDev2 bool) (client.Client, error) {
		scheme, err := flux.NewScheme()
		if err != nil {
			return nil, err
		}
		if err := corev1.AddToScheme(scheme); err != nil {
			return nil, err
		}
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
		st := store.New(c, broker, installed...)
		if isDev2 {
			st.OnPatch(func(ctx context.Context, cli client.Client, ref store.ObjectRef) {
				if ref.Kind != sourcev1.OCIRepositoryKind {
					return
				}
				oci := &sourcev1.OCIRepository{}
				if cli.Get(ctx, client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}, oci) != nil {
					return
				}
				gh := store.ParseGateHold(oci.Annotations)
				if oci.Spec.Suspend || gh == nil || gh.State != store.GateStateReleasing {
					return
				}
				// Simulate source-controller + kustomize-controller pulling the
				// latest 1.0.0 digest from the registry 2.5s after release so
				// you can observe releasing -> held -> verifying -> succeeded.
				ns, name, ociURL := oci.Namespace, oci.Name, oci.Spec.URL
				go func() {
					time.Sleep(2500 * time.Millisecond)
					repo := strings.TrimPrefix(ociURL, "oci://registry.demo.local/")
					man, ok := reg.get(repo)
					if !ok {
						return
					}
					bg := context.Background()
					cur := &sourcev1.OCIRepository{}
					if cli.Get(bg, client.ObjectKey{Namespace: ns, Name: name}, cur) != nil || cur.Spec.Suspend {
						return
					}
					now := metav1.Now()
					cur.Status.Artifact = &meta.Artifact{
						Revision:       "1.0.0@" + man.Digest,
						Digest:         man.Digest,
						LastUpdateTime: now,
						Metadata: map[string]string{
							"org.opencontainers.image.revision": man.Commit,
							"org.opencontainers.image.created":  man.Created.UTC().Format(time.RFC3339),
						},
					}
					cur.Status.Conditions = readyCond("stored artifact for 1.0.0@"+man.Digest[:15], 0)
					_ = cli.Update(bg, cur)

					ks := &kustomizev1.Kustomization{}
					if cli.Get(bg, client.ObjectKey{Namespace: ns, Name: name}, ks) == nil {
						ks.Status.LastAppliedRevision = "1.0.0@" + man.Digest
						ks.Status.LastAttemptedRevision = "1.0.0@" + man.Digest
						ks.Status.Conditions = readyCond("Applied revision: 1.0.0@"+man.Digest, 0)
						_ = cli.Update(bg, ks)
					}
					broker.Notify(store.TopicChanged, "ocirepositories", "kustomizations")
				}()
			})
		}
		mgr.Add(cfg, st, nil)
		return c, nil
	}

	dev1Cli, err := buildCluster(cluster.ClusterConfig{
		Name: "dev1", DisplayName: "dev1 (Backup / Proving)", Tier: "dev", Order: 1,
		Workloads: []cluster.WorkloadConfig{{Name: "dev1-wl", DisplayName: "dev1-wl", SecretRef: "dev1-wl-kubeconfig", Region: "us-west-2"}},
	}, dev1Objs, false)
	if err != nil {
		return nil, err
	}
	dev2Cli, err := buildCluster(cluster.ClusterConfig{
		Name: "dev2", DisplayName: "dev2 (Primary / Gated)", Tier: "staging", Order: 2,
		Workloads: []cluster.WorkloadConfig{{Name: "dev2-wl", DisplayName: "dev2-wl", SecretRef: "dev2-wl-kubeconfig", Region: "us-west-2"}},
	}, dev2Objs, true)
	if err != nil {
		return nil, err
	}

	pol := &release.Policy{
		Pipelines: []release.Pipeline{
			{
				Name:  "critical-approval",
				Match: release.Match{Kinds: []string{"OCIRepository"}, Names: []string{"gitlab", "keycloak"}},
				Stages: []release.Stage{
					{Cluster: "dev1", Verify: release.Verify{Disabled: true}},
					{
						Cluster:     "dev2",
						Mode:        release.ModeFreezeGate,
						AutoPromote: true,
						Soak:        metav1.Duration{Duration: 30 * time.Second},
						Approval:    release.Approval{Required: true, MinApprovals: 1, AllowSelfApproval: true},
						Verify:      release.Verify{HealthyFor: metav1.Duration{Duration: 10 * time.Second}, Timeout: metav1.Duration{Duration: 2 * time.Minute}},
						FreezeGate:  release.FreezeGate{BuildSkew: metav1.Duration{Duration: 5 * time.Minute}, FetchTimeout: metav1.Duration{Duration: time.Minute}},
					},
				},
			},
			{
				Name:  "apps-auto",
				Match: release.Match{Kinds: []string{"OCIRepository"}, Names: []string{"app-*"}},
				Stages: []release.Stage{
					{Cluster: "dev1", Verify: release.Verify{Disabled: true}},
					{
						Cluster:     "dev2",
						Mode:        release.ModeFreezeGate,
						AutoPromote: true,
						Soak:        metav1.Duration{Duration: 45 * time.Second},
						Verify:      release.Verify{HealthyFor: metav1.Duration{Duration: 10 * time.Second}, Timeout: metav1.Duration{Duration: 2 * time.Minute}},
						FreezeGate:  release.FreezeGate{BuildSkew: metav1.Duration{Duration: 5 * time.Minute}, FetchTimeout: metav1.Duration{Duration: time.Minute}},
					},
				},
			},
		},
	}
	_ = pol.Normalize()

	if auditLog != nil {
		auditLog.Record(audit.Entry{
			Time: time.Now().Add(-44 * time.Minute), User: "pipeline:apps-auto",
			Cluster: "dev2", Action: "auto-promote", Target: "OCIRepository flux-system/app-inventory",
			Detail: "passed dev1 (healthy 45s): Released freeze-gate on OCIRepository flux-system/app-inventory in dev2 (commit c10a001)", Status: audit.StatusOK,
		})
	}

	gd := &GateDemo{
		Manager:     mgr,
		Policy:      pol,
		OCIPromoter: promote.NewOCIPromoter(promote.OCIConfig{Insecure: true, Transport: reg}),
		Apps:        appNames,
		reg:         reg,
		dev1Cli:     dev1Cli,
		dev2Cli:     dev2Cli,
		broker:      broker,
	}
	gd.buildSeq.Store(100)
	return gd, nil
}

// PushBuild simulates a kmbldr CI push on tag "1.0.0": it builds a fresh
// commit with distinct per-cluster digests, updates the mock registry for dev2
// (still held), and deploys the new healthy build into dev1 so the soak clock
// starts.
func (g *GateDemo) PushBuild(ctx context.Context, target string) (string, error) {
	seq := g.buildSeq.Add(1)
	commit := fmt.Sprintf("b%06x", seq*0x9e377&0xffffff)
	targets := g.Apps
	if target != "" && target != "all" {
		targets = []string{target}
	}
	now := metav1.Now()
	pushed := 0
	for _, app := range targets {
		d1Digest := gateDigest("dev1", app, commit)
		d2Digest := gateDigest("dev2", app, commit)
		g.reg.set("kmbldr/dev1/"+app, mockManifest{Digest: d1Digest, Commit: commit, Created: now.Time})
		g.reg.set("kmbldr/dev2/"+app, mockManifest{Digest: d2Digest, Commit: commit, Created: now.Time})

		oci := &sourcev1.OCIRepository{}
		if err := g.dev1Cli.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: app}, oci); err != nil {
			continue
		}
		oci.Status.Artifact = &meta.Artifact{
			Revision:       "1.0.0@" + d1Digest,
			Digest:         d1Digest,
			LastUpdateTime: now,
			Metadata: map[string]string{
				"org.opencontainers.image.revision": commit,
				"org.opencontainers.image.created":  now.UTC().Format(time.RFC3339),
			},
		}
		oci.Status.Conditions = readyCond("stored artifact for 1.0.0@"+d1Digest[:15], 0)
		if err := g.dev1Cli.Update(ctx, oci); err != nil {
			return "", err
		}

		ks := &kustomizev1.Kustomization{}
		if err := g.dev1Cli.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: app}, ks); err == nil {
			ks.Status.LastAppliedRevision = "1.0.0@" + d1Digest
			ks.Status.LastAttemptedRevision = "1.0.0@" + d1Digest
			ks.Status.Conditions = readyCond("Applied revision: 1.0.0@"+d1Digest, 0)
			_ = g.dev1Cli.Update(ctx, ks)
		}
		pushed++
	}
	if pushed == 0 {
		return "", fmt.Errorf("unknown demo app %q", target)
	}
	g.broker.Notify(store.TopicChanged, "ocirepositories", "kustomizations")
	return fmt.Sprintf("Pushed new 1.0.0 build (commit %s) to %d app(s) in dev1 & registry — dev2 stays held until dev1 soaks.", commit, pushed), nil
}
