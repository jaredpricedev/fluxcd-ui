package release_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

type gateClusterFixture struct {
	client client.Client
	store  *store.Store
}

func newGateFixture(t *testing.T, backupObjs, primaryObjs []client.Object) (*cluster.Manager, gateClusterFixture, gateClusterFixture) {
	t.Helper()
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	broker := store.NewBroker(time.Millisecond)
	bc := fake.NewClientBuilder().WithScheme(scheme).WithObjects(backupObjs...).Build()
	pc := fake.NewClientBuilder().WithScheme(scheme).WithObjects(primaryObjs...).Build()
	bs := store.New(bc, broker, "ocirepositories", "kustomizations", "helmreleases")
	ps := store.New(pc, broker, "ocirepositories", "kustomizations", "helmreleases")

	mgr := cluster.NewManager(broker, slog.New(slog.DiscardHandler))
	mgr.Add(cluster.ClusterConfig{Name: "backup", Tier: "dev", Order: 1}, bs, nil)
	mgr.Add(cluster.ClusterConfig{Name: "primary", Tier: "prod", Order: 2}, ps, nil)
	return mgr, gateClusterFixture{bc, bs}, gateClusterFixture{pc, ps}
}

func gateOCI(name, url, tag, digest, revMeta string, updated time.Time) *sourcev1.OCIRepository {
	var md map[string]string
	if revMeta != "" {
		md = map[string]string{"org.opencontainers.image.revision": revMeta}
	}
	return &sourcev1.OCIRepository{
		ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: name},
		Spec:       sourcev1.OCIRepositorySpec{URL: url, Reference: &sourcev1.OCIRepositoryRef{Tag: tag}},
		Status: sourcev1.OCIRepositoryStatus{
			Artifact: &fluxmeta.Artifact{
				Revision:       tag + "@" + digest,
				LastUpdateTime: metav1.NewTime(updated),
				Metadata:       md,
			},
			Conditions: []metav1.Condition{{
				Type: fluxmeta.ReadyCondition, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(updated),
			}},
		},
	}
}

func gateKS(name, ociName, rev string, updated time.Time) *kustomizev1.Kustomization {
	return &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: name},
		Spec:       kustomizev1.KustomizationSpec{SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: ociName}},
		Status: kustomizev1.KustomizationStatus{
			LastAppliedRevision: rev,
			Conditions: []metav1.Condition{{
				Type: fluxmeta.ReadyCondition, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(updated),
			}},
		},
	}
}

// End-to-end OCIRepository freeze-gate with OCI HEAD:
// - Auto-enrolls primary OCIRepository into held (suspend: true) while keeping Kustomization active
// - Holds back release while primary's registry commit != backup's commit
// - Releases once backup matches commit and soaks healthy
// - Immediately re-suspends primary OCIRepository as soon as source-controller fetches the digest
// - Verifies rollout health via downstream Kustomization even after OCIRepository is re-held.
func TestFreezeGateEndToEndWithOCIHead(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

	var regMu sync.Mutex
	regDigest := "sha256:primary-v1"
	regRev := "commit-1"
	regCreated := now.Add(-time.Hour)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		regMu.Lock()
		d, rev, cr := regDigest, regRev, regCreated
		regMu.Unlock()
		w.Header().Set("Docker-Content-Digest", d)
		w.Header().Set("Last-Modified", cr.UTC().Format(http.TimeFormat))
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"schemaVersion": 2,
			"annotations": map[string]string{
				"org.opencontainers.image.revision": rev,
				"org.opencontainers.image.created":  cr.UTC().Format(time.RFC3339),
			},
		})
	}))
	defer srv.Close()
	ociURL := "oci://" + strings.TrimPrefix(srv.URL, "http://") + "/org/core-app-primary"

	// Per-cluster builds on overwritten tag "1.0.0": backup and primary have different digests!
	mgr, backup, primary := newGateFixture(t,
		[]client.Object{
			gateOCI("app-backup", "oci://reg/org/app-backup", "1.0.0", "sha256:backup-v1", "commit-1", now.Add(-time.Hour)),
			gateKS("app-backup", "app-backup", "1.0.0@sha256:backup-v1", now.Add(-time.Hour)),
		},
		[]client.Object{
			gateOCI("app-primary", ociURL, "1.0.0", "sha256:primary-v1", "commit-1", now.Add(-time.Hour)),
			gateKS("app-primary", "app-primary", "1.0.0@sha256:primary-v1", now.Add(-time.Hour)),
		},
	)

	policy := &release.Policy{Pipelines: []release.Pipeline{{
		Name:  "per-cluster",
		Match: release.Match{Kinds: []string{"OCIRepository"}},
		Stages: []release.Stage{
			{Cluster: "backup", Verify: release.Verify{Disabled: true}},
			{
				Cluster:     "primary",
				AutoPromote: true,
				Soak:        dur(10 * time.Minute),
				Mode:        release.ModeFreezeGate,
				FreezeGate: release.FreezeGate{
					SourceSuffix: "-backup",
					TargetSuffix: "-primary",
					BuildSkew:    dur(15 * time.Minute),
					FetchTimeout: dur(2 * time.Minute),
				},
			},
		},
	}}}
	if err := policy.Normalize(); err != nil {
		t.Fatal(err)
	}

	ociClient := promote.NewOCIPromoter(promote.OCIConfig{Insecure: true})
	svc := release.NewService(policy, mgr, &release.Executor{Clusters: mgr, OCI: ociClient}, state.NewMemory(), audit.New(50, nil), slog.New(slog.DiscardHandler))
	svc.SetClock(func() time.Time { return now })

	// 1. First Reconcile auto-holds primary's OCIRepository (Kustomization remains active).
	svc.Reconcile(ctx)
	pInfo, err := primary.store.OCIRepo(ctx, "flux-system", "app-primary")
	if err != nil || !pInfo.Suspended || pInfo.GateHold == nil || pInfo.GateHold.State != store.GateStateHeld {
		t.Fatalf("expected primary OCIRepository auto-held, got %+v (err=%v)", pInfo, err)
	}
	ks := &kustomizev1.Kustomization{}
	_ = primary.client.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: "app-primary"}, ks)
	if ks.Spec.Suspend {
		t.Fatal("primary Kustomization must stay active (unsuspended) in OCIRepository freeze-gate mode")
	}

	// 2. Commit-2 builds primary in registry BEFORE backup has pulled commit-2: must WAIT.
	now = now.Add(time.Minute)
	regMu.Lock()
	regDigest, regRev, regCreated = "sha256:primary-v2", "commit-2", now
	regMu.Unlock()

	svc.Reconcile(ctx)
	pInfo, _ = primary.store.OCIRepo(ctx, "flux-system", "app-primary")
	if !pInfo.Suspended || pInfo.GateHold.State != store.GateStateHeld {
		t.Fatalf("gate released primary before backup had commit-2: %+v", pInfo.GateHold)
	}
	st, _ := svc.StageStatus("ocirepositories/flux-system/app-primary", "primary")
	if !strings.Contains(st.Message, "differs from backup commit") {
		t.Fatalf("expected commit mismatch wait message, got %q", st.Message)
	}

	// 3. Backup pulls commit-2 and applies it; soak is 10m so after 2m it must still soak.
	bOCI := &sourcev1.OCIRepository{}
	_ = backup.client.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: "app-backup"}, bOCI)
	bOCI.Status.Artifact = &fluxmeta.Artifact{
		Revision: "1.0.0@sha256:backup-v2", LastUpdateTime: metav1.NewTime(now),
		Metadata: map[string]string{"org.opencontainers.image.revision": "commit-2"},
	}
	_ = backup.client.Update(ctx, bOCI)
	bKS := &kustomizev1.Kustomization{}
	_ = backup.client.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: "app-backup"}, bKS)
	bKS.Status.LastAppliedRevision = "1.0.0@sha256:backup-v2"
	_ = backup.client.Update(ctx, bKS)

	now = now.Add(2 * time.Minute)
	svc.Reconcile(ctx)
	pInfo, _ = primary.store.OCIRepo(ctx, "flux-system", "app-primary")
	if !pInfo.Suspended || pInfo.GateHold.State != store.GateStateHeld {
		t.Fatalf("gate released before 10m soak elapsed: %+v", pInfo.GateHold)
	}

	// 4. Advance clock past 10m soak: gate releases primary (state: releasing, suspend: false).
	now = now.Add(10 * time.Minute)
	svc.Reconcile(ctx)
	pInfo, _ = primary.store.OCIRepo(ctx, "flux-system", "app-primary")
	if pInfo.Suspended || pInfo.GateHold == nil || pInfo.GateHold.State != store.GateStateReleasing || pInfo.GateHold.TargetDigest != "sha256:primary-v2" {
		t.Fatalf("expected primary releasing sha256:primary-v2, got suspended=%v hold=%+v", pInfo.Suspended, pInfo.GateHold)
	}

	// 5. Simulate source-controller fetching sha256:primary-v2; next Reconcile immediately re-holds!
	pOCI := &sourcev1.OCIRepository{}
	_ = primary.client.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: "app-primary"}, pOCI)
	pOCI.Status.Artifact = &fluxmeta.Artifact{
		Revision: "1.0.0@sha256:primary-v2", LastUpdateTime: metav1.NewTime(now),
		Metadata: map[string]string{"org.opencontainers.image.revision": "commit-2"},
	}
	_ = primary.client.Update(ctx, pOCI)

	// Simulate pod crash/handover: a brand-new leader Service finishes re-holding.
	leader2 := release.NewService(policy, mgr, &release.Executor{Clusters: mgr, OCI: ociClient}, svc.State, audit.New(50, nil), slog.New(slog.DiscardHandler))
	leader2.SetClock(func() time.Time { return now })
	leader2.Reconcile(ctx)

	pInfo, _ = primary.store.OCIRepo(ctx, "flux-system", "app-primary")
	if !pInfo.Suspended || pInfo.GateHold == nil || pInfo.GateHold.State != store.GateStateHeld {
		t.Fatalf("new leader did not re-hold primary after fetch: suspended=%v hold=%+v", pInfo.Suspended, pInfo.GateHold)
	}

	// 6. Downstream Kustomization in primary applies sha256:primary-v2; rollout verifies & succeeds!
	pKS := &kustomizev1.Kustomization{}
	_ = primary.client.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: "app-primary"}, pKS)
	pKS.Status.LastAppliedRevision = "1.0.0@sha256:primary-v2"
	_ = primary.client.Update(ctx, pKS)

	now = now.Add(2 * time.Minute)
	leader2.Reconcile(ctx)
	rollouts, _ := leader2.Rollouts.List(ctx)
	if len(rollouts) != 1 || rollouts[0].Phase != release.PhaseSucceeded {
		t.Fatalf("expected rollout to succeed while OCIRepository is re-held, got %+v", rollouts)
	}
}

// High-stakes approval requests pin primary's pending digest: if CI overwrites
// primary's tag before an approver approves, TryExecute supersedes the request
// instead of releasing an unapproved build.
func TestFreezeGateApprovalSupersededWhenTagOverwritten(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

	var regMu sync.Mutex
	regDigest := "sha256:primary-v2"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		regMu.Lock()
		d := regDigest
		regMu.Unlock()
		w.Header().Set("Docker-Content-Digest", d)
		w.Header().Set("Last-Modified", now.Add(-30*time.Minute).UTC().Format(http.TimeFormat))
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = w.Write([]byte(`{"schemaVersion":2}`))
	}))
	defer srv.Close()
	ociURL := "oci://" + strings.TrimPrefix(srv.URL, "http://") + "/org/gitlab"

	mgr, _, primary := newGateFixture(t,
		[]client.Object{
			gateOCI("gitlab", "oci://reg/org/gitlab-backup", "1.0.0", "sha256:backup-v2", "", now.Add(-30*time.Minute)),
			gateKS("gitlab", "gitlab", "1.0.0@sha256:backup-v2", now.Add(-30*time.Minute)),
		},
		[]client.Object{
			gateOCI("gitlab", ociURL, "1.0.0", "sha256:primary-v1", "", now.Add(-2*time.Hour)),
			gateKS("gitlab", "gitlab", "1.0.0@sha256:primary-v1", now.Add(-2*time.Hour)),
		},
	)

	policy := &release.Policy{Pipelines: []release.Pipeline{{
		Name: "gitlab-gate",
		Stages: []release.Stage{
			{Cluster: "backup", Verify: release.Verify{Disabled: true}},
			{
				Cluster:     "primary",
				AutoPromote: true,
				Soak:        dur(5 * time.Minute),
				Mode:        release.ModeFreezeGate,
				Approval:    release.Approval{Required: true, MinApprovals: 1, Groups: []string{"k8s-admins"}},
			},
		},
	}}}
	_ = policy.Normalize()
	ociClient := promote.NewOCIPromoter(promote.OCIConfig{Insecure: true})
	svc := release.NewService(policy, mgr, &release.Executor{Clusters: mgr, OCI: ociClient}, state.NewMemory(), audit.New(50, nil), slog.New(slog.DiscardHandler))
	svc.SetClock(func() time.Time { return now })

	// Reconcile enrolls primary and opens a digest-pinned approval request for sha256:primary-v2.
	svc.Reconcile(ctx)
	reqs, _ := svc.Requests.List(ctx)
	if len(reqs) != 1 || reqs[0].TargetDigest != "sha256:primary-v2" {
		t.Fatalf("expected 1 digest-pinned request, got %+v", reqs)
	}

	// Before approval, CI overwrites primary's 1.0.0 tag with an untested build!
	regMu.Lock()
	regDigest = "sha256:primary-v3-untested"
	regMu.Unlock()

	jared := authz.Identity{User: "jared", Groups: []string{"k8s-admins"}}
	got, _, err := svc.Approve(ctx, reqs[0].ID, jared, "lgtm")
	if err == nil || got.Status != release.RequestSuperseded {
		t.Fatalf("expected superseded request on overwritten tag, got status=%s err=%v", got.Status, err)
	}
	pInfo, _ := primary.store.OCIRepo(ctx, "flux-system", "gitlab")
	if !pInfo.Suspended || pInfo.GateHold.State != store.GateStateHeld {
		t.Fatalf("primary must remain held after superseded approval, got suspended=%v hold=%+v", pInfo.Suspended, pInfo.GateHold)
	}
}

// Registry outage (no OCI registry creds), fetch timeout re-hold, and
// break-glass planning when backup is offline.
func TestFreezeGateFailsClosedAndRecoversFromFetchTimeout(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

	mgr, backup, primary := newGateFixture(t,
		[]client.Object{
			gateOCI("app", "oci://reg/org/app-b", "1.0.0", "sha256:backup-v1", "", now.Add(-time.Hour)),
			gateKS("app", "app", "1.0.0@sha256:backup-v1", now.Add(-time.Hour)),
		},
		[]client.Object{
			gateOCI("app", "oci://reg/org/app-p", "1.0.0", "sha256:primary-v1", "", now.Add(-time.Hour)),
			gateKS("app", "app", "1.0.0@sha256:primary-v1", now.Add(-time.Hour)),
		},
	)
	policy := &release.Policy{Pipelines: []release.Pipeline{{
		Name: "registry-offline",
		Stages: []release.Stage{
			{Cluster: "backup", Verify: release.Verify{Disabled: true}},
			{
				Cluster:     "primary",
				AutoPromote: true,
				Soak:        dur(5 * time.Minute),
				Mode:        release.ModeFreezeGate,
				FreezeGate:  release.FreezeGate{FetchTimeout: dur(2 * time.Minute)},
			},
		},
	}}}
	_ = policy.Normalize()
	// No OCI client is available to resolve the primary tag.
	svc := release.NewService(policy, mgr, &release.Executor{Clusters: mgr}, state.NewMemory(), nil, slog.New(slog.DiscardHandler))
	svc.SetClock(func() time.Time { return now })

	// First reconcile seeds baseline and holds primary (no spurious release).
	svc.Reconcile(ctx)
	pInfo, _ := primary.store.OCIRepo(ctx, "flux-system", "app")
	if !pInfo.Suspended || pInfo.GateHold.State != store.GateStateHeld {
		t.Fatalf("expected held on initial baseline, got %+v", pInfo)
	}
	if st, _ := svc.StageStatus("ocirepositories/flux-system/app", "primary"); !strings.Contains(st.Message, "registry not checked") {
		t.Fatalf("expected registry warning in stage note, got %q", st.Message)
	}

	// Even a qualified backup does not identify the primary digest.
	bOCI := &sourcev1.OCIRepository{}
	_ = backup.client.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: "app"}, bOCI)
	bOCI.Status.Artifact = &fluxmeta.Artifact{Revision: "1.0.0@sha256:backup-v2", LastUpdateTime: metav1.NewTime(now)}
	_ = backup.client.Update(ctx, bOCI)
	bKS := &kustomizev1.Kustomization{}
	_ = backup.client.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: "app"}, bKS)
	bKS.Status.LastAppliedRevision = "1.0.0@sha256:backup-v2"
	_ = backup.client.Update(ctx, bKS)

	now = now.Add(10 * time.Minute)
	svc.Reconcile(ctx)
	pInfo, _ = primary.store.OCIRepo(ctx, "flux-system", "app")
	if !pInfo.Suspended || pInfo.GateHold.State != store.GateStateHeld {
		t.Fatal("released an unresolved tag")
	}
	// Simulate forged releasing annotation missing sourceCluster/sourceObject and past deadline:
	// timeout re-hold must re-populate sourceCluster and sourceObject.
	_ = primary.store.SetGateHold(ctx, "flux-system", "app", &store.GateHoldState{
		State: store.GateStateReleasing, PreviousDigest: "sha256:primary-v1", Deadline: now.Add(-time.Minute),
	}, false)
	now = now.Add(3 * time.Minute)
	svc.Reconcile(ctx)
	pInfo, _ = primary.store.OCIRepo(ctx, "flux-system", "app")
	if !pInfo.Suspended || pInfo.GateHold.State != store.GateStateHeld || pInfo.GateHold.SourceCluster != "backup" || pInfo.GateHold.SourceObject != "flux-system/app" {
		t.Fatalf("expected fetch timeout to re-hold and preserve source metadata, got suspended=%v hold=%+v", pInfo.Suspended, pInfo.GateHold)
	}

	// Unreachable backup (watch error) must NOT count as healthy soak, must surface
	// unreachable status even with the registry offline, and must restart soak after recovery.
	backup.store.SetWatchError(errors.New("Get \"https://10.0.0.2:6443/version\": dial tcp 10.0.0.2:6443: connect: connection refused"))
	svc.Reconcile(ctx)
	if st, _ := svc.StageStatus("ocirepositories/flux-system/app", "primary"); !strings.Contains(st.Message, "upstream cluster backup unreachable") {
		t.Fatalf("stage note during outage = %q, want upstream unreachable", st.Message)
	}
	plan, err := svc.Plan(ctx, "ocirepositories", "flux-system", "app", "backup", "primary")
	if err != nil || !plan.Offers(release.ModeFreezeGate) {
		t.Fatalf("break-glass Plan with unreachable backup = %+v, %v", plan, err)
	}
	g := svc.Gate(ctx, plan)
	if g.SourceErr == nil || g.SoakMet() || strings.Contains(g.SourceErr.Error(), "https://") {
		t.Fatalf("unreachable backup Gate: SourceErr=%v SoakMet=%v (want concise non-URL error)", g.SourceErr, g.SoakMet())
	}
	detail, err := svc.Exec.Execute(ctx, plan, release.ModeFreezeGate, "admin", false)
	if err == nil || !strings.Contains(err.Error(), "target digest") {
		t.Fatalf("break-glass Execute detail = %q, err=%v", detail, err)
	}

	// After backup recovers from a 10m outage, soak must restart from recovery (0s),
	// not include the 10m outage duration!
	now = now.Add(10 * time.Minute)
	backup.store.SetWatchError(nil)
	planRecovered, err := svc.Plan(ctx, "ocirepositories", "flux-system", "app", "backup", "primary")
	if err != nil {
		t.Fatal(err)
	}
	gRecovered := svc.Gate(ctx, planRecovered)
	if gRecovered.SourceErr != nil || gRecovered.SoakMet() || gRecovered.HealthyFor != 0 {
		t.Fatalf("soak after outage recovery = HealthyFor:%s SoakMet:%v err:%v; want 0s restart", gRecovered.HealthyFor, gRecovered.SoakMet(), gRecovered.SourceErr)
	}

	// Flux Operator DirectPatchError must name fluxcd.controlplane.io/reconcile: disabled.
	dpe := &release.DirectPatchError{Cluster: "primary", Target: store.ObjectRef{Kind: "OCIRepository", Namespace: "flux-system", Name: "app"}, Owner: "flux-operator:flux-system/apps"}
	if !strings.Contains(dpe.Error(), "fluxcd.controlplane.io/reconcile: disabled") {
		t.Fatalf("Flux Operator DirectPatchError = %q", dpe.Error())
	}
}

// undatedRegistry serves a tag's manifest digest with no Last-Modified and no
// created or revision annotation, as kmbldr's registry does (A10).
func undatedRegistry(t *testing.T, digest *string, mu *sync.Mutex) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		d := *digest
		mu.Unlock()
		w.Header().Set("Docker-Content-Digest", d)
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = w.Write([]byte(`{"schemaVersion":2}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// A10: with no build time from the registry, the gate dates the primary's
// waiting build by when it first saw it. The backup's old, healthy build
// must not release it, on any pass: the primary stays held until the backup
// pulls a newer build and soaks it. Names follow kmbldr: <app>-<ver>-<env>
// on tag <ver>-<env>, paired by suffix.
func TestFreezeGateDatesUndatedBuildByFirstSeen(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	regDigest := "sha256:dev1-v1"
	srv := undatedRegistry(t, &regDigest, &mu)
	ociURL := "oci://" + strings.TrimPrefix(srv.URL, "http://") + "/kmbldr/x"

	old := now.Add(-3 * time.Hour)
	mgr, backup, primary := newGateFixture(t,
		[]client.Object{
			gateOCI("x-2.0.0-dev2", "oci://reg/kmbldr/x", "2.0.0-dev2", "sha256:dev2-v1", "", old),
			gateKS("x-dev2-east", "x-2.0.0-dev2", "2.0.0-dev2@sha256:dev2-v1", old),
		},
		[]client.Object{
			gateOCI("x-2.0.0-dev1", ociURL, "2.0.0-dev1", "sha256:dev1-v1", "", old),
			gateKS("x-dev1-east", "x-2.0.0-dev1", "2.0.0-dev1@sha256:dev1-v1", old),
		},
	)
	policy := &release.Policy{Pipelines: []release.Pipeline{{
		Name:  "dev",
		Match: release.Match{Kinds: []string{"OCIRepository"}, Names: []string{"x-*-dev1", "x-*-dev2"}},
		Stages: []release.Stage{
			{Cluster: "backup"},
			{
				Cluster: "primary", Mode: release.ModeFreezeGate, AutoPromote: true, Soak: dur(30 * time.Minute),
				FreezeGate: release.FreezeGate{SourceSuffix: "-dev2", TargetSuffix: "-dev1"},
			},
		},
	}}}
	if err := policy.Normalize(); err != nil {
		t.Fatal(err)
	}
	svc := release.NewService(policy, mgr, &release.Executor{Clusters: mgr, OCI: promote.NewOCIPromoter(promote.OCIConfig{Insecure: true})},
		state.NewMemory(), audit.New(50, nil), slog.New(slog.DiscardHandler))
	svc.SetClock(func() time.Time { return now })
	status := func() string {
		st, _ := svc.StageStatus("ocirepositories/flux-system/x-2.0.0-dev1", "primary")
		return st.Message
	}
	held := func(step string) {
		t.Helper()
		p, _ := primary.store.OCIRepo(ctx, "flux-system", "x-2.0.0-dev1")
		if !p.Suspended || p.GateHold == nil || p.GateHold.State != store.GateStateHeld {
			t.Fatalf("%s: primary released before the backup proved the build: suspended=%v hold=%+v (status %q)", step, p.Suspended, p.GateHold, status())
		}
	}

	svc.Reconcile(ctx)
	held("enrol")
	if got := status(); got != "held · up to date" {
		t.Fatalf("enrol status = %q", got)
	}

	// kmbldr pushes both variants; the primary's tag moves at once, but the
	// backup still runs its old build, healthy for hours.
	now = now.Add(time.Minute)
	mu.Lock()
	regDigest = "sha256:dev1-v2"
	mu.Unlock()
	svc.InvalidateHeadCache()
	for i, step := range []time.Duration{0, time.Minute, 30 * time.Second, 45 * time.Minute} {
		now = now.Add(step)
		svc.Reconcile(ctx)
		held(fmt.Sprintf("pass %d", i+1))
		if got := status(); !strings.Contains(got, "waiting for backup") || !strings.Contains(got, "first seen") {
			t.Fatalf("pass %d status = %q, want a first-seen wait", i+1, got)
		}
	}

	// The backup pulls its new build and applies it: now it soaks.
	pulled := now
	bOCI := &sourcev1.OCIRepository{}
	_ = backup.client.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: "x-2.0.0-dev2"}, bOCI)
	bOCI.Status.Artifact = &fluxmeta.Artifact{Revision: "2.0.0-dev2@sha256:dev2-v2", LastUpdateTime: metav1.NewTime(pulled)}
	_ = backup.client.Update(ctx, bOCI)
	bKS := &kustomizev1.Kustomization{}
	_ = backup.client.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: "x-dev2-east"}, bKS)
	bKS.Status.LastAppliedRevision = "2.0.0-dev2@sha256:dev2-v2"
	_ = backup.client.Update(ctx, bKS)

	now = now.Add(time.Minute)
	svc.Reconcile(ctx)
	held("soak start")
	if got := status(); !strings.Contains(got, "soaking") {
		t.Fatalf("after the backup pulled, status = %q, want soaking", got)
	}

	now = pulled.Add(31 * time.Minute)
	svc.Reconcile(ctx)
	p, _ := primary.store.OCIRepo(ctx, "flux-system", "x-2.0.0-dev1")
	if p.Suspended || p.GateHold == nil || p.GateHold.State != store.GateStateReleasing || p.GateHold.TargetDigest != "sha256:dev1-v2" {
		t.Fatalf("after the soak, want releasing sha256:dev1-v2, got suspended=%v hold=%+v (status %q)", p.Suspended, p.GateHold, status())
	}
	if got := status(); !strings.Contains(got, "2.0.0-dev1@sha256:dev1-v2") {
		t.Fatalf("release is named %q, want the primary's own tag 2.0.0-dev1", got)
	}
}

// A build first seen long after the backup last pulled stays held: the app
// cannot tell it from a build the backup never got. That is the safe side; a
// person releases it.
func TestFreezeGateLateFirstSeenStaysHeld(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	regDigest := "sha256:dev1-v2" // already moved before the app started
	srv := undatedRegistry(t, &regDigest, &mu)
	ociURL := "oci://" + strings.TrimPrefix(srv.URL, "http://") + "/kmbldr/x"
	pulled := now.Add(-2 * time.Hour)
	mgr, _, primary := newGateFixture(t,
		[]client.Object{
			gateOCI("x-2.0.0-dev2", "oci://reg/kmbldr/x", "2.0.0-dev2", "sha256:dev2-v2", "", pulled),
			gateKS("x-dev2-east", "x-2.0.0-dev2", "2.0.0-dev2@sha256:dev2-v2", pulled),
		},
		[]client.Object{
			gateOCI("x-2.0.0-dev1", ociURL, "2.0.0-dev1", "sha256:dev1-v1", "", now.Add(-3*time.Hour)),
		},
	)
	policy := &release.Policy{Pipelines: []release.Pipeline{{
		Name: "dev",
		Stages: []release.Stage{
			{Cluster: "backup"},
			{Cluster: "primary", Mode: release.ModeFreezeGate, AutoPromote: true, Soak: dur(30 * time.Minute),
				FreezeGate: release.FreezeGate{SourceSuffix: "-dev2", TargetSuffix: "-dev1"}},
		},
	}}}
	_ = policy.Normalize()
	svc := release.NewService(policy, mgr, &release.Executor{Clusters: mgr, OCI: promote.NewOCIPromoter(promote.OCIConfig{Insecure: true})},
		state.NewMemory(), audit.New(50, nil), slog.New(slog.DiscardHandler))
	svc.SetClock(func() time.Time { return now })
	for range 3 {
		svc.Reconcile(ctx)
		now = now.Add(10 * time.Minute)
	}
	p, _ := primary.store.OCIRepo(ctx, "flux-system", "x-2.0.0-dev1")
	if !p.Suspended || p.GateHold == nil || p.GateHold.State != store.GateStateHeld {
		t.Fatalf("late first-seen build was released: %+v", p.GateHold)
	}
	st, _ := svc.StageStatus("ocirepositories/flux-system/x-2.0.0-dev1", "primary")
	if !strings.Contains(st.Message, "backup pulled its build 2h") {
		t.Fatalf("status = %q", st.Message)
	}
}

// A source that follows no tag has nothing to watch in the registry, so the
// gate leaves it alone instead of guessing a tag.
func TestFreezeGateSkipsTaglessSource(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	semver := gateOCI("x-2.0.0-dev1", "oci://reg/kmbldr/x", "", "sha256:dev1-v1", "", now)
	semver.Spec.Reference = &sourcev1.OCIRepositoryRef{SemVer: ">=2.0.0"}
	mgr, _, primary := newGateFixture(t,
		[]client.Object{gateOCI("x-2.0.0-dev2", "oci://reg/kmbldr/x", "2.0.0-dev2", "sha256:dev2-v1", "", now)},
		[]client.Object{semver},
	)
	policy := &release.Policy{Pipelines: []release.Pipeline{{
		Name: "dev",
		Stages: []release.Stage{
			{Cluster: "backup"},
			{Cluster: "primary", Mode: release.ModeFreezeGate, FreezeGate: release.FreezeGate{SourceSuffix: "-dev2", TargetSuffix: "-dev1"}},
		},
	}}}
	_ = policy.Normalize()
	svc := release.NewService(policy, mgr, &release.Executor{Clusters: mgr, OCI: promote.NewOCIPromoter(promote.OCIConfig{Insecure: true})},
		state.NewMemory(), nil, slog.New(slog.DiscardHandler))
	svc.SetClock(func() time.Time { return now })
	svc.Reconcile(ctx)
	p, _ := primary.store.OCIRepo(ctx, "flux-system", "x-2.0.0-dev1")
	if p.Suspended || p.GateHold != nil {
		t.Fatalf("tagless source was held: suspended=%v hold=%+v", p.Suspended, p.GateHold)
	}
	if st, _ := svc.StageStatus("ocirepositories/flux-system/x-2.0.0-dev1", "primary"); st.Message != "not gated: follows no tag" {
		t.Fatalf("status = %q", st.Message)
	}
}

// Pairing for kmbldr's names: the dev1 variant waits on its dev2 twin of the
// same version, and the match globs select both.
func TestFreezeGatePairsVariantSources(t *testing.T) {
	st := release.Stage{Mode: release.ModeFreezeGate, FreezeGate: release.FreezeGate{SourceSuffix: "-dev2", TargetSuffix: "-dev1"}}
	if got := st.SourceName("x-2.0.0-dev1"); got != "x-2.0.0-dev2" {
		t.Fatalf("SourceName(x-2.0.0-dev1) = %q, want x-2.0.0-dev2", got)
	}
	if got := st.SourceName("x-app-1.4.0"); got != "x-app-1.4.0" {
		t.Fatalf("a chart source keeps its name: got %q", got)
	}
	pl := release.Pipeline{Match: release.Match{Kinds: []string{"OCIRepository"}, Names: []string{"x-*-dev1", "x-*-dev2"}}}
	for name, want := range map[string]bool{
		"x-2.0.0-dev1": true, "x-2.0.0-dev2": true, "x-1.0.0-dev1": true,
		"x-app-1.4.0": false, "x-config-1.0.0": false, "y-2.0.0-dev1": false,
	} {
		if got := pl.Matches("ocirepositories", "OCIRepository", "flux-system", name); got != want {
			t.Errorf("match %s = %v, want %v", name, got, want)
		}
	}
}

func TestPolicyWarnsWhenBuildSkewReachesSoak(t *testing.T) {
	p := &release.Policy{Pipelines: []release.Pipeline{{
		Name: "dev",
		Stages: []release.Stage{
			{Cluster: "dev2"},
			{Cluster: "dev1", Mode: release.ModeFreezeGate, Soak: dur(10 * time.Minute)}, // default buildSkew 15m
		},
	}}}
	if err := p.Normalize(); err != nil {
		t.Fatal(err)
	}
	if w := p.Warnings(); len(w) != 1 || !strings.Contains(w[0], "buildSkew") {
		t.Fatalf("Warnings() = %q", w)
	}
	p.Pipelines[0].Stages[1].Soak = dur(30 * time.Minute)
	if w := p.Warnings(); len(w) != 0 {
		t.Fatalf("Warnings() with soak 30m = %q", w)
	}
}

// A5: with verify.rollback on, a build that fails verification behind a
// freeze-gate is rolled back. Its tag names the failed build now, so the
// build before is pinned by digest, fetched once and held again; the next
// release replaces the pin with its own, which its re-hold removes, so the
// source follows the tag again.
func TestFreezeGateRollbackPinsPreviousBuild(t *testing.T) {
	t.Run("available", func(t *testing.T) { testRollbackPin(t, true) })
	t.Run("garbage collected", func(t *testing.T) { testRollbackPin(t, false) })
}
func testRollbackPin(t *testing.T, retained bool) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

	var regMu sync.Mutex
	regDigest, regRev, regCreated := "sha256:primary-v1", "commit-1", now.Add(-time.Hour)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		regMu.Lock()
		d, rev, cr := regDigest, regRev, regCreated
		regMu.Unlock()
		w.Header().Set("Docker-Content-Digest", d)
		w.Header().Set("Last-Modified", cr.UTC().Format(http.TimeFormat))
		if r.Method == http.MethodHead {
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"schemaVersion": 2, "annotations": map[string]string{"org.opencontainers.image.revision": rev}})
	}))
	defer srv.Close()
	push := func(digest, rev string) {
		regMu.Lock()
		regDigest, regRev, regCreated = digest, rev, now
		regMu.Unlock()
	}
	ociURL := "oci://" + strings.TrimPrefix(srv.URL, "http://") + "/org/app-primary"

	mgr, backup, primary := newGateFixture(t,
		[]client.Object{
			gateOCI("app-backup", "oci://reg/org/app-backup", "1.0.0", "sha256:backup-v1", "commit-1", now.Add(-time.Hour)),
			gateKS("app-backup", "app-backup", "1.0.0@sha256:backup-v1", now.Add(-time.Hour)),
		},
		[]client.Object{
			gateOCI("app-primary", ociURL, "1.0.0", "sha256:primary-v1", "commit-1", now.Add(-time.Hour)),
			gateKS("app-primary", "app-primary", "1.0.0@sha256:primary-v1", now.Add(-time.Hour)),
		},
	)
	policy := &release.Policy{Pipelines: []release.Pipeline{{
		Name:  "per-cluster",
		Match: release.Match{Kinds: []string{"OCIRepository"}},
		Stages: []release.Stage{
			{Cluster: "backup", Verify: release.Verify{Disabled: true}},
			{
				Cluster: "primary", AutoPromote: true, Soak: dur(10 * time.Minute), Mode: release.ModeFreezeGate,
				FreezeGate: release.FreezeGate{SourceSuffix: "-backup", TargetSuffix: "-primary", BuildSkew: dur(5 * time.Minute), FetchTimeout: dur(2 * time.Minute)},
				Verify:     release.Verify{Rollback: new(true), HealthyFor: dur(2 * time.Minute), FailureGrace: dur(time.Minute), Timeout: dur(10 * time.Minute)},
			},
		},
	}}}
	if err := policy.Normalize(); err != nil {
		t.Fatal(err)
	}
	svc := release.NewService(policy, mgr, &release.Executor{Clusters: mgr, OCI: promote.NewOCIPromoter(promote.OCIConfig{Insecure: true})}, state.NewMemory(), audit.New(50, nil), slog.New(slog.DiscardHandler))
	svc.SetClock(func() time.Time { return now })

	// The backup builds and pulls a commit; the primary's controller fetches
	// what the gate lets through; the Kustomizations apply it.
	setArtifact := func(c client.Client, name, rev, commit string) {
		t.Helper()
		o := &sourcev1.OCIRepository{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: name}, o); err != nil {
			t.Fatal(err)
		}
		o.Status.Artifact = &fluxmeta.Artifact{Revision: rev, LastUpdateTime: metav1.NewTime(now), Metadata: map[string]string{"org.opencontainers.image.revision": commit}}
		if err := c.Update(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	apply := func(c client.Client, name, rev string, ready metav1.ConditionStatus, msg string) {
		t.Helper()
		ks := &kustomizev1.Kustomization{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: name}, ks); err != nil {
			t.Fatal(err)
		}
		ks.Status.LastAppliedRevision = rev
		ks.Status.Conditions = []metav1.Condition{{Type: fluxmeta.ReadyCondition, Status: ready, Reason: "Reconciled", Message: msg, LastTransitionTime: metav1.NewTime(now)}}
		if err := c.Update(ctx, ks); err != nil {
			t.Fatal(err)
		}
	}
	primaryOCI := func() *sourcev1.OCIRepository {
		t.Helper()
		o := &sourcev1.OCIRepository{}
		if err := primary.client.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: "app-primary"}, o); err != nil {
			t.Fatal(err)
		}
		return o
	}
	hold := func() *store.GateHoldState {
		t.Helper()
		info, err := primary.store.OCIRepo(ctx, "flux-system", "app-primary")
		if err != nil {
			t.Fatal(err)
		}
		return info.GateHold
	}
	passAndRelease := func(digest, rev, commit string) {
		t.Helper()
		push(digest, commit)
		setArtifact(backup.client, "app-backup", "1.0.0@sha256:backup-"+rev, commit)
		apply(backup.client, "app-backup", "1.0.0@sha256:backup-"+rev, metav1.ConditionTrue, "")
		now = now.Add(11 * time.Minute)
		svc.Reconcile(ctx)
		if h := hold(); h == nil || h.State != store.GateStateReleasing || h.TargetDigest != digest {
			t.Fatalf("gate did not release %s: %+v", digest, h)
		}
	}

	svc.Reconcile(ctx) // holds the primary

	// v2 passes the backup and is released, fetched and re-held; the
	// primary's Kustomization then fails on it.
	passAndRelease("sha256:primary-v2", "v2", "commit-2")
	if o := primaryOCI(); o.Spec.Reference.Digest != "sha256:primary-v2" {
		t.Fatalf("a release pinned %q, want the proven sha256:primary-v2", o.Spec.Reference.Digest)
	}
	setArtifact(primary.client, "app-primary", "1.0.0@sha256:primary-v2", "commit-2")
	svc.Reconcile(ctx)
	if h := hold(); h == nil || h.State != store.GateStateHeld {
		t.Fatalf("not re-held after fetching v2: %+v", h)
	}
	if o := primaryOCI(); o.Spec.Reference.Digest != "" {
		t.Fatalf("re-held with the release pin %q", o.Spec.Reference.Digest)
	}
	apply(primary.client, "app-primary", "1.0.0@sha256:primary-v2", metav1.ConditionFalse, "health check failed: deployment/app not ready")
	svc.Reconcile(ctx)
	now = now.Add(2 * time.Minute) // past the failure grace
	svc.Reconcile(ctx)

	// Rolled back: v1 is pinned by digest under the same tag and the gate
	// is open to fetch it.
	o := primaryOCI()
	if o.Spec.Reference.Digest != "sha256:primary-v1" || o.Spec.Reference.Tag != "1.0.0" || o.Spec.Suspend {
		t.Fatalf("rollback: ref = %+v, suspended = %v; want v1 pinned under tag 1.0.0, gate open", o.Spec.Reference, o.Spec.Suspend)
	}
	if h := hold(); h == nil || h.State != store.GateStateReleasing || h.TargetDigest != "sha256:primary-v1" || h.PreviousDigest != "sha256:primary-v2" {
		t.Fatalf("rollback hold = %+v", h)
	}
	ros, _ := svc.Rollouts.List(ctx)
	var phases []string
	for _, r := range ros {
		phases = append(phases, r.Phase+" "+r.Digest)
	}
	if !slices.Contains(phases, release.PhaseFailed+" sha256:primary-v2") {
		t.Fatalf("rollouts = %q, want failed v2 until rollback verified", phases)
	}

	// While the new pin is outstanding, Flux may still report v2 as a
	// bare digest. It has not been superseded by a newer release.
	setArtifact(primary.client, "app-primary", "sha256:primary-v2", "commit-2")
	now = now.Add(15 * time.Second)
	svc.Reconcile(ctx)
	ros, _ = svc.Rollouts.List(ctx)
	if len(ros) != 2 || !ros[0].Active() {
		t.Fatalf("rollback stopped while waiting for v1: %+v", ros)
	}
	if !retained {
		now = now.Add(3 * time.Minute)
		svc.Reconcile(ctx)
		ros, _ = svc.Rollouts.List(ctx)
		if !primaryOCI().Spec.Suspend || ros[0].Phase != release.PhaseFailed || !strings.Contains(ros[0].Message, "registry retention") || ros[1].Phase != release.PhaseFailed {
			t.Fatalf("rollback failure not reported: %+v", ros)
		}
		ds, _ := svc.History.List(ctx)
		for _, d := range ds {
			if !d.RestoredAt.IsZero() || d.Result != release.ResultFailed {
				t.Errorf("false recovery: %+v", d)
			}
		}
		if _, ok := svc.Rollouts.BlockedVersion(ctx, ros[0].Object(), ros[0].Version, ros[0].Digest); ok {
			t.Fatal("unavailable previous artifact blocked as a bad build")
		}
		return
	}

	// source-controller fetches v1: the gate holds again, the pin stays,
	// and the status says so. The failed v2 stays blocked.
	setArtifact(primary.client, "app-primary", "1.0.0@sha256:primary-v1", "commit-1")
	apply(primary.client, "app-primary", "1.0.0@sha256:primary-v1", metav1.ConditionTrue, "")
	svc.Reconcile(ctx)
	if h := hold(); h == nil || h.State != store.GateStateHeld || !primaryOCI().Spec.Suspend {
		t.Fatalf("not re-held after fetching v1: %+v", h)
	}
	now = now.Add(3 * time.Minute)
	svc.Reconcile(ctx)
	st, _ := svc.StageStatus("ocirepositories/flux-system/app-primary", "primary")
	if !strings.Contains(st.Message, "pinned to sha256:primary-v1") {
		t.Fatalf("status %q does not mention the pin", st.Message)
	}
	if o := primaryOCI(); o.Spec.Reference.Digest != "sha256:primary-v1" {
		t.Fatalf("pin removed before the next release: %+v", o.Spec.Reference)
	}

	// The next build passes the backup: its release pins it in place of
	// the rollback's pin, and its re-hold follows the tag again.
	passAndRelease("sha256:primary-v3", "v3", "commit-3")
	if o := primaryOCI(); o.Spec.Reference.Digest != "sha256:primary-v3" || o.Spec.Reference.Tag != "1.0.0" {
		t.Fatalf("release did not replace the rollback pin: %+v", o.Spec.Reference)
	}
	setArtifact(primary.client, "app-primary", "1.0.0@sha256:primary-v3", "commit-3")
	svc.Reconcile(ctx)
	if o := primaryOCI(); o.Spec.Reference.Digest != "" || o.Spec.Reference.Tag != "1.0.0" || !o.Spec.Suspend {
		t.Fatalf("re-held after v3: ref %+v suspended %v; want the tag followed again, held", o.Spec.Reference, o.Spec.Suspend)
	}
}

// A freeze-gate rollback needs the registry to keep the build that lost its
// tag, so it is opt-in; other modes roll back by default.
func TestFreezeGateRollbackIsOptIn(t *testing.T) {
	p := &release.Policy{Pipelines: []release.Pipeline{{
		Name: "p",
		Stages: []release.Stage{
			{Cluster: "backup"},
			{Cluster: "primary", Mode: release.ModeFreezeGate, FreezeGate: release.FreezeGate{SourceSuffix: "-dev2", TargetSuffix: "-dev1"}},
		},
	}}}
	if err := p.Normalize(); err != nil {
		t.Fatal(err)
	}
	if !p.Pipelines[0].Stages[0].Verify.RollbackEnabled() {
		t.Error("a cluster-patch stage should roll back by default")
	}
	if p.Pipelines[0].Stages[1].Verify.RollbackEnabled() {
		t.Error("a freeze-gate stage should not roll back unless verify.rollback is true")
	}
}

// All four clusters use the same object name. An implicit nearest-neighbour
// lookup would use dev1 for dev3, then dev3 for dev4.
func TestIndependentProtection(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	policy, err := release.LoadPolicy("../../docs/gitlab-protection.yaml")
	if err != nil {
		t.Fatal(err)
	}
	pl := &policy.Pipelines[0]
	pl.Match.Names = []string{"payments"}
	for i := range pl.Stages {
		pl.Stages[i].FreezeGate = release.FreezeGate{}
	}
	const ns = "flux-system"
	const name = "payments"
	const key = "ocirepositories/flux-system/payments"
	var mu sync.Mutex
	build := "old"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		tag := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		w.Header().Set("Docker-Content-Digest", "sha256:"+tag+"-"+build)
		if r.Method != http.MethodHead {
			rev := build
			if build == "unknown" {
				rev = ""
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"schemaVersion": 2, "annotations": map[string]string{"org.opencontainers.image.revision": rev}})
		}
	}))
	defer srv.Close()
	url := "oci://" + strings.TrimPrefix(srv.URL, "http://") + "/org/payments"
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	broker := store.NewBroker(time.Millisecond)
	mgr := cluster.NewManager(broker, log)
	fixtures := map[string]gateClusterFixture{}
	for i, st := range pl.Stages {
		tag := st.Cluster
		old := now.Add(-time.Hour)
		oci := gateOCI(name, url, tag, "sha256:"+tag+"-old", "old", old)
		ks := gateKS(name, name, oci.Status.Artifact.Revision, old)
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(oci, ks).Build()
		src := store.New(c, broker, "ocirepositories", "kustomizations", "helmreleases")
		mgr.Add(cluster.ClusterConfig{Name: tag, Tier: "dev", Order: i + 1}, src, nil)
		fixtures[tag] = gateClusterFixture{c, src}
	}
	svc := release.NewService(policy, mgr, &release.Executor{Clusters: mgr, OCI: promote.NewOCIPromoter(promote.OCIConfig{Insecure: true})}, state.NewMemory(), audit.New(50, nil), log)
	svc.SetClock(func() time.Time { return now })
	check := func(target string, held bool) {
		t.Helper()
		repo, err := fixtures[target].store.OCIRepo(ctx, ns, name)
		if err != nil {
			t.Fatal(err)
		}
		h := repo.GateHold
		if repo.Suspended != held || h == nil || h.SourceCluster != "dev2" || (held && h.State != store.GateStateHeld) || (!held && (h.State != store.GateStateReleasing || h.TargetDigest != "sha256:"+target+"-new")) {
			st, _ := svc.StageStatus(key, target)
			t.Fatalf("%s want held=%t, suspended=%t hold=%+v status=%s", target, held, repo.Suspended, h, st.Message)
		}
	}
	publish := func(rev string) {
		mu.Lock()
		build = rev
		mu.Unlock()
		now = now.Add(time.Minute)
		svc.Reconcile(ctx)
		for _, target := range []string{"dev1", "dev3", "dev4"} {
			check(target, true)
		}
	}
	publish("old")
	if repo, err := fixtures["dev2"].store.OCIRepo(ctx, ns, name); err != nil || repo.Suspended || repo.GateHold != nil {
		t.Fatalf("proving cluster gated: %+v %v", repo, err)
	}
	publish("unknown")
	if st, _ := svc.StageStatus(key, "dev1"); !strings.Contains(st.Message, "image.revision") {
		t.Fatal(st.Message)
	}
	publish("new")
	if _, err = svc.Plan(ctx, "ocirepositories", ns, name, "dev1", "dev3"); err == nil {
		t.Fatal("accepted sibling as proof")
	}
	if _, err = svc.Plan(ctx, "ocirepositories", ns, name, "dev1", "dev2"); err == nil {
		t.Fatal("allowed initiating deployment to proving environment")
	}
	if p, err := svc.Plan(ctx, "ocirepositories", ns, name, "", "dev4"); err != nil || p.FromCluster != "dev2" {
		t.Fatalf("plan %+v %v", p, err)
	}
	c := fixtures["dev2"].client
	obj := client.ObjectKey{Namespace: ns, Name: name}
	source := &sourcev1.OCIRepository{}
	if err := c.Get(ctx, obj, source); err != nil {
		t.Fatal(err)
	}
	source.Status = gateOCI(name, url, "dev2", "sha256:dev2-new", "new", now).Status
	if err := c.Update(ctx, source); err != nil {
		t.Fatal(err)
	}
	health := func(ready metav1.ConditionStatus) {
		ks := &kustomizev1.Kustomization{}
		if err := c.Get(ctx, obj, ks); err != nil {
			t.Fatal(err)
		}
		ks.Status.LastAppliedRevision = source.Status.Artifact.Revision
		ks.Status.Conditions[0].Status = ready
		ks.Status.Conditions[0].LastTransitionTime = metav1.NewTime(now)
		if err := c.Update(ctx, ks); err != nil {
			t.Fatal(err)
		}
		svc.Reconcile(ctx)
	}
	health(metav1.ConditionFalse)
	now = now.Add(time.Hour)
	health(metav1.ConditionTrue)
	for _, target := range []string{"dev1", "dev3", "dev4"} {
		check(target, true)
	}
	now = now.Add(time.Minute)
	svc.Reconcile(ctx)
	check("dev1", false)
	check("dev3", true)
	check("dev4", true)
	reqs, err := svc.Requests.List(ctx)
	if err != nil || len(reqs) != 1 || reqs[0].From != "dev2" || reqs[0].To != "dev4" || reqs[0].TargetDigest != "sha256:dev4-new" {
		t.Fatalf("requests %+v %v", reqs, err)
	}
	now = now.Add(28 * time.Minute)
	svc.Reconcile(ctx)
	check("dev3", true)
	now = now.Add(time.Minute)
	svc.Reconcile(ctx)
	check("dev3", false)
	check("dev4", true)
	health(metav1.ConditionFalse)
	admin := authz.Identity{User: "reviewer", Groups: []string{"k8s-admins"}}
	if _, _, err := svc.Approve(ctx, reqs[0].ID, admin, "checked"); err != nil {
		t.Fatal(err)
	}
	check("dev4", true)
	if _, _, err := svc.BreakGlass(ctx, reqs[0].ID, admin, "test"); err == nil {
		t.Fatal("bypassed proving cluster")
	}
	health(metav1.ConditionTrue)
	check("dev4", true)
	now = now.Add(2 * time.Minute)
	svc.Reconcile(ctx)
	check("dev4", false)
}

func TestProtectionPolicyValidation(t *testing.T) {
	for name, mutate := range map[string]func(*release.Pipeline){
		"missing root":  func(p *release.Pipeline) { p.ProvingCluster = "absent" },
		"sibling":       func(p *release.Pipeline) { p.ProvingCluster = "dev3" },
		"gated root":    func(p *release.Pipeline) { p.Stages[0].Mode = release.ModeFreezeGate },
		"direct target": func(p *release.Pipeline) { p.Stages[1].Mode = release.ModeClusterPatch },
		"manual":        func(p *release.Pipeline) { p.Stages[1].AutoPromote = false },
		"negative soak": func(p *release.Pipeline) { p.Stages[1].Soak = dur(-time.Second) },
		"wrong kind":    func(p *release.Pipeline) { p.Match.Kinds = []string{"HelmRelease"} },
	} {
		t.Run(name, func(t *testing.T) {
			p, err := release.LoadPolicy("../../docs/gitlab-protection.yaml")
			if err != nil {
				t.Fatal(err)
			}
			mutate(&p.Pipelines[0])
			if p.Normalize() == nil {
				t.Fatal("invalid protection policy accepted")
			}
		})
	}
}
