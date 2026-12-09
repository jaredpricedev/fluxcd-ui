package release_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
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

// Backup-driven fallback (no OCI registry creds), fetch timeout re-hold, and
// break-glass planning when backup is offline.
func TestFreezeGateBackupFallbackAndFetchTimeout(t *testing.T) {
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
		Name: "fallback",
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
	// Note: OCI client is nil -> backup-driven fallback mode!
	svc := release.NewService(policy, mgr, &release.Executor{Clusters: mgr}, state.NewMemory(), nil, slog.New(slog.DiscardHandler))
	svc.SetClock(func() time.Time { return now })

	// First reconcile seeds baseline and holds primary (no spurious release).
	svc.Reconcile(ctx)
	pInfo, _ := primary.store.OCIRepo(ctx, "flux-system", "app")
	if !pInfo.Suspended || pInfo.GateHold.State != store.GateStateHeld {
		t.Fatalf("expected held on initial baseline, got %+v", pInfo)
	}
	if st, _ := svc.StageStatus("ocirepositories/flux-system/app", "primary"); !strings.Contains(st.Message, "registry not checked") {
		t.Fatalf("expected fallback hint in stage note, got %q", st.Message)
	}

	// Backup receives a new digest and soaks 10m -> fallback releases primary!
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
	if pInfo.Suspended || pInfo.GateHold.State != store.GateStateReleasing {
		t.Fatalf("backup-driven fallback did not release primary: suspended=%v hold=%+v", pInfo.Suspended, pInfo.GateHold)
	}
	if st, _ := svc.StageStatus("ocirepositories/flux-system/app", "primary"); !strings.Contains(st.Message, "proven by") {
		t.Fatalf("expected fallback release note naming backup proof, got %q", st.Message)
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
	// unreachable status in fallback mode, and must restart soak after recovery.
	backup.store.SetWatchError(errors.New("Get \"https://10.0.0.2:6443/version\": dial tcp 10.0.0.2:6443: connect: connection refused"))
	svc.Reconcile(ctx)
	if st, _ := svc.StageStatus("ocirepositories/flux-system/app", "primary"); !strings.Contains(st.Message, "upstream cluster backup unreachable") {
		t.Fatalf("fallback stage note during outage = %q, want upstream unreachable", st.Message)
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
	if err != nil || !strings.Contains(detail, "manual break-glass release — upstream backup unavailable") {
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
