package release_test

import (
	"context"
	"encoding/json"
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

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// kmbldrGate is a freeze-gate pair in kmbldr's naming: each environment has
// its own variant source on its own tag (<ver>-dev2, <ver>-dev1), and the
// registry serves the primary's tag with a commit annotation.
type kmbldrGate struct {
	svc             *release.Service
	backup, primary gateClusterFixture
	now             *time.Time
	mu              sync.Mutex
	regDigest       string
	regCommit       string
	// envRevisions stamps each build's revision with its environment's
	// version as well as the commit ("2.0.0-dev1@sha1:<commit>").
	envRevisions bool
}

func newKmbldrGate(t *testing.T, approval bool) *kmbldrGate {
	t.Helper()
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	k := &kmbldrGate{now: &now, regDigest: "sha256:dev1-c1", regCommit: "c1"}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		k.mu.Lock()
		d, rev := k.regDigest, k.regCommit
		k.mu.Unlock()
		w.Header().Set("Docker-Content-Digest", d)
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"schemaVersion": 2, "annotations": map[string]string{"org.opencontainers.image.revision": rev}})
	}))
	t.Cleanup(srv.Close)
	url := "oci://" + strings.TrimPrefix(srv.URL, "http://") + "/apps/payments"

	mgr, backup, primary := newGateFixture(t,
		[]client.Object{
			gateOCI("payments-2.0.0-dev2", url, "2.0.0-dev2", "sha256:dev2-c1", "c1", now.Add(-3*time.Hour)),
			gateKS("payments-dev2-east", "payments-2.0.0-dev2", "2.0.0-dev2@sha256:dev2-c1", now.Add(-3*time.Hour)),
		},
		[]client.Object{
			gateOCI("payments-2.0.0-dev1", url, "2.0.0-dev1", "sha256:dev1-c1", "c1", now.Add(-3*time.Hour)),
			gateKS("payments-dev1-east", "payments-2.0.0-dev1", "2.0.0-dev1@sha256:dev1-c1", now.Add(-3*time.Hour)),
		},
	)
	k.backup, k.primary = backup, primary
	stage := release.Stage{
		Cluster: "primary", Soak: dur(30 * time.Minute), Mode: release.ModeFreezeGate,
		FreezeGate: release.FreezeGate{SourceSuffix: "-dev2", TargetSuffix: "-dev1"},
	}
	if approval {
		stage.Approval = release.Approval{Required: true, MinApprovals: 1}
	}
	policy := &release.Policy{Pipelines: []release.Pipeline{{
		Name:   "payments",
		Match:  release.Match{Kinds: []string{"OCIRepository"}, Names: []string{"payments-[0-9]*-dev[12]"}},
		Stages: []release.Stage{{Cluster: "backup", Verify: release.Verify{Disabled: true}}, stage},
	}}}
	if err := policy.Normalize(); err != nil {
		t.Fatal(err)
	}
	k.svc = release.NewService(policy, mgr, &release.Executor{Clusters: mgr, OCI: promote.NewOCIPromoter(promote.OCIConfig{Insecure: true})},
		state.NewMemory(), audit.New(50, nil), slog.New(slog.DiscardHandler))
	k.svc.SetClock(func() time.Time { return *k.now })
	k.svc.Reconcile(t.Context()) // holds dev1's source
	return k
}

// push is kmbldr building commit for both environments: the registry has
// the primary's new build at once; the backup has pulled it when pull is set.
func (k *kmbldrGate) push(ctx context.Context, t *testing.T, commit string, pull bool) {
	t.Helper()
	regRev, backupRev := commit, commit
	if k.envRevisions {
		regRev, backupRev = "2.0.0-dev1@sha1:"+commit, "2.0.0-dev2@sha1:"+commit
	}
	k.mu.Lock()
	k.regDigest, k.regCommit = "sha256:dev1-"+commit, regRev
	k.mu.Unlock()
	k.svc.InvalidateHeadCache()
	if !pull {
		return
	}
	oci := &sourcev1.OCIRepository{}
	_ = k.backup.client.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: "payments-2.0.0-dev2"}, oci)
	oci.Status.Artifact = &fluxmeta.Artifact{
		Revision: "2.0.0-dev2@sha256:dev2-" + commit, LastUpdateTime: metav1.NewTime(*k.now),
		Metadata: map[string]string{"org.opencontainers.image.revision": backupRev},
	}
	if err := k.backup.client.Update(ctx, oci); err != nil {
		t.Fatal(err)
	}
	ks := &kustomizev1.Kustomization{}
	_ = k.backup.client.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: "payments-dev2-east"}, ks)
	ks.Status.LastAppliedRevision = "2.0.0-dev2@sha256:dev2-" + commit
	if err := k.backup.client.Update(ctx, ks); err != nil {
		t.Fatal(err)
	}
}

func (k *kmbldrGate) gate(ctx context.Context, t *testing.T) (*promote.Plan, release.Gate) {
	t.Helper()
	plan, err := k.svc.Plan(ctx, "ocirepositories", "flux-system", "payments-2.0.0-dev1", "", "primary")
	if err != nil {
		t.Fatal(err)
	}
	return plan, k.svc.Gate(ctx, plan)
}

// The release dialog judges a freeze-gate release as the controller does
// before releasing on its own: the backup's health on its own tag (the
// dialog used to look for the primary's tag in the backup, so it always
// saw 0s of soak), the proof of the waiting build, and the soak.
func TestFreezeGateDialogJudgesLikeTheController(t *testing.T) {
	ctx := t.Context()
	k := newKmbldrGate(t, false)
	blocker := func(plan *promote.Plan, g release.Gate) string {
		return g.Blocker(plan.FromVersion, plan.FromLabel, plan.FromCluster)
	}

	// Nothing waiting: the primary runs what its tag holds.
	_, g := k.gate(ctx, t)
	if !g.FreezeGate || !g.UpToDate || g.Unproven != "" {
		t.Fatalf("up to date: FreezeGate=%v UpToDate=%v Unproven=%q", g.FreezeGate, g.UpToDate, g.Unproven)
	}

	// The fix is built, but only dev1's tag has it yet: unproven, although the
	// backup has run its older build healthy for hours.
	*k.now = k.now.Add(time.Minute)
	k.push(ctx, t, "c2", false)
	plan, g := k.gate(ctx, t)
	if plan.PendingDigest != "sha256:dev1-c2" || plan.FromVersion != "2.0.0-dev1" {
		t.Fatalf("plan: pending %q version %q", plan.PendingDigest, plan.FromVersion)
	}
	if g.HealthyFor < 3*time.Hour || !g.SoakMet() {
		t.Fatalf("backup health is judged on its own tag: healthy for %s, soak met %v (source %s)", g.HealthyFor, g.SoakMet(), g.Source.Version)
	}
	if g.Ready() || !strings.Contains(g.Unproven, "primary commit c2 differs from backup commit c1") || blocker(plan, g) != g.Unproven {
		t.Fatalf("unproven build: ready=%v unproven=%q blocker=%q", g.Ready(), g.Unproven, blocker(plan, g))
	}

	// The backup pulls the fix: proven by its commit, then soaking.
	*k.now = k.now.Add(time.Minute)
	k.push(ctx, t, "c2", true)
	plan, g = k.gate(ctx, t)
	if g.Unproven != "" || !strings.Contains(g.Proof, "same commit c2") {
		t.Fatalf("proof: unproven=%q proof=%q", g.Unproven, g.Proof)
	}
	if g.Ready() || g.SoakMet() || !strings.Contains(blocker(plan, g), "payments-2.0.0-dev2 (2.0.0-dev2@sha256:dev2-c2) has been healthy in backup for 0s of the required 30m") {
		t.Fatalf("soaking: ready=%v healthy=%s blocker=%q", g.Ready(), g.HealthyFor, blocker(plan, g))
	}
	*k.now = k.now.Add(10 * time.Minute)
	if _, g = k.gate(ctx, t); g.HealthyFor != 10*time.Minute {
		t.Fatalf("soak counts from the backup's pull: healthy for %s, want 10m", g.HealthyFor)
	}

	// Soaked: ready, as the controller sees it.
	*k.now = k.now.Add(25 * time.Minute)
	plan, g = k.gate(ctx, t)
	if !g.Ready() || blocker(plan, g) != "" {
		t.Fatalf("soaked: ready=%v blocker=%q", g.Ready(), blocker(plan, g))
	}
	k.svc.Reconcile(ctx)
	if st, _ := k.svc.StageStatus("ocirepositories/flux-system/payments-2.0.0-dev1", "primary"); !strings.HasPrefix(st.Message, "ready to release") {
		t.Fatalf("the controller disagrees: %q", st.Message)
	}

	// An unreachable backup proves nothing.
	k.backup.store.SetWatchError(context.DeadlineExceeded)
	plan, g = k.gate(ctx, t)
	if g.Ready() || g.SourceErr == nil || !strings.Contains(blocker(plan, g), "cannot judge payments-2.0.0-dev2 in backup") {
		t.Fatalf("unreachable backup: ready=%v blocker=%q", g.Ready(), blocker(plan, g))
	}
}

// A build system that stamps the environment's version into
// org.opencontainers.image.revision gives the two builds of one commit
// different revisions; the gate correlates the commit alone.
func TestFreezeGateCorrelatesCommitNotVersion(t *testing.T) {
	ctx := t.Context()
	k := newKmbldrGate(t, false)
	k.envRevisions = true

	*k.now = k.now.Add(time.Minute)
	k.push(ctx, t, "c2", true)
	if _, g := k.gate(ctx, t); g.Unproven != "" || !strings.Contains(g.Proof, "same commit") {
		t.Fatalf("one commit, two versions: unproven=%q proof=%q", g.Unproven, g.Proof)
	}

	// A different commit still waits for the backup.
	*k.now = k.now.Add(time.Minute)
	k.push(ctx, t, "c3", false)
	if _, g := k.gate(ctx, t); !strings.Contains(g.Unproven, "waiting for backup: primary commit 2.0.0-dev1@c3 differs from backup commit 2.0.0-dev2@c2") {
		t.Fatalf("different commits: unproven=%q proof=%q", g.Unproven, g.Proof)
	}
}

// Asking the dialog writes nothing: what the controller records (when it
// first saw a build) stays the controller's.
func TestFreezeGateDialogRecordsNothing(t *testing.T) {
	ctx := t.Context()
	k := newKmbldrGate(t, false)
	snapshot := func() string {
		recs, err := k.svc.State.List(ctx, "release")
		if err != nil || len(recs) == 0 {
			t.Fatalf("no release state to compare: %v", err)
		}
		b, _ := json.Marshal(recs)
		return string(b)
	}
	k.push(ctx, t, "c2", false)
	k.svc.Reconcile(ctx) // the controller records when it first saw c2
	before := snapshot()
	*k.now = k.now.Add(time.Minute)
	k.push(ctx, t, "c3", false)
	for range 3 {
		k.gate(ctx, t)
	}
	after := snapshot()
	if before != after {
		t.Fatalf("the dialog changed the freeze-gate state:\nbefore %s\nafter  %s", before, after)
	}
}

// An approved release still waits until the backup proves the build and
// has soaked it, then is made.
func TestFreezeGateApprovedReleaseWaitsForProof(t *testing.T) {
	ctx := t.Context()
	k := newKmbldrGate(t, true)
	*k.now = k.now.Add(time.Minute)
	k.push(ctx, t, "c2", false)
	plan, g := k.gate(ctx, t)
	req, _, err := k.svc.Request(ctx, plan, release.ModeFreezeGate, g, authz.Identity{User: "dev"}, "")
	if err != nil {
		t.Fatal(err)
	}
	req, msg, err := k.svc.Approve(ctx, req.ID, authz.Identity{User: "lead"}, "hotfix")
	if err != nil || req.Status != release.RequestApproved || !strings.Contains(msg, "differs from backup commit") {
		t.Fatalf("approved before proof: status %s msg %q err %v", req.Status, msg, err)
	}
	if info, _ := k.primary.store.OCIRepo(ctx, "flux-system", "payments-2.0.0-dev1"); !info.Suspended || info.GateHold.State != store.GateStateHeld {
		t.Fatalf("released before proof: %+v", info.GateHold)
	}

	k.push(ctx, t, "c2", true)
	*k.now = k.now.Add(31 * time.Minute)
	k.svc.Tick(ctx)
	got, _ := k.svc.Requests.Get(ctx, req.ID)
	info, _ := k.primary.store.OCIRepo(ctx, "flux-system", "payments-2.0.0-dev1")
	if got.Status != release.RequestExecuted || info.GateHold == nil || info.GateHold.State != store.GateStateReleasing {
		t.Fatalf("proven and soaked, approved release not made: status %s result %q hold %+v", got.Status, got.Result, info.GateHold)
	}
}

// A request made while nothing waits for the primary (its tag holds the
// build it runs) releases nothing once approved, nor with break-glass: it
// would only fetch the same build again and verify a build that never
// changed.
func TestFreezeGateApprovedRequestWithNothingToRelease(t *testing.T) {
	ctx := t.Context()
	k := newKmbldrGate(t, true)
	plan, g := k.gate(ctx, t)
	if !g.NothingToRelease() || !g.Ready() {
		t.Fatalf("up to date and soaked: nothing to release %v, ready %v", g.NothingToRelease(), g.Ready())
	}
	req, _, err := k.svc.Request(ctx, plan, release.ModeFreezeGate, g, authz.Identity{User: "dev"}, "")
	if err != nil {
		t.Fatal(err)
	}
	const why = "nothing to release: primary already runs the build its tag holds"
	if wait, blocked := k.svc.ApprovalOutlook(ctx, req); wait != "" || blocked != why {
		t.Fatalf("outlook: wait %q blocked %q", wait, blocked)
	}
	got, msg, err := k.svc.Approve(ctx, req.ID, authz.Identity{User: "lead"}, "ok")
	if err != nil || got.Status != release.RequestExecuted || got.Result != why || !strings.Contains(msg, why) {
		t.Fatalf("approved: status %s result %q msg %q err %v", got.Status, got.Result, msg, err)
	}
	if info, _ := k.primary.store.OCIRepo(ctx, "flux-system", "payments-2.0.0-dev1"); !info.Suspended || info.GateHold == nil || info.GateHold.State != store.GateStateHeld {
		t.Fatalf("released with nothing to release: %+v", info.GateHold)
	}
	if rs, _ := k.svc.Rollouts.List(ctx); len(rs) != 0 {
		t.Fatalf("a verification of nothing started: %+v", rs)
	}
}

// A registry manifest disappears before the source fetch. No artifact changes.
func TestFreezeGateReleaseVerifiesThePrimarysBuild(t *testing.T) {
	ctx := t.Context()
	k := newKmbldrGate(t, false)
	k.push(ctx, t, "c2", true)
	*k.now = k.now.Add(31 * time.Minute)
	plan, _ := k.gate(ctx, t)
	if _, err := k.svc.Exec.Execute(ctx, plan, release.ModeFreezeGate, "ada", false); err != nil {
		t.Fatal(err)
	}
	d := k.svc.Promoted(ctx, plan, release.ModeFreezeGate, release.TriggerManual, "ada")
	rs, _ := k.svc.Rollouts.List(ctx)
	if d.Version != "2.0.0-dev1" || d.Digest != "sha256:dev1-c2" || len(rs) != 1 || rs[0].Version != "2.0.0-dev1" || rs[0].Digest != d.Digest {
		t.Fatalf("deployment %s %q, rollouts %+v: want the primary's 2.0.0-dev1", d.Version, d.Digest, rs)
	}

	*k.now = k.now.Add(3 * time.Minute) // past the fetch timeout
	k.svc.Reconcile(ctx)
	rs, _ = k.svc.Rollouts.List(ctx)
	if len(rs) != 1 || rs[0].Phase != release.PhaseSuperseded || !strings.Contains(rs[0].Message, "fetch timed out: primary pulled no new build") {
		t.Fatalf("rollout after the fetch timed out: %+v", rs)
	}
	if blocked, _ := k.svc.Rollouts.Blocked(ctx); len(blocked) != 0 {
		t.Fatalf("blocked: %+v", blocked)
	}
	*k.now = k.now.Add(15 * time.Minute) // past the verification timeout
	k.svc.Reconcile(ctx)
	if blocked, _ := k.svc.Rollouts.Blocked(ctx); len(blocked) != 0 {
		t.Fatalf("blocked later: %+v", blocked)
	}
	if info, _ := k.primary.store.OCIRepo(ctx, "flux-system", "payments-2.0.0-dev1"); !info.Suspended || info.GateHold.State != store.GateStateHeld {
		t.Fatalf("not re-held: %+v", info.GateHold)
	}
}

// A release pins the build the backup proved: a tag overwritten during the
// fetch window cannot slip an unproven build through. The re-hold removes
// the pin, so the source follows its tag again.
func TestFreezeGateReleasePinsProvenDigest(t *testing.T) {
	ctx := t.Context()
	k := newKmbldrGate(t, false)
	*k.now = k.now.Add(time.Minute)
	k.push(ctx, t, "c2", true)
	*k.now = k.now.Add(31 * time.Minute)
	plan, g := k.gate(ctx, t)
	if !g.Ready() || plan.PendingDigest != "sha256:dev1-c2" {
		t.Fatalf("not ready to release c2: pending %q blocker %q", plan.PendingDigest, g.Blocker(plan.FromVersion, plan.FromLabel, plan.FromCluster))
	}
	if _, err := k.svc.Exec.Execute(ctx, plan, release.ModeFreezeGate, "ada", false); err != nil {
		t.Fatal(err)
	}
	k.svc.Promoted(ctx, plan, release.ModeFreezeGate, release.TriggerManual, "ada")
	primaryOCI := func() *sourcev1.OCIRepository {
		t.Helper()
		o := &sourcev1.OCIRepository{}
		if err := k.primary.client.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: "payments-2.0.0-dev1"}, o); err != nil {
			t.Fatal(err)
		}
		return o
	}
	if o := primaryOCI(); o.Spec.Suspend || o.Spec.Reference.Digest != "sha256:dev1-c2" || o.Spec.Reference.Tag != "2.0.0-dev1" {
		t.Fatalf("releasing: suspended %v ref %+v; want c2 pinned under its tag, resumed", o.Spec.Suspend, o.Spec.Reference)
	}

	// kmbldr overwrites the tag with c3 during the fetch window;
	// source-controller pulls the pinned c2 all the same.
	k.push(ctx, t, "c3", false)
	o := primaryOCI()
	o.Status.Artifact = &fluxmeta.Artifact{Revision: "sha256:dev1-c2", Digest: "sha256:dev1-c2", LastUpdateTime: metav1.NewTime(*k.now),
		Metadata: map[string]string{"org.opencontainers.image.revision": "c2"}}
	if err := k.primary.client.Update(ctx, o); err != nil {
		t.Fatal(err)
	}
	k.svc.Reconcile(ctx)
	o = primaryOCI()
	if !o.Spec.Suspend || o.Spec.Reference.Digest != "" || o.Spec.Reference.Tag != "2.0.0-dev1" {
		t.Fatalf("re-held: suspended %v ref %+v; want held, following the tag", o.Spec.Suspend, o.Spec.Reference)
	}
	for _, e := range k.svc.Audit.List("primary", 10) {
		if e.Action == "gate-drift" {
			t.Fatalf("drift with the build pinned: %+v", e)
		}
	}
	if rs, _ := k.svc.Rollouts.List(ctx); len(rs) != 1 || rs[0].Digest != "sha256:dev1-c2" {
		t.Fatalf("rollouts: %+v; want one verifying c2", rs)
	}
	if ds, _ := k.svc.History.List(ctx); len(ds) != 1 || ds[0].Digest != "sha256:dev1-c2" || ds[0].Version != "2.0.0-dev1" {
		t.Fatalf("deployments: %+v; want 2.0.0-dev1 at c2", ds)
	}
}

// Break-glass after approval: an admin releases an approved request that
// waits for the backup's proof. It needs a reason, an approved request, and
// does not get past a freeze; the release names who broke the glass and why.
func TestFreezeGateApprovedRequestBreakGlass(t *testing.T) {
	ctx := t.Context()
	k := newKmbldrGate(t, true)
	*k.now = k.now.Add(time.Minute)
	k.push(ctx, t, "c2", false) // dev2 has not built the fix yet
	plan, g := k.gate(ctx, t)
	req, _, err := k.svc.Request(ctx, plan, release.ModeFreezeGate, g, authz.Identity{User: "dev"}, "")
	if err != nil {
		t.Fatal(err)
	}
	admin := authz.Identity{User: "ada", Groups: []string{"k8s-admins"}}
	held := func() bool {
		info, _ := k.primary.store.OCIRepo(ctx, "flux-system", "payments-2.0.0-dev1")
		return info.Suspended && info.GateHold != nil && info.GateHold.State == store.GateStateHeld
	}

	if _, _, err := k.svc.BreakGlass(ctx, req.ID, admin, "dev1 is down"); err == nil || !strings.Contains(err.Error(), "only an approved request") || !held() {
		t.Fatalf("break-glass before approval: err %v held %v", err, held())
	}
	if _, _, err := k.svc.Approve(ctx, req.ID, authz.Identity{User: "lead"}, "hotfix"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := k.svc.BreakGlass(ctx, req.ID, admin, " \n "); err == nil || !held() {
		t.Fatalf("break-glass without a reason: err %v held %v", err, held())
	}
	if _, err := k.svc.Clusters.FreezeWith(ctx, "primary", cluster.FreezeOptions{Reason: "change freeze", By: "ops"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := k.svc.BreakGlass(ctx, req.ID, admin, "dev1 is down"); err == nil || !strings.Contains(err.Error(), "primary is frozen") || !held() {
		t.Fatalf("break-glass in a freeze: err %v held %v", err, held())
	}
	if _, err := k.svc.Clusters.Unfreeze(ctx, "primary"); err != nil {
		t.Fatal(err)
	}

	got, msg, err := k.svc.BreakGlass(ctx, req.ID, admin, "dev1 is down;\n the fix cannot wait for dev2")
	if err != nil || got.Status != release.RequestExecuted || held() {
		t.Fatalf("break-glass: status %s msg %q err %v held %v", got.Status, msg, err, held())
	}
	want := "BREAK-GLASS by ada (waiting for backup: primary commit c2 differs from backup commit c1; reason: dev1 is down; the fix cannot wait for dev2): Released freeze-gate"
	if !strings.HasPrefix(msg, want) || !strings.HasPrefix(got.Result, want) {
		t.Fatalf("break-glass note:\n msg    %q\n result %q\n want   %q…", msg, got.Result, want)
	}
	if info, _ := k.primary.store.OCIRepo(ctx, "flux-system", "payments-2.0.0-dev1"); info.GateHold.TargetDigest != "sha256:dev1-c2" {
		t.Fatalf("released %q, want the approved sha256:dev1-c2", info.GateHold.TargetDigest)
	}
	entries := k.svc.Audit.List("primary", 3)
	if len(entries) == 0 || !strings.Contains(entries[0].User, "break-glass by ada") || !strings.Contains(entries[0].Detail, "BREAK-GLASS by ada") {
		t.Fatalf("audit: %+v", entries)
	}
}

// A pending request says what approving it would do: wait for the backup's
// proof (which break-glass can skip once approved), release at once, or
// wait for a freeze (which it cannot).
func TestApprovalOutlook(t *testing.T) {
	ctx := t.Context()
	k := newKmbldrGate(t, true)
	*k.now = k.now.Add(time.Minute)
	k.push(ctx, t, "c2", false)
	plan, g := k.gate(ctx, t)
	req, _, err := k.svc.Request(ctx, plan, release.ModeFreezeGate, g, authz.Identity{User: "dev"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if wait, blocked := k.svc.ApprovalOutlook(ctx, req); !strings.Contains(wait, "differs from backup commit") || blocked != "" {
		t.Fatalf("unproven: wait %q blocked %q", wait, blocked)
	}

	k.push(ctx, t, "c2", true)
	*k.now = k.now.Add(31 * time.Minute)
	if wait, blocked := k.svc.ApprovalOutlook(ctx, req); wait != "" || blocked != "" {
		t.Fatalf("proven and soaked: wait %q blocked %q", wait, blocked)
	}

	if _, err := k.svc.Clusters.FreezeWith(ctx, "primary", cluster.FreezeOptions{Reason: "change freeze", By: "ops"}); err != nil {
		t.Fatal(err)
	}
	if wait, blocked := k.svc.ApprovalOutlook(ctx, req); wait != "" || !strings.Contains(blocked, "primary is frozen") {
		t.Fatalf("frozen: wait %q blocked %q", wait, blocked)
	}
	// kmbldr pushes again: the tag no longer holds the build requested.
	k.push(ctx, t, "c3", false)
	k.svc.InvalidateHeadCache()
	if wait, blocked := k.svc.ApprovalOutlook(ctx, req); wait != "" || !strings.Contains(blocked, "superseded, since the 2.0.0-dev1 tag now holds another build") {
		t.Fatalf("tag moved: wait %q blocked %q", wait, blocked)
	}
	if got, _ := k.svc.Requests.Get(ctx, req.ID); got.Status != release.RequestPending || got.Waiting != "" {
		t.Fatalf("judging changed the request: %+v", got)
	}
}

func TestNoGateReleaseWithoutRegistryDigest(t *testing.T) {
	ctx := t.Context()
	k := newKmbldrGate(t, true)
	k.push(ctx, t, "c2", true)
	*k.now = k.now.Add(31 * time.Minute)
	k.svc.Exec.OCI = nil
	plan, g := k.gate(ctx, t)
	if plan.PendingDigest != "" || g.Ready() {
		t.Fatal("unresolved target shown as ready")
	}
	if _, _, err := k.svc.Request(ctx, plan, release.ModeFreezeGate, g, authz.Identity{User: "dev"}, ""); err == nil {
		t.Fatal("unbound request was accepted")
	}
	if _, err := k.svc.Exec.Execute(ctx, plan, release.ModeFreezeGate, "admin", true); err == nil {
		t.Fatal("an override released an unpinned build")
	}
	info, err := k.primary.store.OCIRepo(ctx, "flux-system", "payments-2.0.0-dev1")
	if err != nil || !info.Suspended {
		t.Fatalf("expected a held source: %+v %v", info, err)
	}
}
