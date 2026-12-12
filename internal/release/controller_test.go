package release_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/yaml"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
)

func cellOf(t *testing.T, m *promote.Matrix, name, clusterName string) promote.Cell {
	t.Helper()
	for _, row := range m.Rows {
		if row.Name != name || row.KindID != "ocirepositories" {
			continue
		}
		for _, c := range row.Cells {
			if c.Cluster == clusterName {
				return c
			}
		}
	}
	t.Fatalf("no %s cell in %s", name, clusterName)
	return promote.Cell{}
}

// autoPolicy promotes versions that passed dev into staging automatically.
func autoPolicy(approval bool) *release.Policy {
	return &release.Policy{Pipelines: []release.Pipeline{{
		Name:  "apps",
		Match: release.Match{Kinds: []string{"OCIRepository"}},
		Stages: []release.Stage{
			{Cluster: "dev"},
			{
				Cluster: "staging", AutoPromote: true, Soak: dur(time.Minute),
				Approval: release.Approval{Required: approval},
				Verify:   release.Verify{FailureGrace: dur(30 * time.Second)},
			},
		},
	}}}
}

type clock struct{ t time.Time }

func (c *clock) now() time.Time            { return c.t }
func (c *clock) advance(d time.Duration)   { c.t = c.t.Add(d) }
func newClock(svc *release.Service) *clock { c := &clock{t: time.Now()}; svc.SetClock(c.now); return c }

func deploymentsOf(t *testing.T, svc *release.Service, name, cluster string) []release.Deployment {
	t.Helper()
	all, err := svc.History.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var out []release.Deployment
	for _, d := range all {
		if d.Name == name && d.Cluster == cluster {
			out = append(out, d)
		}
	}
	return out
}

func rolloutOf(t *testing.T, svc *release.Service, id string) release.Rollout {
	t.Helper()
	all, err := svc.Rollouts.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range all {
		if r.ID == id {
			return r
		}
	}
	t.Fatalf("no rollout %s", id)
	return release.Rollout{}
}

func TestAutoPromoteVerifyAndRollback(t *testing.T) {
	ctx := context.Background()
	svc, mgr, al := newService(t, autoPolicy(false))
	clk := newClock(svc)
	var events []release.Event
	svc.OnEvent = func(e release.Event) { events = append(events, e) }

	// dev runs payments-api 1.5.0 (healthy 3m) and checkout-ui 2.1.0
	// (healthy 6m): both passed dev's 1m soak.
	svc.Reconcile(ctx)
	if got := ociTag(t, mgr, "staging", "payments-api"); got != "1.5.0" {
		t.Fatalf("staging payments-api = %q, want auto-promoted 1.5.0", got)
	}
	if got := ociTag(t, mgr, "staging", "checkout-ui"); got != "2.1.0" {
		t.Fatalf("staging checkout-ui = %q, want auto-promoted 2.1.0", got)
	}
	pay := deploymentsOf(t, svc, "payments-api", "staging")
	chk := deploymentsOf(t, svc, "checkout-ui", "staging")
	if len(pay) != 1 || pay[0].Trigger != release.TriggerAuto || pay[0].By != "pipeline:apps" || pay[0].Result != release.ResultPending {
		t.Fatalf("payments-api deployments = %+v", pay)
	}
	if r := rolloutOf(t, svc, chk[0].ID); !r.Active() || !r.Rollback || r.PreviousVersion != "2.0.3" {
		t.Fatalf("checkout-ui rollout = %+v", r)
	}

	// A second pass promotes nothing twice, and sees checkout-ui 2.1.0
	// crash-loop in staging: it is inside its failure grace.
	svc.Reconcile(ctx)
	if n := len(deploymentsOf(t, svc, "payments-api", "staging")); n != 1 {
		t.Fatalf("payments-api deployed %d times", n)
	}
	if r := rolloutOf(t, svc, chk[0].ID); r.Phase != release.PhaseVerifying || r.FailingSince.IsZero() {
		t.Fatalf("checkout-ui inside its failure grace = %s (%s)", r.Phase, r.Message)
	}

	// payments-api stays healthy and passes; checkout-ui is rolled back.
	clk.advance(2 * time.Minute)
	svc.Reconcile(ctx)
	if r := rolloutOf(t, svc, pay[0].ID); r.Phase != release.PhaseSucceeded {
		t.Fatalf("payments-api rollout = %s: %s", r.Phase, r.Message)
	}
	r := rolloutOf(t, svc, chk[0].ID)
	if r.Phase != release.PhaseFailed || !strings.Contains(r.Message, "CrashLoopBackOff") {
		t.Fatalf("checkout-ui rollout = %s: %s", r.Phase, r.Message)
	}
	if got := ociTag(t, mgr, "staging", "checkout-ui"); got != "2.0.3" {
		t.Fatalf("staging checkout-ui after rollback = %q, want 2.0.3", got)
	}
	if b, ok := svc.Rollouts.BlockedVersion(ctx, "ocirepositories/flux-system/checkout-ui", "2.1.0", ""); !ok || b.Cluster != "staging" {
		t.Fatalf("2.1.0 must be blocked: %+v %v", b, ok)
	}
	chk = deploymentsOf(t, svc, "checkout-ui", "staging")
	if len(chk) != 2 || chk[0].Trigger != release.TriggerRollback || chk[1].Result != release.ResultFailed {
		t.Fatalf("checkout-ui deployments = %+v", chk)
	}

	// The blocked version is not promoted again, and the rollback passes,
	// restoring the failed deployment.
	clk.advance(2 * time.Minute)
	svc.Reconcile(ctx)
	if got := ociTag(t, mgr, "staging", "checkout-ui"); got != "2.0.3" {
		t.Fatalf("blocked 2.1.0 promoted again: %q", got)
	}
	if st, _ := svc.StageStatus("ocirepositories/flux-system/checkout-ui", "staging"); !strings.Contains(st.Message, "blocked") {
		t.Fatalf("stage status = %q", st.Message)
	}
	chk = deploymentsOf(t, svc, "checkout-ui", "staging")
	if chk[0].Result != release.ResultSucceeded || chk[1].RestoredAt.IsZero() || chk[1].Result != release.ResultRolledBack {
		t.Fatalf("after the rollback passed: %+v", chk)
	}

	want := map[string]bool{"auto-promote": false, "rollback": false, "verify": false}
	for _, e := range al.List("staging", 0) {
		if _, ok := want[e.Action]; ok && (e.Action != "rollback" || e.Status == audit.StatusOK) {
			want[e.Action] = true
		}
	}
	for a, ok := range want {
		if !ok {
			t.Errorf("audit lacks %q", a)
		}
	}
	types := map[string]bool{}
	for _, e := range events {
		types[e.Type] = true
	}
	for _, typ := range []string{release.EventAutoPromotion, release.EventVerificationPassed, release.EventVerificationFailed, release.EventRollback} {
		if !types[typ] {
			t.Errorf("no %s event", typ)
		}
	}

	if _, err := svc.Rollouts.Unblock(ctx, "ocirepositories/flux-system/checkout-ui", "2.1.0", ""); err != nil {
		t.Fatal(err)
	}
	svc.Reconcile(ctx)
	if got := ociTag(t, mgr, "staging", "checkout-ui"); got != "2.0.3" {
		t.Fatalf("a version is promoted automatically once, even unblocked: %q", got)
	}
}

func TestAutoPromoteRequestsApprovalAndWaitsForFreeze(t *testing.T) {
	ctx := context.Background()
	svc, mgr, _ := newService(t, autoPolicy(true))
	newClock(svc)

	if _, err := mgr.Freeze(ctx, "staging", "release week", "jared", time.Hour); err != nil {
		t.Fatal(err)
	}
	svc.Reconcile(ctx)
	if st, _ := svc.StageStatus("ocirepositories/flux-system/payments-api", "staging"); !strings.Contains(st.Message, "frozen") {
		t.Fatalf("stage status in a freeze = %q", st.Message)
	}
	if reqs, _ := svc.Requests.List(ctx); len(reqs) != 0 {
		t.Fatalf("requests during the freeze: %+v", reqs)
	}
	if _, err := mgr.Unfreeze(ctx, "staging"); err != nil {
		t.Fatal(err)
	}

	svc.Reconcile(ctx)
	svc.Reconcile(ctx)
	reqs, _ := svc.Requests.List(ctx)
	var pay []release.Request
	for _, r := range reqs {
		if r.Name == "payments-api" {
			pay = append(pay, r)
		}
	}
	if len(pay) != 1 || pay[0].RequestedBy != "pipeline:apps" || pay[0].Version != "1.5.0" || pay[0].Status != release.RequestPending {
		t.Fatalf("payments-api requests = %+v", pay)
	}
	if got := ociTag(t, mgr, "staging", "payments-api"); got == "1.5.0" {
		t.Fatal("promoted without approval")
	}
}

func TestManualPromotionOutsidePipelinesIsVerifiedWithoutRollback(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newService(t, &release.Policy{})
	clk := newClock(svc)
	plan, err := svc.Exec.Plan(ctx, "ocirepositories", "flux-system", "checkout-ui", "dev", "staging")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Exec.Execute(ctx, plan, release.ModeClusterPatch, "jared", false); err != nil {
		t.Fatal(err)
	}
	d := svc.Promoted(ctx, plan, release.ModeClusterPatch, release.TriggerManual, "jared")
	if r := rolloutOf(t, svc, d.ID); r.Rollback || !r.Active() {
		t.Fatalf("rollout = %+v", r)
	}
	clk.advance(11 * time.Minute)
	svc.Reconcile(ctx)
	if r := rolloutOf(t, svc, d.ID); r.Phase != release.PhaseFailed {
		t.Fatalf("broken manual promotion = %s (%s)", r.Phase, r.Message)
	}
	if got := deploymentsOf(t, svc, "checkout-ui", "staging"); len(got) != 1 || got[0].Result != release.ResultFailed {
		t.Fatalf("deployments = %+v", got)
	}
}

func TestFreezeWindowScheduler(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	p := &release.Policy{FreezeWindows: []release.FreezeWindow{
		{Name: "release-party", Reason: "Holiday change freeze", Tiers: []string{"prod"}, Namespaces: []string{"apps"},
			From: now.Add(-time.Hour).Format(time.RFC3339), Until: now.Add(2 * time.Hour).Format(time.RFC3339)},
		{Name: "weekend", Start: "Fri 16:00", End: "Mon 08:00", Clusters: []string{"staging"}},
	}}
	svc, mgr, al := newService(t, p)

	svc.Reconcile(ctx)
	fs := mgr.FreezeOf("prod")
	if !fs.Active || fs.Window != "release-party" || fs.By != "schedule:release-party" || !fs.ExpiresAt.Equal(now.Add(2*time.Hour)) {
		t.Fatalf("prod freeze = %+v", fs)
	}
	if !fs.Covers("apps") || fs.Covers("flux-system") {
		t.Fatalf("freeze scope = %v", fs.Namespaces)
	}
	for _, tg := range fs.Targets {
		if !strings.Contains(tg, "/apps/") {
			t.Fatalf("suspended %s outside the window's namespaces", tg)
		}
	}
	if mgr.FreezeOf("dev").Active {
		t.Fatal("the window must freeze prod only")
	}
	var audited bool
	for _, e := range al.List("prod", 0) {
		audited = audited || (e.Action == "freeze" && e.User == "schedule:release-party")
	}
	if !audited {
		t.Fatal("scheduled freeze not audited")
	}

	// Lifted by hand: not frozen again during this occurrence.
	if _, err := mgr.Unfreeze(ctx, "prod"); err != nil {
		t.Fatal(err)
	}
	svc.WindowUnfrozen(ctx, "prod", "release-party")
	svc.Reconcile(ctx)
	if mgr.FreezeOf("prod").Active {
		t.Fatal("re-frozen after a manual unfreeze")
	}
	ws := svc.Windows(ctx)
	// On weekends both windows may be active, ordered by start time.
	if len(ws) != 2 {
		t.Fatalf("windows = %+v", ws)
	}
	party, weekend := ws[0], ws[1]
	if party.Window.Name == "weekend" {
		party, weekend = weekend, party
	}
	if party.Window.Name != "release-party" || !party.Active || len(party.Suppressed) != 1 || party.Suppressed[0] != "prod" {
		t.Fatalf("windows = %+v", ws)
	}
	if weekend.Window.Name != "weekend" || len(weekend.Clusters) != 1 || weekend.Clusters[0] != "staging" {
		t.Fatalf("weekend window = %+v", weekend)
	}
}

// ociRef returns the tag and digest an OCIRepository's spec.ref names, and
// the digest of the artifact it holds.
func ociRef(t *testing.T, mgr *cluster.Manager, clusterName, name string) (tag, pinned, artifact string) {
	t.Helper()
	cl, _ := mgr.Get(clusterName)
	k, _ := flux.KindByID("ocirepositories")
	y, err := cl.Store.ObjectYAML(context.Background(), k, "flux-system", name)
	if err != nil {
		t.Fatal(err)
	}
	var o sourcev1.OCIRepository
	if err := yaml.Unmarshal([]byte(y), &o); err != nil {
		t.Fatal(err)
	}
	if o.Spec.Reference != nil {
		tag, pinned = o.Spec.Reference.Tag, o.Spec.Reference.Digest
	}
	if o.Status.Artifact != nil {
		// "<tag>@<digest>", or the digest alone when spec.ref pins one
		rev := o.Status.Artifact.Revision
		artifact = rev[strings.Index(rev, "@")+1:]
	}
	return tag, pinned, artifact
}

func TestOverwrittenTagIsPromotedAsANewArtifact(t *testing.T) {
	ctx := context.Background()
	svc, mgr, _ := newService(t, autoPolicy(false))
	clk := newClock(svc)

	// payments-api 1.5.0 passes dev and is promoted with its digest pinned.
	svc.Reconcile(ctx)
	_, _, first := ociRef(t, mgr, "dev", "payments-api")
	if tag, pinned, _ := ociRef(t, mgr, "staging", "payments-api"); tag != "1.5.0" || pinned != first {
		t.Fatalf("staging payments-api = %s@%s, want 1.5.0 pinned to %s", tag, pinned, first)
	}
	clk.advance(3 * time.Minute)
	svc.Reconcile(ctx)

	// Someone pushes 1.5.0 again: dev pulls the new digest.
	second := "sha256:" + strings.Repeat("ab", 32)
	dev, _ := mgr.Get("dev")
	if err := dev.Store.PatchOCIRef(ctx, "flux-system", "payments-api", "1.5.0", "", second); err != nil {
		t.Fatal(err)
	}
	clk.t = time.Now() // the simulated controllers stamp the wall clock
	m := promote.BuildMatrix(ctx, mgr, false, false)
	svc.AnnotateMatrix(ctx, m)
	if c := cellOf(t, m, "payments-api", "staging"); !c.Behind || c.BumpType != "digest" || c.PromoteDig != second {
		t.Fatalf("staging cell after the tag moved = %+v", c)
	}

	// Staging keeps the tested artifact while the new one soaks in dev...
	svc.Reconcile(ctx)
	if _, pinned, art := ociRef(t, mgr, "staging", "payments-api"); pinned != first || art != first {
		t.Fatalf("staging moved to %s (artifact %s) before the new digest soaked", pinned, art)
	}
	if st, _ := svc.StageStatus("ocirepositories/flux-system/payments-api", "staging"); !strings.Contains(st.Message, "soaking") {
		t.Fatalf("staging stage note = %q, want soaking", st.Message)
	}

	// ...and then gets it like any new version.
	clk.advance(2 * time.Minute)
	svc.Reconcile(ctx)
	if tag, pinned, art := ociRef(t, mgr, "staging", "payments-api"); tag != "1.5.0" || pinned != second || art != second {
		t.Fatalf("staging payments-api = %s@%s (artifact %s), want 1.5.0@%s", tag, pinned, art, second)
	}
	pay := deploymentsOf(t, svc, "payments-api", "staging")
	if len(pay) != 2 || pay[0].Digest != second || pay[0].Trigger != release.TriggerAuto || pay[1].Digest != first {
		t.Fatalf("payments-api deployments = %+v", pay)
	}
	if r := rolloutOf(t, svc, pay[0].ID); r.PreviousDigest != first {
		t.Fatalf("rollout of the new digest would roll back to %q, want %q", r.PreviousDigest, first)
	}
}

func TestBlockCoversOnlyTheFailedDigest(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newService(t, autoPolicy(false))
	obj := "ocirepositories/flux-system/payments-api"
	if err := svc.Rollouts.Block(ctx, obj, release.Block{Version: "1.5.0", Digest: "sha256:aa", Cluster: "staging", Reason: "crash"}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		digest string
		want   bool
	}{{"sha256:aa", true}, {"", true}, {"sha256:bb", false}} {
		if _, got := svc.Rollouts.BlockedVersion(ctx, obj, "1.5.0", tc.digest); got != tc.want {
			t.Errorf("BlockedVersion(1.5.0, %q) = %v, want %v", tc.digest, got, tc.want)
		}
	}
	if ok, err := svc.Rollouts.Unblock(ctx, obj, "1.5.0", "sha256:bb"); err != nil || ok {
		t.Fatalf("unblocking another digest = %v, %v", ok, err)
	}
	if ok, _ := svc.Rollouts.Unblock(ctx, obj, "1.5.0", "sha256:aa"); !ok {
		t.Fatal("the failed digest was not unblocked")
	}
}

func TestKustomizationAppliedObjectsAreNotPatchedDirectly(t *testing.T) {
	demo.AppliedBy["staging/flux-system/payments-api"] = "flux-system/infra-core"
	t.Cleanup(func() { delete(demo.AppliedBy, "staging/flux-system/payments-api") })
	ctx := context.Background()
	svc, mgr, _ := newService(t, autoPolicy(false))
	newClock(svc)
	var warned []release.Event
	svc.OnEvent = func(e release.Event) {
		if e.Type == release.EventPromotionFailed {
			warned = append(warned, e)
		}
	}

	// The pipeline promotes checkout-ui but leaves payments-api, which
	// infra-core applies in staging, and says why, once.
	svc.Reconcile(ctx)
	svc.Reconcile(ctx)
	if got := ociTag(t, mgr, "staging", "payments-api"); got == "1.5.0" {
		t.Fatal("payments-api was patched in staging although a Kustomization applies it")
	}
	if got := ociTag(t, mgr, "staging", "checkout-ui"); got != "2.1.0" {
		t.Fatalf("staging checkout-ui = %q, want auto-promoted 2.1.0", got)
	}
	st, _ := svc.StageStatus("ocirepositories/flux-system/payments-api", "staging")
	if !strings.Contains(st.Message, "applied by Kustomization flux-system/infra-core") {
		t.Fatalf("stage note = %q", st.Message)
	}
	if len(warned) != 1 || !strings.Contains(warned[0].Text, "oci-retag or git-pr") {
		t.Fatalf("warnings = %+v, want one", warned)
	}

	// Neither a promotion by hand nor a request for one gets through.
	plan, err := svc.Exec.Plan(ctx, "ocirepositories", "flux-system", "payments-api", "dev", "staging")
	if err != nil {
		t.Fatal(err)
	}
	var dpe *release.DirectPatchError
	if _, err := svc.Exec.Execute(ctx, plan, release.ModeClusterPatch, "jared", true); !errors.As(err, &dpe) || dpe.Owner != "flux-system/infra-core" {
		t.Fatalf("direct patch = %v", err)
	}
	if _, _, err := svc.Request(ctx, plan, release.ModeClusterPatch, svc.Gate(ctx, plan), authz.Identity{User: "jared"}, ""); !errors.As(err, &dpe) {
		t.Fatalf("request for a direct patch = %v", err)
	}
	if got := ociTag(t, mgr, "staging", "payments-api"); got == "1.5.0" {
		t.Fatal("payments-api was patched in staging")
	}
}

func TestPipelineCellsClassifyEnvironmentTagsByLabel(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newService(t, autoPolicy(true))
	cell := func(cl, ver, dig, label string) promote.Cell {
		return promote.Cell{Cluster: cl, Present: true, State: flux.StateReady, Version: ver, Digest: dig, Label: label}
	}
	m := &promote.Matrix{Rows: []promote.MatrixRow{{
		Key: "ocirepositories/flux-system/web-app", KindID: "ocirepositories", Kind: "OCIRepository",
		Namespace: "flux-system", Name: "web-app",
		Cells: []promote.Cell{
			cell("dev", "dev", "sha256:1900858", "1.3.0@sha1:451484e"),
			cell("staging", "staging", "sha256:38bfe01", "1.1.0@sha1:0463e1b"),
		},
	}}}
	svc.AnnotateMatrix(ctx, m)
	c := m.Rows[0].Cells[1]
	if !c.Behind || c.BumpType != "minor" || c.PromoteLabel != "1.3.0@sha1:451484e" {
		t.Fatalf("staging cell: behind %v bump %q promote label %q, want minor from 1.3.0@sha1:451484e", c.Behind, c.BumpType, c.PromoteLabel)
	}
}
