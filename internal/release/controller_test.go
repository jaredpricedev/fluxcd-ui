package release_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
)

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
	if r.Phase != release.PhaseRolledBack || !strings.Contains(r.Message, "CrashLoopBackOff") {
		t.Fatalf("checkout-ui rollout = %s: %s", r.Phase, r.Message)
	}
	if got := ociTag(t, mgr, "staging", "checkout-ui"); got != "2.0.3" {
		t.Fatalf("staging checkout-ui after rollback = %q, want 2.0.3", got)
	}
	if b, ok := svc.Rollouts.BlockedVersion(ctx, "ocirepositories/flux-system/checkout-ui", "2.1.0"); !ok || b.Cluster != "staging" {
		t.Fatalf("2.1.0 must be blocked: %+v %v", b, ok)
	}
	chk = deploymentsOf(t, svc, "checkout-ui", "staging")
	if len(chk) != 2 || chk[0].Trigger != release.TriggerRollback || chk[1].Result != release.ResultRolledBack {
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
	if chk[0].Result != release.ResultSucceeded || chk[1].RestoredAt.IsZero() {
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

	if _, err := svc.Rollouts.Unblock(ctx, "ocirepositories/flux-system/checkout-ui", "2.1.0"); err != nil {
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
	if len(ws) != 2 || ws[0].Window.Name != "release-party" || !ws[0].Active || len(ws[0].Suppressed) != 1 {
		t.Fatalf("windows = %+v", ws)
	}
	if ws[1].Window.Name != "weekend" || len(ws[1].Clusters) != 1 || ws[1].Clusters[0] != "staging" {
		t.Fatalf("weekend window = %+v", ws[1])
	}
}
