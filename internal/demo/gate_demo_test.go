package demo_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// The gate demo runs the whole freeze-gate flow on kmbldr's shape, with a
// registry that gives no build time: hold, soak in dev2, release dev1,
// fetch, hold again.
func TestGateDemoFlow(t *testing.T) {
	ctx := context.Background()
	broker := store.NewBroker(time.Millisecond)
	log := slog.New(slog.DiscardHandler)
	g, err := demo.BuildGateDemo(broker, nil, log)
	if err != nil {
		t.Fatal(err)
	}
	g.FetchDelay = 0
	if w := g.Policy.Warnings(); len(w) > 0 {
		t.Fatalf("demo policy warnings: %v", w)
	}
	svc := release.NewService(g.Policy, g.Manager, &release.Executor{Clusters: g.Manager, OCI: g.OCIPromoter}, state.NewMemory(), audit.New(50, nil), log)
	now := time.Now()
	svc.SetClock(func() time.Time { return now })
	primary, _ := g.Manager.Get(demo.GatePrimary)
	status := func(app string) string {
		st, _ := svc.StageStatus("ocirepositories/flux-system/"+app+"-"+demo.GatePrimary, demo.GatePrimary)
		return st.Message
	}
	hold := func(app string) *store.GateHoldState {
		info, err := primary.Store.OCIRepo(ctx, "flux-system", app+"-"+demo.GatePrimary)
		if err != nil {
			t.Fatal(err)
		}
		return info.GateHold
	}

	svc.Reconcile(ctx)
	for app, want := range map[string]string{
		"payments-2.0.0":  "soaking in dev2",
		"checkout-2.0.0":  "checkout-2.0.0-dev2 is not healthy in dev2",
		"inventory-1.0.0": "held · up to date",
		"gitlab-1.0.0":    "soaking in dev2",
	} {
		if got := status(app); !strings.Contains(got, want) {
			t.Errorf("%s: status %q, want %q", app, got, want)
		}
		if h := hold(app); h == nil || h.State != store.GateStateHeld {
			t.Errorf("%s: not held: %+v", app, h)
		}
	}

	before := func() string {
		info, _ := primary.Store.OCIRepo(ctx, "flux-system", "payments-2.0.0-"+demo.GatePrimary)
		return info.Digest
	}()

	// Past the soak: auto apps release; approval apps ask.
	now = now.Add(80 * time.Second)
	svc.Reconcile(ctx)
	// The demo's primary may pull within the same pass (it then holds
	// again at once) or after it.
	if got := status("payments-2.0.0"); !strings.Contains(got, "releasing") && !strings.Contains(got, "re-held") {
		t.Fatalf("payments after soak: %q, want a release", got)
	}
	if got := status("gitlab-1.0.0"); !strings.Contains(got, "requested") {
		t.Errorf("gitlab after soak: %q, want a release request", got)
	}
	if h := hold("checkout-2.0.0"); h.State != store.GateStateHeld {
		t.Errorf("checkout released with a failing backup build: %+v", h)
	}

	// The primary pulls the build; the next pass holds it again.
	deadline := time.Now().Add(3 * time.Second)
	for {
		info, _ := primary.Store.OCIRepo(ctx, "flux-system", "payments-2.0.0-"+demo.GatePrimary)
		if info.Digest != before {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("primary never pulled the released build: %+v", info)
		}
		time.Sleep(10 * time.Millisecond)
	}
	svc.Reconcile(ctx)
	if h := hold("payments-2.0.0"); h == nil || h.State != store.GateStateHeld {
		t.Fatalf("payments not held again after the fetch: %+v", h)
	}

}

// A push fixes a build that fails in dev2: dev2 pulls it at once, and the
// gate, which first sees dev1's new build now, lets it soak.
func TestGateDemoPushFixesFailingBuild(t *testing.T) {
	ctx := context.Background()
	log := slog.New(slog.DiscardHandler)
	g, err := demo.BuildGateDemo(store.NewBroker(time.Millisecond), nil, log)
	if err != nil {
		t.Fatal(err)
	}
	svc := release.NewService(g.Policy, g.Manager, &release.Executor{Clusters: g.Manager, OCI: g.OCIPromoter}, state.NewMemory(), nil, log)
	status := func() string {
		st, _ := svc.StageStatus("ocirepositories/flux-system/checkout-2.0.0-"+demo.GatePrimary, demo.GatePrimary)
		return st.Message
	}
	svc.Reconcile(ctx)
	if got := status(); !strings.Contains(got, "not healthy") {
		t.Fatalf("checkout before push: %q", got)
	}
	if _, err := g.PushBuild(ctx, "checkout"); err != nil {
		t.Fatal(err)
	}
	svc.InvalidateHeadCache()
	svc.Reconcile(ctx)
	if got := status(); !strings.Contains(got, "soaking in dev2") {
		t.Errorf("checkout after push: %q, want soaking", got)
	}
}

// ScaleFleet is the size of one real management cluster.
func TestScaleFleetSize(t *testing.T) {
	g, err := demo.ScaleFleet(store.NewBroker(time.Millisecond), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	for _, env := range []string{demo.GateBackup, demo.GatePrimary} {
		cl, _ := g.Manager.Get(env)
		repos, _ := cl.Store.ListOCIRepos(context.Background())
		if len(repos) != 103 {
			t.Errorf("%s: %d OCIRepositories, want 103", env, len(repos))
		}
	}
}
