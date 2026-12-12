package web

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/demo"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// Resuming a source the freeze gate holds would let a build through that
// its backup may not have proven: the server refuses it (audited as
// denied), the drawer and the bulk bar do not offer it, and Suspend stays
// allowed.
func TestResumeRefusedOnGateHeldSource(t *testing.T) {
	srv, g := newGateTestServer(t, gateDemo)
	ctx := t.Context()
	const name = "payments-2.0.0-dev1"
	const refusal = "held by the freeze gate of pipeline apps-auto: use Release gate on Releases"
	const qs = "?cluster=" + demo.GatePrimary
	held := func() bool {
		cl, _ := g.Manager.Get(demo.GatePrimary)
		info, err := cl.Store.OCIRepo(ctx, "flux-system", name)
		return err == nil && info.Suspended && info.GateHold != nil && info.GateHold.State == store.GateStateHeld
	}

	res, body := doAsOIDC(srv, http.MethodPost, "/objects/ocirepositories/flux-system/"+name+"/resume"+qs, "", fleetAdmin)
	if res.StatusCode != http.StatusConflict || !strings.Contains(body, refusal) || !held() {
		t.Fatalf("resume: %d %s (held %v)", res.StatusCode, body, held())
	}
	if e := srv.opts.Audit.List(demo.GatePrimary, 1); len(e) != 1 || e[0].Action != "resume" || e[0].Status != audit.StatusDenied {
		t.Fatalf("audit: %+v", e)
	}
	res, body = doAsOIDC(srv, http.MethodPost, "/objects/bulk/resume"+qs, "item=ocirepositories/flux-system/"+name, fleetAdmin)
	if !strings.Contains(body, "0 succeeded, 1 failed (1 held by a freeze gate") || !held() {
		t.Fatalf("bulk resume: %d %s (held %v)", res.StatusCode, body, held())
	}
	if e := srv.opts.Audit.List(demo.GatePrimary, 1); len(e) != 1 || e[0].Action != "bulk-resume" || e[0].Status != audit.StatusDenied {
		t.Fatalf("bulk audit: %+v", e)
	}

	_, body = doAsOIDC(srv, http.MethodGet, "/objects/ocirepositories/flux-system/"+name+qs, "", fleetAdmin)
	assertContains(t, body, "data-gate-held", "Held by the freeze gate")
	if strings.Contains(body, name+"/resume") {
		t.Fatal("the drawer offers Resume")
	}
	_, body = doAsOIDC(srv, http.MethodGet, "/fragments/rows/ocirepositories"+qs, "", fleetAdmin)
	assertContains(t, body, `value="ocirepositories/flux-system/`+name+`" aria-label="Select flux-system/`+name+`" data-gate-hold=`)

	if res, body = doAsOIDC(srv, http.MethodPost, "/objects/ocirepositories/flux-system/"+name+"/suspend"+qs, "", fleetAdmin); res.StatusCode != http.StatusOK {
		t.Fatalf("suspend: %d %s", res.StatusCode, body)
	}
}

// A source suspended only because the gate holds it, on a Ready artifact,
// is healthy: fleet health counts it as held by the gate, not suspended. A
// source suspended by hand still counts against health.
func TestFleetHealthCountsGateHeldAsHealthy(t *testing.T) {
	srv, g := newGateTestServer(t, gateDemo)
	ctx := t.Context()
	f := srv.buildFleet(ctx)
	// One held source per app in the primary; the demo's failing objects
	// stay failing.
	h := f.Health
	if h.Held != 7 || h.Suspended != 0 || h.ReadyPct() != (h.Ready+h.Held)*100/h.Total() {
		t.Fatalf("health %+v, %d%% ready: want the 7 gate-held sources healthy", h, h.ReadyPct())
	}
	if w := (healthCounts{Held: 2}).Worst(); w != flux.StateReady {
		t.Fatalf("held sources alone: worst %s, want Ready", w)
	}
	_, body := doAsOIDC(srv, http.MethodGet, "/", "", fleetAdmin)
	assertContains(t, body, fmt.Sprintf(" · %d held by gate", f.Health.Held))
	if strings.Contains(body, " suspended</p>") || strings.Contains(body, "suspended\n") {
		t.Fatal("the fleet health KPI counts gate-held sources as suspended")
	}

	// Suspended by hand: no longer held by the gate alone.
	cl, _ := g.Manager.Get(demo.GatePrimary)
	k, _ := flux.KindByID("kustomizations")
	rows, err := cl.Store.List(ctx, k)
	if err != nil || len(rows) == 0 {
		t.Fatalf("kustomizations: %v", err)
	}
	if err := cl.Store.SetSuspended(ctx, k, rows[0].Namespace, rows[0].Name, true); err != nil {
		t.Fatal(err)
	}
	f = srv.buildFleet(ctx)
	if f.Health.Suspended != 1 || f.Health.ReadyPct() == 100 {
		t.Fatalf("suspended by hand: health %+v, %d%% ready", f.Health, f.Health.ReadyPct())
	}
}

// A hold no freeze-gate stage governs any more (its pipeline was removed)
// is left behind: nothing releases or re-holds it, so Resume frees it.
func TestResumeAllowedOnOrphanedGateHold(t *testing.T) {
	srv, g := newGateTestServer(t, gateDemo)
	ctx := t.Context()
	// The root source "flux-system" is in no pipeline.
	const name = "flux-system"
	const qs = "?cluster=" + demo.GatePrimary
	cl, _ := g.Manager.Get(demo.GatePrimary)
	hold := &store.GateHoldState{State: store.GateStateHeld, Pipeline: "removed-pipeline", SourceCluster: demo.GateBackup}
	if err := cl.Store.SetGateHold(ctx, "flux-system", name, hold, true); err != nil {
		t.Fatal(err)
	}

	_, body := doAsOIDC(srv, http.MethodGet, "/objects/ocirepositories/flux-system/"+name+qs, "", fleetAdmin)
	if strings.Contains(body, "data-gate-held") || !strings.Contains(body, name+"/resume") {
		t.Fatal("the drawer does not offer Resume on an orphaned hold")
	}
	res, body := doAsOIDC(srv, http.MethodPost, "/objects/ocirepositories/flux-system/"+name+"/resume"+qs, "", fleetAdmin)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("resume: %d %s", res.StatusCode, body)
	}
	if info, err := cl.Store.OCIRepo(ctx, "flux-system", name); err != nil || info.Suspended {
		t.Fatalf("still suspended: %v", err)
	}
}

func TestGateIntegrityWarning(t *testing.T) {
	srv, g := newGateTestServer(t, gateDemo)
	cl, _ := g.Manager.Get(demo.GatePrimary)
	const name = "gitlab-1.0.0-dev1"
	// Simulate a competing writer resuming a held source.
	if err := cl.Store.SetGateHold(t.Context(), "flux-system", name, &store.GateHoldState{State: store.GateStateHeld}, false); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/apps/gitlab", "/recovery", "/"} {
		_, page := doAsOIDC(srv, http.MethodGet, path, "", fleetAdmin)
		if !strings.Contains(page, "spec.suspend is false") {
			t.Fatalf("%s did not report an open source marked held", path)
		}
	}
}
