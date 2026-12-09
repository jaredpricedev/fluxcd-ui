package demo

import (
	"context"
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
)

func TestHistory(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	deps := History(now)
	if n := len(deps); n < 65 || n > 90 {
		t.Errorf("%d deployments, want about 75", n)
	}

	running := map[string]string{} // name/tier -> version
	var failed, restored, rollbacks int
	for i, d := range deps {
		if i > 0 && d.Time.Before(deps[i-1].Time) {
			t.Fatalf("deployment %d (%s) is older than the one before", i, d.ID)
		}
		if d.Time.After(now) || d.Time.Before(now.Add(-90*24*time.Hour)) {
			t.Errorf("%s made at %s, outside the last 90 days", d.ID, d.Time)
		}
		if d.Trigger == release.TriggerRollback {
			rollbacks++
		} else if d.LeadStart.IsZero() || d.LeadStart.After(d.Time) {
			t.Errorf("%s: lead start %s, deployed %s", d.ID, d.LeadStart, d.Time)
		}
		if d.Failed() {
			failed++
			if !d.RestoredAt.IsZero() {
				restored++
				if d.RestoredAt.Sub(d.ResultAt) > 6*time.Hour {
					t.Errorf("%s restored after %s", d.ID, d.RestoredAt.Sub(d.ResultAt))
				}
			}
		}
		if prev := running[d.Name+"/"+d.Tier]; prev != d.PreviousVersion {
			t.Errorf("%s: previous version %q, want %q", d.ID, d.PreviousVersion, prev)
		}
		running[d.Name+"/"+d.Tier] = d.Version
	}
	if failed < 3 || restored != failed || rollbacks < 2 {
		t.Errorf("%d failed (%d restored), %d rollbacks", failed, restored, rollbacks)
	}

	// The history ends with the versions the demo clusters run.
	for key, want := range map[string]string{
		"payments-api/prod": "1.4.0", "payments-api/staging": "1.4.2", "payments-api/dev": "1.5.0",
		"checkout-ui/prod": "2.0.3", "checkout-ui/staging": "2.0.3", "checkout-ui/dev": "2.1.0",
		"platform-manifests/prod": "6.14.2", "platform-manifests/staging": "6.15.0", "platform-manifests/dev": "6.15.1",
		"inventory-svc/prod": "3.1.4", "inventory-svc/staging": "3.2.0", "inventory-svc/dev": "3.2.0",
	} {
		if running[key] != want {
			t.Errorf("%s runs %q, want %q", key, running[key], want)
		}
	}

	for _, tier := range []string{"dev", "staging", "prod"} {
		d := release.ComputeDORA(deps, tier, 90*24*time.Hour, now)
		if d.DeploymentFrequency == release.LevelNone || d.LeadTimeLevel == release.LevelNone {
			t.Errorf("%s: no DORA levels: %+v", tier, d)
		}
	}
}

func TestSeedHistory(t *testing.T) {
	h := release.NewHistory(state.NewMemory())
	ctx := context.Background()
	if err := SeedHistory(ctx, h); err != nil {
		t.Fatal(err)
	}
	deps, err := h.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(deps) < 50 {
		t.Fatalf("%d deployments seeded", len(deps))
	}
	if deps[0].Time.Before(deps[len(deps)-1].Time) {
		t.Error("history is not listed newest first")
	}
}
