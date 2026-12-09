package demo

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/release"
)

// demoApp is one OCIRepository released through dev, staging and prod.
type demoApp struct {
	name     string
	versions []string // oldest first; the last is what dev runs
	// released is how many days ago each version was released (first seen
	// in dev); a hotfix's is ignored.
	released []float64
	staging  int   // index of the version staging runs
	prod     []int // indexes of the versions promoted to prod, the last running
	mode     string
}

var demoApps = []demoApp{
	{
		name:     "payments-api",
		versions: []string{"1.3.5", "1.3.6", "1.3.7", "1.3.8", "1.3.9", "1.4.0", "1.4.1", "1.4.2", "1.5.0"},
		released: []float64{86, 74, 61, 48, 30, 4.5, 3, 1.5, 0.05},
		staging:  7,
		prod:     []int{0, 2, 3, 4, 5},
		mode:     release.ModeOCIRetag,
	},
	{
		name:     "checkout-ui",
		versions: []string{"1.9.0", "1.9.1", "2.0.0", "2.0.1", "2.0.2", "2.0.3", "2.1.0"},
		released: []float64{84, 66, 47, 25, 0, 6, 0.4},
		staging:  5,
		prod:     []int{1, 3, 4, 5},
		mode:     release.ModeOCIRetag,
	},
	{
		name:     "platform-manifests",
		versions: []string{"6.12.0", "6.13.0", "6.13.1", "6.14.0", "6.14.1", "6.14.2", "6.15.0", "6.15.1"},
		released: []float64{88, 70, 52, 20, 0, 10, 2, 0.005},
		staging:  6,
		prod:     []int{0, 2, 4, 5},
		mode:     release.ModeClusterPatch,
	},
	{
		name:     "inventory-svc",
		versions: []string{"3.0.0", "3.0.2", "3.1.0", "3.1.3", "3.1.4", "3.2.0"},
		released: []float64{80, 61, 40, 20, 8.5, 2.2},
		staging:  5,
		prod:     []int{0, 2, 3, 4},
		mode:     release.ModeOCIRetag,
	},
}

// incident is what went wrong with a version in a tier.
type incident struct {
	result   string        // failed or rolled-back
	failedIn time.Duration // after the deployment
	// rollback, for a rolled-back deployment, is when the rollback was made
	// after the failure; otherwise the failure lasts until the next
	// deployment of the object in the tier.
	rollback time.Duration
}

var demoIncidents = map[string]incident{
	"payments-api/1.3.7/prod":           {result: release.ResultRolledBack, failedIn: 12 * time.Minute, rollback: 6 * time.Minute},
	"checkout-ui/2.0.1/prod":            {result: release.ResultFailed, failedIn: 9 * time.Minute},
	"checkout-ui/2.0.0/dev":             {result: release.ResultRolledBack, failedIn: 4 * time.Minute, rollback: 20 * time.Minute},
	"platform-manifests/6.14.0/staging": {result: release.ResultFailed, failedIn: 15 * time.Minute},
	"payments-api/1.4.1/staging":        {result: release.ResultRolledBack, failedIn: 7 * time.Minute, rollback: 3 * time.Minute},
}

// demoHotfixes are versions released shortly after a failure of the
// version before them, to fix it forward.
var demoHotfixes = map[string]time.Duration{
	"checkout-ui/2.0.2":         25 * time.Minute,
	"platform-manifests/6.14.1": 50 * time.Minute,
}

// History returns a realistic deployment history of the demo fleet over
// the 90 days before now, oldest first: each version of four apps released
// to dev automatically, promoted to staging by hand and to prod on
// approval, with a few failures, rollbacks and fixes along the way.
func History(now time.Time) []release.Deployment {
	var out []release.Deployment
	for ai, app := range demoApps {
		// running maps a tier to the version it runs, for PreviousVersion;
		// failed holds a failure in a tier until a later deployment fixes it.
		running := map[string]string{}
		failed := map[string]int{}
		var lastFailure time.Time

		add := func(d release.Deployment) {
			if d.Time.After(now) {
				return
			}
			d.KindID, d.Kind, d.Namespace, d.Name = "ocirepositories", "OCIRepository", "flux-system", app.name
			d.Cluster = d.Tier
			d.Pipeline = "apps"
			d.ID = fmt.Sprintf("demo-%s-%s-%s-%s", app.name, d.Version, d.Tier, d.Trigger)
			d.PreviousVersion = running[d.Tier]
			if d.Mode == "" {
				d.Mode = app.mode
			}
			if d.Result == "" {
				d.Result = release.ResultSucceeded
				d.ResultAt = d.Time.Add(3*time.Minute + time.Duration(len(out)%5)*time.Minute)
				// No rollout verifies a seeded deployment, so none is left
				// pending: the newest counts as verified now.
				if d.ResultAt.After(now) {
					d.ResultAt = now
				}
			}
			// A successful deployment restores a failure it follows.
			if i, ok := failed[d.Tier]; ok && d.Result == release.ResultSucceeded {
				out[i].RestoredAt = d.ResultAt
				delete(failed, d.Tier)
			}
			running[d.Tier] = d.Version
			out = append(out, d)
			if d.Result == release.ResultFailed || d.Result == release.ResultRolledBack {
				failed[d.Tier] = len(out) - 1
			}
		}
		deploy := func(i int, released time.Time, tier, trigger, by string, after time.Duration) {
			v := app.versions[i]
			d := release.Deployment{
				Time: released.Add(after), Tier: tier, Version: v, Trigger: trigger, By: by,
				LeadStart: released,
			}
			inc, bad := demoIncidents[app.name+"/"+v+"/"+tier]
			if !bad {
				add(d)
				return
			}
			prev := running[tier]
			d.Result, d.ResultAt = inc.result, d.Time.Add(inc.failedIn)
			d.Message = "health checks failed after the upgrade: " + app.name + " pods are crash-looping"
			lastFailure = d.ResultAt
			add(d)
			if inc.result == release.ResultRolledBack && prev != "" {
				add(release.Deployment{
					Time: d.ResultAt.Add(inc.rollback), Tier: tier, Version: prev, Trigger: release.TriggerRollback,
					By: "fluxcd-ui (automatic rollback)", Mode: release.ModeClusterPatch,
				})
			}
		}

		// Stagger the tiers so deployments interleave as in a real fleet.
		for i, v := range app.versions {
			released := now.Add(-time.Duration(app.released[i] * float64(24*time.Hour)))
			h := time.Duration(i%4) * time.Hour
			toStaging, toProd := 3*time.Hour+h, 26*time.Hour+3*h
			if fix, ok := demoHotfixes[app.name+"/"+v]; ok && !lastFailure.IsZero() {
				released, toStaging, toProd = lastFailure.Add(fix), 40*time.Minute, 95*time.Minute
			}
			deploy(i, released, "dev", release.TriggerAuto, "fluxcd-ui (auto-promotion)", 6*time.Minute+time.Duration(i%3)*time.Minute)
			if i <= app.staging {
				by := []string{"alex", "jared", "sam"}[(i+ai)%3]
				deploy(i, released, "staging", release.TriggerManual, by, toStaging)
			}
			if slices.Contains(app.prod, i) {
				by := []string{"alex (approved by jared)", "sam (approved by jared)", "jared (approved by sam)"}[(i+ai)%3]
				deploy(i, released, "prod", release.TriggerApproval, by, toProd)
			}
		}
	}
	slices.SortStableFunc(out, func(a, b release.Deployment) int { return a.Time.Compare(b.Time) })
	return out
}

// SeedHistory records the demo fleet's deployment history (History) in h,
// so that the Insights page and the DORA metrics have data to show.
func SeedHistory(ctx context.Context, h *release.History) error {
	for _, d := range History(time.Now().UTC()) {
		if _, err := h.Add(ctx, d); err != nil {
			return err
		}
	}
	return nil
}
