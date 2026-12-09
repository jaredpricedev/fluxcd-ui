package release

import (
	"math"
	"testing"
	"time"
)

var doraNow = time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

// dep is a deployment into prod made ago before doraNow.
func dep(ago time.Duration, result string, mods ...func(*Deployment)) Deployment {
	d := Deployment{Tier: "prod", Cluster: "prod", Trigger: TriggerManual, Result: result, Time: doraNow.Add(-ago)}
	if result != ResultPending {
		d.ResultAt = d.Time.Add(5 * time.Minute)
	}
	for _, m := range mods {
		m(&d)
	}
	return d
}

func lead(before time.Duration) func(*Deployment) {
	return func(d *Deployment) { d.LeadStart = d.ResultAt.Add(-before) }
}

func restored(after time.Duration) func(*Deployment) {
	return func(d *Deployment) { d.RestoredAt = d.ResultAt.Add(after) }
}

func trigger(t string) func(*Deployment) { return func(d *Deployment) { d.Trigger = t } }

func tier(t string) func(*Deployment) { return func(d *Deployment) { d.Tier = t } }

func TestComputeDORA(t *testing.T) {
	h := time.Hour
	tests := []struct {
		name   string
		deps   []Deployment
		window time.Duration
		check  func(t *testing.T, d DORA)
	}{
		{
			name:   "empty",
			window: 30 * day,
			check: func(t *testing.T, d DORA) {
				if d.HasData() || d.Deployments != 0 {
					t.Errorf("HasData = %v, Deployments = %d", d.HasData(), d.Deployments)
				}
				for _, l := range []Level{d.DeploymentFrequency, d.LeadTimeLevel, d.ChangeFailureRateLevel, d.TimeToRestoreLevel} {
					if l != LevelNone {
						t.Errorf("level = %q, want none", l)
					}
				}
				if len(d.Series) != 5 || d.BucketSize != 7*day {
					t.Errorf("series = %d buckets of %s, want 5 weeks", len(d.Series), d.BucketSize)
				}
			},
		},
		{
			name:   "elite: daily deployments, fast lead time, no failures",
			window: 7 * day,
			deps: func() []Deployment {
				var ds []Deployment
				for i := range 14 {
					ds = append(ds, dep(time.Duration(i)*12*h+h, ResultSucceeded, lead(2*h)))
				}
				return ds
			}(),
			check: func(t *testing.T, d DORA) {
				if d.Deployments != 14 || d.Succeeded != 14 {
					t.Errorf("deployments = %d/%d", d.Succeeded, d.Deployments)
				}
				if d.DeploymentsPerDay != 2 || d.DeploymentFrequency != LevelElite {
					t.Errorf("frequency = %v (%s)", d.DeploymentsPerDay, d.DeploymentFrequency)
				}
				if d.LeadTime != 2*h || d.LeadTimeSamples != 14 || d.LeadTimeLevel != LevelElite {
					t.Errorf("lead time = %s over %d (%s)", d.LeadTime, d.LeadTimeSamples, d.LeadTimeLevel)
				}
				if d.ChangeFailureRate != 0 || d.ChangeFailureRateLevel != LevelElite {
					t.Errorf("change failure = %v (%s)", d.ChangeFailureRate, d.ChangeFailureRateLevel)
				}
				if d.TimeToRestoreLevel != LevelNone || d.Restored != 0 {
					t.Errorf("restore = %s (%d)", d.TimeToRestoreLevel, d.Restored)
				}
				if len(d.Series) != 7 || d.BucketSize != day {
					t.Fatalf("series = %d buckets of %s, want 7 days", len(d.Series), d.BucketSize)
				}
				for _, b := range d.Series {
					if b.Total() != 2 {
						t.Errorf("bucket %s..%s = %d, want 2", b.Start, b.End, b.Total())
					}
				}
			},
		},
		{
			name:   "failures, rollbacks, pending, restores",
			window: 30 * day,
			deps: []Deployment{
				dep(1*day, ResultSucceeded, lead(3*day)),
				dep(2*day, ResultSucceeded, lead(5*day)),
				dep(3*day, ResultFailed, restored(30*time.Minute)),
				dep(3*day-h, ResultSucceeded, trigger(TriggerRollback)),
				dep(4*day, ResultRolledBack, restored(3*h)),
				dep(5*day, ResultFailed), // never restored
				dep(6*day, ResultSucceeded, lead(1*day)),
				dep(10*day, ResultSucceeded), // no lead start
				dep(12*day, ResultPending),
				dep(40*day, ResultFailed),                                  // outside the window
				dep(1*day, ResultFailed, tier("staging")),                  // other tier
				dep(-1*day, ResultSucceeded),                               // in the future
				dep(2*day, ResultSucceeded, trigger(TriggerAuto), lead(0)), // auto counts
			},
			check: func(t *testing.T, d DORA) {
				if d.Deployments != 9 || d.Succeeded != 5 || d.Failed != 3 || d.Pending != 1 || d.Rollbacks != 1 {
					t.Errorf("counts = %d total, %d ok, %d failed, %d pending, %d rollbacks",
						d.Deployments, d.Succeeded, d.Failed, d.Pending, d.Rollbacks)
				}
				if want := 5.0 / 30; math.Abs(d.DeploymentsPerDay-want) > 1e-9 || d.DeploymentFrequency != LevelHigh {
					t.Errorf("frequency = %v (%s), want %v High", d.DeploymentsPerDay, d.DeploymentFrequency, want)
				}
				// Leads: 0, 1d, 3d, 5d -> median 2d.
				if d.LeadTime != 2*day || d.LeadTimeSamples != 4 || d.LeadTimeLevel != LevelHigh {
					t.Errorf("lead time = %s over %d (%s)", d.LeadTime, d.LeadTimeSamples, d.LeadTimeLevel)
				}
				// 3 failed of 8 decided.
				if d.ChangeFailureRate != 3.0/8 || d.ChangeFailureRateLevel != LevelLow {
					t.Errorf("change failure = %v (%s)", d.ChangeFailureRate, d.ChangeFailureRateLevel)
				}
				// Restores: 30m, 3h -> median 1h45m.
				if d.TimeToRestore != 105*time.Minute || d.Restored != 2 || d.Unrestored != 1 || d.TimeToRestoreLevel != LevelHigh {
					t.Errorf("restore = %s (%d restored, %d not; %s)", d.TimeToRestore, d.Restored, d.Unrestored, d.TimeToRestoreLevel)
				}
				var total, rollbacks int
				for _, b := range d.Series {
					total += b.Total()
					rollbacks += b.Rollbacks
				}
				if total != 9 || rollbacks != 1 {
					t.Errorf("series total = %d, rollbacks = %d", total, rollbacks)
				}
				if !d.Series[0].Start.Equal(d.From) || !d.Series[len(d.Series)-1].End.Equal(doraNow) {
					t.Errorf("series spans %s..%s, want %s..%s", d.Series[0].Start, d.Series[len(d.Series)-1].End, d.From, doraNow)
				}
			},
		},
		{
			name:   "lead time falls back to the deployment time when unverified",
			window: 30 * day,
			deps: []Deployment{
				dep(1*day, ResultSucceeded, func(d *Deployment) {
					d.ResultAt = time.Time{}
					d.LeadStart = d.Time.Add(-10 * day)
				}),
			},
			check: func(t *testing.T, d DORA) {
				if d.LeadTime != 10*day || d.LeadTimeLevel != LevelMedium {
					t.Errorf("lead time = %s (%s)", d.LeadTime, d.LeadTimeLevel)
				}
			},
		},
		{
			name:   "only rollbacks",
			window: 30 * day,
			deps:   []Deployment{dep(day, ResultSucceeded, trigger(TriggerRollback))},
			check: func(t *testing.T, d DORA) {
				if !d.HasData() || d.Deployments != 0 || d.Rollbacks != 1 {
					t.Errorf("HasData = %v, deployments = %d, rollbacks = %d", d.HasData(), d.Deployments, d.Rollbacks)
				}
				if d.DeploymentFrequency != LevelLow || d.ChangeFailureRateLevel != LevelNone {
					t.Errorf("levels = %q, %q", d.DeploymentFrequency, d.ChangeFailureRateLevel)
				}
			},
		},
		{
			name:   "window boundaries: from is exclusive, now inclusive",
			window: 7 * day,
			deps:   []Deployment{dep(7*day, ResultSucceeded), dep(0, ResultSucceeded), dep(day, ResultSucceeded)},
			check: func(t *testing.T, d DORA) {
				if d.Deployments != 2 {
					t.Errorf("deployments = %d, want 2", d.Deployments)
				}
				last := d.Series[len(d.Series)-1]
				if last.Succeeded != 1 {
					t.Errorf("newest bucket = %d, want 1 (the deployment made now)", last.Succeeded)
				}
				if d.Series[len(d.Series)-2].Succeeded != 1 {
					t.Errorf("bucket before = %d, want 1 (made exactly a day ago)", d.Series[len(d.Series)-2].Succeeded)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.check(t, ComputeDORA(tt.deps, "prod", tt.window, doraNow))
		})
	}
}

func TestDORALevels(t *testing.T) {
	h := time.Hour
	freq := []struct {
		perDay float64
		want   Level
	}{
		{5, LevelElite}, {1, LevelElite}, {0.99, LevelHigh}, {1.0 / 7, LevelHigh},
		{0.14, LevelMedium}, {1.0 / 30, LevelMedium}, {0.03, LevelLow}, {0, LevelLow},
	}
	for _, tt := range freq {
		if got := FrequencyLevel(tt.perDay); got != tt.want {
			t.Errorf("FrequencyLevel(%v) = %s, want %s", tt.perDay, got, tt.want)
		}
	}
	leads := []struct {
		d    time.Duration
		want Level
	}{
		{0, LevelElite}, {23 * h, LevelElite}, {24 * h, LevelHigh}, {7*day - 1, LevelHigh},
		{7 * day, LevelMedium}, {30*day - 1, LevelMedium}, {30 * day, LevelLow},
	}
	for _, tt := range leads {
		if got := LeadTimeLevel(tt.d); got != tt.want {
			t.Errorf("LeadTimeLevel(%s) = %s, want %s", tt.d, got, tt.want)
		}
	}
	cfr := []struct {
		rate float64
		want Level
	}{
		{0, LevelElite}, {1.0 / 20, LevelElite}, {0.051, LevelHigh}, {0.10, LevelHigh},
		{1.0 / 7, LevelMedium}, {0.15, LevelMedium}, {0.151, LevelLow}, {1, LevelLow},
	}
	for _, tt := range cfr {
		if got := ChangeFailureLevel(tt.rate); got != tt.want {
			t.Errorf("ChangeFailureLevel(%v) = %s, want %s", tt.rate, got, tt.want)
		}
	}
	restore := []struct {
		d    time.Duration
		want Level
	}{
		{0, LevelElite}, {59 * time.Minute, LevelElite}, {h, LevelHigh}, {23 * h, LevelHigh},
		{day, LevelMedium}, {6 * day, LevelMedium}, {7 * day, LevelLow},
	}
	for _, tt := range restore {
		if got := RestoreLevel(tt.d); got != tt.want {
			t.Errorf("RestoreLevel(%s) = %s, want %s", tt.d, got, tt.want)
		}
	}
}

func TestMedian(t *testing.T) {
	tests := []struct {
		in   []time.Duration
		want time.Duration
	}{
		{nil, 0},
		{[]time.Duration{5}, 5},
		{[]time.Duration{9, 1, 5}, 5},
		{[]time.Duration{4, 1, 3, 2}, 2},
		{[]time.Duration{10, 1}, 5},
	}
	for _, tt := range tests {
		if got := median(tt.in); got != tt.want {
			t.Errorf("median(%v) = %d, want %d", tt.in, got, tt.want)
		}
	}
}

func TestTierRank(t *testing.T) {
	if !(TierRank("prod") < TierRank("staging") && TierRank("staging") < TierRank("dev") && TierRank("dev") < TierRank("qa")) {
		t.Error("tiers out of order")
	}
}
