package release

import (
	"slices"
	"time"
)

// Level is a DORA performance level.
type Level string

// DORA performance levels, best first. LevelNone means there is nothing to
// judge (no deployments, or none with the data the metric needs).
const (
	LevelElite  Level = "Elite"
	LevelHigh   Level = "High"
	LevelMedium Level = "Medium"
	LevelLow    Level = "Low"
	LevelNone   Level = ""
)

const day = 24 * time.Hour

// DORA holds the four DORA metrics of the deployments into one tier over a
// window ending at To.
//
// Rollbacks (Trigger "rollback") are not changes: they count neither as
// deployments nor towards the change failure rate, and are reported apart.
type DORA struct {
	Tier   string
	Window time.Duration
	From   time.Time // exclusive
	To     time.Time // inclusive

	// Deployments counts the non-rollback deployments made in the window,
	// whatever their result; Succeeded, Failed and Pending split it.
	Deployments int
	Succeeded   int
	Failed      int
	Pending     int
	// Rollbacks counts the rollbacks made in the window.
	Rollbacks int

	// DeploymentsPerDay is the deployment frequency: successful
	// deployments per day of the window.
	DeploymentsPerDay   float64
	DeploymentFrequency Level

	// LeadTime is the median lead time for changes: from when the version
	// was first seen in the fleet (LeadStart) to when it was verified
	// running in the tier (ResultAt, or Time when the deployment was not
	// verified). Only successful deployments with a LeadStart count;
	// LeadTimeSamples says how many did.
	LeadTime        time.Duration
	LeadTimeSamples int
	LeadTimeLevel   Level

	// ChangeFailureRate is Failed / (Succeeded + Failed): the share of the
	// deployments whose outcome is known that failed. Pending deployments
	// are left out until they are decided, so that a deployment being
	// verified does not lower the rate.
	ChangeFailureRate      float64
	ChangeFailureRateLevel Level

	// TimeToRestore is the median time from a failed deployment's failure
	// (ResultAt, or Time when unset) to its restoration (RestoredAt), over
	// the failed deployments in the window that were restored; Restored
	// counts them and Unrestored the failed ones that were not (yet).
	TimeToRestore      time.Duration
	Restored           int
	Unrestored         int
	TimeToRestoreLevel Level

	// Series buckets the deployments of the window by time, oldest first:
	// by day for windows of up to two weeks, by week otherwise. Buckets end
	// at To, so the newest one is always complete.
	Series     []Bucket
	BucketSize time.Duration
}

// Bucket counts the deployments made in (Start, End].
type Bucket struct {
	Start, End time.Time
	Succeeded  int
	Failed     int
	Pending    int
	Rollbacks  int
}

// Total is the number of non-rollback deployments in the bucket.
func (b Bucket) Total() int { return b.Succeeded + b.Failed + b.Pending }

// HasData reports whether there was any deployment to measure.
func (d DORA) HasData() bool { return d.Deployments > 0 || d.Rollbacks > 0 }

// Days is the length of the window in days.
func (d DORA) Days() float64 { return d.Window.Hours() / 24 }

// ComputeDORA computes the DORA metrics of the deployments into tier made
// in the window (now-window, now]. deps may be in any order.
func ComputeDORA(deps []Deployment, tier string, window time.Duration, now time.Time) DORA {
	if window <= 0 {
		window = 30 * day
	}
	d := DORA{Tier: tier, Window: window, From: now.Add(-window), To: now}

	d.BucketSize = 7 * day
	if window <= 14*day {
		d.BucketSize = day
	}
	n := int((window + d.BucketSize - 1) / d.BucketSize)
	d.Series = make([]Bucket, n)
	for i := range d.Series {
		end := now.Add(-time.Duration(n-1-i) * d.BucketSize)
		d.Series[i] = Bucket{Start: end.Add(-d.BucketSize), End: end}
	}
	// The oldest bucket is short when the window is not a whole number of
	// buckets (30 days are 4 weeks and 2 days).
	d.Series[0].Start = d.From

	var leads, restores []time.Duration
	for _, dep := range deps {
		if dep.Tier != tier || !dep.Time.After(d.From) || dep.Time.After(now) {
			continue
		}
		// Bucket n-1-k holds the deployments made k to k+1 bucket sizes ago.
		bi := min(max(n-1-int(now.Sub(dep.Time)/d.BucketSize), 0), n-1)
		b := &d.Series[bi]

		if dep.Result == ResultSuperseded {
			continue
		}
		if dep.Trigger == TriggerRollback {
			d.Rollbacks++
			b.Rollbacks++
			continue
		}
		d.Deployments++
		switch {
		case dep.Failed():
			d.Failed++
			b.Failed++
			failedAt := orTime(dep.ResultAt, dep.Time)
			if !dep.RestoredAt.IsZero() {
				d.Restored++
				restores = append(restores, max(0, dep.RestoredAt.Sub(failedAt)))
			} else {
				d.Unrestored++
			}
		case dep.Result == ResultSucceeded:
			d.Succeeded++
			b.Succeeded++
			if !dep.LeadStart.IsZero() {
				leads = append(leads, max(0, orTime(dep.ResultAt, dep.Time).Sub(dep.LeadStart)))
			}
		default:
			d.Pending++
			b.Pending++
		}
	}

	if d.HasData() {
		d.DeploymentsPerDay = float64(d.Succeeded) / d.Days()
		d.DeploymentFrequency = FrequencyLevel(d.DeploymentsPerDay)
	}
	if len(leads) > 0 {
		d.LeadTime, d.LeadTimeSamples = median(leads), len(leads)
		d.LeadTimeLevel = LeadTimeLevel(d.LeadTime)
	}
	if decided := d.Succeeded + d.Failed; decided > 0 {
		d.ChangeFailureRate = float64(d.Failed) / float64(decided)
		d.ChangeFailureRateLevel = ChangeFailureLevel(d.ChangeFailureRate)
	}
	if len(restores) > 0 {
		d.TimeToRestore = median(restores)
		d.TimeToRestoreLevel = RestoreLevel(d.TimeToRestore)
	}
	return d
}

// FrequencyLevel rates a deployment frequency (per day): on demand, at
// least daily, is Elite; at least weekly High; at least monthly Medium.
func FrequencyLevel(perDay float64) Level {
	switch {
	case perDay >= 1:
		return LevelElite
	case perDay >= 1.0/7:
		return LevelHigh
	case perDay >= 1.0/30:
		return LevelMedium
	default:
		return LevelLow
	}
}

// LeadTimeLevel rates a lead time for changes: under a day is Elite, under
// a week High, under a month Medium.
func LeadTimeLevel(d time.Duration) Level {
	switch {
	case d < day:
		return LevelElite
	case d < 7*day:
		return LevelHigh
	case d < 30*day:
		return LevelMedium
	default:
		return LevelLow
	}
}

// ChangeFailureLevel rates a change failure rate (0..1): up to 5% is
// Elite, up to 10% High, up to 15% Medium.
func ChangeFailureLevel(rate float64) Level {
	const eps = 1e-9 // 1/20 is exactly 5%
	switch {
	case rate <= 0.05+eps:
		return LevelElite
	case rate <= 0.10+eps:
		return LevelHigh
	case rate <= 0.15+eps:
		return LevelMedium
	default:
		return LevelLow
	}
}

// RestoreLevel rates a time to restore service: under an hour is Elite,
// under a day High, under a week Medium.
func RestoreLevel(d time.Duration) Level {
	switch {
	case d < time.Hour:
		return LevelElite
	case d < day:
		return LevelHigh
	case d < 7*day:
		return LevelMedium
	default:
		return LevelLow
	}
}

// median returns the median of ds (the mean of the two middle values for
// an even count); it sorts ds.
func median(ds []time.Duration) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	slices.Sort(ds)
	m := len(ds) / 2
	if len(ds)%2 == 1 {
		return ds[m]
	}
	return ds[m-1] + (ds[m]-ds[m-1])/2
}

func orTime(t, fallback time.Time) time.Time {
	if t.IsZero() {
		return fallback
	}
	return t
}

// TierRank orders environment tiers from the most to the least
// production-like: prod, staging, dev, then any other.
func TierRank(tier string) int {
	switch tier {
	case "prod", "production":
		return 0
	case "staging", "stage":
		return 1
	case "dev", "development":
		return 2
	default:
		return 3
	}
}
