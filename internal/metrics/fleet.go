package metrics

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
)

// DORAWindow is the window of the DORA gauges.
const DORAWindow = 30 * 24 * time.Hour

var (
	resourcesDesc = prometheus.NewDesc(namespace+"_resources",
		"Flux objects by cluster, kind and reconciliation state, as cached by fluxcd-ui. Kinds whose cache has not synced are left out.",
		[]string{"cluster", "tier", "kind", "state"}, nil)
	connectedDesc = prometheus.NewDesc(namespace+"_cluster_connected",
		"1 when fluxcd-ui is connected to the cluster.",
		[]string{"cluster", "tier"}, nil)
	frozenDesc = prometheus.NewDesc(namespace+"_cluster_frozen",
		"1 while a deployment freeze is active on the cluster.",
		[]string{"cluster", "tier"}, nil)
	requestsDesc = prometheus.NewDesc(namespace+"_promotion_requests",
		"Promotion requests kept (requests are pruned 30 days after they are decided), by status.",
		[]string{"status"}, nil)
	deploymentsDesc = prometheus.NewDesc(namespace+"_deployments_total",
		"Deployments in the recorded deployment history, by target cluster, trigger and result. "+
			"Recomputed from the history at each scrape: it behaves as a counter, except that it drops "+
			"when the oldest records are trimmed or a deployment's result changes (pending to succeeded).",
		[]string{"cluster", "tier", "trigger", "result"}, nil)
	doraFrequencyDesc = prometheus.NewDesc(namespace+"_dora_deployment_frequency_per_day",
		"DORA deployment frequency: successful deployments (rollbacks excluded) into the tier per day, over the last 30 days.",
		[]string{"tier"}, nil)
	doraLeadTimeDesc = prometheus.NewDesc(namespace+"_dora_lead_time_seconds",
		"DORA lead time for changes: median time from a version first being seen in the fleet to it running verified in the tier, over the last 30 days.",
		[]string{"tier"}, nil)
	doraFailureDesc = prometheus.NewDesc(namespace+"_dora_change_failure_ratio",
		"DORA change failure rate: failed / decided deployments (rollbacks and pending excluded) into the tier, over the last 30 days.",
		[]string{"tier"}, nil)
	doraRestoreDesc = prometheus.NewDesc(namespace+"_dora_time_to_restore_seconds",
		"DORA time to restore service: median time from a failed deployment to its restoration in the tier, over the last 30 days.",
		[]string{"tier"}, nil)
	scrapeErrorsDesc = prometheus.NewDesc(namespace+"_scrape_errors",
		"Errors reading a source of these metrics during this scrape, by source.",
		[]string{"source"}, nil)
)

// requestStatuses are emitted even when no request has them, so that
// alerts can rely on the series existing.
var requestStatuses = []release.RequestStatus{
	release.RequestPending, release.RequestApproved, release.RequestRejected, release.RequestCancelled,
	release.RequestExpired, release.RequestSuperseded, release.RequestExecuted, release.RequestFailed,
}

var fluxStates = []flux.State{
	flux.StateReady, flux.StateFailed, flux.StateProgressing, flux.StateSuspended, flux.StateStatic, flux.StateUnknown,
}

// fleetCollector computes the fleet metrics at scrape time from the cluster
// caches and the release records. Everything it reads is in memory or in
// one state record, so a scrape is cheap.
type fleetCollector struct {
	mgr *cluster.Manager
	rel *release.Service
	log *slog.Logger
	now func() time.Time
}

func (c *fleetCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{
		resourcesDesc, connectedDesc, frozenDesc, requestsDesc, deploymentsDesc,
		doraFrequencyDesc, doraLeadTimeDesc, doraFailureDesc, doraRestoreDesc, scrapeErrorsDesc,
	} {
		ch <- d
	}
}

func (c *fleetCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tiers := map[string]bool{}
	for _, info := range c.mgr.Clusters() {
		tiers[info.Tier] = true
		ch <- prometheus.MustNewConstMetric(connectedDesc, prometheus.GaugeValue, b2f(info.Connected), info.Name, info.Tier)
		ch <- prometheus.MustNewConstMetric(frozenDesc, prometheus.GaugeValue, b2f(info.Freeze.Active), info.Name, info.Tier)
		c.collectResources(ctx, ch, info)
	}
	if c.rel == nil {
		return
	}

	reqErr := 0.0
	if c.rel.Requests != nil {
		counts := map[release.RequestStatus]int{}
		if reqs, err := c.rel.Requests.List(ctx); err != nil {
			reqErr = 1
			c.log.Warn("metrics: listing promotion requests", "err", err)
		} else {
			for _, r := range reqs {
				counts[r.Status]++
			}
			for _, st := range requestStatuses {
				ch <- prometheus.MustNewConstMetric(requestsDesc, prometheus.GaugeValue, float64(counts[st]), string(st))
			}
		}
	}
	ch <- prometheus.MustNewConstMetric(scrapeErrorsDesc, prometheus.GaugeValue, reqErr, "requests")

	if c.rel.History == nil {
		return
	}
	deps, err := c.rel.History.List(ctx)
	ch <- prometheus.MustNewConstMetric(scrapeErrorsDesc, prometheus.GaugeValue, b2f(err != nil), "history")
	if err != nil {
		c.log.Warn("metrics: listing the deployment history", "err", err)
		return
	}
	type key struct{ cluster, tier, trigger, result string }
	counts := map[key]int{}
	for _, d := range deps {
		counts[key{d.Cluster, d.Tier, d.Trigger, d.Result}]++
		tiers[d.Tier] = true
	}
	for k, n := range counts {
		ch <- prometheus.MustNewConstMetric(deploymentsDesc, prometheus.GaugeValue, float64(n), k.cluster, k.tier, k.trigger, k.result)
	}

	now := c.now()
	for tier := range tiers {
		if tier == "" {
			continue
		}
		d := release.ComputeDORA(deps, tier, DORAWindow, now)
		ch <- prometheus.MustNewConstMetric(doraFrequencyDesc, prometheus.GaugeValue, d.DeploymentsPerDay, tier)
		if d.LeadTimeSamples > 0 {
			ch <- prometheus.MustNewConstMetric(doraLeadTimeDesc, prometheus.GaugeValue, d.LeadTime.Seconds(), tier)
		}
		if d.ChangeFailureRateLevel != release.LevelNone {
			ch <- prometheus.MustNewConstMetric(doraFailureDesc, prometheus.GaugeValue, d.ChangeFailureRate, tier)
		}
		if d.Restored > 0 {
			ch <- prometheus.MustNewConstMetric(doraRestoreDesc, prometheus.GaugeValue, d.TimeToRestore.Seconds(), tier)
		}
	}
}

// collectResources counts the cached Kustomizations, HelmReleases and
// sources of a cluster by state.
func (c *fleetCollector) collectResources(ctx context.Context, ch chan<- prometheus.Metric, info cluster.Info) {
	cl, ok := c.mgr.Get(info.Name)
	if !ok || cl.Store == nil {
		return
	}
	for _, k := range flux.KindsByCategory(flux.CategoryDelivery, flux.CategorySources) {
		if ks := cl.Store.State(k.ID); !ks.Installed || !ks.Synced {
			continue
		}
		rows, err := cl.Store.List(ctx, k)
		if err != nil {
			continue
		}
		counts := map[flux.State]int{}
		for _, r := range rows {
			counts[r.Status.State]++
		}
		states := slices.Clone(fluxStates)
		for st := range counts {
			if !slices.Contains(states, st) {
				states = append(states, st)
			}
		}
		kind := cmp.Or(k.GVK.Kind, k.ID)
		for _, st := range states {
			ch <- prometheus.MustNewConstMetric(resourcesDesc, prometheus.GaugeValue, float64(counts[st]), info.Name, info.Tier, kind, string(st))
		}
	}
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
