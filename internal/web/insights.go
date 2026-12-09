package web

import (
	"cmp"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/release"
)

// Route returns the pattern of the route r matches, or "" when none does:
// a bounded name for the request, for metrics labels.
func (s *Server) Route(r *http.Request) string {
	_, pattern := s.mux.Handler(r)
	return pattern
}

// insightsWindows are the windows offered on the Insights page.
var insightsWindows = []struct {
	Value string
	Label string
	Days  int
}{
	{"7d", "Last 7 days", 7},
	{"30d", "Last 30 days", 30},
	{"90d", "Last 90 days", 90},
}

const defaultInsightsWindow = "30d"

type insightsOption struct {
	Value, Label string
	Selected     bool
}

type insightsPage struct {
	navPage
	// Available is false when release management is not running.
	Available bool
	Err       error
	// HasHistory reports whether any deployment was ever recorded.
	HasHistory bool

	Tiers   []insightsOption
	Windows []insightsOption
	Tier    string
	Window  string // e.g. "30d"
	Days    int
	// WindowLabel names the window in a sentence: "last 30 days".
	WindowLabel string

	DORA   release.DORA
	Tiles  []doraTile
	Chart  barChart
	Recent []deploymentRow
	// RecentMore counts the deployments in the window not listed.
	RecentMore int
	// Triggers counts the deployments of the window by trigger.
	Triggers []triggerCount
}

type triggerCount struct {
	Trigger string
	Label   string
	Count   int
}

// doraTile is one DORA metric as a stat tile.
type doraTile struct {
	Label   string
	Value   string // "—" without data
	Unit    string
	Level   release.Level
	LevelCl string
	Detail  string // how it was measured
	Bands   string // what each level takes
	// Delta compares with the window before; DeltaCl colors it by whether
	// the change is an improvement.
	Delta   string
	DeltaCl string
}

type deploymentRow struct {
	release.Deployment
	ResultCl  string
	TriggerCl string
	LeadTime  string
	// RestoredIn, for a failed deployment that was restored, is how long
	// the failure lasted.
	RestoredIn string
	DrawerURL  string
}

var levelClasses = map[release.Level]string{
	release.LevelElite:  "bg-emerald-50 text-emerald-700 ring-emerald-600/20 dark:bg-emerald-500/10 dark:text-emerald-300 dark:ring-emerald-500/25",
	release.LevelHigh:   "bg-sky-50 text-sky-700 ring-sky-600/20 dark:bg-sky-500/10 dark:text-sky-300 dark:ring-sky-500/25",
	release.LevelMedium: "bg-amber-50 text-amber-800 ring-amber-600/25 dark:bg-amber-500/10 dark:text-amber-300 dark:ring-amber-500/25",
	release.LevelLow:    "bg-red-50 text-red-700 ring-red-600/20 dark:bg-red-500/10 dark:text-red-300 dark:ring-red-500/25",
}

var deploymentResultClasses = map[string]string{
	release.ResultSucceeded:  "bg-emerald-50 text-emerald-700 ring-emerald-600/20 dark:bg-emerald-500/10 dark:text-emerald-300 dark:ring-emerald-500/25",
	release.ResultFailed:     "bg-red-50 text-red-700 ring-red-600/20 dark:bg-red-500/10 dark:text-red-300 dark:ring-red-500/25",
	release.ResultRolledBack: "bg-orange-50 text-orange-700 ring-orange-600/20 dark:bg-orange-500/10 dark:text-orange-300 dark:ring-orange-500/25",
	release.ResultPending:    "bg-amber-50 text-amber-800 ring-amber-600/25 dark:bg-amber-500/10 dark:text-amber-300 dark:ring-amber-500/25",
}

var triggerClasses = map[string]string{
	release.TriggerRollback: "bg-orange-50 text-orange-700 ring-orange-600/20 dark:bg-orange-500/10 dark:text-orange-300 dark:ring-orange-500/25",
}

const neutralBadge = "bg-slate-100 text-slate-600 ring-slate-500/20 dark:bg-slate-800 dark:text-slate-300 dark:ring-slate-400/20"

const maxRecentDeployments = 50

func (s *Server) handleInsights(w http.ResponseWriter, r *http.Request) {
	p := insightsPage{navPage: s.buildNav(r, "insights")}
	q := r.URL.Query()

	p.Window = defaultInsightsWindow
	for _, iw := range insightsWindows {
		if q.Get("window") == iw.Value {
			p.Window = iw.Value
		}
	}
	for _, iw := range insightsWindows {
		if iw.Value == p.Window {
			p.Days, p.WindowLabel = iw.Days, strings.ToLower(iw.Label)
		}
		p.Windows = append(p.Windows, insightsOption{Value: iw.Value, Label: iw.Label, Selected: iw.Value == p.Window})
	}

	rel := s.opts.Release
	if rel == nil || rel.History == nil {
		s.render(w, http.StatusOK, "insights-page", p)
		return
	}
	p.Available = true
	deps, err := rel.History.List(r.Context())
	if err != nil {
		p.Err = err
		s.render(w, http.StatusOK, "insights-page", p)
		return
	}
	p.HasHistory = len(deps) > 0

	// Tiers: those of the clusters and of the history, most production-like first.
	seen := map[string]bool{}
	var tiers []string
	addTier := func(t string) {
		if t != "" && !seen[t] {
			seen[t] = true
			tiers = append(tiers, t)
		}
	}
	for _, ci := range p.Clusters {
		addTier(ci.Tier)
	}
	for _, d := range deps {
		addTier(d.Tier)
	}
	slices.SortStableFunc(tiers, func(a, b string) int { return cmp.Compare(release.TierRank(a), release.TierRank(b)) })
	if len(tiers) > 0 {
		p.Tier = tiers[0]
	}
	if t := q.Get("tier"); seen[t] {
		p.Tier = t
	}
	for _, t := range tiers {
		p.Tiers = append(p.Tiers, insightsOption{Value: t, Label: t, Selected: t == p.Tier})
	}

	window := time.Duration(p.Days) * 24 * time.Hour
	t := now()
	p.DORA = release.ComputeDORA(deps, p.Tier, window, t)
	prev := release.ComputeDORA(deps, p.Tier, window, t.Add(-window))
	p.Tiles = doraTiles(p.DORA, prev, "the "+p.WindowLabel)
	p.Chart = deploymentsChart(p.DORA)

	p.Triggers = []triggerCount{
		{Trigger: release.TriggerManual, Label: "Manual"},
		{Trigger: release.TriggerApproval, Label: "Approved request"},
		{Trigger: release.TriggerAuto, Label: "Auto-promotion"},
		{Trigger: release.TriggerRollback, Label: "Rollback"},
	}
	for _, d := range deps {
		if d.Tier != p.Tier || !d.Time.After(p.DORA.From) || d.Time.After(t) {
			continue
		}
		for i := range p.Triggers {
			if p.Triggers[i].Trigger == d.Trigger {
				p.Triggers[i].Count++
			}
		}
		if len(p.Recent) == maxRecentDeployments {
			p.RecentMore++
			continue
		}
		row := deploymentRow{
			Deployment: d,
			ResultCl:   cmp.Or(deploymentResultClasses[d.Result], neutralBadge),
			TriggerCl:  cmp.Or(triggerClasses[d.Trigger], neutralBadge),
		}
		if d.Trigger != release.TriggerRollback && !d.LeadStart.IsZero() {
			end := d.ResultAt
			if end.IsZero() || d.Result != release.ResultSucceeded {
				end = d.Time
			}
			row.LeadTime = humanDuration(max(0, end.Sub(d.LeadStart)))
		}
		if d.Failed() && !d.RestoredAt.IsZero() {
			failedAt := d.ResultAt
			if failedAt.IsZero() {
				failedAt = d.Time
			}
			row.RestoredIn = humanDuration(max(0, d.RestoredAt.Sub(failedAt)))
		}
		if s.opts.Clusters != nil && d.KindID != "" {
			if _, ok := s.opts.Clusters.Get(d.Cluster); ok {
				row.DrawerURL = "/objects/" + url.PathEscape(d.KindID) + "/" + url.PathEscape(d.Namespace) + "/" +
					url.PathEscape(d.Name) + "?cluster=" + url.QueryEscape(d.Cluster)
			}
		}
		p.Recent = append(p.Recent, row)
	}
	s.render(w, http.StatusOK, "insights-page", p)
}

// doraTiles renders the four DORA metrics of d, compared with prev.
func doraTiles(d, prev release.DORA, window string) []doraTile {
	tiles := make([]doraTile, 0, 4)

	freq := doraTile{Label: "Deployment frequency", Value: "—", Level: d.DeploymentFrequency,
		Bands: "Elite: on demand (daily or more) · High: weekly · Medium: monthly"}
	if d.HasData() {
		days := frequencyDays(d.DeploymentsPerDay)
		freq.Value, freq.Unit = trimFloat(d.DeploymentsPerDay*days), frequencyUnits[days]
		freq.Detail = fmt.Sprintf("%d successful deployment%s in %s", d.Succeeded, plural(d.Succeeded), window)
		if prev.HasData() {
			// The change is given in the unit of the value.
			freq.Delta, freq.DeltaCl = delta(d.DeploymentsPerDay-prev.DeploymentsPerDay, true, func(v float64) string {
				return trimFloat(math.Abs(v)*days) + " " + freq.Unit
			})
		}
	} else {
		freq.Detail = "No deployments in " + window
	}
	tiles = append(tiles, freq)

	lead := doraTile{Label: "Lead time for changes", Value: "—", Level: d.LeadTimeLevel,
		Bands: "Elite: < 1 day · High: < 1 week · Medium: < 1 month"}
	if d.LeadTimeSamples > 0 {
		lead.Value = humanDuration(d.LeadTime)
		lead.Unit = "median"
		lead.Detail = fmt.Sprintf("First seen in the fleet → verified here, over %d deployment%s", d.LeadTimeSamples, plural(d.LeadTimeSamples))
		if prev.LeadTimeSamples > 0 {
			lead.Delta, lead.DeltaCl = delta((d.LeadTime - prev.LeadTime).Seconds(), false, func(v float64) string {
				return humanDuration(time.Duration(math.Abs(v)) * time.Second)
			})
		}
	} else {
		lead.Detail = "No successful deployment with a known first-seen time"
	}
	tiles = append(tiles, lead)

	cfr := doraTile{Label: "Change failure rate", Value: "—", Level: d.ChangeFailureRateLevel,
		Bands: "Elite: ≤ 5% · High: ≤ 10% · Medium: ≤ 15%"}
	if decided := d.Succeeded + d.Failed; decided > 0 {
		cfr.Value = strconv.FormatFloat(d.ChangeFailureRate*100, 'f', percentDigits(d.ChangeFailureRate), 64) + "%"
		cfr.Detail = fmt.Sprintf("%d of %d deployment%s failed", d.Failed, decided, plural(decided))
		if d.Pending > 0 {
			cfr.Detail += fmt.Sprintf(" · %d being verified", d.Pending)
		}
		if prev.Succeeded+prev.Failed > 0 {
			cfr.Delta, cfr.DeltaCl = delta((d.ChangeFailureRate-prev.ChangeFailureRate)*100, false, func(v float64) string {
				return strconv.FormatFloat(math.Abs(v), 'f', 0, 64) + " pts"
			})
		}
	} else {
		cfr.Detail = "No deployment outcome known in " + window
	}
	tiles = append(tiles, cfr)

	ttr := doraTile{Label: "Time to restore service", Value: "—", Level: d.TimeToRestoreLevel,
		Bands: "Elite: < 1 hour · High: < 1 day · Medium: < 1 week"}
	switch {
	case d.Restored > 0:
		ttr.Value = humanDuration(d.TimeToRestore)
		ttr.Unit = "median"
		ttr.Detail = fmt.Sprintf("%d failure%s restored", d.Restored, plural(d.Restored))
		if d.Unrestored > 0 {
			ttr.Detail += fmt.Sprintf(" · %d not yet", d.Unrestored)
		}
		if prev.Restored > 0 {
			ttr.Delta, ttr.DeltaCl = delta((d.TimeToRestore - prev.TimeToRestore).Seconds(), false, func(v float64) string {
				return humanDuration(time.Duration(math.Abs(v)) * time.Second)
			})
		}
	case d.Unrestored > 0:
		ttr.Detail = fmt.Sprintf("%d failure%s not restored yet", d.Unrestored, plural(d.Unrestored))
	default:
		ttr.Detail = "No failed deployments in " + window
	}
	tiles = append(tiles, ttr)

	for i := range tiles {
		tiles[i].LevelCl = levelClasses[tiles[i].Level]
	}
	return tiles
}

// delta describes a change v against the window before: "▲ 2h vs previous".
func delta(v float64, upIsGood bool, format func(float64) string) (string, string) {
	const eps = 1e-9
	if math.Abs(v) < eps {
		return "No change vs previous period", "text-slate-500 dark:text-slate-400"
	}
	arrow, good := "▲", v > 0
	if v < 0 {
		arrow = "▼"
	}
	if !upIsGood {
		good = !good
	}
	cl := "text-red-700 dark:text-red-400"
	if good {
		cl = "text-emerald-700 dark:text-emerald-400"
	}
	return arrow + " " + format(v) + " vs previous period", cl
}

var frequencyUnits = map[float64]string{1: "per day", 7: "per week", 30: "per month"}

// frequencyDays picks the most readable period, in days, to give a
// deployment frequency in: day, week or month.
func frequencyDays(perDay float64) float64 {
	switch {
	case perDay >= 1:
		return 1
	case perDay >= 1.0/7:
		return 7
	default:
		return 30
	}
}

func trimFloat(v float64) string {
	if v >= 10 || v == math.Trunc(v) {
		return strconv.FormatFloat(math.Round(v), 'f', 0, 64)
	}
	return strconv.FormatFloat(v, 'f', 1, 64)
}

func percentDigits(rate float64) int {
	if rate == 0 || rate*100 >= 10 {
		return 0
	}
	return 1
}

// humanDuration renders a duration for people: "45m", "5h 20m", "3.2 days".
func humanDuration(d time.Duration) string {
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 48*time.Hour:
		h, m := int(d.Hours()), int(d.Minutes())%60
		if m == 0 || h >= 10 {
			return fmt.Sprintf("%dh", int(math.Round(d.Hours())))
		}
		return fmt.Sprintf("%dh %dm", h, m)
	default:
		return trimFloat(d.Hours()/24) + " days"
	}
}

func plural(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

// barChart is a stacked column chart of deployments over time, drawn as
// server-side SVG: geometry here, styling by classes in the template.
type barChart struct {
	Width, Height       int
	Left, Right, Bottom float64 // plot area edges
	Top                 float64
	PlotHeight          float64
	CenterX, CenterY    float64
	Bars                []chartBar
	Ticks               []chartTick
	Max                 int
	BucketLabel         string // "day" or "week"
	HasPending          bool
	Empty               bool
}

type chartBar struct {
	X, W   float64 // column
	BandX  float64 // hit area
	BandW  float64
	Label  string // x-axis label; "" to skip
	LabelX float64
	Title  string // tooltip
	Segs   []chartSeg
	Bucket release.Bucket
	Range  string
}

type chartSeg struct {
	Path  string
	Class string // fill class by result
}

type chartTick struct {
	Y     float64
	Label string
}

const (
	segSucceeded = "fill-[#257de0] dark:fill-[#338ced]"
	segFailed    = "fill-[#dc3c3d]"
	segPending   = "fill-[#fbb315]"
)

// deploymentsChart lays out the deployment series of d as stacked columns:
// succeeded at the baseline, failed and pending on top, with a 2px surface
// gap between segments and a rounded data end.
func deploymentsChart(d release.DORA) barChart {
	c := barChart{Width: 960, Height: 260, Left: 36, Right: 952, Top: 12, Bottom: 232, BucketLabel: "week"}
	if d.BucketSize < 7*24*time.Hour {
		c.BucketLabel = "day"
	}
	c.PlotHeight = c.Bottom - c.Top
	c.CenterX, c.CenterY = (c.Left+c.Right)/2, c.Top+c.PlotHeight/2
	maxTotal := 0
	for _, b := range d.Series {
		maxTotal = max(maxTotal, b.Total())
		c.HasPending = c.HasPending || b.Pending > 0
	}
	c.Empty = maxTotal == 0
	c.Max, c.Ticks = niceTicks(maxTotal, c.Top, c.Bottom)

	n := len(d.Series)
	if n == 0 {
		return c
	}
	band := (c.Right - c.Left) / float64(n)
	barW := math.Min(24, band*0.62)
	// Label at most ~8 columns so the dates never collide.
	every := max(1, int(math.Ceil(float64(n)/8)))
	scale := (c.Bottom - c.Top) / float64(c.Max)

	for i, b := range d.Series {
		x := c.Left + band*float64(i) + (band-barW)/2
		bar := chartBar{X: x, W: barW, BandX: c.Left + band*float64(i), BandW: band, Bucket: b}
		if (n-1-i)%every == 0 {
			bar.Label = bucketLabel(b, d.BucketSize)
			bar.LabelX = x + barW/2
		}
		bar.Range = bucketRange(b, d.BucketSize)
		bar.Title = fmt.Sprintf("%s: %d deployment%s (%d succeeded, %d failed", bar.Range, b.Total(), plural(b.Total()), b.Succeeded, b.Failed)
		if b.Pending > 0 {
			bar.Title += fmt.Sprintf(", %d being verified", b.Pending)
		}
		bar.Title += ")"
		if b.Rollbacks > 0 {
			bar.Title += fmt.Sprintf(" · %d rollback%s", b.Rollbacks, plural(b.Rollbacks))
		}

		segs := []struct {
			n  int
			cl string
		}{{b.Succeeded, segSucceeded}, {b.Failed, segFailed}, {b.Pending, segPending}}
		y := c.Bottom
		last := -1
		for j, s := range segs {
			if s.n > 0 {
				last = j
			}
		}
		first := true
		for j, s := range segs {
			if s.n == 0 {
				continue
			}
			h := float64(s.n) * scale
			top := y - h
			bottom := y
			if !first {
				bottom -= 2 // surface gap
			}
			if bottom-top < 1 {
				top = bottom - 1
			}
			bar.Segs = append(bar.Segs, chartSeg{Path: columnPath(x, top, barW, bottom-top, j == last), Class: s.cl})
			y = top
			first = false
		}
		c.Bars = append(c.Bars, bar)
	}
	return c
}

// columnPath draws a column from bottom up, its top corners rounded (4px)
// when it is the data end, square otherwise.
func columnPath(x, y, w, h float64, rounded bool) string {
	r := 0.0
	if rounded {
		r = math.Min(4, math.Min(w/2, h))
	}
	f := func(v float64) string { return strconv.FormatFloat(v, 'f', 2, 64) }
	if r == 0 {
		return fmt.Sprintf("M%s %sh%sv%sh-%sZ", f(x), f(y+h), f(w), f(-h), f(w))
	}
	return fmt.Sprintf("M%s %sV%sQ%s %s %s %sH%sQ%s %s %s %sV%sZ",
		f(x), f(y+h), f(y+r), f(x), f(y), f(x+r), f(y), f(x+w-r), f(x+w), f(y), f(x+w), f(y+r), f(y+h))
}

// niceTicks returns a rounded axis maximum for v and 3-5 gridline ticks.
func niceTicks(v int, top, bottom float64) (int, []chartTick) {
	step := 1
	for _, s := range []int{1, 2, 5, 10, 20, 25, 50, 100, 200, 500, 1000} {
		step = s
		if v <= s*4 {
			break
		}
	}
	maxV := step * max(1, int(math.Ceil(float64(v)/float64(step))))
	if maxV < 4 && step == 1 {
		maxV = 4
	}
	var ticks []chartTick
	for t := 0; t <= maxV; t += step {
		y := bottom - (bottom-top)*float64(t)/float64(maxV)
		ticks = append(ticks, chartTick{Y: y, Label: strconv.Itoa(t)})
	}
	return maxV, ticks
}

func bucketLabel(b release.Bucket, size time.Duration) string {
	if size < 7*24*time.Hour {
		return b.End.Format("Jan 2")
	}
	return b.Start.Add(time.Minute).Format("Jan 2")
}

func bucketRange(b release.Bucket, size time.Duration) string {
	if size < 7*24*time.Hour {
		return b.Start.UTC().Format("Jan 2 15:04") + " – " + b.End.UTC().Format("Jan 2 15:04 UTC")
	}
	return b.Start.UTC().Format("Jan 2") + " – " + b.End.UTC().Format("Jan 2")
}
