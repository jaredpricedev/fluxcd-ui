package web

import (
	"cmp"
	"context"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
)

// The release timeline draws each app's pipeline against time: a row per
// stage cluster with the builds it ran, how each release into it went, what
// the next build waits for now and, dashed, when it can be released. All of
// it comes from what the release controller records (deployments,
// rollouts, requests, blocks, the builds it saw) and from live status, and
// the projection from the same gate the controller releases by.

type tlWindow struct {
	Name string
	Dur  time.Duration
	Tick time.Duration
}

var tlWindows = []tlWindow{
	{"30m", 30 * time.Minute, 5 * time.Minute},
	{"1h", time.Hour, 10 * time.Minute},
	{"3h", 3 * time.Hour, 30 * time.Minute},
	{"12h", 12 * time.Hour, 2 * time.Hour},
	{"24h", 24 * time.Hour, 4 * time.Hour},
	{"7d", 7 * 24 * time.Hour, 24 * time.Hour},
}

// tlFuture is the share of the window drawn after now, for projections.
const tlFuture = 0.22

func tlWindowFor(name string) tlWindow {
	for _, w := range tlWindows {
		if w.Name == name {
			return w
		}
	}
	return tlWindows[1]
}

type timeline struct {
	Window          tlWindow
	Windows         []tlWindow
	Start, End, Now time.Time
	NowPct          float64
	Ticks           []tlTick
	Apps            []*tlApp
	// Others are the apps outside any pipeline: nothing moves them.
	Others []*tlApp
	// Selected is the app (lane ID) the inspector opens on.
	Selected string
	// Next is the soonest projected release.
	Next *whyView
	// Events are the audit entries of the apps on the timeline, newest first.
	Events    []tlEvent
	EventApp  string
	EventApps []string

	data *tlData
}

type tlTick struct {
	Pct   float64
	Label string
}

type tlApp struct {
	*lane
	// Win and Q keep the timeline's window on the app's links.
	Win  string
	Q    template.URL
	Rows []*tlRow
	// Why says what the app waits for, when something does.
	Why *whyView
}

type tlRow struct {
	Stage *laneStage
	// Role is backup or primary in a freeze-gate pipeline, else the tier.
	Role   string
	Tracks [][]tlSpan
	Marks  []tlSpan
	Bands  []tlSpan
	// since is when the cluster began running its current build.
	since time.Time
}

// ObjectURL opens the stage's object in the drawer.
func (r *tlRow) ObjectURL(row promote.MatrixRow) string {
	c := r.Stage.Cell
	return "/objects/" + row.KindID + "/" + row.Namespace + "/" + row.ObjectName(c) + "?cluster=" + url.QueryEscape(c.Cluster)
}

type tlSpan struct {
	Left, Width float64
	// Tone is one of: ok, past, active, wait, fail, held, muted, frozen.
	Tone  string
	Icon  string
	Label string
	Sub   string
	Title string
	// Progress is the share done (0-100) of a span that runs past now.
	Progress  float64
	Projected bool
	from, to  time.Time
}

// tlEvent is an audit entry with the app it concerns.
type tlEvent struct {
	audit.Entry
	App string
}

func (tl *timeline) pct(t time.Time) float64 {
	p := float64(t.Sub(tl.Start)) / float64(tl.End.Sub(tl.Start)) * 100
	return min(100, max(0, p))
}

// place positions a span, and reports whether any of it is in the window.
func (tl *timeline) place(s *tlSpan) bool {
	if s.to.Before(s.from) || !s.to.After(tl.Start) && s.to != s.from || s.from.After(tl.End) {
		return false
	}
	if s.from == s.to && (s.from.Before(tl.Start) || s.from.After(tl.End)) {
		return false
	}
	s.Left = tl.pct(s.from)
	s.Width = tl.pct(s.to) - s.Left
	if s.from != s.to {
		s.Width = max(s.Width, 0.4)
	}
	return true
}

// clock prints a time on the window's scale.
func (tl *timeline) clock(t time.Time) string {
	if tl.Window.Dur > 24*time.Hour {
		return t.UTC().Format("Mon 15:04")
	}
	return t.UTC().Format("15:04")
}

func (tl *timeline) between(from, to time.Time) string {
	return tl.clock(from) + "–" + tl.clock(to)
}

// Query keeps the window on links that change the selection. It is a
// template.URL so that html/template does not escape its = and &.
func (tl *timeline) Query(lane string) template.URL {
	v := url.Values{}
	v.Set("window", tl.Window.Name)
	if lane != "" {
		v.Set("lane", lane)
	}
	if tl.EventApp != "" {
		v.Set("log", tl.EventApp)
	}
	return template.URL(v.Encode()) //nolint:gosec // url.Values.Encode escapes every value
}

// LogQuery is the query that filters the event log to app ("" for all).
func (tl *timeline) LogQuery(app string) template.URL {
	v := url.Values{}
	v.Set("window", tl.Window.Name)
	if app != "" {
		v.Set("log", app)
	}
	return template.URL(v.Encode()) //nolint:gosec // url.Values.Encode escapes every value
}

// tlData is what the controller recorded, loaded once per timeline.
type tlData struct {
	deps     map[string][]release.Deployment // object|cluster, oldest first
	byObject map[string][]release.Deployment // object, newest first
	rollouts map[string]release.Rollout
	blocked  map[string][]release.Block
	windows  []release.WindowStatus
	freezes  map[string]cluster.FreezeState
	// observed is when each version of each object was first seen, loaded
	// on first use.
	observed     map[string]map[string]time.Time
	observedRead bool
	requests     []requestView
}

func (s *Server) loadTimelineData(ctx context.Context, rel *release.Service, m *promote.Matrix, requests []requestView) *tlData {
	d := &tlData{
		deps:     map[string][]release.Deployment{},
		byObject: map[string][]release.Deployment{},
		rollouts: map[string]release.Rollout{},
		freezes:  map[string]cluster.FreezeState{},
		requests: requests,
	}
	for _, ci := range m.Clusters {
		d.freezes[ci.Name] = ci.Freeze
	}
	if rel == nil {
		return d
	}
	deps, _ := rel.History.List(ctx) // newest first
	for _, dep := range deps {
		d.byObject[dep.Object()] = append(d.byObject[dep.Object()], dep)
	}
	for i := len(deps) - 1; i >= 0; i-- {
		k := deps[i].Object() + "|" + deps[i].Cluster
		d.deps[k] = append(d.deps[k], deps[i])
	}
	ros, _ := rel.Rollouts.List(ctx)
	for _, ro := range ros {
		d.rollouts[ro.ID] = ro
	}
	d.blocked, _ = rel.Rollouts.Blocked(ctx)
	d.windows = rel.Windows(ctx)
	return d
}

func (d *tlData) observedFor(ctx context.Context, rel *release.Service, obj string) map[string]time.Time {
	if !d.observedRead && rel != nil {
		d.observed, d.observedRead = rel.History.Observed(ctx), true
	}
	return d.observed[obj]
}

// verifying is the rollout verifying a release into a stage, if any.
func (d *tlData) verifying(objKey, clusterName string) *release.Rollout {
	for _, ro := range d.rollouts {
		if ro.Active() && ro.Object() == objKey && ro.Cluster == clusterName {
			return &ro
		}
	}
	return nil
}

// openRequest is the open request into a stage, if any.
func (d *tlData) openRequest(objKey, clusterName string) *requestView {
	for i := range d.requests {
		rq := &d.requests[i]
		if rq.Status.Open() && rq.KindID+"/"+rq.Namespace+"/"+rq.Name == objKey && rq.To == clusterName {
			return rq
		}
	}
	return nil
}

// buildTimeline draws the page's lanes against the window the request asks
// for.
func (s *Server) buildTimeline(r *http.Request, pp *promotionsPage) *timeline {
	ctx := r.Context()
	rel := s.opts.Release
	q := r.URL.Query()
	now := time.Now().UTC()
	if rel != nil {
		now = rel.Now().UTC()
	}
	w := tlWindowFor(q.Get("window"))
	tl := &timeline{Window: w, Windows: tlWindows, Now: now, EventApp: q.Get("log")}
	tl.End = now.Add(time.Duration(float64(w.Dur) * tlFuture))
	tl.Start = tl.End.Add(-w.Dur)
	tl.NowPct = tl.pct(now)
	for t := tl.Start.Truncate(w.Tick).Add(w.Tick); t.Before(tl.End); t = t.Add(w.Tick) {
		label := t.Format("15:04")
		if w.Tick >= 24*time.Hour {
			label = t.Format("Mon 02")
		} else if t.Hour() == 0 && t.Minute() == 0 {
			label = t.Format("Mon")
		}
		tick := tlTick{Pct: tl.pct(t), Label: label}
		if d := tick.Pct - tl.NowPct; d > -6 && d < 6 {
			tick.Label = "" // the now label sits there
		}
		tl.Ticks = append(tl.Ticks, tick)
	}

	d := s.loadTimelineData(ctx, rel, pp.Matrix, pp.Requests)
	tl.data = d
	for _, g := range pp.Groups {
		for _, l := range g.Lanes {
			a := &tlApp{lane: l, Win: w.Name, Q: tl.Query(l.ID)}
			if l.InFlight && rel != nil {
				a.Why = s.whyFor(r, l, d, now)
				a.Status, a.Tone = a.Why.Status, a.Why.Tone
			}
			s.drawApp(ctx, tl, a, d)
			if g.Pipeline == nil {
				tl.Others = append(tl.Others, a)
				continue
			}
			tl.Apps = append(tl.Apps, a)
			if a.Why != nil && !a.Why.ETA.IsZero() && (tl.Next == nil || a.Why.ETA.Before(tl.Next.ETA)) {
				tl.Next = a.Why
			}
		}
	}
	tl.Selected = q.Get("lane")
	if tl.app(tl.Selected) == nil {
		tl.Selected = ""
		for _, a := range slices.Concat(tl.Apps, tl.Others) {
			if a.InFlight {
				tl.Selected = a.ID
				break
			}
		}
		if tl.Selected == "" && len(tl.Apps) > 0 {
			tl.Selected = tl.Apps[0].ID
		}
	}
	tl.Events, tl.EventApps = s.timelineEvents(slices.Concat(tl.Apps, tl.Others), tl.EventApp)
	return tl
}

func (tl *timeline) app(id string) *tlApp {
	for _, a := range slices.Concat(tl.Apps, tl.Others) {
		if a.ID == id {
			return a
		}
	}
	return nil
}

// SelectedApp is the app the inspector opens on.
func (tl *timeline) SelectedApp() *tlApp { return tl.app(tl.Selected) }

// stageRole names what a stage is to its pipeline.
func stageRole(l *lane, i int) string {
	if l.ProvingCluster != "" {
		if i == 0 {
			return "proving"
		}
		return "protected"
	}
	st := l.Stages[i]
	if st.Stage != nil && st.Stage.Mode == release.ModeFreezeGate {
		return "primary"
	}
	if i+1 < len(l.Stages) {
		if next := l.Stages[i+1].Stage; next != nil && next.Mode == release.ModeFreezeGate {
			return "backup"
		}
	}
	return st.Info.Tier
}

// tlWaiting reports whether a transition is a version waiting to move.
func tlWaiting(t *laneTransition, c promote.Cell) bool {
	switch t.Kind {
	case "soak", "auto", "promote", "approval-needed", "awaiting", "held", "frozen":
		return true
	case "blocked":
		return c.Blocked == "" // held because the backup fails
	}
	return false
}

func (s *Server) drawApp(ctx context.Context, tl *timeline, a *tlApp, d *tlData) {
	l := a.lane
	for i := range l.Stages {
		st := &l.Stages[i]
		c := st.Cell
		row := &tlRow{Stage: st, Role: stageRole(l, i)}
		a.Rows = append(a.Rows, row)
		row.Bands = tlFreezeBands(tl, c.Cluster, d)
		if !c.Present {
			continue
		}
		objKey := l.Row.ObjectKey(c)
		var base []tlSpan
		base, row.since = s.tlRuns(ctx, tl, l, i, d)
		var over []tlSpan
		for _, dep := range d.deps[objKey+"|"+c.Cluster] {
			if sp, ok := tlDeploySpan(tl, dep, d.rollouts); ok {
				over = append(over, sp)
			}
		}
		if i+1 < len(l.Stages) {
			if sp, ok := tlSoakSpan(tl, l.Stages[i+1]); ok {
				over = append(over, sp)
			}
		}
		if ro := d.verifying(objKey, c.Cluster); ro != nil {
			// What it ran before the release, it ran until the release.
			for k := range base {
				if base[k].from.Before(ro.Started) {
					base[k].to = minTime(base[k].to, ro.Started)
				}
			}
		} else if t := st.Transition; t != nil && tlWaiting(t, c) {
			over = append(over, s.tlWaitSpans(ctx, tl, a, i, d)...)
			if a.Why != nil && a.Why.To == c.Cluster {
				// What it runs now, it runs until the release drawn after now.
				for k := range base {
					base[k].to = minTime(base[k].to, tl.Now)
				}
				base = slices.DeleteFunc(base, func(b tlSpan) bool { return !b.to.After(b.from) })
			}
		}
		for _, b := range d.blocked[objKey] {
			if b.Cluster != c.Cluster {
				continue
			}
			mk := tlSpan{Tone: "fail", Icon: "ban", Label: tlLabel(b.Version, b.Digest, b.Label) + " blocked",
				Title: b.Reason, from: b.Time, to: b.Time}
			if tl.place(&mk) {
				row.Marks = append(row.Marks, mk)
			}
		}
		row.Tracks = tl.layout(base, over)
	}
}

// tlLabel shortens what people read for a build: its version and, for a
// tag that holds builds one after another, the digest.
func tlLabel(version, digest, label string) string {
	v := cmp.Or(label, version)
	if at := strings.Index(v, "@"); at > 0 {
		v = v[:at]
	}
	if digest != "" {
		return v + " · " + shortHex(digest)
	}
	return v
}

func shortHex(digest string) string {
	_, hex, ok := strings.Cut(digest, ":")
	if !ok {
		hex = digest
	}
	return hex[:min(len(hex), 7)]
}

type tlChange struct {
	at              time.Time
	version, digest string
	label           string
}

func (c tlChange) same(o tlChange) bool {
	return c.version == o.version && (c.digest == o.digest || c.digest == "" || o.digest == "")
}

// tlRuns draws the builds a stage ran, one span each, from the
// deployments made into it, the builds the controller saw it run (where its
// version is its own: the first stage, or a tag only it uses) and when its
// source fetched what it runs now.
func (s *Server) tlRuns(ctx context.Context, tl *timeline, l *lane, i int, d *tlData) ([]tlSpan, time.Time) {
	st := l.Stages[i]
	c := st.Cell
	objKey := l.Row.ObjectKey(c)
	var ch []tlChange
	for _, dep := range d.deps[objKey+"|"+c.Cluster] {
		// A release runs from when it arrived; one that has not (or never
		// did) changed nothing the cluster runs.
		at := dep.Time
		if ro, ok := d.rollouts[dep.ID]; ok {
			at = ro.ArrivedAt
		} else if dep.Failed() {
			continue
		}
		if at.IsZero() {
			continue
		}
		ch = append(ch, tlChange{at: at, version: dep.Version, digest: dep.Digest, label: dep.Label})
	}
	own := i == 0
	if !own {
		own = true
		for j, o := range l.Stages {
			if j != i && o.Cell.Present && o.Cell.Version == c.Version {
				own = false
			}
		}
	}
	if own {
		for key, at := range d.observedFor(ctx, s.opts.Release, l.Row.Key) {
			v, dig, _ := strings.Cut(key, "@")
			if v == c.Version {
				ch = append(ch, tlChange{at: at, version: v, digest: dig})
			}
		}
	}
	cur := tlChange{version: c.Version, digest: c.Digest, label: c.Label, at: s.fetchedAt(ctx, l.Row, c)}
	if !cur.at.IsZero() {
		ch = append(ch, cur)
	}
	slices.SortStableFunc(ch, func(a, b tlChange) int { return a.at.Compare(b.at) })
	var runs []tlChange
	for _, x := range ch {
		if n := len(runs); n > 0 && runs[n-1].same(x) {
			continue
		}
		runs = append(runs, x)
	}
	if n := len(runs); n == 0 || !runs[n-1].same(cur) {
		// When it began running what it runs now is not known.
		cur.at = tl.Now
		runs = append(runs, cur)
	}
	var out []tlSpan
	for k, x := range runs {
		to := tl.End
		if k+1 < len(runs) {
			to = runs[k+1].at
		}
		sp := tlSpan{from: x.at, to: to, Tone: "past", Label: tlLabel(x.version, x.digest, x.label)}
		sp.Sub = tl.between(x.at, to)
		sp.Title = fmt.Sprintf("%s ran %s from %s", c.Cluster, sp.Label, timestamp(x.at))
		if l.Row.KindID == "ocirepositories" {
			sp.Title = fmt.Sprintf("%s fetched %s at %s", c.Cluster, sp.Label, timestamp(x.at))
		}
		if k == len(runs)-1 {
			sp.Sub = "since " + tl.clock(x.at)
			if l.Row.KindID != "ocirepositories" {
				sp.Title = fmt.Sprintf("%s runs %s since %s", c.Cluster, sp.Label, timestamp(x.at))
			}
			switch {
			case c.State == flux.StateFailed:
				sp.Tone, sp.Icon, sp.Label = "fail", "x", "Failing on "+sp.Label
			case c.GateHeld:
				sp.Tone, sp.Icon, sp.Label = "held", "lock", "Held on "+sp.Label
			case l.Row.KindID == "ocirepositories":
				sp.Tone, sp.Icon, sp.Label = "muted", "change", "Fetched "+sp.Label
			default:
				sp.Tone, sp.Icon, sp.Label = "ok", "check", "Runs "+sp.Label
			}
		}
		out = append(out, sp)
	}
	return out, runs[len(runs)-1].at
}

// fetchedAt is when an OCIRepository last fetched what it runs.
func (s *Server) fetchedAt(ctx context.Context, row promote.MatrixRow, c promote.Cell) time.Time {
	if row.KindID != "ocirepositories" || s.opts.Clusters == nil {
		return time.Time{}
	}
	cl, ok := s.opts.Clusters.Get(c.Cluster)
	if !ok || cl.Store == nil {
		return time.Time{}
	}
	info, err := cl.Store.OCIRepo(ctx, row.Namespace, row.ObjectName(c))
	if err != nil || info.Digest != c.Digest {
		return time.Time{}
	}
	return info.LastUpdateTime
}

// tlDeploySpan draws a release into a stage and its verification.
func tlDeploySpan(tl *timeline, dep release.Deployment, rollouts map[string]release.Rollout) (tlSpan, bool) {
	lbl := tlLabel(dep.Version, dep.Digest, dep.Label)
	sp := tlSpan{from: dep.Time, Icon: "deploy"}
	how := dep.Trigger
	if dep.By != "" {
		how += ", by " + dep.By
	}
	ro, ok := rollouts[dep.ID]
	if !ok {
		sp.to = cmp.Or(dep.ResultAt, dep.Time)
		sp.Label, sp.Tone = "Released "+lbl, "ok"
		if dep.Failed() {
			sp.Tone, sp.Icon = "fail", "x"
		}
		sp.Title = fmt.Sprintf("%s released to %s (%s): %s", lbl, dep.Cluster, how, dep.Message)
		sp.Sub = tl.between(sp.from, sp.to)
		return sp, true
	}
	sp.to = ro.Finished
	switch ro.Phase {
	case release.PhaseVerifying:
		end := ro.Deadline()
		if !ro.HealthySince.IsZero() {
			end = ro.HealthySince.Add(ro.HealthyFor)
		}
		sp.to = maxTime(end, tl.Now.Add(time.Second))
		if total := sp.to.Sub(sp.from); total > 0 {
			sp.Progress = min(100, float64(tl.Now.Sub(sp.from))/float64(total)*100)
		}
		sp.Tone, sp.Icon, sp.Label = "active", "pulse", "Verifying "+lbl
	case release.PhaseSucceeded:
		sp.Tone, sp.Icon, sp.Label = "ok", "check", "Verified "+lbl
	case release.PhaseFailed:
		sp.Tone, sp.Icon, sp.Label = "fail", "x", "Failed "+lbl
	case release.PhaseRolledBack:
		sp.Tone, sp.Icon, sp.Label = "fail", "x", "Failed "+lbl+", rolled back"
	case release.PhaseSuperseded:
		sp.Tone, sp.Icon, sp.Label = "muted", "change", "Superseded "+lbl
		if strings.Contains(ro.Message, "fetch timed out") {
			sp.Label = "No new build fetched"
		}
	}
	if ro.RollbackOf != "" {
		sp.Icon, sp.Label = "rollback", "Rollback to "+lbl
		if ro.Phase == release.PhaseFailed {
			sp.Label = "Rollback failed • " + lbl
		}
		if ro.Phase == release.PhaseSucceeded {
			sp.Tone, sp.Label = "wait", "Rolled back to "+lbl
		}
	}
	if sp.to.IsZero() {
		sp.to = tl.Now
	}
	sp.Sub = tl.between(sp.from, sp.to)
	sp.Title = fmt.Sprintf("%s → %s (%s): %s", lbl, dep.Cluster, how, cmp.Or(ro.Message, ro.Phase))
	return sp, true
}

// tlSoakSpan draws the soak a waiting version needs in the stage before
// next.
func tlSoakSpan(tl *timeline, next laneStage) (tlSpan, bool) {
	t := next.Transition
	if t == nil || !t.HealthyKnown || t.SoakDur <= 0 || t.Healthy <= 0 || !tlWaiting(t, next.Cell) {
		return tlSpan{}, false
	}
	from := tl.Now.Add(-t.Healthy)
	sp := tlSpan{from: from, to: from.Add(t.SoakDur), Icon: "clock"}
	sp.Title = fmt.Sprintf("Healthy since %s; %s needs %s first", timestamp(from), next.Info.Name, release.FormatDuration(t.SoakDur))
	if t.Healthy >= t.SoakDur {
		sp.Tone, sp.Label = "ok", "Soaked "+release.FormatDuration(t.SoakDur)
	} else {
		sp.Tone, sp.Label = "active", "Soak "+formatSoakProgress(t.Healthy, t.SoakDur)
		sp.Progress = float64(t.Healthy) / float64(t.SoakDur) * 100
	}
	sp.Sub = tl.between(sp.from, sp.to)
	return sp, true
}

// tlWaitSpans draws what a stage's next version has waited for so far and,
// dashed, when it can be released and verified.
func (s *Server) tlWaitSpans(ctx context.Context, tl *timeline, a *tlApp, i int, d *tlData) []tlSpan {
	l := a.lane
	st := l.Stages[i]
	c := st.Cell
	t := st.Transition
	objKey := l.Row.ObjectKey(c)
	var since time.Time
	if rel := s.opts.Release; rel != nil && c.GatePendingDigest != "" {
		if dig, at := rel.GatePending(ctx, objKey, c.Cluster); dig == c.GatePendingDigest {
			since = at
		}
	}
	if since.IsZero() && i > 0 && len(a.Rows) >= i {
		since = a.Rows[i-1].since // when the stage before got the version
	}
	tone, icon := "wait", "clock"
	switch t.Kind {
	case "soak", "auto":
		tone = "active"
	case "frozen":
		tone, icon = "frozen", "snow"
	case "blocked":
		tone, icon = "fail", "ban"
	case "held":
		icon = "lock"
	}
	var out []tlSpan
	add := func(from, to time.Time, tone, icon, label, title string) {
		if from.IsZero() || !to.After(from) {
			return
		}
		out = append(out, tlSpan{from: from, to: to, Tone: tone, Icon: icon, Label: label, Title: title, Sub: tl.between(from, to)})
	}
	waitTitle := cmp.Or(t.Detail, t.Label)
	if rq := d.openRequest(objKey, c.Cluster); rq != nil {
		add(since, rq.Created, tone, icon, t.Label, waitTitle)
		approved := time.Time{}
		if n := rq.MinApprovals; n > 0 && len(rq.Approvals) >= n {
			approved = rq.Approvals[n-1].Time
		}
		label := fmt.Sprintf("Approval %d/%d", len(rq.Approvals), rq.MinApprovals)
		title := "Requested by " + rq.RequestedBy
		if approved.IsZero() {
			add(rq.Created, tl.Now, "wait", "user", label, title)
		} else {
			add(rq.Created, approved, "ok", "user", label, title+", approved by "+strings.Join(rq.ApprovedBy(), ", "))
			add(approved, tl.Now, "active", "clock", "Approved · "+cmp.Or(rq.Waiting, "releasing"), cmp.Or(rq.Waiting, "Approved"))
		}
	} else {
		add(since, tl.Now, tone, icon, t.Label, waitTitle)
	}
	why := a.Why
	if why == nil || why.To != c.Cluster {
		return out
	}
	if why.ETA.IsZero() {
		if why.NoETA != "" {
			sp := tlSpan{from: tl.Now, to: tl.End, Tone: "wait", Icon: "clock", Projected: true, Label: "No release time yet", Title: why.NoETA}
			out = append(out, sp)
		}
		return out
	}
	eta := maxTime(why.ETA, tl.Now)
	if eta.Sub(tl.Now) > time.Second {
		label := "Release ≈ " + tl.clock(eta)
		if why.ETANote != "" {
			label += " " + why.ETANote
		}
		out = append(out, tlSpan{from: tl.Now, to: eta, Tone: "held", Icon: "unlock", Projected: true, Label: label,
			Title: "Earliest release " + timestamp(eta) + " " + why.ETANote, Sub: tl.between(tl.Now, eta)})
	}
	if why.VerifyDur > 0 {
		end := eta.Add(why.VerifyDur)
		out = append(out, tlSpan{from: eta, to: end, Tone: "held", Icon: "pulse", Projected: true,
			Label: "Verify " + release.FormatDuration(why.VerifyDur), Title: "Then healthy in " + c.Cluster + " for " + release.FormatDuration(why.VerifyDur),
			Sub: tl.between(eta, end)})
	}
	return out
}

// tlFreezeBands shades when a cluster is frozen: a freeze now, and its
// freeze windows' current or next occurrence.
func tlFreezeBands(tl *timeline, clusterName string, d *tlData) []tlSpan {
	var out []tlSpan
	fz := d.freezes[clusterName]
	if fz.Active && fz.Window == "" {
		to := fz.ExpiresAt
		if to.IsZero() {
			to = tl.End
		}
		sp := tlSpan{from: cmp.Or(fz.Since, tl.Start), to: to, Tone: "frozen", Label: "❄ Frozen",
			Title: "Frozen by " + fz.By + ": " + fz.Reason}
		if tl.place(&sp) {
			out = append(out, sp)
		}
	}
	for _, w := range d.windows {
		if !slices.Contains(w.Clusters, clusterName) || w.Start.IsZero() || slices.Contains(w.Suppressed, clusterName) {
			continue
		}
		sp := tlSpan{from: w.Start, to: w.End, Tone: "frozen", Label: "❄ " + w.Window.Name,
			Title: "Freeze window " + w.Window.Name + ": " + timestamp(w.Start) + " to " + timestamp(w.End)}
		if tl.place(&sp) {
			out = append(out, sp)
		}
	}
	return out
}

// layout puts a row's spans on tracks: the builds it ran underneath, with
// what happened on top of them, and anything overlapping that on a track
// of its own.
func (tl *timeline) layout(base, over []tlSpan) [][]tlSpan {
	slices.SortStableFunc(over, func(a, b tlSpan) int { return a.from.Compare(b.from) })
	overlaps := func(track []tlSpan, s tlSpan) bool {
		for _, o := range track {
			if s.from.Before(o.to) && o.from.Before(s.to) {
				return true
			}
		}
		return false
	}
	var first []tlSpan
	var extra [][]tlSpan
	for _, o := range over {
		if !overlaps(first, o) {
			first = append(first, o)
			continue
		}
		placed := false
		for k := range extra {
			if !overlaps(extra[k], o) {
				extra[k] = append(extra[k], o)
				placed = true
				break
			}
		}
		if !placed {
			extra = append(extra, []tlSpan{o})
		}
	}
	painted := base
	for _, o := range first {
		var next []tlSpan
		for _, b := range painted {
			if !b.to.After(o.from) || !o.to.After(b.from) {
				next = append(next, b)
				continue
			}
			if b.from.Before(o.from) {
				left := b
				left.to = o.from
				left.Sub = ""
				next = append(next, left)
			}
			if b.to.After(o.to) {
				right := b
				right.from = o.to
				right.Sub = ""
				next = append(next, right)
			}
		}
		painted = append(next, o)
	}
	slices.SortStableFunc(painted, func(a, b tlSpan) int { return a.from.Compare(b.from) })
	tracks := [][]tlSpan{tl.placeAll(painted)}
	for _, x := range extra {
		if p := tl.placeAll(x); len(p) > 0 {
			tracks = append(tracks, p)
		}
	}
	return tracks
}

func (tl *timeline) placeAll(spans []tlSpan) []tlSpan {
	var out []tlSpan
	for _, s := range spans {
		if s.from == s.to {
			continue
		}
		if tl.place(&s) {
			out = append(out, s)
		}
	}
	return out
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// timelineEvents are the audit entries about the timeline's apps and the
// clusters they run in, newest first.
func (s *Server) timelineEvents(apps []*tlApp, only string) ([]tlEvent, []string) {
	byName := map[string]string{}
	clusters := map[string]bool{}
	var names []string
	for _, a := range apps {
		names = append(names, a.App)
		for _, n := range append([]string{a.Name}, a.Paired...) {
			byName[a.Row.Namespace+"/"+n] = a.App
		}
		for _, st := range a.Stages {
			clusters[st.Info.Name] = true
		}
	}
	slices.Sort(names)
	names = slices.Compact(names)
	if s.opts.Audit == nil {
		return nil, names
	}
	var out []tlEvent
	for _, e := range s.opts.Audit.List("", 2000) {
		app := ""
		for obj, a := range byName {
			if strings.Contains(e.Target+" ", " "+obj+" ") {
				app = a
				break
			}
		}
		if app == "" && !(clusters[e.Cluster] && (e.Action == "freeze" || e.Action == "unfreeze")) {
			continue
		}
		if only != "" && app != only {
			continue
		}
		out = append(out, tlEvent{Entry: e, App: app})
		if len(out) == 40 {
			break
		}
	}
	return out, names
}

// inspectorView is the inspector beside the timeline: what the selected
// app waits for.
type inspectorView struct {
	*whyView
	Selected *tlApp
	// OOB is set when it comes with a refresh of the timeline, to replace
	// the one beside it.
	OOB bool
}

func (s *Server) inspector(r *http.Request, tl *timeline) *inspectorView {
	a := tl.SelectedApp()
	if a == nil || s.opts.Release == nil {
		return nil
	}
	w := a.Why
	if w == nil {
		w = s.whyFor(r, a.lane, tl.data, tl.Now)
	}
	return &inspectorView{whyView: w, Selected: a}
}

// Tone classes for spans on the timeline: what ran (past), what runs now
// (ok, held, fail), what moves (active), what waits on someone (wait) and
// freezes.
var tlToneClasses = map[string]string{
	"ok":     "bg-emerald-500/12 text-emerald-900 ring-emerald-600/35 dark:bg-emerald-500/15 dark:text-emerald-100 dark:ring-emerald-400/35",
	"past":   "bg-slate-100/80 text-slate-500 ring-slate-300/70 dark:bg-slate-800/50 dark:text-slate-400 dark:ring-slate-700/80",
	"active": "bg-sky-500/12 text-sky-900 ring-sky-600/35 dark:bg-sky-500/15 dark:text-sky-100 dark:ring-sky-400/40",
	"wait":   "bg-amber-400/20 text-amber-900 ring-amber-500/50 dark:bg-amber-500/15 dark:text-amber-100 dark:ring-amber-400/45",
	"fail":   "bg-red-500/12 text-red-900 ring-red-600/40 dark:bg-red-500/15 dark:text-red-100 dark:ring-red-400/50",
	"held":   "bg-violet-500/12 text-violet-900 ring-violet-600/35 dark:bg-violet-500/15 dark:text-violet-100 dark:ring-violet-400/40",
	"muted":  "bg-slate-200/60 text-slate-600 ring-slate-300 dark:bg-slate-700/40 dark:text-slate-300 dark:ring-slate-600",
	"frozen": "bg-cyan-400/15 text-cyan-900 ring-cyan-500/40 dark:bg-cyan-400/10 dark:text-cyan-100 dark:ring-cyan-400/40",
}

// tlTextClasses color a projected span, which is drawn dashed.
var tlTextClasses = map[string]string{
	"ok":     "text-emerald-700 dark:text-emerald-300",
	"active": "text-sky-700 dark:text-sky-300",
	"wait":   "text-amber-700 dark:text-amber-300",
	"held":   "text-violet-700 dark:text-violet-300",
	"fail":   "text-red-700 dark:text-red-300",
}

// tlFillClasses color the done part of a span (an SVG rect).
var tlFillClasses = map[string]string{
	"ok":     "fill-emerald-500/20",
	"active": "fill-sky-500/25 dark:fill-sky-400/25",
	"wait":   "fill-amber-500/25",
	"held":   "fill-violet-500/20",
}

// whyStepClasses color a step's marker by its state.
var whyStepClasses = map[string]string{
	"done":    "bg-emerald-500 text-white",
	"now":     "bg-amber-400 text-amber-950 ring-4 ring-amber-400/25",
	"todo":    "bg-slate-200 text-slate-500 dark:bg-slate-700 dark:text-slate-300",
	"blocked": "bg-red-500 text-white",
}

var whyStepIcons = map[string]string{"done": "check", "now": "clock", "todo": "arrow", "blocked": "x"}
