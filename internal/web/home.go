package web

import (
	"cmp"
	"encoding/json"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// sparkBar is one day of the deployments sparkline.
type sparkBar struct {
	Day    time.Time
	Total  int
	Failed int
	Y, H   int // the bar in a 32-high viewBox
}

// homeData is the fleet home: the state of every management cluster and
// what runs on its workload clusters, what needs a person, what is moving
// through the pipelines, and what just happened.
type homeData struct {
	Fleet          *fleet
	Flow           []*lane // in-flight releases
	InFlight       int
	Lanes          int
	Attention      []attentionCard
	FailureCluster string // sole management cluster with failing objects, if any
	HistoryError   bool
	Activity       []activityItem
	OpenReqs       int
	MyApprovals    int
	Deploys        int
	Failed         int
	Spark          []sparkBar
	LeadTime       string
	FailRate       string
	DORATier       string
	Freezes        int
	NextWindow     *release.WindowStatus
	Actions        bool
	Generated      time.Time
}

type homePage struct {
	navPage
	homeData
}

func (s *Server) buildHome(r *http.Request) homeData {
	r = r.WithContext(store.WithPassCache(r.Context()))
	ctx := r.Context()
	f := s.buildFleetWithControllers(ctx)
	m := s.buildMatrix(r)
	lanes := s.buildLanes(r, m, f)
	h := homeData{Fleet: f, Actions: s.opts.Actions, Generated: time.Now()}
	for _, group := range s.groupLanes(lanes) {
		for _, l := range group.Lanes {
			h.Lanes++
			if l.InFlight {
				h.InFlight++
			}
		}
	}
	h.Flow = lanesInFlight(lanes, 6)

	var reqs []requestView
	if rel := s.opts.Release; rel != nil {
		reqs = s.requestViews(r, rel)
		for _, rq := range reqs {
			if rq.Status == release.RequestPending {
				h.OpenReqs++
				if rq.CanApprove {
					h.MyApprovals++
				}
			}
		}
		for _, w := range rel.Windows(ctx) {
			if !w.Active && w.Start.After(time.Now()) {
				h.NextWindow = &w
				break
			}
		}
		if rel.History != nil {
			deps, err := rel.History.List(ctx)
			h.HistoryError = err != nil
			if err == nil {
				h.deployStats(deps)
			}
		}
	}
	failingClusters := 0
	for _, c := range f.Clusters {
		if c.Info.Freeze.Active {
			h.Freezes++
		}
		if c.Health.Failed > 0 {
			failingClusters++
			h.FailureCluster = c.Info.Name
		}
	}
	if failingClusters > 1 {
		h.FailureCluster = "" // Show the whole fleet instead of picking one.
	}
	h.Attention = s.attention(r, f, lanes, reqs)
	h.Activity = s.activity(ctx, f, 14)
	return h
}

func (h *homeData) deployStats(deps []release.Deployment) {
	now := h.Generated
	start := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location()).AddDate(0, 0, -6)
	h.Spark = make([]sparkBar, 7)
	for i := range h.Spark {
		h.Spark[i].Day = start.AddDate(0, 0, i)
	}
	tier := ""
	for _, d := range deps {
		if d.Time.After(now) || d.Result == release.ResultSuperseded || d.Trigger == release.TriggerRollback {
			continue
		}
		// Lower ranks are closer to production. Break ties consistently.
		rank := cmp.Compare(release.TierRank(d.Tier), release.TierRank(tier))
		if d.Tier != "" && (tier == "" || cmp.Or(rank, cmp.Compare(d.Tier, tier)) < 0) {
			tier = d.Tier
		}
		if d.Time.Before(start) {
			continue
		}
		// Calendar days can span 23 or 25 hours in the server's time zone.
		i := len(h.Spark) - 1
		for i > 0 && d.Time.Before(h.Spark[i].Day) {
			i--
		}
		h.Spark[i].Total++
		h.Deploys++
		if d.Failed() {
			h.Spark[i].Failed++
			h.Failed++
		}
	}
	top := 1
	for _, b := range h.Spark {
		top = max(top, b.Total)
	}
	for i := range h.Spark {
		b := &h.Spark[i]
		b.H = max(1, b.Total*30/top)
		b.Y = 32 - b.H
	}
	// Lead time and change failure rate of the most production-like tier.
	if tier == "" {
		return
	}
	d := release.ComputeDORA(deps, tier, now.Sub(start)+time.Nanosecond, now)
	h.DORATier = tier
	if d.LeadTimeSamples > 0 {
		h.LeadTime = humanDuration(d.LeadTime)
	}
	if d.Succeeded+d.Failed > 0 {
		h.FailRate = trimFloat(d.ChangeFailureRate*100) + "%"
	}
}

// handleHome serves the fleet home. Links to the old overview (search,
// namespace or status filters, an object to inspect) open the resource
// explorer it moved to.
func (s *Server) handleHome(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	for _, k := range []string{"q", "ns", "status", "inspect"} {
		if q.Has(k) {
			s.handleIndex(w, r)
			return
		}
	}
	s.render(w, http.StatusOK, "home-page", homePage{navPage: s.buildNav(r, "home"), homeData: s.buildHome(r)})
}

// handleHomeFragment re-renders the home's live part on changes.
func (s *Server) handleHomeFragment(w http.ResponseWriter, r *http.Request) {
	s.render(w, http.StatusOK, "home-body", s.buildHome(r))
}

// --- Apps ---

type appsPage struct {
	navPage
	Fleet        *fleet
	Apps         []*fleetApp
	Query        string
	Health       string // "", failing, progressing, suspended, drift
	Layer        string // "", apps, platform
	Target       string
	Targets      []string
	ClusterNames []string
	Counts       map[string]int
}

func (s *Server) handleApps(w http.ResponseWriter, r *http.Request) {
	r = r.WithContext(store.WithPassCache(r.Context()))
	ctx := r.Context()
	f := s.buildFleet(ctx)
	m := s.buildMatrix(r)
	lanes := s.buildLanes(r, m, f)
	for _, a := range f.Apps {
		a.Lane = laneFor(lanes, a.Key)
	}
	q := r.URL.Query()
	p := appsPage{
		navPage: s.buildNav(r, "apps"),
		Fleet:   f,
		Query:   strings.TrimSpace(q.Get("q")),
		Health:  q.Get("health"),
		Layer:   q.Get("layer"),
		Target:  q.Get("target"),
		Counts:  map[string]int{},
	}
	targets := map[string]bool{}
	for _, c := range f.Clusters {
		p.ClusterNames = append(p.ClusterNames, c.Info.Name)
		for _, t := range c.Targets {
			if len(t.Apps) > 0 {
				targets[t.Name] = true
			}
		}
	}
	p.Targets = slices.Sorted(mapsKeys(targets))
	needle := strings.ToLower(p.Query)
	for _, a := range f.Apps {
		if needle != "" && !strings.Contains(a.Search(), needle) {
			continue
		}
		if p.Target != "" && !a.runsOn(p.Target) {
			continue
		}
		layerOK := p.Layer == "" || (p.Layer == "platform") == a.Platform
		if layerOK {
			p.Counts["all"]++
			switch {
			case a.Health.Failed > 0:
				p.Counts["failing"]++
			case a.Health.Progressing > 0:
				p.Counts["progressing"]++
			}
			if a.Health.Suspended > 0 {
				p.Counts["suspended"]++
			}
			if a.Drift() {
				p.Counts["drift"]++
			}
			if a.Lane != nil && a.Lane.InFlight {
				p.Counts["inflight"]++
			}
		}
		if !layerOK || !a.matchHealth(p.Health) {
			continue
		}
		p.Apps = append(p.Apps, a)
	}
	s.render(w, http.StatusOK, "apps-page", p)
}

func (a *fleetApp) runsOn(target string) bool {
	for _, d := range a.Deployments {
		if d.TargetName == target || d.Local && d.Cluster == target {
			return true
		}
	}
	return false
}

func (a *fleetApp) matchHealth(h string) bool {
	switch h {
	case "failing":
		return a.Health.Failed > 0
	case "progressing":
		return a.Health.Progressing > 0 && a.Health.Failed == 0
	case "suspended":
		return a.Health.Suspended > 0
	case "drift":
		return a.Drift()
	case "inflight":
		return a.Lane != nil && a.Lane.InFlight
	}
	return true
}

// appPage is one app across the fleet.
type appPage struct {
	Checked time.Time
	Trace   activity
	navPage
	App        *fleetApp
	Lane       *lane
	Lanes      []*lane // every promotable object of the app
	History    []release.Deployment
	Events     []appEvent
	CanPromote bool
	Actions    bool
}

type appEvent struct {
	store.Event
	Cluster string
}

func (s *Server) handleApp(w http.ResponseWriter, r *http.Request) {
	r = r.WithContext(store.WithPassCache(r.Context()))
	ctx := r.Context()
	key, _ := url.PathUnescape(r.PathValue("app"))
	f := s.buildFleet(ctx)
	a, ok := f.App(key)
	if !ok {
		http.NotFound(w, r)
		return
	}
	names := map[string]bool{}
	for _, d := range a.Deployments {
		names[d.KindID+"/"+d.Namespace+"/"+d.Name] = true
		if d.SourceName != "" {
			names[kindIDOf(d.SourceKind)+"/"+d.SourceNS+"/"+d.SourceName] = true
		}
	}
	m := s.buildMatrix(r)
	if m != nil && len(m.Rows) > 0 {
		filtered := *m
		filtered.Rows = nil
		for _, row := range m.Rows {
			if names[row.Key] || f.namer.key(row.Name) == a.Key {
				filtered.Rows = append(filtered.Rows, row)
			}
		}
		m = &filtered
	}
	lanes := s.buildLanes(r, m, f)
	p := appPage{navPage: s.buildNav(r, "apps"), App: a, Actions: s.opts.Actions}
	p.Lane = laneFor(lanes, a.Key)
	for _, l := range primaryLanes(lanes) {
		if l.App == a.Key {
			p.Lanes = append(p.Lanes, l)
		}
	}
	ref := store.ObjectRef{Kind: "OCIRepository", Namespace: "flux-system"}
	p.CanPromote = s.opts.Actions && s.allowed(r, authz.VerbPromote, ref)
	if rel := s.opts.Release; rel != nil && rel.History != nil {
		deps, _ := rel.History.List(ctx)
		// Newest first, as History.List returns them.
		for _, d := range deps {
			if names[d.Object()] {
				p.History = append(p.History, d)
			}
			if len(p.History) == 25 {
				break
			}
		}
	}
	for _, src := range s.fleetSources() {
		if src.Backend == nil {
			continue
		}
		var refs []store.ObjectRef
		for _, d := range a.Deployments {
			if d.Cluster != src.Info.Name {
				continue
			}
			refs = append(refs, store.ObjectRef{Kind: d.Kind, Namespace: d.Namespace, Name: d.Name})
			if d.SourceName != "" {
				refs = append(refs, store.ObjectRef{Kind: d.SourceKind, Namespace: d.SourceNS, Name: d.SourceName})
			}
		}
		if len(refs) == 0 {
			continue
		}
		for _, ev := range src.Backend.Events(ctx, refs...) {
			p.Events = append(p.Events, appEvent{Event: ev, Cluster: src.Info.Name})
		}
	}
	slices.SortFunc(p.Events, func(x, y appEvent) int { return y.LastSeen.Compare(x.LastSeen) })
	if len(p.Events) > 20 {
		p.Events = p.Events[:20]
	}
	p.Checked = time.Now().UTC()
	if r.Pattern == "GET /apps/{app}/activity" {
		p.Trace = s.activityFor(ctx, &p)
		view := "activity-page"
		if r.URL.Query().Get("fragment") == "1" {
			view = "activity-content"
		}
		s.render(w, http.StatusOK, view, p)
		return
	}
	view := "app-page"
	if r.URL.Query().Get("fragment") == "1" {
		view = "app-content"
	}
	s.render(w, http.StatusOK, view, p)
}

func kindIDOf(kind string) string {
	for _, k := range flux.Kinds {
		if k.GVK.Kind == kind {
			return k.ID
		}
	}
	return strings.ToLower(kind) + "s"
}

// --- Search for the command palette ---

type paletteApp struct {
	Key     string `json:"key"`
	State   string `json:"state"`
	Version string `json:"version"`
	Where   string `json:"where"`
	URL     string `json:"url"`
}

// paletteApps lists the apps matching q for the command palette.
func (s *Server) paletteApps(r *http.Request, q string, limit int) []paletteApp {
	f := s.buildFleet(r.Context())
	needle := strings.ToLower(strings.TrimSpace(q))
	var out []paletteApp
	for _, a := range f.Apps {
		if needle != "" && !strings.Contains(a.Search(), needle) {
			continue
		}
		where := strings.Join(a.Targets, ", ")
		if where == "" {
			where = "management clusters"
		}
		out = append(out, paletteApp{Key: a.Key, State: string(a.Health.Worst()), Version: cmp.Or(a.Latest(), "—"), Where: where, URL: a.URL()})
		if len(out) == limit {
			break
		}
	}
	return out
}

type paletteCluster struct {
	Name    string `json:"name"`
	Display string `json:"display"`
	Tier    string `json:"tier"`
	State   string `json:"state"`
}

type paletteResult struct {
	Apps     []paletteApp     `json:"apps"`
	Clusters []paletteCluster `json:"clusters"`
	Objects  []searchItem     `json:"objects"`
}

// handlePaletteAPI searches apps, clusters and Flux objects of every
// cluster for the command palette.
func (s *Server) handlePaletteAPI(w http.ResponseWriter, r *http.Request) {
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	res := paletteResult{Apps: s.paletteApps(r, q, 6), Clusters: []paletteCluster{}, Objects: []searchItem{}}
	multi := s.opts.Clusters != nil
	for _, src := range s.fleetSources() {
		ci := src.Info
		if multi && (q == "" || strings.Contains(strings.ToLower(ci.Name+" "+ci.DisplayName+" "+ci.Tier), q)) {
			st := "connected"
			switch {
			case ci.Freeze.Active:
				st = "frozen"
			case !ci.Connected:
				st = "disconnected"
			}
			res.Clusters = append(res.Clusters, paletteCluster{Name: ci.Name, Display: cmp.Or(ci.DisplayName, ci.Name), Tier: ci.Tier, State: st})
		}
		if src.Backend == nil || q == "" {
			continue
		}
		suffix := ""
		if multi {
			suffix = "?cluster=" + url.QueryEscape(ci.Name)
		}
		for _, k := range flux.Kinds {
			if !src.Backend.State(k.ID).Synced || len(res.Objects) >= 30 {
				continue
			}
			rows, err := src.Backend.List(r.Context(), k)
			if err != nil {
				continue
			}
			for _, row := range rows {
				hay := strings.ToLower(k.GVK.Kind + " " + row.Namespace + "/" + row.Name + " " + row.Revision + " " + row.RemoteTarget)
				if !strings.Contains(hay, q) {
					continue
				}
				res.Objects = append(res.Objects, searchItem{
					Cluster: ci.Name, KindID: k.ID, Kind: k.GVK.Kind, Namespace: row.Namespace, Name: row.Name,
					State: string(row.Status.State), Revision: flux.ShortRevision(row.Revision),
					URL: objectPath(k, row.Namespace, row.Name) + suffix,
				})
				if len(res.Objects) >= 30 {
					break
				}
			}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(res)
}
