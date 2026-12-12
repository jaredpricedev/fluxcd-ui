package web

import (
	"cmp"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// A lane is one promotable object (a matrix row) drawn as the path its
// versions take through the fleet: each stage the version it runs, and
// between stages what moves the next version along (an automatic
// promotion after a soak, an approval, a gate, a freeze).

type laneAlert struct {
	FromCluster string
	ToCluster   string
	Version     string
	Digest      string
	Label       string
	Heading     string
	SafeBadge   string
	Reason      string
	Object      string
	CompareURL  string
	CanUnblock  bool
}

type lane struct {
	ID               string // for anchors
	Row              promote.MatrixRow
	Name             string
	App              string // the app it belongs to
	Pipeline         string
	ProvingCluster   string
	ProtectedCluster string
	Stages           []laneStage
	Alerts           []laneAlert
	InFlight         bool
	Status           string // what is happening, in a few words
	Tone             string // ok, active, wait, fail
	// Paired names the objects of other stages when they are named apart
	// (x-2.0.0-dev2 feeding x-2.0.0-dev1).
	Paired []string
}

type laneStage struct {
	Cell       promote.Cell
	Info       cluster.Info
	Stage      *release.Stage // nil when the object follows no pipeline
	Targets    []string       // where the app runs from this cluster
	Transition *laneTransition
}

// Source reports whether the stage is the pipeline's first: versions enter
// the fleet there.
func (s laneStage) Source() bool { return s.Transition == nil }

// laneTransition is how a version gets into a stage from the previous one.
type laneTransition struct {
	// Kind is one of: synced, drift, promote, auto, soak, approval-needed,
	// awaiting, held, idle-gate, frozen, blocked, verifying, absent.
	Kind           string
	Label          string
	Detail         string
	SoakPct        int
	SoakText       string
	SoakElapsedSec int
	SoakTotalSec   int
	PreviewURL     string
	Auto           bool
	Approval       bool
	Gate           bool
	SoakDur        time.Duration
	// Healthy is how long the version has been healthy where it soaks,
	// unclamped (HealthyKnown says whether it could be told).
	Healthy      time.Duration
	HealthyKnown bool
	// Ready reports that the version passed its soak: a promotion now is
	// not refused for it.
	Ready bool
}

// Active reports whether something is moving or waiting on someone.
func (t *laneTransition) Active() bool {
	switch t.Kind {
	case "synced", "drift", "absent", "idle-gate", "solo", "":
		return false
	}
	return true
}

func (s *Server) promotionManager() *cluster.Manager {
	mgr := s.opts.Clusters
	if mgr == nil {
		mgr = cluster.NewManager(s.broker, s.log)
		if st, ok := s.backend.(*store.Store); ok {
			mgr.Add(cluster.ClusterConfig{Name: "default", DisplayName: "Cluster", Tier: "dev"}, st, nil)
		}
	}
	return mgr
}

// buildMatrix builds the promotion matrix, annotated by the release
// pipelines.
func (s *Server) buildMatrix(r *http.Request) *promote.Matrix {
	ociReady := s.opts.OCIPromoter != nil && s.opts.OCIPromoter.Ready()
	gitReady := s.opts.GitPromoter != nil && s.opts.GitPromoter.Ready()
	m := promote.BuildMatrix(r.Context(), s.promotionManager(), ociReady, gitReady)
	if rel := s.opts.Release; rel != nil {
		rel.AnnotateMatrix(r.Context(), m)
	}
	return m
}

func previewURL(row promote.MatrixRow, from, to string) string {
	v := url.Values{}
	v.Set("kind", row.KindID)
	v.Set("ns", row.Namespace)
	v.Set("name", row.Name)
	v.Set("from", from)
	v.Set("to", to)
	return "/promotions/preview?" + v.Encode()
}

// A matrix row may have either shared or environment-specific object names.
// Show one source/target pair per observed protected variant.
type lanePath struct {
	row      promote.MatrixRow
	pipeline *release.Pipeline
	target   string
}

func lanePaths(m *promote.Matrix, rel *release.Service) []lanePath {
	byName := map[string]*release.Pipeline{}
	if rel != nil && rel.Policy != nil {
		for i := range rel.Policy.Pipelines {
			pl := &rel.Policy.Pipelines[i]
			byName[pl.Name] = pl
		}
	}
	var paths []lanePath
	for _, row := range m.Rows {
		start := len(paths)
		var first *release.Pipeline
		for _, c := range row.Cells {
			pl := byName[c.Pipeline]
			if pl == nil {
				continue
			}
			if first == nil {
				first = pl
			}
			if !c.Present || pl.ProvingCluster == "" {
				continue
			}
			if i := pl.StageIndex(c.Cluster); i > 0 {
				pair := *pl
				pair.Stages = []release.Stage{pl.Stages[0], pl.Stages[i]}
				paths = append(paths, lanePath{row, &pair, c.Cluster})
			}
		}
		if len(paths) == start {
			if first != nil && first.ProvingCluster != "" {
				source := *first
				source.Stages = source.Stages[:1]
				first = &source
			}
			paths = append(paths, lanePath{row, first, ""})
		}
	}
	return paths
}

func (l *lane) ProtectionRule() string {
	if l.ProvingCluster == "" {
		return ""
	}
	if l.ProtectedCluster == "" {
		return "GitLab → " + l.ProvingCluster + " · no protected target observed"
	}
	t := l.Stages[1].Transition
	rule := "automatic"
	if t.Approval {
		rule = "approval required"
	}
	if !t.Auto {
		rule = "paused"
	}
	health := "healthy"
	if t.SoakDur > 0 {
		health += " for " + release.FormatDuration(t.SoakDur)
	}
	return l.ProvingCluster + " → " + l.ProtectedCluster + " · " + health + " · " + rule
}

// buildLanes turns the matrix into lanes, in-flight ones first.
func (s *Server) buildLanes(r *http.Request, m *promote.Matrix, f *fleet) []*lane {
	rel := s.opts.Release
	infos := map[string]cluster.Info{}
	for _, ci := range m.Clusters {
		infos[ci.Name] = ci
	}
	idx := indexFleetDeployments(f)
	var lanes []*lane
	var namer *appNamer
	for _, path := range lanePaths(m, rel) {
		row, pl := path.row, path.pipeline
		l := &lane{Row: row, Name: row.Name, ID: row.KindID + "-" + row.Namespace + "-" + row.Name}
		cells := map[string]promote.Cell{}
		for _, c := range row.Cells {
			cells[c.Cluster] = c
		}
		if pl != nil {
			l.Pipeline = pl.Name
			l.ProvingCluster, l.ProtectedCluster = pl.ProvingCluster, path.target
			if path.target != "" {
				l.ID += "--" + path.target
			}
		}
		var order []string
		if pl != nil {
			for _, st := range pl.Stages {
				order = append(order, st.Cluster)
			}
		} else {
			for _, c := range row.Cells {
				order = append(order, c.Cluster)
			}
		}
		appKey := ""
		for i, name := range order {
			c, ok := cells[name]
			if !ok {
				c = promote.Cell{Cluster: name}
			}
			info, ok := infos[name]
			if !ok {
				info = cluster.Info{Name: name, DisplayName: name}
			}
			ls := laneStage{Cell: c, Info: info}
			if c.Object != "" && !slices.Contains(l.Paired, c.Object) {
				l.Paired = append(l.Paired, c.Object)
			}
			if pl != nil {
				ls.Stage = &pl.Stages[i]
			}
			for _, d := range idx.forRow(row, row.ObjectName(c), name) {
				appKey = cmp.Or(appKey, d.App)
				runs := []*appDeployment{d}
				if d.Delivery {
					// Where it delivers to, not the management cluster.
					runs = idx.byApplier[d.Cluster+"|"+d.Namespace+"/"+d.Name]
				}
				for _, r := range runs {
					where := r.TargetName
					if r.Local {
						where = name + " (mgmt)"
					}
					if !slices.Contains(ls.Targets, where) {
						ls.Targets = append(ls.Targets, where)
					}
				}
			}
			if i > 0 {
				ls.Transition = s.transition(r, rel, row, c, ls.Stage, l.Stages)
				if c.GateProblem != "" {
					l.Alerts = append(l.Alerts, laneAlert{ToCluster: c.Cluster, Heading: ls.Transition.Label, Reason: c.GateProblem})
				} else if c.Blocked != "" {
					from := c.PromoteFrom
					if from == "" && len(l.Stages) > 0 {
						from = l.Stages[len(l.Stages)-1].Info.Name
					}
					safeBadge := ""
					if c.RolloutPhase == release.PhaseRolledBack && c.Label != "" {
						safeBadge = c.Cluster + " rolled back to " + c.Label
					}
					canUnblock := s.opts.Actions && s.allowedCtx(authz.WithClusterTier(r.Context(), info.Tier), r, authz.VerbPromote, store.ObjectRef{
						Kind: row.Kind, Namespace: row.Namespace, Name: row.Name,
					})
					cmpURL := fmt.Sprintf("/compare?kind=%s&ns=%s&name=%s&a=%s&b=%s",
						url.QueryEscape(row.KindID), url.QueryEscape(row.Namespace), url.QueryEscape(row.Name),
						url.QueryEscape(from), url.QueryEscape(c.Cluster))
					lbl := cmp.Or(c.PromoteLabel, c.PromoteVer)
					l.Alerts = append(l.Alerts, laneAlert{
						FromCluster: from,
						ToCluster:   c.Cluster,
						Version:     c.PromoteVer,
						Digest:      c.PromoteDig,
						Label:       lbl,
						Heading:     lbl + " blocked from " + c.Cluster,
						SafeBadge:   safeBadge,
						Reason:      c.Blocked,
						Object:      row.Key,
						CompareURL:  cmpURL,
						CanUnblock:  canUnblock,
					})
				} else if c.GateRegistryUnavailable && ls.Transition.Kind == "blocked" {
					l.Alerts = append(l.Alerts, laneAlert{ToCluster: c.Cluster, Heading: ls.Transition.Label, Reason: ls.Transition.Detail})
				} else if c.GateHeld && c.Behind && ls.Transition.Kind == "blocked" {
					from := c.PromoteFrom
					if from == "" && len(l.Stages) > 0 {
						from = l.Stages[len(l.Stages)-1].Info.Name
					}
					safeBadge := ""
					if cur := cmp.Or(c.Label, shortDigestLabel(c.Digest)); cur != "" {
						safeBadge = c.Cluster + " protected on " + cur
					}
					cmpURL := fmt.Sprintf("/compare?kind=%s&ns=%s&name=%s&a=%s&b=%s",
						url.QueryEscape(row.KindID), url.QueryEscape(row.Namespace), url.QueryEscape(row.Name),
						url.QueryEscape(from), url.QueryEscape(c.Cluster))
					reason := cmp.Or(c.StageNote, fmt.Sprintf("Latest build is not healthy in %s; %s remains held.", from, c.Cluster))
					l.Alerts = append(l.Alerts, laneAlert{
						FromCluster: from,
						ToCluster:   c.Cluster,
						Heading:     "Held from " + c.Cluster + " — " + from + " build failing",
						SafeBadge:   safeBadge,
						Reason:      reason,
						CompareURL:  cmpURL,
					})
				}
			}
			l.Stages = append(l.Stages, ls)
		}
		if appKey == "" {
			if namer == nil {
				namer = f.appNamer(s)
			}
			appKey = namer.key(row.Name)
		}
		l.App = appKey
		l.summarize()
		lanes = append(lanes, l)
	}
	slices.SortStableFunc(lanes, func(a, b *lane) int {
		return cmp.Or(boolRank(!a.InFlight, !b.InFlight), boolRank(a.Pipeline == "", b.Pipeline == ""), cmp.Compare(a.Name, b.Name))
	})
	return lanes
}

type deploymentIndex struct {
	byObj     map[string][]*appDeployment
	bySource  map[string][]*appDeployment
	byApplier map[string][]*appDeployment // cluster|namespace/name of the Kustomization that applied them
}

func indexFleetDeployments(f *fleet) deploymentIndex {
	idx := deploymentIndex{
		byObj:     map[string][]*appDeployment{},
		bySource:  map[string][]*appDeployment{},
		byApplier: map[string][]*appDeployment{},
	}
	if f == nil {
		return idx
	}
	for _, a := range f.Apps {
		for _, d := range a.Deployments {
			objKey := d.Cluster + "|" + d.KindID + "|" + d.Namespace + "|" + d.Name
			idx.byObj[objKey] = append(idx.byObj[objKey], d)
			if d.AppliedBy != "" && !d.Delivery {
				k := d.Cluster + "|" + d.AppliedBy
				idx.byApplier[k] = append(idx.byApplier[k], d)
			}
			if d.SourceName != "" {
				srcKey := d.Cluster + "|" + d.SourceKind + "|" + d.SourceNS + "|" + d.SourceName
				idx.bySource[srcKey] = append(idx.bySource[srcKey], d)
			}
		}
	}
	return idx
}

func (idx deploymentIndex) forRow(row promote.MatrixRow, objName, clusterName string) []*appDeployment {
	objKey := clusterName + "|" + row.KindID + "|" + row.Namespace + "|" + objName
	srcKey := clusterName + "|" + row.Kind + "|" + row.Namespace + "|" + objName
	a := idx.byObj[objKey]
	b := idx.bySource[srcKey]
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	out := make([]*appDeployment, 0, len(a)+len(b))
	out = append(out, a...)
	for _, d := range b {
		if !slices.Contains(out, d) {
			out = append(out, d)
		}
	}
	return out
}

func formatSoakProgress(healthy, soak time.Duration) string {
	rounded := healthy.Round(time.Second)
	if soak >= 5*time.Minute {
		rounded = healthy.Round(time.Minute)
	}
	return release.FormatDuration(rounded) + " of " + release.FormatDuration(soak)
}

func (s *Server) transition(r *http.Request, rel *release.Service, row promote.MatrixRow, c promote.Cell, st *release.Stage, prev []laneStage) *laneTransition {
	t := &laneTransition{}
	if st != nil {
		t.Auto = st.AutoPromote
		t.Approval = st.Approval.Required
		t.Gate = st.Mode == release.ModeFreezeGate
		t.SoakDur = st.Soak.Duration
	}
	if c.ProtectionOnly {
		t.Auto = c.AutoPromote
		if len(prev) > 0 && prev[0].Stage != nil && !prev[0].Stage.Verify.Disabled {
			t.SoakDur = max(t.SoakDur, prev[0].Stage.Verify.EffectiveHealthyFor())
		}
	} else if c.AutoPromote {
		t.Auto = true
	}
	var upstream *promote.Cell
	for i := len(prev) - 1; i >= 0; i-- {
		if prev[i].Cell.Present {
			upstream = &prev[i].Cell
			break
		}
	}
	switch {
	case !c.Present:
		t.Kind, t.Label = "absent", "Not deployed"
	case c.GateProblem != "":
		t.Kind, t.Label, t.Detail = "blocked", "Check gate in "+c.Cluster, c.GateProblem
	case c.Blocked != "":
		t.Kind = "blocked"
		t.Label = cmp.Or(c.PromoteLabel, "Version") + " blocked"
		if c.RolloutPhase == release.PhaseRolledBack && c.Label != "" {
			t.Detail = "rolled back to " + c.Label
		} else {
			t.Detail = "failed verification in " + c.Cluster
		}
	case c.GateRegistryUnavailable && c.RolloutPhase != release.PhaseVerifying:
		t.Kind, t.Label = "blocked", "Registry unavailable for "+c.Cluster
		t.Detail = "Restore registry access to resolve the primary digest."
	case c.Request != "":
		t.Kind, t.Label = "awaiting", "Awaiting approval"
		t.Detail = c.Request
	case c.GateHeld && c.Behind:
		t.PreviewURL = previewURL(row, c.PromoteFrom, c.Cluster)
		upstreamFailing := (c.ProtectionOnly && upstream == nil) || (upstream != nil && upstream.State == flux.StateFailed) ||
			strings.Contains(c.StageNote, "not healthy") ||
			strings.Contains(c.StageNote, "unreachable")
		if upstreamFailing {
			t.Kind = "blocked"
			t.Label = "Held — " + cmp.Or(c.PromoteFrom, "upstream") + " failing"
			if cur := cmp.Or(c.Label, shortDigestLabel(c.Digest)); cur != "" {
				t.Detail = "protected on " + cur
			} else {
				t.Detail = "waiting for healthy build"
			}
			t.Ready = false
			break
		}
		t.Kind, t.Label = "held", "New build held at gate"
		t.Detail = "pending " + shortDigestLabel(c.GatePendingDigest)
		if c.StageNote != "" {
			t.Detail = c.StageNote
		}
		soakMet := true
		if rel != nil && t.SoakDur > 0 && c.PromoteFrom != "" {
			srcName := row.Name
			if st != nil {
				srcName = st.SourceName(row.Name)
			}
			// The soak is the backup's: its own tag, which with per-env
			// tags is not the one the primary will pull.
			srcVer := c.PromoteVer
			if upstream != nil && upstream.Cluster == c.PromoteFrom && upstream.Version != "" {
				srcVer = upstream.Version
			}
			if healthy, ok := rel.SoakProgress(r.Context(), row.KindID, row.Namespace, srcName, c.PromoteFrom, srcVer, ""); ok {
				t.Healthy, t.HealthyKnown = healthy, true
				clamped := min(healthy, t.SoakDur)
				t.SoakPct = int(clamped * 100 / t.SoakDur)
				t.SoakText = formatSoakProgress(clamped, t.SoakDur)
				t.SoakElapsedSec = int(clamped / time.Second)
				t.SoakTotalSec = int(t.SoakDur / time.Second)
				soakMet = healthy >= t.SoakDur
			}
		}
		t.Ready = soakMet
		if !soakMet {
			t.Label = "Soaking in " + c.PromoteFrom
		}
	case c.Behind && c.Frozen:
		t.Kind, t.Label = "frozen", "Frozen"
		t.Detail = c.PromoteLabel + " waits for the freeze to end"
		t.PreviewURL = previewURL(row, c.PromoteFrom, c.Cluster)
	case c.Behind:
		t.PreviewURL = previewURL(row, c.PromoteFrom, c.Cluster)
		soakMet := true
		if rel != nil && t.SoakDur > 0 && c.PromoteFrom != "" {
			if healthy, ok := rel.SoakProgress(r.Context(), row.KindID, row.Namespace, row.Name, c.PromoteFrom, c.PromoteVer, c.PromoteDig); ok {
				t.Healthy, t.HealthyKnown = healthy, true
				clamped := min(healthy, t.SoakDur)
				t.SoakPct = int(clamped * 100 / t.SoakDur)
				t.SoakText = formatSoakProgress(clamped, t.SoakDur)
				t.SoakElapsedSec = int(clamped / time.Second)
				t.SoakTotalSec = int(t.SoakDur / time.Second)
				soakMet = healthy >= t.SoakDur
			}
		}
		t.Ready = soakMet
		switch {
		case t.Approval:
			t.Kind, t.Label = "approval-needed", "Ready to request"
			if !soakMet {
				t.Label = "Soaking, then approval"
			}
		case t.Auto && !soakMet:
			t.Kind, t.Label = "soak", "Soaking in "+c.PromoteFrom
		case t.Auto:
			t.Kind, t.Label = "auto", "Promoting automatically"
		default:
			t.Kind, t.Label = "promote", "Ready to promote"
			if !soakMet {
				t.Label = "Soaking in " + c.PromoteFrom
			}
		}
		t.Detail = c.PromoteLabel + " from " + c.PromoteFrom
		if c.BumpType != "" && c.BumpType != "digest" {
			t.Detail += " · " + c.BumpType
		}
		if c.StageNote != "" {
			t.Detail = c.StageNote
		}
	case c.RolloutPhase == release.PhaseVerifying:
		t.Kind, t.Label, t.Detail = "verifying", "Verifying", c.RolloutNote
	case c.GateHeld:
		t.Kind, t.Label = "idle-gate", "Gate closed"
		if c.Commit != "" && upstream != nil && flux.SameCommit(upstream.Commit, c.Commit) {
			t.Detail = "in sync · commit " + flux.ShortRevision(c.Commit)
		} else {
			t.Detail = "in sync · no newer build in registry"
		}
	case upstream == nil:
		t.Kind, t.Label = "solo", "Only here"
		t.Detail = "no earlier stage runs it"
	case upstream.Label != "" && upstream.Label != c.Label:
		t.Kind, t.Label = "drift", "Differs"
		t.Detail = c.Label + " here, " + upstream.Label + " in " + upstream.Cluster
	default:
		t.Kind, t.Label = "synced", "In sync"
	}
	if c.ProtectionOnly {
		t.PreviewURL = ""
	}
	return t
}

func (l *lane) summarize() {
	l.Tone, l.Status = "ok", "All stages in sync"
	if len(l.Stages) > 0 {
		last := l.Stages[len(l.Stages)-1].Cell
		if last.Present && last.Commit != "" && !slices.ContainsFunc(l.Stages, func(st laneStage) bool {
			return !st.Cell.Present || !flux.SameCommit(last.Commit, st.Cell.Commit)
		}) {
			l.Status = "In sync · commit " + flux.ShortRevision(last.Commit)
		} else if last.Present && last.Label != "" {
			l.Status = last.Label + " in " + last.Cluster
		}
	}
	for _, st := range l.Stages {
		t := st.Transition
		if t == nil || !t.Active() {
			continue
		}
		l.InFlight = true
		to := st.Info.Name
		switch t.Kind {
		case "blocked":
			l.Tone = "fail"
			if st.Cell.Blocked == "" && t.Label != "" {
				l.Status = t.Label
			} else if st.Cell.PromoteLabel != "" {
				l.Status = st.Cell.PromoteLabel + " blocked from " + to
			} else {
				l.Status = "Blocked from " + to
			}
		case "verifying":
			l.Tone, l.Status = "active", "Verifying in "+to
		case "awaiting":
			l.Tone, l.Status = "wait", "Awaiting approval for "+to
		case "held":
			l.Tone, l.Status = "wait", "Build held at "+to+" gate"
		case "frozen":
			l.Tone, l.Status = "wait", to+" is frozen"
		case "soak":
			l.Tone, l.Status = "active", fmt.Sprintf("Soaking %d%% before %s", t.SoakPct, to)
		case "auto":
			l.Tone, l.Status = "active", "Promoting to "+to
		case "approval-needed":
			l.Tone, l.Status = "wait", "Ready for "+to+" approval"
		case "promote":
			l.Tone, l.Status = "wait", st.Cell.PromoteLabel+" ready for "+to
		}
		return
	}
	for _, st := range l.Stages {
		if st.Cell.Present && st.Cell.State == flux.StateFailed {
			l.Tone, l.Status = "fail", "Failing in "+st.Info.Name
			return
		}
	}
	for _, st := range l.Stages {
		if st.Transition != nil && st.Transition.Kind == "drift" {
			l.Status = "Environments differ"
			return
		}
	}
}

// NextAction is the stage a person can move a version into now.
func (l *lane) NextAction() *laneStage {
	for i := range l.Stages {
		if t := l.Stages[i].Transition; t != nil && t.ActionLabel() != "" && t.Kind != "frozen" && (t.Ready || t.Kind == "held") {
			return &l.Stages[i]
		}
	}
	return nil
}

// ActionLabel names the button that moves a version across the transition.
func (t *laneTransition) ActionLabel() string {
	if t.PreviewURL == "" {
		return ""
	}
	switch t.Kind {
	case "promote":
		return "Promote"
	case "approval-needed":
		return "Request"
	case "held":
		return "Release gate"
	case "frozen":
		return "Review"
	}
	return ""
}

// laneRank orders an app's lanes: the pipeline's row first, then the
// source the deployments chart or build from (promoting it moves every
// release made from it), then the lane spanning the most clusters.
func laneRank(l *lane) [3]int {
	r := [3]int{1, 1, -len(l.Stages)}
	if l.Pipeline != "" {
		r[0] = 0
		if l.ProvingCluster != "" {
			r[0] = -1
		}
	}
	switch l.Row.KindID {
	case "ocirepositories", "gitrepositories", "helmcharts", "buckets":
		r[1] = 0
	}
	return r
}

func betterLane(a, b *lane) bool {
	ra, rb := laneRank(a), laneRank(b)
	for i := range ra {
		if ra[i] != rb[i] {
			return ra[i] < rb[i]
		}
	}
	return false
}

// laneFor finds the app's lane.
func laneFor(lanes []*lane, app string) *lane {
	var found *lane
	for _, l := range lanes {
		if l.App == app && (found == nil || betterLane(l, found)) {
			found = l
		}
	}
	return found
}

// primaryLanes keeps all independent targets, otherwise one lane per app: a HelmRelease charting
// from a promoted OCIRepository moves with it, and its lane, or the lane of
// the same release in another namespace, would repeat the source's.
func primaryLanes(lanes []*lane) []*lane {
	best := map[string]*lane{}
	for _, l := range lanes {
		if b, ok := best[l.App]; !ok || betterLane(l, b) {
			best[l.App] = l
		}
	}
	var out []*lane
	for _, l := range lanes {
		if l.ProvingCluster != "" || l.App == "" || best[l.App] == l {
			out = append(out, l)
		}
	}
	return out
}

func lanesInFlight(lanes []*lane, limit int) []*lane {
	var out []*lane
	for _, l := range primaryLanes(lanes) {
		if l.InFlight {
			out = append(out, l)
		}
		if len(out) == limit {
			break
		}
	}
	return out
}

// pipelineLanes groups lanes by pipeline, in policy order; lanes outside any
// pipeline come last.
type pipelineGroup struct {
	Pipeline *release.Pipeline
	Name     string
	Lanes    []*lane
}

func (s *Server) groupLanes(lanes []*lane) []pipelineGroup {
	var groups []pipelineGroup
	if rel := s.opts.Release; rel != nil {
		for i := range rel.Policy.Pipelines {
			pl := &rel.Policy.Pipelines[i]
			g := pipelineGroup{Pipeline: pl, Name: pl.Name}
			for _, l := range lanes {
				if l.Pipeline == pl.Name {
					g.Lanes = append(g.Lanes, l)
				}
			}
			if len(g.Lanes) > 0 {
				groups = append(groups, g)
			}
		}
	}
	var rest []*lane
	for _, l := range primaryLanes(lanes) {
		if l.Pipeline == "" {
			rest = append(rest, l)
		}
	}
	if len(rest) > 0 {
		groups = append(groups, pipelineGroup{Name: ""})
		groups[len(groups)-1].Lanes = rest
	}
	return groups
}

// tierShort abbreviates a tier for tight spots.
func tierShort(t string) string {
	return strings.ToUpper(t[:min(len(t), 4)])
}
