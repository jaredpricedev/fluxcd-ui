package web

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// The fleet view: Flux runs in management clusters, and their Kustomizations
// and HelmReleases deploy mostly onto workload clusters through
// spec.kubeConfig.secretRef, with a few apps on the management cluster
// itself. This file gathers every configured cluster's Flux objects into
// that shape: management cluster → workload clusters → apps.

// healthCounts tallies object states. Held counts sources suspended only
// because a freeze gate holds them, on a Ready artifact: healthy, and
// counted as such, not as suspended.
type healthCounts struct {
	Ready, Held, Failed, Progressing, Suspended, Other int
}

// addRow tallies a row: a source the gate holds (flux.Row.GateHeld) is Held.
func (h *healthCounts) addRow(row flux.Row) {
	if row.GateHeld {
		h.Held++
		return
	}
	h.add(row.Status.State)
}

func (h *healthCounts) add(st flux.State) {
	switch st {
	case flux.StateReady, flux.StateStatic:
		h.Ready++
	case flux.StateFailed:
		h.Failed++
	case flux.StateProgressing:
		h.Progressing++
	case flux.StateSuspended:
		h.Suspended++
	default:
		h.Other++
	}
}

func (h *healthCounts) merge(o healthCounts) {
	h.Ready += o.Ready
	h.Held += o.Held
	h.Failed += o.Failed
	h.Progressing += o.Progressing
	h.Suspended += o.Suspended
	h.Other += o.Other
}

func (h healthCounts) Total() int {
	return h.Ready + h.Held + h.Failed + h.Progressing + h.Suspended + h.Other
}

// Pct is the share of the total in one state, as a CSS width percentage.
func (h healthCounts) Pct(n int) string {
	t := h.Total()
	if t == 0 || n == 0 {
		return "0%"
	}
	return fmt.Sprintf("%.2f%%", float64(n)*100/float64(t))
}

// barSeg is one segment of a proportional bar drawn as SVG in a 0..100
// wide viewBox (the CSP allows no inline styles).
type barSeg struct {
	X, W  float64
	Class string
}

// Stroke reuses the bar colors on the health ring.
func (b barSeg) Stroke() string {
	return strings.ReplaceAll(b.Class, "fill-", "stroke-")
}

// Segments splits a 100-wide bar by state: failing first.
func (h healthCounts) Segments() []barSeg {
	t := float64(h.Total())
	if t == 0 {
		return nil
	}
	var out []barSeg
	x := 0.0
	for _, p := range []struct {
		n     int
		class string
	}{
		{h.Failed, "fill-red-500"},
		{h.Progressing, "fill-sky-500"},
		{h.Suspended, "fill-amber-400"},
		{h.Other, "fill-slate-300 dark:fill-slate-600"},
		{h.Ready + h.Held, "fill-emerald-500"},
	} {
		if p.n == 0 {
			continue
		}
		w := float64(p.n) * 100 / t
		out = append(out, barSeg{X: x, W: w, Class: p.class})
		x += w
	}
	return out
}

// ReadyPct is the healthy share, rounded down, as a whole percentage.
func (h healthCounts) ReadyPct() int {
	if h.Total() == 0 {
		return 100
	}
	return (h.Ready + h.Held) * 100 / h.Total()
}

// Worst is the state that most needs a look.
func (h healthCounts) Worst() flux.State {
	switch {
	case h.Failed > 0:
		return flux.StateFailed
	case h.Progressing > 0:
		return flux.StateProgressing
	case h.Suspended > 0:
		return flux.StateSuspended
	case h.Ready > 0, h.Held > 0:
		return flux.StateReady
	}
	return flux.StateUnknown
}

// fleetTarget is where a management cluster deploys: one of its workload
// clusters, or the management cluster itself (Local).
type fleetTarget struct {
	Key       string // the kubeconfig Secret; "" for the management cluster itself
	Name      string
	Region    string
	Local     bool
	Declared  bool   // listed under workloads in the clusters config
	Connected string // a configured cluster of the same name, when there is one
	Health    healthCounts
	Apps      []*appDeployment
}

// targetChip is an app on a target: its worst deployment there.
type targetChip struct {
	App     string
	State   flux.State
	Version string
	Deps    int
}

// URL of the app page.
func (c targetChip) URL() string { return "/apps/" + url.PathEscape(c.App) }

// Chips returns the apps deployed to the target, failing ones first.
func (t *fleetTarget) Chips(limit int) []targetChip {
	byApp := map[string]*targetChip{}
	var out []*targetChip
	for _, d := range t.Apps {
		v := d.Version
		if d.via != nil {
			v = d.via.Version // the delivered build, not its chart
		}
		c := byApp[d.App]
		if c == nil {
			c = &targetChip{App: d.App, State: d.State, Version: v}
			byApp[d.App] = c
			out = append(out, c)
		} else if stateRank(d.State) < stateRank(c.State) {
			c.State = d.State
		}
		c.Deps++
	}
	slices.SortStableFunc(out, func(a, b *targetChip) int {
		return cmp.Or(cmp.Compare(stateRank(a.State), stateRank(b.State)), cmp.Compare(a.App, b.App))
	})
	chips := make([]targetChip, 0, min(len(out), limit))
	for _, c := range out[:min(len(out), limit)] {
		chips = append(chips, *c)
	}
	return chips
}

// AppCount is the number of apps deployed to the target.
func (t *fleetTarget) AppCount() int {
	seen := map[string]bool{}
	for _, d := range t.Apps {
		seen[d.App] = true
	}
	return len(seen)
}

// More is how many apps Chips(limit) leaves out.
func (t *fleetTarget) More(limit int) int { return max(0, t.AppCount()-limit) }

// fleetCluster is a management cluster: a configured cluster running Flux.
type fleetCluster struct {
	Info        cluster.Info
	Reachable   bool
	Err         string
	Health      healthCounts // every Flux object
	Objects     int
	Sources     int
	Deployables int
	Remote      int // deployables that target workload clusters
	Targets     []*fleetTarget
	Controllers []store.ControllerStatus
	CtrlReady   int
	FluxVersion string
}

// WorkloadCount is the number of workload clusters it deploys to.
func (c *fleetCluster) WorkloadCount() int {
	n := 0
	for _, t := range c.Targets {
		if !t.Local {
			n++
		}
	}
	return n
}

// appDeployment is one Kustomization or HelmRelease: an app deployed by a
// management cluster to one target.
type appDeployment struct {
	App        string // app key
	Cluster    string
	Tier       string
	KindID     string
	Kind       string
	Namespace  string
	Name       string
	TargetKey  string
	TargetName string
	Local      bool
	Version    string
	Revision   string
	Digest     string // the artifact digest in Revision, when it has one
	State      flux.State
	Reason     string
	Message    string
	Updated    time.Time
	SourceKind string
	SourceNS   string
	SourceName string
	AppliedBy  string // namespace/name of the Kustomization that applied it
	// Delivery marks a Kustomization on the management cluster that only
	// delivers an app's HelmReleases (or its chart sources) to workload
	// clusters: plumbing, not a place the app runs.
	Delivery bool

	variant bool           // keyed by its versioned variant source
	via     *appDeployment // the delivery Kustomization that applied it
	target  *fleetTarget   // where it deploys
	fc      *fleetCluster
}

// DrawerURL opens the object's drawer.
func (d *appDeployment) DrawerURL() string {
	return "/objects/" + d.KindID + "/" + d.Namespace + "/" + d.Name + "?cluster=" + url.QueryEscape(d.Cluster)
}

// Ref is "Kind namespace/name".
func (d *appDeployment) Ref() string { return d.Kind + " " + d.Namespace + "/" + d.Name }

// appColumn is an app in one management cluster (one pipeline stage).
type appColumn struct {
	Cluster cluster.Info
	Deps    []*appDeployment
	// Delivery lists the Kustomizations that deliver Deps; when there are
	// any, their artifact is the column's version.
	Delivery []*appDeployment
}

// Version is the version the column runs, "" when none or several.
func (c appColumn) Version() string {
	v := ""
	deps := c.Deps
	if len(c.Delivery) > 0 {
		deps = c.Delivery
	}
	for _, d := range deps {
		if d.Version == "" {
			continue
		}
		if v != "" && v != d.Version {
			return "mixed"
		}
		v = d.Version
	}
	return v
}

// Health of the column.
func (c appColumn) Health() healthCounts {
	var h healthCounts
	for _, d := range c.Deps {
		h.add(d.State)
	}
	for _, d := range c.Delivery {
		h.add(d.State)
	}
	return h
}

// targetDot is a workload cluster in a column: the worst state of what
// the app runs there.
type targetDot struct {
	Name  string
	State flux.State
	Deps  []*appDeployment
}

// Title describes what runs there.
func (t targetDot) Title() string {
	parts := make([]string, 0, len(t.Deps))
	for _, d := range t.Deps {
		p := d.Ref() + " · " + string(d.State)
		if d.Version != "" {
			p += " · chart " + d.Version
		}
		parts = append(parts, p)
	}
	return strings.Join(parts, "\n")
}

// Targets groups the column's deployments by where they run.
func (c appColumn) Targets() []targetDot {
	var out []targetDot
	at := map[string]int{}
	for _, d := range c.Deps {
		i, ok := at[d.TargetName]
		if !ok {
			i = len(out)
			at[d.TargetName] = i
			out = append(out, targetDot{Name: d.TargetName, State: d.State})
		}
		if stateRank(d.State) < stateRank(out[i].State) {
			out[i].State = d.State
		}
		out[i].Deps = append(out[i].Deps, d)
	}
	return out
}

// DeliveryHealth is the health of the delivering Kustomizations.
func (c appColumn) DeliveryHealth() healthCounts {
	var h healthCounts
	for _, d := range c.Delivery {
		h.add(d.State)
	}
	return h
}

// DeliverySource names the artifact the delivery Kustomizations apply,
// when they share one.
func (c appColumn) DeliverySource() string {
	src := ""
	for _, d := range c.Delivery {
		if d.SourceName == "" {
			continue
		}
		if src != "" && src != d.SourceName {
			return ""
		}
		src = d.SourceName
	}
	return src
}

// fleetApp is an app across the fleet: Kustomizations and HelmReleases of
// the same name (environment suffixes removed) in every cluster.
type fleetApp struct {
	Key         string
	Platform    bool // only in the Flux namespace: cluster add-ons and wiring
	Kinds       []string
	Namespaces  []string
	Deployments []*appDeployment
	Columns     []appColumn
	Health      healthCounts
	Versions    []string // distinct, in stage order
	Updated     time.Time
	Targets     []string
	Lane        *lane // its promotion lane, when it has one
}

// Drift reports whether environments run different versions.
func (a *fleetApp) Drift() bool { return len(a.Versions) > 1 }

// Latest is the version of the earliest stage that runs it: what is being
// promoted through the fleet.
func (a *fleetApp) Latest() string {
	if len(a.Versions) == 0 {
		return ""
	}
	return a.Versions[0]
}

// StageIn is the app's lane stage in a cluster, when it has a lane.
func (a *fleetApp) StageIn(clusterName string) *laneStage {
	if a.Lane == nil {
		return nil
	}
	for i := range a.Lane.Stages {
		if a.Lane.Stages[i].Info.Name == clusterName {
			return &a.Lane.Stages[i]
		}
	}
	return nil
}

// URL of the app page.
func (a *fleetApp) URL() string { return "/apps/" + url.PathEscape(a.Key) }

// NamespaceSummary names the app's namespaces, briefly: kmbldr's
// HelmReleases live in one cluster-<name> namespace per workload cluster.
func (a *fleetApp) NamespaceSummary() string {
	if len(a.Namespaces) <= 3 {
		return strings.Join(a.Namespaces, ", ")
	}
	var other []string
	per := 0
	for _, ns := range a.Namespaces {
		if strings.HasPrefix(ns, "cluster-") {
			per++
		} else {
			other = append(other, ns)
		}
	}
	if per > 1 {
		return strings.Join(append(other, fmt.Sprintf("%d cluster-* namespaces", per)), ", ")
	}
	return fmt.Sprintf("%s, %s and %d more", a.Namespaces[0], a.Namespaces[1], len(a.Namespaces)-2)
}

// Search is the text the app filter matches.
func (a *fleetApp) Search() string {
	parts := []string{a.Key}
	parts = append(parts, a.Namespaces...)
	parts = append(parts, a.Targets...)
	parts = append(parts, a.Versions...)
	for _, d := range a.Deployments {
		parts = append(parts, d.Name, d.Cluster, d.SourceName)
	}
	return strings.ToLower(strings.Join(parts, " "))
}

// fleet is everything the fleet pages show.
type fleet struct {
	Clusters []*fleetCluster
	Apps     []*fleetApp
	Health   healthCounts // every Flux object
	Objects  int
	Remote   int // deployables on workload clusters
	Local    int // deployables on management clusters
	// Workloads counts the distinct workload clusters.
	Workloads int
	byKey     map[string]*fleetApp
	namer     *appNamer
}

// App returns the app with the key.
func (f *fleet) App(key string) (*fleetApp, bool) {
	a, ok := f.byKey[key]
	return a, ok
}

// AppCount counts the apps that are not platform add-ons.
func (f *fleet) AppCount() int {
	n := 0
	for _, a := range f.Apps {
		if !a.Platform {
			n++
		}
	}
	return n
}

// DriftCount counts the apps, as AppCount does, whose environments run
// different versions.
func (f *fleet) DriftCount() int {
	n := 0
	for _, a := range f.Apps {
		if !a.Platform && a.Drift() {
			n++
		}
	}
	return n
}

type fleetSource struct {
	Info    cluster.Info
	Backend Backend // nil when the cluster has no store
}

// fleetSources lists the clusters to gather, in promotion order.
func (s *Server) fleetSources() []fleetSource {
	if s.opts.Clusters == nil {
		return []fleetSource{{Info: cluster.Info{Name: "default", DisplayName: "Cluster", Tier: "dev", Connected: true}, Backend: s.backend}}
	}
	var out []fleetSource
	for _, ci := range s.opts.Clusters.Clusters() {
		src := fleetSource{Info: ci}
		if cl, ok := s.opts.Clusters.Get(ci.Name); ok && cl.Store != nil {
			src.Backend = cl.Store
		}
		out = append(out, src)
	}
	return out
}

// buildFleet gathers the fleet from every cluster's cache without making live
// Kubernetes API calls (used by /apps, /apps/{app}, /promotions, /api/palette).
func (s *Server) buildFleet(ctx context.Context) *fleet {
	return s.buildFleetOpts(ctx, false)
}

// buildFleetWithControllers gathers the fleet and enriches each cluster with
// cached (10s TTL) Flux controller health fetched in parallel (used by /).
func (s *Server) buildFleetWithControllers(ctx context.Context) *fleet {
	return s.buildFleetOpts(ctx, true)
}

func (s *Server) cachedControllerHealth(ctx context.Context, clusterName string, wb workloadBackend) ([]store.ControllerStatus, bool) {
	const ttl = 10 * time.Second
	now := time.Now()
	s.ctrlMu.Lock()
	if s.ctrlCache != nil {
		if entry, ok := s.ctrlCache[clusterName]; ok && now.Sub(entry.fetched) < ttl {
			s.ctrlMu.Unlock()
			return entry.ctrls, true
		}
	}
	s.ctrlMu.Unlock()

	ctrls, err := wb.ControllerHealth(ctx)
	if err != nil {
		return nil, false
	}
	s.ctrlMu.Lock()
	if s.ctrlCache == nil {
		s.ctrlCache = map[string]cachedControllers{}
	}
	s.ctrlCache[clusterName] = cachedControllers{ctrls: ctrls, fetched: time.Now()}
	s.ctrlMu.Unlock()
	return ctrls, true
}

func (s *Server) buildFleetOpts(ctx context.Context, withControllers bool) *fleet {
	srcs := s.fleetSources()
	f := &fleet{byKey: map[string]*fleetApp{}, namer: newAppNamer(srcs)}
	var deps []*appDeployment
	labels := map[string]flux.Row{} // OCI sources with a version label, by cluster/kind/ns/name
	configured := map[string]bool{}
	for _, src := range srcs {
		configured[src.Info.Name] = true
	}
	workloads := map[string]bool{}

	for _, src := range srcs {
		fc := &fleetCluster{Info: src.Info, Reachable: src.Backend != nil && src.Info.Connected, Err: src.Info.Err}
		f.Clusters = append(f.Clusters, fc)
		local := &fleetTarget{Name: src.Info.Name, Local: true}
		targets := map[string]*fleetTarget{"": local}
		order := []*fleetTarget{local}
		for _, w := range src.Info.Workloads {
			if w.SecretRef == "" || targets[w.SecretRef] != nil {
				continue
			}
			t := &fleetTarget{Key: w.SecretRef, Name: cmp.Or(w.DisplayName, w.Name, targetName(w.SecretRef)), Region: w.Region, Declared: true}
			if configured[w.Name] {
				t.Connected = w.Name
			}
			targets[w.SecretRef] = t
			order = append(order, t)
		}
		if src.Backend == nil {
			fc.Targets = order
			continue
		}
		var discovered []*fleetTarget
		for _, k := range flux.Kinds {
			st := src.Backend.State(k.ID)
			if !st.Installed || !st.Synced {
				continue
			}
			rows, err := src.Backend.List(ctx, k)
			if err != nil {
				continue
			}
			for _, row := range rows {
				fc.Objects++
				if row.Status.State != flux.StateStatic && row.Status.State != flux.StateUnknown {
					fc.Health.addRow(row)
				}
				switch k.ID {
				case "kustomizations", "helmreleases":
				case "fluxinstances":
					if v := row.Revision; v != "" {
						fc.FluxVersion = v
					}
					continue
				default:
					if k.GVK.Group == "source.toolkit.fluxcd.io" {
						fc.Sources++
					}
					if row.Label != "" {
						labels[src.Info.Name+"/"+k.GVK.Kind+"/"+row.Namespace+"/"+row.Name] = row
					}
					continue
				}
				fc.Deployables++
				key, name := remoteKey(row)
				t := targets[key]
				if t == nil {
					t = &fleetTarget{Key: key, Name: name}
					if configured[name] {
						t.Connected = name
					}
					targets[key] = t
					discovered = append(discovered, t)
				}
				d := newDeployment(src.Info, k, row, t)
				d.target, d.fc = t, fc
				deps = append(deps, d)
			}
		}
		slices.SortFunc(discovered, func(a, b *fleetTarget) int { return cmp.Compare(a.Name, b.Name) })
		// Names carry the workload clusters found deploying, too.
		for _, t := range discovered {
			f.namer.add(t.Name)
		}
		fc.Targets = append(order, discovered...)
		for _, t := range fc.Targets {
			if !t.Local {
				workloads[cmp.Or(t.Connected, t.Name)] = true
			}
		}
		f.Health.merge(fc.Health)
		f.Objects += fc.Objects
	}
	if withControllers {
		var wg sync.WaitGroup
		for i, src := range srcs {
			fc := f.Clusters[i]
			wb, ok := src.Backend.(workloadBackend)
			if !ok || !fc.Reachable {
				continue
			}
			wg.Add(1)
			go func(fc *fleetCluster, name string, wb workloadBackend) {
				defer wg.Done()
				if ctrls, ok := s.cachedControllerHealth(ctx, name, wb); ok {
					fc.Controllers = ctrls
					for _, c := range ctrls {
						if c.Healthy {
							fc.CtrlReady++
						}
						if fc.FluxVersion == "" && c.Version != "" {
							fc.FluxVersion = c.Version
						}
					}
				}
			}(fc, src.Info.Name, wb)
		}
		wg.Wait()
	}
	f.Workloads = len(workloads)

	nameVersions(deps, labels)
	f.keyApps(deps)
	for _, d := range deps {
		d.Version = f.namer.version(d.Version)
		a := f.byKey[d.App]
		if a == nil {
			a = &fleetApp{Key: d.App}
			f.byKey[d.App] = a
			f.Apps = append(f.Apps, a)
		}
		a.Deployments = append(a.Deployments, d)
	}
	for _, a := range f.Apps {
		a.markDelivery()
	}
	// Targets list what runs there: delivery Kustomizations run nowhere.
	for _, d := range deps {
		if d.Delivery {
			continue
		}
		if d.target.Local {
			f.Local++
		} else {
			f.Remote++
			d.fc.Remote++
		}
		d.target.Apps = append(d.target.Apps, d)
		d.target.Health.add(d.State)
	}
	for _, a := range f.Apps {
		a.finish(srcs)
	}
	slices.SortFunc(f.Apps, func(a, b *fleetApp) int {
		return cmp.Or(
			boolRank(a.Platform, b.Platform),
			cmp.Compare(stateRank(a.Health.Worst()), stateRank(b.Health.Worst())),
			cmp.Compare(a.Key, b.Key),
		)
	})
	return f
}

func newDeployment(ci cluster.Info, k flux.Kind, row flux.Row, t *fleetTarget) *appDeployment {
	d := &appDeployment{
		Cluster:    ci.Name,
		Tier:       ci.Tier,
		KindID:     k.ID,
		Kind:       k.GVK.Kind,
		Namespace:  row.Namespace,
		Name:       row.Name,
		TargetKey:  t.Key,
		TargetName: t.Name,
		Local:      t.Local,
		Revision:   row.Revision,
		Version:    versionLabel(row.Revision),
		Digest:     revisionDigest(row.Revision),
		State:      row.Status.State,
		Reason:     row.Status.Reason,
		Message:    row.Status.Message,
		Updated:    row.Updated,
		AppliedBy:  row.AppliedBy,
	}
	for _, c := range row.Cells {
		if c.Source != nil {
			d.SourceKind, d.SourceNS, d.SourceName = c.Source.Kind, c.Source.Namespace, c.Source.Name
			break
		}
	}
	return d
}

func (a *fleetApp) finish(srcs []fleetSource) {
	kinds, namespaces, targets := map[string]bool{}, map[string]bool{}, map[string]bool{}
	a.Platform = true
	byCluster := map[string][]*appDeployment{}
	delivered := false
	for _, d := range a.Deployments {
		delivered = delivered || d.Delivery
		a.Health.add(d.State)
		kinds[d.Kind] = true
		namespaces[d.Namespace] = true
		if !d.Local {
			targets[d.TargetName] = true
		}
		if d.Namespace != "flux-system" {
			a.Platform = false
		}
		if d.Updated.After(a.Updated) {
			a.Updated = d.Updated
		}
		byCluster[d.Cluster] = append(byCluster[d.Cluster], d)
	}
	seen := map[string]bool{}
	for _, src := range srcs {
		deps := byCluster[src.Info.Name]
		slices.SortFunc(deps, func(x, y *appDeployment) int {
			return cmp.Or(boolRank(!x.Local, !y.Local), cmp.Compare(x.TargetName, y.TargetName), cmp.Compare(x.Namespace, y.Namespace), cmp.Compare(x.Name, y.Name))
		})
		col := appColumn{Cluster: src.Info}
		for _, d := range deps {
			if d.Delivery {
				col.Delivery = append(col.Delivery, d)
			} else {
				col.Deps = append(col.Deps, d)
			}
		}
		a.Columns = append(a.Columns, col)
		for _, d := range deps {
			// With delivery Kustomizations, their artifact is the app's
			// version; the HelmReleases' chart versions are not.
			if delivered && !d.Delivery {
				continue
			}
			if d.Version != "" && !seen[d.Version] {
				seen[d.Version] = true
				a.Versions = append(a.Versions, d.Version)
			}
		}
	}
	a.Kinds = slices.Sorted(mapsKeys(kinds))
	a.Namespaces = slices.Sorted(mapsKeys(namespaces))
	a.Targets = slices.Sorted(mapsKeys(targets))
}

func mapsKeys(m map[string]bool) func(func(string) bool) {
	return func(yield func(string) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	}
}

func boolRank(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return 1
	}
	return -1
}

// stateRank orders states by how much they need a look.
func stateRank(st flux.State) int {
	switch st {
	case flux.StateFailed:
		return 0
	case flux.StateProgressing:
		return 1
	case flux.StateSuspended:
		return 2
	case flux.StateUnknown:
		return 3
	}
	return 4
}

// targetName names a workload cluster after its kubeconfig Secret.
func targetName(secret string) string {
	for _, suf := range []string{"-kubeconfig-secret", "-kubeconfig", "-kubecfg", "-kube-config"} {
		if s, ok := strings.CutSuffix(secret, suf); ok && s != "" {
			return s
		}
	}
	if s, ok := strings.CutPrefix(secret, "kubeconfig-"); ok && s != "" {
		return s
	}
	return secret
}

// versionLabel is what to show for a Flux revision: the tag when it is a
// version ("1.4.2@sha256:…" → "1.4.2"), otherwise the short revision.
func versionLabel(rev string) string {
	if rev == "" {
		return ""
	}
	if v, _, ok := strings.Cut(rev, "@"); ok && looksLikeVersion(v) {
		return v
	}
	if looksLikeVersion(rev) {
		return rev
	}
	// An environment tag ("staging@sha256:…") says where, not what: the
	// digest does.
	if d := revisionDigest(rev); d != "" {
		return d[:min(len(d), len("sha256:")+7)]
	}
	return flux.ShortRevision(rev)
}

func looksLikeVersion(s string) bool {
	s = strings.TrimPrefix(s, "v")
	return s != "" && unicode.IsDigit(rune(s[0])) && strings.Contains(s, ".") && !strings.Contains(s, ":")
}

// appNamer derives an app's name from an object's: names commonly carry
// the environment or the workload cluster ("payments-api-prod",
// "prod-euw1-infra"), which the app view drops to line environments up.
type appNamer struct {
	tokens []string
}

func newAppNamer(srcs []fleetSource) *appNamer {
	set := map[string]bool{}
	for _, w := range []string{"dev", "development", "test", "qa", "uat", "stg", "stage", "staging", "preprod", "prod", "production", "prd"} {
		set[w] = true
	}
	for _, src := range srcs {
		for _, v := range []string{src.Info.Name, src.Info.Tier} {
			if v != "" {
				set[strings.ToLower(v)] = true
			}
		}
		for _, w := range src.Info.Workloads {
			for _, v := range []string{w.Name, targetName(w.SecretRef)} {
				if v != "" {
					set[strings.ToLower(v)] = true
				}
			}
		}
	}
	n := &appNamer{tokens: slices.Collect(mapsKeys(set))}
	n.sort()
	return n
}

// add adds tokens: names of workload clusters found deploying.
func (n *appNamer) add(tokens ...string) {
	for _, t := range tokens {
		if t = strings.ToLower(t); t != "" && !slices.Contains(n.tokens, t) {
			n.tokens = append(n.tokens, t)
		}
	}
	n.sort()
}

// sort puts the longest tokens first, so "prod-euw1" goes before "prod".
func (n *appNamer) sort() {
	slices.SortFunc(n.tokens, func(a, b string) int { return cmp.Or(cmp.Compare(len(b), len(a)), cmp.Compare(a, b)) })
}

// key is the app an object belongs to: its name without the environment or
// workload cluster, and without a version ("gitlab-1.0.0-dev1" → "gitlab").
func (n *appNamer) key(name string) string {
	k, _ := n.parse(name)
	return k
}

// variantKey is the app a versioned variant source belongs to, as kmbldr
// names them (<app>-<ver>-<env>), and whether name is one.
func (n *appNamer) variantKey(name string) (string, bool) {
	return n.parse(name)
}

func (n *appNamer) parse(name string) (key string, versioned bool) {
	out := n.cutSuffix(strings.ToLower(name))
	if i := strings.LastIndexByte(out, '-'); i > 0 && looksLikeVersion(out[i+1:]) {
		out, versioned = n.cutSuffix(out[:i]), true
	} else if i > 0 {
		// <app>-<ver>-<env> where env is no cluster this app knows.
		if j := strings.LastIndexByte(out[:i], '-'); j > 0 && looksLikeVersion(out[j+1:i]) {
			out, versioned = out[:j], true
		}
	}
	for _, t := range n.tokens {
		if s, ok := strings.CutPrefix(out, t+"-"); ok && s != "" {
			out = s
			break
		}
	}
	return out, versioned
}

func (n *appNamer) cutSuffix(s string) string {
	for _, t := range n.tokens {
		if out, ok := strings.CutSuffix(s, "-"+t); ok && out != "" {
			return out
		}
	}
	return s
}

// version drops the environment from a per-environment tag: "2.0.0-dev1"
// is build stream 2.0.0 in dev1, the same stream as "2.0.0-dev2".
func (n *appNamer) version(v string) string {
	low := strings.ToLower(v)
	for _, t := range n.tokens {
		if s, ok := strings.CutSuffix(low, "-"+t); ok && looksLikeVersion(s) {
			return v[:len(s)]
		}
	}
	return v
}

// keyApps names each deployment's app. A Kustomization fed by a versioned
// variant source takes the source's app, and so does what it applies: with
// kmbldr one variant feeds a Kustomization per workload cluster plus
// <app>-shared, and their HelmReleases, whatever those are called.
func (f *fleet) keyApps(deps []*appDeployment) {
	kustomizations := map[string]*appDeployment{}
	for _, d := range deps {
		if d.Kind != "Kustomization" {
			continue
		}
		kustomizations[d.Cluster+"/"+d.Namespace+"/"+d.Name] = d
		if d.SourceKind == "OCIRepository" {
			d.App, d.variant = f.namer.variantKey(d.SourceName)
		}
	}
	for _, d := range deps {
		if d.variant {
			continue
		}
		d.App = f.namer.key(d.Name)
		if via := kustomizations[d.Cluster+"/"+d.AppliedBy]; d.AppliedBy != "" && via != nil && via.variant {
			d.App = via.App
		}
	}
}

// markDelivery marks the app's Kustomizations on management clusters that
// deliver it to workload clusters: one that applied its remote
// HelmReleases, or one keyed by its variant source in a cluster where the
// app runs on workload clusters (<app>-shared, which applies chart sources).
func (a *fleetApp) markDelivery() {
	remote := map[string]bool{}  // clusters where the app runs remotely
	applied := map[string]bool{} // cluster/ns/name of Kustomizations that applied remote deployments
	for _, d := range a.Deployments {
		if !d.Local {
			remote[d.Cluster] = true
			if d.AppliedBy != "" {
				applied[d.Cluster+"/"+d.AppliedBy] = true
			}
		}
	}
	delivery := map[string]*appDeployment{}
	for _, d := range a.Deployments {
		if d.Kind == "Kustomization" && d.Local && remote[d.Cluster] &&
			(d.variant || applied[d.Cluster+"/"+d.Namespace+"/"+d.Name]) {
			d.Delivery = true
			delivery[d.Cluster+"/"+d.Namespace+"/"+d.Name] = d
		}
	}
	for _, d := range a.Deployments {
		if d.AppliedBy != "" {
			d.via = delivery[d.Cluster+"/"+d.AppliedBy]
		}
	}
}

// remoteKey identifies the workload cluster a row deploys to, and names it.
// A kubeconfig Secret with a generic name ("kubeconfig") names no cluster:
// HelmReleases in cluster-<name> namespaces each read their own, so the
// namespace tells them apart.
func remoteKey(row flux.Row) (key, name string) {
	if row.RemoteTarget == "" {
		return "", ""
	}
	name = targetName(row.RemoteTarget)
	switch strings.ToLower(name) {
	case "kubeconfig", "kube-config", "kubecfg", "config", "value", "admin-kubeconfig":
		return row.Namespace + "/" + row.RemoteTarget, cmp.Or(strings.TrimPrefix(row.Namespace, "cluster-"), name)
	}
	return row.RemoteTarget, name
}

// --- Needs attention ---

// cardAction is a button on an attention card.
type cardAction struct {
	Label   string
	URL     string
	Post    bool   // hx-post (an action) rather than hx-get
	Target  string // "#drawer" or "#modal" for GETs; "" links to URL
	Primary bool
}

// attentionCard is one thing in the fleet that needs a person.
type attentionCard struct {
	Severity     string // critical, warning, action, info
	Icon         string
	Title        string
	ResourceKind string
	Detail       string
	Cluster      string
	Where        string // the workload cluster or management cluster it affects
	Since        time.Time
	Impacts      []string // downstream objects failing because of it
	Actions      []cardAction
	rank         int
}

func severityRank(s string) int {
	switch s {
	case "critical":
		return 0
	case "action":
		return 1
	case "warning":
		return 2
	}
	return 3
}

// attention lists what needs a person across the fleet, most urgent first.
func (s *Server) attention(r *http.Request, f *fleet, lanes []*lane, requests []requestView) []attentionCard {
	ctx := r.Context()
	var cards []attentionCard
	for _, c := range f.Clusters {
		if !c.Reachable {
			cards = append(cards, attentionCard{
				Severity: "critical", Icon: "plug", Cluster: c.Info.Name, Where: c.Info.Name,
				Title:  c.Info.Name + " is unreachable",
				Detail: cmp.Or(c.Err, "fluxcd-ui cannot reach the cluster's API server; its objects are not shown."),
			})
		}
		for _, ctl := range c.Controllers {
			if !ctl.Healthy {
				cards = append(cards, attentionCard{
					Severity: "critical", Icon: "cpu", Cluster: c.Info.Name, Where: c.Info.Name,
					Title:  ctl.Name + " is unhealthy on " + c.Info.Name,
					Detail: fmt.Sprintf("%d/%d ready, %d restarts. %s", ctl.Ready, ctl.Total, ctl.Restarts, ctl.Message),
					Since:  ctl.StartedAt,
				})
			}
		}
		if c.Info.Freeze.Active {
			card := attentionCard{
				Severity: "info", Icon: "snow", Cluster: c.Info.Name, Where: c.Info.Name,
				Title:  c.Info.Name + " is frozen",
				Detail: strings.TrimSpace(c.Info.Freeze.Reason + " · by " + c.Info.Freeze.By),
				Since:  c.Info.Freeze.Since,
			}
			if ns := c.Info.Freeze.Namespaces; len(ns) > 0 {
				card.Title = c.Info.Name + " freeze · " + strings.Join(ns, ", ")
			}
			if !c.Info.Freeze.ExpiresAt.IsZero() {
				card.Detail += " · until " + c.Info.Freeze.ExpiresAt.Local().Format("Mon 15:04")
			}
			if s.opts.Actions {
				card.Actions = append(card.Actions, cardAction{Label: "Unfreeze", URL: "/clusters/" + c.Info.Name + "/unfreeze", Post: true})
			}
			cards = append(cards, card)
		}
	}
	cards = append(cards, s.failureCards(ctx, f)...)

	for _, req := range requests {
		if !req.Status.Open() {
			continue
		}
		card := attentionCard{
			Severity: "action", Icon: "check", Cluster: req.To, Where: req.To,
			Title:  "Approve " + req.Name + " " + req.Shown() + " → " + req.To,
			Detail: fmt.Sprintf("Requested by %s · %d/%d approvals", req.RequestedBy, len(req.Approvals), req.MinApprovals),
			Since:  req.Created,
		}
		if !req.CanApprove {
			card.Severity = "info"
			card.Title = "Awaiting approval · " + req.Name
			if req.Status == release.RequestApproved {
				card.Title = "Approved · waiting to release " + req.Name
			}
		}
		if w := req.Waiting; w != "" {
			card.Detail += " · " + w
		}
		if req.CanApprove {
			card.Actions = append(card.Actions, cardAction{Label: "Approve", URL: "/promotions/requests/" + req.ID + "/approve", Post: true, Primary: true})
		}
		card.Actions = append(card.Actions, cardAction{Label: "Review", URL: "/promotions?lane=" + url.QueryEscape(req.KindID+"-"+req.Namespace+"-"+req.Name) + "#request-" + req.ID})
		cards = append(cards, card)
	}

	for _, l := range primaryLanes(lanes) {
		for _, st := range l.Stages {
			t := st.Transition
			if t == nil {
				continue
			}
			switch t.Kind {
			case "blocked":
				cards = append(cards, attentionCard{
					Severity: "warning", Icon: "ban", Cluster: st.Cell.Cluster, Where: st.Cell.Cluster,
					Title:   l.Name + " " + st.Cell.PromoteLabel + " is blocked from " + st.Cell.Cluster,
					Detail:  cmp.Or(st.Cell.Blocked, t.Label) + " · " + t.Detail,
					Actions: []cardAction{{Label: "Open release", URL: "/promotions?lane=" + url.QueryEscape(l.ID)}},
				})
			case "held":
				// Automatic stages open a request themselves after proof. Until
				// then the release is visible in the flow, with no decision due.
				if t.Auto || t.PreviewURL == "" || !s.opts.Actions {
					continue
				}
				cards = append(cards, attentionCard{
					Severity: "action", Icon: "lock", Cluster: st.Cell.Cluster, Where: st.Cell.Cluster,
					Title:   "New build waiting at the " + st.Cell.Cluster + " gate for " + l.Name,
					Detail:  "Pending " + shortDigestLabel(st.Cell.GatePendingDigest) + " · held until released",
					Actions: []cardAction{{Label: "Release gate", URL: t.PreviewURL, Target: "#modal", Primary: true}},
				})
			case "promote":
				if !t.Ready {
					continue
				}
				cards = append(cards, attentionCard{
					Severity: "action", Icon: "arrow", Cluster: st.Cell.Cluster, Where: st.Cell.Cluster,
					Title:   "Promote " + l.Name + " " + st.Cell.PromoteLabel + " → " + st.Cell.Cluster,
					Detail:  st.Cell.Label + " runs there · " + st.Cell.BumpType + " behind " + st.Cell.PromoteFrom,
					Actions: []cardAction{{Label: "Promote…", URL: t.PreviewURL, Target: "#modal", Primary: true}},
					rank:    1,
				})
			case "approval-needed":
				if !t.Ready {
					continue
				}
				cards = append(cards, attentionCard{
					Severity: "action", Icon: "arrow", Cluster: st.Cell.Cluster, Where: st.Cell.Cluster,
					Title:   l.Name + " " + st.Cell.PromoteLabel + " is ready for " + st.Cell.Cluster,
					Detail:  t.Detail + " · " + st.Cell.Cluster + " needs an approved request",
					Actions: []cardAction{{Label: "Request " + st.Cell.PromoteLabel + " → " + st.Cell.Cluster, URL: t.PreviewURL, Target: "#modal", Primary: true}},
					rank:    2,
				})
			}
		}
	}

	slices.SortStableFunc(cards, func(a, b attentionCard) int {
		return cmp.Or(cmp.Compare(severityRank(a.Severity), severityRank(b.Severity)), cmp.Compare(a.rank, b.rank), b.Since.Compare(a.Since))
	})
	return cards
}

func shortDigestLabel(d string) string {
	if d == "" {
		return "digest"
	}
	return flux.ShortRevision(d)
}

// failureCards groups failing objects by root cause: a source that cannot
// be fetched shows once, with what fails because of it.
func (s *Server) failureCards(ctx context.Context, f *fleet) []attentionCard {
	type failing struct {
		key  string
		root string
		kind flux.Kind
		row  flux.Row
	}
	var cards []attentionCard
	for _, src := range s.fleetSources() {
		if src.Backend == nil {
			continue
		}
		var all []*failing
		byKey := map[string]*failing{}
		for _, k := range flux.Kinds {
			st := src.Backend.State(k.ID)
			if !st.Installed || !st.Synced {
				continue
			}
			rows, err := src.Backend.List(ctx, k)
			if err != nil {
				continue
			}
			for _, row := range rows {
				if row.Status.State != flux.StateFailed {
					continue
				}
				fo := &failing{key: k.GVK.Kind + "/" + row.Namespace + "/" + row.Name, kind: k, row: row}
				fo.root = fo.key
				all = append(all, fo)
				byKey[fo.key] = fo
			}
		}
		// The deepest failing object up the source and dependsOn chain.
		if db, ok := src.Backend.(diagnosticBackend); ok {
			for _, fo := range all {
				dg := db.Diagnose(ctx, fo.kind, fo.row.Namespace, fo.row.Name)
				if dg == nil {
					continue
				}
				for _, step := range dg.CausalChain {
					k := step.Kind + "/" + step.Namespace + "/" + step.Name
					if k != fo.key && byKey[k] != nil && step.Relation != "target" {
						fo.root = k
					}
				}
			}
		}
		// Compress each chain before grouping. A dependsOn cycle has no
		// natural root, so choose one member and keep diagnosis available.
		resolved := map[string]bool{}
		for _, fo := range all {
			var path []*failing
			at := fo
			for !resolved[at.key] && at.root != at.key {
				resolved[at.key] = true
				path = append(path, at)
				at = byKey[at.root]
			}
			root := at.root
			for _, member := range path {
				member.root = root
			}
		}
		index := map[string]int{}
		for _, fo := range all {
			if fo.root != fo.key {
				continue
			}
			qs := "?cluster=" + url.QueryEscape(src.Info.Name)
			path := "/objects/" + fo.kind.ID + "/" + fo.row.Namespace + "/" + fo.row.Name
			card := attentionCard{
				Severity: "critical", Icon: "x", Cluster: src.Info.Name, Where: whereOf(f, src.Info.Name, fo.row),
				Title: fo.row.Namespace + "/" + fo.row.Name, ResourceKind: fo.kind.GVK.Kind,
				Detail:  cmp.Or(fo.row.Status.Message, fo.row.Status.Reason),
				Since:   fo.row.Updated,
				Actions: []cardAction{{Label: "Diagnose", URL: path + qs, Target: "#drawer", Primary: true}},
			}
			if s.opts.Actions {
				card.Actions = append(card.Actions, cardAction{Label: "Reconcile", URL: path + "/reconcile-with-source" + qs, Post: true})
			}
			index[fo.key] = len(cards)
			cards = append(cards, card)
		}
		for _, fo := range all {
			if fo.root == fo.key {
				continue
			}
			if i, ok := index[fo.root]; ok {
				cards[i].Impacts = append(cards[i].Impacts, fo.kind.GVK.Kind+" "+fo.row.Namespace+"/"+fo.row.Name)
			}
		}
	}
	return cards
}

// whereOf names where an object deploys: its workload cluster, or the
// management cluster.
func whereOf(f *fleet, clusterName string, row flux.Row) string {
	key, name := remoteKey(row)
	if key == "" {
		return clusterName
	}
	for _, c := range f.Clusters {
		if c.Info.Name != clusterName {
			continue
		}
		for _, t := range c.Targets {
			if t.Key == key {
				return t.Name
			}
		}
	}
	return name
}

// --- Activity ---

type activityItem struct {
	Time    time.Time
	Tone    string // ok, fail, warn, info, pending
	Icon    string // deploy, rollback, audit, change
	Title   string
	Detail  string
	Cluster string
	By      string
	URL     string // drawer URL
}

// activity merges deployments, operator actions and recent reconciliations,
// newest first.
func (s *Server) activity(ctx context.Context, f *fleet, limit int) []activityItem {
	var items []activityItem
	if rel := s.opts.Release; rel != nil && rel.History != nil {
		deps, _ := rel.History.List(ctx) // newest first
		for _, d := range deps[:min(len(deps), limit)] {
			it := activityItem{
				Time: d.Time, Cluster: d.Cluster, By: d.By, Icon: "deploy",
				Title: d.Name + " " + cmp.Or(d.Label, d.Version) + " → " + d.Cluster,
				URL:   "/objects/" + d.KindID + "/" + d.Namespace + "/" + d.Name + "?cluster=" + url.QueryEscape(d.Cluster),
			}
			prev := cmp.Or(d.PreviousLabel, d.PreviousVersion)
			trigger := map[string]string{"auto": "auto-promoted", "approval": "approved", "manual": "promoted", "rollback": "rollback requested"}[d.Trigger]
			it.Detail = strings.TrimSpace(cmp.Or(trigger, d.Trigger) + " from " + cmp.Or(prev, "nothing") + " · " + d.Mode)
			switch d.Result {
			case release.ResultSucceeded:
				it.Tone = "ok"
			case release.ResultSuperseded:
				it.Tone = "info"
				it.Detail += " · superseded"
			case release.ResultPending:
				it.Tone = "pending"
				it.Detail += " · verifying"
			case release.ResultRolledBack:
				it.Tone, it.Icon = "fail", "rollback"
				it.Detail += " · rolled back"
			case release.ResultFailed:
				it.Tone = "fail"
				it.Detail += " · failed verification"
			}
			if d.Trigger == "rollback" {
				it.Icon = "rollback"
			}
			items = append(items, it)
		}
	}
	if s.opts.Audit != nil {
		for _, e := range s.opts.Audit.List("", limit) {
			if e.Status == audit.StatusOK && (e.Action == "promote" || strings.HasPrefix(e.Action, "auto-")) {
				continue // a deployment above
			}
			tone := "info"
			switch e.Status {
			case audit.StatusDenied:
				tone = "warn"
			case audit.StatusError:
				tone = "fail"
			}
			items = append(items, activityItem{
				Time: e.Time, Cluster: e.Cluster, By: e.User, Icon: "audit", Tone: tone,
				Title:  strings.ReplaceAll(e.Action, "-", " ") + " · " + e.Target,
				Detail: cmp.Or(e.Error, e.Detail),
			})
		}
	}
	// Objects that changed in the last day: upgrades and failures that no
	// one triggered here.
	cutoff := time.Now().Add(-24 * time.Hour)
	for _, a := range f.Apps {
		for _, d := range a.Deployments {
			if d.Updated.Before(cutoff) {
				continue
			}
			tone := "info"
			switch d.State {
			case flux.StateFailed:
				tone = "fail"
			case flux.StateReady:
				tone = "ok"
			case flux.StateProgressing:
				tone = "pending"
			}
			where := d.TargetName
			if d.Local {
				where = d.Cluster + " (mgmt)"
			}
			items = append(items, activityItem{
				Time: d.Updated, Cluster: d.Cluster, Icon: "change", Tone: tone,
				Title:  d.Name + " " + strings.ToLower(string(d.State)) + " on " + where,
				Detail: clip(cmp.Or(d.Message, d.Reason), 140),
				URL:    d.DrawerURL(),
			})
		}
	}
	slices.SortStableFunc(items, func(a, b activityItem) int { return b.Time.Compare(a.Time) })
	if len(items) > limit {
		items = items[:limit]
	}
	return items
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.TrimSpace(s[:n]) + "…"
}

// appNamer is the fleet's namer, which knows the workload clusters found
// deploying; without a fleet, one from the configured clusters.
func (f *fleet) appNamer(s *Server) *appNamer {
	if f != nil && f.namer != nil {
		return f.namer
	}
	return newAppNamer(s.fleetSources())
}

// nameVersions gives deployments that applied an environment tag
// ("staging@sha256:…") the version their OCI source was pushed as, and
// deployments of the same artifact one name: a digest promoted from tag to
// tag is one version wherever it runs.
func nameVersions(deps []*appDeployment, labels map[string]flux.Row) {
	byDigest := map[string]string{}
	for _, d := range deps {
		if src, ok := labels[d.Cluster+"/"+d.SourceKind+"/"+cmp.Or(d.SourceNS, d.Namespace)+"/"+d.SourceName]; ok &&
			d.Digest != "" && revisionDigest(src.Revision) == d.Digest {
			d.Version = sourceVersion(src.Label)
		}
		if d.Digest != "" && looksLikeVersion(d.Version) {
			byDigest[d.Digest] = cmp.Or(byDigest[d.Digest], d.Version)
		}
	}
	for _, d := range deps {
		if v := byDigest[d.Digest]; v != "" && !looksLikeVersion(d.Version) {
			d.Version = v
		}
	}
}

// revisionDigest is the artifact digest a revision names: "sha256:…" in
// "1.4.2@sha256:…", "staging@sha256:…" or a bare digest.
func revisionDigest(rev string) string {
	if _, d, ok := strings.Cut(rev, "@"); ok {
		rev = d
	}
	if strings.HasPrefix(rev, "sha256:") {
		return rev
	}
	return ""
}

// sourceVersion is the version an OCI label names: "1.3.0" in
// "1.3.0@sha1:451484e" or "1.3.0/1796790109", else the label.
func sourceVersion(label string) string {
	if i := strings.IndexAny(label, "@/"); i > 0 && looksLikeVersion(label[:i]) {
		return label[:i]
	}
	return label
}
