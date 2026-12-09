package store

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

// GraphNode is one Flux object positioned in the interactive SVG topology DAG.
type GraphNode struct {
	ID              string // kindID/namespace/name
	KindID          string
	Kind            string
	KindShort       string // compact badge: OCI, GIT, KS, HR, HC, RS, ...
	Namespace       string
	Name            string
	Label           string // truncated display label that fits inside W
	Revision        string
	State           flux.State
	Message         string
	ErrorSnippet    string // concise 1-line status/error preview for the card
	GateHeld        bool   // managed by freeze-gate hold
	Frozen          bool   // suspended by cluster freeze
	RemoteTarget    string // spec.kubeConfig.secretRef.name when deploying to a remote cluster
	AppliedBy       string // parent Kustomization/Flux Operator applying this object
	UpstreamCount   int    // transitive upstream prerequisites
	DownstreamCount int    // transitive downstream impact ("what-if" blast radius)
	Blasted         bool   // true if failing or downstream of a failing node
	Focused         bool   // true if directly matched by ?focus= or ?q=
	Layer           int
	X, Y            int
	W, H            int
}

// GraphEdge connects an upstream source, dependsOn, or parent-ownership object
// to a dependent.
type GraphEdge struct {
	FromID  string
	ToID    string
	Kind    string // "source", "dependsOn", or "applies"
	Blasted bool
	Path    string // SVG cubic bezier path
}

// GraphGroup represents one connected lineage stack (e.g. an app's source,
// chart, Kustomization, and HelmRelease chain).
type GraphGroup struct {
	ID          string // representative node ID (used in ?focus=)
	Label       string // human-readable stack name
	Namespace   string
	KindSummary string // e.g. "1 OCI · 1 KS · 2 HR"
	SearchTerms string // space-separated member names for instant client-side stack filtering
	Nodes       int
	Failing     int
	Blasted     int
	Held        int
	Frozen      int
	SharedHub   bool
	Selected    bool
	X, Y        int // bounding box in SVG when rendered
	W, H        int
}

// GraphColumn describes a semantic layer header above a focused DAG.
type GraphColumn struct {
	Label string
	X, W  int
}

// TopologyFilter selects which slice of the cluster's Flux graph to render.
type TopologyFilter struct {
	Namespace        string
	Query            string // substring match; keeps matched nodes + full upstream/downstream lineage
	Focus            string // node ID (or group root ID); keeps its connected lineage stack
	OnlyFailing      bool
	ShowAll          bool // bypass auto-focus on large clusters (> autoFocusThreshold nodes)
	IncludeOwnership bool // include parent Kustomization / Flux Operator "applies" edges
}

// TopologyGraph is a server-laid-out SVG DAG of Flux objects in a cluster.
type TopologyGraph struct {
	Nodes          []GraphNode
	Edges          []GraphEdge
	Groups         []GraphGroup  // all connected stacks for the sidebar & Health Map
	RenderedGroups []GraphGroup  // group frames laid out in the SVG canvas
	Columns        []GraphColumn // layer headers for single-stack focused DAGs
	Namespaces     []string      // sorted namespaces across the cluster
	Width          int
	Height         int
	TotalNodes     int // total nodes in cluster/namespace before focus/filter
	ReadyCount     int
	Failing        int
	Blasted        int
	SuspendedCount int
	HeldCount      int
	OnlyFailing    bool
	AutoFocused    bool
	FocusedLabel   string
	// LineageJSON holds compact client-side adjacency for 0ms hover tracing
	// and what-if blast-radius impact simulation.
	LineageJSON string
}

const (
	nodeW              = 256
	nodeH              = 74
	layerGap           = 80
	rowGap             = 18
	groupPadX          = 18
	groupPadTop        = 36
	groupPadBot        = 18
	groupGap           = 26
	padX               = 28
	padY               = 28
	shelfTargetWidth   = 1560
	autoFocusThreshold = 40
	sharedHubFanout    = 5
)

var kindShortBadge = map[string]string{
	"gitrepositories":   "GIT",
	"ocirepositories":   "OCI",
	"helmrepositories":  "REPO",
	"buckets":           "BKT",
	"imagerepositories": "IMG",
	"helmcharts":        "CHART",
	"imagepolicies":     "POL",
	"kustomizations":    "KS",
	"helmreleases":      "HR",
	"resourcesets":      "RS",
}

// Topology builds a layered GitOps lineage DAG (Sources -> Charts -> Delivery
// with dependsOn topological sub-layering and red blast-radius propagation).
func (s *Store) Topology(ctx context.Context, namespace string, onlyFailing bool) *TopologyGraph {
	return s.TopologyFiltered(ctx, TopologyFilter{
		Namespace:   namespace,
		OnlyFailing: onlyFailing,
		ShowAll:     true,
	})
}

// TopologyFiltered builds a connected-component GitOps lineage DAG that scales
// cleanly to hundreds of Flux objects: stacks are indexed in Groups, shared
// source hubs do not collapse unrelated apps into a hairball, large clusters
// auto-focus on failures or the top stack (unless ShowAll is set), nodes are
// ordered by barycenter, and exact upstream/downstream impact counts are
// precomputed for hover lineage tracing & what-if blast-radius simulation.
func (s *Store) TopologyFiltered(ctx context.Context, f TopologyFilter) *TopologyGraph {
	nodes := map[string]*GraphNode{}
	nsSet := map[string]bool{}
	var edges []GraphEdge

	layerFor := map[string]int{
		"gitrepositories":   0,
		"ocirepositories":   0,
		"helmrepositories":  0,
		"buckets":           0,
		"imagerepositories": 0,
		"helmcharts":        1,
		"imagepolicies":     1,
		"kustomizations":    2,
		"helmreleases":      2,
		"resourcesets":      2,
	}

	readyCount, suspendedCount, heldCount := 0, 0, 0

	for _, k := range flux.Kinds {
		layer, want := layerFor[k.ID]
		if !want || !s.State(k.ID).Synced {
			continue
		}
		list := k.NewListFor(s.State(k.ID).GVK)
		if err := s.reader.List(ctx, list, client.UnsafeDisableDeepCopy); err != nil {
			continue
		}
		items, err := apimeta.ExtractList(list)
		if err != nil {
			continue
		}
		for _, item := range items {
			obj, ok := item.(client.Object)
			if !ok {
				continue
			}
			ns, name := obj.GetNamespace(), obj.GetName()
			if ns != "" {
				nsSet[ns] = true
			}
			if f.Namespace != "" && ns != f.Namespace {
				continue
			}
			d := k.Describe(obj)
			id := k.ID + "/" + ns + "/" + name
			fullLabel := name
			if f.Namespace == "" && ns != "" {
				fullLabel = ns + "/" + name
			}
			ann := obj.GetAnnotations()
			gateHeld := ParseGateHold(ann) != nil
			frozen := ann[FreezeAnnotation] != ""
			appliedBy, _ := gitOpsOwnerFromLabels(obj.GetLabels(), ns)

			switch d.Status.State {
			case flux.StateReady:
				readyCount++
			case flux.StateSuspended:
				suspendedCount++
			}
			if gateHeld {
				heldCount++
			}

			errSnippet := ""
			if d.Status.State == flux.StateFailed || d.Status.State == flux.StateProgressing {
				line := strings.TrimSpace(strings.Split(d.Status.Message, "\n")[0])
				errSnippet = truncateText(line, 34)
			}

			n := &GraphNode{
				ID:           id,
				KindID:       k.ID,
				Kind:         k.GVK.Kind,
				KindShort:    cmp.Or(kindShortBadge[k.ID], k.GVK.Kind),
				Namespace:    ns,
				Name:         name,
				Label:        truncateText(fullLabel, 29),
				Revision:     truncateText(flux.ShortRevision(d.Revision), 15),
				State:        d.Status.State,
				Message:      d.Status.Message,
				ErrorSnippet: errSnippet,
				GateHeld:     gateHeld,
				Frozen:       frozen,
				AppliedBy:    appliedBy,
				Layer:        layer,
				W:            nodeW,
				H:            nodeH,
			}
			nodes[id] = n

			switch o := obj.(type) {
			case *kustomizev1.Kustomization:
				if o.Spec.KubeConfig != nil && o.Spec.KubeConfig.SecretRef != nil && o.Spec.KubeConfig.SecretRef.Name != "" {
					n.RemoteTarget = o.Spec.KubeConfig.SecretRef.Name
				}
				if ref := o.Spec.SourceRef; ref.Name != "" {
					if sk, ok := flux.KindByGroupKind(sourcev1.GroupVersion.Group, ref.Kind); ok {
						srcNS := cmp.Or(ref.Namespace, o.Namespace)
						edges = append(edges, GraphEdge{FromID: sk.ID + "/" + srcNS + "/" + ref.Name, ToID: id, Kind: "source"})
					}
				}
				for _, dep := range o.Spec.DependsOn {
					depNS := cmp.Or(dep.Namespace, o.Namespace)
					edges = append(edges, GraphEdge{FromID: "kustomizations/" + depNS + "/" + dep.Name, ToID: id, Kind: "dependsOn"})
				}
			case *helmv2.HelmRelease:
				if o.Spec.KubeConfig != nil && o.Spec.KubeConfig.SecretRef != nil && o.Spec.KubeConfig.SecretRef.Name != "" {
					n.RemoteTarget = o.Spec.KubeConfig.SecretRef.Name
				}
				if chartRef, ok := helmReleaseChart(o); ok {
					if sk, ok := flux.KindByGroupKind(sourcev1.GroupVersion.Group, chartRef.Kind); ok {
						edges = append(edges, GraphEdge{FromID: sk.ID + "/" + chartRef.Namespace + "/" + chartRef.Name, ToID: id, Kind: "source"})
					}
				}
				for _, dep := range o.Spec.DependsOn {
					depNS := cmp.Or(dep.Namespace, o.Namespace)
					edges = append(edges, GraphEdge{FromID: "helmreleases/" + depNS + "/" + dep.Name, ToID: id, Kind: "dependsOn"})
				}
			case *sourcev1.HelmChart:
				if ref := o.Spec.SourceRef; ref.Name != "" {
					if sk, ok := flux.KindByGroupKind(sourcev1.GroupVersion.Group, ref.Kind); ok {
						edges = append(edges, GraphEdge{FromID: sk.ID + "/" + o.Namespace + "/" + ref.Name, ToID: id, Kind: "source"})
					}
				}
			}

			// Optional GitOps ownership edges ("applied by Kustomization / ResourceSet").
			if f.IncludeOwnership && appliedBy != "" {
				if rest, ok := strings.CutPrefix(appliedBy, "flux-operator:"); ok {
					edges = append(edges, GraphEdge{FromID: "resourcesets/" + rest, ToID: id, Kind: "applies"})
				} else {
					edges = append(edges, GraphEdge{FromID: "kustomizations/" + appliedBy, ToID: id, Kind: "applies"})
				}
			}
		}
	}

	// Deduplicate valid edges and build adjacency maps.
	type edgeKey struct{ from, to, kind string }
	seenEdge := map[edgeKey]bool{}
	validEdges := make([]GraphEdge, 0, len(edges))
	outAdj := map[string][]string{}
	inAdj := map[string][]string{}
	undir := map[string][]string{}
	for _, e := range edges {
		if nodes[e.FromID] == nil || nodes[e.ToID] == nil || e.FromID == e.ToID {
			continue
		}
		ek := edgeKey{e.FromID, e.ToID, e.Kind}
		if seenEdge[ek] {
			continue
		}
		seenEdge[ek] = true
		validEdges = append(validEdges, e)
		outAdj[e.FromID] = append(outAdj[e.FromID], e.ToID)
		inAdj[e.ToID] = append(inAdj[e.ToID], e.FromID)
		undir[e.FromID] = append(undir[e.FromID], e.ToID)
		undir[e.ToID] = append(undir[e.ToID], e.FromID)
	}

	// Topological layering (push downstream targets right of their prerequisites).
	for range 10 {
		changed := false
		for _, e := range validEdges {
			from, to := nodes[e.FromID], nodes[e.ToID]
			if to.Layer <= from.Layer {
				to.Layer = from.Layer + 1
				changed = true
			}
		}
		if !changed {
			break
		}
	}

	// Precompute transitive upstream & downstream counts per node (for What-If
	// blast-radius impact badges and hover telemetry).
	for id, n := range nodes {
		n.UpstreamCount = countReachable(id, inAdj)
		n.DownstreamCount = countReachable(id, outAdj)
	}

	// Blast-radius BFS from every failing node.
	var queue []string
	failingCount := 0
	for _, n := range nodes {
		if n.State == flux.StateFailed {
			n.Blasted = true
			failingCount++
			queue = append(queue, n.ID)
		}
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, nxt := range outAdj[cur] {
			if !nodes[nxt].Blasted {
				nodes[nxt].Blasted = true
				queue = append(queue, nxt)
			}
		}
	}
	totalBlasted := 0
	for _, n := range nodes {
		if n.Blasted {
			totalBlasted++
		}
	}

	// Identify high-fanout shared hubs so unrelated apps sharing one repo or
	// umbrella Kustomization are indexed as independent stacks.
	sharedHubs := map[string]bool{}
	for id, outs := range outAdj {
		if len(outs) > sharedHubFanout {
			sharedHubs[id] = true
		}
	}

	type component struct {
		group   GraphGroup
		nodeIDs []string
	}
	visited := map[string]bool{}
	allIDs := make([]string, 0, len(nodes))
	for id := range nodes {
		allIDs = append(allIDs, id)
	}
	slices.Sort(allIDs)

	var comps []component
	nodeToComp := map[string]int{}
	for _, start := range allIDs {
		if visited[start] || sharedHubs[start] {
			continue
		}
		var memberIDs []string
		q := []string{start}
		visited[start] = true
		for len(q) > 0 {
			cur := q[0]
			q = q[1:]
			memberIDs = append(memberIDs, cur)
			for _, nb := range undir[cur] {
				if !visited[nb] && !sharedHubs[nb] {
					visited[nb] = true
					q = append(q, nb)
				}
			}
		}
		slices.Sort(memberIDs)
		compFailing, compBlasted, compHeld, compFrozen := 0, 0, 0, 0
		kindCounts := map[string]int{}
		var rep *GraphNode
		for _, id := range memberIDs {
			n := nodes[id]
			kindCounts[n.KindShort]++
			if n.State == flux.StateFailed {
				compFailing++
			}
			if n.Blasted {
				compBlasted++
			}
			if n.GateHeld {
				compHeld++
			}
			if n.Frozen {
				compFrozen++
			}
			if rep == nil || betterGroupRep(n, rep, len(outAdj[n.ID]), len(outAdj[rep.ID])) {
				rep = n
			}
		}
		label := rep.Name
		if rep.Namespace != "" && f.Namespace == "" {
			label = rep.Namespace + "/" + rep.Name
		}
		memberNames := make([]string, 0, len(memberIDs))
		for _, mid := range memberIDs {
			memberNames = append(memberNames, nodes[mid].Name)
		}
		comps = append(comps, component{
			group: GraphGroup{
				ID:          rep.ID,
				Label:       label,
				Namespace:   rep.Namespace,
				KindSummary: formatKindSummary(kindCounts),
				SearchTerms: strings.Join(memberNames, " "),
				Nodes:       len(memberIDs),
				Failing:     compFailing,
				Blasted:     compBlasted,
				Held:        compHeld,
				Frozen:      compFrozen,
			},
			nodeIDs: memberIDs,
		})
	}
	for _, id := range allIDs {
		if !sharedHubs[id] {
			continue
		}
		n := nodes[id]
		label := n.Name
		if n.Namespace != "" && f.Namespace == "" {
			label = n.Namespace + "/" + n.Name
		}
		failing, blasted, held, frozen := 0, 0, 0, 0
		if n.State == flux.StateFailed {
			failing = 1
		}
		if n.Blasted {
			blasted = 1
		}
		if n.GateHeld {
			held = 1
		}
		if n.Frozen {
			frozen = 1
		}
		comps = append(comps, component{
			group: GraphGroup{
				ID:          n.ID,
				Label:       label,
				Namespace:   n.Namespace,
				KindSummary: fmt.Sprintf("%s hub · %d downstream", n.KindShort, n.DownstreamCount),
				Nodes:       1 + n.DownstreamCount,
				Failing:     failing,
				Blasted:     blasted,
				Held:        held,
				Frozen:      frozen,
				SharedHub:   true,
			},
			nodeIDs: []string{id},
		})
	}

	// Sort stacks: failing/blasted first, then non-hub multi-node stacks, then hubs, then alphabetical.
	slices.SortFunc(comps, func(a, b component) int {
		if (a.group.Blasted > 0) != (b.group.Blasted > 0) {
			if a.group.Blasted > 0 {
				return -1
			}
			return 1
		}
		if c := cmp.Compare(b.group.Failing, a.group.Failing); c != 0 {
			return c
		}
		if a.group.SharedHub != b.group.SharedHub {
			if a.group.SharedHub {
				return 1
			}
			return -1
		}
		if c := cmp.Compare(b.group.Nodes, a.group.Nodes); c != 0 {
			return c
		}
		return cmp.Compare(a.group.Label, b.group.Label)
	})
	for i, c := range comps {
		for _, id := range c.nodeIDs {
			nodeToComp[id] = i
		}
	}

	// Select which nodes to render on the SVG canvas.
	keep := map[string]bool{}
	autoFocused := false
	focusedLabel := ""
	selectedGroup := -1
	qLower := strings.ToLower(strings.TrimSpace(f.Query))

	switch {
	case f.Focus != "":
		if n := nodes[f.Focus]; n != nil {
			n.Focused = true
			if ci, ok := nodeToComp[f.Focus]; ok {
				selectedGroup = ci
				focusedLabel = comps[ci].group.Label
				for _, id := range comps[ci].nodeIDs {
					keep[id] = true
				}
				walkDirected(comps[ci].nodeIDs, outAdj, inAdj, keep)
			} else {
				focusedLabel = n.Label
				keep[f.Focus] = true
				walkDirected([]string{f.Focus}, outAdj, inAdj, keep)
			}
		}
	case qLower != "":
		var seeds []string
		for _, id := range allIDs {
			n := nodes[id]
			hay := strings.ToLower(n.Namespace + "/" + n.Name + " " + n.Kind + " " + string(n.State) + " " + n.AppliedBy)
			if strings.Contains(hay, qLower) {
				n.Focused = true
				seeds = append(seeds, id)
				keep[id] = true
			}
		}
		walkDirected(seeds, outAdj, inAdj, keep)
		focusedLabel = fmt.Sprintf("Search %q (%d nodes)", f.Query, len(keep))
	case f.OnlyFailing:
		keepBlastRadius(nodes, validEdges, keep)
		focusedLabel = fmt.Sprintf("Blast radius (%d nodes)", len(keep))
	case !f.ShowAll && len(nodes) > autoFocusThreshold:
		autoFocused = true
		if totalBlasted > 0 {
			keepBlastRadius(nodes, validEdges, keep)
			focusedLabel = fmt.Sprintf("Blast radius (%d of %d objects)", len(keep), len(nodes))
		} else if len(comps) > 0 {
			selectedGroup = 0
			focusedLabel = comps[0].group.Label
			for _, id := range comps[0].nodeIDs {
				keep[id] = true
			}
			walkDirected(comps[0].nodeIDs, outAdj, inAdj, keep)
		}
	default:
		for id := range nodes {
			keep[id] = true
		}
		focusedLabel = fmt.Sprintf("All objects (%d)", len(nodes))
	}

	groups := make([]GraphGroup, len(comps))
	for i, c := range comps {
		g := c.group
		if i == selectedGroup {
			g.Selected = true
		}
		groups[i] = g
	}

	// Layout kept components.
	var laid []laidComponent
	singleFocus := selectedGroup >= 0 || f.Focus != "" || qLower != "" || f.OnlyFailing
	if singleFocus {
		var kept []*GraphNode
		for _, id := range allIDs {
			if keep[id] {
				kept = append(kept, nodes[id])
			}
		}
		if len(kept) > 0 {
			laid = append(laid, layoutComponent(GraphGroup{Label: focusedLabel, Nodes: len(kept)}, kept, inAdj))
		}
	} else {
		for _, c := range comps {
			var kept []*GraphNode
			for _, id := range c.nodeIDs {
				if keep[id] {
					kept = append(kept, nodes[id])
				}
			}
			if len(kept) == 0 {
				continue
			}
			laid = append(laid, layoutComponent(c.group, kept, inAdj))
		}
	}

	curX, curY, rowH, maxW := padX, padY, 0, padX
	var finalNodes []GraphNode
	var renderedGroups []GraphGroup
	var columns []GraphColumn
	showFrames := len(laid) > 1
	for _, lc := range laid {
		if curX > padX && curX+lc.w+padX > shelfTargetWidth {
			curX = padX
			curY += rowH + groupGap
			rowH = 0
		}
		g := lc.group
		g.X, g.Y, g.W, g.H = curX, curY, lc.w, lc.h
		if showFrames {
			renderedGroups = append(renderedGroups, g)
		} else {
			for _, col := range lc.columns {
				col.X += curX
				columns = append(columns, col)
			}
		}
		for _, n := range lc.nodes {
			n.X += curX
			n.Y += curY
			finalNodes = append(finalNodes, *n)
		}
		if curX+lc.w > maxW {
			maxW = curX + lc.w
		}
		if lc.h > rowH {
			rowH = lc.h
		}
		curX += lc.w + groupGap
	}

	var finalEdges []GraphEdge
	for _, e := range validEdges {
		if !keep[e.FromID] || !keep[e.ToID] {
			continue
		}
		from, to := nodes[e.FromID], nodes[e.ToID]
		e.Blasted = from.Blasted && to.Blasted
		x1 := from.X + from.W
		y1 := from.Y + from.H/2
		x2 := to.X
		y2 := to.Y + to.H/2
		dx := max((x2-x1)/2, 36)
		e.Path = fmt.Sprintf("M %d %d C %d %d, %d %d, %d %d", x1, y1, x1+dx, y1, x2-dx, y2, x2, y2)
		finalEdges = append(finalEdges, e)
	}

	// Build compact client-side lineage JSON for 0ms hover tracing + what-if simulation.
	type jsNodeMeta struct {
		Label string   `json:"l"`
		Kind  string   `json:"k"`
		State string   `json:"s"`
		Up    []string `json:"u,omitempty"`
		Down  []string `json:"d,omitempty"`
		DownN int      `json:"dn"`
		UpN   int      `json:"un"`
	}
	jsMap := make(map[string]jsNodeMeta, len(finalNodes))
	for _, n := range finalNodes {
		var ups, downs []string
		for _, p := range inAdj[n.ID] {
			if keep[p] {
				ups = append(ups, p)
			}
		}
		for _, nxt := range outAdj[n.ID] {
			if keep[nxt] {
				downs = append(downs, nxt)
			}
		}
		jsMap[n.ID] = jsNodeMeta{
			Label: n.Namespace + "/" + n.Name,
			Kind:  n.Kind,
			State: string(n.State),
			Up:    ups,
			Down:  downs,
			DownN: n.DownstreamCount,
			UpN:   n.UpstreamCount,
		}
	}
	lineageRaw, _ := json.Marshal(jsMap)

	allNS := make([]string, 0, len(nsSet))
	for ns := range nsSet {
		allNS = append(allNS, ns)
	}
	slices.Sort(allNS)

	totalW := max(maxW+padX, 360)
	totalH := max(curY+rowH+padY, 200)
	return &TopologyGraph{
		Nodes:          finalNodes,
		Edges:          finalEdges,
		Groups:         groups,
		RenderedGroups: renderedGroups,
		Columns:        columns,
		Namespaces:     allNS,
		Width:          totalW,
		Height:         totalH,
		TotalNodes:     len(nodes),
		ReadyCount:     readyCount,
		Failing:        failingCount,
		Blasted:        totalBlasted,
		SuspendedCount: suspendedCount,
		HeldCount:      heldCount,
		OnlyFailing:    f.OnlyFailing,
		AutoFocused:    autoFocused,
		FocusedLabel:   focusedLabel,
		LineageJSON:    string(lineageRaw),
	}
}

func countReachable(start string, adj map[string][]string) int {
	seen := map[string]bool{start: true}
	q := []string{start}
	for len(q) > 0 {
		cur := q[0]
		q = q[1:]
		for _, nxt := range adj[cur] {
			if !seen[nxt] {
				seen[nxt] = true
				q = append(q, nxt)
			}
		}
	}
	return len(seen) - 1
}

func formatKindSummary(counts map[string]int) string {
	order := []string{"OCI", "GIT", "REPO", "BKT", "CHART", "KS", "HR", "RS", "IMG", "POL"}
	var parts []string
	for _, k := range order {
		if n := counts[k]; n > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", n, k))
		}
	}
	return strings.Join(parts, " · ")
}

func keepBlastRadius(nodes map[string]*GraphNode, edges []GraphEdge, keep map[string]bool) {
	for id, n := range nodes {
		if n.Blasted {
			keep[id] = true
		}
	}
	for range 4 {
		changed := false
		for _, e := range edges {
			if keep[e.ToID] && !keep[e.FromID] {
				keep[e.FromID] = true
				changed = true
			}
		}
		if !changed {
			break
		}
	}
}

// walkDirected walks strictly upstream (inAdj) and strictly downstream (outAdj)
// from seeds without bouncing sideways through shared hub sources.
func walkDirected(seeds []string, outAdj, inAdj map[string][]string, keep map[string]bool) {
	up := append([]string(nil), seeds...)
	seenUp := map[string]bool{}
	for _, id := range seeds {
		seenUp[id] = true
	}
	for len(up) > 0 {
		cur := up[0]
		up = up[1:]
		for _, prev := range inAdj[cur] {
			keep[prev] = true
			if !seenUp[prev] {
				seenUp[prev] = true
				up = append(up, prev)
			}
		}
	}
	down := append([]string(nil), seeds...)
	seenDown := map[string]bool{}
	for _, id := range seeds {
		seenDown[id] = true
	}
	for len(down) > 0 {
		cur := down[0]
		down = down[1:]
		for _, nxt := range outAdj[cur] {
			keep[nxt] = true
			if !seenDown[nxt] {
				seenDown[nxt] = true
				down = append(down, nxt)
			}
		}
	}
}

func betterGroupRep(cand, cur *GraphNode, candOut, curOut int) bool {
	if candOut != curOut {
		return candOut > curOut
	}
	if cand.Layer != cur.Layer {
		return cand.Layer < cur.Layer
	}
	return cand.ID < cur.ID
}

type laidComponent struct {
	group   GraphGroup
	nodes   []*GraphNode
	columns []GraphColumn
	w, h    int
}

func layoutComponent(g GraphGroup, members []*GraphNode, inAdj map[string][]string) laidComponent {
	byLayer := map[int][]*GraphNode{}
	maxLayer := 0
	for _, n := range members {
		byLayer[n.Layer] = append(byLayer[n.Layer], n)
		if n.Layer > maxLayer {
			maxLayer = n.Layer
		}
	}
	var usedLayers []int
	for l := 0; l <= maxLayer; l++ {
		if len(byLayer[l]) > 0 {
			usedLayers = append(usedLayers, l)
		}
	}

	rowIndex := map[string]float64{}
	maxRows := 1
	columns := make([]GraphColumn, 0, len(usedLayers))
	for col, l := range usedLayers {
		colNodes := byLayer[l]
		if col == 0 {
			slices.SortFunc(colNodes, func(a, b *GraphNode) int {
				if a.Blasted != b.Blasted {
					if a.Blasted {
						return -1
					}
					return 1
				}
				return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
			})
		} else {
			bary := make(map[string]float64, len(colNodes))
			for _, n := range colNodes {
				sum, cnt := 0.0, 0
				for _, pid := range inAdj[n.ID] {
					if r, ok := rowIndex[pid]; ok {
						sum += r
						cnt++
					}
				}
				if cnt > 0 {
					bary[n.ID] = sum / float64(cnt)
				} else {
					bary[n.ID] = 1e9
				}
			}
			slices.SortFunc(colNodes, func(a, b *GraphNode) int {
				if c := cmp.Compare(bary[a.ID], bary[b.ID]); c != 0 {
					return c
				}
				if a.Blasted != b.Blasted {
					if a.Blasted {
						return -1
					}
					return 1
				}
				return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
			})
		}
		if len(colNodes) > maxRows {
			maxRows = len(colNodes)
		}
		x := groupPadX + col*(nodeW+layerGap)
		columns = append(columns, GraphColumn{Label: columnLabel(colNodes, l), X: x, W: nodeW})
		for row, n := range colNodes {
			rowIndex[n.ID] = float64(row)
			n.Layer = col
			n.X = x
			n.Y = groupPadTop + row*(nodeH+rowGap)
		}
	}

	w := groupPadX*2 + max(len(usedLayers), 1)*nodeW + max(len(usedLayers)-1, 0)*layerGap
	h := groupPadTop + groupPadBot + maxRows*nodeH + max(maxRows-1, 0)*rowGap
	return laidComponent{group: g, nodes: members, columns: columns, w: w, h: h}
}

func columnLabel(nodes []*GraphNode, origLayer int) string {
	switch origLayer {
	case 0:
		return "Sources"
	case 1:
		return "Charts & Policies"
	case 2:
		return "Delivery"
	default:
		return fmt.Sprintf("Downstream (tier %d)", origLayer-1)
	}
}

func truncateText(s string, maxChars int) string {
	if maxChars <= 1 || len(s) <= maxChars {
		return s
	}
	r := []rune(s)
	if len(r) <= maxChars {
		return s
	}
	return string(r[:maxChars-1]) + "…"
}
