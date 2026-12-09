package store

import (
	"cmp"
	"context"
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
	ID           string // kindID/namespace/name
	KindID       string
	Kind         string
	Namespace    string
	Name         string
	Label        string // truncated display label that fits inside W
	Revision     string
	State        flux.State
	Message      string
	Blasted      bool // true if failing or downstream of a failing node
	Focused      bool // true if directly matched by ?focus= or ?q=
	Layer        int
	X, Y         int
	W, H         int
}

// GraphEdge connects an upstream source or dependsOn object to a dependent.
type GraphEdge struct {
	FromID  string
	ToID    string
	Kind    string // "source" or "dependsOn"
	Blasted bool
	Path    string // SVG cubic bezier path
}

// GraphGroup represents one connected lineage stack (e.g. an app's source,
// chart, Kustomization, and HelmRelease chain).
type GraphGroup struct {
	ID        string // representative node ID (used in ?focus=)
	Label     string // human-readable stack name
	Namespace string
	Nodes     int
	Failing   int
	Blasted   int
	Selected  bool
	X, Y      int // bounding box in SVG when rendered
	W, H      int
}

// TopologyFilter selects which slice of the cluster's Flux graph to render.
type TopologyFilter struct {
	Namespace   string
	Query       string // substring match; keeps matched nodes + full upstream/downstream lineage
	Focus       string // node ID (or group root ID); keeps its connected lineage stack
	OnlyFailing bool
	ShowAll     bool // bypass auto-focus on large clusters (> autoFocusThreshold nodes)
}

// TopologyGraph is a server-laid-out SVG DAG of Flux objects in a cluster.
type TopologyGraph struct {
	Nodes          []GraphNode
	Edges          []GraphEdge
	Groups         []GraphGroup // all connected stacks for the sidebar index
	RenderedGroups []GraphGroup // group frames laid out in the SVG canvas
	Namespaces     []string     // sorted namespaces across the cluster
	Width          int
	Height         int
	TotalNodes     int // total nodes in cluster/namespace before focus/filter
	Failing        int
	Blasted        int
	OnlyFailing    bool
	AutoFocused    bool
	FocusedLabel   string
}

const (
	nodeW              = 240
	nodeH              = 64
	layerGap           = 72
	rowGap             = 16
	groupPadX          = 16
	groupPadTop        = 34
	groupPadBot        = 16
	groupGap           = 24
	padX               = 24
	padY               = 24
	shelfTargetWidth   = 1500
	autoFocusThreshold = 40
	// sharedHubFanout is the out-degree above which a source node (e.g. a
	// shared HelmRepository or GitRepository) is treated as a hub rather than
	// merging all of its unrelated consumers into one giant stack.
	sharedHubFanout = 5
)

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
// cleanly to hundreds of Flux objects: stacks are indexed in Groups, large
// clusters auto-focus on failures or the largest stack (unless ShowAll is set),
// and nodes within each stack are ordered by barycenter to minimize edge
// crossings.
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
			n := &GraphNode{
				ID:        id,
				KindID:    k.ID,
				Kind:      k.GVK.Kind,
				Namespace: ns,
				Name:      name,
				Label:     truncateText(fullLabel, 30),
				Revision:  truncateText(flux.ShortRevision(d.Revision), 16),
				State:     d.Status.State,
				Message:   d.Status.Message,
				Layer:     layer,
				W:         nodeW,
				H:         nodeH,
			}
			nodes[id] = n

			switch o := obj.(type) {
			case *kustomizev1.Kustomization:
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
		}
	}

	validEdges := make([]GraphEdge, 0, len(edges))
	outAdj := map[string][]string{}
	inAdj := map[string][]string{}
	undir := map[string][]string{}
	for _, e := range edges {
		if nodes[e.FromID] == nil || nodes[e.ToID] == nil || e.FromID == e.ToID {
			continue
		}
		validEdges = append(validEdges, e)
		outAdj[e.FromID] = append(outAdj[e.FromID], e.ToID)
		inAdj[e.ToID] = append(inAdj[e.ToID], e.FromID)
		undir[e.FromID] = append(undir[e.FromID], e.ToID)
		undir[e.ToID] = append(undir[e.ToID], e.FromID)
	}

	// Push dependsOn targets right so upstream dependencies sit to the left.
	for range 8 {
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

	// Discover connected stacks without bridging unrelated apps through
	// high-fanout shared source hubs (e.g. a shared HelmRepository or
	// GitRepository feeding dozens of apps).
	sharedHubs := map[string]bool{}
	for id, outs := range outAdj {
		if nodes[id].Layer <= 1 && len(outs) > sharedHubFanout {
			sharedHubs[id] = true
		}
	}

	type component struct {
		group   GraphGroup
		nodeIDs []string
	}
	visited := map[string]bool{}
	var allIDs []string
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
		compFailing, compBlasted := 0, 0
		var rep *GraphNode
		for _, id := range memberIDs {
			n := nodes[id]
			if n.State == flux.StateFailed {
				compFailing++
			}
			if n.Blasted {
				compBlasted++
			}
			if rep == nil || betterGroupRep(n, rep, len(outAdj[n.ID]), len(outAdj[rep.ID])) {
				rep = n
			}
		}
		label := rep.Name
		if rep.Namespace != "" && f.Namespace == "" {
			label = rep.Namespace + "/" + rep.Name
		}
		comps = append(comps, component{
			group: GraphGroup{
				ID:        rep.ID,
				Label:     label,
				Namespace: rep.Namespace,
				Nodes:     len(memberIDs),
				Failing:   compFailing,
				Blasted:   compBlasted,
			},
			nodeIDs: memberIDs,
		})
	}
	// Include shared hubs themselves as selectable stacks in the sidebar.
	for _, id := range allIDs {
		if !sharedHubs[id] {
			continue
		}
		n := nodes[id]
		label := n.Name
		if n.Namespace != "" && f.Namespace == "" {
			label = n.Namespace + "/" + n.Name
		}
		failing, blasted := 0, 0
		if n.State == flux.StateFailed {
			failing = 1
		}
		if n.Blasted {
			blasted = 1
		}
		comps = append(comps, component{
			group: GraphGroup{
				ID:        n.ID,
				Label:     label + " (shared source)",
				Namespace: n.Namespace,
				Nodes:     1 + len(outAdj[id]),
				Failing:   failing,
				Blasted:   blasted,
			},
			nodeIDs: []string{id},
		})
	}

	// Sort stacks: failing/blasted first, then largest multi-node stacks, then alphabetical.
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

	// Decide which nodes to render on the canvas.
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
			} else {
				focusedLabel = n.Label
			}
			// Directed lineage: upstream ancestors + downstream descendants
			// only (never bounces sideways through a shared HelmRepository into
			// unrelated sibling apps).
			keep[f.Focus] = true
			walkDirected([]string{f.Focus}, outAdj, inAdj, keep)
		}
	case qLower != "":
		var seeds []string
		for _, id := range allIDs {
			n := nodes[id]
			hay := strings.ToLower(n.Namespace + "/" + n.Name + " " + n.Kind + " " + string(n.State))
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
		} else {
			// Prefer the first non-hub stack so a shared hub with 150 consumers
			// isn't auto-selected as the default view.
			pick := 0
			for i, c := range comps {
				if !sharedHubs[c.group.ID] {
					pick = i
					break
				}
			}
			if len(comps) > 0 {
				selectedGroup = pick
				focusedLabel = comps[pick].group.Label
				for _, id := range comps[pick].nodeIDs {
					keep[id] = true
				}
				walkDirected(comps[pick].nodeIDs, outAdj, inAdj, keep)
			}
		}
	default:
		for id := range nodes {
			keep[id] = true
		}
		focusedLabel = fmt.Sprintf("All objects (%d)", len(nodes))
	}

	// Build sidebar groups list.
	groups := make([]GraphGroup, len(comps))
	for i, c := range comps {
		g := c.group
		if i == selectedGroup {
			g.Selected = true
		}
		groups[i] = g
	}

	// Layout each kept connected sub-graph cleanly. When focusing a single stack
	// (or search/blast-radius), lay out the kept subgraph together so shared
	// upstream hubs sit directly to the left of their consumers instead of in
	// a separate box.
	var laid []laidComponent
	if selectedGroup >= 0 || f.Focus != "" || qLower != "" || f.OnlyFailing {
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

	// Pack laid components into shelves.
	curX, curY, rowH, maxW := padX, padY, 0, padX
	var finalNodes []GraphNode
	var renderedGroups []GraphGroup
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

	allNS := make([]string, 0, len(nsSet))
	for ns := range nsSet {
		allNS = append(allNS, ns)
	}
	slices.Sort(allNS)

	totalW := max(maxW+padX, 320)
	totalH := max(curY+rowH+padY, 160)
	return &TopologyGraph{
		Nodes:          finalNodes,
		Edges:          finalEdges,
		Groups:         groups,
		RenderedGroups: renderedGroups,
		Namespaces:     allNS,
		Width:          totalW,
		Height:         totalH,
		TotalNodes:     len(nodes),
		Failing:        failingCount,
		Blasted:        totalBlasted,
		OnlyFailing:    f.OnlyFailing,
		AutoFocused:    autoFocused,
		FocusedLabel:   focusedLabel,
	}
}

func keepBlastRadius(nodes map[string]*GraphNode, edges []GraphEdge, keep map[string]bool) {
	for id, n := range nodes {
		if n.Blasted {
			keep[id] = true
		}
	}
	// Pull in upstream sources of blasted nodes.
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
	// Upstream ancestors.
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
	// Downstream descendants.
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

// betterGroupRep picks a friendly representative node for a stack: prefer the
// root with the most dependents (e.g. a shared source or top Kustomization),
// breaking ties by earliest layer then alphabetical name.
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
	group GraphGroup
	nodes []*GraphNode
	w, h  int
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
			// Barycenter ordering: align each node with the average row of its
			// upstream parents to minimize edge crossings.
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
		for row, n := range colNodes {
			rowIndex[n.ID] = float64(row)
			n.Layer = col
			n.X = groupPadX + col*(nodeW+layerGap)
			n.Y = groupPadTop + row*(nodeH+rowGap)
		}
	}

	w := groupPadX*2 + max(len(usedLayers), 1)*nodeW + max(len(usedLayers)-1, 0)*layerGap
	h := groupPadTop + groupPadBot + maxRows*nodeH + max(maxRows-1, 0)*rowGap
	return laidComponent{group: g, nodes: members, w: w, h: h}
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
