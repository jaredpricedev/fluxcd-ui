package store

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

// GraphNode is one Flux object positioned in the interactive SVG topology DAG.
type GraphNode struct {
	ID        string // kindID/namespace/name
	KindID    string
	Kind      string
	Namespace string
	Name      string
	Revision  string
	State     flux.State
	Message   string
	Blasted   bool // true if failing or downstream of a failing node
	Layer     int
	X, Y      int
	W, H      int
}

// GraphEdge connects an upstream source or dependsOn object to a dependent.
type GraphEdge struct {
	FromID  string
	ToID    string
	Kind    string // "source" or "dependsOn"
	Blasted bool
	Path    string // SVG cubic bezier path
}

// TopologyGraph is a server-laid-out SVG DAG of Flux objects in a cluster.
type TopologyGraph struct {
	Nodes       []GraphNode
	Edges       []GraphEdge
	Width       int
	Height      int
	Failing     int
	Blasted     int
	OnlyFailing bool
}

const (
	nodeW    = 228
	nodeH    = 66
	layerGap = 84
	rowGap   = 22
	padX     = 28
	padY     = 28
)

// Topology builds a layered GitOps lineage DAG (Sources -> Charts -> Delivery
// with dependsOn topological sub-layering and red blast-radius propagation).
func (s *Store) Topology(ctx context.Context, namespace string, onlyFailing bool) *TopologyGraph {
	nodes := map[string]*GraphNode{}
	var edges []GraphEdge

	addNode := func(k flux.Kind, d flux.Detail, baseLayer int) *GraphNode {
		id := k.ID + "/" + d.Namespace + "/" + d.Name
		n := &GraphNode{
			ID:        id,
			KindID:    k.ID,
			Kind:      k.GVK.Kind,
			Namespace: d.Namespace,
			Name:      d.Name,
			Revision:  flux.ShortRevision(d.Revision),
			State:     d.Status.State,
			Message:   d.Status.Message,
			Layer:     baseLayer,
			W:         nodeW,
			H:         nodeH,
		}
		nodes[id] = n
		return n
	}

	// Load Sources (Layer 0), Charts (Layer 1), Delivery (Layer 2).
	layerFor := map[string]int{
		"gitrepositories":  0,
		"ocirepositories":  0,
		"helmrepositories": 0,
		"buckets":          0,
		"imagerepositories": 0,
		"helmcharts":       1,
		"imagepolicies":    1,
		"kustomizations":   2,
		"helmreleases":     2,
		"resourcesets":     2,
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
		rows, err := k.Rows(list)
		if err != nil {
			continue
		}
		for _, r := range rows {
			if namespace != "" && r.Namespace != namespace {
				continue
			}
			d, err := s.Get(ctx, k, r.Namespace, r.Name)
			if err != nil {
				continue
			}
			n := addNode(k, d, layer)
			// Source & dependsOn edges.
			obj := k.NewObjectFor(s.State(k.ID).GVK)
			if err := s.reader.Get(ctx, client.ObjectKey{Namespace: r.Namespace, Name: r.Name}, obj); err != nil {
				continue
			}
			switch o := obj.(type) {
			case *kustomizev1.Kustomization:
				if ref := o.Spec.SourceRef; ref.Name != "" {
					if sk, ok := flux.KindByGroupKind(sourcev1.GroupVersion.Group, ref.Kind); ok {
						srcNS := cmp.Or(ref.Namespace, o.Namespace)
						edges = append(edges, GraphEdge{FromID: sk.ID + "/" + srcNS + "/" + ref.Name, ToID: n.ID, Kind: "source"})
					}
				}
				for _, dep := range o.Spec.DependsOn {
					depNS := cmp.Or(dep.Namespace, o.Namespace)
					edges = append(edges, GraphEdge{FromID: "kustomizations/" + depNS + "/" + dep.Name, ToID: n.ID, Kind: "dependsOn"})
				}
			case *helmv2.HelmRelease:
				if chartRef, ok := helmReleaseChart(o); ok {
					if sk, ok := flux.KindByGroupKind(sourcev1.GroupVersion.Group, chartRef.Kind); ok {
						edges = append(edges, GraphEdge{FromID: sk.ID + "/" + chartRef.Namespace + "/" + chartRef.Name, ToID: n.ID, Kind: "source"})
					}
				}
				for _, dep := range o.Spec.DependsOn {
					depNS := cmp.Or(dep.Namespace, o.Namespace)
					edges = append(edges, GraphEdge{FromID: "helmreleases/" + depNS + "/" + dep.Name, ToID: n.ID, Kind: "dependsOn"})
				}
			case *sourcev1.HelmChart:
				if ref := o.Spec.SourceRef; ref.Name != "" {
					if sk, ok := flux.KindByGroupKind(sourcev1.GroupVersion.Group, ref.Kind); ok {
						edges = append(edges, GraphEdge{FromID: sk.ID + "/" + o.Namespace + "/" + ref.Name, ToID: n.ID, Kind: "source"})
					}
				}
			}
		}
	}

	// Keep edges where both endpoints exist (or pull in cross-namespace sources if filtered).
	validEdges := make([]GraphEdge, 0, len(edges))
	adj := map[string][]string{}
	for _, e := range edges {
		if _, ok := nodes[e.FromID]; !ok {
			continue
		}
		if _, ok := nodes[e.ToID]; !ok {
			continue
		}
		validEdges = append(validEdges, e)
		adj[e.FromID] = append(adj[e.FromID], e.ToID)
	}

	// Push dependsOn targets right so upstream dependencies sit to the left.
	for range 6 {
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
		for _, nxt := range adj[cur] {
			if !nodes[nxt].Blasted {
				nodes[nxt].Blasted = true
				queue = append(queue, nxt)
			}
		}
	}

	// Optional filter: blast-radius mode keeps only blasted nodes + their direct sources.
	keep := map[string]bool{}
	if onlyFailing {
		for id, n := range nodes {
			if n.Blasted {
				keep[id] = true
			}
		}
		for _, e := range validEdges {
			if keep[e.ToID] {
				keep[e.FromID] = true
			}
		}
	} else {
		for id := range nodes {
			keep[id] = true
		}
	}

	// Group kept nodes by layer, sort deterministically, and assign X/Y.
	byLayer := map[int][]*GraphNode{}
	maxLayer := 0
	blastedCount := 0
	for id, n := range nodes {
		if !keep[id] {
			continue
		}
		if n.Blasted {
			blastedCount++
		}
		byLayer[n.Layer] = append(byLayer[n.Layer], n)
		if n.Layer > maxLayer {
			maxLayer = n.Layer
		}
	}

	// Compact empty layers (e.g. when no HelmCharts exist, pull layer 2 to 1).
	var usedLayers []int
	for l := 0; l <= maxLayer; l++ {
		if len(byLayer[l]) > 0 {
			usedLayers = append(usedLayers, l)
		}
	}

	maxRows := 1
	var finalNodes []GraphNode
	for col, l := range usedLayers {
		colNodes := byLayer[l]
		slices.SortFunc(colNodes, func(a, b *GraphNode) int {
			if a.Blasted != b.Blasted {
				if a.Blasted {
					return -1
				}
				return 1
			}
			return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
		})
		if len(colNodes) > maxRows {
			maxRows = len(colNodes)
		}
		for row, n := range colNodes {
			n.Layer = col
			n.X = padX + col*(nodeW+layerGap)
			n.Y = padY + row*(nodeH+rowGap)
			finalNodes = append(finalNodes, *n)
		}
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
		cx := (x1 + x2) / 2
		e.Path = fmt.Sprintf("M %d %d C %d %d, %d %d, %d %d", x1, y1, cx, y1, cx, y2, x2, y2)
		finalEdges = append(finalEdges, e)
	}

	w := padX*2 + max(len(usedLayers), 1)*nodeW + max(len(usedLayers)-1, 0)*layerGap
	h := padY*2 + maxRows*nodeH + max(maxRows-1, 0)*rowGap
	return &TopologyGraph{
		Nodes:       finalNodes,
		Edges:       finalEdges,
		Width:       w,
		Height:      h,
		Failing:     failingCount,
		Blasted:     blastedCount,
		OnlyFailing: onlyFailing,
	}
}
