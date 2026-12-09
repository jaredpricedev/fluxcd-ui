package store

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

func TestDiagnoseCausalChainAndTopologyBlastRadius(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&sourcev1.OCIRepository{
			ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "platform-oci"},
			Spec:       sourcev1.OCIRepositorySpec{URL: "oci://ghcr.io/org/platform"},
			Status: sourcev1.OCIRepositoryStatus{
				Conditions: []metav1.Condition{{Type: "Ready", Status: metav1.ConditionFalse, Reason: "OCIArtifactFetchFailed", Message: "401 unauthorized pulling artifact"}},
			},
		},
		&kustomizev1.Kustomization{
			ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "infra"},
			Spec: kustomizev1.KustomizationSpec{
				SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: "OCIRepository", Name: "platform-oci"},
			},
			Status: kustomizev1.KustomizationStatus{
				Conditions: []metav1.Condition{{Type: "Ready", Status: metav1.ConditionFalse, Reason: "ArtifactFailed", Message: "source artifact not ready"}},
			},
		},
		&kustomizev1.Kustomization{
			ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "apps"},
			Spec: kustomizev1.KustomizationSpec{
				SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: "OCIRepository", Name: "platform-oci"},
				DependsOn: []meta.DependencyReference{{Name: "infra"}},
			},
			Status: kustomizev1.KustomizationStatus{
				Conditions: []metav1.Condition{{Type: "Ready", Status: metav1.ConditionFalse, Reason: "DependencyNotReady", Message: "dependency 'flux-system/infra' is not ready"}},
			},
		},
	).Build()

	st := New(c, NewBroker(time.Millisecond), "ocirepositories", "kustomizations")
	ksKind, _ := flux.KindByID("kustomizations")

	diag := st.Diagnose(context.Background(), ksKind, "flux-system", "apps")
	if diag == nil || diag.Severity != "error" {
		t.Fatalf("diag = %+v", diag)
	}
	if !strings.Contains(diag.Headline, "OCIRepository") {
		t.Errorf("expected root cause headline to name OCIRepository, got %q", diag.Headline)
	}
	if len(diag.CausalChain) < 2 {
		t.Errorf("expected multi-step causal chain, got %+v", diag.CausalChain)
	}
	if len(diag.CLICommands) == 0 {
		t.Error("expected copyable flux CLI commands")
	}

	g := st.Topology(context.Background(), "", false)
	if len(g.Nodes) != 3 || len(g.Edges) != 3 {
		t.Fatalf("graph nodes=%d edges=%d", len(g.Nodes), len(g.Edges))
	}
	if g.Blasted != 3 {
		t.Errorf("expected all 3 nodes in blast radius, got %d", g.Blasted)
	}
}

func TestUnifiedLineDiff(t *testing.T) {
	from := &ReleaseContent{Revision: 1, Chart: "app@1.0.0", Values: "replicas: 1\nimage: v1\n", Manifest: "a\nb\nc\n"}
	to := &ReleaseContent{Revision: 2, Chart: "app@1.1.0", Values: "replicas: 3\nimage: v1\n", Manifest: "a\nb2\nc\n"}
	d := DiffReleaseContents(from, to)
	if !d.ValuesChanged || d.ManifestCount != 2 {
		t.Fatalf("diff = %+v", d)
	}
}

func TestTopologyLargeFleetAutoFocusAndSearch(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	// Build 50 independent stacks (100 objects total) to exercise large-cluster UX.
	var objs []client.Object
	for i := range 50 {
		name := fmt.Sprintf("app-%02d", i)
		objs = append(objs,
			&sourcev1.OCIRepository{ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: name}},
			&kustomizev1.Kustomization{
				ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: name},
				Spec:       kustomizev1.KustomizationSpec{SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: "OCIRepository", Name: name}},
			},
		)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	st := New(c, NewBroker(time.Millisecond), "ocirepositories", "kustomizations")

	// Default on 100 objects auto-focuses on a single stack instead of an unreadable tower.
	g := st.TopologyFiltered(context.Background(), TopologyFilter{})
	if !g.AutoFocused || g.TotalNodes != 100 || len(g.Groups) != 50 || len(g.Nodes) != 2 {
		t.Fatalf("auto-focus = auto:%v total:%d groups:%d nodes:%d", g.AutoFocused, g.TotalNodes, len(g.Groups), len(g.Nodes))
	}

	// Search pulls in the matched node AND its upstream source.
	gs := st.TopologyFiltered(context.Background(), TopologyFilter{Query: "app-42"})
	if len(gs.Nodes) != 2 || len(gs.Edges) != 1 {
		t.Fatalf("search app-42 = nodes:%d edges:%d, want 2, 1", len(gs.Nodes), len(gs.Edges))
	}

	// Focus isolates the requested stack and marks it selected.
	gf := st.TopologyFiltered(context.Background(), TopologyFilter{Focus: "kustomizations/flux-system/app-17"})
	if len(gf.Nodes) != 2 || len(gf.Edges) != 1 {
		t.Fatalf("focus app-17 = nodes:%d edges:%d, want 2, 1", len(gf.Nodes), len(gf.Edges))
	}

	// ShowAll packs all 50 stacks onto 2D shelves (wider and far shorter than 1 vertical column).
	ga := st.TopologyFiltered(context.Background(), TopologyFilter{ShowAll: true})
	if len(ga.Nodes) != 100 || len(ga.RenderedGroups) != 50 || ga.Width < 1000 {
		t.Fatalf("show-all = nodes:%d renderedGroups:%d width:%d height:%d", len(ga.Nodes), len(ga.RenderedGroups), ga.Width, ga.Height)
	}
}

// When 50 unrelated Kustomizations share one GitRepository/OCIRepository hub,
// focusing one app must show ONLY its 2-node lineage (hub -> app), not all 51
// nodes merged into a single hairball.
func TestTopologySharedHubDoesNotMergeUnrelatedApps(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	objs := []client.Object{
		&sourcev1.OCIRepository{ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "shared-repo"}},
	}
	for i := range 50 {
		objs = append(objs, &kustomizev1.Kustomization{
			ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: fmt.Sprintf("svc-%02d", i)},
			Spec:       kustomizev1.KustomizationSpec{SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: "OCIRepository", Name: "shared-repo"}},
		})
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	st := New(c, NewBroker(time.Millisecond), "ocirepositories", "kustomizations")

	// Default auto-focus picks ONE 2-node app stack (shared-repo -> svc-00), not all 51 nodes.
	g := st.TopologyFiltered(context.Background(), TopologyFilter{})
	if !g.AutoFocused || len(g.Nodes) != 2 || len(g.Edges) != 1 {
		t.Fatalf("auto-focus on shared hub = auto:%v nodes:%d edges:%d, want true, 2, 1", g.AutoFocused, len(g.Nodes), len(g.Edges))
	}
	// Focusing svc-25 pulls in shared-repo -> svc-25 only (2 nodes, not 51).
	gf := st.TopologyFiltered(context.Background(), TopologyFilter{Focus: "kustomizations/flux-system/svc-25"})
	if len(gf.Nodes) != 2 || len(gf.Edges) != 1 {
		t.Fatalf("focus svc-25 = nodes:%d edges:%d, want 2, 1", len(gf.Nodes), len(gf.Edges))
	}
}

func TestTopologyEnrichmentAndOwnership(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	objs := []client.Object{
		&sourcev1.OCIRepository{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:   "flux-system",
				Name:        "root-oci",
				Annotations: map[string]string{GateHoldAnnotation: `{"state":"held"}`},
			},
			Spec: sourcev1.OCIRepositorySpec{Suspend: true},
		},
		&kustomizev1.Kustomization{
			ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "root-ks"},
			Spec: kustomizev1.KustomizationSpec{
				SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: "OCIRepository", Name: "root-oci"},
			},
		},
		&sourcev1.OCIRepository{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "flux-system",
				Name:      "child-oci",
				Labels: map[string]string{
					"kustomize.toolkit.fluxcd.io/name":      "root-ks",
					"kustomize.toolkit.fluxcd.io/namespace": "flux-system",
				},
			},
		},
		&kustomizev1.Kustomization{
			ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "child-ks"},
			Spec: kustomizev1.KustomizationSpec{
				SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: "OCIRepository", Name: "child-oci"},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	st := New(c, NewBroker(time.Millisecond), "ocirepositories", "kustomizations")

	// Without IncludeOwnership: 2 separate stacks, no "applies" edge.
	gNoOwn := st.TopologyFiltered(context.Background(), TopologyFilter{ShowAll: true})
	if len(gNoOwn.Groups) != 2 {
		t.Fatalf("without owners: groups = %d, want 2", len(gNoOwn.Groups))
	}
	if gNoOwn.HeldCount != 1 {
		t.Fatalf("HeldCount = %d, want 1", gNoOwn.HeldCount)
	}

	// With IncludeOwnership: root-ks applies child-oci, uniting the chain (4 nodes, 3 edges).
	gOwn := st.TopologyFiltered(context.Background(), TopologyFilter{ShowAll: true, IncludeOwnership: true})
	if len(gOwn.Groups) != 1 || len(gOwn.Edges) != 3 {
		t.Fatalf("with owners: groups=%d edges=%d, want 1, 3", len(gOwn.Groups), len(gOwn.Edges))
	}
	var hasApplies bool
	for _, e := range gOwn.Edges {
		if e.Kind == "applies" && e.FromID == "kustomizations/flux-system/root-ks" && e.ToID == "ocirepositories/flux-system/child-oci" {
			hasApplies = true
		}
	}
	if !hasApplies {
		t.Fatalf("expected applies edge root-ks -> child-oci, got %+v", gOwn.Edges)
	}
	for _, n := range gOwn.Nodes {
		if n.Name == "root-oci" && n.DownstreamCount != 3 {
			t.Fatalf("root-oci DownstreamCount = %d, want 3", n.DownstreamCount)
		}
		if n.Name == "child-ks" && n.UpstreamCount != 3 {
			t.Fatalf("child-ks UpstreamCount = %d, want 3", n.UpstreamCount)
		}
	}
	if gOwn.Groups[0].KindSummary != "2 OCI · 2 KS" {
		t.Fatalf("KindSummary = %q, want %q", gOwn.Groups[0].KindSummary, "2 OCI · 2 KS")
	}
	if !strings.Contains(gOwn.LineageJSON, `"ocirepositories/flux-system/root-oci"`) {
		t.Fatalf("LineageJSON missing root-oci: %s", gOwn.LineageJSON)
	}
}

func TestTopologyFocusKeepsMultiSourceDependsOnStack(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	objs := []client.Object{
		&sourcev1.GitRepository{ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "fleet-infra"}},
		&sourcev1.OCIRepository{ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "platform-manifests"}},
		&kustomizev1.Kustomization{
			ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "infra-core"},
			Spec: kustomizev1.KustomizationSpec{
				SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: "OCIRepository", Name: "platform-manifests"},
			},
		},
		&kustomizev1.Kustomization{
			ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "platform-apps"},
			Spec: kustomizev1.KustomizationSpec{
				SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: "GitRepository", Name: "fleet-infra"},
				DependsOn: []kustomizev1.DependencyReference{{Name: "infra-core"}},
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	st := New(c, NewBroker(time.Millisecond), "gitrepositories", "ocirepositories", "kustomizations")

	g := st.TopologyFiltered(context.Background(), TopologyFilter{Focus: "gitrepositories/flux-system/fleet-infra"})
	if len(g.Nodes) != 4 || len(g.Edges) != 3 {
		t.Fatalf("focus fleet-infra = nodes:%d edges:%d, want 4, 3", len(g.Nodes), len(g.Edges))
	}
}
