package promote

import (
	"context"
	"testing"
	"time"

	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

func TestClassifyBump(t *testing.T) {
	tests := []struct {
		cur, cand, curD, candD, want string
	}{
		{"1.2.3", "1.2.4", "", "", "patch"},
		{"1.2.3", "1.3.0", "", "", "minor"},
		{"1.2.3", "2.0.0", "", "", "major"},
		{"1.2.3", "1.2.3", "sha256:aaa", "sha256:bbb", "digest"},
		{"1.2.3", "1.2.3", "sha256:aaa", "sha256:aaa", ""},
		{"2.0.0", "1.9.9", "", "", ""},
	}
	for _, tt := range tests {
		if got := ClassifyBump(tt.cur, tt.cand, tt.curD, tt.candD); got != tt.want {
			t.Errorf("ClassifyBump(%q->%q) = %q, want %q", tt.cur, tt.cand, got, tt.want)
		}
	}
}

func TestBuildMatrixMultiClusterOCISemVer(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	makeStore := func(rev string) *store.Store {
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
			&sourcev1.OCIRepository{
				ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "payments-api"},
				Spec: sourcev1.OCIRepositorySpec{
					URL: "oci://ghcr.io/org/payments",
					Reference: &sourcev1.OCIRepositoryRef{
						SemVer: "1.x",
					},
				},
				Status: sourcev1.OCIRepositoryStatus{
					Conditions: []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Succeeded"}},
					Artifact:   &meta.Artifact{Revision: rev},
				},
			},
		).Build()
		return store.New(c, store.NewBroker(time.Millisecond), "ocirepositories")
	}

	mgr := cluster.NewManager(store.NewBroker(time.Millisecond), nil)
	mgr.Add(cluster.ClusterConfig{Name: "dev", Tier: "dev", Order: 1}, makeStore("1.5.0@sha256:aaaa"), nil)
	mgr.Add(cluster.ClusterConfig{Name: "staging", Tier: "staging", Order: 2}, makeStore("1.4.2@sha256:bbbb"), nil)
	mgr.Add(cluster.ClusterConfig{Name: "prod", Tier: "prod", Order: 3}, makeStore("1.4.0@sha256:cccc"), nil)

	mat := BuildMatrix(context.Background(), mgr, true, true)
	if len(mat.Rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(mat.Rows))
	}
	row := mat.Rows[0]
	if !row.HasDrift || row.LatestVer != "1.5.0" {
		t.Fatalf("row = %+v", row)
	}
	if !row.Cells[1].Behind || row.Cells[1].BumpType != "minor" || row.Cells[1].PromoteFrom != "dev" {
		t.Errorf("staging cell = %+v", row.Cells[1])
	}
	if !row.Cells[2].Behind || row.Cells[2].BumpType != "patch" || row.Cells[2].PromoteFrom != "staging" {
		t.Errorf("prod cell = %+v", row.Cells[2])
	}
	if mat.PendingPromotes != 2 {
		t.Errorf("pending = %d, want 2", mat.PendingPromotes)
	}
}

func TestRewriteVersionInYAML(t *testing.T) {
	in := "spec:\n  ref:\n    tag: \"1.4.0\" # pinned\n"
	got := RewriteVersionInYAML(in, "1.4.0", "1.5.0")
	want := "spec:\n  ref:\n    tag: \"1.5.0\" # pinned\n"
	if got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
}
