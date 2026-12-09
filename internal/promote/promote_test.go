package promote

import (
	"context"
	"strings"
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
		{"1.2.3", "1.2.3", "", "sha256:bbb", ""},
		// helm-controller's "<chart version>+<digest>" for a chart pushed again
		{"6.7.1+4d5bd3562f0b", "6.7.1+0123456789ab", "", "", "digest"},
		{"1.2.3+build.1", "1.2.3+build.2", "", "", "digest"},
		// environment tags (oci-retag): the digests decide
		{"staging", "dev2", "sha256:aaa", "sha256:aaa", ""},
		{"staging", "dev2", "sha256:aaa", "sha256:bbb", "digest"},
		{"staging", "dev2", "", "", "digest"},
		{"1.2.3", "dev2", "sha256:aaa", "sha256:aaa", ""},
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

func TestPinDigestInYAML(t *testing.T) {
	const d = "sha256:abc"
	tests := []struct{ in, want string }{
		{"spec:\n  ref:\n    tag: \"1.5.0\" # pinned\n  interval: 1m\n",
			"spec:\n  ref:\n    tag: \"1.5.0\" # pinned\n    digest: \"sha256:abc\"\n  interval: 1m\n"},
		{"spec:\n  ref:\n    tag: 1.5.0\n    digest: sha256:old\n",
			"spec:\n  ref:\n    tag: 1.5.0\n    digest: \"sha256:abc\"\n"},
		{"spec:\n  ref:\n    semver: \">=1\"\n", "spec:\n  ref:\n    semver: \">=1\"\n"},
	}
	for _, tt := range tests {
		if got := PinDigestInYAML(tt.in, d); got != tt.want {
			t.Errorf("PinDigestInYAML(%q) =\n%s\nwant\n%s", tt.in, got, tt.want)
		}
	}
	plan := &Plan{KindID: "ocirepositories", ToVersion: "1.5.0", FromVersion: "1.5.0", FromDigest: d}
	if got := rewriteManifest("spec:\n  ref:\n    tag: \"1.5.0\"\n", plan); !strings.Contains(got, `digest: "sha256:abc"`) {
		t.Errorf("a tag pushed again must change the manifest: %s", got)
	}
}

func TestDisplayVersionShowsWhatAnEnvironmentTagHolds(t *testing.T) {
	tests := []struct{ version, label, want string }{
		{"1.4.0", "", "1.4.0"},
		{"1.4.0", "main@sha1:3ea6de0", "1.4.0"}, // a version tag is the version
		{"v1.4.0", "1.4.0@sha1:3ea6de0", "v1.4.0"},
		{"staging", "1.4.0@sha1:3ea6de0", "1.4.0@sha1:3ea6de0"},
		{"staging", "", "staging"},
		{"", "1.4.0", ""},
	}
	for _, tt := range tests {
		if got := DisplayVersion(tt.version, tt.label); got != tt.want {
			t.Errorf("DisplayVersion(%q, %q) = %q, want %q", tt.version, tt.label, got, tt.want)
		}
	}
}

func TestEnvironmentTagBumpsAreClassifiedByTheirLabels(t *testing.T) {
	tests := []struct{ curLabel, candLabel, want string }{
		{"6.7.1", "6.8.0", "minor"},
		{"6.8.0", "7.0.0", "major"},
		{"6.8.0", "6.7.1", "digest"}, // back to an older chart: still another artifact
		{"6.8.0", "6.8.0", "digest"}, // the same version pushed again
		{"main@sha1:3ea6de0", "main@sha1:0463e1b", "digest"},
		// flux push artifact --revision 1.3.0@sha1:<git sha> labels the version with its commit
		{"1.1.0@sha1:0463e1b", "1.3.0@sha1:451484e", "minor"},
		{"1.2.0@sha1:defc921", "1.2.0@sha1:0dd4d1d", "digest"},
	}
	for _, tt := range tests {
		got := ClassifyLabeled("staging", "dev2", "sha256:a", "sha256:b", tt.curLabel, tt.candLabel)
		if got != tt.want {
			t.Errorf("%s -> %s = %q, want %q", tt.curLabel, tt.candLabel, got, tt.want)
		}
	}
	if got := ClassifyLabeled("staging", "dev2", "sha256:a", "sha256:a", "6.7.1", "6.8.0"); got != "" {
		t.Errorf("same digest = %q, want up to date", got)
	}
}

func TestBuildMatrixClassifiesEnvironmentTagsByLabel(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	makeStore := func(tag, rev, label string) *store.Store {
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
			&sourcev1.OCIRepository{
				ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "web-app"},
				Spec: sourcev1.OCIRepositorySpec{
					URL:       "oci://registry/web-app",
					Reference: &sourcev1.OCIRepositoryRef{Tag: tag},
				},
				Status: sourcev1.OCIRepositoryStatus{
					Conditions: []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Succeeded"}},
					Artifact: &meta.Artifact{Revision: rev, Metadata: map[string]string{
						"org.opencontainers.image.revision": label,
					}},
				},
			},
		).Build()
		return store.New(c, store.NewBroker(time.Millisecond), "ocirepositories")
	}
	mgr := cluster.NewManager(store.NewBroker(time.Millisecond), nil)
	mgr.Add(cluster.ClusterConfig{Name: "dev2", Tier: "dev", Order: 1}, makeStore("dev2", "dev2@sha256:1900858aaaa", "1.3.0@sha1:451484e0000"), nil)
	mgr.Add(cluster.ClusterConfig{Name: "staging", Tier: "staging", Order: 2}, makeStore("staging", "staging@sha256:38bfe01bbbb", "1.1.0@sha1:0463e1b0000"), nil)

	row := BuildMatrix(context.Background(), mgr, true, true).Rows[0]
	if c := row.Cells[1]; !c.Behind || c.BumpType != "minor" {
		t.Errorf("staging cell: label %q behind %v bump %q, want minor", c.Label, c.Behind, c.BumpType)
	}
}
