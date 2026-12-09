package store

import (
	"context"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

func TestPromoteHelmReleaseChart(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&helmv2.HelmRelease{
			ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "via-ref"},
			Spec: helmv2.HelmReleaseSpec{ChartRef: &helmv2.CrossNamespaceSourceReference{
				Kind: sourcev1.OCIRepositoryKind, Name: "chart", Namespace: "flux-system",
			}},
		},
		&sourcev1.OCIRepository{
			ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "chart"},
			Spec: sourcev1.OCIRepositorySpec{
				URL:       "oci://ghcr.io/example/charts/app",
				Reference: &sourcev1.OCIRepositoryRef{SemVer: ">=1.0.0"},
			},
		},
		&helmv2.HelmRelease{
			ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "via-chart"},
			Spec: helmv2.HelmReleaseSpec{Chart: &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{
				Chart: "app", Version: "1.0.0",
				SourceRef: helmv2.CrossNamespaceObjectReference{Kind: sourcev1.HelmRepositoryKind, Name: "repo"},
			}}},
		},
	).Build()
	st := New(c, nil, "helmreleases", "ocirepositories")
	ctx := context.Background()

	patched, err := st.PromoteHelmReleaseChart(ctx, "apps", "via-ref", "1.2.0+build.7", "")
	if err != nil {
		t.Fatal(err)
	}
	if patched.Kind != sourcev1.OCIRepositoryKind || patched.Name != "chart" {
		t.Fatalf("patched %v, want the chartRef OCIRepository", patched)
	}
	oci := &sourcev1.OCIRepository{}
	_ = c.Get(ctx, client.ObjectKey{Namespace: "flux-system", Name: "chart"}, oci)
	if oci.Spec.Reference.Tag != "1.2.0_build.7" || oci.Spec.Reference.SemVer != "" {
		t.Errorf("OCIRepository ref = %+v, want tag 1.2.0_build.7 and no semver", oci.Spec.Reference)
	}
	hr := &helmv2.HelmRelease{}
	_ = c.Get(ctx, client.ObjectKey{Namespace: "apps", Name: "via-ref"}, hr)
	if hr.Spec.Chart != nil {
		t.Error("chartRef HelmRelease got a spec.chart, which the API server rejects")
	}

	if _, err := st.PromoteHelmReleaseChart(ctx, "apps", "via-chart", "1.1.0", ""); err != nil {
		t.Fatal(err)
	}
	_ = c.Get(ctx, client.ObjectKey{Namespace: "apps", Name: "via-chart"}, hr)
	if hr.Spec.Chart.Spec.Version != "1.1.0" {
		t.Errorf("chart version = %q, want 1.1.0", hr.Spec.Chart.Spec.Version)
	}
}
