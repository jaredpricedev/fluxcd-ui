package store

import (
	"context"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

// appliedBy is the metadata kustomize-controller leaves on what it applies.
func appliedBy(namespace, name, ksName string, annotations map[string]string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Namespace: namespace, Name: name, Annotations: annotations, Labels: map[string]string{
		"kustomize.toolkit.fluxcd.io/name": ksName, "kustomize.toolkit.fluxcd.io/namespace": "flux-system",
	}}
}

func TestDirectPatchOwner(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&kustomizev1.Kustomization{ObjectMeta: om("flux-system", "apps")},
		&sourcev1.OCIRepository{ObjectMeta: appliedBy("flux-system", "managed", "apps", nil)},
		&sourcev1.OCIRepository{ObjectMeta: appliedBy("flux-system", "hands-off", "apps", map[string]string{"kustomize.toolkit.fluxcd.io/reconcile": "disabled"})},
		&sourcev1.OCIRepository{ObjectMeta: appliedBy("flux-system", "create-only", "apps", map[string]string{"kustomize.toolkit.fluxcd.io/ssa": "IfNotPresent"})},
		&sourcev1.OCIRepository{ObjectMeta: appliedBy("flux-system", "orphan", "deleted-ks", nil)},
		&sourcev1.OCIRepository{ObjectMeta: om("flux-system", "by-hand")},
		&sourcev1.OCIRepository{ObjectMeta: appliedBy("flux-system", "chart", "apps", nil)},
		&helmv2.HelmRelease{
			ObjectMeta: om("apps", "via-chartref"), // applied by hand, but its chart source is not
			Spec:       helmv2.HelmReleaseSpec{ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: "OCIRepository", Name: "chart", Namespace: "flux-system"}},
		},
		&helmv2.HelmRelease{
			ObjectMeta: appliedBy("apps", "via-chart", "apps", nil),
			Spec:       helmv2.HelmReleaseSpec{Chart: &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{Chart: "podinfo"}}},
		},
	).Build()
	st := New(c, NewBroker(time.Millisecond))
	ctx := context.Background()
	for _, tt := range []struct {
		kind, ns, name string
		target         string
		owner          string
		blocked        bool
	}{
		{"ocirepositories", "flux-system", "managed", "OCIRepository flux-system/managed", "flux-system/apps", true},
		{"ocirepositories", "flux-system", "hands-off", "OCIRepository flux-system/hands-off", "flux-system/apps", false},
		{"ocirepositories", "flux-system", "create-only", "OCIRepository flux-system/create-only", "flux-system/apps", false},
		{"ocirepositories", "flux-system", "orphan", "OCIRepository flux-system/orphan", "flux-system/deleted-ks", false},
		{"ocirepositories", "flux-system", "by-hand", "OCIRepository flux-system/by-hand", "", false},
		{"helmreleases", "apps", "via-chartref", "OCIRepository flux-system/chart", "flux-system/apps", true},
		{"helmreleases", "apps", "via-chart", "HelmRelease apps/via-chart", "flux-system/apps", true},
	} {
		target, owner, blocked := st.DirectPatchOwner(ctx, tt.kind, tt.ns, tt.name)
		if target.String() != tt.target || owner != tt.owner || blocked != tt.blocked {
			t.Errorf("%s %s/%s = %s, %q, %v; want %s, %q, %v", tt.kind, tt.ns, tt.name, target, owner, blocked, tt.target, tt.owner, tt.blocked)
		}
	}
}
