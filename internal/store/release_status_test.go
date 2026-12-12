package store

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

const variantRev = "2.0.0-dev1@sha256:2222222222222222222222222222222222222222222222222222222222222222"

// variantFleet is kmbldr's shape in one management cluster: the variant
// source payments-2.0.0-dev1, applied by the Kustomization
// payments-dev1-east, which creates two HelmReleases for the workload
// cluster dev1-east (kubeConfig set, so their pods are not visible here).
func variantFleet(t *testing.T, ksApplied string, hrs ...*helmv2.HelmRelease) *Store {
	t.Helper()
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	ago := metav1.NewTime(time.Now().Add(-10 * time.Minute))
	ready := []metav1.Condition{{Type: fluxmeta.ReadyCondition, Status: metav1.ConditionTrue, Reason: "ReconciliationSucceeded", LastTransitionTime: ago}}
	objs := []client.Object{
		&sourcev1.OCIRepository{
			ObjectMeta: om("flux-system", "payments-2.0.0-dev1"),
			Spec:       sourcev1.OCIRepositorySpec{URL: "oci://reg.example/kmbldr/payments", Reference: &sourcev1.OCIRepositoryRef{Tag: "2.0.0-dev1"}},
			Status: sourcev1.OCIRepositoryStatus{
				Artifact:   &fluxmeta.Artifact{Revision: variantRev, LastUpdateTime: ago},
				Conditions: ready,
			},
		},
		&kustomizev1.Kustomization{
			ObjectMeta: om("flux-system", "payments-dev1-east"),
			Spec:       kustomizev1.KustomizationSpec{SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "payments-2.0.0-dev1"}},
			Status: kustomizev1.KustomizationStatus{
				LastAppliedRevision: ksApplied,
				Conditions:          ready,
				Inventory: &kustomizev1.ResourceInventory{Entries: []kustomizev1.ResourceRef{
					{ID: "cluster-dev1-east_payments_helm.toolkit.fluxcd.io_HelmRelease", Version: "v2"},
					{ID: "cluster-dev1-east_payments-config_helm.toolkit.fluxcd.io_HelmRelease", Version: "v2"},
					{ID: "cluster-dev1-east_payments-values_v1_ConfigMap", Version: "v1"},
				}},
			},
		},
	}
	for _, hr := range hrs {
		objs = append(objs, hr)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).WithStatusSubresource().Build()
	return New(c, NewBroker(time.Millisecond), "ocirepositories", "kustomizations", "helmreleases")
}

// remoteHR is a HelmRelease kmbldr's Kustomization creates for a workload
// cluster: it takes its chart from a chart source, not the variant.
func remoteHR(name string, ready metav1.ConditionStatus, msg string, generation, observed int64) *helmv2.HelmRelease {
	reason := "UpgradeSucceeded"
	if ready == metav1.ConditionFalse {
		reason = "UpgradeFailed"
	}
	return &helmv2.HelmRelease{
		ObjectMeta: metav1.ObjectMeta{Namespace: "cluster-dev1-east", Name: name, Generation: generation},
		Spec: helmv2.HelmReleaseSpec{
			KubeConfig: &fluxmeta.KubeConfigReference{SecretRef: &fluxmeta.SecretKeyReference{Name: "kubeconfig"}},
			ChartRef:   &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: name + "-app-3.4.1", Namespace: "flux-system"},
		},
		Status: helmv2.HelmReleaseStatus{
			ObservedGeneration: observed,
			Conditions: []metav1.Condition{{
				Type: fluxmeta.ReadyCondition, Status: ready, Reason: reason, Message: msg,
				LastTransitionTime: metav1.NewTime(time.Now().Add(-5 * time.Minute)),
			}},
		},
	}
}

func variantStatus(t *testing.T, st *Store) ReleaseStatus {
	t.Helper()
	rs, err := st.ReleaseStatus(context.Background(), "ocirepositories", "flux-system", "payments-2.0.0-dev1")
	if err != nil {
		t.Fatal(err)
	}
	return rs
}

// A Kustomization is Ready once it has applied the HelmReleases, so the
// version is judged by them too.
func TestReleaseStatusFollowsHelmReleasesTheKustomizationApplied(t *testing.T) {
	const via = " (applied by Kustomization flux-system/payments-dev1-east)"

	t.Run("healthy", func(t *testing.T) {
		rs := variantStatus(t, variantFleet(t, variantRev,
			remoteHR("payments", metav1.ConditionTrue, "", 2, 2),
			remoteHR("payments-config", metav1.ConditionTrue, "", 1, 1)))
		if !rs.Healthy() || rs.Applied != 1 || rs.Consumers != 1 {
			t.Fatalf("expected a confirmed apply, got %+v", rs)
		}
	})

	t.Run("a failing HelmRelease fails the version", func(t *testing.T) {
		rs := variantStatus(t, variantFleet(t, variantRev,
			remoteHR("payments", metav1.ConditionFalse, "Helm upgrade failed: context deadline exceeded", 2, 2),
			remoteHR("payments-config", metav1.ConditionTrue, "", 1, 1)))
		want := "HelmRelease cluster-dev1-east/payments" + via + ": Helm upgrade failed: context deadline exceeded"
		if !rs.Failed() || !slices.Contains(rs.Problems, want) {
			t.Fatalf("problems = %q, want %q", rs.Problems, want)
		}
	})

	t.Run("a HelmRelease that has not acted on its new spec is pending", func(t *testing.T) {
		rs := variantStatus(t, variantFleet(t, variantRev,
			remoteHR("payments", metav1.ConditionTrue, "", 3, 2),
			remoteHR("payments-config", metav1.ConditionTrue, "", 1, 1)))
		if rs.Healthy() || !slices.Equal(rs.Pending, []string{"HelmRelease cluster-dev1-east/payments" + via}) {
			t.Fatalf("pending = %q", rs.Pending)
		}
	})

	t.Run("a HelmRelease not created yet is pending", func(t *testing.T) {
		rs := variantStatus(t, variantFleet(t, variantRev, remoteHR("payments", metav1.ConditionTrue, "", 1, 1)))
		if rs.Healthy() || len(rs.Pending) != 1 || !strings.Contains(rs.Pending[0], "payments-config") || !strings.Contains(rs.Pending[0], "not found yet") {
			t.Fatalf("pending = %q", rs.Pending)
		}
	})

	// Until the Kustomization applies this revision its HelmReleases run
	// the previous one: their state says nothing about this version.
	t.Run("before the Kustomization applies the revision", func(t *testing.T) {
		rs := variantStatus(t, variantFleet(t, "1.9.0-dev1@sha256:1111",
			remoteHR("payments", metav1.ConditionFalse, "old build broken", 2, 2),
			remoteHR("payments-config", metav1.ConditionTrue, "", 1, 1)))
		if rs.Applied != 0 || rs.Consumers != 1 || !strings.Contains(rs.InventoryError, "old build broken") || rs.Failed() || !slices.Equal(rs.Pending, []string{"Kustomization flux-system/payments-dev1-east"}) {
			t.Fatalf("problems = %q, pending = %q", rs.Problems, rs.Pending)
		}
	})
}

func TestMemoReadsOncePerPass(t *testing.T) {
	calls := 0
	read := func(ctx context.Context) int {
		n, _ := Memo(ctx, "k", func() (int, error) { calls++; return calls, nil })
		return n
	}
	ctx := context.Background()
	read(ctx)
	read(ctx)
	if calls != 2 {
		t.Fatalf("without a pass cache: %d reads, want 2", calls)
	}
	calls = 0
	pass := WithPassCache(ctx)
	if WithPassCache(pass) != pass {
		t.Fatal("WithPassCache replaced the pass cache already on the context")
	}
	if a, b := read(pass), read(pass); a != 1 || b != 1 || calls != 1 {
		t.Fatalf("with a pass cache: got %d, %d after %d reads, want 1, 1 after 1", a, b, calls)
	}
	if read(WithPassCache(ctx)) != 2 {
		t.Fatal("a new pass reads again")
	}
}

func TestHealthySinceIncludesRemoteRecovery(t *testing.T) {
	hr := remoteHR("payments", metav1.ConditionTrue, "", 2, 2)
	at := time.Now().UTC().Truncate(time.Second).Add(-time.Minute)
	hr.Status.Conditions[0].LastTransitionTime = metav1.NewTime(at)
	rs := variantStatus(t, variantFleet(t, variantRev, hr, remoteHR("payments-config", metav1.ConditionTrue, "", 1, 1)))
	if !rs.Healthy() || !rs.HealthySince().Equal(at) {
		t.Fatalf("soak began at %v, expected last HelmRelease recovery %v", rs.HealthySince(), at)
	}
}
