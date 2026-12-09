package store

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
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

func TestChartSourceDigestIsTheManifestDigest(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	const manifest = "sha256:3f68101cada19cff8ded3b130348c90d6d63ecb3355f7cd7645493dc5658d645"
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&sourcev1.OCIRepository{
			ObjectMeta: om("flux-system", "chart"),
			Spec:       sourcev1.OCIRepositorySpec{Reference: &sourcev1.OCIRepositoryRef{Tag: "dev1"}},
			Status: sourcev1.OCIRepositoryStatus{Artifact: &fluxmeta.Artifact{
				Revision: "dev1@" + manifest,
				Digest:   "sha256:ef26a663c4d434fe9a68d802ef15887d3100c2640255f99ee4be27d83d3d83c1", // the stored tarball
			}},
		},
		&helmv2.HelmRelease{
			ObjectMeta: om("apps", "web"),
			Spec:       helmv2.HelmReleaseSpec{ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: "OCIRepository", Name: "chart", Namespace: "flux-system"}},
		},
	).Build()
	st := New(c, NewBroker(time.Millisecond))
	if got := st.ChartSourceDigest(context.Background(), "apps", "web"); got != manifest {
		t.Fatalf("ChartSourceDigest = %s, want the manifest digest %s", got, manifest)
	}
}

// A HelmRelease's chart source may follow an environment tag ("dev1"):
// helm-controller then reports the chart's own version, with the start of
// the artifact's digest appended. Values from the lab.
func TestAppliedChartJudgesEnvironmentTagsByDigest(t *testing.T) {
	oci := func(tag, digest string) *sourcev1.OCIRepository {
		return &sourcev1.OCIRepository{
			Spec:   sourcev1.OCIRepositorySpec{Reference: &sourcev1.OCIRepositoryRef{Tag: tag}},
			Status: sourcev1.OCIRepositoryStatus{Artifact: &fluxmeta.Artifact{Revision: tag + "@" + digest}},
		}
	}
	const d680 = "sha256:d0ab3dd8da70464bb7b81a882d7ff94ac91a1fd6a35c88473f489200ec3afd08"
	const d671 = "sha256:3f68101cada19cff8ded9b5bd8a3e1e2f9c1e6f1cbd0a1d2c3b4a5968778695a"
	tests := []struct {
		hrRev string
		src   *sourcev1.OCIRepository
		want  bool
	}{
		{"6.8.0+d0ab3dd8da70", oci("dev1", d680), true},
		{"6.7.1+3f68101cada1", oci("dev1", d680), false}, // still on the previous chart
		{"6.8.0+d0ab3dd8da70", oci("6.8.0", d680), true},
		{"6.8.0", oci("6.8.0", d680), true}, // no digest reported: the version decides
		{"6.7.1", oci("6.8.0", d680), false},
		{"1.0.0+build.1", oci("1.0.0_build.1", d671), true},
		{"", oci("dev1", d680), false},
	}
	for _, tt := range tests {
		if got := appliedChart(tt.hrRev, tt.src); got != tt.want {
			t.Errorf("appliedChart(%q, %s) = %v, want %v", tt.hrRev, tt.src.Status.Artifact.Revision, got, tt.want)
		}
	}
}

// The release status of a HelmRelease splits its version as the promotions
// matrix does, so a pipeline's soak and verification find the version.
func TestHelmReleaseStatusSplitsTheChartDigest(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	hr := func(name, rev string) *helmv2.HelmRelease {
		return &helmv2.HelmRelease{ObjectMeta: om("apps", name), Status: helmv2.HelmReleaseStatus{LastAttemptedRevision: rev}}
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		hr("oci-chart", "6.7.1+4d5bd3562f0b"), hr("repo-chart", "6.7.0"),
	).Build()
	st := New(c, NewBroker(time.Millisecond))
	for name, want := range map[string][2]string{
		"oci-chart":  {"6.7.1", "4d5bd3562f0b"},
		"repo-chart": {"6.7.0", ""},
	} {
		rs, err := st.ReleaseStatus(context.Background(), "helmreleases", "apps", name)
		if err != nil {
			t.Fatal(err)
		}
		if rs.Version != want[0] || rs.Digest != want[1] {
			t.Errorf("%s: version %q digest %q, want %q %q", name, rs.Version, rs.Digest, want[0], want[1])
		}
	}
}

func TestFluxOperatorDirectPatchOwnerAndGateHold(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	const rev = "1.0.0@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&sourcev1.OCIRepository{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "flux-system", Name: "by-operator",
				Labels: map[string]string{
					"fluxcd.controlplane.io/name":      "apps",
					"fluxcd.controlplane.io/namespace": "flux-system",
				},
			},
		},
		&sourcev1.OCIRepository{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "flux-system", Name: "operator-disabled",
				Labels:      map[string]string{"resourceset.fluxcd.controlplane.io/name": "apps"},
				Annotations: map[string]string{"fluxcd.controlplane.io/reconcile": "disabled"},
			},
		},
		&sourcev1.OCIRepository{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "flux-system", Name: "held-app",
				ManagedFields: []metav1.ManagedFieldsEntry{{
					Manager:    "kustomize-controller",
					Operation:  metav1.ManagedFieldsOperationApply,
					APIVersion: "source.toolkit.fluxcd.io/v1",
					FieldsType: "FieldsV1",
					FieldsV1:   &metav1.FieldsV1{Raw: []byte(`{"f:spec":{"f:suspend":{}}}`)},
				}},
			},
			Spec: sourcev1.OCIRepositorySpec{URL: "oci://reg.example/org/app", Reference: &sourcev1.OCIRepositoryRef{Tag: "1.0.0"}},
			Status: sourcev1.OCIRepositoryStatus{Artifact: &fluxmeta.Artifact{
				Revision:       rev,
				LastUpdateTime: metav1.NewTime(time.Now().Add(-5 * time.Minute)),
				Metadata:       map[string]string{"org.opencontainers.image.revision": "abc1234"},
			}},
		},
		&kustomizev1.Kustomization{
			ObjectMeta: om("flux-system", "held-app"),
			Spec:       kustomizev1.KustomizationSpec{SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "held-app"}},
			Status: kustomizev1.KustomizationStatus{
				LastAppliedRevision: rev,
				Conditions:          []metav1.Condition{{Type: fluxmeta.ReadyCondition, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Now().Add(-5 * time.Minute))}},
			},
		},
	).Build()

	st := New(c, NewBroker(time.Millisecond), "ocirepositories", "kustomizations")
	ctx := context.Background()

	_, owner, blocked := st.DirectPatchOwner(ctx, "ocirepositories", "flux-system", "by-operator")
	if !blocked || owner != "flux-operator:flux-system/apps" {
		t.Fatalf("Flux Operator DirectPatchOwner = %q, %v; want blocked flux-operator:flux-system/apps", owner, blocked)
	}
	_, owner, blocked = st.DirectPatchOwner(ctx, "ocirepositories", "flux-system", "operator-disabled")
	if blocked || owner != "flux-operator:flux-system/apps" {
		t.Fatalf("Flux Operator disabled DirectPatchOwner = %q, %v; want unblocked", owner, blocked)
	}

	// suspendFieldOwner detects kustomize-controller / flux-operator owning spec.suspend.
	if got := suspendFieldOwner([]metav1.ManagedFieldsEntry{{
		Manager:  "kustomize-controller",
		FieldsV1: &metav1.FieldsV1{Raw: []byte(`{"f:spec":{"f:suspend":{}}}`)},
	}}); got != "kustomize-controller" {
		t.Fatalf("suspendFieldOwner(kustomize-controller) = %q", got)
	}
	if got := suspendFieldOwner([]metav1.ManagedFieldsEntry{{
		Manager:  "flux-operator",
		FieldsV1: &metav1.FieldsV1{Raw: []byte(`{"f:spec":{"f:url":{}}}`)},
	}}); got != "" {
		t.Fatalf("suspendFieldOwner without f:suspend = %q, want empty", got)
	}

	before, err := st.OCIRepo(ctx, "flux-system", "held-app")
	if err != nil {
		t.Fatal(err)
	}
	if before.RevisionMeta != "abc1234" {
		t.Fatalf("before hold: RevisionMeta=%q", before.RevisionMeta)
	}

	// Gate-hold suspends OCIRepository and still reports Healthy() via
	// ReleaseStatus when downstream Kustomization applied its cached artifact.
	if err := st.SetGateHold(ctx, "flux-system", "held-app", &GateHoldState{State: GateStateHeld, Pipeline: "p"}, true); err != nil {
		t.Fatal(err)
	}
	info, err := st.OCIRepo(ctx, "flux-system", "held-app")
	if err != nil {
		t.Fatal(err)
	}
	if !info.Suspended || info.GateHold == nil || info.GateHold.State != GateStateHeld {
		t.Fatalf("unexpected OCIRepo hold state: %+v", info)
	}
	rs, err := st.ReleaseStatus(ctx, "ocirepositories", "flux-system", "held-app")
	if err != nil {
		t.Fatal(err)
	}
	if !rs.Healthy() {
		t.Fatalf("gate-held OCIRepository with healthy consumer should be Healthy(), got state=%s summary=%s", rs.State, rs.Summary())
	}
}

func TestProbeHealthDetectsOutageAndRecovery(t *testing.T) {
	if got := ShortWatchErr(errors.New(`Get "https://1.2.3.4:6443/version": dial tcp 1.2.3.4:6443: connect: connection refused`)); got != "API server connection refused" {
		t.Fatalf("ShortWatchErr = %q", got)
	}
	if got := ShortWatchErr(errors.New("context deadline exceeded")); got != "API server timed out" {
		t.Fatalf("ShortWatchErr timeout = %q", got)
	}

	healthy := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !healthy {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"major":"1","minor":"31","gitVersion":"v1.31.0"}`))
	}))
	defer srv.Close()

	cs, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	st := New(fake.NewClientBuilder().Build(), NewBroker(time.Millisecond))
	st.clientset = cs

	if err := st.probeHealth(context.Background()); err != nil || st.WatchErr() != nil {
		t.Fatalf("healthy probe = %v, watchErr=%v", err, st.WatchErr())
	}
	healthy = false
	if err := st.probeHealth(context.Background()); err == nil || st.WatchErr() == nil {
		t.Fatalf("unhealthy probe must set WatchErr: err=%v watchErr=%v", err, st.WatchErr())
	}
	healthy = true
	if err := st.probeHealth(context.Background()); err != nil || st.WatchErr() != nil {
		t.Fatalf("recovery probe must clear WatchErr: err=%v watchErr=%v", err, st.WatchErr())
	}
}
