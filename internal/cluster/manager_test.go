package cluster

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

func TestManagerOrderAndFreeze(t *testing.T) {
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&kustomizev1.Kustomization{ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "apps"}},
	).Build()
	broker := store.NewBroker(time.Millisecond)
	st := store.New(c, broker, "kustomizations")

	m := NewManager(broker, nil)
	m.Add(ClusterConfig{Name: "prod-us", Tier: "prod"}, st, nil)
	m.Add(ClusterConfig{Name: "dev", Tier: "dev"}, st, nil)
	m.Add(ClusterConfig{Name: "staging", Tier: "staging"}, st, nil)

	infos := m.Clusters()
	if len(infos) != 3 || infos[0].Name != "dev" || infos[1].Name != "staging" || infos[2].Name != "prod-us" {
		t.Fatalf("unexpected cluster order: %+v", infos)
	}

	fs, err := m.Freeze(context.Background(), "prod-us", "Release freeze", "jared", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if !fs.Active || len(fs.Targets) != 1 {
		t.Fatalf("freeze state = %+v", fs)
	}

	ks := &kustomizev1.Kustomization{}
	_ = c.Get(context.Background(), client.ObjectKey{Namespace: "flux-system", Name: "apps"}, ks)
	if !ks.Spec.Suspend {
		t.Fatal("expected Kustomization to be suspended by freeze")
	}

	resumed, err := m.Unfreeze(context.Background(), "prod-us")
	if err != nil || resumed != 1 {
		t.Fatalf("unfreeze = %d, %v", resumed, err)
	}
	_ = c.Get(context.Background(), client.ObjectKey{Namespace: "flux-system", Name: "apps"}, ks)
	if ks.Spec.Suspend {
		t.Fatal("expected Kustomization to be resumed after unfreeze")
	}
}

func newFreezeFixture(t *testing.T, objs ...client.Object) (client.Client, *store.Store, *store.Broker) {
	t.Helper()
	scheme, err := flux.NewScheme()
	if err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	broker := store.NewBroker(time.Millisecond)
	return c, store.New(c, broker, "kustomizations", "helmreleases"), broker
}

func suspended(t *testing.T, c client.Client, name string) bool {
	t.Helper()
	ks := &kustomizev1.Kustomization{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "flux-system", Name: name}, ks); err != nil {
		t.Fatal(err)
	}
	return ks.Spec.Suspend
}

// A freeze must survive a restart of fluxcd-ui: a new Manager reading the same
// cluster sees the freeze, its expiry, and can unfreeze it.
func TestFreezeSurvivesRestart(t *testing.T) {
	ks := func(name string, suspend bool) *kustomizev1.Kustomization {
		return &kustomizev1.Kustomization{
			ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: name},
			Spec:       kustomizev1.KustomizationSpec{Suspend: suspend},
		}
	}
	c, st, broker := newFreezeFixture(t, ks("apps", false), ks("infra", false), ks("parked", true))
	ctx := context.Background()

	first := NewManager(broker, nil)
	first.Add(ClusterConfig{Name: "staging"}, st, nil)
	if _, err := first.Freeze(ctx, "staging", "release week", "ada", 2*time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Freeze(ctx, "staging", "again", "ada", 0); !errors.Is(err, ErrAlreadyFrozen) {
		t.Fatalf("second freeze err = %v, want ErrAlreadyFrozen", err)
	}

	// "Restart": a fresh manager over the same cluster state.
	second := NewManager(broker, nil)
	second.Add(ClusterConfig{Name: "staging"}, st, nil)
	fs := second.FreezeOf("staging")
	if !fs.Active || fs.Reason != "release week" || fs.By != "ada" || fs.ExpiresAt.IsZero() || len(fs.Targets) != 2 {
		t.Fatalf("restored freeze = %+v", fs)
	}
	if !second.Clusters()[0].Freeze.Active {
		t.Fatal("Clusters() does not report the restored freeze")
	}

	n, err := second.Unfreeze(ctx, "staging")
	if err != nil || n != 2 {
		t.Fatalf("unfreeze = %d, %v", n, err)
	}
	if suspended(t, c, "apps") || suspended(t, c, "infra") {
		t.Fatal("frozen objects not resumed")
	}
	if !suspended(t, c, "parked") {
		t.Fatal("object suspended before the freeze was resumed")
	}
	if second.FreezeOf("staging").Active {
		t.Fatal("still frozen after unfreeze")
	}
	if objs, _, _ := st.FrozenObjects(ctx); len(objs) != 0 {
		t.Fatalf("freeze annotations left behind: %+v", objs)
	}
}

// An object an operator explicitly resumes or suspends during a freeze leaves
// the freeze: unfreezing must not override that choice.
func TestExplicitSuspendLeavesFreeze(t *testing.T) {
	c, st, broker := newFreezeFixture(t, &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "apps"},
	})
	ctx := context.Background()
	m := NewManager(broker, nil)
	m.Add(ClusterConfig{Name: "dev"}, st, nil)
	if _, err := m.Freeze(ctx, "dev", "", "ada", 0); err != nil {
		t.Fatal(err)
	}
	k, _ := flux.KindByID("kustomizations")
	if err := st.SetSuspended(ctx, k, "flux-system", "apps", true); err != nil {
		t.Fatal(err)
	}
	fresh := NewManager(broker, nil)
	fresh.Add(ClusterConfig{Name: "dev"}, st, nil)
	if fresh.FreezeOf("dev").Active {
		t.Fatal("explicitly suspended object still counted as frozen")
	}
	if _, err := m.Unfreeze(ctx, "dev"); err != nil {
		t.Fatal(err)
	}
	// The original manager still lists the object as a target; resuming it
	// would undo the operator's explicit suspend.
	if !suspended(t, c, "apps") {
		t.Fatal("unfreeze resumed an object the operator suspended explicitly")
	}
}

// In multi-replica deployments, freezes and unfreezes performed on one replica
// must be visible immediately to other replicas via the shared informer cache.
func TestFreezeSyncsAcrossReplicas(t *testing.T) {
	_, st, broker := newFreezeFixture(t, &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "apps"},
	})
	ctx := context.Background()

	replicaA := NewManager(broker, nil)
	replicaA.Add(ClusterConfig{Name: "prod", Tier: "prod"}, st, nil)
	replicaB := NewManager(broker, nil)
	replicaB.Add(ClusterConfig{Name: "prod", Tier: "prod"}, st, nil)

	// Both replicas observe the initial unfrozen state (warms caches).
	if replicaA.FreezeOf("prod").Active || replicaB.FreezeOf("prod").Active {
		t.Fatal("expected initially unfrozen")
	}

	// Replica B freezes prod (e.g. from an HTTP request or scheduled window).
	if _, err := replicaB.FreezeWith(ctx, "prod", FreezeOptions{
		Reason: "weekend window", By: "schedule:weekend", Window: "weekend", Duration: time.Hour,
	}); err != nil {
		t.Fatal(err)
	}

	// Replica A must immediately see the active freeze and its window metadata.
	gotA := replicaA.FreezeOf("prod")
	if !gotA.Active || gotA.Window != "weekend" || gotA.Reason != "weekend window" {
		t.Fatalf("replica A did not see replica B freeze: %+v", gotA)
	}
	if !replicaA.Clusters()[0].Freeze.Active {
		t.Fatal("replica A Clusters() did not report active freeze")
	}

	// Replica A unfreezes prod; replica B must immediately clear its freeze state.
	if n, err := replicaA.Unfreeze(ctx, "prod"); err != nil || n != 1 {
		t.Fatalf("replica A unfreeze = %d, %v", n, err)
	}
	if gotB := replicaB.FreezeOf("prod"); gotB.Active {
		t.Fatalf("replica B still reports frozen after replica A unfroze: %+v", gotB)
	}
}

func TestFreezeExpiryCallsCallbackAndWatchErrorMarksDisconnected(t *testing.T) {
	_, st, broker := newFreezeFixture(t, &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{Namespace: "flux-system", Name: "apps"},
	})
	ctx := context.Background()
	m := NewManager(broker, nil)
	m.Add(ClusterConfig{Name: "prod", Tier: "prod"}, st, nil)

	var expiredName, expiredTier, expiredReason string
	var expiredResumed int
	m.OnFreezeExpired = func(name, tier string, prev FreezeState, resumed int, err error) {
		if err != nil {
			t.Errorf("unexpected expiry err: %v", err)
		}
		expiredName, expiredTier, expiredReason, expiredResumed = name, tier, prev.Reason, resumed
	}

	if _, err := m.FreezeWith(ctx, "prod", FreezeOptions{Reason: "short freeze", By: "ada", Duration: time.Minute}); err != nil {
		t.Fatal(err)
	}
	m.expireFreezes(ctx, time.Now().Add(2*time.Minute))
	if expiredName != "prod" || expiredTier != "prod" || expiredReason != "short freeze" || expiredResumed != 1 {
		t.Fatalf("OnFreezeExpired got (%q, %q, %q, %d)", expiredName, expiredTier, expiredReason, expiredResumed)
	}

	st.SetWatchError(errors.New("dial tcp: connection refused"))
	infos := m.Clusters()
	if infos[0].Connected || infos[0].Err == "" {
		t.Fatalf("expected watch error to mark cluster disconnected: %+v", infos[0])
	}
}

// A clusters.yaml lists each management cluster's workload clusters, and
// the manager reports them with the cluster.
func TestConfigWorkloads(t *testing.T) {
	path := t.TempDir() + "/clusters.yaml"
	const doc = `clusters:
  - name: prod
    tier: prod
    workloads:
      - name: prod-euw1
        displayName: Prod EU
        secretRef: prod-euw1-kubeconfig
        region: eu-west-1
      - name: prod-use1
        secretRef: prod-use1-kubeconfig
`
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgs, err := LoadConfigFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := []WorkloadConfig{
		{Name: "prod-euw1", DisplayName: "Prod EU", SecretRef: "prod-euw1-kubeconfig", Region: "eu-west-1"},
		{Name: "prod-use1", SecretRef: "prod-use1-kubeconfig"},
	}
	if len(cfgs) != 1 || !slices.Equal(cfgs[0].Workloads, want) {
		t.Fatalf("workloads = %+v, want %+v", cfgs, want)
	}
}

// A discovered cluster's Secret declares its workload clusters in an
// annotation; one that does not parse declares none.
func TestDiscoveredWorkloads(t *testing.T) {
	sec := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "staging-kubeconfig", Annotations: map[string]string{
		"fluxcd-ui/cluster-name": "staging",
		"fluxcd-ui/workloads":    `[{name: stg-east, secretRef: stg-east-kubeconfig, region: us-east-1}, {"name": "stg-west", "secretRef": "stg-west-kubeconfig"}]`,
	}}}
	cfg := configFromSecret(sec, 0, "flux-system")
	want := []WorkloadConfig{
		{Name: "stg-east", SecretRef: "stg-east-kubeconfig", Region: "us-east-1"},
		{Name: "stg-west", SecretRef: "stg-west-kubeconfig"},
	}
	if cfg.Name != "staging" || !slices.Equal(cfg.Workloads, want) {
		t.Errorf("config = %+v, want staging with %+v", cfg, want)
	}
	sec.Annotations["fluxcd-ui/workloads"] = "{not: [a list"
	if cfg := configFromSecret(sec, 0, "flux-system"); cfg.Workloads != nil {
		t.Errorf("unparsable annotation gave workloads %+v", cfg.Workloads)
	}
}
