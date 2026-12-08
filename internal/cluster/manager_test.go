package cluster

import (
	"context"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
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
