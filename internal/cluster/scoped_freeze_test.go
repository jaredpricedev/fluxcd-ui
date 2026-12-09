package cluster

import (
	"context"
	"slices"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// A freeze scoped to namespaces suspends only their objects, skips objects
// annotated freeze-exempt, and keeps its scope across a restart.
func TestScopedFreezeAndExemption(t *testing.T) {
	ks := func(ns, name string, ann map[string]string) *kustomizev1.Kustomization {
		return &kustomizev1.Kustomization{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Annotations: ann}}
	}
	c, st, broker := newFreezeFixture(t,
		ks("team-a", "web", nil),
		ks("team-a", "hotfix", map[string]string{AnnotationFreezeExempt: "true"}),
		ks("team-b", "api", nil),
		ks("flux-system", "infra", nil),
	)
	ctx := context.Background()
	m := NewManager(broker, nil)
	m.Add(ClusterConfig{Name: "prod", Tier: "prod"}, st, nil)

	until := time.Now().Add(time.Hour).Truncate(time.Second)
	fs, err := m.FreezeWith(ctx, "prod", FreezeOptions{Reason: "weekend", By: "schedule:weekend", ExpiresAt: until, Namespaces: []string{"team-*"}, Window: "weekend"})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"kustomizations/team-a/web", "kustomizations/team-b/api"}; !slices.Equal(fs.Targets, want) {
		t.Fatalf("targets = %v, want %v", fs.Targets, want)
	}
	isSuspended := func(ns, name string) bool {
		o := &kustomizev1.Kustomization{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, o); err != nil {
			t.Fatal(err)
		}
		return o.Spec.Suspend
	}
	if isSuspended("team-a", "hotfix") || isSuspended("flux-system", "infra") {
		t.Fatal("exempt or out-of-scope object suspended")
	}
	if !fs.Covers("team-b") || fs.Covers("flux-system") {
		t.Fatalf("Covers wrong for %v", fs.Namespaces)
	}

	restarted := NewManager(broker, nil)
	restarted.Add(ClusterConfig{Name: "prod", Tier: "prod"}, st, nil)
	got := restarted.FreezeOf("prod")
	if got.Window != "weekend" || !slices.Equal(got.Namespaces, []string{"team-*"}) || !got.ExpiresAt.Equal(until.UTC()) {
		t.Fatalf("restored = %+v", got)
	}
}
