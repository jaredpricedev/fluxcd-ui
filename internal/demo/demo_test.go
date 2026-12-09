package demo

import (
	"log/slog"
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

func buildFleet(t *testing.T) *cluster.Manager {
	t.Helper()
	mgr, err := BuildManager(store.NewBroker(time.Millisecond), nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return mgr
}

// Every management cluster deploys to each of its configured workload
// clusters, through no kubeconfig Secret the fleet map cannot name, and
// runs something itself.
func TestFleetDeploysToWorkloadClusters(t *testing.T) {
	ctx := t.Context()
	mgr := buildFleet(t)
	for _, info := range mgr.Clusters() {
		cl, _ := mgr.Get(info.Name)
		configured := map[string]bool{}
		for _, wl := range info.Workloads {
			configured[wl.SecretRef] = true
		}
		targeted := map[string]bool{}
		local := 0
		for _, id := range []string{"kustomizations", "helmreleases"} {
			k, _ := flux.KindByID(id)
			rows, err := cl.Store.List(ctx, k)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range rows {
				switch {
				case r.RemoteTarget == "":
					local++
				case !configured[r.RemoteTarget]:
					t.Errorf("%s: %s %s/%s deploys through %q, not a workload cluster's kubeconfig", info.Name, k.GVK.Kind, r.Namespace, r.Name, r.RemoteTarget)
				default:
					targeted[r.RemoteTarget] = true
				}
			}
		}
		if len(configured) == 0 || local == 0 {
			t.Errorf("%s: %d workload clusters, %d objects applied locally", info.Name, len(configured), local)
		}
		for secret := range configured {
			if !targeted[secret] {
				t.Errorf("%s: nothing deploys through %s", info.Name, secret)
			}
		}
	}

	// The EU checkout-ui rollout is in flight, as the UI derives it.
	prod, _ := mgr.Get("prod")
	hk, _ := flux.KindByID("helmreleases")
	d, err := prod.Store.Get(ctx, hk, "apps-eu", "checkout-ui")
	if err != nil {
		t.Fatal(err)
	}
	if d.Status.State != flux.StateProgressing || d.RemoteTarget != "prod-euw1-kubeconfig" {
		t.Errorf("apps-eu/checkout-ui: %s via %q, want Progressing via prod-euw1-kubeconfig", d.Status.State, d.RemoteTarget)
	}
}

// A promotion re-tags the OCIRepository in the management cluster: every
// release and Kustomization built from it, whichever namespace and workload
// cluster they deploy from and to, rolls out the registry's artifact.
func TestPromotionRollsOutToEveryWorkloadCluster(t *testing.T) {
	ctx := t.Context()
	mgr := buildFleet(t)
	prod, _ := mgr.Get("prod")
	staging, _ := mgr.Get("staging")

	for _, tc := range []struct{ name, tag string }{
		{"payments-api", "1.4.2"},  // HelmReleases in apps and apps-eu
		{"inventory-svc", "3.2.0"}, // a Kustomization
	} {
		if err := prod.Store.PatchOCIRef(ctx, "flux-system", tc.name, tc.tag, "", ""); err != nil {
			t.Fatal(err)
		}
		want, err := staging.Store.ReleaseStatus(ctx, "ocirepositories", "flux-system", tc.name)
		if err != nil {
			t.Fatal(err)
		}
		got, err := prod.Store.ReleaseStatus(ctx, "ocirepositories", "flux-system", tc.name)
		if err != nil {
			t.Fatal(err)
		}
		if got.Version != tc.tag || got.Digest != want.Digest || !got.Healthy() {
			t.Errorf("prod %s after promotion: %s@%s, %s; want %s@%s, healthy", tc.name, got.Version, got.Digest, got.Summary(), tc.tag, want.Digest)
		}
	}
}
