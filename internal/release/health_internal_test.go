package release

import (
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

func TestObservedHealthRestartsTheSoakAfterAFailure(t *testing.T) {
	now := time.Date(2026, 12, 9, 3, 0, 0, 0, time.UTC)
	s := &Service{now: func() time.Time { return now }}
	healthy := func(digest string, arrived time.Time) store.ReleaseStatus {
		return store.ReleaseStatus{Version: "1.1.0", Digest: digest, State: flux.StateReady, ReadySince: arrived.Add(-time.Hour), DeployedAt: arrived}
	}
	const obj = "ocirepositories/flux-system/demo-app"

	// Healthy when first seen: the status says since when.
	if got := s.observeHealth(obj, "dev1", healthy("sha256:a", now.Add(-10*time.Minute))); !got.Equal(now.Add(-10 * time.Minute)) {
		t.Fatalf("first sight = %s", got)
	}
	// A broken push of the same tag: unhealthy.
	now = now.Add(time.Minute)
	broken := healthy("sha256:b", now)
	broken.Pending = []string{"Kustomization flux-system/demo-app"}
	if got := s.observeHealth(obj, "dev1", broken); !got.IsZero() {
		t.Fatalf("broken = %s", got)
	}
	// The fixed push arrived a minute ago, but the Kustomization was still
	// health-checking the broken one: the soak starts now.
	arrived := now.Add(30 * time.Second)
	now = now.Add(2 * time.Minute)
	if got := s.observeHealth(obj, "dev1", healthy("sha256:c", arrived)); !got.Equal(now) {
		t.Fatalf("recovered = %s, want %s", got, now)
	}
	start := now
	now = now.Add(time.Minute)
	if got := s.observeHealth(obj, "dev1", healthy("sha256:c", arrived)); !got.Equal(start) {
		t.Fatalf("still healthy = %s, want %s", got, start)
	}
	// A new artifact that arrives healthy soaks from its arrival.
	next := now.Add(-5 * time.Second)
	if got := s.observeHealth(obj, "dev1", healthy("sha256:d", next)); !got.Equal(next) {
		t.Fatalf("next artifact = %s, want %s", got, next)
	}
}

// An environment tag pushed again holds another artifact under the same
// name: its health must not count for the artifact that was requested.
func TestGateJudgesTheRequestedDigest(t *testing.T) {
	g := Gate{Digest: "sha256:a", Source: store.ReleaseStatus{Version: "dev2", Digest: "sha256:a"}}
	if g.sourceMoved("dev2") {
		t.Fatal("the source still runs the requested artifact")
	}
	g.Source.Digest = "sha256:b"
	if !g.sourceMoved("dev2") {
		t.Fatal("dev2 now holds another digest: the source moved on")
	}
	g.Source = store.ReleaseStatus{Version: "1.2.0"}
	if !g.sourceMoved("1.1.0") {
		t.Fatal("another version: the source moved on")
	}
	if (Gate{Source: store.ReleaseStatus{Version: "1.1.0", Digest: "sha256:b"}}).sourceMoved("1.1.0") {
		t.Fatal("without a requested digest, the version decides")
	}
}
