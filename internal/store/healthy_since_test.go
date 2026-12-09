package store

import (
	"testing"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

func TestHealthySinceWaitsForConsumers(t *testing.T) {
	t0 := time.Date(2026, 12, 9, 3, 0, 0, 0, time.UTC)
	rs := ReleaseStatus{State: flux.StateReady, ReadySince: t0.Add(-time.Hour), DeployedAt: t0}
	if got := rs.HealthySince(); !got.Equal(t0) {
		t.Fatalf("HealthySince = %s, want the arrival %s", got, t0)
	}
	// A Kustomization still health-checking a broken build takes the
	// fixed one only later: the soak starts when it is Ready again.
	rs.ConsumersReadySince = t0.Add(45 * time.Second)
	if got := rs.HealthySince(); !got.Equal(rs.ConsumersReadySince) {
		t.Fatalf("HealthySince = %s, want the consumers' %s", got, rs.ConsumersReadySince)
	}
	rs.Pending = []string{"Kustomization flux-system/app"}
	if got := rs.HealthySince(); !got.IsZero() {
		t.Fatalf("HealthySince while a consumer is pending = %s", got)
	}
}
