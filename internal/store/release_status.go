package store

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
)

// ReleaseStatus is the rollout state of the version an OCIRepository or a
// HelmRelease delivers in one cluster, which promotion gates and pipeline
// verification judge.
type ReleaseStatus struct {
	Version string
	Digest  string
	State   flux.State
	Message string
	// ReadySince is when the object last became Ready (zero when not Ready).
	ReadySince time.Time
	// DeployedAt is when the current version arrived: the artifact's
	// update for an OCIRepository, the Helm release's deployment for a
	// HelmRelease.
	DeployedAt time.Time
	// ConsumersReadySince is when the last of the consumers (of an
	// OCIRepository) became Ready: a consumer that failed or was still
	// applying the version makes the soak start when it recovers.
	ConsumersReadySince time.Time
	// Pending reports consumers (of an OCIRepository) still rolling out the
	// version.
	Pending []string
	// Problems lists what makes the version unhealthy: failing consumers
	// and pods that cannot pull their image, crash, ...
	Problems []string
}

// Healthy reports whether the version is fully rolled out and working.
func (r ReleaseStatus) Healthy() bool {
	return r.State == flux.StateReady && len(r.Problems) == 0 && len(r.Pending) == 0
}

// Failed reports whether the rollout of the version is failing.
func (r ReleaseStatus) Failed() bool {
	return r.State == flux.StateFailed || len(r.Problems) > 0
}

// HealthySince is when the version became healthy: the latest of its
// arrival, the object becoming Ready and its consumers becoming Ready. It is zero while not healthy.
func (r ReleaseStatus) HealthySince() time.Time {
	if !r.Healthy() {
		return time.Time{}
	}
	since := r.DeployedAt
	for _, t := range []time.Time{r.ReadySince, r.ConsumersReadySince} {
		if t.After(since) {
			since = t
		}
	}
	return since
}

// Summary describes the status in one line.
func (r ReleaseStatus) Summary() string {
	switch {
	case len(r.Problems) > 0:
		return r.Problems[0]
	case r.State == flux.StateFailed:
		return cmp.Or(r.Message, "reconciliation failed")
	case len(r.Pending) > 0:
		return "rolling out to " + strings.Join(r.Pending, ", ")
	case r.State != flux.StateReady:
		return cmp.Or(r.Message, strings.ToLower(string(r.State)))
	default:
		return "healthy"
	}
}

// SplitVersion splits a Flux revision such as "1.2.3@sha256:..." into its
// version and digest.
func SplitVersion(rev string) (version, digest string) {
	rev = strings.TrimSpace(rev)
	if head, tail, ok := strings.Cut(rev, "@"); ok {
		return head, tail
	}
	if head, tail, ok := strings.Cut(rev, "+"); ok && strings.HasPrefix(tail, "sha256") {
		return head, tail
	}
	return rev, ""
}

// ReleaseStatus reports the state of the version an OCIRepository or a
// HelmRelease delivers. For an OCIRepository, the HelmReleases (via
// chartRef) and Kustomizations reconciling from it must have applied its
// revision; for both, the pods of the workloads involved must be healthy.
func (s *Store) ReleaseStatus(ctx context.Context, kindID, namespace, name string) (ReleaseStatus, error) {
	k, ok := flux.KindByID(kindID)
	if !ok {
		return ReleaseStatus{}, fmt.Errorf("unknown kind %q", kindID)
	}
	obj := k.NewObjectFor(s.State(k.ID).GVK)
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj); err != nil {
		return ReleaseStatus{}, err
	}
	detail := k.Describe(obj)
	rs := ReleaseStatus{State: detail.Status.State, Message: detail.Status.Message}
	if c := apimeta.FindStatusCondition(detail.Conditions, meta.ReadyCondition); c != nil && c.Status == "True" {
		rs.ReadySince = c.LastTransitionTime.Time
	}

	switch o := obj.(type) {
	case *sourcev1.OCIRepository:
		rs.Version, rs.Digest = SplitVersion(detail.Revision)
		if o.Status.Artifact != nil {
			rs.DeployedAt = o.Status.Artifact.LastUpdateTime.Time
		}
		s.consumerStatus(ctx, o, &rs)
	case *helmv2.HelmRelease:
		rs.Version, rs.Digest = SplitVersion(cmp.Or(o.Status.LastAttemptedRevision, detail.Revision))
		if latest := flux.LatestSnapshot(o.Status.History); latest != nil {
			rs.DeployedAt = latest.LastDeployed.Time
		}
		for _, c := range s.workloadProblems(ctx, obj, detail) {
			rs.Problems = append(rs.Problems, c.Title)
		}
	default:
		return ReleaseStatus{}, fmt.Errorf("%s is not promotable", k.GVK.Kind)
	}
	return rs, nil
}

// consumerStatus judges the objects that reconcile from oci.
func (s *Store) consumerStatus(ctx context.Context, oci *sourcev1.OCIRepository, rs *ReleaseStatus) {
	rev := ""
	if oci.Status.Artifact != nil {
		rev = oci.Status.Artifact.Revision
	}
	check := func(kind, ns, name string, obj client.Object, k flux.Kind, applied bool) {
		d := k.Describe(obj)
		label := kind + " " + ns + "/" + name
		switch {
		case d.Status.State == flux.StateSuspended:
			// A suspended consumer (frozen, parked) neither blocks nor fails.
		case d.Status.State == flux.StateFailed:
			rs.Problems = append(rs.Problems, label+": "+cmp.Or(d.Status.Message, "failed"))
		case !applied || d.Status.State != flux.StateReady:
			rs.Pending = append(rs.Pending, label)
		default:
			if c := apimeta.FindStatusCondition(d.Conditions, meta.ReadyCondition); c != nil && c.LastTransitionTime.After(rs.ConsumersReadySince) {
				rs.ConsumersReadySince = c.LastTransitionTime.Time
			}
		}
		if d.Status.State != flux.StateSuspended {
			for _, c := range s.workloadProblems(ctx, obj, d) {
				rs.Problems = append(rs.Problems, c.Title)
			}
		}
	}

	if hk, ok := flux.KindByID("helmreleases"); ok && s.State(hk.ID).Synced {
		var hrs helmv2.HelmReleaseList
		if s.reader.List(ctx, &hrs) == nil {
			for i := range hrs.Items {
				hr := &hrs.Items[i]
				r := hr.Spec.ChartRef
				if r == nil || r.Kind != sourcev1.OCIRepositoryKind || r.Name != oci.Name || cmp.Or(r.Namespace, hr.Namespace) != oci.Namespace {
					continue
				}
				ver, _ := SplitVersion(flux.OCIRevision(oci))
				applied := sameVersion(hr.Status.LastAttemptedRevision, ver)
				check("HelmRelease", hr.Namespace, hr.Name, hr, hk, applied)
			}
		}
	}
	if kk, ok := flux.KindByID("kustomizations"); ok && s.State(kk.ID).Synced {
		var kss kustomizev1.KustomizationList
		if s.reader.List(ctx, &kss) == nil {
			for i := range kss.Items {
				ks := &kss.Items[i]
				r := ks.Spec.SourceRef
				if r.Kind != sourcev1.OCIRepositoryKind || r.Name != oci.Name || cmp.Or(r.Namespace, ks.Namespace) != oci.Namespace {
					continue
				}
				check("Kustomization", ks.Namespace, ks.Name, ks, kk, ks.Status.LastAppliedRevision == rev)
			}
		}
	}
	slices.Sort(rs.Pending)
}

// sameVersion compares a chart version Helm reports with an OCI tag, which
// spells SemVer build metadata with "_" instead of "+". helm-controller
// may append the artifact digest to the version (see StripChartDigest).
func sameVersion(chartVersion, tag string) bool {
	v, _ := SplitVersion(chartVersion)
	if v == "" {
		return false
	}
	plus := strings.ReplaceAll(tag, "_", "+")
	return v == tag || v == plus || StripChartDigest(v) == plus
}

// Annotations returns the annotations of a Flux object.
func (s *Store) Annotations(ctx context.Context, k flux.Kind, namespace, name string) (map[string]string, error) {
	obj := k.NewObjectFor(s.State(k.ID).GVK)
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj); err != nil {
		return nil, err
	}
	return obj.GetAnnotations(), nil
}
