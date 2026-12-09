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
	// RevisionMeta is org.opencontainers.image.revision from the OCI artifact's
	// metadata when present (used by freeze-gate to match commits across clusters).
	RevisionMeta string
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

// HealthySince is when the version became healthy: the later of its
// arrival and the object becoming Ready. It is zero while not healthy.
func (r ReleaseStatus) HealthySince() time.Time {
	if !r.Healthy() {
		return time.Time{}
	}
	if r.DeployedAt.After(r.ReadySince) {
		return r.DeployedAt
	}
	return r.ReadySince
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
			if md := o.Status.Artifact.Metadata; md != nil {
				rs.RevisionMeta = strings.TrimSpace(md["org.opencontainers.image.revision"])
			}
		}
		// A gate-held OCIRepository is intentionally suspended right after
		// fetching its artifact while its consumers continue reconciling it.
		// Judge its health by the cached artifact and its consumers.
		if o.Spec.Suspend && ParseGateHold(o.Annotations) != nil && o.Status.Artifact != nil {
			rs.State = flux.StateReady
			if rs.ReadySince.IsZero() {
				rs.ReadySince = rs.DeployedAt
			}
		}
		s.consumerStatus(ctx, o, &rs)
	case *helmv2.HelmRelease:
		// The chart version, and the start of its artifact's digest when
		// helm-controller appends it (6.7.1+4d5bd3562f0b): split as the
		// promotions matrix splits it, so the versions compare.
		rev := cmp.Or(o.Status.LastAttemptedRevision, detail.Revision)
		if v, d, ok := strings.Cut(rev, "+"); ok && !strings.Contains(rev, "@") {
			rs.Version, rs.Digest = v, d
		} else {
			rs.Version, rs.Digest = SplitVersion(rev)
		}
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
				check("HelmRelease", hr.Namespace, hr.Name, hr, hk, appliedChart(hr.Status.LastAttemptedRevision, oci))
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

// appliedChart reports whether a HelmRelease taking its chart from oci
// (spec.chartRef) has applied oci's artifact. helm-controller reports the
// chart's own version with the start of the artifact's digest appended
// (6.8.0+d0ab3dd8da70); when it does, the digest decides, so a source that
// follows an environment tag ("staging", not the chart's version) is judged
// too. Otherwise the chart version must be the tag.
func appliedChart(hrRevision string, oci *sourcev1.OCIRepository) bool {
	ver, digest := SplitVersion(flux.OCIRevision(oci))
	if v, _ := SplitVersion(hrRevision); v != "" && digest != "" {
		if short := chartDigestSuffix(v); short != "" {
			_, hex, _ := strings.Cut(digest, ":")
			return strings.HasPrefix(hex, short)
		}
	}
	return sameVersion(hrRevision, ver)
}

// chartDigestSuffix returns the digest helm-controller appends to a chart
// version (see StripChartDigest), or "".
func chartDigestSuffix(version string) string {
	if base := StripChartDigest(version); base != version {
		return version[len(base)+1:]
	}
	return ""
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
