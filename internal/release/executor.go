package release

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// Executor makes promotions: re-tagging the OCI artifact, opening a GitOps
// pull request, or patching the target cluster.
type Executor struct {
	Clusters *cluster.Manager
	OCI      *promote.OCIPromoter
	Git      *promote.GitPRPromoter
	Now      func() time.Time
}

// OCIReady and GitReady report which modes are configured.
func (e *Executor) OCIReady() bool { return e != nil && e.OCI != nil && e.OCI.Ready() }
func (e *Executor) GitReady() bool { return e != nil && e.Git != nil && e.Git.Ready() }

// Plan previews promoting an object from one cluster to another.
func (e *Executor) Plan(ctx context.Context, kindID, ns, name, from, to string) (*promote.Plan, error) {
	return promote.BuildPlan(ctx, e.Clusters, kindID, ns, name, from, to, e.OCIReady(), e.GitReady())
}

// PlanVersion plans setting an object in cluster to.
func (e *Executor) PlanVersion(ctx context.Context, kindID, ns, name, from, to, version, digest string) (*promote.Plan, error) {
	return promote.PlanVersion(ctx, e.Clusters, kindID, ns, name, from, to, version, digest, "", e.OCIReady(), e.GitReady())
}

// Execute makes the promotion plan describes in mode on behalf of user and
// returns what it did. With overrideFreeze, a directly patched HelmRelease
// in a frozen cluster is also resumed, so that it rolls the version out.
func (e *Executor) Execute(ctx context.Context, plan *promote.Plan, mode, user string, overrideFreeze bool) (string, error) {
	if plan.FromVersion == "" {
		return "", errors.New("no version to promote")
	}
	ref := store.ObjectRef{Kind: plan.Kind, Namespace: plan.Namespace, Name: plan.Name}
	toCl, ok := e.Clusters.Get(plan.ToCluster)
	if !ok || toCl.Store == nil {
		return "", fmt.Errorf("target cluster %q unavailable", plan.ToCluster)
	}

	var detail string
	switch mode {
	case ModeOCIRetag:
		if !e.OCIReady() {
			return "", errors.New("OCI registry credentials not configured")
		}
		if plan.OCIURL == "" {
			return "", fmt.Errorf("%s has no OCI URL to re-tag", ref)
		}
		dig, err := e.OCI.Retag(ctx, plan.OCIURL, cmp.Or(plan.FromDigest, plan.FromVersion), plan.TargetOCITag)
		if err != nil {
			return "", err
		}
		_ = toCl.Store.RequestReconcile(ctx, []store.ObjectRef{ref})
		what := plan.OCIURL + "@" + flux.ShortRevision(dig)
		if label := cmp.Or(plan.FromLabel, plan.FromVersion); label != "" {
			what += " (" + label + ")"
		}
		detail = fmt.Sprintf("Re-tagged %s as :%s and reconciled %s", what, plan.TargetOCITag, plan.ToCluster)
	case ModeGitPR:
		if !e.GitReady() {
			return "", errors.New("Git PR promotion not configured (--git-provider / --git-token)")
		}
		if plan.GitRepo == "" {
			return "", fmt.Errorf("cluster %s has no gitRepo for promotion PRs", plan.ToCluster)
		}
		pr, err := e.Git.OpenPromotionPR(ctx, plan, user)
		if err != nil {
			return "", err
		}
		detail = fmt.Sprintf("Opened promotion PR #%d (%s): %s", pr.Number, pr.Branch, pr.URL)
	case ModeClusterPatch, "":
		if err := e.CheckDirectPatch(ctx, plan); err != nil {
			return "", err
		}
		switch plan.KindID {
		case "ocirepositories":
			// Pinning the digest promotes exactly the artifact that was
			// tested: a tag pushed again later reaches this cluster only
			// through a promotion of its new digest.
			if err := toCl.Store.PatchOCIRef(ctx, plan.Namespace, plan.Name, plan.FromVersion, "", plan.FromDigest); err != nil {
				return "", err
			}
			detail = fmt.Sprintf("Patched %s in %s to %s (from %s)", ref, plan.ToCluster, artifactLabel(plan.FromVersion, plan.FromDigest), plan.FromCluster)
		case "helmreleases":
			digest := e.chartDigest(ctx, plan)
			patched, err := toCl.Store.PromoteHelmReleaseChart(ctx, plan.Namespace, plan.Name, plan.FromVersion, digest)
			if err != nil {
				return "", err
			}
			if patched.Kind == sourcev1.OCIRepositoryKind {
				detail = fmt.Sprintf("Patched chart source %s of %s in %s to %s (from %s)", patched, ref, plan.ToCluster, artifactLabel(store.OCIChartTag(plan.FromVersion), digest), plan.FromCluster)
			} else {
				detail = fmt.Sprintf("Patched %s in %s to chart version %s (from %s)", ref, plan.ToCluster, plan.FromVersion, plan.FromCluster)
			}
		default:
			return "", fmt.Errorf("direct patch unsupported for %s", plan.Kind)
		}
	case ModeFreezeGate:
		if plan.KindID != "ocirepositories" {
			return "", fmt.Errorf("freeze-gate mode only supports OCIRepository (got %s)", plan.Kind)
		}
		toInfo, err := toCl.Store.OCIRepo(ctx, plan.Namespace, plan.Name)
		if err != nil {
			return "", fmt.Errorf("reading target %s in %s: %w", ref, plan.ToCluster, err)
		}
		nowFn := e.Now
		if nowFn == nil {
			nowFn = time.Now
		}
		now := nowFn().UTC()
		fetchTimeout := cmp.Or(plan.FetchTimeout, 2*time.Minute)
		var pipeline string
		if toInfo.GateHold != nil {
			pipeline = toInfo.GateHold.Pipeline
		}
		hold := &store.GateHoldState{
			State:          store.GateStateReleasing,
			Pipeline:       pipeline,
			SourceCluster:  plan.FromCluster,
			SourceObject:   plan.Namespace + "/" + cmp.Or(plan.SourceObjectName, plan.Name),
			PreviousDigest: toInfo.Digest,
			TargetDigest:   plan.PendingDigest,
			BackupDigest:   plan.FromDigest,
			StartedAt:      now,
			Deadline:       now.Add(fetchTimeout),
			By:             user,
		}
		unpinned := ""
		if plan.PendingDigest != "" {
			// The release pins the build the registry held when it was
			// judged (the one the backup proved), in the patch that resumes
			// the source: a tag overwritten during the fetch window cannot
			// slip another build through. Re-holding removes the pin. It
			// takes the place of a rollback's pin.
			hold.ReleasePin = true
			if toInfo.PinnedDigest != "" {
				unpinned = "; replaced the rollback pin to " + flux.ShortRevision(toInfo.PinnedDigest)
			}
			if err := toCl.Store.SetGateHoldPinned(ctx, plan.Namespace, plan.Name, hold, false, plan.PendingDigest); err != nil {
				return "", fmt.Errorf("releasing freeze-gate on %s in %s: %w", ref, plan.ToCluster, err)
			}
		} else {
			// No build is known by digest, so the release follows the tag:
			// a rollback's pin goes first (while the source is still
			// suspended).
			if toInfo.PinnedDigest != "" {
				if err := toCl.Store.PinOCIDigest(ctx, plan.Namespace, plan.Name, ""); err != nil {
					return "", fmt.Errorf("removing the rollback pin of %s in %s: %w", ref, plan.ToCluster, err)
				}
				unpinned = "; removed the rollback pin to " + flux.ShortRevision(toInfo.PinnedDigest)
			}
			if err := toCl.Store.SetGateHold(ctx, plan.Namespace, plan.Name, hold, false); err != nil {
				return "", fmt.Errorf("releasing freeze-gate on %s in %s: %w", ref, plan.ToCluster, err)
			}
		}
		_ = toCl.Store.RequestReconcile(ctx, []store.ObjectRef{ref})
		switch {
		case plan.PendingDigest != "":
			detail = fmt.Sprintf("Released freeze-gate on %s in %s (fetching %s, pinned by digest; will re-hold automatically)", ref, plan.ToCluster, flux.ShortRevision(plan.PendingDigest))
		case plan.FromDigest != "":
			detail = fmt.Sprintf("Released freeze-gate on %s in %s (fetching build proven in %s; will re-hold automatically)", ref, plan.ToCluster, plan.FromCluster)
		default:
			detail = fmt.Sprintf("Released freeze-gate on %s in %s (manual break-glass release — upstream %s unavailable; will re-hold automatically)", ref, plan.ToCluster, plan.FromCluster)
		}
		detail += unpinned
	default:
		return "", fmt.Errorf("unknown promotion mode %q", mode)
	}

	if plan.ToFrozen && overrideFreeze {
		// A suspended release would not roll the promotion out, so the
		// override takes this release, and only it, out of the freeze.
		if mode == ModeClusterPatch && plan.KindID == "helmreleases" {
			if k, ok := flux.KindByID("helmreleases"); ok {
				if err := toCl.Store.SetSuspended(ctx, k, plan.Namespace, plan.Name, false); err == nil {
					detail += "; resumed it, leaving the rest of the cluster frozen"
				}
			}
		} else {
			detail += "; objects suspended by the freeze roll it out when resumed"
		}
		detail = "FREEZE OVERRIDE: " + detail
	}
	return detail, nil
}

// artifactLabel names an artifact as "tag@sha256:0123456789ab", or just the
// tag when its digest is unknown.
func artifactLabel(tag, digest string) string {
	if digest == "" {
		return tag
	}
	short := digest
	if i := strings.Index(short, ":"); i >= 0 && len(short) > i+13 {
		short = short[:i+13]
	}
	if tag == "" {
		return short
	}
	return tag + "@" + short
}

// chartDigest is the digest of the chart a HelmRelease runs in the source
// cluster, to pin in the target's chart source. A HelmRelease reports only
// a short hash of it ("<version>+<12 hex>"), so the digest is read from the
// source's OCIRepository and used only when it still matches the plan. A
// rollback (source and target the same cluster) cannot read the earlier
// digest there and follows the tag.
func (e *Executor) chartDigest(ctx context.Context, plan *promote.Plan) string {
	if plan.FromCluster == plan.ToCluster {
		return ""
	}
	fromCl, ok := e.Clusters.Get(plan.FromCluster)
	if !ok || fromCl.Store == nil {
		return ""
	}
	d := fromCl.Store.ChartSourceDigest(ctx, plan.Namespace, plan.Name)
	_, hex, _ := strings.Cut(d, ":")
	if hex == "" {
		return ""
	}
	if short := plan.FromDigest; short != "" && !strings.HasPrefix(hex, strings.TrimPrefix(short, "sha256:")) && short != d {
		return ""
	}
	return d
}

// DirectPatchError reports that a direct patch would not stick: a Flux
// Kustomization applies the object it would patch.
type DirectPatchError struct {
	Cluster string
	Target  store.ObjectRef // the object a direct patch changes
	Owner   string          // "namespace/name" of the Kustomization applying it
}

func (e *DirectPatchError) Error() string {
	ownerDesc := "Kustomization " + e.Owner
	reconcileAnn := "kustomize.toolkit.fluxcd.io/reconcile: disabled"
	if rest, ok := strings.CutPrefix(e.Owner, "flux-operator:"); ok {
		ownerDesc = "Flux Operator resource " + rest
		reconcileAnn = "fluxcd.controlplane.io/reconcile: disabled"
	}
	return fmt.Sprintf("%s in %s is applied by %s, which would undo a direct patch at its next reconciliation "+
		"(and keep a pinned digest after its source moves on): promote it with the oci-retag or git-pr mode (or freeze-gate), "+
		"or annotate it %s to change it in the cluster",
		e.Target, e.Cluster, ownerDesc, reconcileAnn)
}

// CheckDirectPatch returns a *DirectPatchError when a direct patch of the
// plan's target would be undone by the Kustomization applying it.
func (e *Executor) CheckDirectPatch(ctx context.Context, plan *promote.Plan) error {
	toCl, ok := e.Clusters.Get(plan.ToCluster)
	if !ok || toCl.Store == nil {
		return nil
	}
	if target, owner, blocked := toCl.Store.DirectPatchOwner(ctx, plan.KindID, plan.Namespace, plan.Name); blocked {
		return &DirectPatchError{Cluster: plan.ToCluster, Target: target, Owner: owner}
	}
	return nil
}
