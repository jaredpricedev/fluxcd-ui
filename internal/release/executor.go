package release

import (
	"cmp"
	"context"
	"errors"
	"fmt"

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
		detail = fmt.Sprintf("Re-tagged %s:%s -> :%s (%s) and reconciled %s", plan.OCIURL, plan.FromVersion, plan.TargetOCITag, flux.ShortRevision(dig), plan.ToCluster)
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
		switch plan.KindID {
		case "ocirepositories":
			if err := toCl.Store.PatchOCIRef(ctx, plan.Namespace, plan.Name, plan.FromVersion, "", ""); err != nil {
				return "", err
			}
			detail = fmt.Sprintf("Patched %s in %s to tag %s (from %s)", ref, plan.ToCluster, plan.FromVersion, plan.FromCluster)
		case "helmreleases":
			patched, err := toCl.Store.PromoteHelmReleaseChart(ctx, plan.Namespace, plan.Name, plan.FromVersion)
			if err != nil {
				return "", err
			}
			if patched.Kind == sourcev1.OCIRepositoryKind {
				detail = fmt.Sprintf("Patched chart source %s of %s in %s to tag %s (from %s)", patched, ref, plan.ToCluster, store.OCIChartTag(plan.FromVersion), plan.FromCluster)
			} else {
				detail = fmt.Sprintf("Patched %s in %s to chart version %s (from %s)", ref, plan.ToCluster, plan.FromVersion, plan.FromCluster)
			}
		default:
			return "", fmt.Errorf("direct patch unsupported for %s", plan.Kind)
		}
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
