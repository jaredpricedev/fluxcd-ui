// Package promote implements multi-cluster OCI + SemVer promotion matrices,
// OCI registry manifest re-tagging, and GitOps Pull Request promotions
// (GitHub, GitLab, Gitea).
package promote

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/blang/semver/v4"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// Cell represents one workload's deployed version in a single cluster.
type Cell struct {
	Cluster string
	// Object is the object's name in this cluster when it differs from the
	// row's: a freeze-gate source paired by name suffix (x-2.0.0-dev2 in
	// the row of x-2.0.0-dev1).
	Object       string
	Tier         string
	Present      bool
	Version      string // SemVer / tag e.g. "6.15.0"
	Label        string // what to show for the version (see DisplayVersion)
	Digest       string // sha256:... when available
	Commit       string // org.opencontainers.image.revision when available
	Revision     string // full Flux revision
	RefSpec      string // configured ref e.g. "semver 6.x" or "tag staging"
	OCIURL       string // oci://ghcr.io/org/app
	State        flux.State
	Frozen       bool
	Behind       bool
	BumpType     string // "", "patch", "minor", "major", "digest"
	PromoteFrom  string // upstream cluster name that can promote into this cell
	PromoteVer   string // version available from PromoteFrom
	PromoteLabel string // its label (see DisplayVersion)
	PromoteDig   string // digest available from PromoteFrom

	// Release pipeline annotations (set by the release service).
	Pipeline       string // pipeline the object follows into this cluster
	ProtectionOnly bool   // GitLab initiates deployments for this pipeline
	AutoPromote    bool   // the stage is promoted into automatically
	StageNote      string // what the release controller waits for or did
	RolloutPhase   string // phase of the latest rollout here: verifying, succeeded, ...
	RolloutNote    string
	Blocked        string // a version blocked from automatic promotion
	Request        string // an open promotion request into this cell ("1.2.0 awaiting approval 0/1")

	// Freeze-gate state (for mode: freeze-gate OCIRepository stages).
	GateHeld                bool   // OCIRepository is managed by a freeze-gate hold
	GateState               string // "held" or "releasing"
	GatePendingDigest       string // newer digest waiting in registry (from OCI HEAD)
	GatePendingCommit       string // org.opencontainers.image.revision of pending digest, when available
	GateRegistryUnavailable bool   // no primary digest could be resolved
	GateUpToDate            bool   // the registry says the primary already runs what its tag holds: nothing to release
	GateProblem             string // observed hold does not protect the configured target
	GateWarning             string // e.g. controller owns spec.suspend in managedFields
}

// MatrixRow is one promotable OCIRepository or HelmRelease tracked across clusters.
type MatrixRow struct {
	Key       string // kindID/namespace/name
	KindID    string
	Kind      string
	Namespace string
	Name      string
	OCIURL    string
	LatestVer string
	Cells     []Cell
	HasDrift  bool // true when environments are running different versions
}

// ObjectName is the row's object name in cell c's cluster.
func (r MatrixRow) ObjectName(c Cell) string { return cmp.Or(c.Object, r.Name) }

// ObjectKey is the row's object key in cell c's cluster.
func (r MatrixRow) ObjectKey(c Cell) string {
	if c.Object == "" {
		return r.Key
	}
	return r.KindID + "/" + r.Namespace + "/" + c.Object
}

// Matrix is the multi-cluster App x Environment promotion view.
type Matrix struct {
	Clusters        []cluster.Info
	Rows            []MatrixRow
	PendingPromotes int
	OCIPromoteReady bool
	GitPRReady      bool
}

// Plan previews a single promotion from one cluster to another.
type Plan struct {
	KindID      string
	Kind        string
	Namespace   string
	Name        string
	FromCluster string
	ToCluster   string
	ToTier      string
	ToFrozen    bool
	OCIURL      string
	FromVersion string
	FromDigest  string
	ToVersion   string
	ToDigest    string
	// FromLabel and ToLabel are what to show for the versions: the version,
	// or what an environment tag holds (see DisplayVersion).
	FromLabel      string
	ToLabel        string
	TargetOCITag   string
	BumpType       string // patch, minor, major, digest
	GitRepo        string
	GitBranch      string
	GitPath        string
	ProposedYAML   string
	AvailableModes []string // "oci-retag", "git-pr", "cluster-patch", "freeze-gate"
	// Freeze-gate release fields (when targeting a mode: freeze-gate stage).
	SourceObjectName string        // matched OCIRepository name in FromCluster (may differ by suffix)
	PendingCommit    string        // OCI revision on the primary manifest pinned for this plan
	PendingDigest    string        // primary's waiting registry digest (from OCI HEAD), if known
	FetchTimeout     time.Duration // max time OCIRepository stays unsuspended waiting for fetch
}

// BuildMatrix scans all connected clusters in mgr and aligns OCIRepositories
// and HelmReleases side by side with SemVer comparison and promotion pointers.
func BuildMatrix(ctx context.Context, mgr *cluster.Manager, ociReady, gitReady bool) *Matrix {
	infos := mgr.Clusters()
	m := &Matrix{
		Clusters:        infos,
		OCIPromoteReady: ociReady,
		GitPRReady:      gitReady,
	}

	type rawItem struct {
		kindID, kind, ns, name string
		ociURL, refSpec        string
		version, digest, rev   string
		label                  string
		state                  flux.State
	}

	perCluster := make(map[string]map[string]rawItem, len(infos))
	allKeys := map[string]rawItem{}

	for _, info := range infos {
		cl, ok := mgr.Get(info.Name)
		if !ok || cl.Store == nil {
			continue
		}
		items := map[string]rawItem{}
		// 1. OCIRepositories (primary OCI + SemVer source).
		if k, ok := flux.KindByID("ocirepositories"); ok && cl.Store.State(k.ID).Synced {
			if rows, err := cl.Store.List(ctx, k); err == nil {
				for _, r := range rows {
					key := k.ID + "/" + r.Namespace + "/" + r.Name
					ver, dig := splitOCIVersionDigest(r.Revision)
					ociURL, refSpec := "", ""
					if len(r.Cells) > 0 {
						ociURL = r.Cells[0].Text
					}
					if len(r.Cells) > 1 {
						refSpec = r.Cells[1].Text
					}
					it := rawItem{
						kindID: k.ID, kind: k.GVK.Kind, ns: r.Namespace, name: r.Name,
						ociURL: ociURL, refSpec: refSpec, version: ver, digest: dig, rev: r.Revision, label: r.Label, state: r.Status.State,
					}
					items[key] = it
					if _, exists := allKeys[key]; !exists {
						allKeys[key] = it
					}
				}
			}
		}
		// 2. HelmReleases (chart SemVer tracking across clusters).
		if k, ok := flux.KindByID("helmreleases"); ok && cl.Store.State(k.ID).Synced {
			if rows, err := cl.Store.List(ctx, k); err == nil {
				for _, r := range rows {
					key := k.ID + "/" + r.Namespace + "/" + r.Name
					ver, dig := splitOCIVersionDigest(r.Revision)
					chart := ""
					if len(r.Cells) > 0 {
						chart = r.Cells[0].Text
					}
					it := rawItem{
						kindID: k.ID, kind: k.GVK.Kind, ns: r.Namespace, name: r.Name,
						ociURL: chart, version: ver, digest: dig, rev: r.Revision, state: r.Status.State,
					}
					items[key] = it
					if _, exists := allKeys[key]; !exists {
						allKeys[key] = it
					}
				}
			}
		}
		perCluster[info.Name] = items
	}

	for key, meta := range allKeys {
		row := MatrixRow{
			Key:       key,
			KindID:    meta.kindID,
			Kind:      meta.kind,
			Namespace: meta.ns,
			Name:      meta.name,
			OCIURL:    meta.ociURL,
			Cells:     make([]Cell, len(infos)),
		}
		var highestVer string
		seenVersions := map[string]bool{}
		for i, info := range infos {
			cell := Cell{
				Cluster: info.Name,
				Tier:    info.Tier,
				Frozen:  info.Freeze.Covers(meta.ns),
			}
			if it, ok := perCluster[info.Name][key]; ok {
				cell.Present = true
				cell.Version = it.version
				cell.Label = DisplayVersion(it.version, it.label)
				cell.Digest = it.digest
				cell.Revision = it.rev
				cell.RefSpec = it.refSpec
				cell.OCIURL = it.ociURL
				cell.State = it.state
				if it.version != "" {
					seenVersions[it.version] = true
					if highestVer == "" || compareSemVer(it.version, highestVer) > 0 {
						highestVer = it.version
					}
				}
			}
			row.Cells[i] = cell
		}
		row.LatestVer = highestVer
		row.HasDrift = len(seenVersions) > 1

		// Compute promotion arrows: compare each cluster with the preceding
		// healthy cluster in the promotion pipeline (e.g. dev -> staging -> prod).
		for i := 1; i < len(row.Cells); i++ {
			prev := row.Cells[i-1]
			cur := &row.Cells[i]
			if !prev.Present || !cur.Present || prev.State != flux.StateReady {
				continue
			}
			bump := ClassifyLabeled(cur.Version, prev.Version, cur.Digest, prev.Digest, cur.Label, prev.Label)
			if bump != "" {
				cur.Behind = true
				cur.BumpType = bump
				cur.PromoteFrom = prev.Cluster
				cur.PromoteVer = prev.Version
				cur.PromoteLabel = prev.Label
				cur.PromoteDig = prev.Digest
				m.PendingPromotes++
			}
		}

		m.Rows = append(m.Rows, row)
	}

	slices.SortFunc(m.Rows, func(a, b MatrixRow) int {
		if a.HasDrift != b.HasDrift {
			if a.HasDrift {
				return -1
			}
			return 1
		}
		return cmp.Or(cmp.Compare(a.KindID, b.KindID), cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})
	return m
}

// BuildPlan constructs a detailed pre-flight promotion preview between two clusters.
func BuildPlan(ctx context.Context, mgr *cluster.Manager, kindID, namespace, name, fromCluster, toCluster string, ociReady, gitReady bool) (*Plan, error) {
	k, ok := flux.KindByID(kindID)
	if !ok {
		return nil, fmt.Errorf("unknown kind %q", kindID)
	}
	fromCl, ok := mgr.Get(fromCluster)
	if !ok || fromCl.Store == nil {
		return nil, fmt.Errorf("source cluster %q not available", fromCluster)
	}
	fromDet, err := fromCl.Store.Get(ctx, k, namespace, name)
	if err != nil {
		return nil, fmt.Errorf("reading source %s %s/%s in %s: %w", k.GVK.Kind, namespace, name, fromCluster, err)
	}
	fromVer, fromDig := splitOCIVersionDigest(fromDet.Revision)
	ociURL := ""
	if len(fromDet.Cells) > 0 && strings.HasPrefix(fromDet.Cells[0].Text, "oci://") {
		ociURL = fromDet.Cells[0].Text
	}
	return PlanVersion(ctx, mgr, kindID, namespace, name, fromCluster, toCluster, fromVer, fromDig, ociURL, ociReady, gitReady)
}

// PlanVersion plans setting an object in toCluster to version (and digest),
// whatever cluster runs it: fromCluster only labels where it comes from. A
// rollback plans the version the target ran before.
func PlanVersion(ctx context.Context, mgr *cluster.Manager, kindID, namespace, name, fromCluster, toCluster, fromVer, fromDig, ociURL string, ociReady, gitReady bool) (*Plan, error) {
	k, ok := flux.KindByID(kindID)
	if !ok {
		return nil, fmt.Errorf("unknown kind %q", kindID)
	}
	toCl, ok := mgr.Get(toCluster)
	if !ok || toCl.Store == nil {
		return nil, fmt.Errorf("target cluster %q not available", toCluster)
	}
	toDet, err := toCl.Store.Get(ctx, k, namespace, name)
	if err != nil {
		return nil, fmt.Errorf("reading target %s %s/%s in %s: %w", k.GVK.Kind, namespace, name, toCluster, err)
	}
	toVer, toDig := splitOCIVersionDigest(toDet.Revision)
	fromLabel := fromVer
	if fromCl, ok := mgr.Get(fromCluster); ok && fromCl.Store != nil {
		// The source's label holds while it still runs the artifact.
		if fromDet, err := fromCl.Store.Get(ctx, k, namespace, name); err == nil {
			if v, d := splitOCIVersionDigest(fromDet.Revision); v == fromVer && d == fromDig {
				fromLabel = DisplayVersion(fromVer, fromDet.Label)
			}
		}
	}
	if ociURL == "" && len(toDet.Cells) > 0 && strings.HasPrefix(toDet.Cells[0].Text, "oci://") {
		ociURL = toDet.Cells[0].Text
	}

	plan := &Plan{
		KindID:       k.ID,
		Kind:         k.GVK.Kind,
		Namespace:    namespace,
		Name:         name,
		FromCluster:  fromCluster,
		ToCluster:    toCluster,
		ToTier:       toCl.Config.Tier,
		ToFrozen:     freezeOf(ctx, mgr, toCluster).Covers(namespace) && !freezeExempt(ctx, toCl.Store, k, namespace, name),
		OCIURL:       ociURL,
		FromVersion:  fromVer,
		FromDigest:   fromDig,
		ToVersion:    toVer,
		ToDigest:     toDig,
		FromLabel:    fromLabel,
		ToLabel:      DisplayVersion(toVer, toDet.Label),
		TargetOCITag: cmp.Or(toCl.Config.OCITag, toCl.Config.Tier),
		BumpType:     ClassifyLabeled(toVer, fromVer, toDig, fromDig, DisplayVersion(toVer, toDet.Label), fromLabel),
		GitRepo:      toCl.Config.GitRepo,
		GitBranch:    cmp.Or(toCl.Config.GitBranch, "main"),
		GitPath:      toCl.Config.GitPath,
	}

	chartSrc, viaChartRef := store.ObjectRef{}, false
	if k.ID == "helmreleases" && toCl.Store != nil {
		chartSrc, viaChartRef = toCl.Store.HelmReleaseChartRef(ctx, namespace, name)
	}

	if viaChartRef {
		plan.ProposedYAML = fmt.Sprintf(`# HelmRelease %s/%s takes its chart from spec.chartRef:
apiVersion: source.toolkit.fluxcd.io/v1
kind: OCIRepository
metadata:
  name: %s
  namespace: %s
spec:
  ref:
    tag: %q # promoted from %s (%s -> %s)
`, namespace, name, chartSrc.Name, chartSrc.Namespace, store.OCIChartTag(fromVer), fromCluster, cmp.Or(toVer, "none"), fromVer)
	} else if k.ID == "ocirepositories" && ociURL != "" {
		plan.ProposedYAML = fmt.Sprintf(`apiVersion: source.toolkit.fluxcd.io/v1
kind: OCIRepository
metadata:
  name: %s
  namespace: %s
spec:
  url: %s
  ref:
    tag: %q # promoted from %s (%s -> %s)
`, name, namespace, ociURL, fromVer, fromCluster, cmp.Or(toVer, "none"), fromVer)
		if fromDig != "" {
			plan.ProposedYAML += fmt.Sprintf("    digest: %q # pinned: the artifact tested in %s\n", fromDig, fromCluster)
		}
	} else {
		plan.ProposedYAML = fmt.Sprintf(`apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata:
  name: %s
  namespace: %s
spec:
  chart:
    spec:
      version: %q # promoted from %s (%s -> %s)
`, name, namespace, fromVer, fromCluster, cmp.Or(toVer, "none"), fromVer)
	}

	if ociReady && k.ID == "ocirepositories" && ociURL != "" {
		plan.AvailableModes = append(plan.AvailableModes, "oci-retag")
	}
	if gitReady && plan.GitRepo != "" {
		plan.AvailableModes = append(plan.AvailableModes, "git-pr")
	}
	plan.AvailableModes = append(plan.AvailableModes, "cluster-patch")
	return plan, nil
}

// Offers reports whether the plan can be carried out in mode.
func (p *Plan) Offers(mode string) bool { return slices.Contains(p.AvailableModes, mode) }

// freezeExempt reports whether an object is annotated to be exempt from
// freezes.
func freezeExempt(ctx context.Context, st *store.Store, k flux.Kind, namespace, name string) bool {
	ann, err := st.Annotations(ctx, k, namespace, name)
	return err == nil && cluster.FreezeExempt(ann)
}

// ClassifyLabeled is ClassifyBump for artifacts that may follow
// environment tags: those differ only by digest, and their labels, when
// they are versions (a chart's 6.7.1 and 6.8.0), tell what kind of change
// it is.
func ClassifyLabeled(curVer, candVer, curDig, candDig, curLabel, candLabel string) string {
	bump := ClassifyBump(curVer, candVer, curDig, candDig)
	if bump == "digest" && curLabel != curVer && candLabel != candVer && curLabel != "" && candLabel != "" {
		// A label may carry its commit ("1.3.0@sha1:451484e"): compare the versions.
		curV, _, _ := strings.Cut(curLabel, "@")
		candV, _, _ := strings.Cut(candLabel, "@")
		if b := ClassifyBump(curV, candV, "", ""); b != "" && b != "digest" {
			return b
		}
	}
	return bump
}

// ClassifyBump compares current vs candidate SemVer / digest and returns
// "major", "minor", "patch", "digest", or "" if already up to date.
func ClassifyBump(curVer, candVer, curDig, candDig string) string {
	if candVer == "" {
		return ""
	}
	if curVer == "" {
		return "minor"
	}
	svCur, err1 := parseLooseSemVer(curVer)
	svCand, err2 := parseLooseSemVer(candVer)
	if err1 == nil && err2 == nil {
		if svCand.LTE(svCur) {
			// Same version, different artifact: the tag was pushed again
			// (new digest) or only the build metadata changed, as in the
			// "<tag>+<digest>" chart versions helm-controller reports.
			if svCand.EQ(svCur) && (candVer != curVer || candDig != "" && curDig != "" && candDig != curDig) {
				return "digest"
			}
			return ""
		}
		switch {
		case svCand.Major > svCur.Major:
			return "major"
		case svCand.Minor > svCur.Minor:
			return "minor"
		default:
			return "patch"
		}
	}
	// Tags that are not versions, such as the environment tags of the
	// oci-retag mode ("dev1", "staging"): the digest says whether two
	// clusters run the same artifact.
	if candDig != "" && curDig != "" {
		if candDig != curDig {
			return "digest"
		}
		return ""
	}
	if curVer != candVer {
		return "digest"
	}
	return ""
}

// DisplayVersion is what to show for an artifact's version: the version
// itself, unless it is a tag naming an environment (such as "staging",
// which each promotion moves) rather than a version, and the artifact
// carries a readable label (flux.OCILabel), such as "1.4.0" or
// "main@sha1:3ea6de0". The version and digest stay the artifact's identity.
func DisplayVersion(version, label string) string {
	if label == "" || version == "" {
		return version
	}
	if _, err := parseLooseSemVer(version); err == nil {
		return version
	}
	return label
}

// CompareVersions orders two versions by SemVer when both parse, and as
// strings otherwise.
func CompareVersions(a, b string) int { return compareSemVer(a, b) }

func compareSemVer(a, b string) int {
	sa, err1 := parseLooseSemVer(a)
	sb, err2 := parseLooseSemVer(b)
	if err1 == nil && err2 == nil {
		return sa.Compare(sb)
	}
	return strings.Compare(a, b)
}

func parseLooseSemVer(s string) (semver.Version, error) {
	s = strings.TrimPrefix(strings.TrimSpace(s), "v")
	return semver.ParseTolerant(s)
}

func splitOCIVersionDigest(rev string) (ver, digest string) {
	rev = strings.TrimSpace(rev)
	if rev == "" {
		return "", ""
	}
	if head, tail, ok := strings.Cut(rev, "@"); ok {
		return head, tail
	}
	if head, tail, ok := strings.Cut(rev, "+"); ok {
		return head, tail
	}
	return rev, ""
}

// Keep typed imports referenced for future spec introspection helpers.
var (
	_ *sourcev1.OCIRepository
	_ *helmv2.HelmRelease
	_ client.Object
)

type freezeMemoKey string

// freezeOf is the freeze state of a cluster, read once per pass cache (see
// store.WithPassCache): BuildMatrix asks for every object.
func freezeOf(ctx context.Context, mgr *cluster.Manager, clusterName string) cluster.FreezeState {
	fs, _ := store.Memo(ctx, freezeMemoKey(clusterName), func() (cluster.FreezeState, error) {
		return mgr.FreezeOf(clusterName), nil
	})
	return fs
}
