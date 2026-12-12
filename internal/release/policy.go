// Package release adds release management on top of promotions: pipelines
// that chain clusters into stages (for example dev1 -> dev2 -> staging ->
// prod), gates per stage (soak time, approvals), promotion requests,
// automatic promotion with health verification and rollback, scheduled
// freeze windows, and the deployment history behind DORA metrics.
package release

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"path"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"
)

// Object annotations that steer pipelines per object.
const (
	// AnnotationPipeline names the pipeline an object follows, overriding
	// the pipelines' match rules; "none" keeps it out of every pipeline.
	AnnotationPipeline = "fluxcd-ui.jaredpricedev.io/pipeline"
	// AnnotationAutoPromote set to "false" (on the object in the stage it
	// would be promoted from or to) stops automatic promotion of the object.
	AnnotationAutoPromote = "fluxcd-ui.jaredpricedev.io/auto-promote"
)

// Promotion modes.
const (
	ModeClusterPatch = "cluster-patch"
	ModeGitPR        = "git-pr"
	ModeOCIRetag     = "oci-retag"
	// ModeFreezeGate holds the target cluster's OCIRepository suspended until
	// the upstream (backup) cluster proves a change, then releases it just long
	// enough to fetch one build and re-holds it. Built for per-cluster OCI
	// builds on overwritten tags (e.g. "1.0.0") without changing the builder.
	ModeFreezeGate = "freeze-gate"
)

// Policy is the release configuration, loaded from --policy-config (and the
// pipelines and freezeWindows keys of --clusters-config).
type Policy struct {
	Pipelines     []Pipeline     `json:"pipelines,omitempty"`
	FreezeWindows []FreezeWindow `json:"freezeWindows,omitempty"`
}

// Pipeline chains clusters into the stages a version moves through. Stages
// whose cluster does not run an object are skipped for that object, so one
// pipeline serves apps deployed to only some of its clusters.
type Pipeline struct {
	// ProvingCluster makes all remaining stages independent gates on the first.
	ProvingCluster string  `json:"provingCluster,omitempty"`
	Name           string  `json:"name"`
	Match          Match   `json:"match,omitzero"`
	Stages         []Stage `json:"stages"`
}

// Match selects the objects a pipeline applies to; empty lists match all.
type Match struct {
	Kinds      []string `json:"kinds,omitempty"`      // HelmRelease, OCIRepository (or helmreleases, ...)
	Namespaces []string `json:"namespaces,omitempty"` // glob patterns
	Names      []string `json:"names,omitempty"`      // glob patterns
}

// Stage is one cluster of a pipeline and the rules for promoting into it.
type Stage struct {
	Cluster string `json:"cluster"`
	// AutoPromote promotes a version here as soon as it passed the previous
	// stage: healthy there for Soak.
	AutoPromote bool `json:"autoPromote,omitempty"`
	// Soak is how long a version must have been healthy in the previous
	// stage before it may be promoted here.
	Soak metav1.Duration `json:"soak,omitzero"`
	// Mode is how promotions into this stage are made: cluster-patch
	// (default), git-pr, oci-retag or freeze-gate.
	Mode       string     `json:"mode,omitempty"`
	Approval   Approval   `json:"approval,omitzero"`
	Verify     Verify     `json:"verify,omitzero"`
	FreezeGate FreezeGate `json:"freezeGate,omitzero"`
}

// FreezeGate configures a stage with mode: freeze-gate.
type FreezeGate struct {
	// SourceSuffix and TargetSuffix map a target OCIRepository name to its
	// paired backup OCIRepository name when object names include the cluster
	// (e.g. targetSuffix: "-primary", sourceSuffix: "-backup"). Empty matches
	// by exact name.
	SourceSuffix string `json:"sourceSuffix,omitempty"`
	TargetSuffix string `json:"targetSuffix,omitempty"`
	// BuildSkew is the maximum expected CI timing skew between backup and
	// primary builds when org.opencontainers.image.revision is not present on
	// the artifacts (default 15m). Primary builds newer than backup's arrival
	// plus BuildSkew are held back until backup picks them up and soaks them.
	BuildSkew metav1.Duration `json:"buildSkew,omitzero"`
	// FetchTimeout bounds how long primary's OCIRepository stays unsuspended
	// while waiting for source-controller to pull a build before re-holding
	// (default 2m).
	FetchTimeout metav1.Duration `json:"fetchTimeout,omitzero"`
}

// SourceName returns the paired backup object name for targetName.
func (s Stage) SourceName(targetName string) string {
	if s.FreezeGate.TargetSuffix != "" && strings.HasSuffix(targetName, s.FreezeGate.TargetSuffix) {
		return strings.TrimSuffix(targetName, s.FreezeGate.TargetSuffix) + s.FreezeGate.SourceSuffix
	}
	return targetName
}

// Approval requires promotions into a stage to be approved first.
type Approval struct {
	Required     bool `json:"required,omitempty"`
	MinApprovals int  `json:"minApprovals,omitempty"` // default 1
	// Groups, when set, are the only groups whose members may approve.
	Groups []string `json:"groups,omitempty"`
	// AllowSelfApproval lets the requester approve their own request.
	AllowSelfApproval bool `json:"allowSelfApproval,omitempty"`
	// ExpiresAfter expires requests nobody decided on (default 72h).
	ExpiresAfter metav1.Duration `json:"expiresAfter,omitzero"`
}

// Verify checks a promotion into a stage after it is made, and rolls it
// back when it fails.
type Verify struct {
	Disabled bool `json:"disabled,omitempty"`
	// Timeout is how long the new version has to become healthy (default 10m).
	Timeout metav1.Duration `json:"timeout,omitzero"`
	// HealthyFor is how long it must stay healthy to pass (default 1m).
	HealthyFor metav1.Duration `json:"healthyFor,omitzero"`
	// FailureGrace is how long it may fail before it is judged failed
	// (default 2m): pods restarting once during a rollout are tolerated.
	FailureGrace metav1.Duration `json:"failureGrace,omitzero"`
	// Rollback restores the previous version when verification fails
	// (default true).
	Rollback *bool `json:"rollback,omitempty"`
}

// RollbackEnabled reports whether a failed verification is rolled back.
func (v Verify) RollbackEnabled() bool { return v.Rollback == nil || *v.Rollback }

// LoadPolicy reads and merges the policy keys of YAML files; missing paths
// (empty strings) are skipped.
func LoadPolicy(paths ...string) (*Policy, error) {
	p := &Policy{}
	for _, f := range paths {
		if f == "" {
			continue
		}
		raw, err := os.ReadFile(f)
		if err != nil {
			return nil, fmt.Errorf("reading policy %s: %w", f, err)
		}
		var part Policy
		if err := yaml.Unmarshal(raw, &part); err != nil {
			return nil, fmt.Errorf("parsing policy %s: %w", f, err)
		}
		p.Pipelines = append(p.Pipelines, part.Pipelines...)
		p.FreezeWindows = append(p.FreezeWindows, part.FreezeWindows...)
	}
	return p, p.Normalize()
}

// Normalize applies defaults and validates the policy.
func (p *Policy) Normalize() error {
	var errs []error
	names := map[string]bool{}
	for i := range p.Pipelines {
		pl := &p.Pipelines[i]
		pl.Name = strings.TrimSpace(pl.Name)
		if pl.Name == "" {
			pl.Name = fmt.Sprintf("pipeline-%d", i+1)
		}
		if names[pl.Name] {
			errs = append(errs, fmt.Errorf("pipeline %q is defined twice", pl.Name))
		}
		names[pl.Name] = true
		if len(pl.Stages) < 2 {
			errs = append(errs, fmt.Errorf("pipeline %q needs at least two stages", pl.Name))
		}
		if pl.ProvingCluster != "" {
			if len(pl.Match.Kinds) == 0 {
				pl.Match.Kinds = []string{"OCIRepository"}
			}
			for _, kind := range pl.Match.Kinds {
				if !strings.EqualFold(kind, "OCIRepository") && !strings.EqualFold(kind, "ocirepositories") {
					errs = append(errs, fmt.Errorf("pipeline %q: provingCluster supports only OCIRepository", pl.Name))
				}
			}
		}
		seen := map[string]bool{}
		for j := range pl.Stages {
			st := &pl.Stages[j]
			if st.Cluster == "" {
				errs = append(errs, fmt.Errorf("pipeline %q stage %d has no cluster", pl.Name, j+1))
			}
			if seen[st.Cluster] {
				errs = append(errs, fmt.Errorf("pipeline %q lists cluster %q twice", pl.Name, st.Cluster))
			}
			seen[st.Cluster] = true
			st.Mode = cmp.Or(st.Mode, ModeClusterPatch)
			if !slices.Contains([]string{ModeClusterPatch, ModeGitPR, ModeOCIRetag, ModeFreezeGate}, st.Mode) {
				errs = append(errs, fmt.Errorf("pipeline %q stage %s: unknown mode %q", pl.Name, st.Cluster, st.Mode))
			}
			if pl.ProvingCluster != "" {
				switch {
				case j == 0 && (st.Cluster != pl.ProvingCluster || st.AutoPromote || st.Approval.Required || st.Mode != ModeClusterPatch || st.Soak.Duration != 0):
					errs = append(errs, fmt.Errorf("pipeline %q: provingCluster %q must be the first stage with no promotion, soak or approval settings", pl.Name, pl.ProvingCluster))
				case j > 0 && (st.Mode != ModeFreezeGate || !st.AutoPromote || st.Soak.Duration < 0):
					errs = append(errs, fmt.Errorf("pipeline %q: protected stage %q needs mode freeze-gate, autoPromote true and a nonnegative soak", pl.Name, st.Cluster))
				}
			}
			if st.Mode == ModeFreezeGate {
				if st.FreezeGate.BuildSkew.Duration <= 0 {
					st.FreezeGate.BuildSkew.Duration = 15 * time.Minute
				}
				if st.FreezeGate.FetchTimeout.Duration <= 0 {
					st.FreezeGate.FetchTimeout.Duration = 2 * time.Minute
				}
				// An overwritten tag has no previous tag to roll back to:
				// a rollback pins the build before by digest, which the
				// registry must still serve once it lost its tag. Not every
				// registry keeps untagged manifests, so it is opt-in
				// (verify.rollback: true); re-holding and alerting is the
				// default.
				if st.Verify.Rollback == nil {
					st.Verify.Rollback = new(false)
				}
			}
			if st.Approval.Required && st.Approval.MinApprovals <= 0 {
				st.Approval.MinApprovals = 1
			}
			if st.Approval.ExpiresAfter.Duration <= 0 {
				st.Approval.ExpiresAfter.Duration = 72 * time.Hour
			}
			if st.Verify.Timeout.Duration <= 0 {
				st.Verify.Timeout.Duration = 10 * time.Minute
			}
			if st.Verify.HealthyFor.Duration <= 0 {
				st.Verify.HealthyFor.Duration = time.Minute
			}
			if st.Verify.FailureGrace.Duration <= 0 {
				st.Verify.FailureGrace.Duration = 2 * time.Minute
			}
		}
	}
	for i := range p.FreezeWindows {
		if err := p.FreezeWindows[i].normalize(i); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Warnings lists settings that are valid but weaken a gate. Call it after
// Normalize.
func (p *Policy) Warnings() []string {
	var out []string
	for _, pl := range p.Pipelines {
		for _, st := range pl.Stages {
			if pl.ProvingCluster != "" || st.Mode != ModeFreezeGate || st.Soak.Duration <= 0 {
				continue
			}
			if skew := st.FreezeGate.BuildSkew.Duration; skew >= st.Soak.Duration {
				out = append(out, fmt.Sprintf("pipeline %q stage %s: freezeGate.buildSkew (%s) should be well below soak (%s): two builds pushed within buildSkew of each other cannot be told apart",
					pl.Name, st.Cluster, skew, st.Soak.Duration))
			}
		}
	}
	return out
}

// StageRef points at one stage of a pipeline.
type StageRef struct {
	Pipeline *Pipeline
	Index    int
}

// Stage returns the stage pointed at.
func (r StageRef) Stage() Stage { return r.Pipeline.Stages[r.Index] }

// Valid reports whether r points at a stage.
func (r StageRef) Valid() bool { return r.Pipeline != nil }

// ProtectionOnly includes the proving stage. GitLab initiates the deployment.
func (r StageRef) ProtectionOnly() bool { return r.Valid() && r.Pipeline.ProvingCluster != "" }

// Matches reports whether the pipeline applies to an object.
func (pl *Pipeline) Matches(kindID, kind, namespace, name string) bool {
	m := pl.Match
	if len(m.Kinds) > 0 && !slices.ContainsFunc(m.Kinds, func(k string) bool {
		return strings.EqualFold(k, kindID) || strings.EqualFold(k, kind)
	}) {
		return false
	}
	return globAny(m.Namespaces, namespace) && globAny(m.Names, name)
}

func globAny(patterns []string, s string) bool {
	if len(patterns) == 0 {
		return true
	}
	for _, p := range patterns {
		if ok, _ := path.Match(p, s); ok {
			return true
		}
	}
	return false
}

// StageIndex returns the index of cluster in the pipeline, or -1.
func (pl *Pipeline) StageIndex(cluster string) int {
	return slices.IndexFunc(pl.Stages, func(s Stage) bool { return s.Cluster == cluster })
}

// PipelineFor returns the pipeline an object follows: the one its
// AnnotationPipeline names, else the first whose match rules select it.
func (p *Policy) PipelineFor(kindID, kind, namespace, name string, annotations map[string]string) *Pipeline {
	if p == nil {
		return nil
	}
	if want := strings.TrimSpace(annotations[AnnotationPipeline]); want != "" {
		if want == "none" {
			return nil
		}
		for i := range p.Pipelines {
			if p.Pipelines[i].Name == want {
				return &p.Pipelines[i]
			}
		}
		return nil
	}
	for i := range p.Pipelines {
		if p.Pipelines[i].Matches(kindID, kind, namespace, name) {
			return &p.Pipelines[i]
		}
	}
	return nil
}

// Lookup returns the stage an object promoted into cluster is in.
func (p *Policy) Lookup(kindID, kind, namespace, name, cluster string, annotations map[string]string) (StageRef, bool) {
	pl := p.PipelineFor(kindID, kind, namespace, name, annotations)
	if pl == nil {
		return StageRef{}, false
	}
	i := pl.StageIndex(cluster)
	if i < 0 {
		return StageRef{}, false
	}
	return StageRef{Pipeline: pl, Index: i}, true
}
