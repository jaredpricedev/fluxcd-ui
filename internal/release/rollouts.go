package release

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/state"
)

// Rollout phases.
const (
	PhaseVerifying  = "verifying"   // made; waiting for it to be applied and healthy
	PhaseSucceeded  = "succeeded"   // healthy for the stage's healthyFor
	PhaseFailed     = "failed"      // failed verification and was not rolled back
	PhaseRolledBack = "rolled-back" // failed verification; the previous version was restored
	PhaseSuperseded = "superseded"  // another version replaced it before verification ended
)

// Rollout is the verification of one deployment: the version promoted into
// a cluster must be applied and stay healthy, or it is rolled back.
type Rollout struct {
	RequestID string    `json:"requestID,omitempty"`
	Commit    string    `json:"commit,omitempty"`
	ID        string    `json:"id"` // the deployment's ID
	Started   time.Time `json:"started"`
	KindID    string    `json:"kindID"`
	Kind      string    `json:"kind"`
	Namespace string    `json:"namespace"`
	Name      string    `json:"name"`
	Cluster   string    `json:"cluster"`
	Tier      string    `json:"tier,omitempty"`
	Pipeline  string    `json:"pipeline,omitempty"`

	Version         string `json:"version"`
	Digest          string `json:"digest,omitempty"`
	PreviousVersion string `json:"previousVersion,omitempty"`
	PreviousDigest  string `json:"previousDigest,omitempty"`
	// Label and PreviousLabel are what people read for the versions when
	// they differ from them (see promote.DisplayVersion).
	Label         string `json:"label,omitempty"`
	PreviousLabel string `json:"previousLabel,omitempty"`
	Mode          string `json:"mode"`
	Trigger       string `json:"trigger"`
	By            string `json:"by"`

	// Verification rules, copied from the stage when the rollout started.
	Timeout      time.Duration `json:"timeout"`
	HealthyFor   time.Duration `json:"healthyFor"`
	FailureGrace time.Duration `json:"failureGrace"`
	Rollback     bool          `json:"rollback"`
	// RollbackOf is the deployment a rollback rollout restores from.
	RollbackOf string `json:"rollbackOf,omitempty"`

	// Last observed evidence. Arrival alone only establishes a source fetch
	// (or a Helm attempt), not a successful downstream apply.
	Applied        int       `json:"applied,omitempty"`
	Consumers      int       `json:"consumers,omitempty"`
	HealthySince   time.Time `json:"healthySince,omitzero"`
	InventoryError string    `json:"inventoryError,omitempty"`
	Phase          string    `json:"phase"`
	Message        string    `json:"message,omitempty"`
	ArrivedAt      time.Time `json:"arrivedAt,omitzero"`    // when Flux first observed the target revision
	FailingSince   time.Time `json:"failingSince,omitzero"` // start of the current failure
	Finished       time.Time `json:"finished,omitzero"`
}

// Object is the "kindID/namespace/name" key of the rolled-out object.
func (r Rollout) Object() string { return r.KindID + "/" + r.Namespace + "/" + r.Name }

// Target names the object and cluster, for audit entries.
func (r Rollout) Target() string {
	return r.Kind + " " + r.Namespace + "/" + r.Name + " in " + r.Cluster
}

// Active reports whether the rollout is still being verified.
func (r Rollout) Active() bool { return r.Phase == PhaseVerifying }

// Deadline is when an unhealthy rollout fails. A Git pull request must be
// merged first, so its clock starts when the version arrives.
func (r Rollout) Deadline() time.Time {
	if r.Mode == ModeGitPR {
		if r.ArrivedAt.IsZero() {
			return r.Started.Add(gitPRMergeWindow)
		}
		return r.ArrivedAt.Add(r.Timeout)
	}
	return r.Started.Add(r.Timeout)
}

const (
	rolloutsKey = "release/rollouts"
	blockedKey  = "release/blocked"
	// gitPRMergeWindow is how long a promotion pull request may stay
	// unmerged before its rollout is given up on.
	gitPRMergeWindow = 14 * 24 * time.Hour
	keepRollouts     = 14 * 24 * time.Hour
	maxRollouts      = 300
)

// Rollouts keeps rollouts in a state.Store.
type Rollouts struct {
	st  state.Store
	now func() time.Time
}

// NewRollouts returns the rollouts kept in st.
func NewRollouts(st state.Store) *Rollouts { return &Rollouts{st: st, now: time.Now} }

// List returns rollouts, newest first.
func (rs *Rollouts) List(ctx context.Context) ([]Rollout, error) {
	var all []Rollout
	if _, err := state.GetJSON(ctx, rs.st, rolloutsKey, &all); err != nil && !errors.Is(err, state.ErrNotFound) {
		return nil, err
	}
	slices.SortFunc(all, func(a, b Rollout) int { return b.Started.Compare(a.Started) })
	return all, nil
}

// Add records a rollout. An active rollout of the same object and cluster
// is superseded by it.
func (rs *Rollouts) Add(ctx context.Context, r Rollout) error {
	now := rs.now().UTC()
	if r.Started.IsZero() {
		r.Started = now
	}
	if r.Phase == "" {
		r.Phase = PhaseVerifying
	}
	return state.UpdateJSON(ctx, rs.st, rolloutsKey, func(all *[]Rollout, _ bool) (bool, error) {
		for i := range *all {
			o := &(*all)[i]
			if o.Active() && o.Object() == r.Object() && o.Cluster == r.Cluster {
				o.Phase, o.Finished = PhaseSuperseded, now
				o.Message = "superseded by " + r.Shown() + " before verification ended"
			}
		}
		*all = append(*all, r)
		*all = pruneRollouts(*all, now)
		return true, nil
	})
}

// Update changes the rollout with id.
func (rs *Rollouts) Update(ctx context.Context, id string, fn func(*Rollout)) error {
	return state.UpdateJSON(ctx, rs.st, rolloutsKey, func(all *[]Rollout, _ bool) (bool, error) {
		for i := range *all {
			if (*all)[i].ID == id {
				before := (*all)[i]
				fn(&(*all)[i])
				return before != (*all)[i], nil
			}
		}
		return false, nil
	})
}

func pruneRollouts(all []Rollout, now time.Time) []Rollout {
	all = slices.DeleteFunc(all, func(r Rollout) bool {
		return !r.Active() && !r.Finished.IsZero() && now.Sub(r.Finished) > keepRollouts
	})
	if over := len(all) - maxRollouts; over > 0 {
		slices.SortFunc(all, func(a, b Rollout) int { return a.Started.Compare(b.Started) })
		all = all[over:]
	}
	return all
}

// Block is a version that must not be promoted automatically again: it
// failed verification somewhere in its pipeline.
type Block struct {
	Version string `json:"version"`
	// Digest is the artifact that failed. A tag pushed again with another
	// digest is a different artifact and is not blocked by this one.
	Digest string `json:"digest,omitempty"`
	// Label is what people read for the version (see promote.DisplayVersion).
	Label   string    `json:"label,omitempty"`
	Cluster string    `json:"cluster"`
	Reason  string    `json:"reason"`
	Time    time.Time `json:"time"`
}

// blockedDoc maps object keys to their blocked versions.
type blockedDoc map[string][]Block

// Blocked returns the blocked versions of every object.
func (rs *Rollouts) Blocked(ctx context.Context) (map[string][]Block, error) {
	var doc blockedDoc
	if _, err := state.GetJSON(ctx, rs.st, blockedKey, &doc); err != nil && !errors.Is(err, state.ErrNotFound) {
		return nil, err
	}
	return doc, nil
}

// Matches reports whether a block covers an artifact. An unknown digest on
// either side matches on the version alone.
func (b Block) Matches(version, digest string) bool {
	return b.Version == version && (b.Digest == "" || digest == "" || b.Digest == digest)
}

// BlockedVersion returns the block of an object's artifact, if any.
func (rs *Rollouts) BlockedVersion(ctx context.Context, obj, version, digest string) (Block, bool) {
	doc, _ := rs.Blocked(ctx)
	for _, b := range doc[obj] {
		if b.Matches(version, digest) {
			return b, true
		}
	}
	return Block{}, false
}

// Block stops a version of an object from being promoted automatically.
func (rs *Rollouts) Block(ctx context.Context, obj string, b Block) error {
	if b.Time.IsZero() {
		b.Time = rs.now().UTC()
	}
	return state.UpdateJSON(ctx, rs.st, blockedKey, func(doc *blockedDoc, _ bool) (bool, error) {
		if *doc == nil {
			*doc = blockedDoc{}
		}
		if slices.ContainsFunc((*doc)[obj], func(o Block) bool { return o.Version == b.Version && o.Digest == b.Digest }) {
			return false, nil
		}
		(*doc)[obj] = append((*doc)[obj], b)
		if n := len((*doc)[obj]); n > maxVersions {
			(*doc)[obj] = (*doc)[obj][n-maxVersions:]
		}
		return true, nil
	})
}

// Unblock lets an artifact of an object be promoted automatically again.
// An empty digest unblocks every digest of the version.
func (rs *Rollouts) Unblock(ctx context.Context, obj, version, digest string) (bool, error) {
	found := false
	err := state.UpdateJSON(ctx, rs.st, blockedKey, func(doc *blockedDoc, _ bool) (bool, error) {
		n := len((*doc)[obj])
		(*doc)[obj] = slices.DeleteFunc((*doc)[obj], func(b Block) bool { return b.Version == version && (digest == "" || b.Digest == digest) })
		found = len((*doc)[obj]) != n
		if len((*doc)[obj]) == 0 {
			delete(*doc, obj)
		}
		return found, nil
	})
	return found, err
}

// Shown is what people read for the version (see promote.DisplayVersion).
func (r Rollout) Shown() string { return cmp.Or(r.Label, r.Version) }

// PreviousShown is what people read for the version it replaces.
func (r Rollout) PreviousShown() string { return cmp.Or(r.PreviousLabel, r.PreviousVersion) }

// Shown is what people read for the blocked version.
func (b Block) Shown() string { return cmp.Or(b.Label, b.Version) }
