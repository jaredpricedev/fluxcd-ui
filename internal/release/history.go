package release

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/state"
)

// Deployment results.
const (
	ResultPending    = "pending"     // made, being verified
	ResultSuperseded = "superseded"  // verification ended without a confirmed deployment
	ResultSucceeded  = "succeeded"   // verified healthy (or not verified)
	ResultFailed     = "failed"      // failed verification, not rolled back
	ResultRolledBack = "rolled-back" // failed verification and rolled back
)

// Deployment is one promotion made into a cluster: the record behind the
// deployment history and the DORA metrics.
type Deployment struct {
	RequestID  string    `json:"requestID,omitempty"`
	RollbackOf string    `json:"rollbackOf,omitempty"`
	ID         string    `json:"id"`
	Time       time.Time `json:"time"` // when the promotion was made
	KindID     string    `json:"kindID"`
	Kind       string    `json:"kind"`
	Namespace  string    `json:"namespace"`
	Name       string    `json:"name"`
	Cluster    string    `json:"cluster"`
	Tier       string    `json:"tier"`
	Pipeline   string    `json:"pipeline,omitempty"`

	Version         string `json:"version"`
	Digest          string `json:"digest,omitempty"`
	Commit          string `json:"commit,omitempty"` // observed OCI revision of the deployed digest
	PreviousVersion string `json:"previousVersion,omitempty"`
	PreviousDigest  string `json:"previousDigest,omitempty"`
	// Label and PreviousLabel are what people read for the versions when
	// they differ from them (see promote.DisplayVersion).
	Label         string `json:"label,omitempty"`
	PreviousLabel string `json:"previousLabel,omitempty"`
	Mode          string `json:"mode"`
	Trigger       string `json:"trigger"` // manual, approval, auto, rollback
	By            string `json:"by"`

	// LeadStart is when the version was first seen anywhere in the fleet,
	// the start of its lead time for changes.
	LeadStart time.Time `json:"leadStart,omitzero"`

	Result   string    `json:"result"`
	ResultAt time.Time `json:"resultAt,omitzero"`
	Message  string    `json:"message,omitempty"`
	// RestoredAt, for a failed deployment, is when the service was healthy
	// again: its rollback verified, or a later deployment succeeded.
	RestoredAt time.Time `json:"restoredAt,omitzero"`
}

// Object is the "kindID/namespace/name" key of the deployed object.
func (d Deployment) Object() string { return d.KindID + "/" + d.Namespace + "/" + d.Name }

// Failed reports whether the deployment caused a failure in its cluster.
func (d Deployment) Failed() bool { return d.Result == ResultFailed || d.Result == ResultRolledBack }

const (
	historyKey  = "history/deployments"
	versionsKey = "history/versions"
	maxHistory  = 2000
	maxVersions = 20 // first-seen versions kept per object
)

// History keeps the deployments made, newest last, in a state.Store.
type History struct {
	st  state.Store
	now func() time.Time
}

// NewHistory returns the history kept in st.
func NewHistory(st state.Store) *History { return &History{st: st, now: time.Now} }

// List returns deployments, newest first.
func (h *History) List(ctx context.Context) ([]Deployment, error) {
	var ds []Deployment
	if _, err := state.GetJSON(ctx, h.st, historyKey, &ds); err != nil && !errors.Is(err, state.ErrNotFound) {
		return nil, err
	}
	slices.Reverse(ds)
	return ds, nil
}

// Add records a deployment, assigning its ID and time when unset.
func (h *History) Add(ctx context.Context, d Deployment) (Deployment, error) {
	if d.ID == "" {
		d.ID = newID()
	}
	if d.Time.IsZero() {
		d.Time = h.now().UTC()
	}
	if d.Result == "" {
		d.Result = ResultPending
	}
	err := state.UpdateJSON(ctx, h.st, historyKey, func(ds *[]Deployment, _ bool) (bool, error) {
		*ds = append(*ds, d)
		*ds = trimHistory(*ds)
		return true, nil
	})
	return d, err
}

// trimHistory keeps the newest deployments that fit a ConfigMap.
func trimHistory(ds []Deployment) []Deployment {
	if over := len(ds) - maxHistory; over > 0 {
		ds = ds[over:]
	}
	for len(ds) > 1 {
		data, _ := json.Marshal(ds)
		if len(data) <= 900<<10 {
			break
		}
		ds = ds[max(1, len(ds)/10):]
	}
	return ds
}

// Update changes the deployment with id.
func (h *History) Update(ctx context.Context, id string, fn func(*Deployment)) error {
	return state.UpdateJSON(ctx, h.st, historyKey, func(ds *[]Deployment, _ bool) (bool, error) {
		for i := range *ds {
			if (*ds)[i].ID == id {
				fn(&(*ds)[i])
				return true, nil
			}
		}
		return false, nil
	})
}

// versionsDoc maps "kindID/ns/name" to version -> first seen.
type versionsDoc map[string]map[string]time.Time

// ObserveVersions records when versions of objects were first seen. seen
// maps object keys to the versions running now.
func (h *History) ObserveVersions(ctx context.Context, seen map[string][]string) error {
	now := h.now().UTC()
	return state.UpdateJSON(ctx, h.st, versionsKey, func(doc *versionsDoc, _ bool) (bool, error) {
		if *doc == nil {
			*doc = versionsDoc{}
		}
		changed := false
		for obj, versions := range seen {
			m := (*doc)[obj]
			for _, v := range versions {
				if v == "" {
					continue
				}
				if _, ok := m[v]; ok {
					continue
				}
				if m == nil {
					m = map[string]time.Time{}
					(*doc)[obj] = m
				}
				m[v] = now
				changed = true
			}
			if len(m) > maxVersions {
				type tv struct {
					v string
					t time.Time
				}
				var all []tv
				for v, t := range m {
					all = append(all, tv{v, t})
				}
				slices.SortFunc(all, func(a, b tv) int { return a.t.Compare(b.t) })
				for _, x := range all[:len(all)-maxVersions] {
					delete(m, x.v)
				}
			}
		}
		return changed, nil
	})
}

// FirstSeen returns when a version of an object was first seen, or zero.
func (h *History) FirstSeen(ctx context.Context, obj, version string) time.Time {
	var doc versionsDoc
	if _, err := state.GetJSON(ctx, h.st, versionsKey, &doc); err != nil {
		return time.Time{}
	}
	return doc[obj][version]
}

// Observed returns when each version of each object ("version@digest" when
// the digest is known) was first seen, by object and version.
func (h *History) Observed(ctx context.Context) map[string]map[string]time.Time {
	var doc versionsDoc
	if _, err := state.GetJSON(ctx, h.st, versionsKey, &doc); err != nil {
		return nil
	}
	return doc
}

// labelOf is the label to record for a version: "" when it is the version.
func labelOf(version, label string) string {
	if label == version {
		return ""
	}
	return label
}

// Shown is what people read for the deployed version.
func (d Deployment) Shown() string { return cmp.Or(d.Label, d.Version) }

// PreviousShown is what people read for the version it replaced.
func (d Deployment) PreviousShown() string { return cmp.Or(d.PreviousLabel, d.PreviousVersion) }
