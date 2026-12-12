package release

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
)

// RequestStatus is where a promotion request stands.
type RequestStatus string

const (
	// RequestPending waits for approvals.
	RequestPending RequestStatus = "pending"
	// RequestApproved has its approvals and is made as soon as its gates
	// (soak, freeze) allow.
	RequestApproved   RequestStatus = "approved"
	RequestRejected   RequestStatus = "rejected"
	RequestCancelled  RequestStatus = "cancelled"
	RequestExpired    RequestStatus = "expired"
	RequestSuperseded RequestStatus = "superseded"
	RequestExecuted   RequestStatus = "executed"
	RequestFailed     RequestStatus = "failed"
)

// Open reports whether the request is still to be decided or made.
func (s RequestStatus) Open() bool { return s == RequestPending || s == RequestApproved }

// Decision is one approval or rejection.
type Decision struct {
	User    string    `json:"user"`
	Groups  []string  `json:"groups,omitempty"`
	Time    time.Time `json:"time"`
	Comment string    `json:"comment,omitempty"`
}

// Request asks to promote one version of an object into a stage that
// requires approval.
type Request struct {
	ID          string        `json:"id"`
	Created     time.Time     `json:"created"`
	RequestedBy string        `json:"requestedBy"`
	Status      RequestStatus `json:"status"`

	KindID    string `json:"kindID"`
	Kind      string `json:"kind"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	From      string `json:"from"`
	To        string `json:"to"`
	ToTier    string `json:"toTier"`
	// SourceName is the paired object name in From when it differs from Name
	// (for freeze-gate stages with sourceSuffix/targetSuffix).
	SourceName string `json:"sourceName,omitempty"`
	Version    string `json:"version"`
	Digest     string `json:"digest,omitempty"`
	// TargetDigest pins the target cluster's expected pending registry digest
	// for freeze-gate stages (where backup and primary have different digests).
	TargetDigest string `json:"targetDigest,omitempty"`
	TargetCommit string `json:"targetCommit,omitempty"`
	// PreviousVersion is what the target ran when the request was made.
	PreviousVersion string `json:"previousVersion,omitempty"`
	// Label and PreviousLabel are what people read for the versions when
	// they differ from them (see promote.DisplayVersion).
	Label         string `json:"label,omitempty"`
	PreviousLabel string `json:"previousLabel,omitempty"`
	Mode          string `json:"mode"`
	Pipeline      string `json:"pipeline,omitempty"`

	MinApprovals int       `json:"minApprovals"`
	Groups       []string  `json:"groups,omitempty"`
	AllowSelf    bool      `json:"allowSelf,omitempty"`
	ExpiresAt    time.Time `json:"expiresAt"`

	Approvals []Decision `json:"approvals,omitempty"`
	Decided   *Decision  `json:"decided,omitempty"` // rejection or cancellation

	// Waiting explains why an approved request is not made yet.
	Waiting    string    `json:"waiting,omitempty"`
	ClaimID    string    `json:"claimID,omitempty"`
	ClaimedAt  time.Time `json:"claimedAt,omitzero"`
	ExecutedAt time.Time `json:"executedAt,omitzero"`
	Result     string    `json:"result,omitempty"`
}

// executionClaimTTL bounds how long an execution claim blocks other replicas
// if the claiming pod crashes before calling Finish.
const executionClaimTTL = 2 * time.Minute

// ErrRequestExecuting is returned when an operation conflicts with an
// in-flight execution of an approved request.
var ErrRequestExecuting = errors.New("promotion request is currently executing")

func (r *Request) activeClaim(now time.Time) bool {
	return r.ClaimID != "" && !r.ClaimedAt.IsZero() && now.Sub(r.ClaimedAt) < executionClaimTTL
}

// Target names the object and stage, for display and audit.
func (r *Request) Target() string { return r.Kind + " " + r.Namespace + "/" + r.Name }

// ApprovedBy lists the approvers.
func (r *Request) ApprovedBy() []string {
	out := make([]string, 0, len(r.Approvals))
	for _, a := range r.Approvals {
		out = append(out, a.User)
	}
	return out
}

// HasApproved reports whether user approved the request.
func (r *Request) HasApproved(user string) bool {
	return slices.ContainsFunc(r.Approvals, func(d Decision) bool { return d.User == user })
}

// CanDecide reports whether id may approve or reject the request, apart
// from RBAC/group-role authorization (checked by the caller): the four-eyes
// rule and the stage's approver groups.
func (r *Request) CanDecide(id authz.Identity) error {
	switch {
	case !r.Status.Open():
		return fmt.Errorf("request is %s", r.Status)
	case id.User == "":
		return errors.New("approving requires a signed-in user")
	case id.User == r.RequestedBy && !r.AllowSelf:
		return errors.New("a request must be approved by someone other than its requester")
	case len(r.Groups) > 0 && !authz.HasAnyGroup(id.Groups, r.Groups):
		return fmt.Errorf("only members of %v may approve promotions into %s", r.Groups, r.To)
	}
	return nil
}

// ErrNoRequest is returned for an unknown request ID.
var ErrNoRequest = errors.New("promotion request not found")

const requestsGroup = "requests"

// Requests stores promotion requests in a state.Store, one record each.
type Requests struct {
	st  state.Store
	now func() time.Time
}

// NewRequests returns the requests kept in st.
func NewRequests(st state.Store) *Requests {
	return &Requests{st: st, now: time.Now}
}

func newID() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func requestKey(id string) string { return requestsGroup + "/" + id }

// List returns all requests, newest first.
func (rs *Requests) List(ctx context.Context) ([]Request, error) {
	recs, err := rs.st.List(ctx, requestsGroup)
	if err != nil {
		return nil, err
	}
	out := make([]Request, 0, len(recs))
	for _, rec := range recs {
		var r Request
		if json.Unmarshal(rec.Data, &r) == nil {
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(a, b Request) int { return b.Created.Compare(a.Created) })
	return out, nil
}

// Get returns one request.
func (rs *Requests) Get(ctx context.Context, id string) (Request, error) {
	var r Request
	_, err := state.GetJSON(ctx, rs.st, requestKey(id), &r)
	if errors.Is(err, state.ErrNotFound) {
		return r, ErrNoRequest
	}
	return r, err
}

// Create stores a new request. An open request for the same object and
// target is superseded by a request for another artifact (another version,
// or the same tag pushed again), and returned instead of a duplicate.
func (rs *Requests) Create(ctx context.Context, r Request) (Request, bool, error) {
	return rs.create(ctx, r, nil)
}

func (rs *Requests) create(ctx context.Context, r Request, onSuperseded func(Request)) (Request, bool, error) {
	open, err := rs.List(ctx)
	if err != nil {
		return r, false, err
	}
	for _, o := range open {
		if !o.Status.Open() || o.KindID != r.KindID || o.Namespace != r.Namespace || o.Name != r.Name || o.To != r.To {
			continue
		}
		if sameArtifact(o.Version, o.Digest, r.Version, r.Digest) {
			return o, false, nil
		}
		what := r.Version
		if o.Version == r.Version {
			what += " (the tag now points at another digest)"
		}
		old, err := rs.Supersede(ctx, o.ID, "superseded by a request for "+what)
		if err != nil {
			return r, false, err
		}
		if onSuperseded != nil {
			onSuperseded(old)
		}
	}
	r.ID = newID()
	r.Created = rs.now().UTC()
	r.Status = RequestPending
	r.MinApprovals = max(r.MinApprovals, 1)
	data, err := json.Marshal(r)
	if err != nil {
		return r, false, err
	}
	if _, err := rs.st.Put(ctx, requestKey(r.ID), data, ""); err != nil {
		return r, false, err
	}
	return r, true, nil
}

// update applies fn to a stored request.
func (rs *Requests) update(ctx context.Context, id string, fn func(*Request) error) (Request, error) {
	var out Request
	err := state.UpdateJSON(ctx, rs.st, requestKey(id), func(r *Request, exists bool) (bool, error) {
		if !exists {
			return false, ErrNoRequest
		}
		if err := fn(r); err != nil {
			return false, err
		}
		out = *r
		return true, nil
	})
	return out, err
}

// Approve records id's approval; the request becomes approved once it has
// MinApprovals distinct approvers.
func (rs *Requests) Approve(ctx context.Context, reqID string, id authz.Identity, comment string) (Request, error) {
	return rs.update(ctx, reqID, func(r *Request) error {
		if err := r.CanDecide(id); err != nil {
			return err
		}
		if r.Status != RequestPending {
			return fmt.Errorf("request is already %s", r.Status)
		}
		if r.HasApproved(id.User) {
			return errors.New("you already approved this request")
		}
		r.Approvals = append(r.Approvals, Decision{User: id.User, Groups: id.Groups, Time: rs.now().UTC(), Comment: comment})
		if len(r.Approvals) >= r.MinApprovals {
			r.Status = RequestApproved
		}
		return nil
	})
}

// Reject closes the request.
func (rs *Requests) Reject(ctx context.Context, reqID string, id authz.Identity, comment string) (Request, error) {
	return rs.update(ctx, reqID, func(r *Request) error {
		if err := r.CanDecide(id); err != nil && !(id.User == r.RequestedBy && r.Status.Open()) {
			return err
		}
		if r.activeClaim(rs.now()) {
			return ErrRequestExecuting
		}
		r.Status = RequestRejected
		r.Decided = &Decision{User: id.User, Groups: id.Groups, Time: rs.now().UTC(), Comment: comment}
		return nil
	})
}

// Cancel withdraws an open request; only its requester may.
func (rs *Requests) Cancel(ctx context.Context, reqID string, id authz.Identity) (Request, error) {
	return rs.update(ctx, reqID, func(r *Request) error {
		if !r.Status.Open() {
			return fmt.Errorf("request is %s", r.Status)
		}
		if r.activeClaim(rs.now()) {
			return ErrRequestExecuting
		}
		if id.User != r.RequestedBy {
			return errors.New("only the requester may cancel a request")
		}
		r.Status = RequestCancelled
		r.Decided = &Decision{User: id.User, Time: rs.now().UTC()}
		return nil
	})
}

// Supersede marks an open request as superseded (e.g. when a freeze-gate
// target's overwritten tag changed in the registry before the approval ran).
func (rs *Requests) Supersede(ctx context.Context, reqID, reason string) (Request, error) {
	return rs.update(ctx, reqID, func(r *Request) error {
		if !r.Status.Open() {
			return fmt.Errorf("request is %s", r.Status)
		}
		if r.activeClaim(rs.now()) {
			return ErrRequestExecuting
		}
		r.Status = RequestSuperseded
		r.Result = reason
		r.Waiting = ""
		return nil
	})
}

// SetWaiting records why an approved request is not made yet.
func (rs *Requests) SetWaiting(ctx context.Context, reqID, why string) error {
	_, err := rs.update(ctx, reqID, func(r *Request) error {
		if r.Status != RequestApproved || r.activeClaim(rs.now()) || r.Waiting == why {
			return errUnchanged
		}
		r.Waiting = why
		return nil
	})
	if errors.Is(err, errUnchanged) {
		return nil
	}
	return err
}

var errUnchanged = errors.New("unchanged")

// Claim atomically claims an approved request for execution using optimistic
// concurrency on the underlying state store. Only one concurrent caller across
// goroutines or replicas receives claimed=true; others receive claimed=false
// along with the latest Request snapshot.
func (rs *Requests) Claim(ctx context.Context, reqID string) (Request, string, bool, error) {
	var out Request
	var claimID string
	now := rs.now()
	err := state.UpdateJSON(ctx, rs.st, requestKey(reqID), func(r *Request, exists bool) (bool, error) {
		if !exists {
			return false, ErrNoRequest
		}
		out = *r
		if r.Status != RequestApproved || r.activeClaim(now) {
			claimID = ""
			return false, nil
		}
		claimID = newID()
		r.ClaimID = claimID
		r.ClaimedAt = now.UTC()
		r.Waiting = ""
		out = *r
		return true, nil
	})
	return out, claimID, claimID != "", err
}

// Finish records the outcome of making an approved request.
func (rs *Requests) Finish(ctx context.Context, reqID, result string, failed bool) (Request, error) {
	return rs.finishClaimed(ctx, reqID, "", result, failed)
}

func (rs *Requests) finishClaimed(ctx context.Context, reqID, claimID, result string, failed bool) (Request, error) {
	return rs.update(ctx, reqID, func(r *Request) error {
		if r.Status != RequestApproved {
			return fmt.Errorf("request is %s", r.Status)
		}
		if claimID != "" && r.ClaimID != "" && r.ClaimID != claimID {
			return ErrRequestExecuting
		}
		r.Status = RequestExecuted
		if failed {
			r.Status = RequestFailed
		}
		r.ClaimID = ""
		r.ClaimedAt = time.Time{}
		r.ExecutedAt = rs.now().UTC()
		r.Result = result
		r.Waiting = ""
		return nil
	})
}

// Expire closes open requests past their expiry and returns them.
func (rs *Requests) Expire(ctx context.Context) ([]Request, error) {
	all, err := rs.List(ctx)
	if err != nil {
		return nil, err
	}
	now := rs.now()
	var out []Request
	for _, r := range all {
		if !r.Status.Open() || r.ExpiresAt.IsZero() || now.Before(r.ExpiresAt) || r.activeClaim(now) {
			continue
		}
		if x, err := rs.update(ctx, r.ID, func(x *Request) error {
			if !x.Status.Open() || x.activeClaim(now) {
				return errUnchanged
			}
			x.Status = RequestExpired
			x.Result = "expired without being made"
			return nil
		}); err == nil {
			out = append(out, x)
		}
	}
	return out, nil
}

// Prune deletes closed requests older than keep, so the store stays small.
func (rs *Requests) Prune(ctx context.Context, keep time.Duration) error {
	all, err := rs.List(ctx)
	if err != nil {
		return err
	}
	cutoff := rs.now().Add(-keep)
	for _, r := range all {
		if !r.Status.Open() && r.Created.Before(cutoff) {
			if err := rs.st.Delete(ctx, requestKey(r.ID)); err != nil {
				return err
			}
		}
	}
	return nil
}

// Shown is what people read for the version (see promote.DisplayVersion).
func (r Request) Shown() string { return cmp.Or(r.Label, r.Version) }

// PreviousShown is what people read for the version it replaces.
func (r Request) PreviousShown() string { return cmp.Or(r.PreviousLabel, r.PreviousVersion) }
