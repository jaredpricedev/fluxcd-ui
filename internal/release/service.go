package release

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// Service is release management for a fleet of clusters.
type Service struct {
	Policy   *Policy
	Clusters *cluster.Manager
	Exec     *Executor
	Requests *Requests
	History  *History
	Rollouts *Rollouts
	Audit    *audit.Log
	State    state.Store
	Log      *slog.Logger
	// OnEvent, when set, is told what the release controller does.
	OnEvent func(Event)

	now func() time.Time
	ctl controllerState
}

// NewService returns release management for mgr, keeping its records in st.
func NewService(p *Policy, mgr *cluster.Manager, exec *Executor, st state.Store, auditLog *audit.Log, log *slog.Logger) *Service {
	if p == nil {
		p = &Policy{}
	}
	if log == nil {
		log = slog.Default()
	}
	if exec == nil {
		exec = &Executor{Clusters: mgr}
	}
	return &Service{
		Policy:   p,
		Clusters: mgr,
		Exec:     exec,
		Requests: NewRequests(st),
		History:  NewHistory(st),
		Rollouts: NewRollouts(st),
		Audit:    auditLog,
		State:    st,
		Log:      log,
		now:      time.Now,
	}
}

// Now is the service's clock.
func (s *Service) Now() time.Time { return s.now() }

// SetClock replaces the clock, for tests.
func (s *Service) SetClock(now func() time.Time) {
	s.now = now
	s.Requests.now = now
	s.History.now = now
	s.Rollouts.now = now
	if s.Exec != nil {
		s.Exec.Now = now
	}
}

func (s *Service) audit(user string, groups []string, cluster, action, target, detail string, status audit.Status, err error, refs ...audit.ReleaseRef) {
	if s.Audit == nil {
		return
	}
	e := audit.Entry{User: cmp.Or(user, "anonymous"), Groups: groups, Cluster: cluster, Action: action, Target: target, Detail: detail, Status: status}
	if err != nil {
		e.Error = err.Error()
	}
	if len(refs) > 0 {
		e.ReleaseRef = refs[0]
	}
	s.Audit.Record(e)
}

// annotations reads an object's annotations in cluster, or nil.
func (s *Service) annotations(ctx context.Context, kindID, ns, name, clusterName string) map[string]string {
	cl, ok := s.Clusters.Get(clusterName)
	k, kok := flux.KindByID(kindID)
	if !ok || !kok || cl.Store == nil {
		return nil
	}
	a, _ := cl.Store.Annotations(ctx, k, ns, name)
	return a
}

// StageOf returns the pipeline stage an object in clusterName is in.
func (s *Service) StageOf(ctx context.Context, kindID, kind, ns, name, clusterName string) (StageRef, bool) {
	return s.Policy.Lookup(kindID, kind, ns, name, clusterName, s.annotations(ctx, kindID, ns, name, clusterName))
}

// Gate is what a promotion into a pipeline stage must satisfy.
type Gate struct {
	Stage StageRef
	// Source is the release status of the promoted version where it comes from.
	Source    store.ReleaseStatus
	SourceErr error
	// HealthyFor is how long the version has been healthy in the source.
	HealthyFor time.Duration
	Frozen     bool
	// Digest is the digest promoted, when known: the source must still run
	// it for its health to count.
	Digest string

	// FreezeGate marks the release of a held OCIRepository: Source is then
	// the backup's own variant source (SourceName), judged on the build it
	// runs, as the controller judges it before releasing on its own.
	FreezeGate bool
	SourceName string
	// Unproven says why the backup does not prove the build waiting for the
	// primary yet ("" once it does); Proof says how it proves it.
	Unproven string
	Proof    string
	// UpToDate: the registry says the primary already runs the build its
	// tag holds.
	UpToDate bool
	// soakNeed is a freeze-gate release's soak: the stage's soak, or the
	// backup's verification time when longer.
	soakNeed time.Duration
}

// sourceMoved reports whether the source no longer runs the promoted
// artifact: another version, or the same tag holding another digest. A
// freeze-gate backup runs a build of its own, so it never moves this way.
func (g Gate) sourceMoved(version string) bool {
	if g.FreezeGate {
		return false
	}
	return g.Source.Version != version || g.Digest != "" && g.Source.Digest != "" && g.Source.Digest != g.Digest
}

// InPipeline reports whether the target is a pipeline stage.
func (g Gate) InPipeline() bool { return g.Stage.Valid() }

// NeedsApproval reports whether the promotion must be requested.
func (g Gate) NeedsApproval() bool { return g.InPipeline() && g.Stage.Stage().Approval.Required }

// Soak is how long the version must have been healthy in the source.
func (g Gate) Soak() time.Duration {
	if !g.InPipeline() {
		return 0
	}
	if g.FreezeGate {
		return g.soakNeed
	}
	return g.Stage.Stage().Soak.Duration
}

// NothingToRelease reports a freeze-gate release with nothing waiting: the
// primary already runs what its tag holds, so a release would only fetch it
// again and verify a build that never changed. It is refused however it is
// asked for: no request, no break-glass.
func (g Gate) NothingToRelease() bool { return g.FreezeGate && g.UpToDate }

// SoakMet reports whether the version soaked long enough in the source.
func (g Gate) SoakMet() bool { return g.HealthyFor >= g.Soak() }

// Ready reports whether the gates other than approval and freezes let the
// promotion through: the soak, and for a freeze-gate release also the
// backup's health and its proof of the waiting build.
func (g Gate) Ready() bool {
	if g.FreezeGate {
		return g.Unproven == "" && g.SourceErr == nil && g.Source.Healthy() && g.SoakMet()
	}
	return g.SoakMet()
}

// Blocker is, in one sentence, the first gate holding the promotion ("" when
// Ready).
func (g Gate) Blocker(version, label, from string) string {
	switch {
	case g.Ready():
		return ""
	case !g.FreezeGate:
		return g.SoakStatusLabel(version, label, from)
	case g.SourceErr != nil:
		return fmt.Sprintf("cannot judge %s in %s: %v", g.SourceName, from, g.SourceErr)
	case g.Unproven != "":
		return g.Unproven
	}
	return g.SoakStatusLabel(version, label, from)
}

// SoakRemaining is how much longer the version must soak.
func (g Gate) SoakRemaining() time.Duration { return max(0, g.Soak()-g.HealthyFor) }

// SoakStatus describes the soak in one sentence.
func (g Gate) SoakStatus(version, from string) string {
	return g.SoakStatusLabel(version, version, from)
}

// SoakStatusLabel is SoakStatus naming the version by its label (see
// promote.DisplayVersion).
func (g Gate) SoakStatusLabel(version, label, from string) string {
	if g.FreezeGate {
		// The backup soaks its own build, named by its own source.
		label = g.SourceName
		if g.Source.Version != "" {
			label += " (" + artifactLabel(g.Source.Version, g.Source.Digest) + ")"
		}
	}
	switch {
	case g.Soak() <= 0 && !g.FreezeGate:
		return ""
	case g.SourceErr != nil:
		return fmt.Sprintf("cannot judge %s in %s: %v", label, from, g.SourceErr)
	case g.sourceMoved(version):
		return fmt.Sprintf("%s no longer runs %s (it runs %s)", from, label, cmp.Or(artifactLabel(g.Source.Version, g.Source.Digest), "nothing"))
	case !g.Source.Healthy():
		return fmt.Sprintf("%s is not healthy in %s: %s", label, from, g.Source.Summary())
	case g.SoakMet():
		return fmt.Sprintf("%s has been healthy in %s for %s (soak %s)", label, from, roundDur(g.HealthyFor), roundDur(g.Soak()))
	default:
		return fmt.Sprintf("%s has been healthy in %s for %s of the required %s", label, from, roundDur(g.HealthyFor), roundDur(g.Soak()))
	}
}

// FormatDuration renders a duration compactly: "45s", "12m30s", "3h5m", "4d".
func FormatDuration(d time.Duration) string { return roundDur(d) }

func roundDur(d time.Duration) string {
	switch {
	case d >= 48*time.Hour:
		return fmt.Sprintf("%dd", int(d.Hours()/24))
	case d >= time.Hour:
		d = d.Round(time.Minute)
		if m := int(d.Minutes()) % 60; m != 0 {
			return fmt.Sprintf("%dh%dm", int(d.Hours()), m)
		}
		return fmt.Sprintf("%dh", int(d.Hours()))
	case d >= time.Minute:
		d = d.Round(time.Second)
		if s := int(d.Seconds()) % 60; s != 0 {
			return fmt.Sprintf("%dm%ds", int(d.Minutes()), s)
		}
		return fmt.Sprintf("%dm", int(d.Minutes()))
	default:
		return d.Round(time.Second).String()
	}
}

// SoakProgress returns how long version@digest has been healthy in clusterName,
// using the controller's cached observation in O(1) when available and falling
// back to a direct ReleaseStatus check (without building a full promotion plan).
func (s *Service) SoakProgress(ctx context.Context, kindID, ns, name, clusterName, version, digest string) (time.Duration, bool) {
	if s == nil || clusterName == "" {
		return 0, false
	}
	key := stageKey(kindID+"/"+ns+"/"+name, clusterName)
	want := artifactKey(version, digest)
	s.ctl.mu.Lock()
	prev, seen := s.ctl.health[key]
	s.ctl.mu.Unlock()
	matched := seen && (prev.artifact == want || (digest == "" && strings.HasPrefix(prev.artifact, version+"@")))
	if matched {
		if prev.since.IsZero() {
			return 0, true
		}
		return max(0, s.now().Sub(prev.since)), true
	}
	_, healthy, err := s.sourceHealth(ctx, kindID, ns, name, clusterName, version, digest)
	if err != nil {
		return 0, false
	}
	return healthy, true
}

// sourceHealth reports how long version has been healthy in cluster.
func (s *Service) sourceHealth(ctx context.Context, kindID, ns, name, clusterName, version, digest string) (store.ReleaseStatus, time.Duration, error) {
	cl, ok := s.Clusters.Get(clusterName)
	if !ok || cl.Store == nil {
		s.markSourceUnhealthy(kindID+"/"+ns+"/"+name, clusterName)
		return store.ReleaseStatus{}, 0, fmt.Errorf("cluster %q unavailable", clusterName)
	}
	if werr := cl.Store.CheckWatchHealth(ctx); werr != nil {
		s.markSourceUnhealthy(kindID+"/"+ns+"/"+name, clusterName)
		return store.ReleaseStatus{}, 0, fmt.Errorf("cluster %q unreachable (%s)", clusterName, store.ShortWatchErr(werr))
	}
	rs, err := cl.Store.ReleaseStatus(ctx, kindID, ns, name)
	if err != nil {
		return rs, 0, err
	}
	since := s.observeHealth(kindID+"/"+ns+"/"+name, clusterName, rs)
	if rs.Version != version || digest != "" && rs.Digest != "" && rs.Digest != digest || since.IsZero() {
		return rs, 0, nil
	}
	return rs, max(0, s.now().Sub(since)), nil
}

// observedHealth is what the controller last saw of a source.
type observedHealth struct {
	artifact string
	since    time.Time // zero: seen unhealthy
}

// markSourceUnhealthy records that obj in clusterName could not be confirmed
// healthy (e.g. during an API server outage), so when it becomes reachable
// again the soak clock restarts rather than counting outage duration.
func (s *Service) markSourceUnhealthy(obj, clusterName string) {
	key := stageKey(obj, clusterName)
	s.ctl.mu.Lock()
	defer s.ctl.mu.Unlock()
	if s.ctl.health == nil {
		s.ctl.health = map[string]observedHealth{}
	}
	prev := s.ctl.health[key]
	s.ctl.health[key] = observedHealth{artifact: prev.artifact}
}

// observeHealth returns since when a source has been healthy. The status
// tells when the artifact arrived and the object became Ready, but not when
// its consumers recovered: a Kustomization still health-checking a broken
// build applies the fixed one minutes after it arrived, and Flux flips Ready
// on every reconcile, so its transition time says nothing. So once the
// controller has seen a source unhealthy, its soak starts again when the
// controller first sees it healthy.
func (s *Service) observeHealth(obj, clusterName string, rs store.ReleaseStatus) time.Time {
	key := stageKey(obj, clusterName)
	artifact := artifactKey(rs.Version, rs.Digest)
	s.ctl.mu.Lock()
	defer s.ctl.mu.Unlock()
	if s.ctl.health == nil {
		s.ctl.health = map[string]observedHealth{}
	}
	if !rs.Healthy() {
		s.ctl.health[key] = observedHealth{artifact: artifact}
		return time.Time{}
	}
	since := rs.HealthySince()
	switch prev, seen := s.ctl.health[key]; {
	case seen && prev.since.IsZero():
		since = s.now() // recovered: the soak starts now
	case seen && prev.artifact == artifact && prev.since.After(since):
		since = prev.since
	}
	s.ctl.health[key] = observedHealth{artifact: artifact, since: since}
	return since
}

// Gate evaluates the gates of a promotion.
func (s *Service) Gate(ctx context.Context, plan *promote.Plan) Gate {
	g := Gate{Frozen: plan.ToFrozen, Digest: plan.FromDigest}
	ref, ok := s.StageOf(ctx, plan.KindID, plan.Kind, plan.Namespace, plan.Name, plan.ToCluster)
	if !ok {
		return g
	}
	g.Stage = ref
	if ref.Stage().Mode == ModeFreezeGate && plan.Offers(ModeFreezeGate) {
		return s.freezeGateGate(ctx, plan, g)
	}
	if ref.Stage().Soak.Duration > 0 {
		srcName := cmp.Or(plan.SourceObjectName, plan.Name)
		g.Source, g.HealthyFor, g.SourceErr = s.sourceHealth(ctx, plan.KindID, plan.Namespace, srcName, plan.FromCluster, plan.FromVersion, plan.FromDigest)
	}
	return g
}

// Request records a promotion request for a stage that needs approval.
func (s *Service) Request(ctx context.Context, plan *promote.Plan, mode string, g Gate, requester authz.Identity, requestedBy string) (Request, bool, error) {
	if mode == ModeFreezeGate && plan.PendingDigest == "" && !g.NothingToRelease() {
		return Request{}, false, errors.New(registryRequired)
	}
	if cmp.Or(mode, ModeClusterPatch) == ModeClusterPatch {
		// Refuse now rather than when the request is approved.
		if err := s.Exec.CheckDirectPatch(ctx, plan); err != nil {
			return Request{}, false, err
		}
	}
	st := g.Stage.Stage()
	r := Request{
		RequestedBy:     cmp.Or(requestedBy, requester.User, "anonymous"),
		KindID:          plan.KindID,
		Kind:            plan.Kind,
		Namespace:       plan.Namespace,
		Name:            plan.Name,
		From:            plan.FromCluster,
		To:              plan.ToCluster,
		ToTier:          plan.ToTier,
		SourceName:      plan.SourceObjectName,
		Version:         plan.FromVersion,
		Digest:          plan.FromDigest,
		TargetDigest:    plan.PendingDigest,
		TargetCommit:    plan.PendingCommit,
		PreviousVersion: plan.ToVersion,
		Label:           labelOf(plan.FromVersion, plan.FromLabel),
		PreviousLabel:   labelOf(plan.ToVersion, plan.ToLabel),
		Mode:            cmp.Or(mode, st.Mode),
		Pipeline:        g.Stage.Pipeline.Name,
		MinApprovals:    st.Approval.MinApprovals,
		Groups:          st.Approval.Groups,
		AllowSelf:       st.Approval.AllowSelfApproval,
		ExpiresAt:       s.now().Add(st.Approval.ExpiresAfter.Duration).UTC(),
	}
	req, created, err := s.Requests.create(ctx, r, func(old Request) {
		s.audit("fluxcd-ui", nil, old.To, "supersede-request", old.Target(), old.Result, audit.StatusOK, nil, old.auditRef())
	})
	if err != nil {
		return req, false, err
	}
	if created {
		s.audit(req.RequestedBy, requester.Groups, req.To, "request-promotion", req.Target(),
			fmt.Sprintf("Requested %s -> %s from %s (%s); needs %d approval(s)%s", cmp.Or(req.PreviousShown(), "none"), req.Shown(), req.From, req.Mode, req.MinApprovals, groupsNote(req.Groups)),
			audit.StatusOK, nil, req.auditRef())
	}
	return req, created, nil
}

func (r Request) auditRef() audit.ReleaseRef {
	return audit.ReleaseRef{RequestID: r.ID, Commit: r.TargetCommit}
}

func (d Deployment) AuditRef() audit.ReleaseRef {
	return audit.ReleaseRef{RequestID: d.RequestID, ReleaseID: d.ID, Commit: d.Commit}
}

func groupsNote(groups []string) string {
	if len(groups) == 0 {
		return ""
	}
	return " from " + strings.Join(groups, ", ")
}

// Approve records id's approval and, when the request has all its
// approvals, makes the promotion if its gates allow. It returns what
// happened.
func (s *Service) Approve(ctx context.Context, reqID string, id authz.Identity, comment string) (Request, string, error) {
	req, err := s.Requests.Approve(ctx, reqID, id, comment)
	if err != nil {
		return req, "", err
	}
	detail := fmt.Sprintf("Approved request %s (%s from %s, %d/%d)", req.ID, req.Shown(), req.From, len(req.Approvals), req.MinApprovals)
	if comment != "" {
		detail += " · " + comment
	}
	s.audit(id.User, id.Groups, req.To, "approve", req.Target(), detail, audit.StatusOK, nil, req.auditRef())
	if req.Status != RequestApproved {
		return req, fmt.Sprintf("Approved (%d of %d approvals).", len(req.Approvals), req.MinApprovals), nil
	}
	req, msg, err := s.TryExecute(ctx, req)
	return req, msg, err
}

// Reject rejects a request.
func (s *Service) Reject(ctx context.Context, reqID string, id authz.Identity, comment string) (Request, error) {
	req, err := s.Requests.Reject(ctx, reqID, id, comment)
	if err == nil {
		s.audit(id.User, id.Groups, req.To, "reject", req.Target(), fmt.Sprintf("Rejected request %s (%s from %s): %s", req.ID, req.Shown(), req.From, cmp.Or(comment, "no reason given")), audit.StatusOK, nil, req.auditRef())
	}
	return req, err
}

// Cancel withdraws a request.
func (s *Service) Cancel(ctx context.Context, reqID string, id authz.Identity) (Request, error) {
	req, err := s.Requests.Cancel(ctx, reqID, id)
	if err == nil {
		s.audit(id.User, id.Groups, req.To, "cancel-request", req.Target(), fmt.Sprintf("Cancelled request %s (%s)", req.ID, req.Shown()), audit.StatusOK, nil, req.auditRef())
	}
	return req, err
}

// TryExecute makes an approved request's promotion when its gates allow,
// and otherwise records what it waits for.
func (s *Service) TryExecute(ctx context.Context, req Request) (Request, string, error) {
	return s.tryExecute(ctx, req, nil)
}

// breakGlass is an admin's decision to make an approved promotion before
// its gates (a freeze-gate's proof, a soak) allow it.
type breakGlass struct {
	by, reason string
}

// BreakGlass makes an approved request's promotion now, although its gates
// (the backup's proof of a freeze-gate build, the soak) do not allow it yet.
// It does not lift a freeze, nor release a build other than the one
// approved. The caller checks that id may override gates; reason is
// recorded with the promotion.
func (s *Service) BreakGlass(ctx context.Context, reqID string, id authz.Identity, reason string) (Request, string, error) {
	reason = strings.Join(strings.Fields(reason), " ")
	if reason == "" {
		return Request{}, "", errors.New("a break-glass release needs a reason")
	}
	req, err := s.Requests.Get(ctx, reqID)
	if err != nil {
		return req, "", err
	}
	if req.Status != RequestApproved {
		return req, "", fmt.Errorf("request is %s: only an approved request can be released by break-glass", req.Status)
	}
	if s.protectedRequest(ctx, req) {
		return req, "", errors.New("cannot bypass the proving cluster for a GitLab deployment")
	}
	return s.tryExecute(ctx, req, &breakGlass{by: cmp.Or(id.User, "anonymous"), reason: reason})
}

func (s *Service) tryExecute(ctx context.Context, req Request, bg *breakGlass) (Request, string, error) {
	if req.Status != RequestApproved {
		return req, "", fmt.Errorf("request is %s", req.Status)
	}
	j := s.judge(ctx, req)
	plan := j.plan
	var err error
	switch {
	case j.planErr != nil:
		_ = s.Requests.SetWaiting(ctx, req.ID, j.planErr.Error())
		return req, "Approved; waiting: " + j.planErr.Error(), nil
	case j.done:
		why := cmp.Or(j.doneWhy, req.To+" already runs "+req.Shown())
		req, err = s.Requests.Finish(ctx, req.ID, why, false)
		return req, "Approved; " + why + ".", err
	case j.moved != "":
		why := j.moved
		req, err = s.Requests.Supersede(ctx, req.ID, why)
		s.audit("fluxcd-ui", nil, req.To, "promote", req.Target(), "Approved request "+req.ID+" superseded: "+why, audit.StatusDenied, errors.New(why), req.auditRef())
		s.emit(Event{
			Type: EventPromotionFailed, Severity: "warning",
			Title: fmt.Sprintf("Approved release of %s to %s superseded", req.Name, req.To), Text: why,
			Cluster: req.To, Tier: req.ToTier, Kind: req.Kind, Namespace: req.Namespace, Name: req.Name, Version: req.Version, By: req.RequestedBy,
		})
		return req, "", errors.Join(errors.New(why), err)
	case j.frozen:
		why := "waiting for the freeze on " + req.To + " to end"
		_ = s.Requests.SetWaiting(ctx, req.ID, why)
		if bg != nil {
			return req, "", fmt.Errorf("%s is frozen: break-glass skips the soak and the backup's proof, not a freeze", req.To)
		}
		return req, "Approved; " + why + ".", nil
	}
	why, say := j.wait, j.say
	note := ""
	switch {
	case why != "" && bg == nil:
		_ = s.Requests.SetWaiting(ctx, req.ID, why)
		return req, say + why + ".", nil
	case why != "":
		note = fmt.Sprintf("BREAK-GLASS by %s (%s; reason: %s): ", bg.by, why, bg.reason)
	}

	claimed, claimID, ok, err := s.Requests.Claim(ctx, req.ID)
	if err != nil {
		return req, "", err
	}
	if !ok {
		switch claimed.Status {
		case RequestExecuted:
			return claimed, cmp.Or(claimed.Result, "Approved; already executed."), nil
		case RequestFailed:
			return claimed, "", fmt.Errorf("promotion failed: %s", cmp.Or(claimed.Result, "failed"))
		case RequestApproved:
			return claimed, "Approved; promotion is already being executed.", nil
		default:
			return claimed, "", fmt.Errorf("request is %s", claimed.Status)
		}
	}
	req = claimed

	by := fmt.Sprintf("%s (approved by %s)", req.RequestedBy, strings.Join(req.ApprovedBy(), ", "))
	if note != "" {
		by = fmt.Sprintf("%s (approved by %s; break-glass by %s)", req.RequestedBy, strings.Join(req.ApprovedBy(), ", "), bg.by)
	}
	detail, execErr := s.Exec.Execute(ctx, plan, req.Mode, by, false)
	if execErr != nil {
		req, err = s.Requests.finishClaimed(ctx, req.ID, claimID, execErr.Error(), true)
		s.audit(by, nil, req.To, "promote", req.Target(), "Approved request "+req.ID, audit.StatusError, execErr, req.auditRef())
		s.emit(Event{
			Type: EventPromotionFailed, Severity: "error",
			Title: fmt.Sprintf("Approved promotion of %s %s to %s failed", req.Name, req.Shown(), req.To), Text: execErr.Error(),
			Cluster: req.To, Tier: req.ToTier, Kind: req.Kind, Namespace: req.Namespace, Name: req.Name, Version: req.Version, By: by,
		})
		return req, "", errors.Join(fmt.Errorf("promotion failed: %w", execErr), err)
	}
	detail = note + detail
	severity := "info"
	if note != "" {
		severity = "warning" // a release its gates did not allow yet: worth a look
	}
	req, err = s.Requests.finishClaimed(ctx, req.ID, claimID, detail, false)
	d := s.record(ctx, plan, req.Mode, TriggerApproval, by, req.ID, "")
	s.startRollout(ctx, d, plan, "")
	s.audit(by, nil, req.To, "promote", req.Target(), "Approved request "+req.ID+": "+detail, audit.StatusOK, nil, d.AuditRef())
	s.emit(Event{
		Type: EventPromotion, Severity: severity,
		Title: fmt.Sprintf("Promoted %s %s to %s", req.Name, req.Shown(), req.To), Text: "Approved request " + req.ID + ": " + detail,
		Cluster: req.To, Tier: req.ToTier, Kind: req.Kind, Namespace: req.Namespace, Name: req.Name, Version: req.Version, By: by,
	})

	if req.Mode == ModeFreezeGate {
		if toCl, ok := s.Clusters.Get(req.To); ok && toCl.Store != nil {
			if updated, gerr := toCl.Store.OCIRepo(ctx, req.Namespace, req.Name); gerr == nil && updated.GateHold != nil && updated.GateHold.State == store.GateStateReleasing && updated.Digest != updated.GateHold.PreviousDigest {
				if ref, ok := s.StageOf(ctx, req.KindID, req.Kind, req.Namespace, req.Name, req.To); ok {
					s.finishGateRelease(ctx, toCl, updated, ref.Stage(), ref.Pipeline.Name, req.From, req.Namespace+"/"+cmp.Or(req.SourceName, req.Name))
				}
			}
		}
	}
	return req, detail, err
}

// judgement is what making a request's promotion would do now.
type judgement struct {
	plan    *promote.Plan
	planErr error
	// done: the target already runs the build; doneWhy says so when the
	// request's own label would misname it.
	done    bool
	doneWhy string
	// moved: the primary's tag now holds another build (movedTo) than the
	// one requested, so the request would be superseded.
	moved, movedTo string
	frozen         bool
	// wait is what holds the promotion back (the backup's proof of a
	// freeze-gate build, a soak), which break-glass can skip; say prefixes
	// it in the answer to an approval.
	wait, say string
}

func (s *Service) protectedRequest(ctx context.Context, req Request) bool {
	ref, _ := s.StageOf(ctx, req.KindID, req.Kind, req.Namespace, req.Name, req.To)
	return ref.ProtectionOnly()
}

// judge says what making req's promotion would do now. It changes nothing.
func (s *Service) judge(ctx context.Context, req Request) judgement {
	var j judgement
	if req.Mode != ModeFreezeGate && s.protectedRequest(ctx, req) {
		j.planErr = errors.New("GitLab deployment protection is enabled. Cancel the old promotion")
		return j
	}
	if req.Mode == ModeFreezeGate {
		j.plan, j.planErr = s.Plan(ctx, req.KindID, req.Namespace, req.Name, req.From, req.To)
	} else {
		j.plan, j.planErr = s.Exec.PlanVersion(ctx, req.KindID, req.Namespace, req.Name, req.From, req.To, req.Version, req.Digest)
	}
	if j.planErr != nil {
		return j
	}
	plan := j.plan
	plan.FromLabel = req.Shown()
	if req.Mode == ModeFreezeGate {
		// Digest-pinned approval safety: if primary's overwritten tag changed in
		// the registry since this request was created, supersede the request
		// instead of releasing an unapproved build.
		if req.TargetDigest == "" && plan.PendingDigest != "" {
			j.planErr = errors.New("request has no target digest. Cancel and review the current build")
			return j
		}
		if req.TargetDigest != "" {
			if plan.ToDigest == req.TargetDigest {
				j.done = true
				return j
			}
			if plan.PendingDigest != "" && plan.PendingDigest != req.TargetDigest {
				j.moved = fmt.Sprintf("primary tag was overwritten since approval was requested (expected %s, registry now has %s)",
					flux.ShortRevision(req.TargetDigest), flux.ShortRevision(plan.PendingDigest))
				j.movedTo = plan.PendingDigest
				return j
			}
		}
	} else if plan.ToVersion == req.Version && (req.Digest == "" || plan.ToDigest == "" || plan.ToDigest == req.Digest) ||
		req.Digest != "" && plan.ToDigest == req.Digest {
		// Already there: the same version, or the same digest under another tag
		// (an environment tag moved by oci-retag).
		j.done = true
		return j
	}
	g := s.Gate(ctx, plan)
	if g.NothingToRelease() {
		j.done, j.doneWhy = true, nothingToRelease(req.To)
		return j
	}
	if plan.ToFrozen {
		j.frozen = true
		return j
	}
	// A freeze-gate release waits, approved or not, until the backup proves
	// the build and has soaked it: as the controller would release it.
	// Soak is judged while the source still runs the artifact: once it moved
	// on (another version, or the same tag holding another digest), the
	// artifact is the one the approvers approved, and is made.
	j.say = "Approved; "
	switch {
	case g.FreezeGate && !g.Ready():
		j.wait, j.say = g.Blocker(req.Version, req.Shown(), req.From), "Approved; waiting: "
	case !g.FreezeGate && g.Soak() > 0 && g.SourceErr == nil && !g.sourceMoved(req.Version) && !g.SoakMet():
		j.wait = g.SoakStatusLabel(req.Version, req.Shown(), req.From)
	}
	return j
}

// nothingToRelease says why a freeze-gate release into to is not made.
func nothingToRelease(to string) string {
	return "nothing to release: " + to + " already runs the build its tag holds"
}

// ApprovalOutlook says what approving the open request req would do now,
// changing nothing. Both are empty when its promotion would be made at
// once. wait is what it would wait for (the backup's proof, a soak), which
// an admin can skip with break-glass once it is approved; blocked is why it
// would not be made at all, or not yet, which break-glass cannot skip.
func (s *Service) ApprovalOutlook(ctx context.Context, req Request) (wait, blocked string) {
	j := s.judge(ctx, req)
	switch {
	case j.planErr != nil:
		return "", "cannot plan it: " + j.planErr.Error()
	case j.done:
		return "", cmp.Or(j.doneWhy, req.To+" already runs "+req.Shown())
	case j.moved != "":
		return "", fmt.Sprintf("superseded, since the %s tag now holds another build (%s, not the %s requested)",
			req.Version, flux.ShortRevision(j.movedTo), flux.ShortRevision(req.TargetDigest))
	case j.frozen:
		return "", req.To + " is frozen, so it would wait for the freeze to end"
	}
	return j.wait, ""
}

// Promotion triggers, recorded with each deployment.
const (
	TriggerManual   = "manual"
	TriggerApproval = "approval"
	TriggerAuto     = "auto"
	TriggerRollback = "rollback"
)

// Promoted records a promotion that was made in the deployment history,
// starts verifying it, and returns the deployment.
func (s *Service) Promoted(ctx context.Context, plan *promote.Plan, mode, trigger, by string) Deployment {
	d := s.record(ctx, plan, mode, trigger, by, "", "")
	s.startRollout(ctx, d, plan, "")
	return d
}

// record adds a deployment to the history.
func (s *Service) record(ctx context.Context, plan *promote.Plan, mode, trigger, by, requestID, rollbackOf string) Deployment {
	d := Deployment{RequestID: requestID, RollbackOf: rollbackOf,
		KindID: plan.KindID, Kind: plan.Kind, Namespace: plan.Namespace, Name: plan.Name,
		Cluster: plan.ToCluster, Tier: plan.ToTier,
		Version: plan.FromVersion, Digest: plan.FromDigest, PreviousVersion: plan.ToVersion, PreviousDigest: plan.ToDigest,
		Label: labelOf(plan.FromVersion, plan.FromLabel), PreviousLabel: labelOf(plan.ToVersion, plan.ToLabel),
		Mode: cmp.Or(mode, ModeClusterPatch), Trigger: trigger, By: by,
	}
	if d.Mode == ModeFreezeGate {
		// The primary artifact and its proving build can have different
		// digests. Keep the primary pin and the digest it replaced.
		d.Digest = plan.PendingDigest
		d.Commit = plan.PendingCommit
		if d.Digest == "" {
			d.Version, d.Label = cmp.Or(plan.ToVersion, d.Version), ""
		}
	}
	if ref, ok := s.StageOf(ctx, plan.KindID, plan.Kind, plan.Namespace, plan.Name, plan.ToCluster); ok {
		d.Pipeline = ref.Pipeline.Name
	}
	if rollbackOf != "" && d.Digest != "" {
		// A reused tag can point to the failed build. Only recover provenance
		// from the exact digest previously observed for this object.
		d.Commit = ""
		previous, _ := s.History.List(ctx)
		for _, old := range previous {
			if old.Cluster == d.Cluster && old.Object() == d.Object() && old.Digest == d.Digest && old.Commit != "" {
				d.Commit = old.Commit
				break
			}
		}
	}
	d.LeadStart = s.History.FirstSeen(ctx, d.Object(), artifactKey(d.Version, d.Digest))
	if d.LeadStart.IsZero() && d.Digest != "" {
		d.LeadStart = s.History.FirstSeen(ctx, d.Object(), d.Version)
	}
	d, err := s.History.Add(ctx, d)
	if err != nil {
		s.Log.Warn("recording deployment", "object", d.Object(), "cluster", d.Cluster, "err", err)
	}
	return d
}

// Tick expires stale requests and makes approved ones whose gates now allow.
func (s *Service) Tick(ctx context.Context) {
	expired, err := s.Requests.Expire(ctx)
	if err != nil {
		s.Log.Warn("expiring promotion requests", "err", err)
	}
	for _, r := range expired {
		s.audit("fluxcd-ui", nil, r.To, "expire-request", r.Target(), "Request "+r.ID+" for "+r.Version+" expired", audit.StatusOK, nil, r.auditRef())
	}
	all, err := s.Requests.List(ctx)
	if err != nil {
		return
	}
	for _, r := range all {
		if r.Status != RequestApproved {
			continue
		}
		if _, _, err := s.TryExecute(ctx, r); err != nil {
			s.Log.Warn("making approved promotion", "request", r.ID, "err", err)
		}
	}
	_ = s.Requests.Prune(ctx, 30*24*time.Hour)
}
