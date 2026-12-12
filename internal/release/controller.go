package release

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// Event is something the release controller did that people may want to be
// told about (see Service.OnEvent).
type Event struct {
	Type      string // auto-promotion, request, verification-passed, verification-failed, rollback
	Severity  string // info, warning, error
	Title     string
	Text      string
	Cluster   string
	Tier      string
	Kind      string
	Namespace string
	Name      string
	Version   string
	By        string
}

// Event types.
const (
	EventAutoPromotion      = "auto-promotion"
	EventRequest            = "request"
	EventVerificationPassed = "verification-passed"
	EventVerificationFailed = "verification-failed"
	EventRollback           = "rollback"
	EventFreeze             = "freeze"
	EventPromotion          = "promotion"
	EventPromotionFailed    = "promotion-failed"
)

func (s *Service) emit(e Event) {
	if s.OnEvent != nil {
		s.OnEvent(e)
	}
}

// defaultVerify verifies promotions outside any pipeline: they are watched
// and recorded, never rolled back.
var defaultVerify = Verify{
	Timeout:      durationOf(10 * time.Minute),
	HealthyFor:   durationOf(time.Minute),
	FailureGrace: durationOf(2 * time.Minute),
	Rollback:     new(false),
}

// EffectiveHealthyFor is how long a promotion must stay healthy to pass.
func (v Verify) EffectiveHealthyFor() time.Duration {
	return cmp.Or(v.HealthyFor.Duration, defaultVerify.HealthyFor.Duration)
}

// EffectiveTimeout is how long a promotion has to become healthy.
func (v Verify) EffectiveTimeout() time.Duration {
	return cmp.Or(v.Timeout.Duration, defaultVerify.Timeout.Duration)
}

// pipelineBy is who the controller acts as for a pipeline.
func pipelineBy(name string) string { return "pipeline:" + name }

const (
	stageStatusKey       = "release/stage-status"
	stageStatusRefresh   = 5 * time.Second
	leaderStaleThreshold = 45 * time.Second
)

// StageStatus is what the controller last decided about promoting an
// object into a pipeline stage: shown next to the cell in the matrix.
type StageStatus struct {
	Pipeline string    `json:"pipeline,omitempty"`
	Auto     bool      `json:"auto,omitempty"`
	Message  string    `json:"message,omitempty"`
	Time     time.Time `json:"time,omitzero"`
}

type controllerState struct {
	mu            sync.Mutex
	status        map[string]StageStatus // object|cluster
	statusLoaded  time.Time              // follower cache timestamp
	statusChanged bool                   // leader has unsaved status changes
	retryAt       map[string]time.Time   // object|cluster@version@digest: failed auto-promotions back off
	health        map[string]observedHealth
	warned        map[string]bool // object|cluster@version@digest: warned that it cannot be promoted
	headCache     map[string]cachedHead
	manifestCache map[string]promote.OCIManifestMeta
	lastTick      time.Time
	firstTick     time.Time // when this replica began running the controller
}

func stageKey(obj, clusterName string) string { return obj + "|" + clusterName }

// StageStatus returns what the controller last decided for an object's
// stage in clusterName.
func (s *Service) StageStatus(obj, clusterName string) (StageStatus, bool) {
	return s.StageStatusCtx(context.Background(), obj, clusterName)
}

// StageStatusCtx returns what the controller last decided for an object's
// stage in clusterName. Follower replicas load the leader's persisted snapshot
// from State (cached briefly) so the promotions matrix shows live stage notes
// regardless of which replica serves the request.
func (s *Service) StageStatusCtx(ctx context.Context, obj, clusterName string) (StageStatus, bool) {
	s.refreshFollowerStatus(ctx)
	s.ctl.mu.Lock()
	defer s.ctl.mu.Unlock()
	st, ok := s.ctl.status[stageKey(obj, clusterName)]
	return st, ok
}

func (s *Service) refreshFollowerStatus(ctx context.Context) {
	if s.State == nil {
		return
	}
	now := s.now()
	s.ctl.mu.Lock()
	leading := !s.ctl.lastTick.IsZero() && now.Sub(s.ctl.lastTick) < leaderStaleThreshold
	fresh := !s.ctl.statusLoaded.IsZero() && now.Sub(s.ctl.statusLoaded) < stageStatusRefresh
	s.ctl.mu.Unlock()
	if leading || fresh {
		return
	}
	var doc map[string]StageStatus
	_, err := state.GetJSON(ctx, s.State, stageStatusKey, &doc)
	if err != nil && !errors.Is(err, state.ErrNotFound) {
		return
	}
	s.ctl.mu.Lock()
	if s.ctl.lastTick.IsZero() || s.now().Sub(s.ctl.lastTick) >= leaderStaleThreshold {
		if doc == nil {
			doc = map[string]StageStatus{}
		}
		s.ctl.status = doc
		s.ctl.statusLoaded = now
	}
	s.ctl.mu.Unlock()
}

func (s *Service) setStatus(obj, clusterName string, st StageStatus) {
	st.Time = s.now()
	k := stageKey(obj, clusterName)
	s.ctl.mu.Lock()
	defer s.ctl.mu.Unlock()
	if s.ctl.status == nil {
		s.ctl.status = map[string]StageStatus{}
	}
	prev, ok := s.ctl.status[k]
	if !ok || prev.Pipeline != st.Pipeline || prev.Auto != st.Auto || prev.Message != st.Message {
		s.ctl.statusChanged = true
	}
	s.ctl.status[k] = st
}

func (s *Service) saveStageStatus(ctx context.Context) {
	if s.State == nil {
		return
	}
	s.ctl.mu.Lock()
	if !s.ctl.statusChanged {
		s.ctl.mu.Unlock()
		return
	}
	snap := maps.Clone(s.ctl.status)
	s.ctl.mu.Unlock()
	if snap == nil {
		snap = map[string]StageStatus{}
	}
	err := state.UpdateJSON(ctx, s.State, stageStatusKey, func(doc *map[string]StageStatus, _ bool) (bool, error) {
		*doc = snap
		return true, nil
	})
	if err != nil {
		s.Log.Warn("saving stage status", "err", err)
		return
	}
	s.ctl.mu.Lock()
	s.ctl.statusChanged = false
	s.ctl.mu.Unlock()
}

// pruneControllerState evicts deleted objects and expired backoffs so
// long-lived leader pods keep bounded memory.
func (s *Service) pruneControllerState(activeStages, activeObjects, activeCandidates map[string]bool) {
	now := s.now()
	s.ctl.mu.Lock()
	defer s.ctl.mu.Unlock()
	for k := range s.ctl.status {
		if !activeStages[k] {
			delete(s.ctl.status, k)
			s.ctl.statusChanged = true
		}
	}
	for k := range s.ctl.health {
		if !activeObjects[k] {
			delete(s.ctl.health, k)
		}
	}
	for k, until := range s.ctl.retryAt {
		stage, _, _ := strings.Cut(k, "@")
		if !now.Before(until) || !activeStages[stage] {
			delete(s.ctl.retryAt, k)
		}
	}
	for k := range s.ctl.warned {
		if activeCandidates[k] {
			continue
		}
		// Keep suspend-owner warnings for as long as the stage exists so
		// repeated SSA apply + re-hold cycles do not re-emit notifications.
		if stage, rest, ok := strings.Cut(k, "@"); ok && strings.HasPrefix(rest, "suspend-owner@") && activeStages[stage] {
			continue
		}
		delete(s.ctl.warned, k)
	}
}

// Reconcile is one pass of the release controller: it expires and makes
// approved requests, verifies rollouts (rolling failed ones back), and
// promotes versions that passed a stage into the next one where the
// pipeline promotes automatically. Only one replica (the leader) runs it.
func (s *Service) Reconcile(ctx context.Context) {
	s.ctl.mu.Lock()
	if s.ctl.firstTick.IsZero() {
		s.ctl.firstTick = s.now()
	}
	s.ctl.mu.Unlock()
	s.Tick(ctx)
	s.applyFreezeWindows(ctx)
	// From here on each Kustomization and HelmRelease list, and each
	// cluster's freeze, is read once for the whole pass rather than once
	// per source: what changes during the pass is seen on the next one,
	// as with any informer lag.
	ctx = store.WithPassCache(ctx)
	m := promote.BuildMatrix(ctx, s.Clusters, s.Exec.OCIReady(), s.Exec.GitReady())
	s.observe(ctx, m)
	s.verifyRollouts(ctx)
	activeStages := map[string]bool{}
	activeObjects := map[string]bool{}
	activeCandidates := map[string]bool{}
	s.autoPromote(ctx, m, activeStages, activeObjects, activeCandidates)
	s.reconcileFreezeGates(ctx, activeStages, activeObjects, activeCandidates)
	s.pruneControllerState(activeStages, activeObjects, activeCandidates)
	s.saveStageStatus(ctx)
	s.ctl.mu.Lock()
	s.ctl.lastTick = s.now()
	s.ctl.mu.Unlock()
}

// WatchingSince is when this replica began running the controller (zero
// when it is not the leader). What it first saw soon after had no earlier
// observer here unless its records were kept in the cluster.
func (s *Service) WatchingSince() time.Time {
	s.ctl.mu.Lock()
	defer s.ctl.mu.Unlock()
	return s.ctl.firstTick
}

// LastReconcile is when this replica last ran the controller (zero when it
// is not the leader).
func (s *Service) LastReconcile() time.Time {
	s.ctl.mu.Lock()
	defer s.ctl.mu.Unlock()
	return s.ctl.lastTick
}

// observe records when each version was first seen in the fleet.
func (s *Service) observe(ctx context.Context, m *promote.Matrix) {
	seen := map[string][]string{}
	for _, row := range m.Rows {
		for _, c := range row.Cells {
			if c.Present && c.Version != "" {
				seen[row.Key] = append(seen[row.Key], artifactKey(c.Version, c.Digest))
			}
		}
	}
	if err := s.History.ObserveVersions(ctx, seen); err != nil {
		s.Log.Warn("recording versions", "err", err)
	}
}

// startRollout begins verifying a deployment, or records it as succeeded
// when its stage does not verify.
func (s *Service) startRollout(ctx context.Context, d Deployment, plan *promote.Plan, rollbackOf string) {
	v, inPipeline := defaultVerify, false
	if ref, ok := s.StageOf(ctx, d.KindID, d.Kind, d.Namespace, d.Name, d.Cluster); ok {
		v, inPipeline = ref.Stage().Verify, true
	}
	if v.Disabled {
		_ = s.History.Update(ctx, d.ID, func(x *Deployment) {
			x.Result, x.ResultAt, x.Message = ResultSucceeded, s.now().UTC(), "not verified (verification disabled)"
		})
		return
	}
	r := Rollout{
		ID: d.ID, Started: d.Time, RequestID: d.RequestID, Commit: d.Commit,
		KindID: d.KindID, Kind: d.Kind, Namespace: d.Namespace, Name: d.Name,
		Cluster: d.Cluster, Tier: d.Tier, Pipeline: d.Pipeline,
		Version: d.Version, Digest: d.Digest, PreviousVersion: plan.ToVersion, PreviousDigest: plan.ToDigest,
		Label: d.Label, PreviousLabel: labelOf(plan.ToVersion, plan.ToLabel),
		Mode: d.Mode, Trigger: d.Trigger, By: d.By,
		Timeout:      cmp.Or(v.Timeout.Duration, defaultVerify.Timeout.Duration),
		HealthyFor:   cmp.Or(v.HealthyFor.Duration, defaultVerify.HealthyFor.Duration),
		FailureGrace: cmp.Or(v.FailureGrace.Duration, defaultVerify.FailureGrace.Duration),
		// A freeze-gated source rolls back to the digest it ran before
		// (its tag names the failed build), so it needs that digest.
		Rollback: inPipeline && v.RollbackEnabled() && rollbackOf == "" && plan.ToVersion != "" &&
			(d.Mode != ModeFreezeGate || plan.ToDigest != ""),
		RollbackOf: rollbackOf,
		Message:    "waiting for " + d.Cluster + " to apply " + d.Shown(),
	}
	if err := s.Rollouts.Add(ctx, r); err != nil {
		s.Log.Warn("recording rollout", "object", r.Object(), "cluster", r.Cluster, "err", err)
	}
}

// verifyRollouts advances every active rollout.
func (s *Service) verifyRollouts(ctx context.Context) {
	all, err := s.Rollouts.List(ctx)
	if err != nil {
		s.Log.Warn("listing rollouts", "err", err)
		return
	}
	for _, r := range all {
		if r.Active() {
			s.verify(ctx, r)
		}
	}
}

// verify judges one active rollout against the cluster's current state.
func (s *Service) verify(ctx context.Context, r Rollout) {
	now := s.now().UTC()
	cl, ok := s.Clusters.Get(r.Cluster)
	if !ok || cl.Store == nil {
		s.updateRollout(ctx, r.ID, func(x *Rollout) { x.HealthySince = time.Time{}; x.Message = "cluster " + r.Cluster + " unavailable" })
		return
	}
	rs, err := cl.Store.ReleaseStatus(ctx, r.KindID, r.Namespace, r.Name)
	if err != nil {
		if now.After(r.Deadline()) {
			s.fail(ctx, r, "cannot read its status: "+err.Error())
		} else {
			s.updateRollout(ctx, r.ID, func(x *Rollout) { x.HealthySince = time.Time{}; x.Message = "cannot read status: " + err.Error() })
		}
		return
	}

	arrived := rs.Version == r.Version && (r.Digest == "" || rs.Digest == "" || rs.Digest == r.Digest)
	movedOn := false
	if r.Mode == ModeOCIRetag && r.Digest != "" && rs.Digest != "" {
		// The target follows its own tag, which names the artifact now:
		// another artifact than this one and the one before was re-tagged.
		arrived = rs.Digest == r.Digest
		movedOn = !arrived && rs.Digest != r.PreviousDigest
	} else if r.Mode == ModeFreezeGate {
		arrived = false
		switch {
		case r.Digest != "" && rs.Digest != "":
			arrived = rs.Digest == r.Digest
			movedOn = !arrived && rs.Digest != r.PreviousDigest
		case r.Digest == "" && rs.Digest != "":
			arrived = rs.Digest != r.PreviousDigest
		}
	}
	if !arrived {
		running := cmp.Or(rs.Version, "nothing")
		if (r.Mode == ModeOCIRetag || r.Mode == ModeFreezeGate) && rs.Digest != "" {
			running = artifactLabel(running, rs.Digest)
		}
		switch {
		case movedOn,
			r.Mode != ModeFreezeGate && !r.ArrivedAt.IsZero() && rs.Version != r.PreviousVersion,
			r.Mode != ModeFreezeGate && r.ArrivedAt.IsZero() && rs.Version != r.PreviousVersion && promote.CompareVersions(rs.Version, r.Version) > 0:
			// Someone moved the cluster on to another version.
			s.finish(ctx, r, PhaseSuperseded, ResultSuperseded, r.Cluster+" moved on to "+running+" before verification ended")
		case now.After(r.Deadline()):
			if r.Mode == ModeGitPR && r.ArrivedAt.IsZero() {
				s.finish(ctx, r, PhaseSuperseded, ResultSuperseded, "the promotion pull request was not merged within "+FormatDuration(gitPRMergeWindow))
				return
			}
			s.fail(ctx, r, fmt.Sprintf("%s did not apply %s within %s (it runs %s)", r.Cluster, r.Shown(), FormatDuration(r.Timeout), running))
		default:
			why := fmt.Sprintf("waiting for %s to apply %s (it runs %s)", r.Cluster, r.Shown(), running)
			if r.Mode == ModeGitPR {
				why = "waiting for the promotion pull request to be merged and applied"
			}
			s.updateRollout(ctx, r.ID, func(x *Rollout) { x.HealthySince = time.Time{}; x.Applied = 0; x.Message = why })
		}
		return
	}

	before := r
	if r.ArrivedAt.IsZero() {
		r.ArrivedAt = now
	}
	r.Applied, r.Consumers = rs.Applied, rs.Consumers
	if rs.InventoryError != "" && r.InventoryError == "" {
		r.InventoryError = rs.InventoryError
	}
	r.HealthySince = time.Time{}
	if rs.Healthy() {
		r.HealthySince = rs.HealthySince().UTC()
		if r.HealthySince.Before(r.Started) {
			r.HealthySince = r.Started
		}
	}
	// Persist only changed observations. Preserve the first inventory
	// error through retries, including when a timeout is the final result.
	if before != r {
		s.updateRollout(ctx, r.ID, func(x *Rollout) {
			x.ArrivedAt, x.Applied, x.Consumers = r.ArrivedAt, r.Applied, r.Consumers
			x.HealthySince, x.InventoryError = r.HealthySince, r.InventoryError
		})
	}
	switch {
	case rs.Healthy():
		healthy := now.Sub(r.HealthySince)
		if healthy >= r.HealthyFor {
			s.finish(ctx, r, PhaseSucceeded, ResultSucceeded, fmt.Sprintf("%s healthy in %s for %s", r.Shown(), r.Cluster, FormatDuration(healthy)))
			return
		}
		s.updateRollout(ctx, r.ID, func(x *Rollout) {
			x.FailingSince = time.Time{}
			x.Message = fmt.Sprintf("healthy for %s of %s", FormatDuration(healthy), FormatDuration(r.HealthyFor))
		})
	case rs.Failed():
		failing := r.FailingSince
		if failing.IsZero() {
			failing = now
		}
		if now.Sub(failing) >= r.FailureGrace || now.After(r.Deadline()) {
			s.fail(ctx, r, rs.Summary())
			return
		}
		s.updateRollout(ctx, r.ID, func(x *Rollout) {
			x.FailingSince = failing
			x.Message = fmt.Sprintf("failing for %s (grace %s): %s", FormatDuration(now.Sub(failing)), FormatDuration(r.FailureGrace), rs.Summary())
		})
	default:
		if now.After(r.Deadline()) {
			s.fail(ctx, r, fmt.Sprintf("not healthy within %s: %s", FormatDuration(r.Timeout), rs.Summary()))
			return
		}
		s.updateRollout(ctx, r.ID, func(x *Rollout) {
			x.FailingSince = time.Time{}
			x.Message = "rolling out: " + rs.Summary()
		})
	}
}

func (s *Service) updateRollout(ctx context.Context, id string, fn func(*Rollout)) {
	if err := s.Rollouts.Update(ctx, id, fn); err != nil {
		s.Log.Warn("updating rollout", "id", id, "err", err)
	}
}

func (r Rollout) auditRef() audit.ReleaseRef {
	return audit.ReleaseRef{RequestID: r.RequestID, ReleaseID: r.ID, Commit: r.Commit}
}

// finish ends a rollout that did not fail.
func (s *Service) finish(ctx context.Context, r Rollout, phase, result, msg string) {
	now := s.now().UTC()
	s.updateRollout(ctx, r.ID, func(x *Rollout) { x.Phase, x.Message, x.Finished = phase, msg, now })
	_ = s.History.Update(ctx, r.ID, func(d *Deployment) {
		if d.Result == ResultPending {
			d.Result, d.ResultAt, d.Message = result, now, msg
		}
	})
	if phase != PhaseSucceeded {
		return
	}
	// The service is restored: earlier failed deployments of the object
	// in this cluster recovered now.
	if ds, err := s.History.List(ctx); err == nil {
		for _, d := range ds {
			if d.Object() == r.Object() && d.Cluster == r.Cluster && d.Failed() && d.RestoredAt.IsZero() && d.ID != r.ID && !d.Time.After(r.Started) {
				_ = s.History.Update(ctx, d.ID, func(x *Deployment) { x.RestoredAt = now })
			}
		}
	}
	what := "Verified"
	if r.RollbackOf != "" {
		what = "Verified rollback:"
		// A successful patch only starts recovery. Report the parent as
		// rolled back once its replacement passed the full health check.
		s.updateRollout(ctx, r.RollbackOf, func(x *Rollout) {
			x.Phase = PhaseRolledBack
			x.Message += ". Verified rollback to " + r.Shown()
		})
		_ = s.History.Update(ctx, r.RollbackOf, func(d *Deployment) {
			d.Result, d.RestoredAt = ResultRolledBack, now
			d.Message += ". Verified rollback to " + r.Shown()
		})
	}
	s.audit("fluxcd-ui", nil, r.Cluster, "verify", r.Target(), fmt.Sprintf("%s %s", what, msg), audit.StatusOK, nil, r.auditRef())
	s.emit(Event{
		Type: EventVerificationPassed, Severity: "info",
		Title: fmt.Sprintf("%s %s verified in %s", r.Name, r.Shown(), r.Cluster), Text: msg,
		Cluster: r.Cluster, Tier: r.Tier, Kind: r.Kind, Namespace: r.Namespace, Name: r.Name, Version: r.Version, By: r.By,
	})
}

// fail ends a rollout that failed verification: the version is blocked
// from automatic promotion and, where the stage says so, rolled back.
func (s *Service) fail(ctx context.Context, r Rollout, why string) {
	now := s.now().UTC()
	if r.InventoryError != "" && !strings.Contains(why, r.InventoryError) {
		why += ". Observed during rollout: " + r.InventoryError
	}
	if err := s.Rollouts.Block(ctx, r.Object(), Block{Version: r.Version, Digest: r.Digest, Label: r.Label, Cluster: r.Cluster, Reason: why}); err != nil {
		s.Log.Warn("blocking version", "object", r.Object(), "version", r.Version, "err", err)
	}
	msg := fmt.Sprintf("%s failed verification in %s: %s", r.Shown(), r.Cluster, why)
	s.audit("fluxcd-ui", nil, r.Cluster, "verify", r.Target(), msg, audit.StatusError, nil, r.auditRef())
	s.emit(Event{
		Type: EventVerificationFailed, Severity: "error",
		Title: fmt.Sprintf("%s %s failed verification in %s", r.Name, r.Shown(), r.Cluster), Text: why,
		Cluster: r.Cluster, Tier: r.Tier, Kind: r.Kind, Namespace: r.Namespace, Name: r.Name, Version: r.Version, By: r.By,
	})

	phase, result := PhaseFailed, ResultFailed
	if r.Rollback {
		if detail, err := s.rollback(ctx, r); err != nil {
			msg += "; rollback to " + r.PreviousShown() + " failed: " + err.Error()
		} else {
			msg += "; requested rollback to " + r.PreviousShown() + ": " + detail
		}
	}
	s.updateRollout(ctx, r.ID, func(x *Rollout) { x.Phase, x.Message, x.Finished = phase, msg, now })
	_ = s.History.Update(ctx, r.ID, func(d *Deployment) { d.Result, d.ResultAt, d.Message = result, now, msg })
}

// rollback restores the version a cluster ran before r.
func (s *Service) rollback(ctx context.Context, r Rollout) (string, error) {
	by := "fluxcd-ui (rollback of " + r.Shown() + ")"
	mode := r.Mode
	var plan *promote.Plan
	var detail string
	var err error
	if mode == ModeFreezeGate {
		plan, detail, err = s.rollbackGate(ctx, r, by)
	} else {
		plan, err = s.Exec.PlanVersion(ctx, r.KindID, r.Namespace, r.Name, r.Cluster, r.Cluster, r.PreviousVersion, r.PreviousDigest)
		if err != nil {
			return "", err
		}
		plan.FromLabel = r.PreviousShown()
		if mode == ModeGitPR && plan.GitRepo == "" {
			mode = ModeClusterPatch
		}
		// A rollback restores service, so it is made even in a freeze.
		detail, err = s.Exec.Execute(ctx, plan, mode, by, true)
	}
	if err != nil {
		s.audit("fluxcd-ui", nil, r.Cluster, "rollback", r.Target(), r.Shown()+" -> "+r.PreviousShown(), audit.StatusError, err, r.auditRef())
		return "", err
	}
	d := s.record(ctx, plan, mode, TriggerRollback, by, r.RequestID, r.ID)
	s.audit("fluxcd-ui", nil, r.Cluster, "rollback", r.Target(), r.Shown()+" -> "+r.PreviousShown()+": "+detail, audit.StatusOK, nil, d.AuditRef())
	s.emit(Event{
		Type: EventRollback, Severity: "warning",
		Title: fmt.Sprintf("Requested rollback of %s to %s in %s", r.Name, r.PreviousShown(), r.Cluster), Text: detail,
		Cluster: r.Cluster, Tier: r.Tier, Kind: r.Kind, Namespace: r.Namespace, Name: r.Name, Version: r.PreviousVersion, By: by,
	})

	s.startRollout(ctx, d, plan, r.ID)
	return detail, nil
}

// rollbackGate restores the build a freeze-gated OCIRepository ran before
// the one that failed. Its tag names the failed build now, so the build
// before it is pinned by digest (spec.ref.digest, which source-controller
// fetches in place of the tag); the gate opens to fetch it once and holds
// again, as for a release. The pin stays until the next release, which
// follows the tag again. The registry must still serve the build that lost
// its tag: one that deletes untagged manifests leaves nothing to fetch, and
// the gate holds on the failed build when the fetch times out.
func (s *Service) rollbackGate(ctx context.Context, r Rollout, by string) (*promote.Plan, string, error) {
	if r.PreviousDigest == "" {
		return nil, "", errors.New("the build before is not known by digest")
	}
	cl, ok := s.Clusters.Get(r.Cluster)
	if !ok || cl.Store == nil {
		return nil, "", fmt.Errorf("cluster %q unavailable", r.Cluster)
	}
	info, err := cl.Store.OCIRepo(ctx, r.Namespace, r.Name)
	if err != nil {
		return nil, "", err
	}
	fetch := 2 * time.Minute
	if ref, ok := s.StageOf(ctx, r.KindID, r.Kind, r.Namespace, r.Name, r.Cluster); ok {
		fetch = cmp.Or(ref.Stage().FreezeGate.FetchTimeout.Duration, fetch)
	}
	now := s.now().UTC()
	hold := &store.GateHoldState{
		State:          store.GateStateReleasing,
		PreviousDigest: info.Digest,
		TargetDigest:   r.PreviousDigest,
		StartedAt:      now,
		Deadline:       now.Add(fetch),
		By:             by,
	}
	if h := info.GateHold; h != nil {
		hold.Pipeline, hold.SourceCluster, hold.SourceObject = h.Pipeline, h.SourceCluster, h.SourceObject
	}
	// A rollback restores service, so it is made even in a freeze.
	if err := cl.Store.SetGateHoldPinned(ctx, info, hold, false, r.PreviousDigest); err != nil {
		return nil, "", fmt.Errorf("opening the gate: %w", err)
	}
	ref := store.ObjectRef{Kind: r.Kind, Namespace: r.Namespace, Name: r.Name}
	_ = cl.Store.RequestReconcile(ctx, []store.ObjectRef{ref})
	plan := &promote.Plan{
		KindID: r.KindID, Kind: r.Kind, Namespace: r.Namespace, Name: r.Name,
		FromCluster: r.Cluster, ToCluster: r.Cluster, ToTier: r.Tier,
		FromVersion: r.PreviousVersion, FromDigest: r.PreviousDigest, FromLabel: r.PreviousShown(),
		ToVersion: r.Version, ToDigest: r.Digest, ToLabel: r.Shown(),
		PendingDigest: r.PreviousDigest,
	}
	detail := fmt.Sprintf("Pinned %s in %s to %s and opened the gate to fetch it (it re-holds once fetched; the next release removes the pin)",
		ref, r.Cluster, flux.ShortRevision(r.PreviousDigest))
	return plan, detail, nil
}

// autoPromote promotes every version that passed a pipeline stage into the
// next stage that promotes automatically, or requests the promotion where
// that stage needs approval.
func (s *Service) autoPromote(ctx context.Context, m *promote.Matrix, activeStages, activeObjects, activeCandidates map[string]bool) {
	if len(s.Policy.Pipelines) == 0 {
		return
	}
	rollouts, err := s.Rollouts.List(ctx)
	if err != nil {
		return
	}
	deployments, err := s.History.List(ctx)
	if err != nil {
		return
	}
	requests, err := s.Requests.List(ctx)
	if err != nil {
		return
	}
	for _, row := range m.Rows {
		cells := map[string]promote.Cell{}
		for _, c := range row.Cells {
			if c.Present {
				cells[c.Cluster] = c
				activeObjects[stageKey(row.Key, c.Cluster)] = true
			}
		}
		for _, target := range row.Cells {
			if !target.Present {
				continue
			}
			ann := s.annotations(ctx, row.KindID, row.Namespace, row.Name, target.Cluster)
			ref, ok := s.Policy.Lookup(row.KindID, row.Kind, row.Namespace, row.Name, target.Cluster, ann)
			if !ok || ref.Index == 0 {
				continue
			}
			stage := ref.Stage()
			if stage.Mode == ModeFreezeGate {
				// Freeze-gate stages are reconciled by reconcileFreezeGates.
				continue
			}
			auto := stage.AutoPromote
			if v, err := strconv.ParseBool(strings.TrimSpace(ann[AnnotationAutoPromote])); err == nil {
				auto = v
			}
			if !auto {
				continue
			}
			activeStages[stageKey(row.Key, target.Cluster)] = true
			// The source is the nearest earlier stage that runs the object.
			var src promote.Cell
			var srcStage Stage
			for j := ref.Index - 1; j >= 0; j-- {
				if c, ok := cells[ref.Pipeline.Stages[j].Cluster]; ok {
					src, srcStage = c, ref.Pipeline.Stages[j]
					break
				}
			}
			if !src.Present || src.Version == "" || promote.ClassifyBump(target.Version, src.Version, target.Digest, src.Digest) == "" {
				s.setStatus(row.Key, target.Cluster, StageStatus{Pipeline: ref.Pipeline.Name, Auto: true, Message: "up to date"})
				continue
			}
			if target.Frozen && cluster.FreezeExempt(ann) {
				target.Frozen = false
			}
			activeCandidates[row.Key+"|"+target.Cluster+"@"+src.Version+"@"+src.Digest] = true
			c := candidate{row: row, ref: ref, stage: stage, srcStage: srcStage, src: src, target: target}
			msg := s.autoPromoteOne(ctx, c, rollouts, deployments, requests)
			s.setStatus(row.Key, target.Cluster, StageStatus{Pipeline: ref.Pipeline.Name, Auto: true, Message: msg})
		}
	}
}

type candidate struct {
	row         promote.MatrixRow
	ref         StageRef
	stage       Stage
	srcStage    Stage
	src, target promote.Cell
}

// autoPromoteOne promotes (or requests) one candidate when every gate
// allows, and returns what it did or waits for.
func (s *Service) autoPromoteOne(ctx context.Context, c candidate, rollouts []Rollout, deployments []Deployment, requests []Request) string {
	obj, version, digest, pipeline := c.row.Key, c.src.Version, c.src.Digest, c.ref.Pipeline.Name
	shown := cmp.Or(c.src.Label, version) // what people read: see promote.DisplayVersion
	by := pipelineBy(pipeline)

	if b, blocked := s.Rollouts.BlockedVersion(ctx, obj, version, digest); blocked {
		return fmt.Sprintf("%s is blocked: it failed verification in %s (%s)", shown, b.Cluster, b.Reason)
	}
	for _, r := range rollouts {
		if r.Active() && r.Object() == obj && (r.Cluster == c.src.Cluster || r.Cluster == c.target.Cluster) {
			return fmt.Sprintf("waiting for the rollout of %s in %s to be verified", r.Shown(), r.Cluster)
		}
	}
	// An artifact is promoted automatically once: after a rollback or a
	// manual change, people decide. A tag pushed again with a new digest
	// is a new artifact and goes through the pipeline again.
	for _, d := range deployments {
		if d.Object() == obj && d.Cluster == c.target.Cluster && sameArtifact(d.Version, d.Digest, version, digest) && d.Trigger == TriggerAuto {
			return fmt.Sprintf("%s was already promoted automatically (%s)", shown, d.Time.Format(time.RFC3339))
		}
	}
	if c.target.Frozen {
		return fmt.Sprintf("%s is frozen; %s waits for the freeze to end", c.target.Cluster, shown)
	}

	// Passing a stage: healthy in the source for the stage's soak, and at
	// least as long as the source stage's own verification asks.
	need := c.stage.Soak.Duration
	if !c.srcStage.Verify.Disabled {
		need = max(need, cmp.Or(c.srcStage.Verify.HealthyFor.Duration, defaultVerify.HealthyFor.Duration))
	}
	rs, healthy, err := s.sourceHealth(ctx, c.row.KindID, c.row.Namespace, c.row.Name, c.src.Cluster, version, digest)
	switch {
	case err != nil:
		return fmt.Sprintf("cannot judge %s in %s: %v", shown, c.src.Cluster, err)
	case !rs.Healthy():
		return fmt.Sprintf("%s is not healthy in %s: %s", shown, c.src.Cluster, rs.Summary())
	case healthy < need:
		return fmt.Sprintf("soaking: %s healthy in %s for %s of %s", shown, c.src.Cluster, FormatDuration(healthy), FormatDuration(need))
	}

	key := obj + "|" + c.target.Cluster + "@" + version + "@" + digest
	s.ctl.mu.Lock()
	retry := s.ctl.retryAt[key]
	s.ctl.mu.Unlock()
	if s.now().Before(retry) {
		return "retrying at " + retry.Format(time.Kitchen)
	}

	plan, err := s.Exec.PlanVersion(ctx, c.row.KindID, c.row.Namespace, c.row.Name, c.src.Cluster, c.target.Cluster, version, digest)
	if err != nil {
		return s.backoff(key, "cannot plan: "+err.Error())
	}
	if promote.ClassifyBump(plan.ToVersion, version, plan.ToDigest, digest) == "" {
		return "up to date"
	}

	mode := cmp.Or(c.stage.Mode, ModeClusterPatch)
	if mode == ModeClusterPatch {
		if err := s.Exec.CheckDirectPatch(ctx, plan); err != nil {
			s.warnOnce(key, Event{
				Type: EventPromotionFailed, Severity: "warning",
				Title:   fmt.Sprintf("%s %s cannot be promoted to %s by a direct patch", c.row.Name, shown, c.target.Cluster),
				Text:    err.Error(),
				Cluster: c.target.Cluster, Tier: c.target.Tier, Kind: c.row.Kind, Namespace: c.row.Namespace, Name: c.row.Name, Version: shown, By: by,
			})
			return "cannot promote by a direct patch: " + err.Error()
		}
	}

	if c.stage.Approval.Required {
		for _, r := range requests {
			if r.KindID == c.row.KindID && r.Namespace == c.row.Namespace && r.Name == c.row.Name && r.To == c.target.Cluster && sameArtifact(r.Version, r.Digest, version, digest) {
				return fmt.Sprintf("promotion of %s requested (%s)", shown, r.Status)
			}
		}
		g := s.Gate(ctx, plan)
		req, created, err := s.Request(ctx, plan, c.stage.Mode, g, authz.Identity{User: by}, by)
		if err != nil {
			return s.backoff(key, "cannot request the promotion: "+err.Error())
		}
		if created {
			s.emit(Event{
				Type: EventRequest, Severity: "info",
				Title:   fmt.Sprintf("%s %s passed %s and awaits approval for %s", c.row.Name, shown, c.src.Cluster, c.target.Cluster),
				Text:    fmt.Sprintf("Request %s needs %d approval(s)%s.", req.ID, req.MinApprovals, groupsNote(req.Groups)),
				Cluster: c.target.Cluster, Tier: c.target.Tier, Kind: c.row.Kind, Namespace: c.row.Namespace, Name: c.row.Name, Version: shown, By: by,
			})
		}
		return fmt.Sprintf("promotion of %s requested (%s)", shown, req.Status)
	}

	detail, err := s.Exec.Execute(ctx, plan, mode, by, false)
	if err != nil {
		s.audit(by, nil, c.target.Cluster, "auto-promote", c.row.Kind+" "+c.row.Namespace+"/"+c.row.Name, fmt.Sprintf("%s -> %s from %s", cmp.Or(plan.ToLabel, "none"), shown, c.src.Cluster), audit.StatusError, err)
		return s.backoff(key, "promotion failed: "+err.Error())
	}
	d := s.Promoted(ctx, plan, mode, TriggerAuto, by)
	s.audit(by, nil, c.target.Cluster, "auto-promote", c.row.Kind+" "+c.row.Namespace+"/"+c.row.Name,
		fmt.Sprintf("%s -> %s: passed %s (healthy %s): %s", cmp.Or(plan.ToLabel, "none"), shown, c.src.Cluster, FormatDuration(healthy), detail), audit.StatusOK, nil, d.AuditRef())
	s.emit(Event{
		Type: EventAutoPromotion, Severity: "info",
		Title:   fmt.Sprintf("Promoted %s %s to %s", c.row.Name, shown, c.target.Cluster),
		Text:    fmt.Sprintf("%s passed %s (healthy for %s). %s", shown, c.src.Cluster, FormatDuration(healthy), detail),
		Cluster: c.target.Cluster, Tier: c.target.Tier, Kind: c.row.Kind, Namespace: c.row.Namespace, Name: c.row.Name, Version: shown, By: by,
	})

	return fmt.Sprintf("promoted %s from %s", shown, c.src.Cluster)
}

// backoff delays the next automatic attempt at key and returns why.
func (s *Service) backoff(key, why string) string {
	s.ctl.mu.Lock()
	defer s.ctl.mu.Unlock()
	if s.ctl.retryAt == nil {
		s.ctl.retryAt = map[string]time.Time{}
	}
	s.ctl.retryAt[key] = s.now().Add(5 * time.Minute)
	s.Log.Warn("automatic promotion", "target", key, "err", why)
	return why
}

func durationOf(d time.Duration) metav1.Duration { return metav1.Duration{Duration: d} }

// sameArtifact reports whether two version/digest pairs name the same
// artifact. An unknown digest on either side compares the versions alone.
func sameArtifact(v1, d1, v2, d2 string) bool {
	return v1 == v2 && (d1 == "" || d2 == "" || d1 == d2)
}

// artifactKey identifies an artifact in the version history: a tag pushed
// again is a new change with its own lead time.
func artifactKey(version, digest string) string {
	if digest == "" {
		return version
	}
	return version + "@" + digest
}

// warnOnce emits an event the first time key is warned about.
func (s *Service) warnOnce(key string, e Event) {
	s.ctl.mu.Lock()
	if s.ctl.warned == nil {
		s.ctl.warned = map[string]bool{}
	}
	seen := s.ctl.warned[key]
	s.ctl.warned[key] = true
	s.ctl.mu.Unlock()
	if !seen {
		s.Log.Warn(e.Title, "reason", e.Text)
		s.emit(e)
	}
}
