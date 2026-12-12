package release

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/state"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

const (
	freezeGateKey    = "release/freeze-gate"
	headCacheTTL     = 30 * time.Second
	maxManifestCache = 500
)

type cachedHead struct {
	meta    promote.OCIManifestMeta
	fetched time.Time
}

// gateRecord persists per-object freeze-gate observations across leader
// handovers and restarts.
type gateRecord struct {
	LastReleasedBackupDigest  string    `json:"lastReleasedBackupDigest,omitempty"`
	LastReleasedPrimaryDigest string    `json:"lastReleasedPrimaryDigest,omitempty"`
	LastReleasedAt            time.Time `json:"lastReleasedAt,omitzero"`
	ObservedPrimaryDigest     string    `json:"observedPrimaryDigest,omitempty"`
	ObservedPrimaryAt         time.Time `json:"observedPrimaryAt,omitzero"`
}

// Plan previews promoting an object from one cluster to another. For stages
// with mode: freeze-gate, it pairs the target OCIRepository with its backup
// OCIRepository (applying freezeGate name suffix mapping), queries OCI HEAD
// when configured, and produces a freeze-gate release plan (even if the backup
// cluster is offline, allowing audited break-glass release).
func (s *Service) Plan(ctx context.Context, kindID, ns, name, from, to string) (*promote.Plan, error) {
	if kindID == "ocirepositories" {
		ref, ok := s.StageOf(ctx, kindID, sourcev1.OCIRepositoryKind, ns, name, to)
		if ref.ProtectionOnly() && ref.Index == 0 {
			return nil, errors.New("deploy to the proving cluster through GitLab")
		}
		if ok && ref.Stage().Mode == ModeFreezeGate {
			plan, err := s.planFreezeGate(ctx, ref, ns, name, from, to)
			if ref.ProtectionOnly() || !errors.Is(err, errNoGateTag) {
				return plan, err
			}
		}
	}
	return s.Exec.Plan(ctx, kindID, ns, name, from, to)
}

// errNoGateTag: the OCIRepository follows no tag (a semver range, a digest
// or nothing), so there is no tag to watch in the registry and freeze-gate
// leaves it alone.
var errNoGateTag = errors.New("follows no tag, so freeze-gate does not hold it")

func (s *Service) planFreezeGate(ctx context.Context, ref StageRef, ns, name, from, to string) (*promote.Plan, error) {
	stage := ref.Stage()
	toCl, ok := s.Clusters.Get(to)
	if !ok || toCl.Store == nil {
		return nil, fmt.Errorf("target cluster %q unavailable", to)
	}
	toInfo, err := toCl.Store.OCIRepo(ctx, ns, name)
	if err != nil {
		return nil, fmt.Errorf("reading target OCIRepository %s/%s in %s: %w", ns, name, to, err)
	}
	if toInfo.Tag == "" {
		return nil, fmt.Errorf("OCIRepository %s/%s in %s %w", ns, name, to, errNoGateTag)
	}
	if ref.ProtectionOnly() {
		if from != "" && from != ref.Pipeline.ProvingCluster {
			return nil, fmt.Errorf("only %s can prove this deployment", ref.Pipeline.ProvingCluster)
		}
		from = ref.Pipeline.ProvingCluster
	} else if from == "" && ref.Index > 0 {
		from = ref.Pipeline.Stages[ref.Index-1].Cluster
	}
	srcName := stage.SourceName(name)
	fromVer, fromDig := cmp.Or(toInfo.Version, toInfo.Tag), ""
	if fromCl, ok := s.Clusters.Get(from); ok && fromCl.Store != nil && fromCl.Store.CheckWatchHealth(ctx) == nil {
		if srcInfo, err := fromCl.Store.OCIRepo(ctx, ns, srcName); err == nil {
			fromVer = cmp.Or(srcInfo.Version, srcInfo.Tag, fromVer)
			fromDig = srcInfo.Digest
		}
	}

	var pendingDigest, pendingCommit string
	if head, err := s.headPrimary(ctx, toInfo.URL, toInfo.Tag, toInfo.Digest, true); err == nil && head.Digest != "" && head.Digest != toInfo.Digest {
		pendingDigest, pendingCommit = head.Digest, head.Revision
		// The build to release is the primary's own tag: with per-env tags
		// (<ver>-<env>) the backup's tag would misname it.
		fromVer = toInfo.Tag
	}

	fromLabel := fromVer
	if pendingDigest != "" {
		fromLabel = artifactLabel(fromVer, pendingDigest)
	} else if fromDig != "" {
		fromLabel = artifactLabel(fromVer, fromDig)
	}
	toLabel := artifactLabel(cmp.Or(toInfo.Version, toInfo.Tag, "none"), toInfo.Digest)

	yamlNote := fmt.Sprintf(`# Freeze-gate release for OCIRepository %s/%s in %s:
# 1. Resume spec.suspend: false (annotation gate-hold state -> releasing)
# 2. Request immediate reconcile of %s:%s
# 3. Re-suspend spec.suspend: true as soon as the new artifact digest is fetched
apiVersion: source.toolkit.fluxcd.io/v1
kind: OCIRepository
metadata:
  name: %s
  namespace: %s
  annotations:
    %s: '{"state":"releasing"}'
spec:
  url: %s
  suspend: false # temporarily resumed for one fetch, then re-held
`, ns, name, to, cmp.Or(toInfo.URL, "oci://..."), toInfo.Tag, name, ns, store.GateHoldAnnotation, toInfo.URL)
	if pendingDigest != "" {
		yamlNote += fmt.Sprintf("  ref:\n    tag: %q\n    digest: %q # removed when the source is held again\n", toInfo.Tag, pendingDigest)
	}

	return &promote.Plan{
		KindID:           "ocirepositories",
		Kind:             sourcev1.OCIRepositoryKind,
		Namespace:        ns,
		Name:             name,
		FromCluster:      from,
		ToCluster:        to,
		ToTier:           toCl.Config.Tier,
		ToFrozen:         s.freezeOf(ctx, to).Covers(ns) && !cluster.FreezeExempt(toInfo.Annotations),
		OCIURL:           toInfo.URL,
		FromVersion:      fromVer,
		FromDigest:       fromDig,
		ToVersion:        toInfo.Version,
		ToDigest:         toInfo.Digest,
		FromLabel:        fromLabel,
		ToLabel:          toLabel,
		BumpType:         "digest",
		ProposedYAML:     yamlNote,
		AvailableModes:   []string{ModeFreezeGate},
		SourceObjectName: srcName,
		PendingDigest:    pendingDigest,
		PendingCommit:    pendingCommit,
		FetchTimeout:     cmp.Or(stage.FreezeGate.FetchTimeout.Duration, 2*time.Minute),
	}, nil
}

// InvalidateHeadCache clears cached OCI registry HEAD results so the next
// evaluation observes freshly pushed manifests immediately.
func (s *Service) InvalidateHeadCache() {
	if s == nil {
		return
	}
	s.ctl.mu.Lock()
	clear(s.ctl.headCache)
	s.ctl.mu.Unlock()
}

// headPrimary queries the OCI registry for the latest manifest digest of
// ociURL:tag using a lightweight HEAD request (cached briefly unless fresh).
// When the digest differs from currentDigest, it also inspects the tiny
// manifest JSON (cached immutably by digest) to read
// org.opencontainers.image.revision and org.opencontainers.image.created.
func (s *Service) headPrimary(ctx context.Context, ociURL, tag, currentDigest string, fresh bool) (promote.OCIManifestMeta, error) {
	if !s.Exec.OCIReady() || ociURL == "" {
		return promote.OCIManifestMeta{}, errors.New("OCI registry client not configured")
	}
	if tag == "" {
		return promote.OCIManifestMeta{}, errNoGateTag
	}
	cacheKey := ociURL + ":" + tag
	now := s.now()
	var head promote.OCIManifestMeta
	hit := false
	if !fresh {
		s.ctl.mu.Lock()
		if c, ok := s.ctl.headCache[cacheKey]; ok && now.Sub(c.fetched) < headCacheTTL {
			head, hit = c.meta, true
		}
		s.ctl.mu.Unlock()
	}
	if !hit {
		var err error
		head, err = s.Exec.OCI.HeadManifest(ctx, ociURL, tag)
		if err != nil {
			return promote.OCIManifestMeta{}, err
		}
		s.ctl.mu.Lock()
		if s.ctl.headCache == nil {
			s.ctl.headCache = map[string]cachedHead{}
		}
		s.ctl.headCache[cacheKey] = cachedHead{meta: head, fetched: now}
		s.ctl.mu.Unlock()
	}

	if head.Digest != "" && head.Digest != currentDigest && head.Revision == "" && head.Created.IsZero() {
		digKey := ociURL + "@" + head.Digest
		s.ctl.mu.Lock()
		inspected, ok := s.ctl.manifestCache[digKey]
		s.ctl.mu.Unlock()
		if !ok {
			if m, err := s.Exec.OCI.InspectManifest(ctx, ociURL, head.Digest); err == nil {
				inspected = m
				s.ctl.mu.Lock()
				if s.ctl.manifestCache == nil {
					s.ctl.manifestCache = map[string]promote.OCIManifestMeta{}
				}
				if len(s.ctl.manifestCache) >= maxManifestCache {
					clear(s.ctl.manifestCache)
				}
				s.ctl.manifestCache[digKey] = m
				s.ctl.mu.Unlock()
			}
		}
		if inspected.Revision != "" {
			head.Revision = inspected.Revision
		}
		if !inspected.Created.IsZero() {
			head.Created = inspected.Created
		}
	}
	return head, nil
}

func (s *Service) loadGateRecords(ctx context.Context) map[string]gateRecord {
	var doc map[string]gateRecord
	if s.State != nil {
		if _, err := state.GetJSON(ctx, s.State, freezeGateKey, &doc); err != nil && !errors.Is(err, state.ErrNotFound) {
			s.Log.Warn("reading freeze-gate state", "err", err)
		}
	}
	if doc == nil {
		doc = map[string]gateRecord{}
	}
	return doc
}

// GatePending is the build the controller last saw waiting in the registry
// for the held OCIRepository objKey ("kindID/ns/name") in clusterName, and
// when it first saw it: the gate dates a build with no build time by that.
func (s *Service) GatePending(ctx context.Context, objKey, clusterName string) (digest string, since time.Time) {
	rec := s.loadGateRecords(ctx)[stageKey(objKey, clusterName)]
	return rec.ObservedPrimaryDigest, rec.ObservedPrimaryAt
}

func (s *Service) updateGateRecord(ctx context.Context, key string, fn func(*gateRecord)) {
	if s.State == nil {
		return
	}
	err := state.UpdateJSON(ctx, s.State, freezeGateKey, func(doc *map[string]gateRecord, _ bool) (bool, error) {
		if *doc == nil {
			*doc = map[string]gateRecord{}
		}
		cur := (*doc)[key]
		next := cur
		fn(&next)
		if next == cur {
			return false, nil
		}
		(*doc)[key] = next
		return true, nil
	})
	if err != nil {
		s.Log.Warn("updating freeze-gate state", "key", key, "err", err)
	}
}

// reconcileFreezeGates runs on the leader during Reconcile():
//  1. Completes any in-flight "releasing" OCIRepositories (re-holding them as
//     soon as source-controller pulls the new digest, or on timeout).
//  2. Auto-enrolls OCIRepositories in mode: freeze-gate stages into the "held"
//     state (spec.suspend: true + gate-hold annotation).
//  3. Detects pending builds via OCI HEAD (requires registry access), checks
//     backup soak/health + commit/skew correlation, and releases or requests
//     approval.
func (s *Service) reconcileFreezeGates(ctx context.Context, activeStages, activeObjects, activeCandidates map[string]bool) {
	if len(s.Policy.Pipelines) == 0 {
		return
	}
	// Check whether any pipeline has a freeze-gate stage before doing work.
	hasGate := false
	for _, pl := range s.Policy.Pipelines {
		for i, st := range pl.Stages {
			if i > 0 && st.Mode == ModeFreezeGate {
				hasGate = true
				break
			}
		}
	}
	if !hasGate {
		return
	}

	rollouts, _ := s.Rollouts.List(ctx)
	requests, _ := s.Requests.List(ctx)
	records := s.loadGateRecords(ctx)

	seenClusters := map[string]bool{}
	for _, pl := range s.Policy.Pipelines {
		for _, st := range pl.Stages {
			if st.Mode != ModeFreezeGate || seenClusters[st.Cluster] {
				continue
			}
			seenClusters[st.Cluster] = true
			toCl, ok := s.Clusters.Get(st.Cluster)
			if !ok || toCl.Store == nil {
				continue
			}
			repos, err := toCl.Store.ListOCIRepos(ctx)
			if err != nil {
				continue
			}
			for _, toInfo := range repos {
				ref, ok := s.Policy.Lookup("ocirepositories", sourcev1.OCIRepositoryKind, toInfo.Namespace, toInfo.Name, st.Cluster, toInfo.Annotations)
				if !ok || ref.Index == 0 || ref.Stage().Mode != ModeFreezeGate {
					continue
				}
				stage := ref.Stage()
				objKey := "ocirepositories/" + toInfo.Namespace + "/" + toInfo.Name
				sk := stageKey(objKey, st.Cluster)
				activeStages[sk] = true
				activeObjects[sk] = true

				// Find the configured proving cluster or nearest earlier stage.
				srcCluster, srcStage := s.freezeGateSourceStage(ref, toInfo.Namespace, toInfo.Name)
				srcName := stage.SourceName(toInfo.Name)
				if srcCluster != "" {
					activeObjects[stageKey("ocirepositories/"+toInfo.Namespace+"/"+srcName, srcCluster)] = true
				}

				if toInfo.SuspendOwner != "" {
					warnKey := sk + "@suspend-owner@" + toInfo.SuspendOwner
					activeCandidates[warnKey] = true
					s.warnOnce(warnKey, Event{
						Type: EventPromotionFailed, Severity: "warning",
						Title:   fmt.Sprintf("%s in %s: controller owns spec.suspend", toInfo.Name, st.Cluster),
						Text:    fmt.Sprintf("%s owns spec.suspend in managedFields and may un-suspend this gate-held OCIRepository on its next reconciliation.", toInfo.SuspendOwner),
						Cluster: st.Cluster, Tier: toCl.Config.Tier, Kind: sourcev1.OCIRepositoryKind, Namespace: toInfo.Namespace, Name: toInfo.Name, By: pipelineBy(ref.Pipeline.Name),
					})
				}

				// 1. Finish any in-flight release (re-hold as soon as fetched or timed out).
				if toInfo.GateHold != nil && toInfo.GateHold.State == store.GateStateReleasing {
					msg := s.finishGateRelease(ctx, toCl, toInfo, stage, ref.Pipeline.Name, srcCluster, toInfo.Namespace+"/"+srcName)
					s.setStatus(objKey, st.Cluster, StageStatus{Pipeline: ref.Pipeline.Name, Auto: true, Message: msg})
					continue
				}

				// 2. Auto-hold enrollment (unless freeze-exempt or tagless).
				if cluster.FreezeExempt(toInfo.Annotations) {
					s.setStatus(objKey, st.Cluster, StageStatus{Pipeline: ref.Pipeline.Name, Auto: false, Message: "exempt from freeze-gate"})
					continue
				}
				if toInfo.Tag == "" {
					msg := "not gated: follows no tag"
					if toInfo.GateHold != nil && toInfo.Suspended {
						msg += " (still suspended by an earlier hold: resume it by hand)"
					}
					s.setStatus(objKey, st.Cluster, StageStatus{Pipeline: ref.Pipeline.Name, Auto: false, Message: msg})
					continue
				}
				hold := toInfo.GateHold
				if hold == nil || !toInfo.Suspended || (ref.ProtectionOnly() && (hold.SourceCluster != srcCluster || hold.SourceObject != toInfo.Namespace+"/"+srcName || hold.Pipeline != ref.Pipeline.Name)) {
					hold := &store.GateHoldState{
						State:         store.GateStateHeld,
						Pipeline:      ref.Pipeline.Name,
						SourceCluster: srcCluster,
						SourceObject:  toInfo.Namespace + "/" + srcName,
						By:            pipelineBy(ref.Pipeline.Name),
					}
					if err := toCl.Store.SetGateHold(ctx, toInfo.Namespace, toInfo.Name, hold, true); err != nil {
						s.Log.Warn("enrolling OCIRepository into freeze-gate hold", "cluster", st.Cluster, "object", objKey, "err", err)
						continue
					}
					s.audit(pipelineBy(ref.Pipeline.Name), nil, st.Cluster, "gate-hold", sourcev1.OCIRepositoryKind+" "+toInfo.Namespace+"/"+toInfo.Name,
						"Held OCIRepository under freeze-gate pipeline "+ref.Pipeline.Name, audit.StatusOK, nil)
					toInfo.Suspended = true
					toInfo.GateHold = hold
				}

				// 3. Evaluate pending build and backup proof.
				auto := stage.AutoPromote
				if v, err := strconv.ParseBool(strings.TrimSpace(toInfo.Annotations[AnnotationAutoPromote])); err == nil {
					auto = v
				}
				msg := s.reconcileOneFreezeGate(ctx, toCl, toInfo, ref, srcCluster, srcStage, srcName, auto, rollouts, requests, records[sk], activeCandidates)
				if toInfo.PinnedDigest != "" && toInfo.Suspended {
					msg += fmt.Sprintf(" · recovery pinned to %s until the next release", flux.ShortRevision(toInfo.PinnedDigest))
				}
				s.setStatus(objKey, st.Cluster, StageStatus{Pipeline: ref.Pipeline.Name, Auto: auto, Message: msg})
			}
		}
	}
}

func (s *Service) freezeGateSourceStage(ref StageRef, ns, targetName string) (string, Stage) {
	if ref.ProtectionOnly() {
		return ref.Pipeline.ProvingCluster, ref.Pipeline.Stages[0]
	}
	stage := ref.Stage()
	srcName := stage.SourceName(targetName)
	for j := ref.Index - 1; j >= 0; j-- {
		cand := ref.Pipeline.Stages[j]
		if cl, ok := s.Clusters.Get(cand.Cluster); ok && cl.Store != nil {
			if _, err := cl.Store.OCIRepo(context.Background(), ns, srcName); err == nil {
				return cand.Cluster, cand
			}
		}
	}
	if ref.Index > 0 {
		return ref.Pipeline.Stages[ref.Index-1].Cluster, ref.Pipeline.Stages[ref.Index-1]
	}
	return "", Stage{}
}

// finishGateRelease completes a "releasing" OCIRepository: as soon as
// source-controller fetches a new digest (or FetchTimeout expires), it
// immediately re-suspends the OCIRepository so primary never stays ungated.
func (s *Service) finishGateRelease(ctx context.Context, toCl *cluster.Cluster, toInfo store.OCIRepoInfo, stage Stage, pipeline, srcCluster, srcObj string) string {
	now := s.now().UTC()
	hold := toInfo.GateHold
	objKey := "ocirepositories/" + toInfo.Namespace + "/" + toInfo.Name
	sk := stageKey(objKey, toCl.Config.Name)
	targetRef := sourcev1.OCIRepositoryKind + " " + toInfo.Namespace + "/" + toInfo.Name

	rehold := func(reason string) error {
		next := &store.GateHoldState{
			State:         store.GateStateHeld,
			Pipeline:      cmp.Or(hold.Pipeline, pipeline),
			SourceCluster: cmp.Or(hold.SourceCluster, srcCluster),
			SourceObject:  cmp.Or(hold.SourceObject, srcObj),
			By:            cmp.Or(hold.By, pipelineBy(pipeline)),
		}
		var err error
		if hold.ReleasePin {
			// The release pinned the build it fetched: follow the tag again.
			err = toCl.Store.SetGateHoldPinned(ctx, toInfo, next, true, "")
		} else {
			err = toCl.Store.SetGateHoldPinned(ctx, toInfo, next, true, toInfo.PinnedDigest)
		}
		if err != nil {
			s.Log.Warn("re-holding OCIRepository after release", "cluster", toCl.Config.Name, "object", objKey, "err", err)
			return err
		}
		pin := toInfo.PinnedDigest
		if hold.ReleasePin {
			pin = ""
		}
		reason += fmt.Sprintf(" · spec.suspend=true, spec.ref.digest=%s", cmp.Or(pin, "unset"))
		s.audit(next.By, nil, toCl.Config.Name, "gate-hold", targetRef, reason, audit.StatusOK, nil)
		return nil
	}

	if toInfo.Digest != "" && toInfo.Digest != hold.PreviousDigest {
		reason := fmt.Sprintf("Fetched %s and re-held OCIRepository", flux.ShortRevision(toInfo.Digest))
		if err := rehold(reason); err != nil {
			return "retrying source hold: " + err.Error()
		}
		if hold.TargetDigest != "" && toInfo.Digest != hold.TargetDigest {
			driftMsg := fmt.Sprintf("Expected %s when releasing %s in %s, but source-controller pulled %s.",
				flux.ShortRevision(hold.TargetDigest), toInfo.Name, toCl.Config.Name, flux.ShortRevision(toInfo.Digest))
			s.audit(cmp.Or(hold.By, pipelineBy(pipeline)), nil, toCl.Config.Name, "gate-drift", targetRef, driftMsg, audit.StatusError, errors.New("digest changed during fetch"))
			s.emit(Event{
				Type: EventPromotionFailed, Severity: "warning",
				Title:   fmt.Sprintf("Unexpected digest on %s in %s", toInfo.Name, toCl.Config.Name),
				Text:    driftMsg,
				Cluster: toCl.Config.Name, Tier: toCl.Config.Tier, Kind: sourcev1.OCIRepositoryKind, Namespace: toInfo.Namespace, Name: toInfo.Name, By: hold.By,
			})

			if ro, ok := s.activeGateRollout(ctx, objKey, toCl.Config.Name); ok {
				s.finish(ctx, ro, PhaseFailed, ResultFailed, driftMsg)
			}
			return driftMsg
		}
		s.updateGateRecord(ctx, sk, func(r *gateRecord) {
			if hold.BackupDigest != "" {
				r.LastReleasedBackupDigest = hold.BackupDigest
			}
			r.LastReleasedPrimaryDigest = toInfo.Digest
			r.LastReleasedAt = now
		})
		// The rollout verifies, and the deployment names, the build pulled.
		if ro, ok := s.activeGateRollout(ctx, objKey, toCl.Config.Name); ok {
			label := artifactLabel(cmp.Or(toInfo.Version, ro.Version), toInfo.Digest)
			s.updateRollout(ctx, ro.ID, func(x *Rollout) { x.Digest, x.Label = toInfo.Digest, label })
			_ = s.History.Update(ctx, ro.ID, func(d *Deployment) { d.Digest, d.Label = toInfo.Digest, labelOf(d.Version, label) })
		}

		return "fetched " + flux.ShortRevision(toInfo.Digest) + " and re-held"
	}

	deadline := hold.Deadline
	if deadline.IsZero() && !hold.StartedAt.IsZero() {
		deadline = hold.StartedAt.Add(cmp.Or(stage.FreezeGate.FetchTimeout.Duration, 2*time.Minute))
	}
	if !deadline.IsZero() && now.After(deadline) {
		if err := rehold("Fetch timed out without a new digest; re-held OCIRepository"); err != nil {
			return "retrying source hold: " + err.Error()
		}
		s.backoff(sk+"@fetch-timeout", "fetch timed out")
		// The primary still runs the build it ran: there is nothing to
		// verify. A missing rollback artifact is a recovery failure, not
		// evidence that the previously healthy version is bad.
		if ro, ok := s.activeGateRollout(ctx, objKey, toCl.Config.Name); ok {
			if ro.RollbackOf != "" {
				msg := fmt.Sprintf("Rollback fetch timed out for %s. Check registry retention and source access. Gate held on %s.", ro.Digest, toInfo.Digest)
				s.finish(ctx, ro, PhaseFailed, ResultFailed, msg)
				s.audit("fluxcd-ui", nil, ro.Cluster, "verify", ro.Target(), msg, audit.StatusError, nil)
				s.emit(Event{Type: EventVerificationFailed, Severity: "error", Title: "Rollback fetch failed for " + ro.Name, Text: msg, Cluster: ro.Cluster, Tier: ro.Tier, Kind: ro.Kind, Namespace: ro.Namespace, Name: ro.Name, Version: ro.Version, By: ro.By})
				return msg
			}
			s.finish(ctx, ro, PhaseSuperseded, ResultSuperseded,
				fmt.Sprintf("fetch timed out: %s pulled no new build, so there was nothing to verify", toCl.Config.Name))
		}
		return "fetch timed out; re-held"
	}
	return "releasing: waiting for source-controller to pull new build"
}

// activeGateRollout is the freeze-gate rollout verifying a release (or
// rollback) of the OCIRepository objKey in cluster.
func (s *Service) activeGateRollout(ctx context.Context, objKey, cluster string) (Rollout, bool) {
	all, err := s.Rollouts.List(ctx)
	if err != nil {
		return Rollout{}, false
	}
	for _, ro := range all {
		if ro.Active() && ro.Object() == objKey && ro.Cluster == cluster && ro.Mode == ModeFreezeGate {
			return ro, true
		}
	}
	return Rollout{}, false
}

// gateBuildTime dates a waiting primary build: by its created annotation,
// else the registry's Last-Modified, else when this app first saw it. how
// says which, for the wait message.
func gateBuildTime(head promote.OCIManifestMeta, observedAt time.Time) (t time.Time, how string) {
	switch {
	case !head.Created.IsZero():
		return head.Created, "built"
	case !head.LastModified.IsZero():
		return head.LastModified, "pushed"
	}
	return observedAt, "first seen"
}

type gateEval struct {
	pending       bool
	pendingDigest string
	pendingCommit string
	waitReason    string
	usedHead      bool
	// proof says how the backup proves the pending build, once it does.
	proof string
}

// evalGatePending decides whether primary's held OCIRepository has a pending
// build to release. Registry read access is required to pin it.
// The controller records what it observes (record); the release dialog
// asks without writing anything.
func (s *Service) evalGatePending(ctx context.Context, toCl *cluster.Cluster, toInfo store.OCIRepoInfo, srcInfo *store.OCIRepoInfo, ref StageRef, rec gateRecord, record bool) gateEval {
	stage := ref.Stage()
	sk := stageKey("ocirepositories/"+toInfo.Namespace+"/"+toInfo.Name, toCl.Config.Name)
	skew := cmp.Or(stage.FreezeGate.BuildSkew.Duration, 15*time.Minute)
	now := s.now().UTC()
	if toInfo.Tag == "" {
		return gateEval{} // not gated: no tag to watch
	}

	// Only the primary registry can identify the artifact to pin.
	if head, err := s.headPrimary(ctx, toInfo.URL, toInfo.Tag, toInfo.Digest, false); err == nil && head.Digest != "" {
		if head.Digest == toInfo.Digest {
			// Primary matches registry; keep backup baseline in sync.
			if record && srcInfo != nil && srcInfo.Digest != "" && rec.LastReleasedBackupDigest != srcInfo.Digest {
				s.updateGateRecord(ctx, sk, func(r *gateRecord) {
					r.LastReleasedBackupDigest = srcInfo.Digest
					r.LastReleasedPrimaryDigest = toInfo.Digest
				})
			}
			return gateEval{pending: false, usedHead: true}
		}
		// Track when we first saw this pending primary digest: the build's
		// time of last resort when the registry gives none.
		observedAt := rec.ObservedPrimaryAt
		if rec.ObservedPrimaryDigest != head.Digest || observedAt.IsZero() {
			observedAt = now
			if record {
				s.updateGateRecord(ctx, sk, func(r *gateRecord) {
					r.ObservedPrimaryDigest = head.Digest
					r.ObservedPrimaryAt = now
				})
			}
		}
		wait := func(reason string) gateEval {
			return gateEval{pending: true, pendingDigest: head.Digest, pendingCommit: head.Revision, usedHead: true, waitReason: reason}
		}
		if srcInfo == nil {
			if ref.ProtectionOnly() {
				return wait("proving source unavailable in " + ref.Pipeline.ProvingCluster)
			}
			return wait("backup cluster unavailable")
		}
		// Exact commit correlation when org.opencontainers.image.revision is
		// present on both: the same commit is proof, whatever the times say.
		// Only the commit counts: a revision that also names the
		// environment's version ("2.0.0-dev1@sha1:abc") differs between the
		// two builds of one commit.
		if ref.ProtectionOnly() && (strings.TrimSpace(flux.RevisionCommit(srcInfo.RevisionMeta)) == "" || strings.TrimSpace(flux.RevisionCommit(head.Revision)) == "") {
			// Publication times alone cannot distinguish consecutive pushes.
			return wait("held · GitLab variants need org.opencontainers.image.revision on both builds")
		}
		if srcInfo.RevisionMeta != "" && head.Revision != "" {
			if !flux.SameCommit(srcInfo.RevisionMeta, head.Revision) {
				if ref.ProtectionOnly() {
					return wait(fmt.Sprintf("waiting for %s to run commit %s (currently %s)", ref.Pipeline.ProvingCluster, flux.ShortRevision(head.Revision), flux.ShortRevision(srcInfo.RevisionMeta)))
				}
				return wait(fmt.Sprintf("waiting for backup: primary commit %s differs from backup commit %s", flux.ShortRevision(head.Revision), flux.ShortRevision(srcInfo.RevisionMeta)))
			}
			return gateEval{pending: true, pendingDigest: head.Digest, pendingCommit: head.Revision, usedHead: true,
				proof: cmp.Or(ref.Pipeline.ProvingCluster, "the backup") + " runs the same commit " + flux.ShortRevision(head.Revision)}
		}
		// Build time: the manifest's created annotation, else the registry's
		// Last-Modified, else when this app first saw the digest. The backup
		// must have pulled its build no earlier than that, less BuildSkew;
		// otherwise its healthy build is an older one and proves nothing.
		built, how := gateBuildTime(head, observedAt)
		pulled := srcInfo.LastUpdateTime
		switch {
		case pulled.IsZero():
			return wait(fmt.Sprintf("waiting for backup: cannot tell when %s/%s pulled its build", srcInfo.Namespace, srcInfo.Name))
		case pulled.Before(built.Add(-skew)):
			return wait(fmt.Sprintf("waiting for backup: primary build %s was %s %s ago, backup pulled its build %s ago",
				flux.ShortRevision(head.Digest), how, FormatDuration(now.Sub(built)), FormatDuration(now.Sub(pulled))))
		}
		return gateEval{pending: true, pendingDigest: head.Digest, pendingCommit: head.Revision, usedHead: true,
			proof: fmt.Sprintf("the backup pulled its build %s ago; this one was %s %s ago", FormatDuration(now.Sub(pulled)), how, FormatDuration(now.Sub(built)))}
	}

	// The backup digest cannot identify the environment-specific target.
	return gateEval{}
}

const registryRequired = "held · registry not checked. Restore registry read access to pin the primary digest"

// freezeGateGate judges a freeze-gate release as the controller does before
// releasing on its own: the backup's own variant source (its tag, not the
// primary's) must be healthy on the build it runs for the soak, and must
// prove the build waiting for the primary.
func (s *Service) freezeGateGate(ctx context.Context, plan *promote.Plan, g Gate) Gate {
	g.FreezeGate = true
	ref := g.Stage
	stage := ref.Stage()
	srcName := cmp.Or(plan.SourceObjectName, plan.Name)
	g.SourceName = srcName
	if ref.ProtectionOnly() && (plan.FromCluster != ref.Pipeline.ProvingCluster || srcName != stage.SourceName(plan.Name)) {
		g.Unproven = "proving source changed"
		return g
	}

	var srcStage Stage
	for _, st := range ref.Pipeline.Stages[:ref.Index] {
		if st.Cluster == plan.FromCluster {
			srcStage = st
		}
	}
	g.soakNeed = stage.Soak.Duration
	if !srcStage.Verify.Disabled {
		g.soakNeed = max(g.soakNeed, cmp.Or(srcStage.Verify.HealthyFor.Duration, defaultVerify.HealthyFor.Duration))
	}

	toCl, ok := s.Clusters.Get(plan.ToCluster)
	if !ok || toCl.Store == nil {
		g.SourceErr = fmt.Errorf("cluster %q unavailable", plan.ToCluster)
		return g
	}
	toInfo, err := toCl.Store.OCIRepo(ctx, plan.Namespace, plan.Name)
	if err != nil {
		g.SourceErr = err
		return g
	}
	if ref.ProtectionOnly() {
		if toInfo.GateHold == nil || toInfo.GateHold.State != store.GateStateHeld || !toInfo.Suspended || cluster.FreezeExempt(toInfo.Annotations) {
			g.Unproven = "waiting for the target hold"
			return g
		}
		if auto, err := strconv.ParseBool(strings.TrimSpace(toInfo.Annotations[AnnotationAutoPromote])); err == nil && !auto {
			g.Unproven = "automatic release paused by annotation"
			return g
		}
	}
	var srcInfo *store.OCIRepoInfo
	if fromCl, ok := s.Clusters.Get(plan.FromCluster); ok && fromCl.Store != nil && fromCl.Store.CheckWatchHealth(ctx) == nil {
		if info, err := fromCl.Store.OCIRepo(ctx, plan.Namespace, srcName); err == nil {
			srcInfo = &info
		}
	}
	if srcInfo == nil {
		// sourceHealth says why: the cluster is unavailable or unreachable,
		// or the source is missing.
		g.Source, g.HealthyFor, g.SourceErr = s.sourceHealth(ctx, "ocirepositories", plan.Namespace, srcName, plan.FromCluster, "", "")
		if g.SourceErr == nil {
			g.SourceErr = fmt.Errorf("%s/%s not found", plan.Namespace, srcName)
		}
		g.HealthyFor = 0
		return g
	}
	g.Digest = srcInfo.Digest
	g.Source, g.HealthyFor, g.SourceErr = s.sourceHealth(ctx, "ocirepositories", plan.Namespace, srcName, plan.FromCluster, srcInfo.Version, srcInfo.Digest)

	rec := s.loadGateRecords(ctx)[stageKey("ocirepositories/"+plan.Namespace+"/"+plan.Name, plan.ToCluster)]
	eval := s.evalGatePending(ctx, toCl, toInfo, srcInfo, ref, rec, false)
	switch {
	case eval.pending && (eval.pendingDigest != plan.PendingDigest || toInfo.Digest != plan.ToDigest || srcInfo.Digest != plan.FromDigest):
		g.Unproven = "build changed during review. Refresh the plan"
	case eval.waitReason != "":
		g.Unproven = eval.waitReason
	case eval.pending:
		g.Proof = eval.proof
	case eval.usedHead:
		g.UpToDate = true
	default:
		g.Unproven = registryRequired
	}
	return g
}

func (s *Service) reconcileOneFreezeGate(
	ctx context.Context,
	toCl *cluster.Cluster,
	toInfo store.OCIRepoInfo,
	ref StageRef,
	srcCluster string,
	srcStage Stage,
	srcName string,
	auto bool,
	rollouts []Rollout,
	requests []Request,
	rec gateRecord,
	activeCandidates map[string]bool,
) string {
	stage := ref.Stage()
	objKey := "ocirepositories/" + toInfo.Namespace + "/" + toInfo.Name
	by := pipelineBy(ref.Pipeline.Name)

	var srcInfo *store.OCIRepoInfo
	srcUnreachable := false
	if srcCl, ok := s.Clusters.Get(srcCluster); !ok || srcCl.Store == nil {
		srcUnreachable = true
	} else if srcCl.Store.CheckWatchHealth(ctx) != nil {
		srcUnreachable = true
	} else if info, err := srcCl.Store.OCIRepo(ctx, toInfo.Namespace, srcName); err == nil {
		srcInfo = &info
	}
	if srcUnreachable {
		// Reset observed soak start so outage time never counts toward soak.
		s.markSourceUnhealthy("ocirepositories/"+toInfo.Namespace+"/"+srcName, srcCluster)
	}

	eval := s.evalGatePending(ctx, toCl, toInfo, srcInfo, ref, rec, true)
	if !eval.pending {
		if !eval.usedHead {
			if srcUnreachable {
				return fmt.Sprintf("held · upstream cluster %s unreachable", srcCluster)
			}
			return registryRequired
		}
		return "held · up to date"
	}
	if eval.waitReason != "" {
		return eval.waitReason
	}
	if srcInfo == nil {
		return fmt.Sprintf("held · backup %s/%s unavailable in %s", toInfo.Namespace, srcName, srcCluster)
	}

	version := cmp.Or(srcInfo.Version, srcInfo.Tag)
	if eval.pendingDigest != "" {
		version = toInfo.Tag // the primary's own tag names the waiting build
	}
	trackDigest := cmp.Or(eval.pendingDigest, srcInfo.Digest)
	shown := artifactLabel(version, trackDigest)
	candKey := objKey + "|" + toCl.Config.Name + "@" + version + "@" + trackDigest
	activeCandidates[candKey] = true

	if b, blocked := s.Rollouts.BlockedVersion(ctx, objKey, version, trackDigest); blocked {
		return fmt.Sprintf("%s is blocked: it failed verification in %s (%s)", shown, b.Cluster, b.Reason)
	}
	if eval.pendingDigest != "" && srcInfo.Digest != "" {
		if b, blocked := s.Rollouts.BlockedVersion(ctx, objKey, version, srcInfo.Digest); blocked {
			return fmt.Sprintf("%s is blocked: it failed verification in %s (%s)", shown, b.Cluster, b.Reason)
		}
	}
	for _, r := range rollouts {
		if r.Active() && r.Object() == objKey && r.Cluster == toCl.Config.Name {
			return fmt.Sprintf("waiting for the rollout of %s in %s to be verified", r.Shown(), r.Cluster)
		}
	}
	if s.freezeOf(ctx, toCl.Config.Name).Covers(toInfo.Namespace) {
		return fmt.Sprintf("%s is frozen; %s waits for the freeze to end", toCl.Config.Name, shown)
	}

	need := stage.Soak.Duration
	if !srcStage.Verify.Disabled {
		need = max(need, cmp.Or(srcStage.Verify.HealthyFor.Duration, defaultVerify.HealthyFor.Duration))
	}
	rs, healthy, err := s.sourceHealth(ctx, "ocirepositories", toInfo.Namespace, srcName, srcCluster, srcInfo.Version, srcInfo.Digest)
	switch {
	case err != nil:
		return fmt.Sprintf("cannot judge %s in %s: %v", srcName, srcCluster, err)
	case !rs.Healthy():
		return fmt.Sprintf("%s is not healthy in %s: %s", srcName, srcCluster, rs.Summary())
	case healthy < need:
		return fmt.Sprintf("soaking in %s: healthy for %s of %s", srcCluster, FormatDuration(healthy), FormatDuration(need))
	}

	if !auto {
		if ref.ProtectionOnly() {
			return "held · automatic release paused by annotation"
		}
		return fmt.Sprintf("ready to release (%s healthy in %s for %s)", srcName, srcCluster, FormatDuration(healthy))
	}

	s.ctl.mu.Lock()
	retry := s.ctl.retryAt[candKey]
	s.ctl.mu.Unlock()
	if s.now().Before(retry) {
		return "retrying at " + retry.Format(time.Kitchen)
	}

	plan, err := s.planFreezeGate(ctx, ref, toInfo.Namespace, toInfo.Name, srcCluster, toCl.Config.Name)
	if err != nil {
		return s.backoff(candKey, "cannot plan release: "+err.Error())
	}

	// The fresh registry lookup may have crossed another push since proof.
	if plan.PendingDigest != eval.pendingDigest || plan.FromDigest != srcInfo.Digest || plan.ToDigest != toInfo.Digest {
		return "build changed while checking proof. Waiting for the next check"
	}
	if stage.Approval.Required {
		for _, r := range requests {
			if r.KindID == "ocirepositories" && r.Namespace == toInfo.Namespace && r.Name == toInfo.Name && r.To == toCl.Config.Name &&
				sameArtifact(r.Version, cmp.Or(r.TargetDigest, r.Digest), version, trackDigest) {
				return fmt.Sprintf("release of %s requested (%s)", shown, r.Status)
			}
		}
		g := s.Gate(ctx, plan)
		req, created, err := s.Request(ctx, plan, ModeFreezeGate, g, authz.Identity{User: by}, by)
		if err != nil {
			return s.backoff(candKey, "cannot request release: "+err.Error())
		}
		if created {
			s.emit(Event{
				Type: EventRequest, Severity: "info",
				Title:   fmt.Sprintf("%s %s passed %s and awaits approval to release in %s", toInfo.Name, shown, srcCluster, toCl.Config.Name),
				Text:    fmt.Sprintf("Request %s needs %d approval(s)%s.", req.ID, req.MinApprovals, groupsNote(req.Groups)),
				Cluster: toCl.Config.Name, Tier: toCl.Config.Tier, Kind: sourcev1.OCIRepositoryKind, Namespace: toInfo.Namespace, Name: toInfo.Name, Version: shown, By: by,
			})
		}
		return fmt.Sprintf("release of %s requested (%s)", shown, req.Status)
	}

	detail, err := s.Exec.Execute(ctx, plan, ModeFreezeGate, by, false)
	if err != nil {
		s.audit(by, nil, toCl.Config.Name, "auto-promote", sourcev1.OCIRepositoryKind+" "+toInfo.Namespace+"/"+toInfo.Name, shown, audit.StatusError, err)
		return s.backoff(candKey, "release failed: "+err.Error())
	}
	d := s.Promoted(ctx, plan, ModeFreezeGate, TriggerAuto, by)
	s.audit(by, nil, toCl.Config.Name, "auto-promote", sourcev1.OCIRepositoryKind+" "+toInfo.Namespace+"/"+toInfo.Name,
		fmt.Sprintf("passed %s (healthy %s): %s", srcCluster, FormatDuration(healthy), detail), audit.StatusOK, nil, d.AuditRef())
	s.emit(Event{
		Type: EventAutoPromotion, Severity: "info",
		Title:   fmt.Sprintf("Released %s in %s", toInfo.Name, toCl.Config.Name),
		Text:    fmt.Sprintf("%s passed %s (healthy for %s). %s", shown, srcCluster, FormatDuration(healthy), detail),
		Cluster: toCl.Config.Name, Tier: toCl.Config.Tier, Kind: sourcev1.OCIRepositoryKind, Namespace: toInfo.Namespace, Name: toInfo.Name, Version: shown, By: by,
	})

	// If the cluster updated synchronously (e.g. demo hook / tests), re-hold immediately.
	if updated, err := toCl.Store.OCIRepo(ctx, toInfo.Namespace, toInfo.Name); err == nil && updated.GateHold != nil && updated.GateHold.State == store.GateStateReleasing && updated.Digest != toInfo.Digest {
		return s.finishGateRelease(ctx, toCl, updated, stage, ref.Pipeline.Name, srcCluster, toInfo.Namespace+"/"+srcName)
	}
	if !eval.usedHead {
		return fmt.Sprintf("releasing (proven by %s in %s)", flux.ShortRevision(srcInfo.Digest), srcCluster)
	}
	return fmt.Sprintf("releasing %s (proven in %s)", shown, srcCluster)
}

type freezeMemoKey string

// freezeOf is the freeze state of a cluster, read once per pass cache.
func (s *Service) freezeOf(ctx context.Context, clusterName string) cluster.FreezeState {
	fs, _ := store.Memo(ctx, freezeMemoKey(clusterName), func() (cluster.FreezeState, error) {
		return s.Clusters.FreezeOf(clusterName), nil
	})
	return fs
}
