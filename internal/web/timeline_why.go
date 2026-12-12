package web

import (
	"cmp"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
)

// whyView says what an app's next version waits for, step by step, and
// when it can be released. It is judged by the gate the controller
// releases by (release.Service.Plan and Gate), so it says what the
// controller will do, not a second opinion.
type whyView struct {
	LaneID, Name, App string
	Status, Tone      string
	From, To          string
	// Kind is waiting, verifying, blocked or done.
	Kind    string
	Summary string
	Steps   []whyStep
	// ETA is the earliest release; ETANote qualifies it ("if approved by
	// then"). NoETA says why there is none yet.
	ETA       time.Time
	ETANote   string
	NoETA     string
	VerifyDur time.Duration
	// Caveat warns that the judgement may be wrong, and what to do.
	Caveat string
	Builds []whyFact
	Policy []whyFact
	// Request is the open request into the stage; Action the button that
	// moves the version on.
	Request *requestView
	Action  *laneStage
	Alerts  []laneAlert
	History []release.Deployment
}

// whyStep is one thing the version needs. State is done, now (what it
// waits for), todo or blocked.
type whyStep struct {
	State, Title, Detail string
}

type whyFact struct {
	Name, Value string
}

func (s *Server) whyFor(r *http.Request, l *lane, d *tlData, now time.Time) *whyView {
	w := &whyView{LaneID: l.ID, Name: l.Name, App: l.App, Status: l.Status, Tone: l.Tone, Kind: "done", Summary: l.Status}
	for _, n := range append([]string{l.Name}, l.Paired...) {
		for _, dep := range d.byObject[l.Row.KindID+"/"+l.Row.Namespace+"/"+n] {
			if l.ProvingCluster == "" || dep.Cluster == l.ProvingCluster || dep.Cluster == l.ProtectedCluster {
				w.History = append(w.History, dep)
			}
		}
	}
	slices.SortFunc(w.History, func(a, b release.Deployment) int { return b.Time.Compare(a.Time) })
	w.History = w.History[:min(len(w.History), 8)]
	idx := -1
	for i, st := range l.Stages {
		if t := st.Transition; t != nil && t.Active() {
			idx = i
			break
		}
	}
	if idx < 0 {
		if len(w.History) > 0 {
			dep := w.History[0]
			if ro, ok := d.rollouts[dep.ID]; ok && ro.Phase == release.PhaseSucceeded && dep.Result == release.ResultSucceeded {
				w.Steps = []whyStep{{State: "done", Title: "Last verified in " + dep.Cluster, Detail: tlLabel(dep.Version, dep.Digest, dep.Label) + " · " + atUTC(ro.Finished, now)}}
			}
		}
		return w
	}
	st := l.Stages[idx]
	c, t := st.Cell, st.Transition
	w.To = st.Info.Name
	w.From = c.PromoteFrom
	if w.From == "" && idx > 0 {
		w.From = l.Stages[idx-1].Info.Name
	}
	w.Alerts = l.Alerts
	if a := l.NextAction(); a != nil && a.Info.Name == w.To {
		w.Action = a
	}
	objKey := l.Row.ObjectKey(c)
	w.Request = d.openRequest(objKey, w.To)
	if stg := st.Stage; stg != nil {
		if l.ProvingCluster != "" {
			target := *stg
			target.Soak.Duration = t.SoakDur
			w.Policy = stagePolicy(target)
			w.Policy[0] = whyFact{"Deployment", l.ProtectionRule()}
		} else {
			w.Policy = stagePolicy(*stg)
		}
	}
	switch {
	case t.Kind == "verifying" || d.verifying(objKey, w.To) != nil:
		s.whyVerifying(w, d, objKey, now)
	case c.GateRegistryUnavailable && c.Blocked == "":
		w.Kind, w.Summary = "blocked", t.Detail
		w.NoETA = "No release until the primary digest is known."
		w.Action = nil
	case t.Kind == "blocked" && c.Blocked != "":
		w.Kind, w.Summary = "blocked", c.Blocked
		w.Steps = []whyStep{
			{State: "blocked", Title: cmp.Or(c.PromoteLabel, c.PromoteVer) + " failed verification in " + w.To, Detail: c.Blocked},
			{State: "todo", Title: "Unblock it to promote it automatically again", Detail: "or promote a newer build"},
		}
	default:
		s.whyWaiting(r, w, l, idx, d, now)
	}
	return w
}

func stagePolicy(st release.Stage) []whyFact {
	mode := cmp.Or(st.Mode, release.ModeClusterPatch)
	how := "by hand"
	if st.AutoPromote {
		how = "automatically"
	}
	out := []whyFact{{"Mode", mode + ", " + how}}
	if st.Soak.Duration > 0 {
		out = append(out, whyFact{"Soak", release.FormatDuration(st.Soak.Duration) + " in the stage before"})
	}
	if st.Approval.Required {
		n := max(st.Approval.MinApprovals, 1)
		v := fmt.Sprintf("%d approval%s", n, plural(n))
		if len(st.Approval.Groups) > 0 {
			v += " from " + strings.Join(st.Approval.Groups, ", ")
		}
		if st.Approval.AllowSelfApproval {
			v += " (self-approval allowed)"
		}
		out = append(out, whyFact{"Approval", v})
	}
	if v := st.Verify; v.Disabled {
		out = append(out, whyFact{"Verify", "off"})
	} else {
		val := "healthy " + release.FormatDuration(v.EffectiveHealthyFor()) + " within " + release.FormatDuration(v.EffectiveTimeout())
		if v.RollbackEnabled() {
			val += ", rolled back if not"
		}
		out = append(out, whyFact{"Verify", val})
	}
	return out
}

func (s *Server) whyVerifying(w *whyView, d *tlData, objKey string, now time.Time) {
	w.Kind = "verifying"
	w.Action = nil // nothing to release while the last release is verified
	ro := d.verifying(objKey, w.To)
	if ro == nil {
		w.Summary = "Verifying in " + w.To
		return
	}
	lbl := tlLabel(ro.Version, ro.Digest, ro.Label)
	w.Summary = cmp.Or(strings.TrimPrefix(ro.Message, "rolling out: "), "Verifying "+lbl+" in "+w.To)
	w.Steps = append(w.Steps, whyStep{State: "done", Title: "Started release of " + lbl + " to " + w.To,
		Detail: fmt.Sprintf("%s ago (%s%s)", release.FormatDuration(now.Sub(ro.Started).Round(time.Second)), ro.Trigger, byOf(ro.By))})
	observed := "Helm revision attempted"
	if ro.KindID == "ocirepositories" {
		observed = "Source fetched in " + w.To
	}
	if ro.ArrivedAt.IsZero() {
		w.Steps = append(w.Steps, whyStep{State: "now", Title: "Waiting for target revision", Detail: "Deadline " + atUTC(ro.Deadline(), now)})
		return
	}
	w.Steps = append(w.Steps, whyStep{State: "done", Title: observed, Detail: "Observed " + atUTC(ro.ArrivedAt, now)})
	if ro.KindID == "ocirepositories" {
		step := whyStep{State: "now", Title: "Waiting for Flux to apply the configuration", Detail: fmt.Sprintf("%d of %d active consumers confirmed", ro.Applied, ro.Consumers)}
		if ro.Consumers == 0 {
			step.State, step.Title, step.Detail = "todo", "No active consumers observed", "Only the source can be checked."
		} else if ro.Applied == ro.Consumers {
			step.State, step.Title = "done", "Configuration applied"
		}
		w.Steps = append(w.Steps, step)
	}
	health := whyStep{State: "now", Title: "Waiting for Flux health", Detail: "Deadline " + atUTC(ro.Deadline(), now)}
	verify := whyStep{State: "todo", Title: "Verify continuous health for " + release.FormatDuration(ro.HealthyFor)}
	switch {
	case !ro.HealthySince.IsZero():
		health.State, health.Title, health.Detail = "done", "Flux reports healthy", "Since "+atUTC(ro.HealthySince, now)
		verify.State, verify.Detail = "now", "Waiting for controller confirmation"
		if end := ro.HealthySince.Add(ro.HealthyFor); end.After(now) {
			verify.Detail = "Earliest verification " + atUTC(end, now) + " if health holds"
		}
	case !ro.FailingSince.IsZero():
		health.State, health.Title = "blocked", "Failing since "+atUTC(ro.FailingSince, now)
	}
	if ro.InventoryError != "" && ro.HealthySince.IsZero() {
		health.Detail += " · Observed during rollout: " + ro.InventoryError
	}
	w.Steps = append(w.Steps, health, verify)
	if ro.Rollback {
		w.Steps = append(w.Steps, whyStep{State: "todo", Title: "If verification fails, roll back to " + tlLabel(ro.PreviousVersion, ro.PreviousDigest, ro.PreviousLabel)})
	}
}

func byOf(user string) string {
	if user == "" {
		return ""
	}
	return ", by " + user
}

func (s *Server) whyWaiting(r *http.Request, w *whyView, l *lane, idx int, d *tlData, now time.Time) {
	ctx := r.Context()
	rel := s.opts.Release
	st := l.Stages[idx]
	c := st.Cell
	w.Kind = "waiting"
	plan, err := rel.Plan(ctx, l.Row.KindID, l.Row.Namespace, l.Row.Name, w.From, w.To)
	if err != nil {
		w.Summary = "Cannot judge the release: " + err.Error()
		return
	}
	g := rel.Gate(ctx, plan)
	if g.NeedsApproval() && w.Request == nil {
		for i := range d.requests {
			rq := &d.requests[i]
			if rq.To != w.To || rq.From != w.From || rq.KindID+"/"+rq.Namespace+"/"+rq.Name != l.Row.ObjectKey(c) {
				continue
			}
			if rq.Status == release.RequestRejected && rq.Decided != nil &&
				rq.TargetDigest == plan.PendingDigest && rq.Version == plan.FromVersion && rq.Digest == plan.FromDigest {
				w.Request = rq
				w.Kind, w.Status, w.Tone = "blocked", "Rejected for "+w.To, "fail"
				w.Summary = "Rejected by " + rq.Decided.User + " · " + cmp.Or(rq.Decided.Comment, "No reason given")
				w.NoETA = "No release scheduled. A new request needs approval."
				w.Steps = []whyStep{{State: "blocked", Title: "Approval rejected", Detail: atUTC(rq.Decided.Time, now)}}
				return
			}
			break // newest decision for this object takes precedence
		}
	}
	if g.NothingToRelease() {
		w.Kind, w.Summary = "done", "Nothing to release: "+w.To+" already runs the build its tag holds."
		return
	}
	label := cmp.Or(plan.FromLabel, c.PromoteLabel, c.PromoteVer)
	approved := w.Request != nil && w.Request.Status == release.RequestApproved
	pendingApproval := g.NeedsApproval() && !approved

	// 1. The build: the backup must prove it (freeze-gate), or the stage
	// before runs it.
	if g.FreezeGate {
		w.Builds = append(w.Builds, whyFact{w.To + " waits for", cmp.Or(flux.ShortRevision(plan.PendingDigest), "a newer build")})
		if g.Source.Version != "" {
			w.Builds = append(w.Builds, whyFact{w.From + " runs", tlLabel(g.Source.Version, g.Source.Digest, "")})
		}
		step := whyStep{Title: w.From + " proves this build"}
		switch {
		case g.SourceErr != nil:
			step.State, step.Detail = "blocked", "cannot judge "+g.SourceName+" in "+w.From+": "+g.SourceErr.Error()
		case g.Unproven != "":
			step.State, step.Detail = "now", g.Unproven
			if !g.Stage.ProtectionOnly() {
				w.Caveat = s.firstSeenCaveat(r, w, l.Row.ObjectKey(c))
			}
		default:
			step.State, step.Detail = "done", g.Proof
		}
		w.Steps = append(w.Steps, step)
	} else {
		w.Steps = append(w.Steps, whyStep{State: "done", Title: w.From + " runs " + label})
	}

	// 2. The soak.
	if soak := g.Soak(); soak > 0 {
		step := whyStep{Title: "Healthy in " + w.From + " for " + release.FormatDuration(soak)}
		switch {
		case g.SoakMet():
			step.State, step.Detail = "done", "healthy for "+release.FormatDuration(g.HealthyFor.Round(time.Second))
		case g.HealthyFor > 0:
			step.State = "now"
			step.Detail = formatSoakProgress(g.HealthyFor, soak) + " · met at " + atUTC(now.Add(g.SoakRemaining()), now)
		default:
			step.State, step.Detail = "blocked", "not healthy in "+w.From+" now: the soak starts once it is"
		}
		w.Steps = append(w.Steps, step)
	}

	// 3. The approval.
	if g.NeedsApproval() {
		ap := g.Stage.Stage().Approval
		step := whyStep{Title: fmt.Sprintf("%d approval%s", max(ap.MinApprovals, 1), plural(max(ap.MinApprovals, 1)))}
		switch rq := w.Request; {
		case rq == nil:
			step.State, step.Detail = "todo", "not requested yet"
		case approved:
			step.State, step.Detail = "done", "approved by "+strings.Join(rq.ApprovedBy(), ", ")
		default:
			step.State = "now"
			step.Detail = fmt.Sprintf("%d of %d, requested by %s %s ago", len(rq.Approvals), rq.MinApprovals, rq.RequestedBy, ago(rq.Created))
		}
		w.Steps = append(w.Steps, step)
	}

	// 4. Freezes, and when it can be released.
	fz := d.freezes[w.To]
	frozen := plan.ToFrozen && fz.Active
	eta := now.Add(g.SoakRemaining())
	switch {
	case g.FreezeGate && (g.SourceErr != nil || g.Unproven != ""):
		w.NoETA = "No release time yet: " + w.From + " has to prove the build first."
	case g.Soak() > 0 && !g.SoakMet() && g.HealthyFor == 0:
		w.NoETA = "No release time yet: the soak starts once it is healthy in " + w.From + "."
	case frozen && fz.ExpiresAt.IsZero():
		w.NoETA = "No release time yet: " + w.To + " stays frozen until someone unfreezes it."
	}
	if frozen {
		detail := fz.Reason
		if !fz.ExpiresAt.IsZero() {
			detail += " · until " + atUTC(fz.ExpiresAt, now)
			eta = maxTime(eta, fz.ExpiresAt)
		}
		w.Steps = append(w.Steps, whyStep{State: "blocked", Title: w.To + " is frozen", Detail: detail})
	}
	windows := map[string]bool{}
	for range 3 { // a window can end where the next begins
		for _, win := range d.windows {
			if slices.Contains(win.Clusters, w.To) && !slices.Contains(win.Suppressed, w.To) && !eta.Before(win.Start) && eta.Before(win.End) {
				eta = win.End
				if !frozen && !windows[win.Window.Name] {
					windows[win.Window.Name] = true
					w.Steps = append(w.Steps, whyStep{State: "todo", Title: "Freeze window " + win.Window.Name,
						Detail: atUTC(win.Start, now) + " to " + atUTC(win.End, now)})
				}
			}
		}
	}
	if !frozen && len(windows) == 0 {
		w.Steps = append(w.Steps, whyStep{State: "done", Title: w.To + " is not frozen"})
	}
	if w.NoETA == "" {
		w.ETA = eta
		switch {
		case pendingApproval:
			w.ETANote = "if approved by then"
		case !g.NeedsApproval() && !st.Transition.Auto:
			w.ETANote = "once someone promotes it"
		}
	}

	// 5. The release and its verification.
	rs := whyStep{State: "todo", Title: "Promote " + label + " to " + w.To}
	if g.FreezeGate {
		rs.Title = "Release to " + w.To + ": fetch the build and hold again"
	}
	switch {
	case w.NoETA != "":
		rs.Detail = strings.TrimPrefix(w.NoETA, "No release time yet: ")
	case !w.ETA.After(now):
		rs.Detail = "now"
	default:
		rs.Detail = "earliest " + atUTC(w.ETA, now)
	}
	if w.ETANote != "" && w.NoETA == "" {
		rs.Detail += ", " + w.ETANote
	}
	w.Steps = append(w.Steps, rs)
	if stg := st.Stage; stg == nil || !stg.Verify.Disabled {
		v := release.Verify{}
		if stg != nil {
			v = stg.Verify
		}
		w.VerifyDur = v.EffectiveHealthyFor()
		w.Steps = append(w.Steps, whyStep{State: "todo", Title: "Healthy in " + w.To + " for " + release.FormatDuration(w.VerifyDur),
			Detail: "within " + release.FormatDuration(v.EffectiveTimeout())})
	}

	switch {
	case !g.Ready():
		w.Summary = g.Blocker(c.PromoteVer, label, w.From)
	case frozen:
		w.Summary = "Ready, but " + w.To + " is frozen."
	case l.ProvingCluster != "" && !st.Transition.Auto && w.Request == nil:
		w.Summary = "Automatic release is paused in " + w.To + "."
		w.ETA = time.Time{}
	case l.ProvingCluster != "" && pendingApproval && w.Request == nil:
		w.Summary = "The controller will request approval for " + w.To + " on its next check."
	case pendingApproval && w.Request == nil:
		w.Summary = "Ready to request: releases into " + w.To + " need approval."
	case pendingApproval:
		w.Summary = fmt.Sprintf("Ready: waiting for approval (%d of %d).", len(w.Request.Approvals), w.Request.MinApprovals)
	case approved:
		w.Summary = cmp.Or(w.Request.Waiting, "Approved: released on the controller's next pass.")
	case st.Transition.Auto:
		w.Summary = "Ready: the controller releases it on its next pass."
	default:
		w.Summary = "Ready to promote."
	}
}

// atUTC prints a time in a step: the time of day when it is today.
func atUTC(t, now time.Time) string {
	t, now = t.UTC(), now.UTC()
	if t.YearDay() == now.YearDay() && t.Year() == now.Year() {
		return t.Format("15:04:05") + " UTC"
	}
	return t.Format("Jan 2 15:04") + " UTC"
}

// firstSeenCaveat warns that a build dated only by when this app first saw
// it may be older, when the controller began watching just before: what it
// saw before a restart was kept in memory only.
func (s *Server) firstSeenCaveat(r *http.Request, w *whyView, objKey string) string {
	rel := s.opts.Release
	_, seen := rel.GatePending(r.Context(), objKey, w.To)
	started := rel.WatchingSince()
	if seen.IsZero() || started.IsZero() || seen.Before(started) || seen.Sub(started) > 2*time.Minute {
		return ""
	}
	return fmt.Sprintf("fluxcd-ui began watching at %s and first saw this build at %s. The build carries no build time, so it may be older than that, and %s may already run it. If it does, push the build again, or have an admin release it past the gate.",
		atUTC(started, seen), atUTC(seen, seen), w.From)
}
