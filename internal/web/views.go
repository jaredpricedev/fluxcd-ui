package web

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// Optional capability interfaces implemented by *store.Store.
type diagnosticBackend interface {
	Diagnose(ctx context.Context, k flux.Kind, namespace, name string) *store.Diagnosis
}

type topologyBackend interface {
	Topology(ctx context.Context, namespace string, onlyFailing bool) *store.TopologyGraph
}

type topologyFilteredBackend interface {
	TopologyFiltered(ctx context.Context, f store.TopologyFilter) *store.TopologyGraph
}

type workloadBackend interface {
	ControllerHealth(ctx context.Context) ([]store.ControllerStatus, error)
	WorkloadPods(ctx context.Context, kind, namespace, name string) (*store.WorkloadDetail, error)
	PodLogs(ctx context.Context, namespace, pod, container string, previous bool, tail int64) (string, error)
	RolloutRestart(ctx context.Context, kind, namespace, name string) error
}

type helmDiffBackend interface {
	HelmReleaseDiff(ctx context.Context, namespace, name string, fromRev, toRev int) (*store.ReleaseDiff, error)
}

type rescueActionsBackend interface {
	ForceReconcile(ctx context.Context, k flux.Kind, namespace, name string) error
	ResetHelmRelease(ctx context.Context, namespace, name string) error
}

// navPage holds shared chrome data for every full-page view.
type navPage struct {
	ActiveNav    string
	Demo         bool
	Version      string
	User         string
	UserRole     string
	SignOutURL   string
	Theme        string
	Cluster      string
	ClusterInfo  cluster.Info
	Clusters     []cluster.Info
	MultiCluster bool
}

func (p navPage) PageTitle() string {
	return map[string]string{
		"home": "Overview", "apps": "Applications", "promotions": "Releases",
		"compare": "Compare", "resources": "Resources", "topology": "Topology",
		"insights": "Insights", "automation": "Automation", "audit": "Audit log", "recovery": "Emergency operations",
	}[p.ActiveNav]
}

func (p navPage) FleetWide() bool {
	switch p.ActiveNav {
	case "home", "apps", "promotions", "compare", "insights", "recovery":
		return true
	}
	return false
}

func (s *Server) buildNav(r *http.Request, active string) navPage {
	id := s.identity(r)
	signOut := s.opts.SignOutURL
	if s.opts.OIDCEnabled {
		signOut = "/auth/logout"
	}
	role := ""
	if s.opts.GroupRoles != nil && id.User != "" {
		role = s.opts.GroupRoles.RoleOf(id)
	}
	np := navPage{
		ActiveNav:  active,
		Demo:       s.opts.Demo,
		Version:    s.opts.Version,
		User:       id.User,
		UserRole:   role,
		SignOutURL: signOut,
		Theme:      theme(r),
	}
	if s.opts.Clusters != nil {
		np.Clusters = s.opts.Clusters.Clusters()
		np.MultiCluster = len(np.Clusters) > 1
		name := s.selectedCluster(r)
		np.Cluster = name
		for _, ci := range np.Clusters {
			if ci.Name == name {
				np.ClusterInfo = ci
				break
			}
		}
	}
	return np
}

func (s *Server) selectedCluster(r *http.Request) string {
	if s.opts.Clusters == nil {
		return ""
	}
	if c := strings.TrimSpace(r.URL.Query().Get("cluster")); c != "" {
		if _, ok := s.opts.Clusters.Get(c); ok {
			return c
		}
	}
	return s.opts.Clusters.DefaultName()
}

func (s *Server) backendFor(r *http.Request) (Backend, cluster.Info) {
	if s.opts.Clusters != nil {
		name := s.selectedCluster(r)
		if cl, ok := s.opts.Clusters.Get(name); ok && cl.Store != nil {
			info := cluster.Info{
				Name:        cl.Config.Name,
				DisplayName: cl.Config.DisplayName,
				Tier:        cl.Config.Tier,
				Order:       cl.Config.Order,
				OCITag:      cl.Config.OCITag,
				GitRepo:     cl.Config.GitRepo,
				GitBranch:   cl.Config.GitBranch,
				GitPath:     cl.Config.GitPath,
				Connected:   cl.Connected,
				Freeze:      s.opts.Clusters.FreezeOf(name),
				Workloads:   cl.Config.Workloads,
			}
			return cl.Store, info
		}
	}
	return s.backend, cluster.Info{Name: "default", DisplayName: "Cluster", Tier: "dev", Connected: true}
}

func (s *Server) clusterSuffix(clusterName string) string {
	if clusterName == "" || s.opts.Clusters == nil || len(s.opts.Clusters.Clusters()) <= 1 {
		return ""
	}
	return "?cluster=" + clusterName
}

func (s *Server) recordAudit(r *http.Request, clusterName, action, target, detail string, status audit.Status, err error, refs ...audit.ReleaseRef) {
	if s.opts.Audit == nil {
		return
	}
	id := s.identity(r)
	errStr := ""
	if err != nil {
		errStr = err.Error()
	}
	var link audit.ReleaseRef
	if len(refs) > 0 {
		link = refs[0]
	}
	s.opts.Audit.Record(audit.Entry{ReleaseRef: link,
		User:    cmp.Or(id.User, "anonymous"),
		Groups:  id.Groups,
		Cluster: cmp.Or(clusterName, "default"),
		Action:  action,
		Target:  target,
		Detail:  detail,
		Status:  status,
		Error:   errStr,
	})
}

// --- Topology DAG View ---

type topologyPage struct {
	navPage
	Graph       *store.TopologyGraph
	Namespace   string
	Namespaces  []string
	Query       string
	Focus       string
	OnlyFailing bool
	ShowAll     bool
	Owners      bool
	ViewMode    string // "dag" (default) or "map" (Stacks Health Map)
}

func (s *Server) handleTopology(w http.ResponseWriter, r *http.Request) {
	be, _ := s.backendFor(r)
	q := r.URL.Query()
	ns := strings.TrimSpace(q.Get("ns"))
	query := strings.TrimSpace(q.Get("q"))
	focus := strings.TrimSpace(q.Get("focus"))
	onlyFailing := q.Get("failing") == "1"
	showAll := q.Get("all") == "1"
	owners := q.Get("owners") == "1"
	viewMode := strings.TrimSpace(q.Get("view"))
	if viewMode != "map" {
		viewMode = "dag"
	}

	tp := topologyPage{
		navPage:     s.buildNav(r, "topology"),
		Namespace:   ns,
		Query:       query,
		Focus:       focus,
		OnlyFailing: onlyFailing,
		ShowAll:     showAll,
		Owners:      owners,
		ViewMode:    viewMode,
	}
	if tb, ok := be.(topologyFilteredBackend); ok {
		tp.Graph = tb.TopologyFiltered(r.Context(), store.TopologyFilter{
			Namespace:        ns,
			Query:            query,
			Focus:            focus,
			OnlyFailing:      onlyFailing,
			ShowAll:          showAll,
			IncludeOwnership: owners,
		})
	} else if tb, ok := be.(topologyBackend); ok {
		tp.Graph = tb.Topology(r.Context(), ns, onlyFailing)
	}
	if tp.Graph != nil && len(tp.Graph.Namespaces) > 0 {
		tp.Namespaces = tp.Graph.Namespaces
	} else {
		tp.Namespaces = s.collectNamespaces(r.Context(), be)
	}
	s.render(w, http.StatusOK, "topology-page", tp)
}

// --- Promotions Matrix & Freeze Windows ---

type promotionsPage struct {
	navPage
	Matrix         *promote.Matrix
	ProtectionOnly bool
	CanPromote     bool
	CanFreeze      bool
	Requests       []requestView
	Pipelines      []release.Pipeline
	Release        releaseSection
	Groups         []pipelineGroup
	LaneCount      int
	InFlight       int
	OpenRequests   int
	Frozen         int
	View           string // "" (lanes) or "matrix"
	DemoPush       bool
	DemoApps       []string
	// TL is the release timeline, and Inspector what its selected app
	// waits for.
	TL        *timeline
	Inspector *inspectorView
}

// requestView is a promotion request and what the viewer may do with it.
type requestView struct {
	release.Request
	CanApprove bool
	CanReject  bool
	CanCancel  bool
	// CanBreakGlass: the request is approved but waits for its gates (a
	// freeze-gate's proof, a soak), and the user may release it now.
	CanBreakGlass  bool
	ProtectionOnly bool
	// WhyNot explains to a would-be approver why they cannot approve.
	WhyNot string
	// For a pending request, what approving it would do now: release it at
	// once (Judged, with both empty), wait for its gates (AfterWait, which
	// break-glass can skip once approved), or not make it (AfterBlocked).
	Judged                  bool
	AfterWait, AfterBlocked string
}

func (s *Server) buildPromotionsPage(r *http.Request) promotionsPage {
	// The page judges every lane at once, like a pass of the controller:
	// read each cluster's freeze and lists once.
	r = r.WithContext(store.WithPassCache(r.Context()))
	nav := s.buildNav(r, "promotions")
	ref := store.ObjectRef{Kind: "OCIRepository", Namespace: "flux-system"}
	pp := promotionsPage{
		navPage:    nav,
		Matrix:     s.buildMatrix(r),
		CanPromote: s.opts.Actions && s.allowed(r, authz.VerbPromote, ref),
		CanFreeze:  s.opts.Actions && s.allowed(r, authz.VerbFreeze, ref),
		View:       r.URL.Query().Get("view"),
		DemoPush:   s.opts.DemoPush != nil,
		DemoApps:   s.opts.DemoApps,
	}
	f := s.buildFleet(r.Context())
	pp.Groups = s.groupLanes(s.buildLanes(r, pp.Matrix, f))
	if rel := s.opts.Release; rel != nil {
		pp.Requests = s.requestViews(r, rel)
	}
	pp.TL = s.buildTimeline(r, &pp)
	pp.Inspector = s.inspector(r, pp.TL)
	for _, ci := range pp.Matrix.Clusters {
		if ci.Freeze.Active {
			pp.Frozen++
		}
	}
	for _, g := range pp.Groups {
		for _, l := range g.Lanes {
			pp.LaneCount++
			if l.InFlight {
				pp.InFlight++
			}
		}
	}
	if rel := s.opts.Release; rel != nil {
		pp.Pipelines = rel.Policy.Pipelines
		pp.ProtectionOnly = len(pp.Pipelines) > 0
		for _, pl := range pp.Pipelines {
			if pl.ProvingCluster == "" {
				pp.ProtectionOnly = false
				break
			}
		}
		pp.Release = s.releaseSection(r, rel)
		for _, rq := range pp.Requests {
			if rq.Status == release.RequestPending {
				pp.OpenRequests++
			}
		}
	}
	return pp
}

func (s *Server) handlePromotions(w http.ResponseWriter, r *http.Request) {
	s.render(w, http.StatusOK, "promotions-page", s.buildPromotionsPage(r))
}

func (s *Server) handlePromotionsFragment(w http.ResponseWriter, r *http.Request) {
	pp := s.buildPromotionsPage(r)
	if pp.Inspector != nil {
		pp.Inspector.OOB = true
	}
	s.render(w, http.StatusOK, "promotions-live", pp)
}

// handleReleaseInspector renders what the timeline's selected app waits
// for (?lane=).
func (s *Server) handleReleaseInspector(w http.ResponseWriter, r *http.Request) {
	pp := s.buildPromotionsPage(r)
	if pp.Inspector == nil {
		http.NotFound(w, r)
		return
	}
	s.render(w, http.StatusOK, "release-inspector", pp.Inspector)
}

func (s *Server) handleDemoPush(w http.ResponseWriter, r *http.Request) {
	if s.opts.DemoPush == nil {
		http.Error(w, "demo push not enabled", http.StatusNotFound)
		return
	}
	if err := r.ParseForm(); err != nil {
		s.render(w, http.StatusBadRequest, "toast", toast{Error: true, Message: err.Error()})
		return
	}
	target := r.FormValue("app")
	msg, err := s.opts.DemoPush(r.Context(), target)
	if err != nil {
		s.render(w, http.StatusBadRequest, "toast", toast{Error: true, Message: err.Error()})
		return
	}
	if s.opts.Release != nil {
		s.opts.Release.InvalidateHeadCache()
	}
	s.render(w, http.StatusOK, "toast", toast{Message: msg})
}

type promotePreviewData struct {
	Plan              *promote.Plan
	Gate              release.Gate
	CanPromote        bool
	CanOverrideFreeze bool
	CanOverrideGates  bool
	Actions           bool // actions are enabled at all
	// DirectPatch, when set, is why the target cannot be patched directly:
	// a Kustomization applies it. The direct patch mode is then not offered.
	DirectPatch *release.DirectPatchError
	Err         error
}

func (s *Server) handlePromotePreview(w http.ResponseWriter, r *http.Request) {
	if s.opts.Clusters == nil || s.opts.Release == nil {
		s.render(w, http.StatusBadRequest, "promote-modal", promotePreviewData{Err: errors.New("release promotion service not configured")})
		return
	}
	q := r.URL.Query()
	rel := s.opts.Release
	plan, err := rel.Plan(r.Context(), q.Get("kind"), q.Get("ns"), q.Get("name"), q.Get("from"), q.Get("to"))
	data := promotePreviewData{Plan: plan, Err: err, Actions: s.opts.Actions}
	if err == nil {
		data.Gate = rel.Gate(r.Context(), plan)
		ctx := authz.WithClusterTier(r.Context(), plan.ToTier)
		ref := store.ObjectRef{Kind: plan.Kind, Namespace: plan.Namespace, Name: plan.Name}
		verb := authz.VerbPromote
		if data.Gate.NeedsApproval() {
			verb = authz.VerbRequestPromotion
		}
		data.CanPromote = !data.Gate.Stage.ProtectionOnly() && s.opts.Actions && s.allowedCtx(ctx, r, verb, ref)
		data.CanOverrideFreeze = data.CanPromote && plan.ToFrozen && !data.Gate.NeedsApproval() && s.allowedCtx(ctx, r, authz.VerbOverrideFreeze, ref)
		data.CanOverrideGates = data.CanPromote && !data.Gate.NeedsApproval() && !data.Gate.Ready() && !data.Gate.NothingToRelease() && s.allowedCtx(ctx, r, authz.VerbOverrideGates, ref)
		if !plan.Offers(release.ModeFreezeGate) {
			if err := rel.Exec.CheckDirectPatch(r.Context(), plan); err != nil {
				errors.As(err, &data.DirectPatch)
				if data.DirectPatch != nil {
					shown := *plan // the executor refuses it anyway; do not offer it
					shown.AvailableModes = slices.DeleteFunc(slices.Clone(plan.AvailableModes), func(m string) bool { return m == release.ModeClusterPatch })
					data.Plan = &shown
				}
			}
		}
	}
	s.render(w, http.StatusOK, "promote-modal", data)
}

func (s *Server) handlePromoteExecute(w http.ResponseWriter, r *http.Request) {
	if !s.opts.Actions {
		s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: "Actions are disabled (start fluxcd-ui with --enable-actions)."})
		return
	}
	if s.opts.Clusters == nil || s.opts.Release == nil {
		s.render(w, http.StatusBadRequest, "toast", toast{Error: true, Message: "Release promotion service not configured."})
		return
	}
	if err := r.ParseForm(); err != nil {
		s.render(w, http.StatusBadRequest, "toast", toast{Error: true, Message: "Invalid form payload."})
		return
	}
	kindID := r.FormValue("kind")
	ns := r.FormValue("ns")
	name := r.FormValue("name")
	fromCluster := r.FormValue("from")
	toCluster := r.FormValue("to")
	mode := r.FormValue("mode")
	forceFrozen := r.FormValue("override_freeze") == "1"
	forceGates := r.FormValue("override_gates") == "1"

	rel := s.opts.Release
	plan, err := rel.Plan(r.Context(), kindID, ns, name, fromCluster, toCluster)
	if err != nil {
		s.render(w, http.StatusBadRequest, "toast", toast{Error: true, Message: err.Error()})
		return
	}

	id := s.identity(r)
	if s.requireUserHeader(id) {
		s.render(w, http.StatusUnauthorized, "toast", toast{Error: true, Message: "Not authenticated."})
		return
	}
	authCtx := authz.WithClusterTier(r.Context(), plan.ToTier)
	ref := store.ObjectRef{Kind: plan.Kind, Namespace: ns, Name: name}
	gate := rel.Gate(r.Context(), plan)
	if gate.Stage.ProtectionOnly() {
		s.render(w, http.StatusConflict, "toast", toast{Error: true, Message: "GitLab initiates this deployment. The controller checks each target and requests approvals automatically."})
		return
	}
	if gate.FreezeGate != (mode == release.ModeFreezeGate) {
		s.render(w, http.StatusConflict, "toast", toast{Error: true, Message: "Release mode has changed. Review the current pipeline."})
		return
	}
	if reviewed := r.FormValue("reviewed"); reviewed != "" && reviewed != strings.Join([]string{plan.FromVersion, plan.FromDigest, plan.ToVersion, plan.ToDigest, plan.PendingDigest}, "|") {
		s.render(w, http.StatusConflict, "toast", toast{Error: true, Message: "Build changed during review. Reopen the promotion to review the current build."})
		return
	}
	if gate.FreezeGate && !gate.NothingToRelease() && plan.PendingDigest == "" {
		s.render(w, http.StatusConflict, "toast", toast{Error: true, Message: "Primary digest unavailable. Check registry access before releasing."})
		return
	}

	// Releasing a gate with nothing waiting would only fetch the build the
	// primary already runs, then verify a build that never changed: refuse
	// it before any request or break-glass, which cannot make it useful.
	if gate.NothingToRelease() {
		s.render(w, http.StatusConflict, "toast", toast{Error: true, Message: fmt.Sprintf("Nothing to release: %s already runs the build its tag holds (%s).", plan.ToCluster, plan.ToLabel)})
		return
	}

	// A stage that requires approval turns the promotion into a request.
	if gate.NeedsApproval() {
		if err := s.authorize(authCtx, id, authz.VerbRequestPromotion, ref); err != nil {
			s.recordAudit(r, toCluster, "request-promotion", ref.String(), plan.FromVersion, audit.StatusDenied, err)
			s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: err.Error()})
			return
		}
		req, created, err := rel.Request(r.Context(), plan, mode, gate, id, "")
		if err != nil {
			if dp := (*release.DirectPatchError)(nil); errors.As(err, &dp) {
				s.recordAudit(r, toCluster, "request-promotion", ref.String(), mode, audit.StatusDenied, err)
				s.render(w, http.StatusConflict, "toast", toast{Error: true, Message: "Not promoted: " + err.Error() + "."})
				return
			}
			s.render(w, http.StatusInternalServerError, "toast", toast{Error: true, Message: "Requesting the promotion failed: " + err.Error()})
			return
		}
		s.notifyRequest(r, req, created)
		msg := fmt.Sprintf("Promotion of %s %s into %s requested: it needs %d approval(s)", req.Target(), req.Shown(), req.To, req.MinApprovals)
		if len(req.Groups) > 0 {
			msg += " from " + strings.Join(req.Groups, ", ")
		}
		if !created {
			msg = fmt.Sprintf("A request to promote %s %s into %s is already open (%s).", req.Target(), req.Shown(), req.To, req.Status)
		}
		w.Header().Set("HX-Refresh", "true")
		s.render(w, http.StatusAccepted, "toast", toast{Message: msg + "."})
		return
	}

	if err := s.authorize(authCtx, id, authz.VerbPromote, ref); err != nil {
		s.recordAudit(r, toCluster, "promote", ref.String(), fmt.Sprintf("%s -> %s (%s)", plan.ToLabel, plan.FromLabel, mode), audit.StatusDenied, err)
		s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: err.Error()})
		return
	}
	if plan.ToFrozen {
		if !forceFrozen {
			s.render(w, http.StatusConflict, "toast", toast{Error: true, Message: fmt.Sprintf("Cluster %s is frozen! Unfreeze it before promoting.", toCluster)})
			return
		}
		// Bypassing a freeze is a separate, stronger permission than
		// promoting: with group roles, only admins hold it.
		if err := s.authorize(authCtx, id, authz.VerbOverrideFreeze, ref); err != nil {
			s.recordAudit(r, toCluster, "promote", ref.String(), "freeze override refused", audit.StatusDenied, err)
			s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: "Only admins may promote into a frozen cluster: " + err.Error()})
			return
		}
	}
	gateNote := ""
	if !gate.Ready() {
		blocker := gate.Blocker(plan.FromVersion, plan.FromLabel, plan.FromCluster)
		if !forceGates {
			s.render(w, http.StatusConflict, "toast", toast{Error: true, Message: fmt.Sprintf("Pipeline %s: %s.", gate.Stage.Pipeline.Name, blocker)})
			return
		}
		if gate.FreezeGate {
			// Releasing a build its backup has not proven (or soaked) is
			// break-glass: admins only, with a reason for the audit log.
			if err := s.authorize(authCtx, id, authz.VerbOverrideGates, ref); err != nil {
				s.recordAudit(r, toCluster, "promote", ref.String(), "break-glass release refused ("+blocker+")", audit.StatusDenied, err)
				s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: fmt.Sprintf("Only admins may release a build before %s proves it: %v", plan.FromCluster, err)})
				return
			}
			reason := strings.Join(strings.Fields(r.FormValue("reason")), " ")
			if reason == "" {
				s.render(w, http.StatusBadRequest, "toast", toast{Error: true, Message: "Give the reason for releasing now: it goes in the audit log."})
				return
			}
			gateNote = "BREAK-GLASS (" + blocker + "; reason: " + reason + "): "
		} else {
			if err := s.authorize(authCtx, id, authz.VerbOverrideGates, ref); err != nil {
				s.recordAudit(r, toCluster, "promote", ref.String(), "soak override refused", audit.StatusDenied, err)
				s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: "Only admins may skip a pipeline's soak time: " + err.Error()})
				return
			}
			gateNote = "SOAK OVERRIDE (" + blocker + "): "
		}
	}

	detail, err := rel.Exec.Execute(r.Context(), plan, mode, id.User, forceFrozen)
	if dp := (*release.DirectPatchError)(nil); errors.As(err, &dp) {
		// Refused before anything changed: not a failed promotion.
		s.recordAudit(r, toCluster, "promote", ref.String(), mode, audit.StatusDenied, err)
		s.render(w, http.StatusConflict, "toast", toast{Error: true, Message: "Not promoted: " + err.Error() + "."})
		return
	}
	if err != nil {
		s.recordAudit(r, toCluster, "promote", ref.String(), mode, audit.StatusError, err)
		s.notifyPromotion(r, plan, mode, "", err)
		s.render(w, http.StatusInternalServerError, "toast", toast{Error: true, Message: "Promotion failed: " + err.Error()})
		return
	}
	detail = gateNote + detail
	deployment := rel.Promoted(r.Context(), plan, mode, release.TriggerManual, cmp.Or(id.User, "anonymous"))
	s.recordAudit(r, toCluster, "promote", ref.String(), detail, audit.StatusOK, nil, deployment.AuditRef())
	s.notifyPromotion(r, plan, mode, detail, nil)
	w.Header().Set("HX-Refresh", "true")
	s.render(w, http.StatusOK, "toast", toast{Message: detail})
}

// requestViews lists the promotion requests worth showing: open ones and
// the latest decided ones.
func (s *Server) requestViews(r *http.Request, rel *release.Service) []requestView {
	all, err := rel.Requests.List(r.Context())
	if err != nil {
		s.log.Warn("listing promotion requests", "err", err)
		return nil
	}
	id := s.identity(r)
	var out []requestView
	closed := 0
	// An unrelated burst of releases must not hide the latest rejection
	// for a different target from the timeline.
	seen := map[string]bool{}
	for _, req := range all {
		key := req.KindID + "/" + req.Namespace + "/" + req.Name + "/" + req.To
		latest := !seen[key]
		seen[key] = true
		if !req.Status.Open() {
			if closed++; closed > 8 && !(latest && req.Status == release.RequestRejected) {
				continue
			}
		}
		v := requestView{Request: req}
		if req.Status.Open() {
			stage, _ := rel.StageOf(r.Context(), req.KindID, req.Kind, req.Namespace, req.Name, req.To)
			v.ProtectionOnly = stage.ProtectionOnly()
		}
		if req.Status == release.RequestPending {
			v.Judged = true
			v.AfterWait, v.AfterBlocked = rel.ApprovalOutlook(r.Context(), req)
		}
		if req.Status.Open() && s.opts.Actions {
			ctx := authz.WithClusterTier(r.Context(), req.ToTier)
			ref := store.ObjectRef{Kind: req.Kind, Namespace: req.Namespace, Name: req.Name}
			allowed := s.allowedCtx(ctx, r, authz.VerbApprove, ref)
			why := req.CanDecide(id)
			switch {
			case !allowed:
				v.WhyNot = "You may not approve promotions into " + req.To + "."
			case why != nil:
				v.WhyNot = strings.ToUpper(why.Error()[:1]) + why.Error()[1:] + "."
			case req.HasApproved(id.User):
				v.WhyNot = "You approved this request."
			}
			v.CanApprove = allowed && why == nil && !req.HasApproved(id.User) && req.Status == release.RequestPending
			v.CanReject = allowed && why == nil
			v.CanCancel = id.User != "" && id.User == req.RequestedBy
			v.CanBreakGlass = !v.ProtectionOnly && req.Status == release.RequestApproved && req.Waiting != "" &&
				(s.opts.Clusters == nil || !s.opts.Clusters.FreezeOf(req.To).Covers(req.Namespace)) &&
				s.allowedCtx(ctx, r, authz.VerbOverrideGates, ref)
		}
		out = append(out, v)
	}
	return out
}

func (s *Server) handleRequestAction(w http.ResponseWriter, r *http.Request) {
	if !s.opts.Actions || s.opts.Release == nil {
		s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: "Actions are disabled (start fluxcd-ui with --enable-actions)."})
		return
	}
	rel := s.opts.Release
	reqID, action := r.PathValue("id"), r.PathValue("action")
	req, err := rel.Requests.Get(r.Context(), reqID)
	if err != nil {
		s.render(w, http.StatusNotFound, "toast", toast{Error: true, Message: err.Error()})
		return
	}
	_ = r.ParseForm()
	comment := strings.TrimSpace(r.FormValue("comment"))
	id := s.identity(r)
	if s.requireUserHeader(id) {
		s.render(w, http.StatusUnauthorized, "toast", toast{Error: true, Message: "Not authenticated."})
		return
	}
	authCtx := authz.WithClusterTier(r.Context(), req.ToTier)
	ref := store.ObjectRef{Kind: req.Kind, Namespace: req.Namespace, Name: req.Name}

	var msg string
	switch action {
	case "approve", "reject":
		if err := s.authorize(authCtx, id, authz.VerbApprove, ref); err != nil {
			s.recordAudit(r, req.To, action, ref.String(), "request "+req.ID, audit.StatusDenied, err)
			s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: err.Error()})
			return
		}
		if action == "approve" {
			_, msg, err = rel.Approve(r.Context(), reqID, id, comment)
		} else {
			_, err = rel.Reject(r.Context(), reqID, id, comment)
			msg = "Rejected the promotion of " + req.Target() + " " + req.Shown() + " into " + req.To + "."
		}
	case "cancel":
		_, err = rel.Cancel(r.Context(), reqID, id)
		msg = "Cancelled the request."
	case "break-glass":
		// Releasing an approved promotion before its gates allow it is
		// admins' alone, with a reason for the audit log.
		if err := s.authorize(authCtx, id, authz.VerbOverrideGates, ref); err != nil {
			s.recordAudit(r, req.To, "break-glass", ref.String(), "request "+req.ID+" ("+req.Waiting+")", audit.StatusDenied, err)
			s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: "Only admins may release an approved request before its gates allow it: " + err.Error()})
			return
		}
		if strings.TrimSpace(r.FormValue("reason")) == "" {
			s.render(w, http.StatusBadRequest, "toast", toast{Error: true, Message: "Give the reason for releasing now: it goes in the audit log."})
			return
		}
		var done release.Request
		done, msg, err = rel.BreakGlass(r.Context(), reqID, id, r.FormValue("reason"))
		if err == nil && done.Status != release.RequestExecuted {
			// Its gates allowed it meanwhile, or it is still waiting: say so.
			msg = cmp.Or(msg, "Request "+string(done.Status)+".")
		}
	default:
		http.NotFound(w, r)
		return
	}
	if err != nil {
		status := http.StatusConflict
		if errors.Is(err, release.ErrNoRequest) {
			status = http.StatusNotFound
		}
		s.render(w, status, "toast", toast{Error: true, Message: err.Error()})
		return
	}
	s.notifyRequestAction(r, req, action, comment, msg)
	w.Header().Set("HX-Refresh", "true")
	s.render(w, http.StatusOK, "toast", toast{Message: msg})
}

func (s *Server) handleClusterFreeze(w http.ResponseWriter, r *http.Request) {
	if !s.opts.Actions || s.opts.Clusters == nil {
		s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: "Freeze actions require --enable-actions."})
		return
	}
	name := r.PathValue("cluster")
	cl, ok := s.opts.Clusters.Get(name)
	if !ok {
		http.NotFound(w, r)
		return
	}
	id := s.identity(r)
	if s.requireUserHeader(id) {
		s.render(w, http.StatusUnauthorized, "toast", toast{Error: true, Message: "Not authenticated."})
		return
	}
	authCtx := authz.WithClusterTier(r.Context(), cl.Config.Tier)
	ref := store.ObjectRef{Kind: "Kustomization", Namespace: "", Name: name}
	if err := s.authorize(authCtx, id, authz.VerbFreeze, ref); err != nil {
		s.recordAudit(r, name, "freeze", "cluster/"+name, "", audit.StatusDenied, err)
		s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: err.Error()})
		return
	}
	_ = r.ParseForm()
	reason := r.FormValue("reason")
	dur, _ := time.ParseDuration(r.FormValue("duration"))
	fs, err := s.opts.Clusters.FreezeWith(r.Context(), name, cluster.FreezeOptions{
		Reason: reason, By: id.User, Duration: dur, Namespaces: splitList(r.FormValue("namespaces")),
	})
	if errors.Is(err, cluster.ErrAlreadyFrozen) {
		s.render(w, http.StatusConflict, "toast", toast{Error: true, Message: fmt.Sprintf("Cluster %s is already frozen.", name)})
		return
	}
	if err != nil {
		s.recordAudit(r, name, "freeze", "cluster/"+name, reason, audit.StatusError, err)
		msg := "Freeze failed: " + err.Error()
		if len(fs.Targets) > 0 {
			msg += fmt.Sprintf(" (%d resources were suspended and stay frozen until you unfreeze.)", len(fs.Targets))
			w.Header().Set("HX-Refresh", "true")
		}
		s.render(w, http.StatusInternalServerError, "toast", toast{Error: true, Message: msg})
		return
	}
	detail := fmt.Sprintf("Frozen %s (%d resources suspended): %s", name, len(fs.Targets), fs.Reason)
	if len(fs.Namespaces) > 0 {
		detail = fmt.Sprintf("Frozen namespaces %s of %s (%d resources suspended): %s", strings.Join(fs.Namespaces, ", "), name, len(fs.Targets), fs.Reason)
	}
	s.recordAudit(r, name, "freeze", "cluster/"+name, detail, audit.StatusOK, nil)
	s.notifyFreeze(r, name, fs)
	w.Header().Set("HX-Refresh", "true")
	s.render(w, http.StatusOK, "toast", toast{Message: detail})
}

func (s *Server) handleClusterUnfreeze(w http.ResponseWriter, r *http.Request) {
	if !s.opts.Actions || s.opts.Clusters == nil {
		s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: "Freeze actions require --enable-actions."})
		return
	}
	name := r.PathValue("cluster")
	cl, ok := s.opts.Clusters.Get(name)
	if !ok {
		http.NotFound(w, r)
		return
	}
	id := s.identity(r)
	if s.requireUserHeader(id) {
		s.render(w, http.StatusUnauthorized, "toast", toast{Error: true, Message: "Not authenticated."})
		return
	}
	authCtx := authz.WithClusterTier(r.Context(), cl.Config.Tier)
	ref := store.ObjectRef{Kind: "Kustomization", Namespace: "", Name: name}
	if err := s.authorize(authCtx, id, authz.VerbFreeze, ref); err != nil {
		s.recordAudit(r, name, "unfreeze", "cluster/"+name, "", audit.StatusDenied, err)
		s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: err.Error()})
		return
	}
	freeze := s.opts.Clusters.FreezeOf(name)
	window := freeze.Window
	n, err := s.opts.Clusters.Unfreeze(r.Context(), name)
	if err == nil && window != "" && s.opts.Release != nil {
		// Lifted by hand: the window does not freeze it again this time.
		s.opts.Release.WindowUnfrozen(r.Context(), name, window)
	}
	if err != nil {
		s.recordAudit(r, name, "unfreeze", "cluster/"+name, "", audit.StatusError, err)
		s.render(w, http.StatusInternalServerError, "toast", toast{Error: true, Message: "Unfreeze failed: " + err.Error()})
		return
	}
	scope := name
	if len(freeze.Namespaces) > 0 {
		scope += " · namespaces " + strings.Join(freeze.Namespaces, ", ")
	}
	detail := fmt.Sprintf("Unfroze %s (%d resources resumed).", scope, n)
	s.recordAudit(r, name, "unfreeze", "cluster/"+name, detail, audit.StatusOK, nil)
	s.notifyUnfreeze(r, name, n)
	w.Header().Set("HX-Refresh", "true")
	s.render(w, http.StatusOK, "toast", toast{Message: detail})
}

// --- Automation, Notifications & Flux Operator View ---

type automationPage struct {
	navPage
	Sections []section
}

func (s *Server) handleAutomation(w http.ResponseWriter, r *http.Request) {
	be, _ := s.backendFor(r)
	ap := automationPage{navPage: s.buildNav(r, "automation")}
	f := parseFilter(r)
	for _, k := range flux.KindsByCategory(flux.CategoryAutomation, flux.CategoryNotifications, flux.CategoryOperator) {
		sec, _ := s.loadSectionWith(r.Context(), be, k, f)
		sec.Cluster = ap.Cluster
		sec.Actions = false // The automation page has no bulk action bar.
		sec.ClusterQS = s.clusterSuffix(ap.Cluster)
		ap.Sections = append(ap.Sections, sec)
	}
	s.render(w, http.StatusOK, "automation-page", ap)
}

// --- Workload / Pod Drilldown, Pod Logs & Rollout Restart ---

type workloadView struct {
	Cluster    string
	Detail     *store.WorkloadDetail
	CanRestart bool
	Err        error
}

func (s *Server) handleWorkload(w http.ResponseWriter, r *http.Request) {
	be, info := s.backendFor(r)
	wb, ok := be.(workloadBackend)
	if !ok {
		s.render(w, http.StatusOK, "workload-detail", workloadView{Err: errors.New("workload inspection is not available")})
		return
	}
	wkind := r.PathValue("wkind")
	wns := r.PathValue("wns")
	wname := r.PathValue("wname")
	det, err := wb.WorkloadPods(r.Context(), wkind, wns, wname)
	authCtx := authz.WithClusterTier(r.Context(), info.Tier)
	canRestart := s.opts.Actions && s.allowedCtx(authCtx, r, authz.VerbRestart, store.ObjectRef{Kind: wkind, Namespace: wns, Name: wname})
	s.render(w, http.StatusOK, "workload-detail", workloadView{
		Cluster:    s.selectedCluster(r),
		Detail:     det,
		CanRestart: canRestart,
		Err:        err,
	})
}

type podLogsView struct {
	Pod       string
	Container string
	Previous  bool
	Logs      string
	Err       error
}

func (s *Server) handlePodLogs(w http.ResponseWriter, r *http.Request) {
	be, _ := s.backendFor(r)
	wb, ok := be.(workloadBackend)
	if !ok {
		s.render(w, http.StatusOK, "pod-logs", podLogsView{Err: errors.New("pod logs unavailable")})
		return
	}
	q := r.URL.Query()
	ns, pod, container := q.Get("ns"), q.Get("pod"), q.Get("container")
	prev := q.Get("previous") == "1"
	logs, err := wb.PodLogs(r.Context(), ns, pod, container, prev, 300)
	s.render(w, http.StatusOK, "pod-logs", podLogsView{
		Pod: pod, Container: container, Previous: prev, Logs: logs, Err: err,
	})
}

func (s *Server) handleWorkloadRestart(w http.ResponseWriter, r *http.Request) {
	if !s.opts.Actions {
		s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: "Actions are disabled."})
		return
	}
	be, info := s.backendFor(r)
	wb, ok := be.(workloadBackend)
	if !ok {
		s.render(w, http.StatusNotImplemented, "toast", toast{Error: true, Message: "Workload restart unavailable."})
		return
	}
	wkind, wns, wname := r.PathValue("wkind"), r.PathValue("wns"), r.PathValue("wname")
	id := s.identity(r)
	if s.requireUserHeader(id) {
		s.render(w, http.StatusUnauthorized, "toast", toast{Error: true, Message: "Not authenticated."})
		return
	}
	authCtx := authz.WithClusterTier(r.Context(), info.Tier)
	ref := store.ObjectRef{Kind: wkind, Namespace: wns, Name: wname}
	if err := s.authorize(authCtx, id, authz.VerbRestart, ref); err != nil {
		s.recordAudit(r, info.Name, "restart", ref.String(), "", audit.StatusDenied, err)
		s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: err.Error()})
		return
	}
	if err := wb.RolloutRestart(r.Context(), wkind, wns, wname); err != nil {
		s.recordAudit(r, info.Name, "restart", ref.String(), "", audit.StatusError, err)
		s.render(w, http.StatusInternalServerError, "toast", toast{Error: true, Message: "Restart failed: " + err.Error()})
		return
	}
	msg := fmt.Sprintf("Triggered rollout restart for %s %s/%s.", wkind, wns, wname)
	s.recordAudit(r, info.Name, "restart", ref.String(), msg, audit.StatusOK, nil)
	s.render(w, http.StatusOK, "toast", toast{Message: msg})
}

// --- HelmRelease Revision-to-Revision Diff ---

type releaseDiffView struct {
	Diff *store.ReleaseDiff
	Err  error
}

func (s *Server) handleReleaseDiff(w http.ResponseWriter, r *http.Request) {
	if !s.opts.ReleaseContent {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	be, info := s.backendFor(r)
	hb, ok := be.(helmDiffBackend)
	if !ok {
		s.render(w, http.StatusOK, "release-diff", releaseDiffView{Err: errors.New("Helm revision diff unavailable")})
		return
	}
	ns, name := r.PathValue("namespace"), r.PathValue("name")
	id := s.identity(r)
	if s.requireUserHeader(id) {
		s.render(w, http.StatusUnauthorized, "release-diff", releaseDiffView{Err: errors.New("not authenticated")})
		return
	}
	ref := store.ObjectRef{Kind: "HelmRelease", Namespace: ns, Name: name}
	if err := s.authorize(authz.WithClusterTier(r.Context(), info.Tier), id, authz.VerbInspect, ref); err != nil {
		s.render(w, http.StatusForbidden, "release-diff", releaseDiffView{Err: err})
		return
	}
	if k, ok := flux.KindByID("helmreleases"); ok {
		if d, err := be.Get(r.Context(), k, ns, name); err == nil && d.RemoteTarget != "" {
			s.render(w, http.StatusOK, "release-diff", releaseDiffView{
				Err: fmt.Errorf("this HelmRelease deploys to a remote cluster via kubeconfig Secret %q; revision diffs are not queried from the management cluster", d.RemoteTarget),
			})
			return
		}
	}
	fromRev, _ := strconv.Atoi(r.URL.Query().Get("from"))
	toRev, _ := strconv.Atoi(r.URL.Query().Get("to"))
	if fromRev <= 0 || toRev <= 0 {
		s.render(w, http.StatusBadRequest, "release-diff", releaseDiffView{Err: errors.New("specify valid ?from= and ?to= revision numbers")})
		return
	}
	d, err := hb.HelmReleaseDiff(r.Context(), ns, name, fromRev, toRev)
	s.render(w, http.StatusOK, "release-diff", releaseDiffView{Diff: d, Err: err})
}

// --- Bulk Actions ---

func (s *Server) handleBulkAction(w http.ResponseWriter, r *http.Request) {
	if !s.opts.Actions {
		s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: "Actions are disabled."})
		return
	}
	if err := r.ParseForm(); err != nil {
		s.render(w, http.StatusBadRequest, "toast", toast{Error: true, Message: "Invalid request."})
		return
	}
	action := r.PathValue("action")
	items := r.Form["item"] // format: kindID/namespace/name
	if len(items) == 0 {
		s.render(w, http.StatusBadRequest, "toast", toast{Error: true, Message: "No objects selected."})
		return
	}
	be, info := s.backendFor(r)
	id := s.identity(r)
	if s.requireUserHeader(id) {
		s.render(w, http.StatusUnauthorized, "toast", toast{Error: true, Message: "Not authenticated."})
		return
	}
	authCtx := authz.WithClusterTier(r.Context(), info.Tier)
	okCount, failCount, gated := 0, 0, 0
	for _, raw := range items {
		parts := strings.SplitN(raw, "/", 3)
		if len(parts) != 3 {
			continue
		}
		k, ok := flux.KindByID(parts[0])
		if !ok {
			continue
		}
		ns, name := parts[1], parts[2]
		ref := store.ObjectRef{Kind: k.GVK.Kind, Namespace: ns, Name: name}
		var err error
		switch action {
		case "reconcile":
			if err = s.authorize(authCtx, id, authz.VerbReconcile, ref); err == nil {
				var refs []store.ObjectRef
				if refs, err = be.ReconcilePlan(r.Context(), k, ns, name, false); err == nil {
					err = be.RequestReconcile(r.Context(), refs)
				}
			}
		case "suspend", "resume":
			if err = s.authorize(authCtx, id, authz.VerbSuspend, ref); err == nil && action == "resume" {
				if err = s.gateHeld(r.Context(), be, k, ref, info.Name); errors.As(err, &gateHeldError{}) {
					gated++
				}
			}
			if err == nil {
				err = be.SetSuspended(r.Context(), k, ns, name, action == "suspend")
			}
		default:
			http.NotFound(w, r)
			return
		}
		if err != nil {
			failCount++
			st := audit.StatusError
			if errors.As(err, &gateHeldError{}) {
				st = audit.StatusDenied
			}
			s.recordAudit(r, info.Name, "bulk-"+action, ref.String(), "", st, err)
		} else {
			okCount++
			s.recordAudit(r, info.Name, "bulk-"+action, ref.String(), "bulk action", audit.StatusOK, nil)
		}
	}
	msg := fmt.Sprintf("Bulk %s completed: %d succeeded", action, okCount)
	if failCount > 0 {
		msg += fmt.Sprintf(", %d failed", failCount)
	}
	if gated > 0 {
		msg += fmt.Sprintf(" (%d held by a freeze gate: use Release gate on Releases)", gated)
	}
	s.render(w, http.StatusOK, "toast", toast{Message: msg + ".", Error: failCount > 0 && okCount == 0})
}

// --- Cmd+K Command Palette Search API ---

type searchItem struct {
	Cluster   string `json:"cluster"`
	KindID    string `json:"kindId"`
	Kind      string `json:"kind"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	State     string `json:"state"`
	Revision  string `json:"revision"`
	URL       string `json:"url"`
}

func (s *Server) handleSearchAPI(w http.ResponseWriter, r *http.Request) {
	be, info := s.backendFor(r)
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	var out []searchItem
	suffix := s.clusterSuffix(s.selectedCluster(r))
	for _, k := range flux.Kinds {
		if !be.State(k.ID).Synced {
			continue
		}
		rows, err := be.List(r.Context(), k)
		if err != nil {
			continue
		}
		for _, row := range rows {
			hay := strings.ToLower(k.GVK.Kind + " " + row.Namespace + "/" + row.Name + " " + row.Revision)
			if q != "" && !strings.Contains(hay, q) {
				continue
			}
			out = append(out, searchItem{
				Cluster:   info.Name,
				KindID:    k.ID,
				Kind:      k.GVK.Kind,
				Namespace: row.Namespace,
				Name:      row.Name,
				State:     string(row.Status.State),
				Revision:  flux.ShortRevision(row.Revision),
				URL:       objectPath(k, row.Namespace, row.Name) + suffix,
			})
			if len(out) >= 40 {
				break
			}
		}
		if len(out) >= 40 {
			break
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func (s *Server) collectNamespaces(ctx context.Context, be Backend) []string {
	nsSet := map[string]bool{}
	for _, k := range flux.Kinds {
		if !be.State(k.ID).Synced {
			continue
		}
		if rows, err := be.List(ctx, k); err == nil {
			for _, r := range rows {
				nsSet[r.Namespace] = true
			}
		}
	}
	out := make([]string, 0, len(nsSet))
	for ns := range nsSet {
		out = append(out, ns)
	}
	return out
}

func (s *Server) requireUserHeader(id authz.Identity) bool {
	return s.opts.UserHeader != "" && !s.opts.OIDCEnabled && id.User == ""
}
