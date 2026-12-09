package web

import (
	"cmp"
	"fmt"
	"net/http"

	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/notify"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
)

// notify sends ev through the configured Notifier, if any.
func (s *Server) notify(ev notify.Event) {
	s.opts.Notifier.Notify(ev)
}

// clusterTier returns the tier of a cluster, or "" if unknown.
func (s *Server) clusterTier(name string) string {
	if s.opts.Clusters == nil {
		return ""
	}
	if cl, ok := s.opts.Clusters.Get(name); ok {
		return cl.Config.Tier
	}
	return ""
}

func (s *Server) notifyFreeze(r *http.Request, name string, fs cluster.FreezeState) {
	ev := notify.Event{
		Type:    notify.TypeFreeze,
		Title:   "Cluster " + name + " is frozen",
		Text:    cmp.Or(fs.Reason, "No reason given."),
		Cluster: name, Tier: s.clusterTier(name),
		By:     cmp.Or(s.identity(r).User, fs.By),
		Link:   notify.ClusterLink(name),
		Fields: map[string]string{"Suspended objects": fmt.Sprint(len(fs.Targets))},
	}
	if !fs.ExpiresAt.IsZero() {
		ev.Fields["Until"] = fs.ExpiresAt.UTC().Format("2006-01-02 15:04 UTC")
	}
	s.notify(ev)
}

func (s *Server) notifyUnfreeze(r *http.Request, name string, resumed int) {
	s.notify(notify.Event{
		Type:    notify.TypeUnfreeze,
		Title:   "Cluster " + name + " is unfrozen",
		Text:    fmt.Sprintf("%d objects resumed.", resumed),
		Cluster: name, Tier: s.clusterTier(name),
		By:   s.identity(r).User,
		Link: notify.ClusterLink(name),
	})
}

// notifyPromotion reports a manual promotion that succeeded (err == nil) or
// failed.
func (s *Server) notifyPromotion(r *http.Request, plan *promote.Plan, mode, detail string, err error) {
	ev := notify.Event{
		Type:    notify.TypePromotion,
		Title:   fmt.Sprintf("Promoted %s %s/%s %s to %s", plan.Kind, plan.Namespace, plan.Name, plan.FromVersion, plan.ToCluster),
		Text:    detail,
		Cluster: plan.ToCluster, Tier: plan.ToTier,
		Kind: plan.Kind, Namespace: plan.Namespace, Name: plan.Name,
		Version: plan.FromVersion,
		By:      cmp.Or(s.identity(r).User, "anonymous"),
		Link:    notify.ObjectLink(plan.ToCluster, plan.KindID, plan.Namespace, plan.Name),
		Fields:  map[string]string{"From": plan.FromCluster, "Previous version": plan.ToVersion, "Mode": mode},
	}
	if err != nil {
		ev.Type = notify.TypePromotionFailed
		ev.Title = fmt.Sprintf("Promotion of %s %s/%s %s to %s failed", plan.Kind, plan.Namespace, plan.Name, plan.FromVersion, plan.ToCluster)
		ev.Text = err.Error()
	}
	s.notify(ev)
}

// notifyRequest reports a new promotion request.
func (s *Server) notifyRequest(r *http.Request, req release.Request, created bool) {
	if !created {
		return
	}
	ev := requestEvent(req, notify.TypeRequest, cmp.Or(s.identity(r).User, req.RequestedBy))
	ev.Title = fmt.Sprintf("Promotion of %s %s into %s requested", req.Target(), req.Version, req.To)
	ev.Text = fmt.Sprintf("Needs %d approval(s).", req.MinApprovals)
	s.notify(ev)
}

// notifyRequestAction reports an approval or rejection of a promotion
// request; msg is what the UI told the user.
func (s *Server) notifyRequestAction(r *http.Request, req release.Request, action, comment, msg string) {
	ev := requestEvent(req, "", s.identity(r).User)
	switch action {
	case "approve":
		ev.Type = notify.TypeApproval
		ev.Title = fmt.Sprintf("%s approved the promotion of %s %s into %s", cmp.Or(ev.By, "Someone"), req.Target(), req.Version, req.To)
	case "reject":
		ev.Type = notify.TypeRejection
		ev.Title = fmt.Sprintf("%s rejected the promotion of %s %s into %s", cmp.Or(ev.By, "Someone"), req.Target(), req.Version, req.To)
	default:
		return
	}
	ev.Text = msg
	if comment != "" {
		ev.Fields["Comment"] = comment
	}
	s.notify(ev)
}

func requestEvent(req release.Request, typ, by string) notify.Event {
	ev := notify.Event{
		Type:    typ,
		Cluster: req.To, Tier: req.ToTier,
		Kind: req.Kind, Namespace: req.Namespace, Name: req.Name,
		Version: req.Version,
		By:      by,
		Link:    notify.PromotionsLink,
		Fields:  map[string]string{"From": req.From, "Request": req.ID, "Requested by": req.RequestedBy},
	}
	if req.PreviousVersion != "" {
		ev.Fields["Previous version"] = req.PreviousVersion
	}
	if req.Pipeline != "" {
		ev.Fields["Pipeline"] = req.Pipeline
	}
	return ev
}
