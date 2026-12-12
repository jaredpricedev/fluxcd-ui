package web

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

type changeReview struct {
	Action, Cluster, Note string
	Rows                  []changeRow
}
type changeRow struct{ Target, Field, Before, After string }

func (p *changeReview) add(target, field, before, after string) {
	p.Rows = append(p.Rows, changeRow{target, field, cmp.Or(before, "Not set"), after})
}

// reviewAction registers the read-only counterpart of each UI action. The
// fingerprint detects changes while the dialog is open. It is not a security
// token: existing clients can still POST directly and writers always authorize.
func (s *Server) reviewAction(path string, apply http.HandlerFunc) {
	review := func(r *http.Request) (changeReview, string, error) {
		if !s.opts.Actions || s.requireUserHeader(s.identity(r)) {
			return changeReview{}, "", errors.New("actions unavailable for this session")
		}
		if err := r.ParseForm(); err != nil {
			return changeReview{}, "", err
		}
		p, err := s.previewChange(r, path)
		if err != nil {
			return p, "", err
		}
		raw, err := json.Marshal(p)
		return p, fmt.Sprintf("%x", sha256.Sum256(raw)), err
	}
	s.mux.HandleFunc("POST /preview"+path, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		p, key, err := review(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		w.Header().Set("X-Flux-Preview", key)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(p)
	})
	s.mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
		if key := r.Header.Get("X-Flux-Preview"); key != "" {
			if _, fresh, err := review(r); err != nil || key != fresh {
				s.render(w, http.StatusConflict, "toast", toast{Error: true, Message: "The preview has changed. Review the current state and try again."})
				return
			}
		}
		apply(w, r)
	})
}

func (s *Server) previewChange(r *http.Request, path string) (changeReview, error) {
	action := r.PathValue("action")
	p := changeReview{Action: strings.ReplaceAll(action, "-", " ")}
	ctx, id := r.Context(), s.identity(r)
	unavailable := errors.New("this action is no longer available. Refresh and check your permissions")
	switch {
	case strings.HasPrefix(path, "/clusters/"):
		p.Cluster = r.PathValue("cluster")
		m := s.opts.Clusters
		if m == nil {
			return p, unavailable
		}
		cl, ok := m.Get(p.Cluster)
		if !ok || cl.Store == nil {
			return p, unavailable
		}
		if err := s.authorize(authz.WithClusterTier(ctx, cl.Config.Tier), id, authz.VerbFreeze, store.ObjectRef{Kind: "Kustomization", Name: p.Cluster}); err != nil {
			return p, err
		}
		fs := m.FreezeOf(p.Cluster)
		freeze := strings.HasSuffix(path, "/freeze")
		if fs.Active == freeze {
			return p, unavailable
		}
		var targets []string
		if freeze {
			p.Action = "freeze"
			ns := splitList(r.FormValue("namespaces"))
			var err error
			targets, err = m.FreezeTargets(ctx, p.Cluster, ns)
			if err != nil {
				return p, err
			}
			p.add(p.Cluster, "Freeze scope", "Open", cmp.Or(strings.Join(ns, ", "), "All namespaces")+" · "+cmp.Or(r.FormValue("duration"), "until lifted"))
			p.Note = cmp.Or(strings.TrimSpace(r.FormValue("reason")), "Maintenance freeze") + ". Already suspended and exempt objects stay unchanged."
		} else {
			p.Action = "unfreeze"
			targets = m.UnfreezeTargets(ctx, cl)
			p.add(p.Cluster, "Freeze scope", cmp.Or(strings.Join(fs.Namespaces, ", "), "All namespaces")+" · "+fs.Reason, "Open")
			p.Note = "Only resources marked by the freeze resume. Eligible releases may proceed."
		}
		for _, t := range targets {
			p.add(t, "spec.suspend + freeze marker", strconv.FormatBool(!freeze), strconv.FormatBool(freeze))
		}
		return p, nil
	case path == "/promotions/unblock":
		rel := s.opts.Release
		if rel == nil || rel.Rollouts == nil {
			return p, unavailable
		}
		obj := r.FormValue("object")
		b, ok := rel.Rollouts.BlockedVersion(ctx, obj, r.FormValue("version"), r.FormValue("digest"))
		parts := strings.Split(obj, "/")
		if !ok || len(parts) != 3 {
			return p, unavailable
		}
		cl, ok := rel.Clusters.Get(b.Cluster)
		if !ok {
			return p, unavailable
		}
		ref := store.ObjectRef{Kind: kindName(parts[0]), Namespace: parts[1], Name: parts[2]}
		if err := s.authorize(authz.WithClusterTier(ctx, cl.Config.Tier), id, authz.VerbPromote, ref); err != nil {
			return p, err
		}
		p.Cluster, p.Action = b.Cluster, "unblock"
		p.add(ref.String(), b.Version+" "+b.Digest, "Blocked", "Eligible for promotion")
		p.Note = b.Reason + ". This removes the block. Other release gates still apply."
		return p, nil
	case strings.HasPrefix(path, "/promotions/requests/"):
		if s.opts.Release == nil {
			return p, unavailable
		}
		for _, v := range s.requestViews(r, s.opts.Release) {
			if v.ID != r.PathValue("id") {
				continue
			}
			p.Cluster = v.To
			target := v.Target()
			switch {
			case action == "approve" && v.CanApprove:
				n := len(v.Approvals)
				p.add(target, "Approvals", fmt.Sprintf("%d of %d", n, v.MinApprovals), fmt.Sprintf("%d of %d", n+1, v.MinApprovals))
				p.Note = "More approvals required before promotion."
				if n+1 >= v.MinApprovals {
					p.Note = cmp.Or(v.AfterBlocked, v.AfterWait, "Final approval can start the release immediately.")
				}
			case action == "break-glass" && v.CanBreakGlass:
				p.add(target, "Gate", v.Waiting, "Override and release now")
				p.Note = "Emergency override · " + r.FormValue("reason")
			case action == "reject" && v.CanReject:
				p.add(target, "Request", string(v.Status), "Rejected")
			case action == "cancel" && v.CanCancel:
				p.add(target, "Request", string(v.Status), "Cancelled")
			default:
				return p, unavailable
			}
			if action == "approve" || action == "break-glass" {
				p.add(target, "Release target · "+v.Mode, v.PreviousShown(), cmp.Or(v.TargetDigest, v.Shown()))
				if v.Mode == "freeze-gate" {
					p.add(target, "spec.suspend at release", "true", "false for one pinned fetch, then true")
					s.reviewGate(r, &p, v.Request)
				}
			} else {
				p.Note = "No cluster changes. This closes the request for " + v.Shown() + "."
			}
			if comment := strings.TrimSpace(r.FormValue("comment")); comment != "" {
				p.add(target, "Decision comment", "—", comment)
			}
			return p, nil
		}
		return p, unavailable
	}
	be, info := s.backendFor(r)
	p.Cluster = info.Name
	ctx = authz.WithClusterTier(ctx, info.Tier)
	if strings.HasPrefix(path, "/workloads/") {
		p.Action = "restart"
		ref := store.ObjectRef{Kind: r.PathValue("wkind"), Namespace: r.PathValue("wns"), Name: r.PathValue("wname")}
		if err := s.authorize(ctx, id, authz.VerbRestart, ref); err != nil {
			return p, err
		}
		reader, ok := be.(interface {
			RestartedAt(context.Context, string, string, string) (string, error)
		})
		if !ok {
			return p, unavailable
		}
		before, err := reader.RestartedAt(ctx, ref.Kind, ref.Namespace, ref.Name)
		if err != nil {
			return p, err
		}
		p.add(ref.String(), "Pod template · kubectl.kubernetes.io/restartedAt", before, "Current UTC time")
		p.Note = "Kubernetes replaces pods according to the workload update strategy."
		return p, nil
	}
	items := []string{r.PathValue("kind") + "/" + r.PathValue("namespace") + "/" + r.PathValue("name")}
	if strings.HasPrefix(path, "/objects/bulk/") {
		items = r.Form["item"]
	}
	if len(items) == 0 {
		return p, unavailable
	}
	for _, item := range items {
		parts := strings.Split(item, "/")
		if len(parts) != 3 {
			return p, unavailable
		}
		k, ok := flux.KindByID(parts[0])
		if !ok {
			return p, unavailable
		}
		ref := store.ObjectRef{Kind: k.GVK.Kind, Namespace: parts[1], Name: parts[2]}
		switch action {
		case "suspend", "resume":
			if err := s.authorize(ctx, id, authz.VerbSuspend, ref); err != nil {
				return p, err
			}
			if action == "resume" {
				if err := s.gateHeld(ctx, be, k, ref, info.Name); err != nil {
					return p, err
				}
			}
			d, err := be.Get(ctx, k, ref.Namespace, ref.Name)
			if err != nil {
				return p, err
			}
			p.add(ref.String(), "spec.suspend", strconv.FormatBool(d.Status.State == flux.StateSuspended), strconv.FormatBool(action == "suspend"))
			ann, err := reviewAnnotations(ctx, be, ref)
			if err != nil {
				return p, err
			}
			if ann[store.FreezeAnnotation] != "" {
				p.add(ref.String(), "Freeze marker", "Managed by freeze", "Removed")
			}
		case "reconcile", "reconcile-with-source", "force-reconcile", "reset":
			if err := s.authorize(ctx, id, authz.VerbReconcile, ref); err != nil {
				return p, err
			}
			refs := []store.ObjectRef{ref}
			fields := []string{"requestedAt"}
			if action == "reconcile" || action == "reconcile-with-source" {
				var err error
				refs, err = be.ReconcilePlan(ctx, k, ref.Namespace, ref.Name, action == "reconcile-with-source")
				if err != nil {
					return p, err
				}
			} else if action == "reset" {
				fields = append(fields, "resetAt")
			} else {
				fields = append(fields, "forceAt")
			}
			for _, rr := range refs {
				if !rr.Implied {
					if err := s.authorize(ctx, id, authz.VerbReconcile, rr); err != nil {
						return p, err
					}
				}
				ann, err := reviewAnnotations(ctx, be, rr)
				if err != nil {
					return p, err
				}
				for _, name := range fields {
					key := "reconcile.fluxcd.io/" + name
					p.add(rr.String(), key, ann[key], "New request timestamp")
				}
			}
			p.Note = "Flux processes these requests asynchronously. A reconcile can apply changes from the source."
		default:
			return p, unavailable
		}
	}
	return p, nil
}

func reviewAnnotations(ctx context.Context, be Backend, ref store.ObjectRef) (map[string]string, error) {
	reader, ok := be.(interface {
		Annotations(context.Context, flux.Kind, string, string) (map[string]string, error)
	})
	k, known := flux.KindByID(ref.GroupResource().Resource)
	if !ok || !known {
		return nil, errors.New("cannot read the target annotations")
	}
	return reader.Annotations(ctx, k, ref.Namespace, ref.Name)
}

// reviewGate reports observed dependencies only. The controller still
// checks the live plan and prerequisites when it executes the decision.
func (s *Server) reviewGate(r *http.Request, p *changeReview, req release.Request) {
	ctx := store.WithPassCache(r.Context())
	mgr := s.opts.Clusters
	if mgr == nil {
		return
	}
	dst, ok := mgr.Get(req.To)
	if !ok || dst.Store == nil {
		return
	}
	target, err := dst.Store.OCIRepo(ctx, req.Namespace, req.Name)
	if err != nil {
		p.Note += " Target source unavailable."
		return
	}
	proof := "Commit match unknown"
	if src, ok := mgr.Get(req.From); ok && src.Store != nil {
		info, err := src.Store.OCIRepo(ctx, req.Namespace, cmp.Or(req.SourceName, req.Name))
		if err == nil && info.Digest == req.Digest && req.TargetCommit != "" && info.RevisionMeta != "" {
			proof = "Different commits"
			if flux.SameCommit(info.RevisionMeta, req.TargetCommit) {
				proof = "Matching commit · " + req.TargetCommit
			}
		}
	}
	p.add(req.From+" → "+req.To, "Build evidence", cmp.Or(req.Digest, "Unknown backup digest"), proof)
	// A manifest check does not prove that every layer is still available.
	available := "Unknown · check registry access and retention"
	if target.Digest != "" && s.opts.OCIPromoter.Ready() {
		check, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if meta, err := s.opts.OCIPromoter.HeadManifest(check, target.URL, target.Digest); err == nil && meta.Digest == target.Digest {
			available = "Manifest found · layers not checked"
		}
	}
	p.add(req.To, "Rollback manifest", cmp.Or(target.Digest, "No current digest"), available)
	f := s.buildFleet(ctx)
	var targets []string
	for _, app := range f.Apps {
		for _, dep := range app.Deployments {
			if dep.Cluster != req.To {
				continue
			}
			source := dep
			if dep.via != nil {
				source = dep.via
			}
			if source.SourceKind != "OCIRepository" || source.SourceNS != req.Namespace || source.SourceName != req.Name {
				continue
			}
			if dep.Delivery {
				continue
			}
			name := cmp.Or(dep.TargetName, req.To)
			if !slices.Contains(targets, name) {
				targets = append(targets, name)
			}
		}
	}
	slices.Sort(targets)
	p.add(req.To, "Observed workload targets", cmp.Or(strings.Join(targets, ", "), "Unknown"), "Reconcile through Flux after fetch")
}
