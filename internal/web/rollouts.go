package web

import (
	"net/http"
	"slices"
	"strings"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// releaseSection is the rollouts and blocked versions of the promotions page.
type releaseSection struct {
	Err      string
	Rollouts []release.Rollout
	Blocked  []blockedView
	Windows  []release.WindowStatus
}

type blockedView struct {
	release.Block
	Object     string // kindID/namespace/name
	Target     string // "namespace/name"
	CanUnblock bool
}

// maxFinishedRollouts is how many finished rollouts the page lists.
const maxFinishedRollouts = 8

func (s *Server) releaseSection(r *http.Request, rel *release.Service) releaseSection {
	sec := releaseSection{Windows: rel.Windows(r.Context())}
	all, err := rel.Rollouts.List(r.Context())
	if err != nil {
		sec.Err = "Rollout state unavailable. "
	}
	finished := 0
	for _, ro := range all {
		if !ro.Active() {
			if finished == maxFinishedRollouts {
				continue
			}
			finished++
		}
		sec.Rollouts = append(sec.Rollouts, ro)
	}
	blocked, err := rel.Rollouts.Blocked(r.Context())
	if err != nil {
		sec.Err += "Blocked builds unavailable."
	}
	for obj, bs := range blocked {
		kindID, nsName, _ := strings.Cut(obj, "/")
		ns, name, _ := strings.Cut(nsName, "/")
		for _, b := range bs {
			v := blockedView{Block: b, Object: obj, Target: nsName}
			if cl, ok := rel.Clusters.Get(b.Cluster); ok && s.opts.Actions {
				ctx := authz.WithClusterTier(r.Context(), cl.Config.Tier)
				v.CanUnblock = s.allowedCtx(ctx, r, authz.VerbPromote, store.ObjectRef{Kind: kindName(kindID), Namespace: ns, Name: name})
			}
			sec.Blocked = append(sec.Blocked, v)
		}
	}
	slices.SortFunc(sec.Blocked, func(a, b blockedView) int { return b.Time.Compare(a.Time) })
	return sec
}

func kindName(kindID string) string {
	switch kindID {
	case "ocirepositories":
		return "OCIRepository"
	case "helmreleases":
		return "HelmRelease"
	}
	return kindID
}

// handleUnblock lets a version that failed verification be promoted
// automatically again.
func (s *Server) handleUnblock(w http.ResponseWriter, r *http.Request) {
	rel := s.opts.Release
	if !s.opts.Actions || rel == nil {
		s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: "Actions are disabled (start fluxcd-ui with --enable-actions)."})
		return
	}
	_ = r.ParseForm()
	obj, version, digest := r.FormValue("object"), r.FormValue("version"), r.FormValue("digest")
	b, ok := rel.Rollouts.BlockedVersion(r.Context(), obj, version, digest)
	if !ok {
		s.render(w, http.StatusNotFound, "toast", toast{Error: true, Message: version + " is not blocked."})
		return
	}
	id := s.identity(r)
	if s.requireUserHeader(id) {
		s.render(w, http.StatusUnauthorized, "toast", toast{Error: true, Message: "Not authenticated."})
		return
	}
	kindID, nsName, _ := strings.Cut(obj, "/")
	ns, name, _ := strings.Cut(nsName, "/")
	ref := store.ObjectRef{Kind: kindName(kindID), Namespace: ns, Name: name}
	tier := ""
	if cl, ok := rel.Clusters.Get(b.Cluster); ok {
		tier = cl.Config.Tier
	}
	if err := s.authorize(authz.WithClusterTier(r.Context(), tier), id, authz.VerbPromote, ref); err != nil {
		s.recordAudit(r, b.Cluster, "unblock-version", ref.String(), version, audit.StatusDenied, err)
		s.render(w, http.StatusForbidden, "toast", toast{Error: true, Message: err.Error()})
		return
	}
	if _, err := rel.Rollouts.Unblock(r.Context(), obj, version, b.Digest); err != nil {
		s.render(w, http.StatusInternalServerError, "toast", toast{Error: true, Message: err.Error()})
		return
	}
	s.recordAudit(r, b.Cluster, "unblock-version", ref.String(), version+" may be promoted again (it failed: "+b.Reason+")", audit.StatusOK, nil)
	w.Header().Set("HX-Refresh", "true")
	s.render(w, http.StatusOK, "toast", toast{Message: "Unblocked " + name + " " + version + ". It can be promoted manually again."})
}

// splitList splits a comma- or space-separated form value.
func splitList(s string) []string {
	return strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' || r == '\n' })
}
