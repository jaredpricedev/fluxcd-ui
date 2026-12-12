package web

import (
	"net/http"

	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

type recoveryPage struct {
	promotionsPage
	Failures    []attentionCard
	Incidents   []*lane
	Verifying   int
	Unavailable int
}

func (s *Server) handleRecovery(w http.ResponseWriter, r *http.Request) {
	r = r.WithContext(store.WithPassCache(r.Context()))
	p := recoveryPage{promotionsPage: promotionsPage{navPage: s.buildNav(r, "recovery"), Matrix: s.buildMatrix(r)}}
	p.CanFreeze = s.opts.Actions && s.allowed(r, authz.VerbFreeze, store.ObjectRef{Kind: "Kustomization"})
	for _, c := range p.Matrix.Clusters {
		if c.Freeze.Active {
			p.Frozen++
		}
		if !c.Connected {
			p.Unavailable++
		}
	}
	if rel := s.opts.Release; rel != nil {
		p.Release = s.releaseSection(r, rel)
		for _, ro := range p.Release.Rollouts {
			if ro.Active() {
				p.Verifying++
			}
		}
		for _, req := range s.requestViews(r, rel) {
			if req.Status == release.RequestApproved && req.Waiting != "" {
				p.Requests = append(p.Requests, req)
			}
		}
	}
	f := s.buildFleet(r.Context())
	p.Failures = s.failureCards(r.Context(), f)
	for _, l := range primaryLanes(s.buildLanes(r, p.Matrix, f)) {
		if l.Tone == "fail" || len(l.Alerts) > 0 {
			p.Incidents = append(p.Incidents, l)
		}
	}
	view := "recovery-page"
	if r.URL.Query().Get("fragment") == "1" {
		view = "recovery-content"
	}
	s.render(w, http.StatusOK, view, p)
}
