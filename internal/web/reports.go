package web

import (
	"encoding/csv"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/release"
)

type auditPage struct {
	navPage
	Entries                                 []audit.Entry
	Deployments                             []release.Deployment
	All, Durable, History                   bool
	Query, Outcome, Start, End, Export, Err string
	Count                                   int
	Checked                                 time.Time
	Refresh                                 string
}

func (s *Server) handleAudit(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	a := auditPage{navPage: s.buildNav(r, "audit"), All: q.Get("all") == "1", History: q.Get("tab") == "releases", Query: strings.TrimSpace(q.Get("q")), Outcome: q.Get("status"), Start: q.Get("start"), End: q.Get("end")}
	for _, day := range []string{a.Start, a.End} {
		if day != "" {
			if _, err := time.Parse(time.DateOnly, day); err != nil {
				http.Error(w, "Invalid date", 400)
				return
			}
		}
	}
	if a.End != "" && a.Start > a.End {
		http.Error(w, "End date precedes start date", 400)
		return
	}
	scope := a.Cluster
	if a.All {
		scope = ""
	}
	terms := strings.Fields(strings.ToLower(a.Query))
	match := func(t time.Time, status string, fields ...string) bool {
		day := t.UTC().Format(time.DateOnly)
		if day < a.Start || a.End != "" && day > a.End || a.Outcome != "" && status != a.Outcome {
			return false
		}
		hay := strings.ToLower(strings.Join(fields, " ") + " " + status)
		for _, term := range terms {
			if !strings.Contains(hay, term) {
				return false
			}
		}
		return true
	}
	var deps []release.Deployment
	if rel := s.opts.Release; rel != nil && rel.History != nil {
		var err error
		deps, err = rel.History.List(r.Context())
		if err != nil && a.History {
			a.Err = "Could not read deployment history. Check the state store."
		}
	}
	if a.History {
		if rel := s.opts.Release; rel != nil && rel.History != nil {
			a.Durable = rel.State != nil && rel.State.Durable()
			for _, d := range deps {
				if scope != "" && d.Cluster != scope {
					continue
				}
				if match(d.Time, d.Result, d.ID, d.RequestID, d.RollbackOf, d.Cluster, d.Tier, d.By, d.Object(), d.Pipeline, d.Mode, d.Trigger, d.PreviousVersion, d.PreviousDigest, d.Version, d.Label, d.Digest, d.Commit, d.Message) {
					a.Deployments = append(a.Deployments, d)
				}
			}
		}
		a.Count = len(a.Deployments)
	} else if s.opts.Audit != nil {
		a.Durable = s.opts.Audit.Durable()
		// Request actions precede the deployment. Join on a stored request ID,
		// never a reused tag or a substring of a free-form comment.
		byRequest := map[string]release.Deployment{}
		for _, d := range deps {
			if d.RequestID != "" && d.Trigger == release.TriggerApproval {
				byRequest[d.RequestID] = d
			}
		}
		for _, e := range s.opts.Audit.List(scope, 0) {
			if d, ok := byRequest[e.RequestID]; ok && e.ReleaseID == "" && e.Cluster == d.Cluster {
				e.ReleaseID = d.ID
				if e.Commit == "" {
					e.Commit = d.Commit
				}
			}
			if match(e.Time, string(e.Status), e.UID, e.ReleaseID, e.RequestID, e.Commit, e.User, e.Cluster, e.Target, e.Action, e.Detail, e.Error) {
				a.Entries = append(a.Entries, e)
			}
		}
		a.Count = len(a.Entries)
	}
	if q.Get("format") == "csv" {
		if a.Err != "" {
			http.Error(w, a.Err, 503)
			return
		}
		a.writeCSV(w)
		return
	}
	a.Checked = time.Now().UTC()
	q.Set("part", "results")
	a.Refresh = (&url.URL{Path: "/audit", RawQuery: q.Encode()}).String()
	q.Del("part")
	q.Set("format", "csv")
	a.Export = (&url.URL{Path: "/audit", RawQuery: q.Encode()}).String()
	if r.URL.Query().Get("part") == "results" {
		s.render(w, 200, "report-results", a)
		return
	}
	s.render(w, 200, "audit-page", a)
}

func (a auditPage) writeCSV(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Disposition", "attachment; filename=flux-audit.csv")
	c := csv.NewWriter(w)
	defer c.Flush()
	row := func(fields ...string) {
		for i, v := range fields {
			// Do not let a user-supplied reason or name become a spreadsheet formula.
			if t := strings.TrimSpace(v); t != "" && strings.ContainsAny(t[:1], "=+-@") {
				fields[i] = "'" + v
			}
		}
		_ = c.Write(fields)
	}
	stamp := func(t time.Time) string {
		if t.IsZero() {
			return ""
		}
		return t.UTC().Format(time.RFC3339)
	}
	if a.History {
		w.Header().Set("Content-Disposition", "attachment; filename=flux-releases.csv")
		row("Time UTC", "User", "Cluster", "Pipeline", "Object", "Mode", "Trigger", "Previous", "Previous digest", "Version", "Digest", "Result", "Result UTC", "Restored UTC", "Message", "ID", "Commit", "Request ID", "Rollback of")
		for _, d := range a.Deployments {
			row(stamp(d.Time), d.By, d.Cluster, d.Pipeline, d.Object(), d.Mode, d.Trigger, d.PreviousShown(), d.PreviousDigest, d.Version, d.Digest, d.Result, stamp(d.ResultAt), stamp(d.RestoredAt), d.Message, d.ID, d.Commit, d.RequestID, d.RollbackOf)
		}
		return
	}
	row("Time UTC", "User", "Cluster", "Action", "Target", "Detail", "Status", "Error", "ID", "Request ID", "Release ID", "Commit")
	for _, e := range a.Entries {
		row(stamp(e.Time), e.User, e.Cluster, e.Action, e.Target, e.Detail, string(e.Status), e.Error, e.UID, e.RequestID, e.ReleaseID, e.Commit)
	}
}
