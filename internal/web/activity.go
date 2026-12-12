package web

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// activity shows observed cluster state separately from operations requested by
// a person or pipeline. Kubernetes Events are best-effort, not API audit data.
type activity struct {
	Actions  []audit.Entry
	Sources  []activitySource
	Observed time.Time
}
type activitySource struct {
	Cluster, Namespace, Name, Err string
	Info                          store.OCIRepoInfo
}
type sourceReader interface {
	OCIRepo(context.Context, string, string) (store.OCIRepoInfo, error)
}

func (s *Server) activityFor(ctx context.Context, p *appPage) activity {
	a := activity{Observed: time.Now().UTC()}
	targets := map[string]bool{}
	for _, src := range s.fleetSources() {
		cl := src.Info.Name
		reader, ok := src.Backend.(sourceReader)
		for _, d := range p.App.Deployments {
			if d.Cluster != cl {
				continue
			}
			targets[cl+"/"+d.Ref()] = true
			if d.SourceName == "" {
				continue
			}
			key := cl + "/" + d.SourceKind + " " + d.SourceNS + "/" + d.SourceName
			if targets[key] {
				continue
			}
			targets[key] = true
			if !ok || d.SourceKind != "OCIRepository" {
				continue
			}
			row := activitySource{Cluster: cl, Namespace: d.SourceNS, Name: d.SourceName}
			info, err := reader.OCIRepo(ctx, d.SourceNS, d.SourceName)
			if err != nil || !src.Info.Connected {
				row.Err = "Source unavailable. Check the cluster connection."
			} else {
				row.Info = info
			}
			a.Sources = append(a.Sources, row)
		}
	}
	slices.SortStableFunc(a.Sources, func(x, y activitySource) int {
		if (x.Info.GateHold != nil) == (y.Info.GateHold != nil) {
			return 0
		}
		if x.Info.GateHold != nil {
			return -1
		}
		return 1
	})
	if s.opts.Audit != nil {
		for _, e := range s.opts.Audit.List("", 0) {
			ref, _, _ := strings.Cut(e.Target, " in ")
			if targets[e.Cluster+"/"+ref] {
				a.Actions = append(a.Actions, e)
			}
			if len(a.Actions) == 30 {
				break
			}
		}
	}
	return a
}
