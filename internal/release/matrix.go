package release

import (
	"context"
	"strconv"
	"strings"

	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
)

// AnnotateMatrix makes a promotion matrix follow the release pipelines: a
// cell in a pipeline stage is promoted from the nearest earlier stage that
// runs the object (not merely the previous column), and carries what the
// release controller does there and the state of its latest rollout.
func (s *Service) AnnotateMatrix(ctx context.Context, m *promote.Matrix) {
	if m == nil {
		return
	}
	var rollouts []Rollout
	if s.Rollouts != nil {
		rollouts, _ = s.Rollouts.List(ctx) // newest first
	}
	blocked, _ := s.Rollouts.Blocked(ctx)
	pending := 0
	for ri := range m.Rows {
		row := &m.Rows[ri]
		byCluster := map[string]int{}
		for i, c := range row.Cells {
			if c.Present {
				byCluster[c.Cluster] = i
			}
		}
		for i := range row.Cells {
			c := &row.Cells[i]
			if !c.Present {
				continue
			}
			for _, r := range rollouts {
				if r.Object() == row.Key && r.Cluster == c.Cluster {
					c.RolloutPhase, c.RolloutNote = r.Phase, r.Version+": "+r.Message
					break
				}
			}
			ann := s.annotations(ctx, row.KindID, row.Namespace, row.Name, c.Cluster)
			if c.Frozen && cluster.FreezeExempt(ann) {
				c.Frozen = false
			}
			ref, ok := s.Policy.Lookup(row.KindID, row.Kind, row.Namespace, row.Name, c.Cluster, ann)
			if !ok {
				if c.Behind {
					pending++
				}
				continue
			}
			c.Pipeline = ref.Pipeline.Name
			c.Behind, c.BumpType, c.PromoteFrom, c.PromoteVer, c.PromoteDig = false, "", "", "", ""
			if ref.Index == 0 {
				continue
			}
			c.AutoPromote = ref.Stage().AutoPromote
			if v, err := strconv.ParseBool(strings.TrimSpace(ann[AnnotationAutoPromote])); err == nil {
				c.AutoPromote = v
			}
			for j := ref.Index - 1; j >= 0; j-- {
				si, ok := byCluster[ref.Pipeline.Stages[j].Cluster]
				if !ok {
					continue
				}
				src := row.Cells[si]
				if src.State == flux.StateReady {
					if bump := promote.ClassifyBump(c.Version, src.Version, c.Digest, src.Digest); bump != "" {
						c.Behind, c.BumpType = true, bump
						c.PromoteFrom, c.PromoteVer, c.PromoteDig = src.Cluster, src.Version, src.Digest
						pending++
					}
				}
				break
			}
			if c.Behind {
				for _, b := range blocked[row.Key] {
					if b.Matches(c.PromoteVer, c.PromoteDig) {
						c.Blocked = b.Version + " failed verification in " + b.Cluster + ": " + b.Reason
					}
				}
			}
			if st, ok := s.StageStatus(row.Key, c.Cluster); ok && c.AutoPromote && c.Behind {
				c.StageNote = st.Message
			}
		}
	}
	m.PendingPromotes = pending
}
