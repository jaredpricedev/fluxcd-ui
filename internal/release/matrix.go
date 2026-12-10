package release

import (
	"cmp"
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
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
	var requests []Request
	if s.Requests != nil {
		requests, _ = s.Requests.List(ctx)
	}
	gateRecords := s.loadGateRecords(ctx)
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
					if r.RollbackOf != "" && r.Phase == PhaseSucceeded {
						c.RolloutPhase = PhaseRolledBack
						c.RolloutNote = "rolled back to " + r.Shown() + ": " + r.Message
					} else {
						c.RolloutPhase, c.RolloutNote = r.Phase, r.Shown()+": "+r.Message
					}
					break
				}
			}
			for _, r := range requests {
				if r.Status.Open() && r.KindID == row.KindID && r.Namespace == row.Namespace && r.Name == row.Name && r.To == c.Cluster {
					c.Request = requestNote(r)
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
			c.Behind, c.BumpType, c.PromoteFrom, c.PromoteVer, c.PromoteLabel, c.PromoteDig = false, "", "", "", "", ""
			if ref.Index == 0 {
				if row.KindID == "ocirepositories" {
					if cl, ok := s.Clusters.Get(c.Cluster); ok && cl.Store != nil {
						if info, err := cl.Store.OCIRepo(ctx, row.Namespace, row.Name); err == nil {
							c.Commit = info.RevisionMeta
						}
					}
				}
				continue
			}
			c.AutoPromote = ref.Stage().AutoPromote
			if v, err := strconv.ParseBool(strings.TrimSpace(ann[AnnotationAutoPromote])); err == nil {
				c.AutoPromote = v
			}
			if ref.Stage().Mode == ModeFreezeGate && row.KindID == "ocirepositories" {
				if toCl, ok := s.Clusters.Get(c.Cluster); ok && toCl.Store != nil {
					if toInfo, err := toCl.Store.OCIRepo(ctx, row.Namespace, row.Name); err == nil {
						c.Commit = toInfo.RevisionMeta
						if toInfo.GateHold != nil {
							c.GateHeld = true
							c.GateState = toInfo.GateHold.State
						}
						if toInfo.SuspendOwner != "" {
							c.GateWarning = toInfo.SuspendOwner + " owns spec.suspend in managedFields"
						}
						srcCluster, _ := s.freezeGateSourceStage(ref, row.Namespace, row.Name)
						srcName := ref.Stage().SourceName(row.Name)
						var srcInfo *store.OCIRepoInfo
						if srcCl, ok := s.Clusters.Get(srcCluster); ok && srcCl.Store != nil && srcCl.Store.WatchErr() == nil {
							if si, err := srcCl.Store.OCIRepo(ctx, row.Namespace, srcName); err == nil {
								srcInfo = &si
							}
						}
						eval := s.evalGatePending(ctx, toCl, toInfo, srcInfo, ref.Stage(), gateRecords[stageKey(row.Key, c.Cluster)])
						c.GatePendingDigest = eval.pendingDigest
						c.GatePendingCommit = eval.pendingCommit
						if eval.pending {
							ver := cmp.Or(toInfo.Version, toInfo.Tag)
							dig := eval.pendingDigest
							if dig != "" {
								ver = cmp.Or(toInfo.Tag, ver) // the primary's own tag names the waiting build
							} else if srcInfo != nil {
								ver = cmp.Or(srcInfo.Version, ver)
								dig = srcInfo.Digest
							}
							c.Behind, c.BumpType = true, "digest"
							c.PromoteFrom, c.PromoteVer, c.PromoteDig = srcCluster, ver, dig
							c.PromoteLabel = artifactLabel(ver, dig)
							pending++
						}
					}
				}
				if c.Behind {
					for _, b := range blocked[row.Key] {
						if b.Matches(c.PromoteVer, c.PromoteDig) {
							c.Blocked = b.Shown() + " failed verification in " + b.Cluster + ": " + b.Reason
						}
					}
				}
				if st, ok := s.StageStatusCtx(ctx, row.Key, c.Cluster); ok {
					c.StageNote = st.Message
				}
				continue
			}
			for j := ref.Index - 1; j >= 0; j-- {
				si, ok := byCluster[ref.Pipeline.Stages[j].Cluster]
				if !ok {
					continue
				}
				src := row.Cells[si]
				if src.State == flux.StateReady {
					if bump := promote.ClassifyLabeled(c.Version, src.Version, c.Digest, src.Digest, c.Label, src.Label); bump != "" {
						c.Behind, c.BumpType = true, bump
						c.PromoteFrom, c.PromoteVer, c.PromoteLabel, c.PromoteDig = src.Cluster, src.Version, src.Label, src.Digest
						pending++
					}
				}
				break
			}
			if c.Behind {
				for _, b := range blocked[row.Key] {
					if b.Matches(c.PromoteVer, c.PromoteDig) {
						c.Blocked = b.Shown() + " failed verification in " + b.Cluster + ": " + b.Reason
					}
				}
			}
			if st, ok := s.StageStatusCtx(ctx, row.Key, c.Cluster); ok && c.AutoPromote && c.Behind {
				c.StageNote = st.Message
			}
		}
	}
	m.PendingPromotes = pending
}

// requestNote describes an open request in a matrix cell.
func requestNote(r Request) string {
	if r.Status == RequestApproved {
		return r.Version + " approved: waiting for its soak or the freeze to end"
	}
	return fmt.Sprintf("%s awaiting approval %d/%d", r.Shown(), len(r.ApprovedBy()), r.MinApprovals)
}
