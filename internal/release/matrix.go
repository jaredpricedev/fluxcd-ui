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
	s.PairRows(ctx, m)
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
			cellKey, cellName := row.ObjectKey(*c), row.ObjectName(*c)
			for _, r := range rollouts {
				if r.Object() == cellKey && r.Cluster == c.Cluster {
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
				if r.Status.Open() && r.KindID == row.KindID && r.Namespace == row.Namespace && r.Name == cellName && r.To == c.Cluster {
					c.Request = requestNote(r)
					break
				}
			}
			ann := s.annotations(ctx, row.KindID, row.Namespace, cellName, c.Cluster)
			if c.Frozen && cluster.FreezeExempt(ann) {
				c.Frozen = false
			}
			ref, ok := s.Policy.Lookup(row.KindID, row.Kind, row.Namespace, cellName, c.Cluster, ann)
			if !ok {
				if c.Behind {
					pending++
				}
				continue
			}
			c.Pipeline = ref.Pipeline.Name
			c.ProtectionOnly = ref.ProtectionOnly()
			c.Behind, c.BumpType, c.PromoteFrom, c.PromoteVer, c.PromoteLabel, c.PromoteDig = false, "", "", "", "", ""
			if ref.Index == 0 {
				if row.KindID == "ocirepositories" {
					if cl, ok := s.Clusters.Get(c.Cluster); ok && cl.Store != nil {
						if info, err := cl.Store.OCIRepo(ctx, row.Namespace, cellName); err == nil {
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
						c.GateProblem = gateProblem(toInfo)
						if ref.ProtectionOnly() && cluster.FreezeExempt(toInfo.Annotations) {
							c.GateProblem = "The source is exempt from deployment protection."
						}
						if toInfo.GateHold != nil {
							c.GateHeld = c.GateProblem == ""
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
						eval := s.evalGatePending(ctx, toCl, toInfo, srcInfo, ref, gateRecords[stageKey(row.Key, c.Cluster)], false)
						c.GatePendingDigest = eval.pendingDigest
						c.GatePendingCommit = eval.pendingCommit
						c.GateUpToDate = eval.usedHead && !eval.pending
						c.GateRegistryUnavailable = !eval.usedHead && toInfo.Tag != ""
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

// gateProblem checks the observed source independently of the controller's
// last decision. An intentionally open, pinned fetch is not a missing hold.
func gateProblem(info store.OCIRepoInfo) string {
	if cluster.FreezeExempt(info.Annotations) {
		return ""
	}
	if info.Tag == "" {
		return "No tag configured for this release gate."
	}
	hold := info.GateHold
	switch {
	case hold == nil:
		return "The configured release gate has no hold annotation."
	case hold.State == store.GateStateHeld && !info.Suspended:
		return "The source is marked held but spec.suspend is false."
	case hold.State == store.GateStateReleasing && (hold.TargetDigest == "" || info.PinnedDigest != hold.TargetDigest):
		return "The active fetch is missing its expected digest pin."
	case hold.State != store.GateStateHeld && hold.State != store.GateStateReleasing:
		return "The source reports an unknown gate state."
	}
	return ""
}

// PairRows folds a freeze-gate source's row into its target's. With
// sourceSuffix and targetSuffix the environments name the object apart
// (x-2.0.0-dev2 feeds x-2.0.0-dev1), which would make two half-empty rows;
// one row shows the pair, the source's cells marked with their own name.
func (s *Service) PairRows(ctx context.Context, m *promote.Matrix) {
	if s.Policy == nil || len(s.Policy.Pipelines) == 0 {
		return
	}
	at := map[string]int{}
	for i, row := range m.Rows {
		at[row.Key] = i
	}
	merged := map[int]bool{}
	for ri := range m.Rows {
		row := &m.Rows[ri]
		if row.KindID != "ocirepositories" || merged[ri] {
			continue
		}
		for _, c := range row.Cells {
			if !c.Present {
				continue
			}
			ref, ok := s.Policy.Lookup(row.KindID, row.Kind, row.Namespace, row.Name, c.Cluster, s.annotations(ctx, row.KindID, row.Namespace, row.Name, c.Cluster))
			if !ok || ref.Index == 0 || ref.Stage().Mode != ModeFreezeGate {
				continue
			}
			srcName := ref.Stage().SourceName(row.Name)
			si, ok := at[row.KindID+"/"+row.Namespace+"/"+srcName]
			if srcName == row.Name || !ok || si == ri {
				continue
			}
			src := m.Rows[si]
			earlier := map[string]bool{}
			for _, st := range ref.Pipeline.Stages[:ref.Index] {
				earlier[st.Cluster] = !ref.ProtectionOnly() || st.Cluster == ref.Pipeline.ProvingCluster
			}
			rest := false // the source row runs somewhere it cannot be folded
			for i, sc := range src.Cells {
				switch {
				case !sc.Present:
				case earlier[sc.Cluster] && !row.Cells[i].Present:
					sc.Object = srcName
					row.Cells[i] = sc
				default:
					rest = true
				}
			}
			if !rest {
				merged[si] = true
			}
			row.HasDrift = pairedDrift(*row, ref.Stage())
			break
		}
	}
	if len(merged) == 0 {
		return
	}
	rows := m.Rows[:0]
	for i, row := range m.Rows {
		if !merged[i] {
			rows = append(rows, row)
		}
	}
	m.Rows = rows
}

// pairedDrift reports whether a paired row runs different versions once
// the environment suffixes are set aside: 2.0.0-dev2 and 2.0.0-dev1 are
// the same build stream.
func pairedDrift(row promote.MatrixRow, st Stage) bool {
	seen := map[string]bool{}
	for _, c := range row.Cells {
		if !c.Present || c.Version == "" {
			continue
		}
		v := c.Version
		if c.Object != "" {
			v = strings.TrimSuffix(v, st.FreezeGate.SourceSuffix)
		} else {
			v = strings.TrimSuffix(v, st.FreezeGate.TargetSuffix)
		}
		seen[v] = true
	}
	return len(seen) > 1
}
