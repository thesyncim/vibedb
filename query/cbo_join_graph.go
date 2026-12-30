package query

import (
	"strconv"

	"github.com/thesyncim/vibedb-ext/cbo"
	"github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

// OptimizeJoinsFromVCS1 drives Statement.OptimizeJoinsWithFilterStatus directly
// from verified VCS1 sidecar statistics. colName resolves a column ID to its
// SQL column name (may be nil when only table row counts are needed).
func (s *Statement) OptimizeJoinsFromVCS1(
	resolve func(table string) (stats *storeio.VCS1StatsView, colName func(colID uint32) string, preFiltered bool, ok bool),
) error {
	if s == nil || resolve == nil {
		return nil
	}
	return cbo.OptimizeSelectJoinsFromVCS1(
		s.tree,
		resolve,
		func(jg JoinGraphSOTAInfo) {
			sp := s.ensureSOTAPlan()
			sp.HasJoinGraph = true
			sp.JoinGraph = jg
		},
		s.OptimizeJoinsWithFilterStatus,
	)
}

// JoinGraphSOTAInfo summarizes S1 join-graph structural properties used to
// gate PredicateTransfer semi-join filtering and cyclic FreeJoin WCOJ plans.
// Strictly pointer-free and stack-allocatable.
type JoinGraphSOTAInfo = cbo.JoinGraphSOTAInfo

// AnalyzeJoinGraphSOTA inspects an equijoin graph with zero heap allocations
// using fixed stack union-find arrays, detecting cycles, variable equivalence
// classes, PredicateTransfer eligibility, and cyclic FreeJoin WCOJ eligibility.
func AnalyzeJoinGraphSOTA(edges []CBOJoinEdge, relCount int) JoinGraphSOTAInfo {
	return cbo.AnalyzeJoinGraphSOTA(edges, relCount)
}

// SOTAJoinTableInput supplies S2 statistics, optional BSI1/Roaring bitmaps,
// local predicates, and column-name/ID resolvers for one table entering
// Statement.OptimizeJoinsFromVCS1SOTA.
type SOTAJoinTableInput = cbo.SOTAJoinTableInput

// SOTAStatementPlan retains the latest S1/S2/S4 planning summary and reusable
// scratch on a prepared Statement so warm re-planning performs 0 B/0 allocs.
type SOTAStatementPlan struct {
	cbo.SOTAStatementPlan

	HasMultiModal bool
	MultiModal    MultiModalPlanChoice
	colStatsBuf   [MaxCBODPRelations][32]planner.JoinColumnStats
}

func (s *Statement) ensureSOTAPlan() *SOTAStatementPlan {
	if s.sotaPlan == nil {
		s.sotaPlan = new(SOTAStatementPlan)
	}
	return s.sotaPlan
}

// SOTAPlanSummary returns the latest S1/S2/S4 planning summary attached to s,
// or nil if no SOTA planning pass has run on s.
func (s *Statement) SOTAPlanSummary() *SOTAStatementPlan {
	if s == nil {
		return nil
	}
	return s.sotaPlan
}

// OptimizeJoinsFromVCS1SOTA wires S2 (FDGraph GROUP BY reduction + BSI1 exact
// multi-predicate cardinality) and S1 (PredicateTransfer & cyclic FreeJoin WCOJ
// eligibility detection) directly into Statement join planning with zero heap
// allocations on warm re-planning.
func (s *Statement) OptimizeJoinsFromVCS1SOTA(
	resolve func(table string) (SOTAJoinTableInput, bool),
	fd *FDGraph,
) error {
	if s == nil || resolve == nil {
		return nil
	}
	sp := s.ensureSOTAPlan()
	if sp.EstimateCount > 0 {
		clear(sp.Estimates[:sp.EstimateCount])
	}
	if err := sp.PlanFromSelect(s.tree, resolve, fd, nil); err != nil {
		return err
	}
	if s.tree == nil || len(s.tree.From) < 2 {
		return nil
	}
	relCount := min(len(s.tree.From), MaxCBODPRelations)
	colSlot := 0
	return s.OptimizeJoinsWithFilterStatus(func(table string) (planner.JoinTableStats, bool, bool) {
		in, ok := resolve(table)
		if !ok || in.Stats == nil || !in.Stats.Verified || in.Stats.RowCount == 0 {
			return planner.JoinTableStats{}, false, false
		}
		rowCount := in.Stats.RowCount
		preFiltered := in.PreFiltered
		if sp.HasExactCard {
			for i := range min(relCount, sp.EstimateCount) {
				if s.tree.From[i].Name == table && sp.Estimates[i].UsedBSI {
					rowCount = sp.Estimates[i].ExactRows
					preFiltered = true
					break
				}
			}
		}
		jts := planner.JoinTableStats{
			RowCount: rowCount,
			Analyzed: true,
		}
		if in.ColName != nil && in.Stats.ColCount > 0 {
			var cols []planner.JoinColumnStats
			if colSlot < len(sp.colStatsBuf) && in.Stats.ColCount <= len(sp.colStatsBuf[colSlot]) {
				cols = sp.colStatsBuf[colSlot][:0]
				colSlot++
			} else {
				cols = make([]planner.JoinColumnStats, 0, in.Stats.ColCount)
			}
			jts.Columns = cbo.AppendVCS1JoinColumns(cols, in.Stats, in.ColName)
		}
		return jts, preFiltered, true
	})
}

// SelectMultiModalPlan wires S4's 4-modality cost selector (BSI1 pre-filter,
// IVFRaBitQEx post-filter, BP128+RaBitQ-ex hybrid fusion, vgraph CSR-first)
// onto the prepared Statement with 0 B/0 allocs warm.
func (s *Statement) SelectMultiModalPlan(spec MultiModalQuerySpec, params MultiModalCostParams) MultiModalPlanChoice {
	if params == (MultiModalCostParams{}) {
		params = DefaultMultiModalCostParams()
	}
	choice := PlanMultiModal(spec, params)
	if s != nil {
		sp := s.ensureSOTAPlan()
		sp.HasMultiModal = true
		sp.MultiModal = choice
	}
	return choice
}

// AppendSOTAPlanSummaryInto formats the Statement's latest S1/S2/S4 planning
// decisions into dst with 0 B/0 allocs warm.
func (s *Statement) AppendSOTAPlanSummaryInto(dst []byte) []byte {
	if s == nil || s.sotaPlan == nil {
		return dst
	}
	sp := s.sotaPlan
	dst = sp.AppendSummaryInto(dst)
	if sp.HasMultiModal {
		dst = append(dst, "sota_multimodal="...)
		dst = append(dst, sp.MultiModal.Strategy.String()...)
		dst = append(dst, " cost="...)
		dst = strconv.AppendFloat(dst, sp.MultiModal.ChosenCost, 'f', 2, 64)
		dst = append(dst, '\n')
	}
	return dst
}
