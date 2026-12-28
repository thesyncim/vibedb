package query

import (
	"strconv"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/planner"
	sqlast "github.com/thesyncim/vibedb/sql"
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
	if jg, ok := s.analyzeStatementJoinGraph(nil); ok {
		sp := s.ensureSOTAPlan()
		sp.HasJoinGraph = true
		sp.JoinGraph = jg
	}
	return s.OptimizeJoinsWithFilterStatus(func(table string) (planner.JoinTableStats, bool, bool) {
		vs, colName, preFiltered, ok := resolve(table)
		if !ok || vs == nil || !vs.Verified || vs.RowCount == 0 {
			return planner.JoinTableStats{}, false, false
		}
		jts := planner.JoinTableStats{
			RowCount: vs.RowCount,
			Analyzed: true,
		}
		if colName != nil && vs.ColCount > 0 {
			cols := make([]planner.JoinColumnStats, 0, vs.ColCount)
			for i := range vs.ColCount {
				cv := vs.ColumnAt(i)
				name := colName(cv.ColID)
				if name == "" {
					continue
				}
				cols = append(cols, planner.JoinColumnStats{
					Name:             name,
					NullCount:        cv.NullCount,
					NonNullCount:     cv.NonNullCount,
					DistinctEstimate: cv.NDV,
				})
			}
			jts.Columns = cols
		}
		return jts, preFiltered, true
	})
}

// JoinGraphSOTAInfo summarizes S1 join-graph structural properties used to
// gate PredicateTransfer semi-join filtering and cyclic FreeJoin WCOJ plans.
// Strictly pointer-free and stack-allocatable.
type JoinGraphSOTAInfo struct {
	RelationCount        uint8
	EdgeCount            uint8
	EquiEdgeCount        uint8
	DistinctVarClasses   uint8
	ConnectedComponents  uint8
	IsConnected          bool
	HasCycle             bool
	UsePredicateTransfer bool
	UseFreeJoinWCOJ      bool
}

// AnalyzeJoinGraphSOTA inspects an equijoin graph with zero heap allocations
// using fixed stack union-find arrays, detecting cycles, variable equivalence
// classes, PredicateTransfer eligibility, and cyclic FreeJoin WCOJ eligibility.
func AnalyzeJoinGraphSOTA(edges []CBOJoinEdge, relCount int) JoinGraphSOTAInfo {
	var info JoinGraphSOTAInfo
	if relCount <= 0 || relCount > 32 {
		return info
	}
	info.RelationCount = uint8(relCount)

	var parent [32]uint8
	for i := range relCount {
		parent[i] = uint8(i)
	}
	find := func(x uint8) uint8 {
		for parent[x] != x {
			parent[x] = parent[parent[x]]
			x = parent[x]
		}
		return x
	}

	const maxVarNodes = 64
	var (
		varRel    [maxVarNodes]uint8
		varCol    [maxVarNodes]uint32
		varParent [maxVarNodes]uint8
		varLen    int
		varOver   bool
	)
	findVar := func(x uint8) uint8 {
		for varParent[x] != x {
			varParent[x] = varParent[varParent[x]]
			x = varParent[x]
		}
		return x
	}
	internVar := func(rel uint8, col uint32) (uint8, bool) {
		for i := range varLen {
			if varRel[i] == rel && varCol[i] == col {
				return uint8(i), true
			}
		}
		if varLen >= maxVarNodes {
			varOver = true
			return 0, false
		}
		idx := uint8(varLen)
		varRel[varLen] = rel
		varCol[varLen] = col
		varParent[varLen] = idx
		varLen++
		return idx, true
	}

	components := relCount
	for _, e := range edges {
		if int(e.Left) >= relCount || int(e.Right) >= relCount || e.Left == e.Right {
			continue
		}
		if info.EdgeCount < 255 {
			info.EdgeCount++
		}
		ra, rb := find(e.Left), find(e.Right)
		if ra == rb {
			if e.EquiJoin {
				info.HasCycle = true
			}
		} else {
			parent[rb] = ra
			components--
		}
		if e.EquiJoin {
			if info.EquiEdgeCount < 255 {
				info.EquiEdgeCount++
			}
			la, okL := internVar(e.Left, e.LeftColID)
			rbv, okR := internVar(e.Right, e.RightColID)
			if okL && okR {
				va, vb := findVar(la), findVar(rbv)
				if va != vb {
					varParent[vb] = va
				}
			}
		}
	}

	info.ConnectedComponents = uint8(components)
	info.IsConnected = components == 1
	if !varOver {
		classes := 0
		for i := range varLen {
			if varParent[i] == uint8(i) {
				classes++
			}
		}
		info.DistinctVarClasses = uint8(classes)
	}
	if info.IsConnected && relCount >= 3 && info.EquiEdgeCount >= 2 {
		info.UsePredicateTransfer = true
		if info.HasCycle && relCount <= freeJoinMaxRels && !varOver && int(info.DistinctVarClasses) <= freeJoinMaxVars {
			info.UseFreeJoinWCOJ = true
		}
	}
	return info
}

// SOTAJoinTableInput supplies S2 statistics, optional BSI1/Roaring bitmaps,
// local predicates, and column-name/ID resolvers for one table entering
// Statement.OptimizeJoinsFromVCS1SOTA.
type SOTAJoinTableInput struct {
	TableID     uint32
	Stats       *storeio.VCS1StatsView
	BSI         *BSITableIndex
	Preds       []CBOPredicate
	PredStrings []string
	Caps        CBOStorageCaps
	ColName     func(colID uint32) string
	ColID       func(name string) (uint32, bool)
	PreFiltered bool
}

// SOTAStatementPlan retains the latest S1/S2/S4 planning summary and reusable
// scratch on a prepared Statement so warm re-planning performs 0 B/0 allocs.
type SOTAStatementPlan struct {
	HasJoinGraph  bool
	JoinGraph     JoinGraphSOTAInfo
	HasExactCard  bool
	MaxSkewFactor float64
	ShortCircuit  bool
	Estimates     [MaxCBODPRelations]BSICardEstimate
	EstimateCount int

	HasGroupByRewrite   bool
	GroupByTableID      uint32
	GroupByReducedCount int
	GroupByKeys         [sotaMaxFDNodes]uint32
	GroupByKeyCount     int
	GroupByDropped      [sotaMaxFDNodes]DependentCarry
	GroupByDroppedCount int

	HasMultiModal bool
	MultiModal    MultiModalPlanChoice

	HasPhysicalPlan bool
	PhysicalPlan    PhysicalPlan

	scratch     SOTACBOScratch
	colStatsBuf [MaxCBODPRelations][32]planner.JoinColumnStats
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

func fnv32String(s string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for i := range len(s) {
		h ^= uint32(s[i])
		h *= prime32
	}
	return h
}

func pathColumnKey(p *sqlast.PathExpr) (string, bool) {
	if p == nil || len(p.Segments) != 1 || p.Segments[0].IsIndex {
		return "", false
	}
	return p.Segments[0].Key, true
}

func (s *Statement) collectStatementEquiEdges(dst []CBOJoinEdge, maxRel int, resolveColID func(fromIdx int, col string) uint32) int {
	eLen := 0
	for i := 1; i < maxRel; i++ {
		ref := &s.tree.From[i]
		if ref.Join != sqlast.JoinInner || ref.On == nil || len(ref.On.Keys) == 0 {
			continue
		}
		for _, k := range ref.On.Keys {
			if k.Left == nil || k.Right == nil || eLen >= len(dst) {
				continue
			}
			lSrc, rSrc := k.Left.Source, k.Right.Source
			if lSrc < 0 || lSrc >= maxRel || rSrc < 0 || rSrc >= maxRel || lSrc == rSrc {
				continue
			}
			var lCol, rCol uint32
			if name, ok := pathColumnKey(k.Left); ok {
				if resolveColID != nil {
					lCol = resolveColID(lSrc, name)
				} else {
					lCol = fnv32String(name)
				}
			}
			if name, ok := pathColumnKey(k.Right); ok {
				if resolveColID != nil {
					rCol = resolveColID(rSrc, name)
				} else {
					rCol = fnv32String(name)
				}
			}
			dst[eLen] = CBOJoinEdge{
				Left:       uint8(lSrc),
				Right:      uint8(rSrc),
				LeftColID:  lCol,
				RightColID: rCol,
				EquiJoin:   true,
			}
			eLen++
		}
	}
	return eLen
}

func (s *Statement) analyzeStatementJoinGraph(resolveColID func(fromIdx int, col string) uint32) (JoinGraphSOTAInfo, bool) {
	if s == nil || s.tree == nil || len(s.tree.From) < 2 {
		return JoinGraphSOTAInfo{}, false
	}
	n := len(s.tree.From)
	if n > 32 {
		return JoinGraphSOTAInfo{}, false
	}
	var edgeBuf [32]CBOJoinEdge
	eLen := s.collectStatementEquiEdges(edgeBuf[:], n, resolveColID)
	if eLen == 0 {
		return JoinGraphSOTAInfo{RelationCount: uint8(n), ConnectedComponents: uint8(n)}, true
	}
	return AnalyzeJoinGraphSOTA(edgeBuf[:eLen], n), true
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
	sp.HasJoinGraph = false
	sp.HasExactCard = false
	sp.MaxSkewFactor = 0
	sp.ShortCircuit = false
	sp.EstimateCount = 0
	sp.HasGroupByRewrite = false
	sp.GroupByTableID = 0
	sp.GroupByReducedCount = 0
	sp.GroupByKeyCount = 0
	sp.GroupByDroppedCount = 0
	sp.HasPhysicalPlan = false

	// S2: FDGraph GROUP BY reduction on single-table base queries.
	if fd != nil && s.tree != nil && len(s.tree.GroupBy) > 0 && len(s.tree.From) >= 1 {
		var (
			gbKeys [sotaMaxFDNodes]uint32
			gbLen  int
			gbSrc  = -1
			gbOK   = true
			tblIn  SOTAJoinTableInput
		)
		for _, p := range s.tree.GroupBy {
			if p == nil || p.Source < 0 || p.Source >= len(s.tree.From) || s.tree.From[p.Source].Kind != sqlast.RelationTable {
				gbOK = false
				break
			}
			if gbSrc < 0 {
				gbSrc = p.Source
				var ok bool
				tblIn, ok = resolve(s.tree.From[gbSrc].Name)
				if !ok || tblIn.ColID == nil {
					gbOK = false
					break
				}
			} else if p.Source != gbSrc {
				gbOK = false
				break
			}
			colName, ok := pathColumnKey(p)
			if !ok {
				gbOK = false
				break
			}
			colID, ok := tblIn.ColID(colName)
			if !ok || gbLen >= len(gbKeys) {
				gbOK = false
				break
			}
			gbKeys[gbLen] = colID
			gbLen++
		}
		if gbOK && gbLen > 0 {
			res := fd.RewriteGroupBy(tblIn.TableID, gbKeys[:gbLen], &sp.scratch)
			sp.HasGroupByRewrite = true
			sp.GroupByTableID = tblIn.TableID
			sp.GroupByReducedCount = res.ReducedCount
			sp.GroupByKeyCount = min(len(res.Keys), len(sp.GroupByKeys))
			copy(sp.GroupByKeys[:sp.GroupByKeyCount], res.Keys[:sp.GroupByKeyCount])
			sp.GroupByDroppedCount = min(len(res.Dropped), len(sp.GroupByDropped))
			copy(sp.GroupByDropped[:sp.GroupByDroppedCount], res.Dropped[:sp.GroupByDroppedCount])
		}
	}

	// S1: Analyze join graph for PredicateTransfer and cyclic FreeJoin WCOJ eligibility.
	var relInputs [MaxCBODPRelations]SOTAJoinTableInput
	var relHas [MaxCBODPRelations]bool
	var relCount int
	if s.tree != nil {
		relCount = min(len(s.tree.From), MaxCBODPRelations)
		for i := range relCount {
			if s.tree.From[i].Kind == sqlast.RelationTable {
				relInputs[i], relHas[i] = resolve(s.tree.From[i].Name)
			}
		}
	}
	resolveColID := func(fromIdx int, col string) uint32 {
		if fromIdx >= 0 && fromIdx < relCount && relHas[fromIdx] && relInputs[fromIdx].ColID != nil {
			if id, ok := relInputs[fromIdx].ColID(col); ok {
				return id
			}
		}
		return fnv32String(col)
	}
	if jg, ok := s.analyzeStatementJoinGraph(resolveColID); ok {
		sp.HasJoinGraph = true
		sp.JoinGraph = jg
	}

	// S2: Compute exact BSI1/Roaring multi-predicate cardinalities once per base table.
	var (
		exactCardRows [MaxCBODPRelations]uint64
		hasExactFor   [MaxCBODPRelations]bool
	)
	for i := range relCount {
		in := relInputs[i]
		if !relHas[i] || in.BSI == nil || len(in.Preds) == 0 {
			continue
		}
		est, ok := in.BSI.EstimateExactCardinality(in.Stats, in.Preds, in.PredStrings, &sp.scratch)
		if !ok {
			continue
		}
		sp.HasExactCard = true
		sp.Estimates[i] = est
		if i+1 > sp.EstimateCount {
			sp.EstimateCount = i + 1
		}
		if est.SkewFactor > sp.MaxSkewFactor {
			sp.MaxSkewFactor = est.SkewFactor
		}
		if est.Empty {
			sp.ShortCircuit = true
		}
		exactCardRows[i] = est.ExactRows
		hasExactFor[i] = true
	}

	// Build physical DPsub plan when all FROM entries are physical tables in DP range.
	if s.tree != nil && relCount >= 2 && len(s.tree.From) <= MaxCBODPRelations && sp.HasJoinGraph && sp.JoinGraph.EquiEdgeCount > 0 {
		var relsBuf [MaxCBODPRelations]CBOMultiWayRelation
		var edgesBuf [32]CBOJoinEdge
		var predStrBuf [MaxCBODPRelations][]string
		var bsiBuf [MaxCBODPRelations]BSITableIndex
		bsiLen := 0
		allTables := true
		for i := range relCount {
			if s.tree.From[i].Kind != sqlast.RelationTable || !relHas[i] {
				allTables = false
				break
			}
			in := relInputs[i]
			relsBuf[i] = CBOMultiWayRelation{
				TableID: in.TableID,
				Stats:   in.Stats,
				Preds:   in.Preds,
				Caps:    in.Caps,
			}
			predStrBuf[i] = in.PredStrings
			if in.BSI != nil {
				dup := false
				for bi := range bsiLen {
					if bsiBuf[bi].TableID == in.BSI.TableID {
						dup = true
						break
					}
				}
				if !dup {
					bsiBuf[bsiLen] = *in.BSI
					bsiLen++
				}
			}
		}
		if allTables {
			eLen := s.collectStatementEquiEdges(edgesBuf[:], relCount, resolveColID)
			if eLen > 0 {
				res := OptimizeJoinOrderSOTA(
					CBOJoinOrderInput{
						Relations: relsBuf[:relCount],
						Edges:     edgesBuf[:eLen],
						Params:    DefaultCBOCostParams(),
					},
					bsiBuf[:bsiLen],
					predStrBuf[:relCount],
					JoinTypeInner,
					nil,
					0,
					nil,
					fd,
					&sp.scratch,
				)
				if res.OK {
					sp.HasPhysicalPlan = true
					sp.PhysicalPlan = res.Plan
				}
			}
		}
	}

	// Feed exact BSI1 cardinalities (avoiding double-filtering) into OptimizeJoinsWithFilterStatus.
	colSlot := 0
	return s.OptimizeJoinsWithFilterStatus(func(table string) (planner.JoinTableStats, bool, bool) {
		in, ok := resolve(table)
		if !ok || in.Stats == nil || !in.Stats.Verified || in.Stats.RowCount == 0 {
			return planner.JoinTableStats{}, false, false
		}
		rowCount := in.Stats.RowCount
		preFiltered := in.PreFiltered
		for i := range relCount {
			if relHas[i] && s.tree.From[i].Name == table && hasExactFor[i] {
				rowCount = exactCardRows[i]
				preFiltered = true
				break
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
			for i := range in.Stats.ColCount {
				cv := in.Stats.ColumnAt(i)
				name := in.ColName(cv.ColID)
				if name == "" {
					continue
				}
				cols = append(cols, planner.JoinColumnStats{
					Name:             name,
					NullCount:        cv.NullCount,
					NonNullCount:     cv.NonNullCount,
					DistinctEstimate: cv.NDV,
				})
			}
			jts.Columns = cols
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
	if sp.HasGroupByRewrite {
		dst = append(dst, "sota_fd_groupby_reduced="...)
		dst = strconv.AppendInt(dst, int64(sp.GroupByReducedCount), 10)
		dst = append(dst, " sota_fd_keys="...)
		dst = strconv.AppendInt(dst, int64(sp.GroupByKeyCount), 10)
		dst = append(dst, '\n')
	}
	if sp.HasExactCard {
		dst = append(dst, "sota_bsi_exact=1 max_skew="...)
		dst = strconv.AppendFloat(dst, sp.MaxSkewFactor, 'f', 2, 64)
		dst = append(dst, " empty="...)
		if sp.ShortCircuit {
			dst = append(dst, '1')
		} else {
			dst = append(dst, '0')
		}
		dst = append(dst, '\n')
	}
	if sp.HasJoinGraph {
		jg := sp.JoinGraph
		dst = append(dst, "sota_join_graph rels="...)
		dst = strconv.AppendUint(dst, uint64(jg.RelationCount), 10)
		dst = append(dst, " equi="...)
		dst = strconv.AppendUint(dst, uint64(jg.EquiEdgeCount), 10)
		dst = append(dst, " vars="...)
		dst = strconv.AppendUint(dst, uint64(jg.DistinctVarClasses), 10)
		dst = append(dst, " cycle="...)
		if jg.HasCycle {
			dst = append(dst, '1')
		} else {
			dst = append(dst, '0')
		}
		dst = append(dst, " pt="...)
		if jg.UsePredicateTransfer {
			dst = append(dst, '1')
		} else {
			dst = append(dst, '0')
		}
		dst = append(dst, " wcoj="...)
		if jg.UseFreeJoinWCOJ {
			dst = append(dst, '1')
		} else {
			dst = append(dst, '0')
		}
		dst = append(dst, '\n')
	}
	if sp.HasMultiModal {
		dst = append(dst, "sota_multimodal="...)
		dst = append(dst, sp.MultiModal.Strategy.String()...)
		dst = append(dst, " cost="...)
		dst = strconv.AppendFloat(dst, sp.MultiModal.ChosenCost, 'f', 2, 64)
		dst = append(dst, '\n')
	}
	return dst
}
