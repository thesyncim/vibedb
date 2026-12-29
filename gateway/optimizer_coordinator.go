package gateway

import (
	"math"
	"slices"
	"strings"

	queryplanner "github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/storeio"
	queryengine "github.com/thesyncim/vibedb/query"
	bootstrap "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
)

// optimizeCoordinatorJoinPlan builds a JoinHypergraph from a multi-table
// SELECT statement using Snapshot placements, shard counts, global indexes,
// and StatisticsCatalog metadata, then runs DPhyp (or GOO fallback for >16
// tables) to produce a costed bushy distributed join plan.
func (snap *Snapshot) optimizeCoordinatorJoinPlan(
	stmt *bootstrap.SelectStmt,
	profile Profile,
) (queryplanner.JoinTreePlan, bool) {
	if snap == nil || stmt == nil || stmt.Set != nil || len(stmt.From) < 2 {
		return queryplanner.JoinTreePlan{}, false
	}
	n := len(stmt.From)
	rels := make([]queryplanner.JoinRelationSpec, n)
	for i, ref := range stmt.From {
		if ref.Kind != bootstrap.RelationTable || ref.Name == "" {
			return queryplanner.JoinTreePlan{}, false
		}
		spec := queryplanner.JoinRelationSpec{
			Name:     ref.Name,
			RowBytes: 128,
		}
		if placement, _, manifest, ok := snap.plannerTableFor(ref.Name); ok {
			shards := uint32(max(1, manifest.ShardCount()))
			spec.ShardCount = shards
			distCols := make([]string, 0, len(placement.Columns))
			for _, p := range placement.Columns {
				distCols = append(distCols, stripLeadingSlash(p))
			}
			spec.DistKeyCols = distCols
			if shards > 1 && len(distCols) > 0 {
				spec.Distribution = queryplanner.Distribution{
					Kind:       queryplanner.DistributionHash,
					Partitions: shards,
				}
			} else if shards > 1 {
				spec.Distribution = queryplanner.Distribution{
					Kind:       queryplanner.DistributionRandom,
					Partitions: shards,
				}
			} else {
				spec.Distribution = queryplanner.Distribution{
					Kind:       queryplanner.DistributionSingleton,
					Partitions: 1,
				}
			}
		}
		if ts, ok := snap.Statistics(ref.Name); ok {
			spec.TableStat = ts
			spec.HasTableStat = true
			spec.RowBytes = max(16, ts.RowBytes().Normalize(128).Value)
			colPaths := ts.AppendColumnPaths(nil)
			jts := queryplanner.BuildJoinTableStatsFromCatalog(ts, colPaths)
			// Also normalize column names without leading "/" for AST path matching.
			for ci := range jts.Columns {
				jts.Columns[ci].Name = stripLeadingSlash(jts.Columns[ci].Name)
			}
			spec.Stats = jts
			spec.HasStats = true
		}
		// Populate primary-key / unique-key constraints and ready indexes so
		// DPhyp recognizes PK-FK cardinality bounds and index nested-loop joins.
		snap.populateCoordinatorJoinRelationMetadata(ref.Name, &spec)
		// Attach local single-table filter hints from WHERE for cardinality estimation.
		spec.Filters = extractCoordinatorFilterHints(stmt.Where, i)
		rels[i] = spec
	}

	// Build initial operator tree from FROM[0] left-associated with FROM[1..N-1],
	// then convert via Moerkotte & Neumann CD-C into a conflict-aware hypergraph.
	tree := &queryplanner.JoinInputTree{IsLeaf: true, RelIdx: 0}
	for i := 1; i < n; i++ {
		ref := stmt.From[i]
		jt := mapSQLJoinType(ref.Join)
		var preds []queryplanner.JoinEdgeInput
		if ref.On != nil {
			for _, key := range ref.On.Keys {
				if key.Left == nil || key.Right == nil || len(key.Left.Segments) == 0 || len(key.Right.Segments) == 0 {
					continue
				}
				preds = append(preds, queryplanner.JoinEdgeInput{
					Left:     key.Left.Source,
					Right:    key.Right.Source,
					LeftCol:  key.Left.Segments[0].Key,
					RightCol: key.Right.Segments[0].Key,
				})
			}
		}
		// Also extract equijoin predicates from WHERE for INNER/CROSS joins.
		if jt == queryplanner.JoinInner || jt == queryplanner.JoinCross {
			whereEdges := extractCoordinatorJoinEdgesForSource(stmt.Where, i)
			if len(whereEdges) > 0 {
				preds = append(preds, whereEdges...)
				jt = queryplanner.JoinInner
			}
		}
		tree = &queryplanner.JoinInputTree{
			JoinType:           jt,
			Left:               tree,
			Right:              &queryplanner.JoinInputTree{IsLeaf: true, RelIdx: i},
			Predicates:         preds,
			NullRejectingLeft:  len(preds) > 0,
			NullRejectingRight: len(preds) > 0,
		}
	}

	hg := queryplanner.BuildHypergraphFromTree(rels, tree)
	effProfile := profile.withDefaults()
	hg.Objective = queryplanner.DefaultObjective()
	hg.Objective.MaxMemory = float64(effProfile.MaxAggregateBytes)
	return queryplanner.PlanJoinTree(hg), true
}

type coordinatorDistColKey struct {
	table int
	col   string
}

type coordinatorDistCBOScratch struct {
	planner    DistributedCBOPlanner
	relsBuf    [8]DistRelation
	statsBuf   [8]storeio.VCS1StatsView
	groupNames [8]distribution.DistributionName
	edgesBuf   [16]DistJoinEdge
	colKeysBuf [32]coordinatorDistColKey
}

func (sc *coordinatorDistCBOScratch) resetForPool() bool {
	// Keep the large pointer-free DP tables warm, but detach catalog views.
	clear(sc.planner.rels[:])
	clear(sc.planner.edges[:])
	clear(sc.relsBuf[:])
	clear(sc.statsBuf[:])
	clear(sc.groupNames[:])
	clear(sc.edgesBuf[:])
	clear(sc.colKeysBuf[:])
	return true
}

var sharedDistCBOPlannerPool = memlife.NewPool(nil, (*coordinatorDistCBOScratch).resetForPool)

// planCoordinatorDistributedPhysicalJoin runs SD1's zero-alloc
// PlanDistributedPhysicalJoin over a multi-table SELECT statement using catalog
// placements, shard counts, and statistics to select Colocated, BroadcastCSB2,
// RepartitionXCB2(+DBLM1), or CoordinatorGather(+DBLM1) physical join modes.
func (snap *Snapshot) planCoordinatorDistributedPhysicalJoin(
	stmt *bootstrap.SelectStmt,
	profile Profile,
) (DistributedPhysicalPlan, bool) {
	if snap == nil || stmt == nil || stmt.Set != nil || len(stmt.From) < 2 || len(stmt.From) > MaxDistributedPlanNodes/2 {
		return DistributedPhysicalPlan{}, false
	}
	n := len(stmt.From)
	for i := range n {
		if stmt.From[i].Kind != bootstrap.RelationTable || stmt.From[i].Name == "" {
			return DistributedPhysicalPlan{}, false
		}
	}

	sc := sharedDistCBOPlannerPool.Get()
	defer sharedDistCBOPlannerPool.Put(sc)

	rels := sc.relsBuf[:0]
	if n > len(sc.relsBuf) {
		rels = make([]DistRelation, 0, n)
	}
	stats := sc.statsBuf[:]
	if n > len(stats) {
		stats = make([]storeio.VCS1StatsView, n)
	}
	groupNames := sc.groupNames[:0]
	colKeys := sc.colKeysBuf[:0]

	internGroup := func(name distribution.DistributionName) uint16 {
		for i := range groupNames {
			if groupNames[i] == name {
				return uint16(i + 1)
			}
		}
		groupNames = append(groupNames, name)
		return uint16(len(groupNames))
	}
	internCol := func(table int, col string) uint32 {
		for i := range colKeys {
			if colKeys[i].table == table && colKeys[i].col == col {
				return uint32(i + 1)
			}
		}
		colKeys = append(colKeys, coordinatorDistColKey{table: table, col: col})
		return uint32(len(colKeys))
	}

	var maxShards uint16 = 1
	for i, ref := range stmt.From {
		var rowBytes uint32 = 128
		var rowCount uint64 = 1000
		var ts TableStatistic
		var hasTS bool
		if stat, ok := snap.Statistics(ref.Name); ok {
			ts = stat
			hasTS = true
			if rb := ts.RowBytes().Normalize(128).Value; rb > 0 {
				rowBytes = uint32(max(16, math.Round(rb)))
			}
			if rc := ts.Rows().Normalize(1000).Value; rc > 0 {
				rowCount = uint64(max(1, math.Round(rc)))
			}
		}
		stats[i] = storeio.VCS1StatsView{RowCount: rowCount, Verified: true}

		pl := DistTablePlacement{
			ShardCount:    1,
			PartitionKind: ShardPartitionSingle,
			RowBytes:      rowBytes,
		}
		if placement, _, manifest, ok := snap.plannerTableFor(ref.Name); ok {
			shards := uint16(max(1, manifest.ShardCount()))
			pl.ShardCount = shards
			pl.PlacementGroupID = internGroup(placement.Distribution)
			if shards > maxShards {
				maxShards = shards
			}
			switch {
			case shards > 1 && len(placement.Columns) == 1:
				pl.PartitionKind = ShardPartitionHash
				colName := stripLeadingSlash(placement.Columns[0])
				pl.PartitionColID = internCol(i, colName)
				if hasTS {
					if cs, ok := ts.Column(placement.Columns[0]); ok {
						if ndv := cs.Distinct().Normalize(0).Value; ndv > 0 {
							pl.JoinKeyNDV = uint64(max(1, math.Round(ndv)))
						}
					}
				}
			case shards > 1 && len(placement.Columns) > 1:
				pl.PartitionKind = ShardPartitionHash
			case shards > 1:
				pl.PartitionKind = ShardPartitionRandom
			default:
				pl.PartitionKind = ShardPartitionSingle
			}
		}
		rels = append(rels, DistRelation{
			TableID:   uint32(i + 1),
			Stats:     &stats[i],
			Caps:      queryengineCaps(rowBytes),
			Placement: pl,
		})
	}

	edges := sc.edgesBuf[:0]
	addEdge := func(lSrc, rSrc int, lCol, rCol string) {
		if lSrc < 0 || lSrc >= n || rSrc < 0 || rSrc >= n || lSrc == rSrc {
			return
		}
		if lSrc > rSrc {
			lSrc, rSrc = rSrc, lSrc
			lCol, rCol = rCol, lCol
		}
		lID := internCol(lSrc, lCol)
		rID := internCol(rSrc, rCol)
		for i := range edges {
			if int(edges[i].Left) == lSrc && int(edges[i].Right) == rSrc &&
				edges[i].LeftColID == lID && edges[i].RightColID == rID {
				return
			}
		}
		edges = append(edges, DistJoinEdge{
			Left:       uint8(lSrc),
			Right:      uint8(rSrc),
			LeftColID:  lID,
			RightColID: rID,
			EquiJoin:   true,
		})
	}
	for i := 1; i < n; i++ {
		ref := stmt.From[i]
		if ref.On != nil {
			for _, key := range ref.On.Keys {
				if key.Left == nil || key.Right == nil || len(key.Left.Segments) == 0 || len(key.Right.Segments) == 0 {
					continue
				}
				addEdge(key.Left.Source, key.Right.Source, key.Left.Segments[0].Key, key.Right.Segments[0].Key)
			}
		}
		jt := mapSQLJoinType(ref.Join)
		if jt == queryplanner.JoinInner || jt == queryplanner.JoinCross {
			whereEdges := extractCoordinatorJoinEdgesForSource(stmt.Where, i)
			for _, we := range whereEdges {
				addEdge(we.Left, we.Right, we.LeftCol, we.RightCol)
			}
		}
	}

	// Prefer the actual join-edge column's NDV for DBLM1 Bloom survival
	// estimation (falling back to the distribution key's NDV only if absent).
	for i := range edges {
		lIdx := int(edges[i].Left)
		rIdx := int(edges[i].Right)
		if lCol := colKeys[edges[i].LeftColID-1].col; lCol != "" {
			if ts, ok := snap.Statistics(stmt.From[lIdx].Name); ok {
				if cs, ok := ts.Column("/" + lCol); ok {
					if ndv := cs.Distinct().Normalize(0).Value; ndv > 0 {
						rels[lIdx].Placement.JoinKeyNDV = uint64(max(1, math.Round(ndv)))
					}
				}
			}
		}
		if rCol := colKeys[edges[i].RightColID-1].col; rCol != "" {
			if ts, ok := snap.Statistics(stmt.From[rIdx].Name); ok {
				if cs, ok := ts.Column("/" + rCol); ok {
					if ndv := cs.Distinct().Normalize(0).Value; ndv > 0 {
						rels[rIdx].Placement.JoinKeyNDV = uint64(max(1, math.Round(ndv)))
					}
				}
			}
		}
	}

	_ = profile
	in := DistCBOInput{
		Relations:         rels,
		Edges:             edges,
		NodeCount:         maxShards,
		Params:            DefaultDistCBOCostParams(),
		AllowCrossProduct: len(edges) == 0,
	}
	return PlanDistributedPhysicalJoin(in, &sc.planner)
}

func queryengineCaps(rowBytes uint32) queryengine.CBOStorageCaps {
	return queryengine.CBOStorageCaps{RowBytes: rowBytes}
}

// planCoordinatorTwoStageAgg reports whether stmt is eligible for SD2
// two-stage partial-to-final aggregation (COUNT, SUM, MIN, MAX, AVG as
// (sum, count) over XCB2/CSB2 blocks).
func planCoordinatorTwoStageAgg(stmt *bootstrap.SelectStmt) (PartialAggSpec, bool) {
	if stmt == nil || stmt.Set != nil || stmt.Distinct || len(stmt.Windows) != 0 {
		return PartialAggSpec{}, false
	}
	var spec PartialAggSpec
	hasAgg := false
	for i := range stmt.Columns {
		c := &stmt.Columns[i]
		if c.Window != nil {
			return PartialAggSpec{}, false
		}
		if c.Agg == bootstrap.AggNone {
			continue
		}
		if c.AggDistinct || c.AggFilter != nil || c.Scalar != nil {
			return PartialAggSpec{}, false
		}
		hasAgg = true
		var op PartialAggOp
		inputCol := -1
		if c.Path != nil && len(c.Path.Segments) > 0 {
			inputCol = i
		}
		switch c.Agg {
		case bootstrap.AggCount:
			op = PartialAggCount
		case bootstrap.AggSum:
			if inputCol < 0 {
				return PartialAggSpec{}, false
			}
			op = PartialAggSum
		case bootstrap.AggMin:
			if inputCol < 0 || requiresSemanticComparison(c.Path.Type) {
				return PartialAggSpec{}, false
			}
			op = PartialAggMin
		case bootstrap.AggMax:
			if inputCol < 0 || requiresSemanticComparison(c.Path.Type) {
				return PartialAggSpec{}, false
			}
			op = PartialAggMax
		case bootstrap.AggAvg:
			if inputCol < 0 {
				return PartialAggSpec{}, false
			}
			op = PartialAggAvg
		default:
			return PartialAggSpec{}, false
		}
		spec.Aggs = append(spec.Aggs, PartialAggField{Op: op, InputCol: inputCol})
	}
	if !hasAgg {
		return PartialAggSpec{}, false
	}
	for i := range stmt.GroupBy {
		if stmt.GroupBy[i] == nil || len(stmt.GroupBy[i].Segments) == 0 ||
			requiresSemanticComparison(stmt.GroupBy[i].Type) {
			return PartialAggSpec{}, false
		}
		spec.GroupKeyCols = append(spec.GroupKeyCols, i)
	}
	return spec, true
}

// planCoordinatorWindowMode classifies a SELECT with window functions as
// WindowModeAligned (zero-shuffle) or WindowModeRepartition (XCB2 shuffle)
// using SD2's PlanDistributedWindowModeFromSQL against the driving table's
// shard distribution key pointers.
func (snap *Snapshot) planCoordinatorWindowMode(stmt *bootstrap.SelectStmt) (DistributedWindowMode, bool) {
	if snap == nil || stmt == nil || stmt.Set != nil || len(stmt.From) == 0 {
		return 0, false
	}
	hasWindow := false
	for i := range stmt.Columns {
		if stmt.Columns[i].Window != nil {
			hasWindow = true
			break
		}
	}
	if !hasWindow {
		return 0, false
	}
	var distKeys []string
	if stmt.From[0].Kind == bootstrap.RelationTable && stmt.From[0].Name != "" {
		if placement, _, _, ok := snap.plannerTableFor(stmt.From[0].Name); ok {
			distKeys = placement.Columns
		}
	}
	return PlanDistributedWindowModeFromSQL(stmt, distKeys), true
}

func pointerTopLevelColumn(pointer string) (string, bool) {
	if !strings.HasPrefix(pointer, "/") || strings.Contains(pointer[1:], "/") {
		return "", false
	}
	col := strings.ReplaceAll(strings.ReplaceAll(pointer[1:], "~1", "/"), "~0", "~")
	return col, col != ""
}

func (snap *Snapshot) populateCoordinatorJoinRelationMetadata(table string, spec *queryplanner.JoinRelationSpec) {
	if snap == nil || spec == nil || table == "" {
		return
	}
	addUniqueKey := func(cols []string) {
		if len(cols) == 0 {
			return
		}
		for _, existing := range spec.UniqueKeys {
			if slices.Equal(existing, cols) {
				return
			}
		}
		spec.UniqueKeys = append(spec.UniqueKeys, slices.Clone(cols))
	}
	indexSelectivity := func(cols []string, unique bool) float64 {
		if unique && spec.HasStats && spec.Stats.RowCount > 0 {
			return 1.0 / float64(spec.Stats.RowCount)
		}
		if len(cols) > 0 && spec.HasStats {
			if cs, ok := spec.Stats.Column(cols[0]); ok && cs.DistinctEstimate > 0 {
				return 1.0 / float64(cs.DistinctEstimate)
			}
		}
		return 0
	}
	addIndex := func(name string, cols []string, unique bool) {
		if len(cols) == 0 {
			return
		}
		for i := range spec.Indexes {
			if slices.Equal(spec.Indexes[i].Columns, cols) {
				if unique && !spec.Indexes[i].Unique {
					spec.Indexes[i].Unique = true
					spec.Indexes[i].Selectivity = indexSelectivity(cols, true)
				}
				return
			}
		}
		spec.Indexes = append(spec.Indexes, queryplanner.JoinIndexInfo{
			Name:        name,
			Columns:     slices.Clone(cols),
			Unique:      unique,
			Selectivity: indexSelectivity(cols, unique),
		})
	}
	extractTopLevelPaths := func(paths []string) (cols []string, allTopLevel bool) {
		if len(paths) == 0 {
			return nil, false
		}
		cols = make([]string, 0, len(paths))
		for _, p := range paths {
			col, ok := pointerTopLevelColumn(p)
			if !ok {
				return cols, false
			}
			cols = append(cols, col)
		}
		return cols, len(cols) == len(paths)
	}

	// 1. Replicated table primary key.
	if entry, replicated := snap.replicatedTableAtBytes(byteview.Bytes(table)); replicated {
		if profile, ok := snap.replicatedTableProfileAt(entry); ok && len(profile.PrimaryKeys) > 0 {
			if pkCols, allTop := extractTopLevelPaths(profile.PrimaryKeys); len(pkCols) > 0 && allTop {
				addUniqueKey(pkCols)
				addIndex("primary_key", pkCols, true)
			}
		}
	}

	// 2. Declared SQL table schema (primary key and declared unique/secondary indexes).
	if info, ok := snap.declaredTableInfo(table); ok {
		pkPaths := info.PrimaryKeys
		if len(pkPaths) == 0 && info.PrimaryKey != "" {
			pkPaths = []string{info.PrimaryKey}
		}
		if pkCols, allTop := extractTopLevelPaths(pkPaths); len(pkCols) > 0 && allTop {
			addUniqueKey(pkCols)
			addIndex("primary_key", pkCols, true)
		}
		for _, idx := range info.Indexes {
			if idx.Method == "tin" {
				continue
			}
			cols, allTop := extractTopLevelPaths(idx.Paths)
			if len(cols) == 0 {
				continue
			}
			addIndex(idx.Name, cols, idx.Unique && allTop)
			if idx.Unique && allTop {
				addUniqueKey(cols)
			}
		}
	}

	// 3. Ready catalog indexes (local and global).
	indexes := snap.Indexes(table)
	for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
		meta, ok := indexes.At(ordinal)
		if !ok || !meta.Ready() || meta.Flags&IndexTin != 0 || meta.PathCount == 0 {
			continue
		}
		cols, allTop := extractTopLevelPaths(meta.Paths[:meta.PathCount])
		if len(cols) == 0 {
			continue
		}
		isUnique := meta.Flags&IndexUnique != 0
		addIndex(meta.Name, cols, isUnique && allTop)
		if isUnique && allTop {
			addUniqueKey(cols)
		}
	}
}

func stripLeadingSlash(path string) string {
	if len(path) > 0 && path[0] == '/' {
		return path[1:]
	}
	return path
}

func mapSQLJoinType(j bootstrap.JoinKind) queryplanner.JoinType {
	switch j {
	case bootstrap.JoinInner:
		return queryplanner.JoinInner
	case bootstrap.JoinLeft:
		return queryplanner.JoinLeft
	case bootstrap.JoinRight:
		return queryplanner.JoinRight
	case bootstrap.JoinFull:
		return queryplanner.JoinFull
	case bootstrap.JoinCross:
		return queryplanner.JoinCross
	default:
		return queryplanner.JoinInner
	}
}

func extractCoordinatorFilterHints(expr *bootstrap.Expr, source int) []queryplanner.JoinFilterHint {
	if expr == nil {
		return nil
	}
	if expr.Kind == bootstrap.ExprAnd {
		var out []queryplanner.JoinFilterHint
		for _, k := range expr.Kids {
			out = append(out, extractCoordinatorFilterHints(k, source)...)
		}
		return out
	}
	if expr.Path == nil || expr.Path.Source != source || len(expr.Path.Segments) != 1 || expr.RightPath != nil || expr.Subquery != nil {
		return nil
	}
	col := expr.Path.Segments[0].Key
	switch expr.Kind {
	case bootstrap.ExprCompare:
		valJSON := operandHintJSON(expr.Value)
		switch expr.Op {
		case bootstrap.OpEq:
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterEq, LowerJSON: valJSON}}
		case bootstrap.OpNe:
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterNeq}}
		case bootstrap.OpLt:
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterLt, UpperJSON: valJSON}}
		case bootstrap.OpLe:
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterLte, UpperJSON: valJSON}}
		case bootstrap.OpGt:
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterGt, LowerJSON: valJSON}}
		case bootstrap.OpGe:
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterGte, LowerJSON: valJSON}}
		}
	case bootstrap.ExprIn:
		if !expr.Negated {
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterIn, InCount: len(expr.List)}}
		}
	case bootstrap.ExprIsNull:
		if expr.Negated {
			return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterIsNotNull}}
		}
		return []queryplanner.JoinFilterHint{{Column: col, Op: queryplanner.JoinFilterIsNull}}
	}
	return nil
}

func operandHintJSON(op bootstrap.Operand) string {
	switch op.Kind {
	case bootstrap.OperandString:
		s, err := queryplanner.CanonicalStatisticString(op.Text)
		if err != nil {
			return ""
		}
		return s
	case bootstrap.OperandNumber:
		return op.Text
	default:
		return ""
	}
}

func extractCoordinatorJoinEdgesForSource(expr *bootstrap.Expr, rightSource int) []queryplanner.JoinEdgeInput {
	if expr == nil {
		return nil
	}
	if expr.Kind == bootstrap.ExprAnd {
		var out []queryplanner.JoinEdgeInput
		for _, k := range expr.Kids {
			out = append(out, extractCoordinatorJoinEdgesForSource(k, rightSource)...)
		}
		return out
	}
	if expr.Kind == bootstrap.ExprCompare && expr.Op == bootstrap.OpEq &&
		expr.Path != nil && expr.RightPath != nil &&
		len(expr.Path.Segments) == 1 && len(expr.RightPath.Segments) == 1 {
		l, r := expr.Path, expr.RightPath
		if l.Source == rightSource && r.Source < rightSource {
			l, r = r, l
		}
		if l.Source < rightSource && r.Source == rightSource {
			return []queryplanner.JoinEdgeInput{{
				Left:     l.Source,
				Right:    r.Source,
				LeftCol:  l.Segments[0].Key,
				RightCol: r.Segments[0].Key,
			}}
		}
	}
	return nil
}
