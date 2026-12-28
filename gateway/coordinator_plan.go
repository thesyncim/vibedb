package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	queryplanner "github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

type coordinatorSourcePlan struct {
	tables        []string
	dispatch      *plan
	explanation   Explanation
	joinPlan      *queryplanner.JoinTreePlan
	distJoinPlan  *DistributedPhysicalPlan
	twoStageAgg   bool
	twoStageSpec  PartialAggSpec
	windowMode    DistributedWindowMode
	sources       coordinatorSources
	fullyFiltered bytemap.Set
}

// planCoordinator is shared by execution and EXPLAIN. Every physical source is
// routed from its complete consumer domain before any shard is contacted.
func (e *Executor) planCoordinator(ctx context.Context, snap *Snapshot, q Query, prepared *PreparedPlan, profile Profile, args []any) (*coordinatorSourcePlan, error) {
	sources, _ := e.coordinatorSources(prepared.statement.Select)
	return e.planCoordinatorSources(ctx, snap, q, prepared, profile, args, sources)
}

// coordinatorSources decides how the shards send the tables of stmt. The
// second result is available only when every source projects known columns.
func (e *Executor) coordinatorSources(stmt *sqlast.SelectStmt) (coordinatorSources, coordinatorLiveTables) {
	var live coordinatorLiveTables
	if !e.wholeDocuments {
		live = coordinatorLiveColumns(stmt)
	}
	sources := newCoordinatorSources(coordinatorPhysicalTables(stmt), live)
	for _, cols := range sources.columns {
		if cols == nil {
			return sources, nil
		}
	}
	return sources, live
}

func (e *Executor) planCoordinatorSources(ctx context.Context, snap *Snapshot, q Query, prepared *PreparedPlan, profile Profile, args []any, sources coordinatorSources) (*coordinatorSourcePlan, error) {
	tables := sources.tables
	type distGroup struct {
		name    distribution.DistributionName
		indices []int
	}
	var groupFast [4]distGroup
	groups := groupFast[:0]
	var groupIdx bytemap.Table[uint32]
	findOrAddGroup := func(name distribution.DistributionName) *distGroup {
		if groupIdx.Len() > 0 {
			if idx, ok := groupIdx.GetString(string(name)); ok {
				return &groups[idx]
			}
			idx := uint32(len(groups))
			groups = append(groups, distGroup{name: name})
			groupIdx.PutString(string(name), idx)
			return &groups[idx]
		}
		for i := range groups {
			if groups[i].name == name {
				return &groups[i]
			}
		}
		idx := uint32(len(groups))
		groups = append(groups, distGroup{name: name})
		if len(groups) >= 8 {
			groupIdx.Reserve(len(groups) * 2)
			for i := range groups {
				groupIdx.PutString(string(groups[i].name), uint32(i))
			}
		}
		return &groups[idx]
	}
	for i, table := range tables {
		placement, _, _, ok := snap.plannerTableFor(table)
		if !ok {
			return nil, &PlanError{Table: table, Reason: "no placement in pinned catalog generation", cause: ErrTableNotPlaced}
		}
		g := findOrAddGroup(placement.Distribution)
		g.indices = append(g.indices, i)
	}
	constraints, err := snap.coordinatorConstraints(prepared.statement.Select, args)
	if err != nil {
		return nil, err
	}
	// Check equivalence-class contradictions across inner-joined tables
	// (e.g. a.k = 'x' AND b.k = 'y' AND a.k = b.k => empty result, 0 shards).
	if coordinatorEquivContradictory(prepared.statement.Select, args) {
		for _, table := range tables {
			if c, ok := constraints.get(table); ok {
				for i := range c {
					c[i] = distribution.EmptyDomain()
				}
			}
		}
	}
	localFilters, fullyFiltered := coordinatorLocalSourceFilters(prepared.statement.Select, args)
	all := &plan{generation: snap.Generation(), apart: true}
	var descBuf [512]byte
	desc := append(descBuf[:0], "CoordinatorQuery (shared SQL engine; bounded source materialization)"...)
	var joinPlanPtr *queryplanner.JoinTreePlan
	if jp, ok := snap.optimizeCoordinatorJoinPlan(prepared.statement.Select, profile); ok && jp.Root != nil {
		joinPlanPtr = &jp
		leaves := jp.Root.Leaves()
		desc = append(desc, "\n  JoinPlan algorithm="...)
		desc = append(desc, jp.Algorithm...)
		desc = append(desc, " est_rows="...)
		desc = strconv.AppendFloat(desc, jp.Root.EstimatedRows, 'f', 1, 64)
		desc = append(desc, " strategy="...)
		desc = append(desc, jp.Root.Strategy.String()...)
		desc = append(desc, " pairs="...)
		desc = strconv.AppendInt(desc, int64(jp.CsgCmpPairs), 10)
		desc = append(desc, " order=["...)
		wrote := false
		for _, idx := range leaves {
			if idx >= 0 && idx < len(prepared.statement.Select.From) {
				if wrote {
					desc = append(desc, ',')
				}
				name := prepared.statement.Select.From[idx].Alias
				if name == "" {
					name = prepared.statement.Select.From[idx].Name
				}
				desc = append(desc, name...)
				wrote = true
			}
		}
		desc = append(desc, ']')
	}
	var distJoinPlanPtr *DistributedPhysicalPlan
	if dp, ok := snap.planCoordinatorDistributedPhysicalJoin(prepared.statement.Select, profile); ok && dp.Root >= 0 {
		distJoinPlanPtr = &dp
		for i := int16(0); i < dp.Len; i++ {
			node := &dp.Nodes[i]
			if node.DistMode == DistJoinNone {
				continue
			}
			desc = append(desc, "\n  DistJoin mode="...)
			desc = append(desc, node.DistMode.String()...)
			if node.Flags&DistFlagPredicateTransfer != 0 {
				desc = append(desc, "+DBLM1"...)
			}
			desc = append(desc, " est_rows="...)
			desc = strconv.AppendFloat(desc, node.EstRows, 'f', 1, 64)
			desc = append(desc, " net_bytes="...)
			desc = strconv.AppendFloat(desc, node.NetBytes, 'f', 0, 64)
			desc = append(desc, " bloom_bytes="...)
			desc = strconv.AppendInt(desc, int64(node.BloomBytes), 10)
			desc = append(desc, " total_cost="...)
			desc = strconv.AppendFloat(desc, node.TotalCost, 'f', 1, 64)
		}
	}
	twoStageSpec, twoStageAgg := planCoordinatorTwoStageAgg(prepared.statement.Select)
	if twoStageAgg {
		desc = append(desc, "\n  TwoStagePartialAgg groups="...)
		desc = strconv.AppendInt(desc, int64(len(twoStageSpec.GroupKeyCols)), 10)
		desc = append(desc, " aggs="...)
		desc = strconv.AppendInt(desc, int64(len(twoStageSpec.Aggs)), 10)
		desc = append(desc, " wire=XCB2"...)
	}
	winMode, hasWindow := snap.planCoordinatorWindowMode(prepared.statement.Select)
	if hasWindow {
		if winMode == WindowModeAligned {
			desc = append(desc, "\n  AlignedWindow mode="...)
		} else {
			desc = append(desc, "\n  RepartitionXCB2Window mode="...)
		}
		desc = append(desc, winMode.String()...)
	}
	scanReadCut := q.ReadCut
	scanReadCutPinned := q.ReadCutPinned
	if profile.ReadPolicy == shardservice.ReadStale && (!scanReadCutPinned || scanReadCut.IsEmpty()) {
		var cutErr error
		if scanReadCut, cutErr = profile.staleReadCut(e.hlcClock(), q.ReadCut); cutErr != nil {
			return nil, cutErr
		}
		scanReadCutPinned = true
	}
	type shardSlot struct {
		id  distribution.ShardID
		idx int
	}
	var explanation Explanation
	available := 0
	for gi := range groups {
		name := groups[gi].name
		var shardFast [8]shardSlot
		shardN := 0
		var byShard bytemap.Table[uint32]
		lookupShard := func(id distribution.ShardID) (int, bool) {
			if byShard.Len() > 0 {
				idx, ok := byShard.GetString(string(id))
				return int(idx), ok
			}
			for i := range shardN {
				if shardFast[i].id == id {
					return shardFast[i].idx, true
				}
			}
			return 0, false
		}
		putShard := func(id distribution.ShardID, idx int) {
			if byShard.Len() > 0 {
				byShard.PutString(string(id), uint32(idx))
				return
			}
			if shardN < len(shardFast) {
				shardFast[shardN] = shardSlot{id: id, idx: idx}
				shardN++
				return
			}
			byShard.Reserve(len(shardFast) * 2)
			for i := range shardN {
				byShard.PutString(string(shardFast[i].id), uint32(shardFast[i].idx))
			}
			byShard.PutString(string(id), uint32(idx))
		}
		countedManifest := false
		for _, index := range groups[gi].indices {
			scan := Query{
				SQL:           `SELECT "$doc" FROM ` + quoteSQLIdentifier(tables[index]),
				Class:         q.Class,
				ReadCut:       scanReadCut,
				ReadCutPinned: scanReadCutPinned,
				ReadAsOf:      q.ReadAsOf,
			}
			scanPrepared, prepareErr := snap.Prepare(ctx, scan.SQL)
			if prepareErr != nil {
				return nil, prepareErr
			}
			bound, bindErr := scanPrepared.Bind(nil)
			if bindErr != nil {
				return nil, bindErr
			}
			bound.constraints, _ = constraints.get(tables[index])
			routed, routeErr := e.routeContext(ctx, snap, &scan, bound, profile)
			if routeErr != nil {
				return nil, routeErr
			}
			if !countedManifest {
				available += bound.manifest.ShardCount()
				countedManifest = true
			}
			if routed.scatter > all.scatter {
				all.scatter = routed.scatter
			}
			fragment := sources.fragment(tables[index], index)
			desc = append(desc, "\n  Source "...)
			desc = strconv.AppendQuote(desc, tables[index])
			desc = append(desc, " distribution="...)
			desc = strconv.AppendQuote(desc, string(name))
			desc = append(desc, " shards="...)
			desc = strconv.AppendInt(desc, int64(len(routed.calls)), 10)
			desc = append(desc, '/')
			desc = strconv.AppendInt(desc, int64(bound.manifest.ShardCount()), 10)
			desc = append(desc, " route="...)
			desc = append(desc, routed.kind.String()...)
			desc = append(desc, " reason="...)
			desc = append(desc, routed.scatter.String()...)
			if projectedCols := sources.columns[index]; projectedCols != nil {
				desc = append(desc, " projection=["...)
				for ci, col := range projectedCols {
					if ci > 0 {
						desc = append(desc, ',')
					}
					desc = append(desc, col...)
				}
				desc = append(desc, ']')
			} else {
				desc = append(desc, " projection=*"...)
			}
			explanation.Cost = explanation.Cost.Plus(routed.physical.Cost)
			explanation.Planning.PlanNodes += routed.planning.PlanNodes
			placement, _, _, _ := snap.plannerTableFor(tables[index])
			filter, params := coordinatorSourceFilter(placement.Columns, bound.constraints)
			if lf, ok := lookupCoordinatorLocalFilter(localFilters, tables[index]); ok && lf.sql != "" {
				if filter == "" {
					filter = " WHERE " + lf.sql
				} else {
					filter += " AND " + lf.sql
				}
				params = append(params, lf.params...)
			}
			fragment += filter
			for _, call := range routed.calls {
				desc = append(desc, "\n    Shard "...)
				desc = strconv.AppendQuote(desc, string(call.target.Shard))
				desc = append(desc, " allocation="...)
				desc = strconv.AppendUint(desc, uint64(call.target.AllocationGeneration), 10)
				desc = append(desc, " epoch="...)
				desc = strconv.AppendUint(desc, uint64(call.target.OwnershipEpoch), 10)
				if prior, exists := lookupShard(call.target.Shard); exists {
					all.calls[prior].req.SQL += " UNION ALL " + fragment
					all.calls[prior].req.Params = append(all.calls[prior].req.Params, params...)
					// Each relation can route via a different subset of keys.
					// The common snapshot must fence their complete union.
					// The existing call already owns the full shard access scope.
					// This call's request shell is unused; recycle it.
					if call.req != nil {
						*call.req = shardservice.ShardRequest{}
						shardRequestPool.Put(call.req)
					}
					if call.pkScratch != nil {
						clear(call.pkScratch.key[:])
						call.pkScratch.keys[0] = nil
						pkPointScratchPool.Put(call.pkScratch)
					}
					continue
				}
				call.req.SQL = fragment
				call.req.Params = append([]shardservice.Param(nil), params...)
				call.req.PrimaryKeyRead = shardservice.PrimaryKeyReadRequest{}
				// Full shard scopes remain a conservative fence for the combined
				// relation scan, including unbound placement ordinals.
				call.req.BucketBits, call.req.AccessScopes = wholeShardAccessScope(bound.manifest, call.target, bound.spec.EffectiveBucketBits())
				putShard(call.target.Shard, len(all.calls))
				all.calls = append(all.calls, call)
			}
			routed.calls = nil
			routed.release()
		}
	}

	switch {
	case len(all.calls) == 0:
		all.kind, all.scatter = distribution.RouteEmpty, ScatterNone
	case len(all.calls) == 1:
		all.kind, all.scatter = distribution.RouteSingle, ScatterNone
	case len(all.calls) == available || all.scatter != ScatterNone:
		all.kind = distribution.RouteScatter
		if all.scatter == ScatterNone {
			all.scatter = ScatterAllShards
		}
	default:
		all.kind = distribution.RouteTargeted
	}
	if all.kind == distribution.RouteScatter && profile.Policy.Admission == distribution.AdmissionTargetedOnly {
		return nil, distribution.ErrScatterRejected
	}
	limits := distribution.NewRoutePolicy(profile.Policy.Admission, profile.Policy.Limits).Limits
	if len(all.calls) > limits.MaxTargetShards {
		return nil, &distribution.TargetLimitError{Limit: limits.MaxTargetShards, Count: len(all.calls)}
	}
	explanation.PhysicalPlan = string(desc)
	h := sha256.New()
	_, _ = h.Write(byteview.Bytes(q.SQL))
	var zeroSep [1]byte
	_, _ = h.Write(zeroSep[:])
	_, _ = h.Write(desc)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	explanation.PlanFingerprint = hex.EncodeToString(sum[:])
	explanation.RouteKind, explanation.ScatterReason = all.kind, all.scatter
	explanation.Shards, explanation.Generation = len(all.calls), snap.Generation()
	explanation.Planning.PlanNodes++
	return &coordinatorSourcePlan{
		tables:        tables,
		dispatch:      all,
		explanation:   explanation,
		joinPlan:      joinPlanPtr,
		distJoinPlan:  distJoinPlanPtr,
		twoStageAgg:   twoStageAgg,
		twoStageSpec:  twoStageSpec,
		windowMode:    winMode,
		sources:       sources,
		fullyFiltered: fullyFiltered,
	}, nil
}

func (e *Executor) explainCoordinator(ctx context.Context, snap *Snapshot, q Query, prepared *PreparedPlan, profile Profile, args []any) (*Explanation, error) {
	types, err := postgresQueryParameterTypes(q.ParamTypes, prepared.params)
	if err != nil {
		return nil, err
	}
	compiled, err := query.PrepareParsedStatementWithParameterTypes(q.SQL, prepared.statement.Select, types)
	if err != nil {
		return nil, err
	}
	compiled.Release()
	if err := sqldriver.ValidateSQLPathComparisonDomains(q.SQL, prepared.statement.Select, snap.declaredSQLPathDomain); err != nil {
		return nil, err
	}
	sourcePlan, err := e.planCoordinator(ctx, snap, q, prepared, profile, args)
	if err != nil {
		return nil, err
	}
	return &sourcePlan.explanation, nil
}
