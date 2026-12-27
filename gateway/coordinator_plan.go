package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	queryplanner "github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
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
	return e.planCoordinatorSources(ctx, snap, q, prepared, profile, args, e.coordinatorSources(prepared.statement.Select))
}

// coordinatorSources decides how the shards send the tables of stmt.
func (e *Executor) coordinatorSources(stmt *sqlast.SelectStmt) coordinatorSources {
	var live []coordinatorLiveTable
	if !e.wholeDocuments {
		live = coordinatorLiveColumns(stmt)
	}
	return newCoordinatorSources(coordinatorPhysicalTables(stmt), live)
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
	constraints, err := coordinatorConstraints(snap, prepared.statement.Select, args)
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
	localFilters, fullyFiltered := coordinatorLocalSourceFiltersWithStatus(prepared.statement.Select, args)
	all := &plan{generation: snap.Generation(), apart: true}
	var descBuf [512]byte
	desc := append(descBuf[:0], "CoordinatorQuery (shared SQL engine; bounded source materialization)"...)
	var joinPlanPtr *queryplanner.JoinTreePlan
	if jp, ok := optimizeCoordinatorJoinPlan(snap, prepared.statement.Select, profile); ok && jp.Root != nil {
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
	if dp, ok := planCoordinatorDistributedPhysicalJoin(snap, prepared.statement.Select, profile); ok && dp.Root >= 0 {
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
	winMode, hasWindow := planCoordinatorWindowMode(snap, prepared.statement.Select)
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
			releasePlan(routed)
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

// coordinatorSourceFilter emits necessary key predicates for source rows. Only
// top-level pointer fields are translated: nested array/object pointer spelling
// needs a separate semantic proof. Shard routing still uses every ordinal.
func coordinatorSourceFilter(columns []string, domains distribution.BoundConstraints) (string, []shardservice.Param) {
	var b strings.Builder
	var params []shardservice.Param
	for i, pointer := range columns {
		if i >= len(domains) || domains[i].Kind != distribution.DomainFinite || len(domains[i].Values) == 0 || !strings.HasPrefix(pointer, "/") || strings.Contains(pointer[1:], "/") {
			continue
		}
		field := strings.ReplaceAll(strings.ReplaceAll(pointer[1:], "~1", "/"), "~0", "~")
		if b.Len() == 0 {
			b.WriteString(" WHERE ")
		} else {
			b.WriteString(" AND ")
		}
		b.WriteString(quoteSQLIdentifier(field))
		b.WriteString(" IN (")
		for j, value := range domains[i].Values {
			if j != 0 {
				b.WriteByte(',')
			}
			b.WriteByte('?')
			if text, ok := value.StringValue(); ok {
				params = append(params, shardservice.StringParam(text))
			} else if number, ok := value.NumberSpelling(); ok {
				params = append(params, shardservice.NumberParam(number))
			}
		}
		b.WriteByte(')')
	}
	return b.String(), params
}

type coordinatorLocalFilter struct {
	sql    string
	params []shardservice.Param
}

// coordinatorEquivContradictory uses planner.EquivClasses to detect
// unsatisfiable conjunctive equality chains across INNER-joined sources
// (e.g. a.k = 1 AND b.k = 2 AND a.k = b.k).
func coordinatorEquivContradictory(stmt *sqlast.SelectStmt, args []any) bool {
	if stmt == nil || stmt.Set != nil || stmt.With != nil || stmt.Correlation != nil || len(stmt.From) == 0 {
		return false
	}
	// Only safe when all joins are INNER / CROSS and there is no outer join
	// or HAVING COUNT(*)=0 style empty-group survival.
	if stmt.Having != nil || len(stmt.GroupBy) == 0 && coordinatorSelectHasAggregate(stmt) {
		return false
	}
	for i := 1; i < len(stmt.From); i++ {
		if stmt.From[i].Join != sqlast.JoinInner && stmt.From[i].Join != sqlast.JoinCross {
			return false
		}
	}
	eq := queryplanner.NewEquivClasses()
	var colIDs bytemap.Table[queryplanner.ColumnID]
	var stackKey [128]byte
	keyBuf := stackKey[:0]
	nextID := queryplanner.ColumnID(1)
	internCol := func(path *sqlast.PathExpr) (queryplanner.ColumnID, bool) {
		if path == nil || path.MergedUsing != 0 || len(path.Segments) == 0 {
			return 0, false
		}
		keyBuf = strconv.AppendInt(keyBuf[:0], int64(path.Source), 10)
		keyBuf = append(keyBuf, ':')
		keyBuf = path.AppendPointer(keyBuf)
		if id, ok := colIDs.Get(keyBuf); ok {
			return id, true
		}
		id := nextID
		nextID++
		colIDs.Put(keyBuf, id)
		return id, true
	}
	for i := 1; i < len(stmt.From); i++ {
		if stmt.From[i].On == nil {
			continue
		}
		for _, k := range stmt.From[i].On.Keys {
			l, okL := internCol(k.Left)
			r, okR := internCol(k.Right)
			if okL && okR {
				eq.AddEquality(l, r)
			}
		}
	}
	var walk func(*sqlast.Expr)
	walk = func(e *sqlast.Expr) {
		if e == nil {
			return
		}
		if e.Kind == sqlast.ExprAnd {
			for _, kid := range e.Kids {
				walk(kid)
			}
			return
		}
		if key, val, ok := sqlast.NullSafeEqualityPathOperand(e); ok {
			if val.Kind == sqlast.OperandNull {
				return
			}
			id, ok := internCol(key)
			if !ok {
				return
			}
			if valJSON, ok := operandCanonicalJSON(val, args); ok {
				eq.AddConstant(id, valJSON)
			}
			return
		}
		if e.Kind != sqlast.ExprCompare || e.Op != sqlast.OpEq || e.Negated || e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil {
			return
		}
		if e.RightPath != nil {
			l, okL := internCol(e.Path)
			r, okR := internCol(e.RightPath)
			if okL && okR {
				eq.AddEquality(l, r)
			}
			return
		}
		id, ok := internCol(e.Path)
		if !ok {
			return
		}
		if valJSON, ok := operandCanonicalJSON(e.Value, args); ok {
			eq.AddConstant(id, valJSON)
		}
	}
	walk(stmt.Where)
	return eq.Contradictory()
}

func coordinatorSelectHasAggregate(stmt *sqlast.SelectStmt) bool {
	if stmt == nil {
		return false
	}
	for _, c := range stmt.Columns {
		if c.Agg != sqlast.AggNone {
			return true
		}
	}
	return false
}

func operandCanonicalJSON(op sqlast.Operand, args []any) (string, bool) {
	switch op.Kind {
	case sqlast.OperandString:
		s, err := queryplanner.CanonicalStatisticString(op.Text)
		return s, err == nil
	case sqlast.OperandNumber:
		s, err := queryplanner.CanonicalScalarJSON(op.Text)
		return s, err == nil && s != "null"
	case sqlast.OperandBool:
		if op.Bool {
			return "true", true
		}
		return "false", true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return "", false
		}
		switch v := args[op.Ordinal].(type) {
		case string:
			s, err := queryplanner.CanonicalStatisticString(v)
			return s, err == nil
		case *string:
			if v == nil {
				return "", false
			}
			s, err := queryplanner.CanonicalStatisticString(*v)
			return s, err == nil
		case []byte:
			encoded, err := queryplanner.AppendCanonicalStatisticStringBytes(nil, v)
			return string(encoded), err == nil
		case bool:
			if v {
				return "true", true
			}
			return "false", true
		case *bool:
			if v == nil {
				return "", false
			}
			if *v {
				return "true", true
			}
			return "false", true
		case query.Number:
			s, err := queryplanner.CanonicalScalarJSON(string(v))
			return s, err == nil && s != "null"
		case *query.Number:
			if v == nil {
				return "", false
			}
			s, err := queryplanner.CanonicalScalarJSON(string(*v))
			return s, err == nil && s != "null"
		case vibejson.RawValue:
			encoded, err := queryplanner.AppendCanonicalScalarJSON(nil, v.Src)
			if err != nil || bytes.Equal(encoded, []byte("null")) {
				return "", false
			}
			return string(encoded), true
		case int:
			s, err := queryplanner.CanonicalScalarJSON(strconv.Itoa(v))
			return s, err == nil
		case int8:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatInt(int64(v), 10))
			return s, err == nil
		case int16:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatInt(int64(v), 10))
			return s, err == nil
		case int32:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatInt(int64(v), 10))
			return s, err == nil
		case int64:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatInt(v, 10))
			return s, err == nil
		case *int64:
			if v == nil {
				return "", false
			}
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatInt(*v, 10))
			return s, err == nil
		case uint:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatUint(uint64(v), 10))
			return s, err == nil
		case uint8:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatUint(uint64(v), 10))
			return s, err == nil
		case uint16:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatUint(uint64(v), 10))
			return s, err == nil
		case uint32:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatUint(uint64(v), 10))
			return s, err == nil
		case uint64:
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatUint(v, 10))
			return s, err == nil
		case float32:
			f := float64(v)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return "", false
			}
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatFloat(f, 'g', -1, 32))
			return s, err == nil
		case float64:
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return "", false
			}
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatFloat(v, 'g', -1, 64))
			return s, err == nil
		case *float64:
			if v == nil || math.IsNaN(*v) || math.IsInf(*v, 0) {
				return "", false
			}
			s, err := queryplanner.CanonicalScalarJSON(strconv.FormatFloat(*v, 'g', -1, 64))
			return s, err == nil
		}
	}
	return "", false
}

type coordinatorTableFilter struct {
	table  string
	filter coordinatorLocalFilter
}

func lookupCoordinatorLocalFilter(filters []coordinatorTableFilter, table string) (coordinatorLocalFilter, bool) {
	for i := range filters {
		if filters[i].table == table {
			return filters[i].filter, true
		}
	}
	return coordinatorLocalFilter{}, false
}

type coordinatorTableCount struct {
	table string
	count uint32
}

type coordinatorTableCounter struct {
	fast     [8]coordinatorTableCount
	n        int
	overflow bytemap.Table[uint32]
}

func (c *coordinatorTableCounter) add(name string) {
	if c.overflow.Len() > 0 {
		if p, ok := c.overflow.GetPtrString(name); ok {
			*p++
		} else {
			c.overflow.PutString(name, 1)
		}
		return
	}
	for i := range c.n {
		if c.fast[i].table == name {
			c.fast[i].count++
			return
		}
	}
	if c.n < len(c.fast) {
		c.fast[c.n] = coordinatorTableCount{table: name, count: 1}
		c.n++
		return
	}
	c.overflow.Reserve(len(c.fast) * 2)
	for i := range c.n {
		c.overflow.PutString(c.fast[i].table, c.fast[i].count)
	}
	c.overflow.PutString(name, 1)
}

func (c *coordinatorTableCounter) get(name string) uint32 {
	if c.overflow.Len() > 0 {
		v, _ := c.overflow.GetString(name)
		return v
	}
	for i := range c.n {
		if c.fast[i].table == name {
			return c.fast[i].count
		}
	}
	return 0
}

func coordinatorCountTableRefsInto(root *sqlast.SelectStmt, counts *coordinatorTableCounter) {
	_ = sqlast.WalkSelectStatements(root, func(s *sqlast.SelectStmt) error {
		for i := range s.From {
			if s.From[i].Kind == sqlast.RelationTable {
				counts.add(s.From[i].Name)
			}
		}
		return nil
	})
}

// coordinatorCountTableRefs counts every physical table reference across
// the entire SelectStmt graph.
func coordinatorCountTableRefs(root *sqlast.SelectStmt) map[string]int {
	var tc coordinatorTableCounter
	coordinatorCountTableRefsInto(root, &tc)
	if tc.overflow.Len() > 0 {
		counts := make(map[string]int, tc.overflow.Len())
		tc.overflow.Iterate(func(k []byte, v uint32) bool {
			counts[string(k)] = int(v)
			return true
		})
		return counts
	}
	counts := make(map[string]int, tc.n)
	for i := range tc.n {
		counts[tc.fast[i].table] = int(tc.fast[i].count)
	}
	return counts
}

// coordinatorLocalSourceFilters extracts provably safe single-table conjunctive
// local predicates (including range, inequality, IN, IS NULL / IS NOT NULL, and
// equivalence-class / directional LEFT JOIN constant equalities) for direct
// shard pushdown. Tables that appear more than once anywhere in the statement
// (including self-joins and nested subqueries), sit on the nullable side of an
// outer join, or participate in CTEs/set ops/correlations are conservatively
// skipped.
func coordinatorLocalSourceFilters(stmt *sqlast.SelectStmt, args []any) []coordinatorTableFilter {
	filters, _ := coordinatorLocalSourceFiltersWithStatus(stmt, args)
	return filters
}

func coordinatorLocalSourceFiltersWithStatus(stmt *sqlast.SelectStmt, args []any) ([]coordinatorTableFilter, bytemap.Set) {
	if stmt == nil || stmt.Set != nil || stmt.With != nil || stmt.Correlation != nil || stmt.Where == nil || len(stmt.From) == 0 {
		return nil, bytemap.Set{}
	}
	// Count occurrences of every physical table across the entire statement
	// (including nested subqueries) and identify outer-nullable sources.
	var tableCount coordinatorTableCounter
	coordinatorCountTableRefsInto(stmt, &tableCount)
	var nullableFast [8]bool
	var nullable []bool
	if len(stmt.From) <= len(nullableFast) {
		nullable = nullableFast[:len(stmt.From)]
	} else {
		nullable = make([]bool, len(stmt.From))
	}
	hasRightOrFull := false
	for i, ref := range stmt.From {
		if ref.Kind != sqlast.RelationTable || ref.Query != nil {
			return nil, bytemap.Set{}
		}
		if i > 0 {
			switch ref.Join {
			case sqlast.JoinLeft:
				nullable[i] = true
			case sqlast.JoinRight:
				hasRightOrFull = true
				for prev := 0; prev < i; prev++ {
					nullable[prev] = true
				}
			case sqlast.JoinFull:
				hasRightOrFull = true
				for prev := 0; prev <= i; prev++ {
					nullable[prev] = true
				}
			}
		}
	}

	type builder struct {
		table   string
		clauses []string
		params  []shardservice.Param
	}
	type constEntry struct {
		src   int
		col   string
		param shardservice.Param
	}
	var bFast [4]builder
	builders := bFast[:0]
	var byTableIdx bytemap.Table[uint32]
	var seenEqBuf [8][64]byte
	var seenEqLens [8]int
	var seenEqN int
	var seenEq bytemap.Set
	var eqKeyBuf [128]byte
	var srcColBuf [128]byte
	var cFast [8]constEntry
	consts := cFast[:0]
	var constIdx bytemap.Table[uint32]
	var pushedFast [8]bool
	var unpushedFast [8]bool
	var hasPushedDirect, unpushedLocal []bool
	if len(stmt.From) <= len(pushedFast) {
		hasPushedDirect = pushedFast[:len(stmt.From)]
		unpushedLocal = unpushedFast[:len(stmt.From)]
	} else {
		hasPushedDirect = make([]bool, len(stmt.From))
		unpushedLocal = make([]bool, len(stmt.From))
	}

	tableIsUnique := func(table string) bool {
		return tableCount.get(table) == 1
	}
	markEqSeen := func(kb []byte) bool {
		if seenEq.Len() > 0 {
			return seenEq.Add(kb)
		}
		for i := range seenEqN {
			if seenEqLens[i] == len(kb) && string(seenEqBuf[i][:seenEqLens[i]]) == string(kb) {
				return false
			}
		}
		if seenEqN < len(seenEqBuf) && len(kb) <= len(seenEqBuf[0]) {
			copy(seenEqBuf[seenEqN][:], kb)
			seenEqLens[seenEqN] = len(kb)
			seenEqN++
			return true
		}
		seenEq.Reserve(seenEqN*2 + 4)
		for i := range seenEqN {
			seenEq.Add(seenEqBuf[i][:seenEqLens[i]])
		}
		return seenEq.Add(kb)
	}
	putConst := func(src int, col string, param shardservice.Param) {
		if constIdx.Len() > 0 {
			kb := binary.LittleEndian.AppendUint32(srcColBuf[:0], uint32(src))
			kb = append(kb, col...)
			if idx, ok := constIdx.Get(kb); ok {
				consts[idx].param = param
				return
			}
			idx := uint32(len(consts))
			consts = append(consts, constEntry{src: src, col: col, param: param})
			constIdx.Put(kb, idx)
			return
		}
		for i := range consts {
			if consts[i].src == src && consts[i].col == col {
				consts[i].param = param
				return
			}
		}
		consts = append(consts, constEntry{src: src, col: col, param: param})
		if len(consts) >= 16 {
			constIdx.Reserve(len(consts) * 2)
			for i := range consts {
				kb := binary.LittleEndian.AppendUint32(srcColBuf[:0], uint32(consts[i].src))
				kb = append(kb, consts[i].col...)
				constIdx.Put(kb, uint32(i))
			}
		}
	}
	getConst := func(src int, col string) (shardservice.Param, bool) {
		if len(consts) == 0 {
			return shardservice.Param{}, false
		}
		if constIdx.Len() > 0 {
			kb := binary.LittleEndian.AppendUint32(srcColBuf[:0], uint32(src))
			kb = append(kb, col...)
			if idx, ok := constIdx.Get(kb); ok {
				return consts[idx].param, true
			}
			return shardservice.Param{}, false
		}
		for i := range consts {
			if consts[i].src == src && consts[i].col == col {
				return consts[i].param, true
			}
		}
		return shardservice.Param{}, false
	}
	addClause := func(table, clause string, params []shardservice.Param) {
		var b *builder
		if byTableIdx.Len() > 0 {
			if idx, ok := byTableIdx.GetString(table); ok {
				b = &builders[idx]
			} else {
				idx = uint32(len(builders))
				builders = append(builders, builder{table: table})
				byTableIdx.PutString(table, idx)
				b = &builders[idx]
			}
		} else {
			for i := range builders {
				if builders[i].table == table {
					b = &builders[i]
					break
				}
			}
			if b == nil {
				builders = append(builders, builder{table: table})
				if len(builders) >= 16 {
					byTableIdx.Reserve(len(builders) * 2)
					for i := range builders {
						byTableIdx.PutString(builders[i].table, uint32(i))
					}
				}
				b = &builders[len(builders)-1]
			}
		}
		b.clauses = append(b.clauses, clause)
		b.params = append(b.params, params...)
	}
	addEqConst := func(src int, colKey string, param shardservice.Param, recordDirect bool) {
		if src < 0 || src >= len(stmt.From) || !isSafeProjectedColumnName(colKey) {
			return
		}
		table := stmt.From[src].Name
		if !tableIsUnique(table) {
			return
		}
		kb := append(eqKeyBuf[:0], table...)
		kb = append(kb, 0)
		kb = append(kb, colKey...)
		kb = append(kb, 0, byte(param.Kind))
		if param.Bool {
			kb = append(kb, 1)
		} else {
			kb = append(kb, 0)
		}
		kb = append(kb, param.Bytes...)
		if !markEqSeen(kb) {
			return
		}
		addClause(table, quoteSQLIdentifier(colKey)+" = ?", []shardservice.Param{param})
		if recordDirect {
			hasPushedDirect[src] = true
		}
	}

	markUnpushed := func(e *sqlast.Expr) {
		if s, ok := coordinatorExprSingleSource(e, len(stmt.From)); ok {
			unpushedLocal[s] = true
		}
	}

	var visit func(*sqlast.Expr)
	visit = func(e *sqlast.Expr) {
		if e == nil {
			return
		}
		if e.Kind == sqlast.ExprAnd {
			for _, kid := range e.Kids {
				visit(kid)
			}
			return
		}
		if e.Path == nil || e.Path.MergedUsing != 0 || len(e.Path.Segments) != 1 || e.Path.Segments[0].IsIndex ||
			e.RightPath != nil || e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil {
			markUnpushed(e)
			return
		}
		src := e.Path.Source
		if src < 0 || src >= len(stmt.From) || nullable[src] {
			markUnpushed(e)
			return
		}
		colKey := e.Path.Segments[0].Key
		if !isSafeProjectedColumnName(colKey) {
			markUnpushed(e)
			return
		}
		table := stmt.From[src].Name
		if !tableIsUnique(table) {
			markUnpushed(e)
			return
		}
		col := quoteSQLIdentifier(colKey)
		var clause string
		var params []shardservice.Param

		switch e.Kind {
		case sqlast.ExprCompare:
			if e.Negated {
				markUnpushed(e)
				return
			}
			opSQL, ok := sqlCmpOpText(e.Op)
			if !ok {
				markUnpushed(e)
				return
			}
			param, ok := operandToShardParam(e.Value, args)
			if !ok {
				markUnpushed(e)
				return
			}
			if e.Op == sqlast.OpEq {
				putConst(src, colKey, param)
				addEqConst(src, colKey, param, true)
				return
			}
			clause = col + " " + opSQL + " ?"
			params = []shardservice.Param{param}
		case sqlast.ExprIsNull:
			if e.Negated {
				clause = col + " IS NOT NULL"
			} else {
				clause = col + " IS NULL"
			}
		case sqlast.ExprIn:
			if e.Negated || len(e.List) == 0 {
				markUnpushed(e)
				return
			}
			var sb strings.Builder
			sb.WriteString(col)
			sb.WriteString(" IN (")
			for i, item := range e.List {
				param, ok := operandToShardParam(item, args)
				if !ok {
					markUnpushed(e)
					return
				}
				if i > 0 {
					sb.WriteByte(',')
				}
				sb.WriteByte('?')
				params = append(params, param)
			}
			sb.WriteByte(')')
			clause = sb.String()
		default:
			markUnpushed(e)
			return
		}
		addClause(table, clause, params)
		hasPushedDirect[src] = true
	}
	visit(stmt.Where)

	// Propagate conjunctive constant equalities across INNER equijoins (via
	// EquivClasses) and directionally across LEFT JOIN ON keys (from preserved
	// non-nullable left inputs to right inputs when no RIGHT/FULL join follows).
	if len(stmt.From) > 1 {
		implied := coordinatorImpliedConstantPredicates(stmt, []coordinatorPredicate{{expr: stmt.Where, base: 0}}, args)
		for _, ic := range implied {
			e := ic.expr
			if e == nil || e.Path == nil || e.Path.MergedUsing != 0 ||
				len(e.Path.Segments) != 1 || e.Path.Segments[0].IsIndex {
				continue
			}
			src := e.Path.Source
			if src < 0 || src >= len(stmt.From) || nullable[src] {
				continue
			}
			param, ok := operandToShardParam(e.Value, args)
			if !ok {
				continue
			}
			colKey := e.Path.Segments[0].Key
			putConst(src, colKey, param)
			addEqConst(src, colKey, param, false)
		}
		if !hasRightOrFull && len(consts) > 0 {
			for i := 1; i < len(stmt.From); i++ {
				ref := stmt.From[i]
				if (ref.Join != sqlast.JoinInner && ref.Join != sqlast.JoinLeft) || ref.On == nil {
					continue
				}
				for _, k := range ref.On.Keys {
					if k.Left == nil || k.Right == nil ||
						k.Left.MergedUsing != 0 || k.Right.MergedUsing != 0 ||
						len(k.Left.Segments) != 1 || len(k.Right.Segments) != 1 ||
						k.Left.Segments[0].IsIndex || k.Right.Segments[0].IsIndex {
						continue
					}
					if param, ok := getConst(k.Left.Source, k.Left.Segments[0].Key); ok {
						rCol := k.Right.Segments[0].Key
						putConst(k.Right.Source, rCol, param)
						addEqConst(k.Right.Source, rCol, param, false)
					}
				}
			}
		}
	}

	if len(builders) == 0 {
		return nil, bytemap.Set{}
	}
	out := make([]coordinatorTableFilter, len(builders))
	for i := range builders {
		b := &builders[i]
		out[i] = coordinatorTableFilter{
			table: b.table,
			filter: coordinatorLocalFilter{
				sql:    strings.Join(b.clauses, " AND "),
				params: b.params,
			},
		}
	}
	var fullyFiltered bytemap.Set
	for i, ref := range stmt.From {
		if !nullable[i] && tableIsUnique(ref.Name) && hasPushedDirect[i] && !unpushedLocal[i] {
			fullyFiltered.AddString(ref.Name)
		}
	}
	return out, fullyFiltered
}

// coordinatorExprSingleSource reports whether e references paths from exactly
// one FROM source (and contains no subqueries).
func coordinatorExprSingleSource(e *sqlast.Expr, numSources int) (int, bool) {
	if e == nil || numSources <= 0 {
		return -1, false
	}
	found := -1
	valid := true
	var walkExpr func(*sqlast.Expr)
	var walkScalar func(*sqlast.ScalarExpr)
	notePath := func(p *sqlast.PathExpr) {
		if p == nil || !valid {
			return
		}
		if p.MergedUsing != 0 || p.Source < 0 || p.Source >= numSources {
			valid = false
			return
		}
		if found == -1 {
			found = p.Source
		} else if found != p.Source {
			valid = false
		}
	}
	walkScalar = func(s *sqlast.ScalarExpr) {
		if s == nil || !valid {
			return
		}
		notePath(s.Path)
		walkScalar(s.Left)
		walkScalar(s.Right)
		walkScalar(s.Else)
		for _, arm := range s.Whens {
			walkExpr(arm.Predicate)
			walkScalar(arm.Match)
			walkScalar(arm.Result)
		}
	}
	walkExpr = func(x *sqlast.Expr) {
		if x == nil || !valid {
			return
		}
		if x.Subquery != nil {
			valid = false
			return
		}
		notePath(x.Path)
		notePath(x.RightPath)
		walkScalar(x.ScalarLeft)
		walkScalar(x.ScalarRight)
		for _, kid := range x.Kids {
			walkExpr(kid)
		}
	}
	walkExpr(e)
	if !valid || found < 0 {
		return -1, false
	}
	return found, true
}

func sqlCmpOpText(op sqlast.CmpOp) (string, bool) {
	switch op {
	case sqlast.OpEq:
		return "=", true
	case sqlast.OpNe:
		return "!=", true
	case sqlast.OpLt:
		return "<", true
	case sqlast.OpLe:
		return "<=", true
	case sqlast.OpGt:
		return ">", true
	case sqlast.OpGe:
		return ">=", true
	default:
		return "", false
	}
}

func operandToShardParam(op sqlast.Operand, args []any) (shardservice.Param, bool) {
	switch op.Kind {
	case sqlast.OperandString:
		return shardservice.StringParam(op.Text), true
	case sqlast.OperandNumber:
		return shardservice.NumberParam(op.Text), true
	case sqlast.OperandBool:
		return shardservice.BoolParam(op.Bool), true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return shardservice.Param{}, false
		}
		switch v := args[op.Ordinal].(type) {
		case string:
			return shardservice.StringParam(v), true
		case *string:
			if v == nil {
				return shardservice.Param{}, false
			}
			return shardservice.StringParam(*v), true
		case []byte:
			return shardservice.StringParam(string(v)), true
		case bool:
			return shardservice.BoolParam(v), true
		case *bool:
			if v == nil {
				return shardservice.Param{}, false
			}
			return shardservice.BoolParam(*v), true
		case query.Number:
			raw := vibejson.RawValue{Src: byteview.Bytes(string(v))}
			spelling, ok := raw.NumberBytes()
			if !ok {
				return shardservice.Param{}, false
			}
			return shardservice.NumberParam(string(spelling)), true
		case *query.Number:
			if v == nil {
				return shardservice.Param{}, false
			}
			raw := vibejson.RawValue{Src: byteview.Bytes(string(*v))}
			spelling, ok := raw.NumberBytes()
			if !ok {
				return shardservice.Param{}, false
			}
			return shardservice.NumberParam(string(spelling)), true
		case vibejson.RawValue:
			if spelling, ok := v.NumberBytes(); ok {
				return shardservice.NumberParam(string(spelling)), true
			}
			canonical, err := queryplanner.AppendCanonicalScalarJSON(nil, v.Src)
			if err != nil {
				return shardservice.Param{}, false
			}
			switch {
			case bytes.Equal(canonical, []byte("true")):
				return shardservice.BoolParam(true), true
			case bytes.Equal(canonical, []byte("false")):
				return shardservice.BoolParam(false), true
			case len(canonical) >= 2 && canonical[0] == '"':
				var text string
				if err := vibejson.Unmarshal(canonical, &text); err == nil {
					return shardservice.StringParam(text), true
				}
			}
		case int:
			return shardservice.NumberParam(strconv.Itoa(v)), true
		case int8:
			return shardservice.NumberParam(strconv.FormatInt(int64(v), 10)), true
		case int16:
			return shardservice.NumberParam(strconv.FormatInt(int64(v), 10)), true
		case int32:
			return shardservice.NumberParam(strconv.FormatInt(int64(v), 10)), true
		case int64:
			return shardservice.NumberParam(strconv.FormatInt(v, 10)), true
		case *int64:
			if v == nil {
				return shardservice.Param{}, false
			}
			return shardservice.NumberParam(strconv.FormatInt(*v, 10)), true
		case uint:
			return shardservice.NumberParam(strconv.FormatUint(uint64(v), 10)), true
		case uint8:
			return shardservice.NumberParam(strconv.FormatUint(uint64(v), 10)), true
		case uint16:
			return shardservice.NumberParam(strconv.FormatUint(uint64(v), 10)), true
		case uint32:
			return shardservice.NumberParam(strconv.FormatUint(uint64(v), 10)), true
		case uint64:
			return shardservice.NumberParam(strconv.FormatUint(v, 10)), true
		case float32:
			f := float64(v)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return shardservice.Param{}, false
			}
			return shardservice.NumberParam(strconv.FormatFloat(f, 'g', -1, 32)), true
		case float64:
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return shardservice.Param{}, false
			}
			return shardservice.NumberParam(strconv.FormatFloat(v, 'g', -1, 64)), true
		case *float64:
			if v == nil || math.IsNaN(*v) || math.IsInf(*v, 0) {
				return shardservice.Param{}, false
			}
			return shardservice.NumberParam(strconv.FormatFloat(*v, 'g', -1, 64)), true
		}
	}
	return shardservice.Param{}, false
}

// coordinatorMaxProjectedColumns is how many top-level columns of one table a
// shard sends as columns. A statement that names more reads whole documents.
const coordinatorMaxProjectedColumns = 256

func isSafeProjectedColumnName(col string) bool {
	if col == "" || col == "$doc" || col == "$key" {
		return false
	}
	return !strings.ContainsRune(col, 0) && utf8.ValidString(col)
}

// coordinatorSources is how a coordinator statement's shards send its tables:
// each table's live columns side by side, or its whole document in the first
// column where the live columns are not known. The rows of all tables share one
// result, as wide as the widest of them, so that a shard reads its tables at
// one snapshot.
type coordinatorSources struct {
	tables   []string
	columns  [][]string // by table; nil sends the document
	width    int
	ordinals bool // the last column holds the table's ordinal
}

type coordinatorLiveTable struct {
	table string
	cols  []string
}

func lookupCoordinatorLiveTable(live []coordinatorLiveTable, table string) ([]string, bool) {
	for i := range live {
		if live[i].table == table {
			return live[i].cols, true
		}
	}
	return nil, false
}

func newCoordinatorSources(tables []string, live []coordinatorLiveTable) coordinatorSources {
	s := coordinatorSources{tables: tables, columns: make([][]string, len(tables))}
	for i, table := range tables {
		width := 1
		if columns, ok := lookupCoordinatorLiveTable(live, table); ok && len(columns) <= coordinatorMaxProjectedColumns {
			s.columns[i] = append([]string{}, columns...)
			width = len(columns)
		}
		s.width = max(s.width, width)
	}
	// Without an ordinal, a shard answers from its stored columns.
	s.ordinals = len(tables) > 1 || s.width == 0
	return s
}

// joinColumns returns every table's live columns, or nil where the shards send
// whole documents of a table. The map is built solely at the query package
// call boundary (query.PrepareTableBatchJoin).
func (s *coordinatorSources) joinColumns() map[string][]string {
	for i := range s.tables {
		if s.columns[i] == nil {
			return nil
		}
	}
	columns := make(map[string][]string, len(s.tables))
	for i, table := range s.tables {
		columns[table] = s.columns[i]
	}
	return columns
}

// resultColumns is the number of columns a shard returns.
func (s *coordinatorSources) resultColumns() int {
	if s.ordinals {
		return s.width + 1
	}
	return s.width
}

// fragment is the SQL a shard reads table, whose ordinal is index, with. The
// columns of several tables are named by position: shards that hold different
// tables must still answer with one result schema.
func (s *coordinatorSources) fragment(table string, index int) string {
	var stack [256]byte
	buf := append(stack[:0], "SELECT "...)
	cols := s.columns[index]
	multi := len(s.tables) > 1
	written := 0
	writeCol := func(expr string) {
		if written > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, expr...)
		if multi {
			buf = append(buf, " AS c"...)
			buf = strconv.AppendInt(buf, int64(written), 10)
		}
		written++
	}
	if cols == nil {
		writeCol(`"$doc"`)
	} else {
		for _, column := range cols {
			if written > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, '"')
			if strings.IndexByte(column, '"') < 0 {
				buf = append(buf, column...)
			} else {
				for i := 0; i < len(column); i++ {
					ch := column[i]
					buf = append(buf, ch)
					if ch == '"' {
						buf = append(buf, '"')
					}
				}
			}
			buf = append(buf, '"')
			if multi {
				buf = append(buf, " AS c"...)
				buf = strconv.AppendInt(buf, int64(written), 10)
			}
			written++
		}
	}
	for written < s.width {
		writeCol("NULL")
	}
	if s.ordinals {
		if written > 0 {
			buf = append(buf, ',')
		}
		buf = strconv.AppendInt(buf, int64(index), 10)
		buf = append(buf, " AS __source"...)
	}
	buf = append(buf, " FROM \""...)
	if strings.IndexByte(table, '"') < 0 {
		buf = append(buf, table...)
	} else {
		for i := 0; i < len(table); i++ {
			ch := table[i]
			buf = append(buf, ch)
			if ch == '"' {
				buf = append(buf, '"')
			}
		}
	}
	buf = append(buf, '"')
	return string(buf)
}

// coordinatorLiveColumns computes the sorted list of top-level column names
// actually referenced per physical source table across the entire statement
// graph (SELECT, scalar/func/CASE/aggregate FILTER/window expressions, WHERE,
// JOIN ON/USING, GROUP BY paths & scalars, HAVING, ORDER BY, DISTINCT ON,
// CTEs, derived tables, LATERAL, correlated/uncorrelated subqueries, and set
// operations).
//
// A table present in the returned map is strictly proven safe to project to
// exactly those top-level columns (including []string{} when zero columns are
// needed, e.g. SELECT COUNT(*)). Any table omitted from the map (or nil return)
// must fall back to the full document.
func coordinatorLiveColumns(root *sqlast.SelectStmt) []coordinatorLiveTable {
	if root == nil {
		return nil
	}

	type liveTableEntry struct {
		table    string
		wildcard bool
		cols     []string
		colSet   bytemap.Set
	}
	var (
		tableIdx       bytemap.Table[uint32]
		entries        []liveTableEntry
		visitedCTEFast [8]*sqlast.SelectStmt
		visitedCTEN    int
		visitedCTEMap  map[*sqlast.SelectStmt]bool
		visitedFast    [8]*sqlast.SelectStmt
		visitedN       int
		visitedMap     map[*sqlast.SelectStmt]bool
		failClosed     bool
	)

	markVisited := func(s *sqlast.SelectStmt, fast *[8]*sqlast.SelectStmt, n *int, overflow *map[*sqlast.SelectStmt]bool) bool {
		if *overflow != nil {
			if (*overflow)[s] {
				return false
			}
			(*overflow)[s] = true
			return true
		}
		for i := range *n {
			if fast[i] == s {
				return false
			}
		}
		if *n < len(fast) {
			fast[*n] = s
			*n++
			return true
		}
		m := make(map[*sqlast.SelectStmt]bool, len(fast)+4)
		for i := range len(fast) {
			m[fast[i]] = true
		}
		m[s] = true
		*overflow = m
		return true
	}

	ensureTable := func(name string) *liveTableEntry {
		if idx, ok := tableIdx.GetString(name); ok {
			return &entries[idx]
		}
		idx := uint32(len(entries))
		entries = append(entries, liveTableEntry{table: name})
		tableIdx.PutString(name, idx)
		return &entries[idx]
	}

	addEntryCol := func(e *liveTableEntry, key string) {
		if e.colSet.Len() > 0 {
			if e.colSet.AddString(key) {
				e.cols = append(e.cols, key)
			}
			return
		}
		if slices.Contains(e.cols, key) {
			return
		}
		e.cols = append(e.cols, key)
		if len(e.cols) >= 16 {
			e.colSet.Reserve(len(e.cols) * 2)
			for _, c := range e.cols {
				e.colSet.AddString(c)
			}
		}
	}

	markSourceTargetWildcard := func(stmt *sqlast.SelectStmt, source int) {
		if stmt == nil || source < 0 || source >= len(stmt.From) {
			failClosed = true
			return
		}
		ref := stmt.From[source]
		if ref.Kind == sqlast.RelationTable {
			ensureTable(ref.Name).wildcard = true
			return
		}
		// Missingness / containment semantics on a derived/CTE column can
		// depend on underlying missing keys; conservatively keep all rows full.
		failClosed = true
	}

	recordColumn := func(stmt *sqlast.SelectStmt, source int, segments []sqlast.Segment) {
		if stmt == nil || source < 0 || source >= len(stmt.From) {
			failClosed = true
			return
		}
		ref := stmt.From[source]
		if ref.Kind != sqlast.RelationTable {
			// Derived tables and CTEs are walked independently; any column they
			// expose is already recorded against the base tables they read.
			return
		}
		e := ensureTable(ref.Name)
		if len(segments) == 0 || segments[0].IsIndex {
			e.wildcard = true
			return
		}
		key := segments[0].Key
		if !isSafeProjectedColumnName(key) {
			e.wildcard = true
			return
		}
		addEntryCol(e, key)
	}

	var walkSelect func(s *sqlast.SelectStmt, ancestors []*sqlast.SelectStmt, extraCorr *sqlast.CorrelationSpec, inExists bool)
	var walkCTE func(cteQuery *sqlast.SelectStmt)
	var walkSet func(e *sqlast.SetExpr, ancestors []*sqlast.SelectStmt, extraCorr *sqlast.CorrelationSpec)

	walkCTE = func(cteQuery *sqlast.SelectStmt) {
		if cteQuery == nil || failClosed || !markVisited(cteQuery, &visitedCTEFast, &visitedCTEN, &visitedCTEMap) {
			return
		}
		walkSelect(cteQuery, nil, nil, false)
	}

	walkSet = func(e *sqlast.SetExpr, ancestors []*sqlast.SelectStmt, extraCorr *sqlast.CorrelationSpec) {
		if e == nil || failClosed {
			return
		}
		switch e.Kind {
		case sqlast.SetSelectExpr:
			walkSelect(e.Select, ancestors, extraCorr, false)
		case sqlast.SetValuesExpr:
			// Literal VALUES rows read no base tables.
		case sqlast.SetTableExpr:
			if e.Table == nil {
				failClosed = true
				return
			}
			ref := e.Table.Ref
			switch ref.Kind {
			case sqlast.RelationTable:
				ensureTable(ref.Name).wildcard = true
			case sqlast.RelationCTE:
				walkCTE(ref.Query)
			case sqlast.RelationDerived:
				walkSelect(ref.Query, ancestors, ref.Lateral, false)
			default:
				failClosed = true
			}
		case sqlast.SetBinaryExpr:
			walkSet(e.Left, ancestors, extraCorr)
			walkSet(e.Right, ancestors, extraCorr)
		case sqlast.SetGroupExpr:
			walkSet(e.Child, ancestors, extraCorr)
		default:
			failClosed = true
		}
	}

	walkSelect = func(s *sqlast.SelectStmt, ancestors []*sqlast.SelectStmt, extraCorr *sqlast.CorrelationSpec, inExists bool) {
		if s == nil || failClosed {
			return
		}
		if !markVisited(s, &visitedFast, &visitedN, &visitedMap) {
			return
		}

		if s.With != nil {
			for _, cte := range s.With.CTEs {
				if cte.MutationSQL != "" {
					failClosed = true
					return
				}
			}
		}

		// Record all correlated ancestor bindings and index correlated PathExpr
		// pointers so local scope walking does not misinterpret outer Source indices.
		var corrMap map[*sqlast.PathExpr]sqlast.CorrelationBinding
		registerCorr := func(spec *sqlast.CorrelationSpec) {
			if spec == nil || failClosed {
				return
			}
			for _, b := range spec.Bindings {
				if b.Depth <= 0 || b.Depth > len(ancestors) {
					failClosed = true
					return
				}
				anc := ancestors[len(ancestors)-b.Depth]
				recordColumn(anc, b.Source, b.Segments)
			}
			if len(spec.References) > 0 && corrMap == nil {
				corrMap = make(map[*sqlast.PathExpr]sqlast.CorrelationBinding, len(spec.References))
			}
			for _, r := range spec.References {
				if r.Binding < 0 || r.Binding >= len(spec.Bindings) {
					failClosed = true
					return
				}
				corrMap[r.Path] = spec.Bindings[r.Binding]
			}
		}
		registerCorr(s.Correlation)
		registerCorr(extraCorr)
		if failClosed {
			return
		}

		if s.Set != nil {
			walkSet(s.Set.Root, ancestors, extraCorr)
			return
		}

		addPath := func(p *sqlast.PathExpr) {
			if p == nil || failClosed {
				return
			}
			if corrMap != nil {
				if _, ok := corrMap[p]; ok {
					// Already recorded against its ancestor scope via registerCorr.
					return
				}
			}
			if p.MergedUsing != 0 {
				if len(p.Segments) == 0 {
					limit := min(int(p.MergedUsing), len(s.From))
					for prev := 0; prev < limit; prev++ {
						markSourceTargetWildcard(s, prev)
					}
					return
				}
				// Merged USING columns are also recorded for both join sides via
				// From[i].On.Keys; record p.Source defensively as well.
				recordColumn(s, p.Source, p.Segments)
				return
			}
			recordColumn(s, p.Source, p.Segments)
		}

		markPathWildcard := func(p *sqlast.PathExpr) {
			if p == nil || failClosed {
				failClosed = true
				return
			}
			if corrMap != nil {
				if b, ok := corrMap[p]; ok {
					if b.Depth <= 0 || b.Depth > len(ancestors) {
						failClosed = true
						return
					}
					markSourceTargetWildcard(ancestors[len(ancestors)-b.Depth], b.Source)
					return
				}
			}
			if p.MergedUsing != 0 {
				failClosed = true
				return
			}
			markSourceTargetWildcard(s, p.Source)
		}

		childAncestors := append(ancestors, s)
		var walkExpr func(*sqlast.Expr)
		var walkScalar func(*sqlast.ScalarExpr)
		var walkWindowSpec func(sqlast.WindowSpec)

		walkScalar = func(sc *sqlast.ScalarExpr) {
			if sc == nil || failClosed {
				return
			}
			switch sc.Kind {
			case sqlast.ScalarPath:
				addPath(sc.Path)
			case sqlast.ScalarLiteral, sqlast.ScalarNull:
				// Source-independent constant.
			case sqlast.ScalarUnary, sqlast.ScalarBinary, sqlast.ScalarCast:
				addPath(sc.Path)
				walkScalar(sc.Left)
				walkScalar(sc.Right)
			case sqlast.ScalarAggregate:
				// Argument (Path or Left), FILTER (Right) and ordered
				// input (Whens) all read input rows.
				addPath(sc.Path)
				walkScalar(sc.Left)
				walkScalar(sc.Right)
				for _, arm := range sc.Whens {
					walkScalar(arm.Match)
				}
			case sqlast.ScalarCase:
				walkScalar(sc.Left)
				walkScalar(sc.Else)
				for _, arm := range sc.Whens {
					walkExpr(arm.Predicate)
					walkScalar(arm.Match)
					walkScalar(arm.Result)
				}
			case sqlast.ScalarPredicate:
				for _, arm := range sc.Whens {
					walkExpr(arm.Predicate)
				}
			case sqlast.ScalarFunc:
				for _, arm := range sc.Whens {
					walkExpr(arm.Predicate)
					walkScalar(arm.Match)
					walkScalar(arm.Result)
				}
			case sqlast.ScalarScore:
				failClosed = true
			default:
				failClosed = true
			}
		}

		walkWindowSpec = func(spec sqlast.WindowSpec) {
			for _, p := range spec.PartitionBy {
				addPath(p)
			}
			for _, sc := range spec.PartitionScalars {
				walkScalar(sc)
			}
			for _, o := range spec.OrderBy {
				addPath(o.Path)
				walkScalar(o.Scalar)
			}
		}

		walkExpr = func(e *sqlast.Expr) {
			if e == nil || failClosed {
				return
			}
			switch e.Kind {
			case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
				for _, kid := range e.Kids {
					walkExpr(kid)
				}
			case sqlast.ExprConstant:
				// Source-independent boolean literal.
			case sqlast.ExprExists:
				walkSelect(e.Subquery, childAncestors, nil, true)
			case sqlast.ExprCompare, sqlast.ExprIn, sqlast.ExprBetween, sqlast.ExprIsNull,
				sqlast.ExprLike, sqlast.ExprRegex, sqlast.ExprJSONExists, sqlast.ExprArrayQuant,
				sqlast.ExprScalarCompare, sqlast.ExprScalarIsNull, sqlast.ExprScalarTruth:
				addPath(e.Path)
				addPath(e.RightPath)
				walkScalar(e.ScalarLeft)
				walkScalar(e.ScalarRight)
				if e.Subquery != nil {
					walkSelect(e.Subquery, childAncestors, nil, false)
				}
			case sqlast.ExprIsMissing:
				// An absent field and a JSON null are both NULL in a column,
				// which alters IS [NOT] MISSING semantics.
				markPathWildcard(e.Path)
			case sqlast.ExprContains:
				addPath(e.Path)
				// Top-level containment against JSON null (or an opaque bound
				// parameter that may be JSON null) distinguishes absent vs null.
				if e.Path == nil || len(e.Path.Segments) <= 1 {
					if e.Value.Kind != sqlast.OperandJSON || strings.TrimSpace(e.Value.Text) == "null" {
						markPathWildcard(e.Path)
					}
				}
			case sqlast.ExprMatch:
				markPathWildcard(e.Path)
			default:
				failClosed = true
			}
		}

		for i, ref := range s.From {
			switch ref.Kind {
			case sqlast.RelationTable:
				ensureTable(ref.Name)
			case sqlast.RelationCTE:
				walkCTE(ref.Query)
			case sqlast.RelationDerived:
				walkSelect(ref.Query, childAncestors, ref.Lateral, false)
			default:
				failClosed = true
			}
			if ref.On != nil {
				walkExpr(ref.On.Expr)
				for _, k := range ref.On.Keys {
					addPath(k.Left)
					addPath(k.Right)
				}
				if ref.On.Using && len(ref.On.Keys) < len(ref.On.UsingColumns) {
					for prev := 0; prev <= i; prev++ {
						markSourceTargetWildcard(s, prev)
					}
				}
			}
		}

		// EXISTS never observes its SELECT-list values when there is no
		// DISTINCT/OFFSET deduplication; the SQL parser even lowers EXISTS
		// (SELECT 1 FROM ...) to a dummy empty-segment path. Skipping bare
		// whole-doc projections here keeps EXISTS subqueries prunable while
		// still walking any expressions/aggregates/filters that can affect rows.
		discardExistsWholeDoc := inExists && !s.Distinct && len(s.DistinctOnExprs()) == 0 && s.Offset == nil
		for _, c := range s.Columns {
			if !(discardExistsWholeDoc && c.Agg == sqlast.AggNone && c.Path != nil && len(c.Path.Segments) == 0 && c.Scalar == nil && c.Window == nil) {
				addPath(c.Path)
			}
			walkScalar(c.Scalar)
			walkExpr(c.AggFilter)
			for _, o := range c.AggOrder {
				addPath(o.Path)
				walkScalar(o.Scalar)
			}
			if c.Window != nil {
				addPath(c.Window.Argument)
				walkScalar(c.Window.ArgumentScalar)
				walkWindowSpec(c.Window.Spec)
			}
		}
		for _, w := range s.Windows {
			walkWindowSpec(w.Spec)
		}
		walkExpr(s.Where)
		walkExpr(s.Having)
		for _, d := range s.DistinctOnExprs() {
			walkScalar(d)
		}
		for _, g := range s.GroupBy {
			addPath(g)
		}
		for _, gs := range s.GroupByScalarExprs() {
			walkScalar(gs)
		}
		for _, o := range s.OrderBy {
			addPath(o.Path)
			walkScalar(o.Scalar)
		}
	}

	walkSelect(root, nil, nil, false)
	if failClosed || len(entries) == 0 {
		return nil
	}
	out := make([]coordinatorLiveTable, 0, len(entries))
	for i := range entries {
		e := &entries[i]
		if e.wildcard || len(e.cols) > coordinatorMaxProjectedColumns {
			continue
		}
		slices.Sort(e.cols)
		if e.cols == nil {
			e.cols = []string{}
		}
		out = append(out, coordinatorLiveTable{table: e.table, cols: e.cols})
	}
	return out
}
