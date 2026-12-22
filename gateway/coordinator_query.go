package gateway

import (
	"context"
	"errors"
	"math"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/nodemem"
	queryplanner "github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	// coordinatorSegmentRowOverhead accounts for per-document Index header and
	// arena bookkeeping in a direct store.Segment source.
	coordinatorSegmentRowOverhead uint64 = 64

	// coordinatorCatalogRowOverhead accounts for per-document key, slot, and
	// structural metadata in a multi-relation heap catalog source.
	coordinatorCatalogRowOverhead uint64 = 192

	// coordinatorBuilderThreshold switches catalog-table ingestion from online
	// Table.Put (which rebuilds its chunk on every insert) to bulk
	// store.Builder once a table has enough rows to amortize compaction.
	coordinatorBuilderThreshold = 32

	// coordinatorMaxArenaPrealloc caps the initial output JSON arena pre-sizing
	// when a large Result has row-size skew or cursor-level HAVING/LIMIT pruning.
	coordinatorMaxArenaPrealloc = 4 << 20
)

var coordinatorIndexEntryBytes = uint64(reflect.TypeFor[vibejson.IndexEntry]().Size())

var coordinatorCellEndPool = sync.Pool{
	New: func() any {
		s := make([]int, 0, 256)
		return &s
	},
}

// coordinatorPhysicalTables follows resolved relation kinds, including nested
// predicates and set TABLE leaves. CTE names are never mistaken for base tables.
func coordinatorPhysicalTables(root *sqlast.SelectStmt) []string {
	var tables []string
	seen := make(map[*sqlast.SelectStmt]bool)
	var selectNode func(*sqlast.SelectStmt)
	var setNode func(*sqlast.SetExpr)
	var predicate func(*sqlast.Expr)
	var scalar func(*sqlast.ScalarExpr)
	add := func(name string) {
		if !slices.Contains(tables, name) {
			tables = append(tables, name)
		}
	}
	scalar = func(e *sqlast.ScalarExpr) {
		if e == nil {
			return
		}
		scalar(e.Left)
		scalar(e.Right)
		scalar(e.Else)
		for _, arm := range e.Whens {
			predicate(arm.Predicate)
			scalar(arm.Match)
			scalar(arm.Result)
		}
	}
	predicate = func(e *sqlast.Expr) {
		if e == nil {
			return
		}
		selectNode(e.Subquery)
		scalar(e.ScalarLeft)
		scalar(e.ScalarRight)
		for _, child := range e.Kids {
			predicate(child)
		}
	}
	setNode = func(e *sqlast.SetExpr) {
		if e == nil {
			return
		}
		selectNode(e.Select)
		selectNode(e.First)
		if e.Table != nil {
			ref := e.Table.Ref
			if ref.Kind == sqlast.RelationTable {
				add(ref.Name)
			} else {
				selectNode(ref.Query)
			}
		}
		setNode(e.Left)
		setNode(e.Right)
		setNode(e.Child)
	}
	var windowSpec func(sqlast.WindowSpec)
	windowSpec = func(spec sqlast.WindowSpec) {
		for _, p := range spec.PartitionScalars {
			scalar(p)
		}
		for _, o := range spec.OrderBy {
			scalar(o.Scalar)
		}
	}
	selectNode = func(s *sqlast.SelectStmt) {
		if s == nil || seen[s] {
			return
		}
		seen[s] = true
		for _, ref := range s.From {
			if ref.Kind == sqlast.RelationTable {
				add(ref.Name)
			} else {
				selectNode(ref.Query)
			}
			if ref.On != nil {
				predicate(ref.On.Expr)
			}
		}
		if s.Set != nil {
			setNode(s.Set.Root)
		}
		predicate(s.Where)
		predicate(s.Having)
		for _, column := range s.Columns {
			scalar(column.Scalar)
			predicate(column.AggFilter)
			if column.Window != nil {
				scalar(column.Window.ArgumentScalar)
				windowSpec(column.Window.Spec)
			}
		}
		for _, w := range s.Windows {
			windowSpec(w.Spec)
		}
		for _, order := range s.OrderBy {
			scalar(order.Scalar)
		}
		for _, gs := range s.GroupByScalarExprs() {
			scalar(gs)
		}
	}
	selectNode(root)
	slices.Sort(tables)
	return tables
}

func quoteSQLIdentifier(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// queryCoordinator evaluates the original statement using the shared SQL engine
// over bounded source relations. Each shard reads all participating relations
// in its distribution in one SQL statement, preserving its coherent catalog
// snapshot. RF3 retains the ordinary independent group observation vector.
// Nothing from these transient relations is published back to a shard.
//
// The retained sources and the statement's workspaces are charged to the node
// query share when the process installed a memory plan; a shed statement
// fails with nodemem.ErrQueryShed.
func (e *Executor) queryCoordinator(ctx context.Context, snap *Snapshot, q Query, prepared *PreparedPlan, profile Profile, args []any) (result *Result, err error) {
	types, err := postgresQueryParameterTypes(q.ParamTypes, prepared.params)
	if err != nil {
		return nil, err
	}
	compiled, err := query.PrepareParsedStatementWithParameterTypes(q.SQL, prepared.statement.Select, types)
	if err != nil {
		return nil, err
	}
	defer compiled.Release()
	sourcePlan, err := e.planCoordinator(ctx, snap, q, prepared, profile, args)
	if err != nil {
		return nil, err
	}
	resolve := snap.declaredSQLPathDomain
	compiled.ProveSQLPathComparisonDomains(resolve)
	tables := sourcePlan.tables
	all := sourcePlan.dispatch
	e.observePressureCalls(all.calls)
	e.metrics.observeRoute(all.kind, len(all.calls), all.scatter)
	// dispatch bounds the sum across every distribution, including all shard
	// response headers and source cells, before any source is retained.
	var cancel query.CancelFlag
	var memory nodemem.Reservation
	memory.Begin(nodemem.Installed())
	if memory.Active() {
		cancel.BindShed(memory.ShedSignal())
		defer func() {
			if err != nil && memory.Shed() && (errors.Is(err, query.ErrCanceled) || errors.Is(err, context.Canceled)) {
				result, err = nil, nodemem.ErrQueryShed
			}
			memory.Release()
		}()
	}
	input, err := e.dispatch(ctx, all, profile)
	if err != nil {
		return nil, err
	}
	inputRows := input.Rows
	input = nil
	// An uncancellable context can never arm the cooperative flag.
	if ctx.Done() != nil {
		stop := context.AfterFunc(ctx, cancel.Cancel)
		defer stop()
	}
	var memPtr *nodemem.Reservation
	if memory.Active() {
		memPtr = &memory
	}
	rows, err := evalCoordinatorRowsWithStats(ctx, compiled, prepared.statement.Select, snap, tables, sourcePlan.fullyFiltered, inputRows, profile, memPtr, &cancel, args)
	if err != nil {
		return nil, err
	}
	result = &Result{Kind: shardservice.ResponseRows, Generation: snap.Generation(), RouteKind: all.kind, ShardsFanned: len(all.calls), ScatterReason: all.scatter, PlanFingerprint: sourcePlan.explanation.PlanFingerprint, Planning: sourcePlan.explanation.Planning}
	columns := compiled.Columns()
	result.Columns = make([]shardservice.Column, len(columns))
	for i, column := range columns {
		result.Columns[i] = shardservice.Column{Name: column, TypeOID: 114}
	}
	result.Rows = rows
	return result, nil
}

// coordinatorSource is the input of a coordinator query: a document and the
// ordinal of its table for each row.
type coordinatorSource struct {
	docs, tables []query.Cell
}

func newCoordinatorSource(rows *colwire.Rows) (coordinatorSource, error) {
	if rows.Len() != 0 && rows.Columns() != 2 {
		return coordinatorSource{}, ErrMalformedRequest
	}
	return coordinatorSource{docs: rows.Column(0), tables: rows.Column(1)}, nil
}

// row returns row i's document and its table's ordinal below tables.
func (s *coordinatorSource) row(i, tables int) (doc []byte, table int, ok bool) {
	ordinal, ok := s.tables[i].Int64()
	if !ok || ordinal < 0 || ordinal >= int64(tables) || s.docs[i].IsNull() {
		return nil, 0, false
	}
	return s.docs[i].JSON(), int(ordinal), true
}

// coordinatorCanUseDirectSegment reports whether the statement reads exactly one
// physical base relation with no JOINs, CTEs, set operations, or nested
// subqueries, so it can execute directly over a contiguous store.Segment without
// building keyed tables or HAMT directories.
func coordinatorCanUseDirectSegment(root *sqlast.SelectStmt, compiled *query.Statement, tables []string) bool {
	if root == nil || compiled == nil || len(tables) != 1 {
		return false
	}
	if compiled.RequiresCatalog() || compiled.NumJoins() != 0 || compiled.Table() != tables[0] {
		return false
	}
	if root.With != nil || root.Set != nil || len(root.From) != 1 {
		return false
	}
	ref := root.From[0]
	if ref.Kind != sqlast.RelationTable || ref.Name != tables[0] || ref.On != nil {
		return false
	}
	nested := false
	_ = sqlast.WalkSelectStatements(root, func(s *sqlast.SelectStmt) error {
		if s != root {
			nested = true
		}
		return nil
	})
	return !nested
}

func evalCoordinatorRows(
	ctx context.Context,
	compiled *query.Statement,
	root *sqlast.SelectStmt,
	tables []string,
	inputRows colwire.Rows,
	profile Profile,
	memory *nodemem.Reservation,
	cancel *query.CancelFlag,
	args []any,
) (colwire.Rows, error) {
	return evalCoordinatorRowsWithStats(ctx, compiled, root, nil, tables, nil, inputRows, profile, memory, cancel, args)
}

func evalCoordinatorRowsWithStats(
	ctx context.Context,
	compiled *query.Statement,
	root *sqlast.SelectStmt,
	snap *Snapshot,
	tables []string,
	fullyFiltered map[string]bool,
	inputRows colwire.Rows,
	profile Profile,
	memory *nodemem.Reservation,
	cancel *query.CancelFlag,
	args []any,
) (colwire.Rows, error) {
	if err := ctx.Err(); err != nil {
		return colwire.Rows{}, err
	}
	input, err := newCoordinatorSource(&inputRows)
	if err != nil {
		return colwire.Rows{}, err
	}

	var (
		src         query.Source
		seg         store.Segment
		sourceMark  int64
		sourceBytes uint64
	)

	if coordinatorCanUseDirectSegment(root, compiled, tables) {
		if inputRows.Len() > 0 {
			var totalPayload int
			for i := range input.docs {
				doc, _, ok := input.row(i, 1)
				if !ok {
					return colwire.Rows{}, ErrMalformedRequest
				}
				totalPayload += len(doc)
			}
			minFloor := uint64(totalPayload) + uint64(inputRows.Len())*coordinatorSegmentRowOverhead
			if minFloor > profile.MaxAggregateBytes {
				return colwire.Rows{}, ErrResultLimit
			}
			estEntries := min(totalPayload/3+inputRows.Len()*2, 64<<10)
			seg.Reserve(inputRows.Len(), totalPayload, estEntries)

			for i := range input.docs {
				doc := input.docs[i].JSON()
				if i&63 == 0 {
					if err := ctx.Err(); err != nil {
						return colwire.Rows{}, err
					}
				}
				preCost := uint64(len(doc)) + coordinatorSegmentRowOverhead
				if preCost > profile.MaxAggregateBytes-sourceBytes {
					return colwire.Rows{}, ErrResultLimit
				}
				ord, appendErr := seg.Append(doc)
				if appendErr != nil {
					return colwire.Rows{}, appendErr
				}
				// Charge exact document payload + structural tape bytes + header overhead.
				actualCost := uint64(len(doc)) +
					uint64(len(seg.Doc(ord).Entries))*coordinatorIndexEntryBytes +
					coordinatorSegmentRowOverhead
				if actualCost > profile.MaxAggregateBytes-sourceBytes {
					return colwire.Rows{}, ErrResultLimit
				}
				sourceBytes += actualCost
				if memory != nil {
					if err := memory.RaiseOwned(&sourceMark, int64(sourceBytes)); err != nil {
						return colwire.Rows{}, err
					}
				}
			}
		}
		src = query.FromSegment(&seg)
	} else {
		var countsBuf [8]int
		var tableCounts []int
		if len(tables) <= len(countsBuf) {
			tableCounts = countsBuf[:len(tables)]
		} else {
			tableCounts = make([]int, len(tables))
		}
		for i := range input.docs {
			_, idx, ok := input.row(i, len(tables))
			if !ok {
				return colwire.Rows{}, ErrMalformedRequest
			}
			tableCounts[idx]++
		}

		// Apply cost-based join ordering and build-side selection using catalog
		// column statistics refined with exact materialized shard row counts
		// before selecting compiled.Table() as the driving relation.
		if compiled.RequiresCatalog() {
			if err := optimizeCoordinatorStatementJoins(compiled, snap, tables, tableCounts, fullyFiltered); err != nil {
				return colwire.Rows{}, err
			}
		}

		builders := make([]*store.Builder, len(tables))
		collections := make([]*store.Table, len(tables))
		for i := range tables {
			if tableCounts[i] > coordinatorBuilderThreshold {
				var err error
				builders[i], err = store.NewBuilder(store.Options{})
				if err != nil {
					return colwire.Rows{}, err
				}
			} else {
				collections[i] = &store.Table{}
			}
		}

		var keyBuf [24]byte
		for ordinal := range input.docs {
			if ordinal&63 == 0 {
				if err := ctx.Err(); err != nil {
					return colwire.Rows{}, err
				}
			}
			doc, index, _ := input.row(ordinal, len(tables))
			// Reserve realistic source payload, structural tape, and key overhead.
			cost := uint64(len(doc))*4 + coordinatorCatalogRowOverhead
			if cost > profile.MaxAggregateBytes-sourceBytes {
				return colwire.Rows{}, ErrResultLimit
			}
			sourceBytes += cost
			if memory != nil {
				if err := memory.RaiseOwned(&sourceMark, int64(sourceBytes)); err != nil {
					return colwire.Rows{}, err
				}
			}
			// Both Builder.Append and Table.Put copy the key bytes before
			// returning, so reusing a stack-formatted key avoids per-row string allocs.
			keyBytes := strconv.AppendInt(keyBuf[:0], int64(ordinal), 10)
			key := byteview.String(keyBytes)
			if b := builders[index]; b != nil {
				if err := b.Append(key, doc); err != nil {
					return colwire.Rows{}, err
				}
			} else {
				if _, err := collections[index].Put(key, doc); err != nil {
					return colwire.Rows{}, err
				}
			}
		}

		named := make([]query.NamedSnapshot, len(tables))
		for i, table := range tables {
			col := collections[i]
			if builders[i] != nil {
				var err error
				col, err = builders[i].Build()
				if err != nil {
					return colwire.Rows{}, err
				}
			}
			snap, err := col.Snapshot()
			if err != nil {
				return colwire.Rows{}, err
			}
			named[i] = query.NamedSnapshot{Name: table, Snapshot: snap}
		}
		src = query.FromNamedSnapshots(named, compiled.Table())
	}
	input, inputRows = coordinatorSource{}, colwire.Rows{}

	var exec query.Exec
	defer exec.Release()
	exec.Options.Cancel = cancel
	exec.Options.Clock = sqlClockFrom(ctx)
	if memory != nil {
		exec.Options.Memory = memory
	}
	exec.Options.ResultRows = int(min(profile.MaxAggregateRows, uint64(^uint(0)>>1)))
	exec.Options.ResultBytes = int64(profile.MaxAggregateBytes - sourceBytes)
	exec.Options.IntermediateBytes = exec.Options.ResultBytes
	if exec.Options.ResultBytes <= 0 {
		return colwire.Rows{}, ErrResultLimit
	}
	cursor, err := compiled.RunInto(&exec, src, args)
	if err != nil {
		if ctx.Err() != nil {
			return colwire.Rows{}, ctx.Err()
		}
		return colwire.Rows{}, err
	}
	rows, err := ownCursorRows(ctx, cancel, &cursor, len(compiled.Columns()))
	// Keep src (and any storeMappedDocs-backed snapshots it holds) alive until
	// ownCursorRows has copied all borrowed cell views into the
	// owned output arena; otherwise GC could finalize off-heap mapped blocks
	// while the cursor still points into them.
	runtime.KeepAlive(src)
	if err != nil {
		if ctx.Err() != nil {
			return colwire.Rows{}, ctx.Err()
		}
		return colwire.Rows{}, err
	}
	if err := ctx.Err(); err != nil {
		return colwire.Rows{}, err
	}
	return rows, nil
}

func (snap *Snapshot) declaredSQLPathDomain(table, pointer string) query.SQLPathDomain {
	i, ok := slices.BinarySearchFunc(snap.replicatedTableDeclarations, table,
		func(a replicatedTableDeclaration, b string) int { return strings.Compare(a.declaration.Table, b) })
	if !ok {
		return query.SQLPathDomainUnknown
	}
	for _, column := range snap.replicatedTableDeclarations[i].info.Columns {
		if column.Path != pointer {
			continue
		}
		types := column.Types &^ sqlast.TypeNull
		switch {
		case types == sqlast.TypeBool:
			return query.SQLPathDomainBoolean
		case types != 0 && types&^(sqlast.TypeNumber|sqlast.TypeInteger) == 0:
			return query.SQLPathDomainNumeric
		case types == sqlast.TypeString:
			return query.SQLPathDomainText
		}
	}
	return query.SQLPathDomainUnknown
}

// Lexical references still need placement/name validation even when an unused
// CTE contributes no executable source scan.
func coordinatorHasPhysicalReferences(root *sqlast.SelectStmt) bool {
	found := false
	_ = sqlast.WalkSelectStatements(root, func(s *sqlast.SelectStmt) error {
		for _, ref := range s.From {
			found = found || ref.Kind == sqlast.RelationTable
		}
		return nil
	})
	return found
}

// optimizeCoordinatorStatementJoins wires gateway catalog column statistics
// refined with exact materialized shard row counts into compiled's cost-based
// join ordering and hash build-side optimizer.
func optimizeCoordinatorStatementJoins(
	compiled *query.Statement,
	snap *Snapshot,
	tables []string,
	tableCounts []int,
	fullyFiltered map[string]bool,
) error {
	if compiled == nil {
		return nil
	}
	return compiled.OptimizeJoinsWithFilterStatus(func(table string) (queryplanner.JoinTableStats, bool, bool) {
		actualRows := 0
		hasActual := false
		if len(tableCounts) == len(tables) {
			if idx := slices.Index(tables, table); idx >= 0 {
				actualRows = tableCounts[idx]
				hasActual = true
			}
		}
		stats, ok := coordinatorJoinTableStats(snap, table, actualRows, hasActual)
		if !ok {
			return queryplanner.JoinTableStats{}, false, false
		}
		return stats, hasActual && fullyFiltered[table], true
	})
}

func coordinatorJoinTableStats(
	snap *Snapshot,
	table string,
	actualRows int,
	hasActual bool,
) (queryplanner.JoinTableStats, bool) {
	var (
		jts      queryplanner.JoinTableStats
		hasStats bool
	)
	if snap != nil {
		if ts, ok := snap.Statistics(table); ok {
			colPaths := ts.AppendColumnPaths(nil)
			jts = queryplanner.BuildJoinTableStatsFromCatalog(ts, colPaths)
			for ci := range jts.Columns {
				if col, ok := pointerTopLevelColumn(jts.Columns[ci].Name); ok {
					jts.Columns[ci].Name = col
				} else {
					jts.Columns[ci].Name = stripLeadingSlash(jts.Columns[ci].Name)
				}
			}
			slices.SortFunc(jts.Columns, func(a, b queryplanner.JoinColumnStats) int {
				return strings.Compare(a.Name, b.Name)
			})
			hasStats = true
		}
	}
	if hasActual {
		rows := uint64(max(0, actualRows))
		if !hasStats {
			return queryplanner.JoinTableStats{
				RowCount: rows,
				Analyzed: false,
			}, true
		}
		if rows != jts.RowCount {
			oldRows := jts.RowCount
			jts.RowCount = rows
			for ci := range jts.Columns {
				c := &jts.Columns[ci]
				if rows == 0 {
					c.NullCount = 0
					c.NonNullCount = 0
					c.DistinctEstimate = 0
					continue
				}
				nf := c.NullFraction()
				nulls := uint64(math.Round(float64(rows) * nf))
				if nulls > rows {
					nulls = rows
				}
				c.NullCount = nulls
				c.NonNullCount = rows - nulls
				if oldRows > 0 && c.DistinctEstimate > rows {
					c.DistinctEstimate = rows
				}
			}
		}
		return jts, true
	}
	return jts, hasStats
}
