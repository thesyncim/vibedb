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

	"github.com/thesyncim/vibedb/internal/bytemap"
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
)

var (
	coordinatorIndexEntryBytes = uint64(reflect.TypeFor[vibejson.IndexEntry]().Size())
	coordinatorCellBytes       = uint64(reflect.TypeFor[query.Cell]().Size())
)

// coordinatorPhysicalTables follows resolved relation kinds, including nested
// predicates and set TABLE leaves. CTE names are never mistaken for base tables.
func coordinatorPhysicalTables(root *sqlast.SelectStmt) []string {
	var tablesBuf [4]string
	tables := tablesBuf[:0]
	var seenInline [8]*sqlast.SelectStmt
	seenCount := 0
	var seenMap map[*sqlast.SelectStmt]bool
	var selectNode func(*sqlast.SelectStmt)
	var setNode func(*sqlast.SetExpr)
	var predicate func(*sqlast.Expr)
	var scalar func(*sqlast.ScalarExpr)
	add := func(name string) {
		if !slices.Contains(tables, name) {
			tables = append(tables, name)
		}
	}
	markSeen := func(s *sqlast.SelectStmt) bool {
		if seenMap != nil {
			if seenMap[s] {
				return false
			}
			seenMap[s] = true
			return true
		}
		for i := range seenCount {
			if seenInline[i] == s {
				return false
			}
		}
		if seenCount < len(seenInline) {
			seenInline[seenCount] = s
			seenCount++
			return true
		}
		seenMap = make(map[*sqlast.SelectStmt]bool, seenCount+4)
		for i := range seenCount {
			seenMap[seenInline[i]] = true
		}
		seenMap[s] = true
		return true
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
	selectNode = func(s *sqlast.SelectStmt) {
		if s == nil || !markSeen(s) {
			return
		}
		for _, ref := range s.From {
			if ref.Kind == sqlast.RelationTable {
				add(ref.Name)
			} else {
				selectNode(ref.Query)
			}
		}
		if s.Set != nil {
			setNode(s.Set.Root)
		}
		_ = sqlast.EachExpr(s, func(e *sqlast.ScalarExpr) error {
			scalar(e)
			return nil
		}, func(e *sqlast.Expr) error {
			predicate(e)
			return nil
		})
	}
	selectNode(root)
	slices.Sort(tables)
	if len(tables) == 0 {
		return nil
	}
	out := make([]string, len(tables))
	copy(out, tables)
	return out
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
	sources := e.coordinatorSources(prepared.statement.Select)
	compiled, err := query.PrepareTableBatchJoin(q.SQL, prepared.statement.Select, types, sources.joinColumns())
	if err != nil {
		return nil, err
	}
	defer compiled.Release()
	sourcePlan, err := e.planCoordinatorSources(ctx, snap, q, prepared, profile, args, sources)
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
	received := input.parts
	if received == nil {
		received = []colwire.Rows{input.Rows}
	}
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
	var ff *bytemap.Set
	if sourcePlan.fullyFiltered.Len() > 0 {
		ff = &sourcePlan.fullyFiltered
	}
	rows, err := evalCoordinatorRowsWithStats(ctx, compiled, prepared.statement.Select, snap, tables, &sourcePlan.sources, ff, received, profile, memPtr, &cancel, args)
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

// coordinatorSource is the input of a coordinator query, the rows of its tables
// as the shards sent them.
type coordinatorSource struct {
	sources *coordinatorSources
	rows    int
	columns [][]query.Cell
	tables  []query.Cell // the ordinal of each row's table, or nil
	// members holds what comes before each value of a table's rows: a brace or
	// a comma, and the quoted name. Shared across shards in evalCoordinatorRowsWithStats.
	members [][]string
	doc     []byte
}

func newCoordinatorSource(rows *colwire.Rows, sources *coordinatorSources, colSlots *[][]query.Cell) (coordinatorSource, error) {
	s := coordinatorSource{sources: sources, rows: rows.Len()}
	if s.rows == 0 {
		return s, nil
	}
	if rows.Columns() != sources.resultColumns() {
		return s, ErrMalformedRequest
	}
	if colSlots != nil && len(*colSlots) >= sources.width {
		s.columns = (*colSlots)[:sources.width:sources.width]
		*colSlots = (*colSlots)[sources.width:]
	} else {
		s.columns = make([][]query.Cell, sources.width)
	}
	for c := range s.columns {
		s.columns[c] = rows.Column(c)
	}
	if sources.ordinals {
		s.tables = rows.Column(sources.width)
	}
	return s, nil
}

// nameMembers prepares the names that document writes.
func (s *coordinatorSource) nameMembers() error {
	if s.rows == 0 {
		return nil
	}
	s.members = make([][]string, len(s.sources.columns))
	for t, names := range s.sources.columns {
		for i, name := range names {
			member := []byte{','}
			if i == 0 {
				member[0] = '{'
			}
			quoted, err := vibejson.Marshal(&name)
			if err != nil {
				return err
			}
			s.members[t] = append(s.members[t], string(append(append(member, quoted...), ':')))
		}
	}
	return nil
}

// appendBatches adds the rows to batches, one batch per table and only its live
// columns, and to each table's count.
func (s *coordinatorSource) appendBatches(batches []query.TableBatch, counts []int, colSlots *[][]query.Cell) ([]query.TableBatch, bool) {
	for from := 0; from < s.rows; {
		table, ok := s.table(from)
		if !ok {
			return nil, false
		}
		to := from + 1
		for ; to < s.rows; to++ {
			if next, ok := s.table(to); !ok || next != table {
				break
			}
		}
		need := len(s.sources.columns[table])
		var columns [][]query.Cell
		if colSlots != nil && len(*colSlots) >= need {
			columns = (*colSlots)[:need:need]
			*colSlots = (*colSlots)[need:]
		} else {
			columns = make([][]query.Cell, need)
		}
		for c := range columns {
			columns[c] = s.columns[c][from:to]
		}
		batches = append(batches, query.TableBatch{Table: s.sources.tables[table], Rows: to - from, Columns: columns})
		counts[table] += to - from
		from = to
	}
	return batches, true
}

// cellBytes is what the received rows take.
func (s *coordinatorSource) cellBytes() uint64 {
	total := uint64(len(s.columns)) * uint64(s.rows) * coordinatorCellBytes
	for _, column := range s.columns {
		for i := range column {
			total += uint64(query.CellPayloadSize(&column[i]))
		}
	}
	return total
}

// table returns the ordinal of row i's table.
func (s *coordinatorSource) table(i int) (int, bool) {
	if s.tables == nil {
		return 0, true
	}
	ordinal, ok := s.tables[i].Int64()
	if !ok || ordinal < 0 || ordinal >= int64(len(s.sources.columns)) {
		return 0, false
	}
	return int(ordinal), true
}

// document returns row i, of the given table, as a document that is valid
// until the next call.
func (s *coordinatorSource) document(i, table int) ([]byte, bool) {
	if s.sources.columns[table] == nil {
		if s.columns[0][i].IsNull() {
			return nil, false
		}
		return s.columns[0][i].JSON(), true
	}
	s.doc = s.doc[:0]
	for c, member := range s.members[table] {
		s.doc = append(s.doc, member...)
		s.doc = s.columns[c][i].AppendJSON(s.doc)
	}
	if len(s.doc) == 0 {
		s.doc = append(s.doc, '{')
	}
	s.doc = append(s.doc, '}')
	return s.doc, true
}

// tableBytes estimates the length of the documents of the only table.
func (s *coordinatorSource) tableBytes() int {
	if s.rows == 0 {
		return 0
	}
	total := s.rows
	for c := range s.columns {
		for i := range s.columns[c] {
			total += query.CellPayloadSize(&s.columns[c][i])
		}
	}
	for _, member := range s.members[0] {
		total += s.rows * len(member)
	}
	return total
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

func evalCoordinatorRowsWithStats(
	ctx context.Context,
	compiled *query.Statement,
	root *sqlast.SelectStmt,
	snap *Snapshot,
	tables []string,
	sources *coordinatorSources,
	fullyFiltered *bytemap.Set,
	received []colwire.Rows, // the rows each shard sent
	profile Profile,
	memory *nodemem.Reservation,
	cancel *query.CancelFlag,
	args []any,
) (colwire.Rows, error) {
	if err := ctx.Err(); err != nil {
		return colwire.Rows{}, err
	}
	batched := compiled.ReadsTableBatches()
	var inputsBuf [8]coordinatorSource
	var inputs []coordinatorSource
	if len(received) <= len(inputsBuf) {
		inputs = inputsBuf[:len(received)]
	} else {
		inputs = make([]coordinatorSource, len(received))
	}
	var colSlotsBuf [16][]query.Cell
	var colSlots [][]query.Cell
	mult := 1
	if batched {
		mult = 2
	}
	if totalSlots := len(received) * sources.width * mult; totalSlots > 0 {
		if totalSlots <= len(colSlotsBuf) {
			colSlots = colSlotsBuf[:totalSlots]
		} else {
			colSlots = make([][]query.Cell, totalSlots)
		}
	}
	var sharedMembers [][]string
	total := 0
	for i := range received {
		input, err := newCoordinatorSource(&received[i], sources, &colSlots)
		if err != nil {
			return colwire.Rows{}, err
		}
		if !batched && input.rows > 0 {
			if sharedMembers == nil {
				if err := input.nameMembers(); err != nil {
					return colwire.Rows{}, err
				}
				sharedMembers = input.members
			} else {
				input.members = sharedMembers
			}
		}
		inputs[i] = input
		total += input.rows
	}

	var (
		src         query.Source
		seg         store.Segment
		sourceMark  int64
		sourceBytes uint64
	)

	if batched {
		var countsBuf [8]int
		var counts []int
		if len(sources.tables) <= len(countsBuf) {
			counts = countsBuf[:len(sources.tables)]
			clear(counts)
		} else {
			counts = make([]int, len(sources.tables))
		}
		batches := make([]query.TableBatch, 0, len(inputs)*len(counts))
		size := uint64(0)
		for i := range inputs {
			var ok bool
			if batches, ok = inputs[i].appendBatches(batches, counts, &colSlots); !ok {
				return colwire.Rows{}, ErrMalformedRequest
			}
			size += inputs[i].cellBytes()
		}
		// The rows counted towards the byte limit as they arrived, and the
		// join charges what it adds to them.
		if memory != nil {
			if err := memory.RaiseOwned(&sourceMark, int64(size)); err != nil {
				return colwire.Rows{}, err
			}
		}
		if err := optimizeCoordinatorStatementJoins(compiled, snap, tables, counts, fullyFiltered); err != nil {
			return colwire.Rows{}, err
		}
		src = query.FromTableBatches(batches)
	} else if coordinatorCanUseDirectSegment(root, compiled, tables) {
		if total > 0 {
			payload := 0
			for i := range inputs {
				payload += inputs[i].tableBytes()
			}
			seg.Reserve(total, int(min(uint64(payload), profile.MaxAggregateBytes)), min(payload/3+total*2, 64<<10))
		}
		for p := range inputs {
			input := &inputs[p]
			for i := range input.rows {
				table, ok := input.table(i)
				if !ok {
					return colwire.Rows{}, ErrMalformedRequest
				}
				doc, ok := input.document(i, table)
				if !ok {
					return colwire.Rows{}, ErrMalformedRequest
				}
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
		for p := range inputs {
			for i := range inputs[p].rows {
				idx, ok := inputs[p].table(i)
				if !ok {
					return colwire.Rows{}, ErrMalformedRequest
				}
				tableCounts[idx]++
			}
		}

		// Apply cost-based join ordering and build-side selection using catalog
		// column statistics refined with exact materialized shard row counts
		// before selecting compiled.Table() as the driving relation.
		if compiled.RequiresCatalog() {
			if err := optimizeCoordinatorStatementJoins(compiled, snap, tables, tableCounts, fullyFiltered); err != nil {
				return colwire.Rows{}, err
			}
		}

		var buildersBuf [8]*store.Builder
		var collectionsBuf [8]*store.Table
		var namedBuf [8]query.NamedSnapshot
		var builders []*store.Builder
		var collections []*store.Table
		var named []query.NamedSnapshot
		if len(tables) <= len(buildersBuf) {
			builders = buildersBuf[:len(tables)]
			collections = collectionsBuf[:len(tables)]
			named = namedBuf[:len(tables)]
		} else {
			builders = make([]*store.Builder, len(tables))
			collections = make([]*store.Table, len(tables))
			named = make([]query.NamedSnapshot, len(tables))
		}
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
		ordinal := -1
		for p := range inputs {
			input := &inputs[p]
			for i := range input.rows {
				ordinal++
				if ordinal&63 == 0 {
					if err := ctx.Err(); err != nil {
						return colwire.Rows{}, err
					}
				}
				index, _ := input.table(i)
				doc, ok := input.document(i, index)
				if !ok {
					return colwire.Rows{}, ErrMalformedRequest
				}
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
		}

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
	inputs, received = nil, nil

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
	fullyFiltered *bytemap.Set,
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
		return stats, hasActual && fullyFiltered != nil && fullyFiltered.HasString(table), true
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

// ownCursorRows copies the rest of cursor into rows that own their bytes,
// packing all chunks into one contiguous byte arena instead of allocating per run.
func ownCursorRows(ctx context.Context, cancel *query.CancelFlag, cursor *query.Cursor, columns int) (colwire.Rows, error) {
	var run, out colwire.Rows
	var arena []byte
	for {
		n, err := cursor.NextRun(4096, cancel)
		if err != nil {
			return colwire.Rows{}, err
		}
		if err := ctx.Err(); err != nil {
			return colwire.Rows{}, err
		}
		if n == 0 {
			return out, nil
		}
		run.SetRun(cursor, columns, n)
		if arena == nil {
			var size int64
			for c := range columns {
				col := run.Column(c)
				for i := range n {
					size += query.OwnedCellBytes(col[i])
				}
			}
			if size > 0 {
				arena = make([]byte, 0, size)
			}
		}
		arena = out.AppendOwnedInto(arena, &run)
	}
}
