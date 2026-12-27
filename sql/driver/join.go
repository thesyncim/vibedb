package driver

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	driverDefaultQueryMemory = query.NoByteLimit
	driverMinimumQueryMemory = int64(64 << 10)

	// A heap table retains more than its source JSON: structural tapes,
	// immutable chunk metadata, key directories, and build-time scratch all
	// contribute. Charging sixteen source bytes plus a fixed row allowance is
	// deliberately conservative. It turns ExecOptions.MemoryBytes into an
	// admission bound for the fallback instead of pretending raw JSON size is
	// the materialized working set.
	joinMaterializationExpansion = int64(16)
	joinMaterializationRowBytes  = int64(512)
)

type joinRowVisitor func(table string, key, document []byte) error
type joinRowSource func(joinRowVisitor) error

// physicalDependency is one distinct catalog table and the position of
// its first physical reference. Definitions are walked in stable source order;
// repeated references do not multiply snapshots or validation work.
type physicalDependency struct {
	name string
	pos  int
}

// materializeDurableJoinSource copies one already-consistent durable catalog
// cut into the heap executor that supports fan-out. It checks the admission
// budget incrementally in a single pass, aborting immediately with
// ErrJoinMaterializationTooLarge if exceeded.
func (c *conn) materializeDurableJoinSource(
	ctx context.Context,
	catalog *durable.DatabaseSnapshot,
	driving string,
	dependencies []physicalDependency,
) (query.Source, error) {
	return c.materializeDurableJoinSourceFiltered(ctx, catalog, driving, dependencies, nil, nil)
}

// materializeDurableJoinSourceFiltered narrows durable join materialization
// using primary-key point predicates (pointKeys) pushed down from top-level
// WHERE conjuncts before rows are copied into the 16x-charged heap builders.
func (c *conn) materializeDurableJoinSourceFiltered(
	ctx context.Context,
	catalog *durable.DatabaseSnapshot,
	driving string,
	dependencies []physicalDependency,
	pointKeys []joinPointKeys,
	bounds *primaryRangeBinding,
) (query.Source, error) {
	rows := func(visit joinRowVisitor) error {
		var pointBuf []byte
		for _, dependency := range dependencies {
			snapshot, ok := catalog.Table(dependency.name)
			if !ok {
				return fmt.Errorf(
					"%w: %q is absent from the captured join snapshot",
					ErrTableNotFound, dependency.name)
			}
			if snapshot == nil {
				continue
			}
			if keys, filtered := lookupJoinPointKeys(pointKeys, dependency.name); filtered {
				// Point-lookup only the primary keys admitted by top-level
				// WHERE predicates, avoiding an O(N) scan and 16x heap copy
				// of filtered-out rows.
				for _, k := range keys {
					if err := ctx.Err(); err != nil {
						return err
					}
					keyBytes := byteview.Bytes(k)
					var found bool
					var err error
					pointBuf, found, err = snapshot.AppendDocument(pointBuf[:0], keyBytes)
					if err != nil {
						return err
					}
					if !found {
						continue
					}
					if err := visit(dependency.name, keyBytes, pointBuf); err != nil {
						return err
					}
				}
				continue
			}
			if bounds != nil {
				var err error
				vrt := snapshot.TypedTupleSchema()
				var vrtBuf []byte
				pointBuf, err = snapshot.RangeBoundsRawBuffer(bounds.lower, bounds.upper, pointBuf[:0], bounds.lowerExclusive, func(key, value []byte) error {
					if err := ctx.Err(); err != nil {
						return err
					}
					if vrt != nil && durable.IsTypedTuple(value) {
						var derr error
						vrtBuf, derr = durable.AppendVRT1AsCanonicalJSON(vrtBuf[:0], vrt, value)
						if derr != nil {
							return derr
						}
						value = vrtBuf
					}
					return visit(dependency.name, key, value)
				})
				if err != nil {
					return err
				}
				continue
			}
			var colSeq uint64
			var keyBuf [8]byte
			colErr := scanColumnarSnapshotDocs(snapshot, func(document []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				colSeq++
				keyBuf[0] = byte(colSeq >> 56)
				keyBuf[1] = byte(colSeq >> 48)
				keyBuf[2] = byte(colSeq >> 40)
				keyBuf[3] = byte(colSeq >> 32)
				keyBuf[4] = byte(colSeq >> 24)
				keyBuf[5] = byte(colSeq >> 16)
				keyBuf[6] = byte(colSeq >> 8)
				keyBuf[7] = byte(colSeq)
				return visit(dependency.name, keyBuf[:], document)
			})
			if colErr == nil {
				continue
			}
			if !errors.Is(colErr, durable.ErrColumnarLeafMismatch) {
				return colErr
			}
			vrt := snapshot.TypedTupleSchema()
			var vrtBuf []byte
			if err := snapshot.RangeRaw(func(key, document []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if vrt != nil && durable.IsTypedTuple(document) {
					var derr error
					vrtBuf, derr = durable.AppendVRT1AsCanonicalJSON(vrtBuf[:0], vrt, document)
					if derr != nil {
						return derr
					}
					document = vrtBuf
				}
				return visit(dependency.name, key, document)
			}); err != nil {
				return err
			}
		}
		return nil
	}
	return c.materializeJoinRows(dependencies, driving, rows)
}

// joinedPrimaryRange proves both inputs of an inner equijoin share a
// single ordered key. Either side can supply a bound. Keep the original
// predicates for SQL evaluation and decline expressions with extra sources.
func (s *stmt) joinedPrimaryRange(meta []joinTableKeyMeta, args []any) *primaryRangeBinding {
	if len(meta) == 0 || s.tree == nil || s.tree.Select == nil {
		return nil
	}
	sel := s.tree.Select
	if sel.With != nil || sel.Set != nil || len(sel.From) != 2 || sel.Where == nil || sel.Having != nil || len(sel.Windows) > 0 || len(sel.OrderBy) > 0 || len(sel.GroupBy) > 0 {
		return nil
	}
	for i := range sel.Columns {
		col := &sel.Columns[i]
		if col.Path == nil || col.Agg != sqlast.AggNone || col.Scalar != nil || col.Window != nil {
			return nil
		}
	}
	a, b := sel.From[0], sel.From[1]
	if a.Kind != sqlast.RelationTable || b.Kind != sqlast.RelationTable || b.Join != sqlast.JoinInner || b.On == nil || len(b.On.Keys) != 1 || b.On.Expr == nil || b.On.Expr.Kind != sqlast.ExprCompare || b.On.Expr.Op != sqlast.OpEq {
		return nil
	}
	left, right := b.On.Left, b.On.Right
	if left == nil || right == nil || left.Source == right.Source || left.MergedUsing != 0 || right.MergedUsing != 0 {
		return nil
	}
	x, _ := lookupJoinTableKeyMeta(meta, a.Name)
	y, _ := lookupJoinTableKeyMeta(meta, b.Name)
	if x.columnar || y.columnar || x.primaryKey == "" || x.primaryKey != y.primaryKey || x.maxKeyBytes <= 0 || y.maxKeyBytes <= 0 {
		return nil
	}
	var buf [128]byte
	if string(left.AppendPointer(buf[:0])) != x.primaryKey || string(right.AppendPointer(buf[:0])) != x.primaryKey {
		return nil
	}
	program := compilePrimaryRangeProgram(sel.Where, x.primaryKey)
	if program == nil || !program.coversPredicate {
		return nil
	}
	bounds, ok, empty, err := s.conn.bindPrimaryRangeProgram(program, args, min(x.maxKeyBytes, y.maxKeyBytes))
	if !ok || empty || err != nil {
		return nil
	}
	return &bounds
}

type joinTableKeyMeta struct {
	table       string
	primaryKey  string // rowKeyPath of the table
	maxKeyBytes int
	columnar    bool
}

type joinPointKeys struct {
	table string
	keys  []string
}

func sortJoinTableKeyMeta(meta []joinTableKeyMeta) {
	if len(meta) <= 16 {
		return
	}
	slices.SortFunc(meta, func(a, b joinTableKeyMeta) int {
		return cmp.Compare(a.table, b.table)
	})
}

func lookupJoinTableKeyMeta(meta []joinTableKeyMeta, table string) (joinTableKeyMeta, bool) {
	if len(meta) <= 16 {
		for i := range meta {
			if meta[i].table == table {
				return meta[i], true
			}
		}
		return joinTableKeyMeta{}, false
	}
	i, ok := slices.BinarySearchFunc(meta, table, func(m joinTableKeyMeta, target string) int {
		return cmp.Compare(m.table, target)
	})
	if !ok {
		return joinTableKeyMeta{}, false
	}
	return meta[i], true
}

func lookupJoinPointKeys(pointKeys []joinPointKeys, table string) ([]string, bool) {
	if len(pointKeys) <= 16 {
		for i := range pointKeys {
			if pointKeys[i].table == table {
				return pointKeys[i].keys, true
			}
		}
		return nil, false
	}
	i, ok := slices.BinarySearchFunc(pointKeys, table, func(p joinPointKeys, target string) int {
		return cmp.Compare(p.table, target)
	})
	if !ok {
		return nil, false
	}
	return pointKeys[i].keys, true
}

// extractJoinPrimaryPointKeys inspects top-level AND conjuncts in a simple
// inner/cross multi-table SELECT for primary-key equality/IN filters that can
// be executed as O(log N) durable point lookups before heap join materialization.
func (s *stmt) extractJoinPrimaryPointKeys(
	meta []joinTableKeyMeta,
	args []any,
) []joinPointKeys {
	if s == nil || s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil ||
		len(meta) == 0 {
		return nil
	}
	sel := s.tree.Select
	if sel.Where == nil || sel.With != nil || sel.Set != nil || len(sel.From) < 2 {
		return nil
	}
	// Restrict to plain unique table references joined via INNER/CROSS
	// so outer-join NULL-extension semantics and self-join aliases stay exact.
	var seen bytemap.Set
	if len(sel.From) > 16 {
		seen.Reserve(len(sel.From))
	}
	for i := range sel.From {
		ref := &sel.From[i]
		if ref.Kind != sqlast.RelationTable || ref.Name == "" {
			return nil
		}
		if ref.Join != sqlast.JoinNone && ref.Join != sqlast.JoinInner && ref.Join != sqlast.JoinCross {
			return nil
		}
		if len(sel.From) <= 16 {
			for j := range i {
				if sel.From[j].Name == ref.Name {
					return nil
				}
			}
		} else if !seen.AddString(ref.Name) {
			return nil
		}
	}
	// Collect best primary-key point predicate per From index from top-level ANDs.
	type candidate struct {
		expr *sqlast.Expr
		rank int
		keys int
	}
	var bestBuf [8]candidate
	var best []candidate
	if len(sel.From) <= len(bestBuf) {
		best = bestBuf[:len(sel.From)]
	} else {
		best = make([]candidate, len(sel.From))
	}
	for i := range best {
		best[i].rank = 99
	}
	var walk func(e *sqlast.Expr)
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
		if e.Path == nil || e.RightPath != nil || e.Agg != sqlast.AggNone || e.Path.MergedUsing != 0 {
			return
		}
		src := e.Path.Source
		if src < 0 || src >= len(sel.From) {
			return
		}
		tbl := sel.From[src].Name
		km, ok := lookupJoinTableKeyMeta(meta, tbl)
		if !ok || km.columnar || km.primaryKey == "" || km.maxKeyBytes <= 0 {
			return
		}
		if !isPrimaryPredicateMatch(e, km.primaryKey) {
			return
		}
		rank, count := 0, 1
		if e.Kind == sqlast.ExprIn {
			rank = 1
			count = len(e.List)
		}
		if rank < best[src].rank || (rank == best[src].rank && count < best[src].keys) {
			best[src] = candidate{expr: e, rank: rank, keys: count}
		}
	}
	walk(sel.Where)

	var out []joinPointKeys
	for src, cand := range best {
		if cand.expr == nil {
			continue
		}
		tbl := sel.From[src].Name
		km, _ := lookupJoinTableKeyMeta(meta, tbl)
		rawKeys, err := bindPrimaryPredicateKeys(cand.expr, args, nil, km.maxKeyBytes)
		if err != nil {
			continue
		}
		// Deduplicate keys so repeated IN-list values never emit duplicate rows.
		dedup := make([]string, 0, len(rawKeys))
		if len(rawKeys) > 8 {
			var seenKey bytemap.Set
			seenKey.Reserve(len(rawKeys))
			for _, k := range rawKeys {
				if !seenKey.AddString(k) {
					continue
				}
				dedup = append(dedup, k)
			}
		} else if len(rawKeys) > 1 {
			for _, k := range rawKeys {
				dup := false
				for _, prev := range dedup {
					if prev == k {
						dup = true
						break
					}
				}
				if !dup {
					dedup = append(dedup, k)
				}
			}
		} else {
			dedup = append(dedup, rawKeys...)
		}
		out = append(out, joinPointKeys{table: tbl, keys: dedup})
	}
	if len(out) > 16 {
		slices.SortFunc(out, func(a, b joinPointKeys) int {
			return cmp.Compare(a.table, b.table)
		})
	}
	return out
}

// borrowTransactionSnapshots reads the transaction's own snapshots in place. It
// reports false when the transaction wrote to one of the tables, or sees it
// through more than a snapshot.
func borrowTransactionSnapshots(t *tx, driving string, dependencies []physicalDependency) (query.Source, bool) {
	if t.done || driving == "" {
		return query.Source{}, false
	}
	for _, dependency := range dependencies {
		state := t.tables[dependency.name]
		if state == nil || state.ensureMaterializedSnapshot() != nil || state.snapshot == nil || state.truncated ||
			state.writes.count() != 0 || state.copySlab != nil || state.incarnation.isColumnar() ||
			state.readCut != nil && !state.readCut.FullOwnership() {
			return query.Source{}, false
		}
	}
	var borrowed durable.DatabaseSnapshot
	for _, dependency := range dependencies {
		borrowed.Borrow(dependency.name, t.tables[dependency.name].snapshot)
	}
	return query.FromFileDatabase(borrowed, driving), true
}

// materializeTransactionJoinSource is the transactional twin. Every base
// snapshot belongs to the transaction's current coherent cut, and pending rows
// are overlaid exactly as tx.view does. Cut refresh happens before this call,
// so both Read Committed and fixed-cut joins preserve read-your-writes.
func (c *conn) materializeTransactionJoinSource(
	ctx context.Context,
	transaction *tx,
	driving string,
	dependencies []physicalDependency,
) (query.Source, error) {
	if source, ok := borrowTransactionSnapshots(transaction, driving, dependencies); ok {
		return source, nil
	}
	rows := func(visit joinRowVisitor) error {
		if transaction.done {
			return fmt.Errorf("vibedb: transaction is finished")
		}
		for _, dependency := range dependencies {
			state, ok := transaction.tables[dependency.name]
			if !ok {
				return missingTableDependency(
					dependency.name, dependency.pos, true,
				)
			}
			if err := transaction.rangeVisible(ctx, state, func(key, document []byte) error {
				return visit(dependency.name, key, document)
			}); err != nil {
				return err
			}
		}
		return nil
	}
	return c.materializeJoinRows(dependencies, driving, rows)
}

// rangeVisible visits every row of state the transaction sees, with its
// physical key: the snapshot rows it has not overwritten, then its own live
// writes.
func (transaction *tx) rangeVisible(ctx context.Context, state *txTable, visit func(key, document []byte) error) error {
	if state.snapshot != nil && !state.truncated {
		if state.incarnation.isColumnar() {
			if err := scanColumnarSnapshotDocs(state.snapshot, func(document []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				key, keyErr := tableDocumentKey(state.incarnation, document, state.limits.MaxKeyBytes)
				if keyErr != nil {
					return keyErr
				}
				if shadowed := state.writes.has(key); shadowed {
					return nil
				}
				keyBytes := byteview.Bytes(key)
				if !state.Keep(keyBytes) {
					return nil
				}
				return visit(keyBytes, document)
			}); err != nil {
				return err
			}
		} else {
			vrt := state.snapshot.TypedTupleSchema()
			var vrtBuf []byte
			if err := state.snapshot.RangeRaw(func(key, document []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if shadowed := state.writes.hasBytes(key); shadowed {
					return nil
				}
				if !state.Keep(key) {
					return nil
				}
				if vrt != nil && durable.IsTypedTuple(document) {
					var derr error
					vrtBuf, derr = durable.AppendVRT1AsCanonicalJSON(vrtBuf[:0], vrt, document)
					if derr != nil {
						return derr
					}
					document = vrtBuf
				}
				return visit(key, document)
			}); err != nil {
				return err
			}
		}
	}
	for wi := range state.writes.count() {
		key, mutation := state.writes.at(wi)
		if err := ctx.Err(); err != nil {
			return err
		}
		if mutation.remove {
			continue
		}
		if err := visit(byteview.Bytes(key), mutation.document()); err != nil {
			return err
		}
	}
	return nil
}

func (c *conn) materializeJoinRows(
	dependencies []physicalDependency,
	driving string,
	rows joinRowSource,
) (query.Source, error) {
	if driving == "" && len(dependencies) != 0 {
		// Prepared statements normally resolve this recursively. Retaining a
		// deterministic physical fallback keeps this boundary robust if another
		// relation kind is introduced without its own top-level table.
		driving = dependencies[0].name
	}
	if driving == "" {
		return query.Source{}, errors.New(
			"vibedb: query has no physical driving table")
	}
	return joinRows(c.exec.Options, dependencies, driving, rows)
}

// joinRows copies rows into one heap table for each dependency, within the
// statement's memory.
func joinRows(options query.ExecOptions, dependencies []physicalDependency, driving string, rows joinRowSource) (query.Source, error) {
	limit, err := driverQueryMemory(options)
	if err != nil {
		return query.Source{}, err
	}
	builders := make([]*store.Builder, len(dependencies))
	for i := range dependencies {
		b, err := store.NewBuilder(store.Options{})
		if err != nil {
			return query.Source{}, err
		}
		builders[i] = b
	}
	budget := joinMaterializationBudget{limit: limit}
	lastIdx := -1
	var lastTable string
	if err := rows(func(table string, key, document []byte) error {
		if err := budget.add(table, key, document); err != nil {
			return err
		}
		idx := lastIdx
		if idx < 0 || table != lastTable {
			idx = -1
			for i := range dependencies {
				if dependencies[i].name == table {
					idx = i
					break
				}
			}
			if idx < 0 {
				return fmt.Errorf("vibedb: join materializer lost table %q", table)
			}
			lastIdx = idx
			lastTable = table
		}
		return builders[idx].Append(byteview.String(key), document)
	}); err != nil {
		return query.Source{}, err
	}
	named := make([]query.NamedSnapshot, len(dependencies))
	for i, dependency := range dependencies {
		col, err := builders[i].Build()
		if err != nil {
			return query.Source{}, err
		}
		snap, err := col.Snapshot()
		if err != nil {
			return query.Source{}, err
		}
		named[i] = query.NamedSnapshot{
			Name:     dependency.name,
			Snapshot: snap,
		}
	}
	return query.FromNamedSnapshots(named, driving), nil
}

type joinMaterializationBudget struct {
	limit int64
	used  int64
}

func (b *joinMaterializationBudget) add(
	table string,
	key, document []byte,
) error {
	raw := int64(len(key)) + int64(len(document))
	remaining := b.limit - b.used
	if remaining < joinMaterializationRowBytes ||
		raw > (remaining-joinMaterializationRowBytes)/joinMaterializationExpansion {
		return fmt.Errorf(
			"%w: table %q exceeds %d bytes",
			ErrJoinMaterializationTooLarge, table, b.limit)
	}
	b.used += raw*joinMaterializationExpansion + joinMaterializationRowBytes
	return nil
}

func driverQueryMemory(options query.ExecOptions) (int64, error) {
	memory := options.MemoryBytes
	if memory == 0 {
		memory = driverDefaultQueryMemory
	}
	if memory < driverMinimumQueryMemory {
		return 0, fmt.Errorf("query: MemoryBytes must be at least 64 KiB")
	}
	return memory, nil
}

func selectPhysicalDependencies(statement *sqlast.SelectStmt) []physicalDependency {
	walk := physicalDependencyWalk{includeDefinitions: true}
	if statement != nil {
		walk.dependencies = make([]physicalDependency, 0, len(statement.From))
	}
	walk.appendSelect(statement)
	return walk.dependencies
}

// selectExecutablePhysicalDependencies excludes dormant WITH definitions. It
// is the source-routing twin of selectPhysicalDependencies, whose lexical walk
// is retained for PostgreSQL-style name validation and durable view metadata.
func selectExecutablePhysicalDependencies(
	statement *sqlast.SelectStmt,
) []physicalDependency {
	walk := physicalDependencyWalk{}
	if statement != nil {
		walk.dependencies = make([]physicalDependency, 0, len(statement.From))
	}
	walk.appendSelect(statement)
	return appendSelectScalarSubqueryDependencies(walk.dependencies, statement)
}

func dmlExecutablePhysicalDependencies(
	statement *sqlast.Statement,
) []physicalDependency {
	if statement == nil {
		return nil
	}
	var trees [2]*sqlast.SelectStmt
	switch statement.Kind {
	case sqlast.KindInsert:
		trees[0] = statement.Insert.Source
	case sqlast.KindUpdate:
		trees[0], trees[1] = statement.Update.Filter, statement.Update.Returning
	case sqlast.KindDelete:
		trees[0], trees[1] = statement.Delete.Filter, statement.Delete.Returning
	default:
		return nil
	}
	var dependencies []physicalDependency
	for _, tree := range trees {
		for _, dependency := range selectExecutablePhysicalDependencies(tree) {
			if !hasPhysicalDependency(dependencies, dependency.name) {
				dependencies = append(dependencies, dependency)
			}
		}
	}
	return dependencies
}

// physicalDependencyWalk follows relation edges with an optional lexical WITH
// walk. visited closes recursive-CTE self edges and prevents a referenced
// definition from being expanded again after its lexical validation pass.
type physicalDependencyWalk struct {
	dependencies       []physicalDependency
	visited            []*sqlast.SelectStmt
	includeDefinitions bool
}

func (w *physicalDependencyWalk) appendSelect(statement *sqlast.SelectStmt) {
	if statement == nil || w.saw(statement) {
		return
	}
	w.visited = append(w.visited, statement)
	if w.includeDefinitions && statement.With != nil {
		for i := range statement.With.CTEs {
			w.appendSelect(statement.With.CTEs[i].Query)
		}
	}
	if statement.Set != nil {
		w.appendSet(statement.Set.Root)
		return
	}
	for i := range statement.From {
		relation := &statement.From[i]
		switch relation.Kind {
		case sqlast.RelationTable:
			if relation.Name == "" {
				continue
			}
			if hasPhysicalDependency(w.dependencies, relation.Name) {
				continue
			}
			w.dependencies = append(w.dependencies, physicalDependency{
				name: relation.Name,
				pos:  relation.Pos,
			})
		case sqlast.RelationDerived, sqlast.RelationCTE:
			w.appendSelect(relation.Query)
		}
		if relation.On != nil {
			w.appendExpr(relation.On.Expr)
		}
	}
	w.appendExpr(statement.Where)
	w.appendExpr(statement.Having)
}

func (w *physicalDependencyWalk) appendSet(expression *sqlast.SetExpr) {
	if expression == nil {
		return
	}
	switch expression.Kind {
	case sqlast.SetSelectExpr:
		w.appendSelect(expression.Select)
	case sqlast.SetValuesExpr:
		return
	case sqlast.SetTableExpr:
		w.appendSelect(expression.Select)
	case sqlast.SetBinaryExpr:
		w.appendSet(expression.Left)
		w.appendSet(expression.Right)
	case sqlast.SetGroupExpr:
		w.appendSet(expression.Child)
	}
}

func (w *physicalDependencyWalk) appendExpr(e *sqlast.Expr) {
	if e == nil {
		return
	}
	if e.Subquery != nil {
		w.appendSelect(e.Subquery)
	}
	for _, kid := range e.Kids {
		w.appendExpr(kid)
	}
}

func (w *physicalDependencyWalk) saw(statement *sqlast.SelectStmt) bool {
	for i := range w.visited {
		if w.visited[i] == statement {
			return true
		}
	}
	return false
}

func hasPhysicalDependency(dependencies []physicalDependency, name string) bool {
	for i := range dependencies {
		if dependencies[i].name == name {
			return true
		}
	}
	return false
}

func selectContainsJoin(statement *sqlast.SelectStmt) bool {
	if statement == nil {
		return false
	}
	if statement.Set != nil {
		return setContainsJoin(statement.Set.Root)
	}
	if len(statement.From) > 1 {
		return true
	}
	if statement.With != nil {
		for i := range statement.With.CTEs {
			definition := &statement.With.CTEs[i]
			if definition.Query != nil && selectContainsJoin(definition.Query) {
				return true
			}
		}
	}
	for i := range statement.From {
		relation := &statement.From[i]
		if relation.Kind == sqlast.RelationDerived &&
			relation.Query != nil && selectContainsJoin(relation.Query) {
			return true
		}
	}
	return exprContainsJoin(statement.Where) || exprContainsJoin(statement.Having)
}

func setContainsJoin(expression *sqlast.SetExpr) bool {
	if expression == nil {
		return false
	}
	switch expression.Kind {
	case sqlast.SetSelectExpr:
		return selectContainsJoin(expression.Select)
	case sqlast.SetValuesExpr:
		return false
	case sqlast.SetTableExpr:
		return selectContainsJoin(expression.Select)
	case sqlast.SetBinaryExpr:
		return setContainsJoin(expression.Left) || setContainsJoin(expression.Right)
	case sqlast.SetGroupExpr:
		return setContainsJoin(expression.Child)
	default:
		return false
	}
}

func exprContainsJoin(e *sqlast.Expr) bool {
	if e == nil {
		return false
	}
	if e.Subquery != nil && selectContainsJoin(e.Subquery) {
		return true
	}
	for _, kid := range e.Kids {
		if exprContainsJoin(kid) {
			return true
		}
	}
	return false
}

// joinTableNames remains as a test/debug compatibility helper. Execution uses
// physicalDependency directly so positions are never discarded.
func joinTableNames(statement *sqlast.SelectStmt) []string {
	dependencies := selectPhysicalDependencies(statement)
	names := make([]string, len(dependencies))
	for i := range dependencies {
		names[i] = dependencies[i].name
	}
	return names
}

// Memory tables have exact row counts even without ANALYZE. Supplying
// them lets the planner promote WHERE equalities in a comma join to hash
// keys before any intermediate rows are built.
func (c *conn) tempJoinStats(name string) (planner.JoinTableStats, bool) {
	t := c.lookupTempTable(name)
	if t == nil {
		return planner.JoinTableStats{}, false
	}
	return planner.JoinTableStats{RowCount: uint64(t.rows.count)}, true
}

// optimizeMutationJoins plans the joins that select a mutation's rows like
// those of a SELECT. Without it, UPDATE ... FROM compares every pair of rows.
func (c *conn) optimizeMutationJoins(ctx context.Context, mutation *query.DMLStatement) error {
	for _, s := range [...]*query.Statement{mutation.JoinFilter(), mutation.InsertSource()} {
		if s == nil || !s.RequiresCatalog() {
			continue
		}
		var err error
		if c.db != nil {
			err = c.optimizePreparedJoins(ctx, s)
		} else {
			err = s.OptimizeJoins(c.tempJoinStats)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// optimizePreparedJoins wires persisted ANALYZE HLL/min-max statistics (or
// exact table row-count fallbacks when ANALYZE has not run) into
// statement's cost-based join order and build-side selection.
func (c *conn) optimizePreparedJoins(
	ctx context.Context,
	statement *query.Statement,
) error {
	if c == nil || c.db == nil || statement == nil {
		return nil
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.RUnlock()
	if c.db.closed {
		return nil
	}
	if err := statement.OptimizeJoins(func(tableName string) (planner.JoinTableStats, bool) {
		var t *table
		if c.tx != nil {
			if layout, exists := c.tx.tableLayoutAtBegin(tableName); exists {
				t = layout.incarnation
			}
		}
		if t == nil {
			t = c.db.tables[tableName]
		}
		if t == nil {
			return planner.JoinTableStats{}, false
		}
		if t.meta != nil && t.meta.Stats != nil {
			st := t.meta.Stats
			rows := st.RowCount
			if rows == 0 && t.collection != nil {
				rows = t.collection.Len()
			}
			out := planner.JoinTableStats{
				RowCount: rows,
				Analyzed: true,
			}
			if len(st.Columns) != 0 {
				out.Columns = make([]planner.JoinColumnStats, len(st.Columns))
				for i := range st.Columns {
					cs := st.Columns[i]
					out.Columns[i] = planner.JoinColumnStats{
						Name:             cs.Name,
						NullCount:        cs.NullCount,
						NonNullCount:     cs.NonNullCount,
						DistinctEstimate: cs.DistinctEstimate,
						MinJSON:          cs.MinJSON,
						MaxJSON:          cs.MaxJSON,
					}
				}
			}
			return out, true
		}
		if t.collection != nil {
			return planner.JoinTableStats{
				RowCount: t.collection.Len(),
				Analyzed: false,
			}, true
		}
		return planner.JoinTableStats{}, false
	}); err != nil {
		return err
	}
	return statement.ConfigureJoinIndexes(func(tableName string) (query.JoinTableIndexMeta, bool) {
		var t *table
		if c.tx != nil {
			if layout, exists := c.tx.tableLayoutAtBegin(tableName); exists {
				t = layout.incarnation
			}
		}
		if t == nil {
			t = c.db.tables[tableName]
		}
		if t == nil || t.isColumnar() || t.meta == nil {
			return query.JoinTableIndexMeta{}, false
		}
		var rows uint64
		if t.collection != nil {
			rows = t.collection.Len()
		} else if t.meta.Stats != nil {
			rows = t.meta.Stats.RowCount
		}
		indexes := make([]query.JoinIndexInfo, 0, 1+len(t.meta.Indexes))
		pkCols := tablePrimaryKeyPointers(t.meta)
		if len(pkCols) > 0 && len(pkCols) <= store.MaxIndexColumns {
			var info query.JoinIndexInfo
			info.Primary = true
			info.Unique = true
			info.ColumnCount = uint8(len(pkCols))
			for i, col := range pkCols {
				info.Columns[i] = col
			}
			indexes = append(indexes, info)
		}
		for i := range t.meta.Indexes {
			idx := &t.meta.Indexes[i]
			if idx.Method != "" || len(idx.Paths) == 0 || len(idx.Paths) > store.MaxIndexColumns {
				continue
			}
			var info query.JoinIndexInfo
			info.Name = idx.Name
			info.Unique = idx.Unique
			info.ColumnCount = uint8(len(idx.Paths))
			info.Prefixable = true
			for k, p := range idx.Paths {
				info.Columns[k] = p
			}
			indexes = append(indexes, info)
		}
		return query.JoinTableIndexMeta{
			Indexes:        indexes,
			RowCount:       rows,
			EstimatedBytes: estimateTableMaterializedBytes(t, rows),
		}, true
	})
}

func estimateTableMaterializedBytes(t *table, rows uint64) int64 {
	estBytes := int64(rows) * joinMaterializationRowBytes
	if t != nil && t.collection != nil && rows >= 256 {
		// Use the O(1) PhysicalHighWaterBytes read instead of Table.Stats()
		// which acquires the exclusive writer lock and walks PageCache.Stats().
		hw := t.collection.PhysicalHighWaterBytes()
		const fixedOverhead = uint64(2 << 20)
		if hw > fixedOverhead {
			if dataEst := int64(hw-fixedOverhead) * 8; dataEst > estBytes {
				estBytes = dataEst
			}
		}
	}
	return estBytes
}

func copyTablePrimaryKeyPointers(meta *tableMeta, dst *[store.MaxIndexColumns]string) uint8 {
	if meta == nil {
		return 0
	}
	if len(meta.PrimaryKeys) > 1 {
		if len(meta.PrimaryKeys) > store.MaxIndexColumns {
			return 0
		}
		for i, col := range meta.PrimaryKeys {
			dst[i] = col
		}
		return uint8(len(meta.PrimaryKeys))
	}
	if meta.PrimaryKey != "" {
		dst[0] = meta.PrimaryKey
		return 1
	}
	return 0
}

// driverJoinIndexSource is a connection-owned, zero-alloc IndexedJoinSource and
// JoinTableSourceProvider bound to one coherent pinned durable catalog or
// transaction cut for the duration of a single SQL join execution.
type driverJoinIndexSource struct {
	catalog *durable.DatabaseSnapshot
	tx      *tx
	probers []*driverDurableJoinProber
	count   int
}

var (
	_ query.IndexedJoinSource       = (*driverJoinIndexSource)(nil)
	_ query.JoinTableSourceProvider = (*driverJoinIndexSource)(nil)
)

func (c *conn) ensureJoinIndexSource() *driverJoinIndexSource {
	if c.joinIndexSource == nil {
		c.joinIndexSource = new(driverJoinIndexSource)
	}
	return c.joinIndexSource
}

// prepareJoinIndexSourceMetaLocked records immutable per-table primary-key and
// size metadata while c.db.mu is already held for reading, before capturing the
// coherent durable snapshot cut. Warm reuse performs zero heap allocations.
func (c *conn) prepareJoinIndexSourceMetaLocked(dependencies []physicalDependency) {
	src := c.ensureJoinIndexSource()
	src.catalog = nil
	src.tx = nil
	need := len(dependencies)
	for len(src.probers) < need {
		p := new(driverDurableJoinProber)
		p.visitDocFn = p.visitDoc
		p.visitTxDocFn = p.visitTxDoc
		p.visitProjBatchFn = p.visitProjBatch
		p.visitProjRawFn = p.visitProjRaw
		src.probers = append(src.probers, p)
	}
	src.count = 0
	for i := range dependencies {
		name := dependencies[i].name
		t, ok := c.db.tables[name]
		if !ok || t == nil || t.meta == nil {
			continue
		}
		p := src.probers[src.count]
		p.resetBinding()
		p.name = name
		p.columnar = t.isColumnar()
		p.primaryCount = copyTablePrimaryKeyPointers(t.meta, &p.primaryCols)
		if limits, err := tableMutationLimits(t); err == nil {
			p.maxKeyBytes = limits.MaxKeyBytes
		}
		var rows uint64
		if t.collection != nil {
			rows = t.collection.Len()
		}
		p.estBytes = estimateTableMaterializedBytes(t, rows)
		src.count++
	}
}

// bindDurableJoinIndexSource attaches the pinned durable catalog snapshots to
// the pre-registered table probers. Every probe reads exclusively from catalog.
func (c *conn) bindDurableJoinIndexSource(catalog *durable.DatabaseSnapshot) *driverJoinIndexSource {
	src := c.ensureJoinIndexSource()
	src.catalog = catalog
	src.tx = nil
	for i := 0; i < src.count; i++ {
		p := src.probers[i]
		snap, ok := catalog.Table(p.name)
		if !ok {
			p.snapshot = nil
			p.indexSession.Reset(nil)
			p.indexes = p.indexes[:0]
			continue
		}
		p.snapshot = snap
		p.indexSession.Reset(snap)
		if snap != nil {
			p.indexes = snap.AppendIndexes(p.indexes[:0])
		} else {
			p.indexes = p.indexes[:0]
		}
	}
	return src
}

// bindTransactionJoinIndexSource binds the probers directly to transaction's
// coherent pinned snapshots and staged write overlays (preserving exact MVCC
// isolation and read-your-writes without full-table heap materialization).
func (c *conn) bindTransactionJoinIndexSource(
	transaction *tx,
	dependencies []physicalDependency,
) *driverJoinIndexSource {
	src := c.ensureJoinIndexSource()
	src.catalog = nil
	src.tx = transaction
	need := len(dependencies)
	for len(src.probers) < need {
		p := new(driverDurableJoinProber)
		p.visitDocFn = p.visitDoc
		p.visitTxDocFn = p.visitTxDoc
		p.visitProjBatchFn = p.visitProjBatch
		p.visitProjRawFn = p.visitProjRaw
		src.probers = append(src.probers, p)
	}
	src.count = 0
	for i := range dependencies {
		name := dependencies[i].name
		state, ok := transaction.tables[name]
		if !ok || state == nil || state.incarnation == nil || state.incarnation.meta == nil {
			continue
		}
		p := src.probers[src.count]
		p.resetBinding()
		p.name = name
		p.columnar = state.incarnation.isColumnar()
		p.txState = state
		p.snapshot = state.snapshot
		p.maxKeyBytes = state.limits.MaxKeyBytes
		p.primaryCount = copyTablePrimaryKeyPointers(state.incarnation.meta, &p.primaryCols)
		var rows uint64
		if state.snapshot != nil && !state.truncated {
			rows = state.snapshot.Len()
		}
		p.estBytes = estimateTableMaterializedBytes(state.incarnation, rows)
		if !state.truncated && state.snapshot != nil {
			p.indexSession.Reset(state.snapshot)
			p.indexes = state.snapshot.AppendIndexes(p.indexes[:0])
		}
		src.count++
	}
	return src
}

func (c *conn) unbindJoinIndexSource() {
	if c == nil || c.joinIndexSource == nil {
		return
	}
	src := c.joinIndexSource
	src.catalog = nil
	src.tx = nil
	for i := 0; i < src.count; i++ {
		src.probers[i].resetBinding()
	}
	src.count = 0
}

func (c *conn) releaseJoinIndexSource() {
	if c == nil || c.joinIndexSource == nil {
		return
	}
	src := c.joinIndexSource
	for i := range src.probers {
		src.probers[i].release()
	}
	src.probers = nil
	src.count = 0
	src.catalog = nil
	src.tx = nil
	c.joinIndexSource = nil
}

func (s *driverJoinIndexSource) JoinProber(tableName string) (query.JoinKeyProber, bool) {
	for i := 0; i < s.count; i++ {
		if s.probers[i].name == tableName {
			if s.probers[i].columnar {
				return nil, false
			}
			return s.probers[i], true
		}
	}
	return nil, false
}

func (s *driverJoinIndexSource) TableSource(tableName string) (query.Source, error) {
	if s.tx != nil {
		return s.tx.querySource(tableName)
	}
	if s.catalog != nil {
		return query.FromFileDatabase(*s.catalog, tableName), nil
	}
	return query.Source{}, fmt.Errorf("%w: %q is absent from the join source", ErrTableNotFound, tableName)
}

type driverDurableJoinProber struct {
	name             string
	primaryCols      [store.MaxIndexColumns]string
	primaryCount     uint8
	maxKeyBytes      int
	estBytes         int64
	columnar         bool
	snapshot         *durable.Snapshot
	txState          *txTable
	indexSession     durable.IndexSession
	indexes          []store.IndexInfo
	masks            []store.Mask
	keyBuf           []byte
	needleText       []byte
	entries          [store.MaxIndexColumns]vibejson.IndexEntry
	needles          [store.MaxIndexColumns]vibejson.Index
	scanScratch      []byte
	curDst           *query.JoinProbeResult
	visitDocFn       func(key, value []byte) error
	visitTxDocFn     func(key, value []byte) error
	batchProbe       durable.BatchProbeScratch
	batchSession     durable.BatchProbeSession
	batchActive      bool
	projVals         [query.MaxProjectedJoinFields]durable.PointFieldValue
	manyKeys         []byte
	manyEnds         []int
	manyVals         []durable.PointFieldValue
	manyText         []byte
	prefixBitset     durable.ExactPrefixBitsetScratch
	curRecv          query.IndexMaskBatchReceiver
	visitProjBatchFn func(sc *storeio.MaskProjectScratch) error
	visitProjRawFn   func(key, value []byte) error
	vrtBuf           []byte
}

func (p *driverDurableJoinProber) visitProjBatch(sc *storeio.MaskProjectScratch) error {
	return p.curRecv.OnIndexProjectedBatch(sc)
}

func (p *driverDurableJoinProber) visitProjRaw(_, value []byte) error {
	if p.snapshot != nil && durable.IsTypedTuple(value) {
		if vrt := p.snapshot.TypedTupleSchema(); vrt != nil {
			var err error
			p.vrtBuf, err = durable.AppendVRT1AsCanonicalJSON(p.vrtBuf[:0], vrt, value)
			if err != nil {
				return err
			}
			value = p.vrtBuf
		}
	}
	return p.curRecv.OnIndexProjectedRaw(value)
}

func (p *driverDurableJoinProber) resetBinding() {
	p.EndPrimaryBatch()
	p.name = ""
	p.primaryCount = 0
	p.maxKeyBytes = 0
	p.estBytes = 0
	p.columnar = false
	p.snapshot = nil
	p.txState = nil
	p.indexSession.Reset(nil)
	p.indexes = p.indexes[:0]
	p.curDst = nil
	p.curRecv = nil
}

func (p *driverDurableJoinProber) release() {
	p.resetBinding()
	p.indexSession.Release()
	p.indexes = nil
	p.masks = nil
	p.keyBuf = nil
	p.needleText = nil
	p.scanScratch = nil
}

func (p *driverDurableJoinProber) visitDoc(_, value []byte) error {
	if p.snapshot != nil && durable.IsTypedTuple(value) {
		if vrt := p.snapshot.TypedTupleSchema(); vrt != nil {
			var err error
			p.vrtBuf, err = durable.AppendVRT1AsCanonicalJSON(p.vrtBuf[:0], vrt, value)
			if err != nil {
				return err
			}
			value = p.vrtBuf
		}
	}
	p.curDst.AppendDocument(value)
	return nil
}

func (p *driverDurableJoinProber) visitTxDoc(key, value []byte) error {
	if shadowed := p.txState.writes.has(byteview.String(key)); shadowed {
		return nil
	}
	if !p.txState.Keep(key) {
		return nil
	}
	if p.txState.snapshot != nil && durable.IsTypedTuple(value) {
		if vrt := p.txState.snapshot.TypedTupleSchema(); vrt != nil {
			var err error
			p.vrtBuf, err = durable.AppendVRT1AsCanonicalJSON(p.vrtBuf[:0], vrt, value)
			if err != nil {
				return err
			}
			value = p.vrtBuf
		}
	}
	p.curDst.AppendDocument(value)
	return nil
}

func (p *driverDurableJoinProber) TableName() string { return p.name }

func (p *driverDurableJoinProber) RowCount() uint64 {
	if p.txState != nil {
		if p.txState.truncated {
			var live uint64
			for wi := range p.txState.writes.count() {
				if _, m := p.txState.writes.at(wi); !m.remove {
					live++
				}
			}
			return live
		}
		var base uint64
		if p.txState.snapshot != nil {
			base = p.txState.snapshot.Len()
		}
		if delta := p.txState.LenDelta(); delta >= 0 {
			return base + uint64(delta)
		} else if uint64(-delta) >= base {
			return 0
		} else {
			return base - uint64(-delta)
		}
	}
	if p.snapshot == nil {
		return 0
	}
	return p.snapshot.Len()
}

func (p *driverDurableJoinProber) EstimatedBytes() int64 { return p.estBytes }

func (p *driverDurableJoinProber) ExactPrimaryKeyMatch() bool { return true }

func (p *driverDurableJoinProber) BeginPrimaryBatch() {
	if p.txState != nil || p.snapshot == nil || p.columnar || p.primaryCount == 0 {
		p.batchActive = false
		return
	}
	p.batchSession = p.snapshot.BeginBatchProbe(&p.batchProbe)
	p.batchActive = true
}

func (p *driverDurableJoinProber) EndPrimaryBatch() {
	if p.batchActive {
		p.batchSession.End()
		p.batchActive = false
	}
}

func (p *driverDurableJoinProber) ProbePrimaryBatchInto(
	keys []query.JoinKeyValue,
	dst *query.JoinProbeResult,
) (bool, error) {
	if !p.batchActive || p.txState != nil || p.columnar || p.primaryCount == 0 || len(keys) != int(p.primaryCount) {
		return p.ProbePrimaryInto(keys, dst)
	}
	maxBytes := p.maxKeyBytes
	if maxBytes <= 0 {
		maxBytes = int(^uint(0) >> 1)
	}
	p.keyBuf = p.keyBuf[:0]
	for i := range keys {
		var ok bool
		p.keyBuf, ok = appendJoinKeyOrdered(p.keyBuf, keys[i], maxBytes-len(p.keyBuf))
		if !ok {
			return false, nil
		}
	}
	start := len(dst.Data)
	data, found, err := p.batchSession.ProbeDocument(p.keyBuf, dst.Data)
	if err != nil || !found {
		dst.Data = data[:start]
		return false, err
	}
	dst.Data = data
	dst.Ends = append(dst.Ends, len(dst.Data))
	return true, nil
}

func (p *driverDurableJoinProber) ProbePrimaryProjectedBatch(
	keys []query.JoinKeyValue,
	projKeys []string,
	dst []query.JoinProjectedValue,
) (found, projected bool, err error) {
	if !p.batchActive || p.txState != nil || p.columnar || p.primaryCount == 0 ||
		len(keys) != int(p.primaryCount) || len(projKeys) == 0 ||
		len(projKeys) > query.MaxProjectedJoinFields || len(dst) < len(projKeys) {
		return false, false, nil
	}
	maxBytes := p.maxKeyBytes
	if maxBytes <= 0 {
		maxBytes = int(^uint(0) >> 1)
	}
	p.keyBuf = p.keyBuf[:0]
	for i := range keys {
		var ok bool
		p.keyBuf, ok = appendJoinKeyOrdered(p.keyBuf, keys[i], maxBytes-len(p.keyBuf))
		if !ok {
			return false, false, nil
		}
	}
	n := len(projKeys)
	if p.snapshot != nil {
		if vrt := p.snapshot.TypedTupleSchema(); vrt != nil {
			raw, ok, rerr := p.batchSession.ProbeDocument(p.keyBuf, p.vrtBuf[:0])
			if rerr != nil {
				return false, false, rerr
			}
			p.vrtBuf = raw
			if !ok {
				return false, true, nil
			}
			if !durable.IsTypedTuple(raw) {
				return false, false, nil
			}
			for i := 0; i < n; i++ {
				colIdx := vrt.ColumnIndex(projKeys[i])
				if colIdx < 0 {
					dst[i] = query.JoinProjectedValue{Missing: true}
					continue
				}
				kind, kerr := vrt.ColumnKind(colIdx)
				if kerr != nil {
					return false, false, nil
				}
				switch kind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					v, isNull, err := durable.ReadTypedInt64(vrt, raw, colIdx)
					if err != nil {
						return false, false, nil
					}
					if isNull {
						dst[i] = query.JoinProjectedValue{Kind: query.TypeNull}
					} else {
						dst[i] = query.JoinProjectedValue{Kind: query.TypeNumber, Int64: v}
					}
				case durable.TypedColBool:
					b, isNull, err := durable.ReadTypedBool(vrt, raw, colIdx)
					if err != nil {
						return false, false, nil
					}
					if isNull {
						dst[i] = query.JoinProjectedValue{Kind: query.TypeNull}
					} else {
						dst[i] = query.JoinProjectedValue{Kind: query.TypeBool, Bool: b}
					}
				case durable.TypedColText:
					t, isNull, err := durable.ReadTypedText(vrt, raw, colIdx)
					if err != nil {
						return false, false, nil
					}
					if isNull {
						dst[i] = query.JoinProjectedValue{Kind: query.TypeNull}
					} else {
						dst[i] = query.JoinProjectedValue{Kind: query.TypeString, Text: t}
					}
				default:
					return false, false, nil
				}
			}
			return true, true, nil
		}
	}
	found, projected, err = p.batchSession.ProbeProjected(p.keyBuf, projKeys, p.projVals[:n])
	if err != nil || !projected || !found {
		return found, projected, err
	}
	return true, joinProjectedValues(dst, p.projVals[:n]), nil
}

// joinProjectedValues reports false when a value is not a scalar.
func joinProjectedValues(dst []query.JoinProjectedValue, values []durable.PointFieldValue) bool {
	for i := range values {
		v := &values[i]
		switch v.Kind {
		case durable.PointFieldMissing:
			dst[i] = query.JoinProjectedValue{Missing: true}
		case durable.PointFieldNull:
			dst[i] = query.JoinProjectedValue{Kind: query.TypeNull}
		case durable.PointFieldBool:
			dst[i] = query.JoinProjectedValue{Kind: query.TypeBool, Bool: v.BoolVal}
		case durable.PointFieldInt64:
			dst[i] = query.JoinProjectedValue{Kind: query.TypeNumber, Int64: v.IntVal}
		case durable.PointFieldString:
			dst[i] = query.JoinProjectedValue{Kind: query.TypeString, Text: v.Text}
		default:
			return false
		}
	}
	return true
}

// ProbePrimaryProjectedMany implements [query.BatchJoinKeyProber].
func (p *driverDurableJoinProber) ProbePrimaryProjectedMany(
	keys []query.JoinKeyValue, projKeys []string,
	dst []query.JoinProjectedValue, found []bool,
) (bool, error) {
	arity, fields := int(p.primaryCount), len(projKeys)
	if !p.batchActive || p.txState != nil || p.columnar || arity == 0 ||
		fields == 0 || fields > query.MaxProjectedJoinFields {
		return false, nil
	}
	if p.snapshot.TypedTupleSchema() != nil {
		p.manyText = p.manyText[:0]
		for i := range len(keys) / arity {
			values := dst[i*fields : (i+1)*fields]
			ok, projected, err := p.ProbePrimaryProjectedBatch(keys[i*arity:(i+1)*arity], projKeys, values)
			if err != nil || !projected {
				return false, err
			}
			found[i] = ok
			for f := range values {
				if ok && len(values[f].Text) != 0 {
					from := len(p.manyText)
					p.manyText = append(p.manyText, values[f].Text...)
					values[f].Text = p.manyText[from:len(p.manyText):len(p.manyText)]
				}
			}
		}
		return true, nil
	}
	maxBytes := p.maxKeyBytes
	if maxBytes <= 0 {
		maxBytes = int(^uint(0) >> 1)
	}
	p.manyKeys, p.manyEnds = p.manyKeys[:0], p.manyEnds[:0]
	var ends [store.MaxIndexColumns]int // of the previous key's columns, from its start
	previous := 0
	for i := range len(keys) / arity {
		start := len(p.manyKeys)
		row := keys[i*arity : (i+1)*arity]
		same := 0
		if i != 0 {
			for same < arity && sameJoinKey(&row[same], &keys[(i-1)*arity+same]) {
				same++
			}
			if same != 0 {
				p.manyKeys = append(p.manyKeys, p.manyKeys[previous:previous+ends[same-1]]...)
			}
		}
		previous = start
		for c := same; c < arity; c++ {
			key := row[c]
			var ok bool
			if p.manyKeys, ok = appendJoinKeyOrdered(p.manyKeys, key, maxBytes-(len(p.manyKeys)-start)); !ok {
				return false, nil
			}
			ends[c] = len(p.manyKeys) - start
		}
		p.manyEnds = append(p.manyEnds, len(p.manyKeys))
	}
	rows := len(p.manyEnds)
	p.manyVals = slices.Grow(p.manyVals[:0], rows*fields)[:rows*fields]
	projected, err := p.batchSession.ProbeProjectedMany(p.manyKeys, p.manyEnds, projKeys, p.manyVals, found)
	if err != nil || !projected {
		return false, err
	}
	for i := range rows {
		if found[i] && !joinProjectedValues(dst[i*fields:], p.manyVals[i*fields:(i+1)*fields]) {
			return false, nil
		}
	}
	return true, nil
}

func (p *driverDurableJoinProber) AppendJoinIndexes(dst []query.JoinIndexInfo) []query.JoinIndexInfo {
	if p.columnar {
		return dst
	}
	if p.primaryCount > 0 {
		dst = append(dst, query.JoinIndexInfo{
			Primary:     true,
			Unique:      true,
			Columns:     p.primaryCols,
			ColumnCount: p.primaryCount,
			Prefixable:  false,
		})
	}
	for i := range p.indexes {
		info := &p.indexes[i]
		if info.Kind != store.IndexExact || info.State != store.IndexReady || info.ColumnCount == 0 {
			continue
		}
		dst = append(dst, query.JoinIndexInfo{
			Name:        info.Name,
			Primary:     false,
			Unique:      info.Unique,
			Columns:     info.Columns,
			ColumnCount: info.ColumnCount,
			Prefixable:  true,
		})
	}
	return dst
}

func (p *driverDurableJoinProber) ProbePrimaryInto(
	keys []query.JoinKeyValue,
	dst *query.JoinProbeResult,
) (bool, error) {
	if p.columnar || p.primaryCount == 0 || len(keys) != int(p.primaryCount) {
		return false, nil
	}
	maxBytes := p.maxKeyBytes
	if maxBytes <= 0 {
		maxBytes = int(^uint(0) >> 1)
	}
	p.keyBuf = p.keyBuf[:0]
	for i := range keys {
		var ok bool
		p.keyBuf, ok = appendJoinKeyOrdered(p.keyBuf, keys[i], maxBytes-len(p.keyBuf))
		if !ok {
			return false, nil
		}
	}
	if p.txState != nil {
		if !p.txState.Keep(p.keyBuf) {
			return false, nil
		}
		if mut, shadowed := p.txState.writes.get(byteview.String(p.keyBuf)); shadowed {
			if mut.remove {
				return false, nil
			}
			dst.AppendDocument(mut.document())
			return true, nil
		}
		if p.txState.truncated || p.txState.snapshot == nil {
			return false, nil
		}
		start := len(dst.Data)
		data, found, err := p.txState.snapshot.AppendDocument(dst.Data, p.keyBuf)
		if err != nil || !found {
			dst.Data = data[:start]
			return false, err
		}
		dst.Data = data
		dst.Ends = append(dst.Ends, len(dst.Data))
		return true, nil
	}
	if p.snapshot == nil {
		return false, nil
	}
	start := len(dst.Data)
	data, found, err := p.snapshot.AppendDocument(dst.Data, p.keyBuf)
	if err != nil || !found {
		dst.Data = data[:start]
		return false, err
	}
	dst.Data = data
	dst.Ends = append(dst.Ends, len(dst.Data))
	return true, nil
}

func (p *driverDurableJoinProber) buildNeedles(keys []query.JoinKeyValue) (int, bool) {
	if len(keys) == 0 || len(keys) > store.MaxIndexColumns {
		return 0, false
	}
	p.needleText = p.needleText[:0]
	var starts, ends [store.MaxIndexColumns]int
	for i, k := range keys {
		starts[i] = len(p.needleText)
		switch k.Kind {
		case query.TypeBool:
			if k.Bool {
				p.needleText = append(p.needleText, "true"...)
			} else {
				p.needleText = append(p.needleText, "false"...)
			}
		case query.TypeNumber:
			if k.IsInt {
				p.needleText = strconv.AppendInt(p.needleText, k.Int64, 10)
			} else if len(k.Number) > 0 {
				p.needleText = append(p.needleText, k.Number...)
			} else {
				return 0, false
			}
		case query.TypeString:
			p.needleText = appendDriverJSONString(p.needleText, k.String)
		default:
			return 0, false
		}
		ends[i] = len(p.needleText)
	}
	for i := range keys {
		src := p.needleText[starts[i]:ends[i]:ends[i]]
		idx, err := vibejson.BuildIndex(src, p.entries[i:i+1:i+1])
		if err != nil {
			return 0, false
		}
		p.needles[i] = idx
	}
	return len(keys), true
}

func (p *driverDurableJoinProber) ProbeIndexInto(
	indexName string,
	keys []query.JoinKeyValue,
	dst *query.JoinProbeResult,
) error {
	if p.columnar {
		return nil
	}
	n, ok := p.buildNeedles(keys)
	if !ok {
		return nil
	}
	if p.txState != nil {
		if !p.txState.truncated && p.txState.snapshot != nil {
			if err := p.probeSnapshotIndex(p.txState.snapshot, indexName, n, dst, p.visitTxDocFn); err != nil {
				return err
			}
		}
		for wi := range p.txState.writes.count() {
			_, mut := p.txState.writes.at(wi)
			if mut.remove {
				continue
			}
			dst.AppendDocument(mut.document())
		}
		return nil
	}
	if p.snapshot == nil {
		return nil
	}
	return p.probeSnapshotIndex(p.snapshot, indexName, n, dst, p.visitDocFn)
}

func (p *driverDurableJoinProber) probeSnapshotIndex(
	snap *durable.Snapshot,
	indexName string,
	arity int,
	dst *query.JoinProbeResult,
	visit func(key, value []byte) error,
) error {
	colCount := 0
	for i := range p.indexes {
		if p.indexes[i].Name == indexName {
			colCount = int(p.indexes[i].ColumnCount)
			break
		}
	}
	if colCount == 0 {
		return fmt.Errorf("vibedb: join index %q not found on %q", indexName, p.name)
	}
	var err error
	if arity == colCount {
		p.masks, err = p.indexSession.AppendIndexCandidateMasks(p.masks[:0], indexName, p.needles[:arity]...)
		if err != nil {
			return err
		}
	} else {
		var bounded bool
		p.masks, bounded, err = snap.AppendIndexPrefixCandidateMasksUnboundedInto(p.masks[:0], &p.prefixBitset, indexName, p.needles[:arity]...)
		if err != nil {
			return err
		}
		if !bounded {
			p.curDst = dst
			p.scanScratch, err = snap.RangeRawBuffer(p.scanScratch[:0], visit)
			p.curDst = nil
			return err
		}
	}
	if len(p.masks) == 0 {
		return nil
	}
	p.curDst = dst
	p.scanScratch, err = snap.RangeMasksRawBuffer(p.masks, p.scanScratch[:0], visit)
	p.curDst = nil
	return err
}

func (p *driverDurableJoinProber) ProbeIndexProjectedInto(
	indexName string,
	keys []query.JoinKeyValue,
	projKeys []string,
	sc *storeio.MaskProjectScratch,
	recv query.IndexMaskBatchReceiver,
) error {
	if p.columnar || p.txState != nil || p.snapshot == nil || p.snapshot.TypedTupleSchema() != nil || len(projKeys) == 0 || sc == nil || recv == nil {
		// Fall back cleanly to raw document delivery (preserving tx MVCC overlays).
		var rawBuf query.JoinProbeResult
		if err := p.ProbeIndexInto(indexName, keys, &rawBuf); err != nil {
			return err
		}
		for i := 0; i < rawBuf.Count(); i++ {
			if err := recv.OnIndexProjectedRaw(rawBuf.Document(i)); err != nil {
				return err
			}
		}
		return nil
	}
	n, ok := p.buildNeedles(keys)
	if !ok {
		return nil
	}
	colCount := 0
	for i := range p.indexes {
		if p.indexes[i].Name == indexName {
			colCount = int(p.indexes[i].ColumnCount)
			break
		}
	}
	if colCount == 0 {
		return fmt.Errorf("vibedb: join index %q not found on %q", indexName, p.name)
	}
	var err error
	if n == colCount {
		p.masks, err = p.indexSession.AppendIndexCandidateMasks(p.masks[:0], indexName, p.needles[:n]...)
		if err != nil {
			return err
		}
	} else {
		var bounded bool
		p.masks, bounded, err = p.snapshot.AppendIndexPrefixCandidateMasksUnboundedInto(p.masks[:0], &p.prefixBitset, indexName, p.needles[:n]...)
		if err != nil {
			return err
		}
		if !bounded {
			p.curRecv = recv
			p.scanScratch, err = p.snapshot.RangeRawBuffer(p.scanScratch[:0], p.visitProjRawFn)
			p.curRecv = nil
			return err
		}
	}
	if len(p.masks) == 0 {
		return nil
	}
	p.curRecv = recv
	p.scanScratch, err = p.snapshot.VisitMasksProjectedBounds(
		p.masks, projKeys, nil, nil, false, false, sc, p.scanScratch[:0],
		p.visitProjBatchFn, p.visitProjRawFn,
	)
	p.curRecv = nil
	return err
}

// sameJoinKey reports whether two keys have the same encoding. It may miss
// some that do.
func sameJoinKey(a, b *query.JoinKeyValue) bool {
	if a.Kind != b.Kind {
		return false
	}
	switch a.Kind {
	case query.TypeNumber:
		return a.IsInt && b.IsInt && a.Int64 == b.Int64
	case query.TypeString:
		return a.String == b.String
	}
	return false
}

func appendJoinKeyOrdered(dst []byte, k query.JoinKeyValue, remaining int) ([]byte, bool) {
	if remaining <= 0 {
		return dst, false
	}
	switch k.Kind {
	case query.TypeBool:
		out, ok := orderedkey.AppendBool(dst, k.Bool, orderedkey.Ascending)
		return out, ok
	case query.TypeString:
		// Each byte expands to at most 2 bytes plus 3 bytes of tag/terminator.
		// Pre-check exact size only when the worst-case bound could exceed remaining.
		if remaining < 3 || len(k.String) > (remaining-3)/2 {
			size, ok := orderedkey.StringEncodedSize(byteview.Bytes(k.String))
			if !ok || size > remaining {
				return dst, false
			}
		}
		return orderedkey.AppendStringString(dst, k.String, orderedkey.Ascending)
	case query.TypeNumber:
		if k.IsInt {
			if remaining >= 15 {
				return orderedkey.AppendInt64Ascending(dst, k.Int64), true
			}
			var encBuf [16]byte
			enc := orderedkey.AppendInt64Ascending(encBuf[:0], k.Int64)
			if len(enc) > remaining {
				return dst, false
			}
			return append(dst, enc...), true
		}
		num := k.Number
		size, ok := orderedkey.NumberEncodedSize(num)
		if !ok || size > remaining {
			return dst, false
		}
		return orderedkey.AppendNumber(dst, num, orderedkey.Ascending)
	default:
		return dst, false
	}
}

func appendDriverJSONString(dst []byte, s string) []byte {
	const hex = "0123456789abcdef"
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b >= 0x20 && b != '"' && b != '\\' {
			continue
		}
		if i > start {
			dst = append(dst, s[start:i]...)
		}
		switch b {
		case '"', '\\':
			dst = append(dst, '\\', b)
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			dst = append(dst, '\\', 'u', '0', '0', hex[b>>4], hex[b&0x0f])
		}
		start = i + 1
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	return append(dst, '"')
}

// txCleanDurableCatalogEligible reports whether a prepared statement inside an
// open transaction can execute directly against a generation-verified
// durable.DatabaseSnapshot (preserving all durable B-tree, GIN, and full-text
// indexes) because every referenced physical table is a clean, non-columnar,
// full-ownership snapshot with zero uncommitted writes and no pending tx DDL.
func (s *stmt) txCleanDurableCatalogEligible() bool {
	if s == nil || s.conn == nil || s.conn.tx == nil || s.conn.db == nil || s.query == nil {
		return false
	}
	if len(s.dependencies) == 0 || !s.usesDirectDurableCatalog() || s.conn.tx.ddl != nil {
		return false
	}
	if driving := s.query.Table(); driving != "" && !hasPhysicalDependency(s.dependencies, driving) {
		return false
	}
	for _, dep := range s.dependencies {
		st, ok := s.conn.tx.tables[dep.name]
		if !ok || st == nil || st.incarnation == nil || st.incarnation.isColumnar() {
			return false
		}
		if st.snapshot == nil || st.truncated || st.pointBacked || st.writes.count() != 0 {
			return false
		}
		if st.readCut != nil && !st.readCut.FullOwnership() {
			return false
		}
		if st.incarnation.collection == nil {
			return false
		}
	}
	return true
}

// txIncarnationsMatchLocked reports whether every physical dependency in the
// live catalog still refers to the exact table incarnation pinned by the open
// transaction. Caller must hold s.conn.db.mu for reading.
func (s *stmt) txIncarnationsMatchLocked() bool {
	if s.conn.db.closed {
		return false
	}
	for _, dep := range s.dependencies {
		st, ok := s.conn.tx.tables[dep.name]
		if !ok || st == nil || st.incarnation == nil || st.incarnation.collection == nil {
			return false
		}
		dt, ok := s.conn.db.tables[dep.name]
		if !ok || dt != st.incarnation || dt.collection == nil || dt.isColumnar() || dt.meta.isUnpopulatedMatView() {
			return false
		}
	}
	return true
}

// txSnapshotMatchesCatalog reports whether every dependency captured in catalog
// matches the exact durable generation and row count pinned by the transaction,
// preserving REPEATABLE READ / SERIALIZABLE / READ COMMITTED snapshot parity.
func (s *stmt) txSnapshotMatchesCatalog(catalog *durable.DatabaseSnapshot) bool {
	if catalog == nil {
		return false
	}
	for _, dep := range s.dependencies {
		st, ok := s.conn.tx.tables[dep.name]
		if !ok || st == nil || st.snapshot == nil {
			return false
		}
		snap, ok := catalog.Table(dep.name)
		if !ok || snap == nil {
			return false
		}
		if snap.Generation() != st.snapshot.Generation() || snap.Len() != st.snapshot.Len() {
			return false
		}
	}
	return true
}

// tryRunTxCleanDurableCatalog executes a clean explicit-transaction catalog
// query directly against durable.DatabaseSnapshot when every dependency matches
// the transaction's pinned generation cut. It closes catalog before returning
// on every exit path and returns (nil, false, nil) to fall back seamlessly on
// any concurrent commit, incarnation change, or snapshot race.
func (s *stmt) tryRunTxCleanDurableCatalog(
	ctx context.Context,
	args []any,
) (cursor query.Cursor, handled bool, err error) {
	if !s.txCleanDurableCatalogEligible() {
		return query.Cursor{}, false, nil
	}
	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return query.Cursor{}, true, err
	}
	if !s.txIncarnationsMatchLocked() {
		s.conn.db.mu.RUnlock()
		return query.Cursor{}, false, nil
	}
	s.conn.prepareJoinIndexSourceMetaLocked(s.dependencies)
	catalog, snapErr := s.snapshotCatalogDependenciesLocked(ctx)
	s.conn.db.mu.RUnlock()
	if snapErr != nil {
		s.conn.unbindJoinIndexSource()
		if ctx.Err() != nil {
			return query.Cursor{}, true, snapErr
		}
		return query.Cursor{}, false, nil
	}
	if !s.txSnapshotMatchesCatalog(catalog) {
		s.conn.unbindJoinIndexSource()
		if closeErr := catalog.Close(); closeErr != nil {
			return query.Cursor{}, true, closeErr
		}
		return query.Cursor{}, false, nil
	}
	joinIdxSrc := s.conn.bindDurableJoinIndexSource(catalog)
	catalogRows := maxCatalogDependencyRows(catalog, s.dependencies)
	prevWorkers := s.conn.exec.Options.Workers
	if w := driverDynamicWorkers(prevWorkers, catalogRows, false); w != prevWorkers {
		s.conn.exec.Options.Workers = w
	}
	s.conn.exec.Options.JoinIndexSource = joinIdxSrc
	cursor, runErr := s.query.RunInto(
		&s.conn.exec,
		query.FromFileDatabase(*catalog, s.query.Table()),
		args,
	)
	s.conn.exec.Options.JoinIndexSource = nil
	s.conn.exec.Options.Workers = prevWorkers
	s.conn.unbindJoinIndexSource()
	closeErr := catalog.Close()
	if runErr != nil {
		if closeErr != nil {
			return query.Cursor{}, true, errors.Join(runErr, closeErr)
		}
		return query.Cursor{}, true, runErr
	}
	if closeErr != nil {
		return query.Cursor{}, true, closeErr
	}
	return cursor, true, nil
}

// txDirectJoinEligible reports whether a prepared statement inside an open
// transaction can run directly via JoinIndexSource + JoinTableSourceProvider
// over the transaction's pinned snapshots and staged overlays without copying
// entire tables into the 64 MiB heap join materializer.
func (s *stmt) txDirectJoinEligible() bool {
	if s == nil || s.conn == nil || s.conn.tx == nil || s.query == nil {
		return false
	}
	if !s.usesDirectDurableCatalog() || !s.query.UsesGeneralizedRelationJoin() {
		return false
	}
	if s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil {
		return false
	}
	sel := s.tree.Select
	if sel.With != nil || sel.Set != nil || len(sel.From) < 2 {
		return false
	}
	for i := range sel.From {
		if sel.From[i].Kind != sqlast.RelationTable {
			return false
		}
		if sel.From[i].On != nil && exprContainsSubquery(sel.From[i].On.Expr) {
			return false
		}
	}
	if exprContainsSubquery(sel.Where) || exprContainsSubquery(sel.Having) {
		return false
	}
	for _, dep := range s.dependencies {
		st, ok := s.conn.tx.tables[dep.name]
		if !ok || st == nil || st.incarnation == nil || st.incarnation.isColumnar() {
			return false
		}
	}
	return true
}

func exprContainsSubquery(e *sqlast.Expr) bool {
	if e == nil {
		return false
	}
	if e.Subquery != nil {
		return true
	}
	for _, k := range e.Kids {
		if exprContainsSubquery(k) {
			return true
		}
	}
	return false
}

func maxCatalogDependencyRows(
	catalog *durable.DatabaseSnapshot,
	dependencies []physicalDependency,
) uint64 {
	if catalog == nil {
		return 0
	}
	var maxRows uint64
	for i := range dependencies {
		if snap, ok := catalog.Table(dependencies[i].name); ok && snap != nil {
			if n := snap.Len(); n > maxRows {
				maxRows = n
			}
		}
	}
	return maxRows
}

func maxTransactionDependencyRows(
	transaction *tx,
	dependencies []physicalDependency,
) uint64 {
	if transaction == nil {
		return 0
	}
	var maxRows uint64
	for i := range dependencies {
		if state, ok := transaction.tables[dependencies[i].name]; ok && state != nil && state.snapshot != nil {
			if n := state.snapshot.Len(); n > maxRows {
				maxRows = n
			}
		}
	}
	return maxRows
}

// primarySelfScan retains the original statement for metadata, transactions
// and schema changes. An inner join of two aliases on the same unique,
// non-null primary key has exactly one match per input row.
type primarySelfScan struct {
	query  *query.Statement
	bounds *primaryRangeProgram
}

func compilePrimarySelfScan(src string, sel *sqlast.SelectStmt, types []query.ParameterType) *primarySelfScan {
	if sel == nil || len(sel.From) != 2 || sel.With != nil || sel.Set != nil || sel.Extensions != nil ||
		sel.Correlation != nil || sel.Where == nil || len(sel.GroupBy) != 0 || sel.Having != nil || len(sel.Windows) != 0 ||
		sel.Distinct || sel.LockMode != sqlast.RowLockNone || len(sel.OrderBy) != 0 || sel.Limit != nil || sel.Offset != nil {
		return nil
	}
	a, b := sel.From[0], sel.From[1]
	if a.Name == "" || a.Name != b.Name || a.Kind != sqlast.RelationTable || b.Kind != sqlast.RelationTable ||
		b.Join != sqlast.JoinInner || b.On == nil || len(b.On.Keys) != 1 {
		return nil
	}
	on := b.On.Expr
	if on == nil || on.Kind != sqlast.ExprCompare || on.Op != sqlast.OpEq || on.Negated || on.Path == nil || on.RightPath == nil ||
		on.Path.Source == on.RightPath.Source || on.Path.MergedUsing != 0 || on.RightPath.MergedUsing != 0 {
		return nil
	}
	path := string(on.Path.AppendPointer(nil))
	if path != string(on.RightPath.AppendPointer(nil)) {
		return nil
	}
	bounds := compilePrimaryRangeProgram(sel.Where, path)
	if bounds == nil || !bounds.coversPredicate {
		return nil
	}
	flat := *sel
	flat.From = sel.From[:1:1]
	flat.Columns = append([]sqlast.ResultColumn(nil), sel.Columns...)
	for i := range flat.Columns {
		c := &flat.Columns[i]
		if c.Path == nil || c.Path.MergedUsing != 0 || c.Agg != sqlast.AggNone || c.Scalar != nil || c.Window != nil {
			return nil
		}
		p := *c.Path
		p.Source = 0
		c.Path = &p
	}
	flat.Where = singleSourceRange(sel.Where)
	if flat.Where == nil {
		return nil
	}
	plan, err := query.PrepareParsedStatementWithParameterTypes(src, &flat, types)
	if err != nil {
		return nil
	}
	if plan.RequiresCatalog() || plan.Table() != a.Name {
		plan.Release()
		return nil
	}
	return &primarySelfScan{query: plan, bounds: bounds}
}

func singleSourceRange(expr *sqlast.Expr) *sqlast.Expr {
	e := *expr
	if expr.Kind == sqlast.ExprAnd {
		e.Kids = make([]*sqlast.Expr, len(expr.Kids))
		for i, kid := range expr.Kids {
			e.Kids[i] = singleSourceRange(kid)
			if e.Kids[i] == nil {
				return nil
			}
		}
	} else {
		if e.Path == nil || e.Path.MergedUsing != 0 || e.ScalarLeft != nil || e.ScalarRight != nil || e.Subquery != nil || e.Negated {
			return nil
		}
		path := *e.Path
		path.Source = 0
		e.Path = &path
	}
	return &e
}
