package driver

import (
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibejson/x/byteview"

	"github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	driverDefaultQueryMemory = int64(64 << 20)
	driverMinimumQueryMemory = int64(64 << 10)

	// A heap collection retains more than its source JSON: structural tapes,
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

// physicalDependency is one distinct catalog collection and the position of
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
	return c.materializeDurableJoinSourceFiltered(ctx, catalog, driving, dependencies, nil)
}

// materializeDurableJoinSourceFiltered narrows durable join materialization
// using primary-key point predicates (pointKeys) pushed down from top-level
// WHERE conjuncts before rows are copied into the 16x-charged heap builders.
func (c *conn) materializeDurableJoinSourceFiltered(
	ctx context.Context,
	catalog *durable.DatabaseSnapshot,
	driving string,
	dependencies []physicalDependency,
	pointKeys map[string][]string,
) (query.Source, error) {
	rows := func(visit joinRowVisitor) error {
		var pointBuf []byte
		for _, dependency := range dependencies {
			snapshot, ok := catalog.Collection(dependency.name)
			if !ok {
				return fmt.Errorf(
					"%w: %q is absent from the captured join snapshot",
					ErrTableNotFound, dependency.name)
			}
			if snapshot == nil {
				continue
			}
			if keys, filtered := pointKeys[dependency.name]; filtered {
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
					pointBuf, found, err = snapshot.AppendRaw(pointBuf[:0], keyBytes)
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
			if err := snapshot.RangeRaw(func(key, document []byte) error {
				if err := ctx.Err(); err != nil {
					return err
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

type joinTableKeyMeta struct {
	primaryKey  string
	maxKeyBytes int
	columnar    bool
}

// extractJoinPrimaryPointKeys inspects top-level AND conjuncts in a simple
// inner/cross multi-table SELECT for primary-key equality/IN filters that can
// be executed as O(log N) durable point lookups before heap join materialization.
func (s *stmt) extractJoinPrimaryPointKeys(
	meta map[string]joinTableKeyMeta,
	args []any,
) map[string][]string {
	if s == nil || s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil ||
		len(meta) == 0 {
		return nil
	}
	sel := s.tree.Select
	if sel.Where == nil || sel.With != nil || sel.Set != nil || len(sel.From) < 2 {
		return nil
	}
	// Restrict to plain unique collection references joined via INNER/CROSS
	// so outer-join NULL-extension semantics and self-join aliases stay exact.
	seen := make(map[string]struct{}, len(sel.From))
	for i := range sel.From {
		ref := &sel.From[i]
		if ref.Kind != sqlast.RelationCollection || ref.Name == "" {
			return nil
		}
		if ref.Join != sqlast.JoinNone && ref.Join != sqlast.JoinInner && ref.Join != sqlast.JoinCross {
			return nil
		}
		if _, dup := seen[ref.Name]; dup {
			return nil
		}
		seen[ref.Name] = struct{}{}
	}
	// Collect best primary-key point predicate per From index from top-level ANDs.
	type candidate struct {
		expr *sqlast.Expr
		rank int
		keys int
	}
	best := make([]candidate, len(sel.From))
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
		km, ok := meta[tbl]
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

	var out map[string][]string
	for src, cand := range best {
		if cand.expr == nil {
			continue
		}
		tbl := sel.From[src].Name
		km := meta[tbl]
		rawKeys, err := bindPrimaryPredicateKeys(cand.expr, args, nil, km.maxKeyBytes)
		if err != nil {
			continue
		}
		// Deduplicate keys so repeated IN-list values never emit duplicate rows.
		dedup := make([]string, 0, len(rawKeys))
		if len(rawKeys) > 1 {
			seenKey := make(map[string]struct{}, len(rawKeys))
			for _, k := range rawKeys {
				if _, dup := seenKey[k]; dup {
					continue
				}
				seenKey[k] = struct{}{}
				dedup = append(dedup, k)
			}
		} else {
			dedup = append(dedup, rawKeys...)
		}
		if out == nil {
			out = make(map[string][]string, 2)
		}
		out[tbl] = dedup
	}
	return out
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
						if _, shadowed := state.pending[key]; shadowed {
							return nil
						}
						keyBytes := []byte(key)
						if !state.Keep(keyBytes) {
							return nil
						}
						return visit(dependency.name, keyBytes, document)
					}); err != nil {
						return err
					}
				} else if err := state.snapshot.RangeRaw(func(key, document []byte) error {
					if err := ctx.Err(); err != nil {
						return err
					}
					if _, shadowed := state.pending[string(key)]; shadowed {
						return nil
					}
					if !state.Keep(key) {
						return nil
					}
					return visit(dependency.name, key, document)
				}); err != nil {
					return err
				}
			}
			for _, key := range state.order {
				if err := ctx.Err(); err != nil {
					return err
				}
				mutation := state.pending[key]
				if mutation.remove {
					continue
				}
				if err := visit(dependency.name, []byte(key), mutation.document); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return c.materializeJoinRows(dependencies, driving, rows)
}

func (c *conn) materializeJoinRows(
	dependencies []physicalDependency,
	driving string,
	rows joinRowSource,
) (query.Source, error) {
	if driving == "" && len(dependencies) != 0 {
		// Prepared statements normally resolve this recursively. Retaining a
		// deterministic physical fallback keeps this boundary robust if another
		// relation kind is introduced without its own top-level collection.
		driving = dependencies[0].name
	}
	if driving == "" {
		return query.Source{}, errors.New(
			"vibedb: query has no physical driving collection")
	}
	limit, err := driverQueryMemory(c.exec.Options)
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
	return walk.dependencies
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
		case sqlast.RelationCollection:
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

// optimizePreparedJoins wires persisted ANALYZE HLL/min-max statistics (or
// exact collection row-count fallbacks when ANALYZE has not run) into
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
	return statement.OptimizeJoins(func(tableName string) (planner.JoinTableStats, bool) {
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
	})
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
		if snap, ok := catalog.Collection(dependencies[i].name); ok && snap != nil {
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
