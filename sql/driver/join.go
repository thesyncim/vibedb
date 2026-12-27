package driver

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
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
