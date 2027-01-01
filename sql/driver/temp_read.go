package driver

import (
	"context"
	"fmt"
	"slices"

	"github.com/thesyncim/vibejson/x/byteview"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// heapCopy is a table's rows as the heap snapshot the query engine reads. It
// belongs to one state of memoryRows: every change of a row drops it there,
// and a cursor that still reads it keeps it alive through its result.
type heapCopy struct {
	snapshot store.Snapshot
	search   []indexMeta // the full-text indexes it was built with
}

func (h *heapCopy) serves(indexes []indexMeta) bool {
	n := 0
	for i := range indexes {
		if indexes[i].Method != indexMethodTin {
			continue
		}
		if n == len(h.search) || h.search[n].Name != indexes[i].Name || !slices.Equal(h.search[n].Paths, indexes[i].Paths) {
			return false
		}
		n++
	}
	return n == len(h.search)
}

// heapSnapshot returns the table's rows as a heap snapshot, copying them only
// after a change. Documents with an injected row key are never kept.
func (t *tempTable) heapSnapshot(ctx context.Context, cancel *query.CancelFlag, injectRowID bool) (store.Snapshot, error) {
	if h := t.rows.heap; h != nil && !injectRowID && h.serves(t.meta.Indexes) {
		return h.snapshot, nil
	}
	table, err := t.copyRows(ctx, cancel, injectRowID)
	if err != nil {
		return store.Snapshot{}, err
	}
	h := &heapCopy{}
	// Publish search definitions on the same immutable snapshot the query
	// will read. The store builds postings on first use.
	for _, idx := range t.meta.Indexes {
		if idx.Method != indexMethodTin {
			continue
		}
		if _, err := table.CreateIndex(store.IndexDefinition{Name: idx.Name, Paths: idx.Paths, Kind: store.IndexTin}); err != nil {
			return store.Snapshot{}, err
		}
		h.search = append(h.search, idx)
	}
	if h.snapshot, err = table.Snapshot(); err != nil {
		return store.Snapshot{}, err
	}
	if !injectRowID {
		t.rows.heap = h
	}
	return h.snapshot, nil
}

// bulkCopyRows is where one bulk build costs less than a Put per row, which
// rewrites the row's chunk.
const bulkCopyRows = 14

// heapWriter copies rows of distinct keys into a heap table, one Put each for
// a few rows and in bulk for more.
type heapWriter struct {
	small *store.Table
	bulk  *store.Builder
}

func newHeapWriter(rows int) (w heapWriter, err error) {
	if rows < bulkCopyRows {
		w.small, err = store.New(store.Options{})
	} else {
		w.bulk, err = store.NewBuilder(store.Options{})
	}
	return w, err
}

func (w heapWriter) add(key string, doc []byte) error {
	var keyBuf [256]byte
	keyBytes := append(keyBuf[:0], key...)
	if w.bulk != nil {
		return w.bulk.Append(keyBytes, doc)
	}
	_, err := w.small.Put(keyBytes, doc)
	return err
}

func (w heapWriter) table() (*store.Table, error) {
	if w.bulk != nil {
		return w.bulk.Build()
	}
	return w.small, nil
}

func (t *tempTable) copyRows(ctx context.Context, cancel *query.CancelFlag, injectRowID bool) (*store.Table, error) {
	w, err := newHeapWriter(t.rows.count)
	if err != nil {
		return nil, err
	}
	n := 0
	for key, doc := range t.rows.all {
		if n&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
			if cancel.Canceled() {
				return nil, query.ErrCanceled
			}
		}
		n++
		if injectRowID {
			doc = injectTempRowID(doc, key)
		}
		if err := w.add(key, doc); err != nil {
			return nil, err
		}
	}
	return w.table()
}

// readTables returns the snapshots a SELECT over deps reads. The last read's
// set is lent again while none of its tables changed.
func (c *conn) readTables(ctx context.Context, deps []physicalDependency) ([]query.NamedSnapshot, error) {
	if c.memory != nil && len(deps) == 0 {
		return nil, nil
	}
	tc := c.ensureTemps()
	if tc.mutCTEReadTables != nil {
		return c.snapshotTables(ctx, deps, "")
	}
	if tc.readSetCurrent(deps, c.memory != nil) {
		return tc.readSet, nil
	}
	tc.readSet = nil
	tables, err := c.snapshotTables(ctx, deps, "")
	if err != nil {
		return nil, err
	}
	tc.readSet = tables
	if !tc.readSetCurrent(deps, c.memory != nil) {
		tc.readSet = nil
	}
	return tables, nil
}

func (tc *tempCatalog) readSetCurrent(deps []physicalDependency, memory bool) bool {
	if tc.mutCTEReadTables != nil {
		return false
	}
	for _, dep := range deps {
		i := slices.IndexFunc(tc.readSet, func(t query.NamedSnapshot) bool { return t.Name == dep.name })
		if i < 0 {
			return false
		}
		tbl, _, _ := tc.lookup(dep.name)
		if tbl == nil {
			// Installed extensions change only through this session's
			// writes, which drop the set. Other catalog tables can change
			// outside it.
			if memory && canonicalVirtualCatalogTable(dep.name) == "pg_extension" {
				continue
			}
			return false
		}
		if h := tbl.rows.heap; h == nil || h.snapshot != tc.readSet[i].Snapshot || !h.serves(tbl.meta.Indexes) || tbl.meta.isUnpopulatedMatView() {
			return false
		}
	}
	return true
}

func appendTable(tables []query.NamedSnapshot, name string, table *store.Table) ([]query.NamedSnapshot, error) {
	snapshot, err := table.Snapshot()
	if err != nil {
		return nil, err
	}
	return append(tables, query.NamedSnapshot{Name: name, Snapshot: snapshot}), nil
}

// snapshotTables returns a snapshot of every table in deps: temporary and
// memory tables, permanent tables (from the active transaction's overlay or a
// coherent snapshot released before scanning) and virtual pg_catalog tables.
// injectRowIDFor names a table without a primary key whose documents get
// their row key as a field.
func buildHeapSnapshot(name string, size int, scan func(rows heapWriter) error) (query.NamedSnapshot, error) {
	rows, err := newHeapWriter(size)
	if err != nil {
		return query.NamedSnapshot{}, err
	}
	if err := scan(rows); err != nil {
		return query.NamedSnapshot{}, err
	}
	table, err := rows.table()
	if err != nil {
		return query.NamedSnapshot{}, err
	}
	snap, err := table.Snapshot()
	if err != nil {
		return query.NamedSnapshot{}, err
	}
	return query.NamedSnapshot{Name: name, Snapshot: snap}, nil
}

func (c *conn) snapshotTables(ctx context.Context, deps []physicalDependency, injectRowIDFor string) ([]query.NamedSnapshot, error) {
	tables := make([]query.NamedSnapshot, 0, len(deps))
	var permDeps []physicalDependency
	var virtualDeps []string
	var seen inlineSeenStrings

	for _, dep := range deps {
		if dep.name == "" || !seen.add(dep.name) {
			continue
		}
		tbl, _, explicitTemp := c.temps.readLookup(dep.name)
		if tbl != nil {
			if tbl.meta.isUnpopulatedMatView() {
				return nil, fmt.Errorf("%w: %q", ErrMaterializedViewNotPopulated, dep.name)
			}
			inject := injectRowIDFor != "" && dep.name == injectRowIDFor && tbl.syntheticPK
			snapshot, err := tbl.heapSnapshot(ctx, c.exec.Options.Cancel, inject)
			if err != nil {
				return nil, err
			}
			tables = append(tables, query.NamedSnapshot{Name: dep.name, Snapshot: snapshot})
			continue
		}
		if explicitTemp {
			return nil, missingTableDependency(dep.name, dep.pos, c.inActiveTx())
		}
		if isVirtualCatalogTable(dep.name) {
			if hasPrefixFoldASCII(dep.name, "pg_catalog.") || c.db == nil {
				virtualDeps = append(virtualDeps, dep.name)
				continue
			}
			// Unqualified pg_catalog name: check if shadowed by permanent table.
			if err := rlockContext(ctx, &c.db.mu); err != nil {
				return nil, err
			}
			_, permExists := c.db.tables.find(dep.name)
			c.db.mu.RUnlock()
			if !permExists {
				virtualDeps = append(virtualDeps, dep.name)
				continue
			}
		}
		if c.db == nil {
			return nil, missingTableDependency(dep.name, dep.pos, c.inActiveTx())
		}
		permDeps = append(permDeps, dep)
	}

	if len(virtualDeps) > 0 && (c.db != nil || c.memory != nil) {
		var catSnap *pgCatalogSnapshot
		if c.memory != nil {
			catSnap = c.temps.snapshotMemoryCatalog(virtualDeps)
		} else {
			if err := rlockContext(ctx, &c.db.mu); err != nil {
				return nil, err
			}
			catSnap = c.db.snapshotPGCatalogLocked()
			c.db.mu.RUnlock()
		}
		for _, depName := range virtualDeps {
			col, err := store.New(store.Options{})
			if err != nil {
				return nil, err
			}
			if err := populateVirtualCatalogTable(col, canonicalVirtualCatalogTable(depName), catSnap); err != nil {
				return nil, err
			}
			if tables, err = appendTable(tables, depName, col); err != nil {
				return nil, err
			}
		}
	}

	if len(permDeps) == 0 {
		return tables, nil
	}

	budgetLimit := c.exec.Options.IntermediateBytes
	switch {
	case budgetLimit < -1:
		return nil, fmt.Errorf("query: IntermediateBytes must be -1, zero, or positive, got %d", budgetLimit)
	case budgetLimit == 0:
		budgetLimit = query.DefaultIntermediateBytes
	}
	checkRow := newJoinRowBudgetChecker(ctx, c.exec.Options.Cancel, budgetLimit, "temporary table join materialization")

	if c.tx != nil {
		if err := c.tx.refreshStatementCut(ctx, permDeps[0].name, permDeps, nil); err != nil {
			return nil, err
		}
		for _, dep := range permDeps {
			state, ok := c.tx.tables.find(dep.name)
			if !ok {
				return nil, missingTableDependency(dep.name, dep.pos, true)
			}
			if state.incarnation != nil && state.incarnation.meta.isUnpopulatedMatView() {
				return nil, fmt.Errorf("%w: %q; run REFRESH MATERIALIZED VIEW to populate it", ErrMaterializedViewNotPopulated, dep.name)
			}
			size := state.readWriteCount()
			if state.snapshot != nil {
				size += int(state.snapshot.Len())
			}
			ns, err := buildHeapSnapshot(dep.name, size, func(rows heapWriter) error {
				if state.snapshot != nil && !state.truncated {
					if err := state.incarnation.rangeSnapshotRaw(state.snapshot, state.limits.MaxKeyBytes, func(key, doc []byte) error {
						if state.readWriteHas(string(key)) || !state.Keep(key) {
							return nil
						}
						if err := checkRow(len(key), len(doc)); err != nil {
							return err
						}
						return rows.add(byteview.String(key), doc)
					}); err != nil {
						return err
					}
				}
				for wi := range state.readWriteCount() {
					key, mut := state.readWriteAt(wi)
					if mut.Remove {
						continue
					}
					if err := checkRow(len(key), len(mut.Document())); err != nil {
						return err
					}
					if err := rows.add(key, mut.Document()); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				return nil, err
			}
			tables = append(tables, ns)
		}
		return tables, nil
	}

	// Autocommit: capture immutable durable snapshots under RLock and scan outside.
	type permSnap struct {
		name        string
		table       *table
		snap        *durable.Snapshot
		maxKeyBytes int
	}
	snaps := make([]permSnap, 0, len(permDeps))
	closeSnaps := func() {
		for i := range snaps {
			if snaps[i].snap != nil {
				_ = snaps[i].snap.Close()
				snaps[i].snap = nil
			}
		}
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	for _, dep := range permDeps {
		t, ok := c.db.tables.find(dep.name)
		if !ok {
			closeSnaps()
			c.db.mu.RUnlock()
			return nil, missingTableDependency(dep.name, dep.pos, false)
		}
		if t.meta.isUnpopulatedMatView() {
			closeSnaps()
			c.db.mu.RUnlock()
			return nil, fmt.Errorf("%w: %q; run REFRESH MATERIALIZED VIEW to populate it", ErrMaterializedViewNotPopulated, dep.name)
		}
		var snap *durable.Snapshot
		var maxKeyBytes int
		if t.collection != nil {
			var snapErr error
			if snap, snapErr = t.collection.Snapshot(); snapErr != nil {
				closeSnaps()
				c.db.mu.RUnlock()
				return nil, snapErr
			}
			maxKeyBytes = t.collection.MaxKeyBytes()
		}
		snaps = append(snaps, permSnap{name: dep.name, table: t, snap: snap, maxKeyBytes: maxKeyBytes})
	}
	c.db.mu.RUnlock()
	defer closeSnaps()

	for i := range snaps {
		ps := &snaps[i]
		size := 0
		if ps.snap != nil {
			size = int(ps.snap.Len())
		}
		ns, err := buildHeapSnapshot(ps.name, size, func(rows heapWriter) error {
			if ps.snap == nil {
				return nil
			}
			return ps.table.rangeSnapshotRaw(ps.snap, ps.maxKeyBytes, func(key, doc []byte) error {
				if err := checkRow(len(key), len(doc)); err != nil {
					return err
				}
				return rows.add(byteview.String(key), doc)
			})
		})
		if err != nil {
			return nil, err
		}
		tables = append(tables, ns)
	}
	return tables, nil
}

func newJoinRowBudgetChecker(ctx context.Context, cancelFlag *query.CancelFlag, budgetLimit int64, resource string) func(keyLen, docLen int) error {
	var materializedBytes int64
	rowsCopied := 0
	return func(keyLen, docLen int) error {
		if rowsCopied&63 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			if cancelFlag != nil && cancelFlag.Canceled() {
				return query.ErrCanceled
			}
		}
		rowsCopied++
		if budgetLimit < 0 {
			return nil
		}
		next := insertSelectSaturatedAdd(materializedBytes, insertSelectSaturatedAdd(int64(keyLen)+int64(docLen), 64))
		if next > budgetLimit {
			return &query.IntermediateBudgetError{Resource: resource, Bytes: next, Limit: budgetLimit}
		}
		materializedBytes = next
		return nil
	}
}
