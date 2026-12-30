package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	ast "github.com/thesyncim/vibedb-ext/sql"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

// truncateTableStorageLockedContext is the storage cutover seam for TRUNCATE.
func (d *database) truncateTableStorageLockedContext(
	ctx context.Context,
	name string,
) error {
	t, ok := d.tables.find(name)
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if childTable, fkName := d.firstReferencingForeignKeyLocked(name, true); childTable != "" {
		return fmt.Errorf(
			"%w: cannot truncate table %q referenced by foreign key constraint %q on table %q",
			ErrDependentObjects, name, fkName, childTable,
		)
	}
	if err := d.replaceTableStorageLockedContext(
		ctx, name, t.meta.Indexes, t.schema, false,
	); err != nil {
		return err
	}
	d.hnswOnTruncateTableLocked(name, d.tables.get(name))
	d.sidecarsOnTruncateTableLocked(name, d.tables.get(name))
	return nil
}
func (m *tableMeta) fireAfterTriggers(doc []byte, update bool, emit triggerEmitter) error {
	event := ast.TriggerInsert
	if update {
		event = ast.TriggerUpdate
	}
	return m.fireAfterImages(doc, nil, event, emit)
}

func (d *database) createIndexLocked(statement *query.DMLStatement) (sqldriver.Result, error) {
	return d.createIndexLockedContext(backgroundContext, statement, 0)
}

// createIndexContext keeps the catalog mutex only around validation and the
// final metadata publication. A materialized table delegates the expensive
// scan to durable.Table.CreateIndexContext, whose optimistic leaf
// reconciliation leaves concurrent SQL reads and writes running.
func (d *database) createIndexContext(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	return d.createIndexContextJob(ctx, statement, 0)
}

// dropTableLockedContext publishes the namespace removal before attempting
// physical cleanup. That ordering is the essential durability rule: a crash
// after the catalog rename may leave an unreachable table file, but a crash
// after deleting the file must never leave the catalog claiming the table
// still exists. Existing snapshots are retained in retired until their
// table can close, so DROP remains safe with cursors that outlive it.
func (d *database) dropTableLockedContext(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	return d.dropTableLockedContextJob(ctx, statement, 0)
}
func (r *sidecarRegistry[E]) tableEntriesLocked(table string) sidecarEntrySlice[E] {
	if snap := r.snap.Load(); snap != nil {
		return snap.tableEntries(table)
	}
	return sidecarEntrySlice[E]{}
}

func (rl *rowLockTable) lenLocked() int {
	if rl.index == nil {
		return 0
	}
	return rl.index.Len()
}

func (d *database) createTableLocked(statement *query.DMLStatement) (sqldriver.Result, error) {
	return d.createTableLockedContext(backgroundContext, statement)
}

func sqlLiteralForCTEValue(v sqldriver.Value) string {
	return sqlLiteralForCTEValueTyped(v, sqlast.TimestampTypeNone)
}
func flatScalarEncodedCapacity(value any, limit uint64) (uint64, error) {
	return flatScalarEncodedCapacityWithRaw(value, limit, false)
}

// applyStagedMutations is the transaction statement's two-phase publication.
// Resolve every potentially fallible snapshot lookup before changing pending;
// once that pass succeeds, stageKnown only updates transaction-owned memory.
func (t *tx) applyStagedMutations(
	state *txTable,
	staged []stagedTxMutation,
) error {
	if err := t.resolveStagedMutations(state, staged); err != nil {
		return err
	}
	return t.applyResolvedMutations(state, staged)
}

// applyColumnDefaults injects declared DEFAULT column values into a JSON object
// document for any top-level column missing from document. When the table has
// no declared defaults or all defaulted columns are already present, this is a
// zero-allocation pass.
func applyColumnDefaults(
	document []byte,
	meta *tableMeta,
	maxDocumentBytes int,
) ([]byte, error) {
	return applyColumnDefaultsAndIdentity(
		document, meta, maxDocumentBytes, sqlast.InsertOverridingNone, ExprEnv{},
	)
}

// primaryScalarKey is the one storage-key encoding used by both document
// derivation and point predicates. orderedkey's type tags keep strings, bools,
// and numbers disjoint, and its exact-decimal encoding makes 1, 1.0, and 1e0
// identify one row without a float64 conversion or a decode-after-encode pass.
func primaryScalarKey(value any) (string, error) {
	var scratch [128]byte
	key, err := appendPrimaryScalarKey(scratch[:0], value)
	if err != nil {
		return "", err
	}
	return string(key), nil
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

func appendPrimaryScalarKey(dst []byte, value any) ([]byte, error) {
	key, matchable, err := appendBoundedPrimaryScalarKey(
		dst, value, int(^uint(0)>>1))
	if err != nil {
		return dst, err
	}
	if !matchable {
		return dst, errors.New("primary key exceeds the platform size bound")
	}
	return key, nil
}

func (t *tx) resolveStagedMutations(
	state *txTable,
	staged []stagedTxMutation,
) error {
	return t.resolveStagedMutationsContext(
		backgroundContext, state, staged,
	)
}

func (d *database) createTableLockedContext(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	return d.createTableLockedContextJob(ctx, statement, 0)
}

func encodeMergeSourceRowJSON(cols []string, row []sqldriver.Value) ([]byte, error) {
	return appendMergeSourceRowJSON(make([]byte, 0, 128), cols, row)
}

func (cache *complexDBCache) execOnIndex(idx *complexSnapIndex, plan *complexRouterPlan, ra *resolvedComplexArgs) *complexRouterRows {
	return cache.execOnIndexWithRows(idx, plan, ra, nil)
}
