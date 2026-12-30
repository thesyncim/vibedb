package driver

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

type txTableDDLSnapshot struct {
	state           *txTable
	origIncarnation *table
}

type txTableDDLSnapshotEntry struct {
	name string
	snap txTableDDLSnapshot
}

type txSavepointDDLBackup struct {
	opCount int

	tableRecords ddlRecordMap[ddlTableRecord]
	viewRecords  ddlRecordMap[ddlViewRecord]
	graphRecords ddlRecordMap[ddlPropGraphRecord]
	seqRecords   ddlRecordMap[ddlSeqRecord]

	views          []namedMetaEntry[*viewMeta]
	propertyGraphs []namedMetaEntry[*propertyGraphMeta]
	tables         []txTableDDLSnapshotEntry

	viewsCloned          bool
	propertyGraphsCloned bool
}

func (t *tx) truncateShadowTableLocked(ddl *txDDLState, name string, state *txTable) {
	if state.snapshot != nil {
		ddl.retainedSnapshots = appendUniqueSnapshot(ddl.retainedSnapshots, state.snapshot)
	}
	state.truncated = true
	state.writes.clear()
	state.stagedBytes = 0
}

func (t *tx) installNewShadowTable(name string, state *txTable) {
	t.ensureTables()
	state.overlaySource = query.NewFileOverlaySource(state)
	t.tables.set(name, state)
	t.attachTableToSavepoints(state)
	ddl := t.ensureDDLState()
	ddl.unmarkTableDropped(name)
	ddl.setTableInfo(name, txShadowTableMeta{originName: ""})
	ddl.opCount++
}

func (t *tx) prepareDDLTableChangeLocked(ctx context.Context, name string) (*txTable, *table, error) {
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, nil, err
	}
	state, err := t.ensureShadowTableMaterializedLocked(ctx, name)
	if err != nil {
		return nil, nil, err
	}
	t.recordBaseTableLocked(name)
	return state, state.incarnation.cloneShadow(), nil
}

func (t *tx) applyDDLTableChange(name string, state *txTable, nextTable *table, nextLimits durable.Options) {
	ddl := t.ensureDDLState()
	state.incarnation = nextTable
	state.schema = nextTable.schema
	state.uniqueIndexes = cloneUniqueIndexMeta(nextTable.meta.Indexes)
	state.limits = nextLimits
	ddl.markTableAltered(name)
	ddl.opCount++
}

func (t *tx) ensureSeqRecordLocked(name string) *ddlSeqRecord {
	t.recordBaseSequenceLocked(name)
	return t.ensureDDLState().seqs.getOrAdd(name)
}

func (t *tx) checkWritableDDL(ctx context.Context) error {
	if t.done {
		return errors.New("vibedb: transaction is finished")
	}
	if t.refusesWrites() {
		return ErrReadOnlyTransaction
	}
	return contextCheckpoint(ctx)
}

func (t *tx) dropShadowTableEntry(ddl *txDDLState, name string, cascade bool) {
	origName := name
	if info, ok := ddl.tableInfo(name); ok {
		origName = info.originName
	}
	if origName != "" {
		rec := ddl.tables.getOrAdd(origName)
		rec.flags |= ddlTableDroppedOrig
		if cascade {
			rec.flags |= ddlTableDroppedCascade
		}
	}
	if st := t.tables.get(name); st != nil {
		if st.snapshot != nil {
			ddl.retainedSnapshots = appendUniqueSnapshot(ddl.retainedSnapshots, st.snapshot)
		}
		t.tables.remove(name)
	}
	ddl.markTableDropped(name)
}

func (t *tx) checkNotViewOrGraphTargetLocked(tree *sqlast.Statement, name string) error {
	if _, isView := t.views.find(name); isView {
		return wrongViewTableTarget(tree, t.views)
	}
	return wrongPropertyGraphTableTarget(tree, t.effectivePropertyGraphsLocked())
}

func (t *tx) validateTableDDLTargetLocked(tree *sqlast.Statement, name string, ifExists bool) (*table, bool, error) {
	if err := t.checkNotViewOrGraphTargetLocked(tree, name); err != nil {
		return nil, false, err
	}
	tbl, ok := t.effectiveTableLocked(name)
	if !ok {
		if ifExists {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if tbl.meta.isMaterializedView() {
		return nil, false, wrongMaterializedViewTableTarget(tree, t.effectiveTablesLocked())
	}
	return tbl, true, nil
}

func (tbl *table) validateDurableAndLimits(op, name string, initLayout bool) (durable.Options, error) {
	if initLayout {
		if err := tbl.initColumnarLayout(); err != nil {
			return durable.Options{}, err
		}
	}
	if err := durable.ValidateOptions(tbl.durableOptions()); err != nil {
		if op == "CREATE MATERIALIZED VIEW" {
			return durable.Options{}, fmt.Errorf("vibedb: %s %q: %w", op, name, err)
		}
		return durable.Options{}, fmt.Errorf("vibedb: %s %q cannot be represented durably: %w", op, name, err)
	}
	return tbl.mutationLimits()
}

func (t *tx) recordBaseTableLocked(name string) {
	ddl := t.ensureDDLState()
	rec := ddl.tables.getOrAdd(name)
	if rec.flags&ddlTableHasBase != 0 {
		return
	}
	rec.flags |= ddlTableHasBase
	if t.layoutEpoch != nil {
		if layout, ok := t.layoutEpoch.tableLayout(name); ok && layout.incarnation != nil {
			rec.base = txDDLBaseTable{existed: true, incarnation: layout.incarnation, schemaRev: layout.schemaRev}
			return
		}
	}
	if tbl, ok := t.conn.db.tables.find(name); ok && tbl != nil {
		rec.base = txDDLBaseTable{existed: true, incarnation: tbl, schemaRev: tbl.schemaRev}
		return
	}
	rec.base = txDDLBaseTable{existed: false}
}

func (t *tx) recordBaseViewLocked(name string) {
	ddl := t.ensureDDLState()
	rec := ddl.views.getOrAdd(name)
	if rec.flags&ddlViewHasBase != 0 {
		return
	}
	rec.flags |= ddlViewHasBase
	if t.layoutEpoch != nil {
		rec.base = t.layoutEpoch.views.get(name)
		return
	}
	rec.base = t.conn.db.catalog.Views.get(name)
}

func (t *tx) recordBaseSequenceLocked(name string) {
	ddl := t.ensureDDLState()
	rec := ddl.seqs.getOrAdd(name)
	if rec.flags&ddlSeqHasBase != 0 {
		return
	}
	rec.flags |= ddlSeqHasBase
	if sm, ok := t.conn.db.catalog.Sequences.find(name); ok && sm != nil {
		rec.base = txDDLBaseSeq{existed: true, version: sm.Version}
		return
	}
	rec.base = txDDLBaseSeq{existed: false}
}

// ensureShadowTableMaterializedLocked ensures an existing table is loaded into
// t.tables[name] with its committed snapshot so DDL + DML operate on one
// coherent transaction state. Caller holds d.mu.Lock().
func (t *tx) ensureShadowTableMaterializedLocked(ctx context.Context, name string) (*txTable, error) {
	if t.isDroppedTable(name) {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if state := t.tables.get(name); state != nil {
		return state, nil
	}
	layout, exists := t.tableLayoutAtBegin(name)
	if !exists || layout.incarnation == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	// Verify the live table matches our begin incarnation before snapshotting.
	live := t.conn.db.tables.get(name)
	if live == nil || live != layout.incarnation {
		return nil, fmt.Errorf("%w: table %q was modified concurrently", ErrTransactionConflict, name)
	}
	t.ensureTables()
	state, err := newTransactionTableState(name, layout, true)
	if err != nil {
		return nil, err
	}
	if layout.incarnation.collection != nil {
		snap, snapErr := layout.incarnation.collection.Snapshot()
		if snapErr != nil {
			return nil, snapErr
		}
		state.snapshot = snap
	}
	if !t.readOnly {
		state.conflicts = &layout.incarnation.conflicts
		state.conflictRevision = state.conflicts.begin()
		state.statementRevision = state.conflictRevision
	}
	t.tables.set(name, state)
	t.attachTableToSavepoints(state)
	return state, nil
}

// prepareSavepointsForDDL ensures every existing savepoint frame taken before
// this DDL captures the exact transaction state at that savepoint mark, even if
// the savepoint was created before any DDL had occurred in the transaction.
func (t *tx) prepareSavepointsForDDL() error {
	if len(t.savepoints) == 0 {
		return nil
	}
	if err := t.ddlSavepointBackupAllowed(); err != nil {
		return err
	}
	for i := range t.savepoints {
		if t.savepoints[i].ddlBackup != nil {
			continue
		}
		t.savepoints[i].ddlBackup = t.captureDDLSavepointFrom(&t.savepoints[i])
	}
	return nil
}

// ddlSavepointBackupAllowed refuses a DDL savepoint backup once any table's
// write set has spilled to disk: the backup is a deep heap copy of every
// write set and would undo the spill.
func (t *tx) ddlSavepointBackupAllowed() error {
	for _, state := range t.tables.all {
		if state != nil && state.writes.Spill() != nil {
			return errSpilledWriteSetClone
		}
	}
	return nil
}

func (t *tx) captureDDLSavepoint() *txSavepointDDLBackup {
	return t.captureDDLSavepointFrom(nil)
}

func (t *tx) captureDDLSavepointFrom(frame *savepointFrame) *txSavepointDDLBackup {
	backup := &txSavepointDDLBackup{
		views:          t.views.snapshot(),
		propertyGraphs: t.propertyGraphs.snapshot(),
		tables:         make([]txTableDDLSnapshotEntry, 0, t.tables.len()),
	}
	if frame == nil {
		if ddl := t.ddl; ddl != nil {
			backup.opCount = ddl.opCount
			backup.tableRecords = ddl.tables.clone()
			backup.viewRecords = ddl.views.clone()
			backup.graphRecords = ddl.graphs.clone()
			backup.seqRecords = ddl.seqs.clone()
			backup.viewsCloned = ddl.viewsCloned
			backup.propertyGraphsCloned = ddl.propertyGraphsCloned
		}
	}
	for name, state := range t.tables.all {
		if state == nil {
			continue
		}
		snap := state.cloneForDDLSavepoint(t.isShadowManagedTable(name))
		if frame != nil {
			if mark := frame.tableMark(name); mark != nil {
				// Rewind cloned pending/order back to the exact state at frame.
				snap.state.writes.truncate(mark.orderLen)
				if mark.undo != nil {
					mark.undo.Iterate(func(keyBytes []byte, prev txMutation) bool {
						if entry, ok := snap.state.writes.entry(byteview.String(keyBytes)); ok {
							entry.Existed = prev.Existed
							entry.Remove = prev.Remove
							entry.ConflictRevision = prev.ConflictRevision
							if prev.Remove {
								entry.Bytes = nil
							} else {
								entry.Bytes = append([]byte(nil), prev.Document()...)
							}
						}
						return true
					})
				}
				snap.state.stagedBytes = mark.stagedBytes
			}
		}
		backup.tables = append(backup.tables, txTableDDLSnapshotEntry{name: name, snap: snap})
	}
	return backup
}

func (t *tx) restoreDDLSavepoint(backup *txSavepointDDLBackup) {
	if backup == nil {
		return
	}
	// Preserve any retainedSnapshots already held on t.ddl so every durable
	// snapshot gets closed exactly once at tx finish.
	var retained []*durable.Snapshot
	if oldDDL := t.ddl; oldDDL != nil {
		retained = oldDDL.retainedSnapshots
		oldDDL.retainedSnapshots = nil
		oldDDL.release()
	}
	for _, st := range t.tables.all {
		if st != nil && st.snapshot != nil {
			retained = appendUniqueSnapshot(retained, st.snapshot)
		}
	}

	ddl := newTxDDLState()
	ddl.opCount = backup.opCount
	ddl.tables = backup.tableRecords.clone()
	ddl.views = backup.viewRecords.clone()
	ddl.graphs = backup.graphRecords.clone()
	ddl.seqs = backup.seqRecords.clone()
	ddl.viewsCloned = backup.viewsCloned
	ddl.propertyGraphsCloned = backup.propertyGraphsCloned
	ddl.retainedSnapshots = retained
	t.ddl = ddl
	// Restore into fresh tables. The current views may belong to a shared epoch.
	t.views, t.propertyGraphs = nil, nil
	t.views = t.views.restore(backup.views, false)
	t.propertyGraphs = t.propertyGraphs.restore(backup.propertyGraphs, false)

	restoredTables := newNameTable[*txTable](len(backup.tables))
	for i := range backup.tables {
		name := backup.tables[i].name
		snap := &backup.tables[i].snap
		inc := snap.state.incarnation.cloneShadow()
		if snap.origIncarnation != nil {
			if _, managed := ddl.tableInfo(name); !managed {
				inc = snap.origIncarnation
			}
		}
		st := cloneDDLSavepointTable(snap.state, name, inc)
		st.overlaySource = query.NewFileOverlaySource(st)
		restoredTables.set(name, st)
	}
	t.tables = restoredTables
}

func cloneDDLSavepointTable(src *txTable, name string, inc *table) *txTable {
	return &txTable{
		name:              name,
		incarnation:       inc,
		snapshot:          src.snapshot,
		writes:            src.writes.cloneHeap(),
		primaryKey:        src.primaryKey,
		primaryKeys:       slices.Clone(src.primaryKeys),
		primary:           src.primary,
		schema:            src.schema,
		uniqueIndexes:     cloneIndexMeta(src.uniqueIndexes),
		limits:            src.limits,
		batchDocuments:    src.batchDocuments,
		batchBytes:        src.batchBytes,
		conflicts:         src.conflicts,
		conflictRevision:  src.conflictRevision,
		statementRevision: src.statementRevision,
		serialReadCoarse:  src.serialReadCoarse,
		serialReadSet:     cloneBytemapSet(src.serialReadSet),
		serialReadOrder:   slices.Clone(src.serialReadOrder),
		serialReadBytes:   src.serialReadBytes,
		stagedBytes:       src.stagedBytes,
		highWaterKeys:     src.highWaterKeys,
		highWaterBytes:    src.highWaterBytes,
		truncated:         src.truncated,
	}
}

func cloneBytemapSet(src *bytemap.Set) *bytemap.Set {
	if src == nil || src.Len() == 0 {
		return nil
	}
	dst := bytemap.NewSet(src.Len())
	src.Iterate(func(key []byte) bool {
		dst.Add(key)
		return true
	})
	return dst
}

func (state *txTable) cloneForDDLSavepoint(managed bool) txTableDDLSnapshot {
	var orig *table
	if !managed {
		orig = state.incarnation
	}
	return txTableDDLSnapshot{
		state:           cloneDDLSavepointTable(state, state.name, state.incarnation.cloneShadow()),
		origIncarnation: orig,
	}
}

func (src *table) cloneShadow() *table {
	if src == nil {
		return nil
	}
	return &table{
		meta:           src.meta.clone(),
		schema:         src.schema,
		primary:        src.primary,
		primaries:      slices.Clone(src.primaries),
		columnarCols:   slices.Clone(src.columnarCols),
		columnarSchema: src.columnarSchema,
		schemaRev:      src.schemaRev,
	}
}

func appendUniqueSnapshot(list []*durable.Snapshot, snap *durable.Snapshot) []*durable.Snapshot {
	if snap == nil || slices.Contains(list, snap) {
		return list
	}
	return append(list, snap)
}

// --- Shadow Introspection Helpers for Session.Tables / Session.Views ---

func (t *tx) shadowTablesInfoLocked() []TableInfo {
	var out []TableInfo
	t.forEachEffectiveTableLocked(func(name string, tbl *table) bool {
		if tbl.meta != nil {
			out = append(out, tableInfoFromMeta(name, tbl.meta))
		}
		return true
	})
	slices.SortFunc(out, func(a, b TableInfo) int { return strings.Compare(a.Name, b.Name) })
	return out
}

func (t *tx) shadowViewsInfoLocked() []ViewInfo {
	out := make([]ViewInfo, 0, t.views.len())
	for name, meta := range t.views.all {
		if meta != nil {
			out = append(out, ViewInfo{Name: name, Query: meta.Query, Columns: slices.Clone(meta.Columns), Outputs: slices.Clone(meta.Outputs)})
		}
	}
	slices.SortFunc(out, func(a, b ViewInfo) int { return strings.Compare(a.Name, b.Name) })
	return out
}

func (t *tx) hasReferencingShadowForeignKeysLocked(tableName string) bool {
	found := false
	t.forEachReferencingFKLocked(tableName, false, func(string, foreignKeyMeta) bool {
		found = true
		return false
	})
	return found
}

func (t *tx) referencingShadowForeignKeysLocked(targetTable string) []referencingFK {
	var out []referencingFK
	t.forEachReferencingFKLocked(targetTable, false, func(childName string, fk foreignKeyMeta) bool {
		out = append(out, referencingFK{childTable: childName, fk: fk})
		return true
	})
	slices.SortFunc(out, func(a, b referencingFK) int { return strings.Compare(a.childTable, b.childTable) })
	return out
}
