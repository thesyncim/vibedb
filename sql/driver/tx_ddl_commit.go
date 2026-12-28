package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/sequence"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// --- Atomic Commit of Transactional DDL + DML under d.mu.Lock() ---

type ddlTablePlan struct {
	finalName       string
	originName      string
	state           *txTable
	oldTable        *table
	candidate       *table
	needsNewStorage bool
	copyExisting    bool
}

type compiledPGEntry struct {
	name     string
	meta     *propertyGraphMeta
	compiled *propertyGraph
}

type txDDLCatalogSnapshot struct {
	tables                *nameTable[*table]
	catalogTables         *nameTable[*tableMeta]
	catalogViews          *nameTable[*viewMeta]
	catalogPropertyGraphs *nameTable[*propertyGraphMeta]
	propertyGraphs        *nameTable[*propertyGraph]
	catalogSeqs           *nameTable[*sequence.State]
	grants                *nameTable[*nameTable[uint8]]
	previousPending       bool
	retiredBefore         int
}

type txDDLCommitState struct {
	tx                      *tx
	db                      *database
	ddl                     *txDDLState
	mergedSeqs              ddlRecordMap[sequence.State]
	ddlPlans                []ddlTablePlan
	dmlOnlyDirty            []commitDirtyTable
	dropOrigNames           []string
	hasViewChanges          bool
	hasPropertyGraphChanges bool
	hasSeqChanges           bool
	builtCandidates         []*table
	compiledPGs             []compiledPGEntry
	detachedOld             []*durable.Table
	adoptedNew              []*durable.Table
	grantsChanged           bool
	droppedSeqNames         []string
}

func (t *tx) commitWithDDL() error {
	if err := t.conn.requireDirectWriteAllowed(); err != nil {
		return err
	}
	t.releaseSnapshots()

	d := t.conn.db
	d.mu.Lock()
	defer d.mu.Unlock()
	d.drainPendingConflictsLocked()
	if d.closed {
		return sqldriver.ErrBadConn
	}
	if err := d.settleCatalogLocked(); err != nil {
		return err
	}
	if err := t.checkDistributedTargetLocked(); err != nil {
		return err
	}

	cs := txDDLCommitState{
		tx:  t,
		db:  d,
		ddl: t.ddl,
	}
	if err := cs.validateBaseCASLocked(); err != nil {
		return err
	}
	if err := cs.mergeAlteredSequencesLocked(); err != nil {
		return err
	}
	if err := cs.validateSerializableReadsLocked(); err != nil {
		return err
	}
	if err := cs.planTableActionsLocked(); err != nil {
		return err
	}
	if cs.hasNoChanges() {
		return nil
	}
	if err := cs.checkRetirementCapacityLocked(); err != nil {
		return err
	}
	if err := cs.buildCandidateTablesLocked(); err != nil {
		cs.discardBuiltLocked()
		return err
	}
	if err := cs.compilePropertyGraphsLocked(); err != nil {
		cs.discardBuiltLocked()
		return err
	}
	if err := cs.commitDMLOnlyDirtyLocked(); err != nil {
		cs.discardBuiltLocked()
		return err
	}
	if err := cs.syncTxnLogLocked(); err != nil {
		rErr := cs.rollbackTxnLogLocked()
		cs.discardBuiltLocked()
		return errors.Join(err, rErr)
	}

	snap := cs.snapshotCatalogLocked()
	cs.applyCatalogCutoverLocked()
	published, persistErr := d.persistCatalogLocked()
	if persistErr != nil && !published {
		cs.restoreCatalogLocked(snap)
		rErr := cs.rollbackTxnLogLocked()
		cs.discardBuiltLocked()
		return errors.Join(persistErr, rErr)
	}

	cs.publishSequencesAndSignalsLocked()
	if persistErr != nil {
		return persistErr
	}
	return d.settleDroppedTablesLocked()
}

func (cs *txDDLCommitState) validateBaseCASLocked() error {
	d, ddl := cs.db, cs.ddl
	var casErr error
	ddl.tables.each(func(key []byte, rec *ddlTableRecord) bool {
		if rec.flags&ddlTableHasBase == 0 {
			return true
		}
		name := byteview.String(key)
		cur := d.tables.get(name)
		if !rec.base.existed {
			if cur != nil {
				casErr = fmt.Errorf("%w: table %q was created concurrently", ErrTransactionConflict, name)
				return false
			}
			return true
		}
		if cur == nil || cur != rec.base.incarnation || cur.schemaRev != rec.base.schemaRev {
			casErr = fmt.Errorf("%w: table %q schema was modified concurrently", ErrTransactionConflict, name)
			return false
		}
		return true
	})
	if casErr != nil {
		return casErr
	}
	ddl.views.each(func(key []byte, rec *ddlViewRecord) bool {
		if rec.flags&ddlViewHasBase == 0 {
			return true
		}
		name := byteview.String(key)
		if d.catalog.Views.get(name) != rec.base {
			casErr = fmt.Errorf("%w: view %q was modified concurrently", ErrTransactionConflict, name)
			return false
		}
		return true
	})
	if casErr != nil {
		return casErr
	}
	ddl.graphs.each(func(key []byte, rec *ddlPropGraphRecord) bool {
		if rec.flags&ddlGraphHasBase == 0 {
			return true
		}
		name := byteview.String(key)
		if d.catalog.PropertyGraphs.get(name) != rec.base {
			casErr = fmt.Errorf("%w: property graph %q was modified concurrently", ErrTransactionConflict, name)
			return false
		}
		return true
	})
	if casErr != nil {
		return casErr
	}
	ddl.seqs.each(func(key []byte, rec *ddlSeqRecord) bool {
		if rec.flags&ddlSeqHasBase == 0 {
			return true
		}
		name := byteview.String(key)
		curSeq := d.catalog.Sequences.get(name)
		if !rec.base.existed {
			if curSeq != nil {
				casErr = fmt.Errorf("%w: sequence %q was created concurrently", ErrTransactionConflict, name)
				return false
			}
			return true
		}
		if curSeq == nil || curSeq.Version != rec.base.version {
			casErr = fmt.Errorf("%w: sequence %q was modified concurrently", ErrTransactionConflict, name)
			return false
		}
		return true
	})
	return casErr
}

// mergeAlteredSequencesLocked reconciles draws from altered sequences.
// Draws wait until commit completes.
func (cs *txDDLCommitState) mergeAlteredSequencesLocked() error {
	var merged ddlRecordMap[sequence.State]
	var seqErr error
	d := cs.db
	cs.ddl.seqs.each(func(key []byte, rec *ddlSeqRecord) bool {
		if err := mergeOneAlteredSequenceLocked(d, byteview.String(key), rec, &merged); err != nil {
			seqErr = err
			return false
		}
		return true
	})
	cs.mergedSeqs = merged
	return seqErr
}

func mergeOneAlteredSequenceLocked(d *database, name string, rec *ddlSeqRecord, merged *ddlRecordMap[sequence.State]) error {
	shadow := rec.shadow
	if shadow == nil {
		return nil
	}
	live := d.sequence(name)
	if !rec.base.altered || live == nil || shadow.Sequence == live {
		return nil
	}
	if id, _ := shadow.ID(); !live.Is(id) {
		return nil // dropped and created again after the ALTER
	}
	live.Lock()
	defer live.Unlock()
	now := live.Position()
	now.OwnerTable, now.OwnerColumn = rec.base.state.OwnerTable, rec.base.state.OwnerColumn
	state, ok := shadow.Position().Merge(rec.base.state, now, shadow.restarted)
	if !ok {
		return fmt.Errorf("%w: sequence %q was used or altered concurrently", ErrTransactionConflict, name)
	}
	*merged.getOrAdd(name) = state
	return nil
}

func (cs *txDDLCommitState) validateSerializableReadsLocked() error {
	t, d, ddl := cs.tx, cs.db, cs.ddl
	if t.isolation != IsolationSerializable {
		return nil
	}
	readNames := make([]string, 0, t.tables.len())
	for name, state := range t.tables.all {
		if state == nil || (!state.serialReadCoarse && len(state.serialReadOrder) == 0) {
			continue
		}
		if info, managed := ddl.tableInfo(name); managed && info.originName == "" {
			continue
		}
		readNames = append(readNames, name)
	}
	slices.Sort(readNames)
	for _, name := range readNames {
		state := t.tables.get(name)
		origName := name
		if info, managed := ddl.tableInfo(name); managed && info.originName != "" {
			origName = info.originName
		}
		tbl := d.tables.get(origName)
		if tbl == nil {
			return fmt.Errorf("%w: serializable read table %q was dropped after BEGIN", ErrTransactionConflict, origName)
		}
		if state.conflicts == nil {
			continue
		}
		if state.serialReadCoarse {
			if state.conflicts.changedSince(state.conflictRevision) {
				return fmt.Errorf("%w: serializable read table %q changed after BEGIN", ErrTransactionConflict, origName)
			}
			continue
		}
		key, historyOverflow, conflict := state.conflicts.conflict(state.conflictRevision, state.serialReadOrder)
		if conflict {
			if historyOverflow {
				return fmt.Errorf("%w: serializable read table %q exceeded its bounded conflict history after BEGIN", ErrTransactionConflict, origName)
			}
			return fmt.Errorf("%w: serializable read table %q key %q changed after BEGIN", ErrTransactionConflict, origName, key)
		}
	}
	return nil
}

// planTableActionsLocked classifies every table action and validates DML
// conflicts on existing tables. Tables created AND later dropped in this tx
// have originName == "" and are absent from ddl.tableInfo & ddl.droppedOrigNames,
// so they coalesce to a clean no-op with zero I/O.
func (cs *txDDLCommitState) planTableActionsLocked() error {
	t, d, ddl := cs.tx, cs.db, cs.ddl
	var stackNames [linearNameLimit]string
	sortedTableNames := t.tables.sortedNames(stackNames[:0])

	for _, name := range sortedTableNames {
		state := t.tables.get(name)
		if state == nil {
			continue
		}
		info, managed := ddl.tableInfo(name)
		if !managed {
			if err := cs.planDMLOnlyTableLocked(name, state); err != nil {
				return err
			}
			continue
		}
		if err := cs.planManagedDDLTableLocked(name, state, info); err != nil {
			return err
		}
	}

	var dropOrigNames []string
	ddl.tables.each(func(key []byte, rec *ddlTableRecord) bool {
		if rec.flags&ddlTableDroppedOrig != 0 {
			if _, ok := d.tables.find(byteview.String(key)); ok {
				dropOrigNames = append(dropOrigNames, string(key))
			}
		}
		return true
	})
	slices.Sort(dropOrigNames)
	cs.dropOrigNames = dropOrigNames

	cs.hasViewChanges = ddl.views.any(func(r *ddlViewRecord) bool { return r.flags&(ddlViewCreated|ddlViewDropped) != 0 })
	cs.hasPropertyGraphChanges = ddl.graphs.any(func(r *ddlPropGraphRecord) bool { return r.flags&(ddlGraphCreated|ddlGraphDropped) != 0 })
	cs.hasSeqChanges = ddl.seqs.any(func(r *ddlSeqRecord) bool { return r.shadow != nil || r.flags&ddlSeqDropped != 0 })
	return nil
}

func (cs *txDDLCommitState) planDMLOnlyTableLocked(name string, state *txTable) error {
	if !state.hasDirtyOverlay() {
		return nil
	}
	tbl := cs.db.tables.get(name)
	if tbl == nil || tbl != state.incarnation {
		return fmt.Errorf("%w: table %q was dropped or replaced after BEGIN", ErrTransactionConflict, name)
	}
	key, historyOverflow, conflict := cs.tx.writeConflict(state)
	if conflict {
		if historyOverflow {
			return fmt.Errorf("%w: table %q exceeded its bounded conflict history after BEGIN", ErrTransactionConflict, name)
		}
		return fmt.Errorf("%w: table %q key %q changed after BEGIN", ErrTransactionConflict, name, key)
	}
	cs.dmlOnlyDirty = append(cs.dmlOnlyDirty, commitDirtyTable{name: name, state: state, table: tbl})
	return nil
}

func (cs *txDDLCommitState) planManagedDDLTableLocked(name string, state *txTable, info txShadowTableMeta) error {
	var oldTbl *table
	if info.originName != "" {
		oldTbl = cs.db.tables.get(info.originName)
		if oldTbl == nil {
			return fmt.Errorf("%w: table %q was dropped concurrently", ErrTransactionConflict, info.originName)
		}
		if !info.truncated && state.hasDirtyOverlay() && state.conflicts != nil {
			key, historyOverflow, conflict := cs.tx.writeConflict(state)
			if conflict {
				if historyOverflow {
					return fmt.Errorf("%w: table %q exceeded its bounded conflict history after BEGIN", ErrTransactionConflict, info.originName)
				}
				return fmt.Errorf("%w: table %q key %q changed after BEGIN", ErrTransactionConflict, info.originName, key)
			}
			if oldTbl.collection != nil {
				if err := cs.tx.validateWriteSet(oldTbl.collection, info.originName, state); err != nil {
					return err
				}
			}
		}
	}

	hasRows := state.hasLivePendingRows()
	needsStorage := false
	copyExisting := false
	if info.originName == "" {
		// Newly created table: materialize durable file if it has rows or is a populated matview.
		needsStorage = hasRows || (state.incarnation.meta.isMaterializedView() && state.incarnation.meta.MaterializedView.Populated)
	} else if info.truncated {
		// Truncated existing table: rebuild empty (plus any post-truncate pending rows).
		needsStorage = oldTbl.collection != nil || hasRows
	} else {
		// Altered / indexed / renamed existing table.
		needsStorage = oldTbl.collection != nil || hasRows
		copyExisting = oldTbl.collection != nil
	}

	cs.ddlPlans = append(cs.ddlPlans, ddlTablePlan{
		finalName:       name,
		originName:      info.originName,
		state:           state,
		oldTable:        oldTbl,
		needsNewStorage: needsStorage,
		copyExisting:    copyExisting,
	})
	return nil
}

func (cs *txDDLCommitState) hasNoChanges() bool {
	return len(cs.ddlPlans) == 0 && len(cs.dropOrigNames) == 0 && len(cs.dmlOnlyDirty) == 0 &&
		!cs.hasViewChanges && !cs.hasPropertyGraphChanges && !cs.hasSeqChanges && cs.tx.distributedTarget == nil
}

func (cs *txDDLCommitState) checkRetirementCapacityLocked() error {
	retireCount := 0
	for _, origName := range cs.dropOrigNames {
		if old := cs.db.tables.get(origName); old != nil && (old.collection != nil || old.file != nil) {
			retireCount++
		}
	}
	for i := range cs.ddlPlans {
		if cs.ddlPlans[i].oldTable != nil && cs.ddlPlans[i].needsNewStorage &&
			(cs.ddlPlans[i].oldTable.collection != nil || cs.ddlPlans[i].oldTable.file != nil) {
			retireCount++
		}
	}
	if retireCount > 0 {
		return cs.db.checkRetirementCapacityLocked(retireCount)
	}
	return nil
}

func (cs *txDDLCommitState) discardBuiltLocked() {
	for _, c := range cs.builtCandidates {
		_ = cs.db.discardTableStorageLocked("", c)
	}
}

// buildCandidateTablesLocked builds all candidate tables and their durable
// tables in temp files before mutating d.tables/d.catalog.
func (cs *txDDLCommitState) buildCandidateTablesLocked() error {
	d := cs.db
	for i := range cs.ddlPlans {
		plan := &cs.ddlPlans[i]
		candMeta := plan.state.incarnation.meta.clone()
		if plan.needsNewStorage || plan.originName == "" {
			identity, idErr := d.newStorageIdentityLocked()
			if idErr != nil {
				return idErr
			}
			candMeta.Storage = identity
			candMeta.Materialized = false
		}
		cand := &table{
			meta:      candMeta,
			schema:    plan.state.schema,
			primary:   plan.state.primary,
			primaries: slices.Clone(plan.state.incarnation.primaries),
			schemaRev: d.nextTableSchemaRevLocked(),
		}
		if err := cand.initColumnarLayout(); err != nil {
			return err
		}
		if err := durable.ValidateOptions(cand.durableOptions()); err != nil {
			return fmt.Errorf("vibedb: commit table %q cannot be represented durably: %w", plan.finalName, err)
		}
		if plan.needsNewStorage {
			if err := d.buildTxDDLStorageLocked(
				backgroundContext, cand, plan.oldTable, plan.state,
				plan.copyExisting,
			); err != nil {
				return transactionBatchError(err)
			}
			cs.builtCandidates = append(cs.builtCandidates, cand)
		} else if plan.oldTable != nil {
			// Metadata-only update on unmaterialized existing table (table == nil).
			cand.meta.Storage = plan.oldTable.meta.Storage
			cand.meta.Materialized = false
		}
		plan.candidate = cand
	}
	return nil
}

// compilePropertyGraphsLocked pre-compiles created/replaced property graphs
// before committing dmlOnlyDirty tables so a compilation error never leaves
// DML committed.
func (cs *txDDLCommitState) compilePropertyGraphsLocked() error {
	if !cs.hasPropertyGraphChanges {
		return nil
	}
	t := cs.tx
	var pgCompileErr error
	var compiledPGs []compiledPGEntry
	cs.ddl.graphs.each(func(key []byte, rec *ddlPropGraphRecord) bool {
		if rec.flags&ddlGraphCreated == 0 {
			return true
		}
		name := string(key)
		if gm, ok := t.propertyGraphs.find(name); ok && gm != nil {
			compiled, cErr := compilePropertyGraphFromMeta(name, gm)
			if cErr != nil {
				pgCompileErr = cErr
				return false
			}
			compiledPGs = append(compiledPGs, compiledPGEntry{name: name, meta: gm, compiled: compiled})
		}
		return true
	})
	cs.compiledPGs = compiledPGs
	return pgCompileErr
}

// commitDMLOnlyDirtyLocked commits tables untouched by DDL in this transaction.
func (cs *txDDLCommitState) commitDMLOnlyDirtyLocked() error {
	dirty := cs.dmlOnlyDirty
	if len(dirty) == 0 {
		return nil
	}
	t, d := cs.tx, cs.db
	for i := range dirty {
		if dirty[i].table.collection != nil {
			continue
		}
		if _, err := d.materializeLocked(dirty[i].name, nil); err != nil {
			return transactionBatchError(err)
		}
		dirty[i].table = d.tables.get(dirty[i].name)
	}
	for i := range dirty {
		if err := t.validateWriteSet(dirty[i].table.collection, dirty[i].name, dirty[i].state); err != nil {
			return err
		}
	}
	for i := range dirty {
		if err := dirty[i].table.validateTransactionUniqueCommit(dirty[i].state); err != nil {
			return err
		}
		if err := d.validateTxExcludeLocked(dirty[i].name, dirty[i].state, nil); err != nil {
			return err
		}
	}
	if err := t.validateForeignKeysAtCommitLocked(dirty); err != nil {
		return err
	}
	if len(dirty) == 1 && t.distributedTarget == nil {
		return t.commitOneTable(dirty[0].name, dirty[0].table, dirty[0].state)
	}
	return t.commitManyTables(dirty)
}

func (cs *txDDLCommitState) rollbackTxnLogLocked() error {
	d := cs.db
	var rErr error
	for _, col := range cs.adoptedNew {
		if err := d.txnLog.DetachTable(col); err != nil {
			rErr = errors.Join(rErr, err)
		}
	}
	for _, col := range cs.detachedOld {
		if err := d.txnLog.AdoptTable(col); err != nil {
			d.retainTxnReattachLocked(col)
			rErr = errors.Join(rErr, err)
		}
	}
	return rErr
}

// syncTxnLogLocked detaches replaced/dropped tables and adopts newly built
// tables in d.txnLog.
func (cs *txDDLCommitState) syncTxnLogLocked() error {
	d := cs.db
	if d.txnLog == nil {
		return nil
	}
	for _, origName := range cs.dropOrigNames {
		if old := d.tables.get(origName); old != nil && old.collection != nil {
			if err := d.txnLog.DetachTable(old.collection); err != nil {
				return err
			}
			cs.detachedOld = append(cs.detachedOld, old.collection)
		}
	}
	for i := range cs.ddlPlans {
		plan := &cs.ddlPlans[i]
		if plan.oldTable != nil && plan.needsNewStorage && plan.oldTable.collection != nil {
			if err := d.txnLog.DetachTable(plan.oldTable.collection); err != nil {
				return err
			}
			cs.detachedOld = append(cs.detachedOld, plan.oldTable.collection)
		}
		if plan.candidate != nil && plan.candidate.collection != nil {
			if err := d.txnLog.AdoptTable(plan.candidate.collection); err != nil {
				return err
			}
			cs.adoptedNew = append(cs.adoptedNew, plan.candidate.collection)
		}
	}
	return nil
}

func (cs *txDDLCommitState) snapshotCatalogLocked() txDDLCatalogSnapshot {
	d := cs.db
	return txDDLCatalogSnapshot{
		tables:                d.tables.clone(),
		catalogTables:         d.catalog.Tables.clone(),
		catalogViews:          d.catalog.Views.clone(),
		catalogPropertyGraphs: d.catalog.PropertyGraphs.clone(),
		propertyGraphs:        d.propertyGraphs.clone(),
		catalogSeqs:           d.catalog.Sequences.clone(),
		grants:                cloneCatalogGrants(d.catalog.Grants),
		previousPending:       d.catalogWritePending,
		retiredBefore:         len(d.retired),
	}
}

func (cs *txDDLCommitState) restoreCatalogLocked(snap txDDLCatalogSnapshot) {
	d := cs.db
	d.tables = snap.tables
	d.catalog.Tables = snap.catalogTables
	d.catalog.Views = snap.catalogViews
	d.catalog.PropertyGraphs = snap.catalogPropertyGraphs
	d.propertyGraphs = snap.propertyGraphs
	d.catalog.Sequences = snap.catalogSeqs
	d.catalog.Grants = snap.grants
	d.retired = d.retired[:snap.retiredBefore]
	d.catalogWritePending = snap.previousPending
}

func (cs *txDDLCommitState) applyCatalogCutoverLocked() {
	cs.applyTableCatalogCutoverLocked()
	cs.applyViewAndGraphCutoverLocked()
	cs.applySequenceCatalogCutoverLocked()
}

func (cs *txDDLCommitState) applyTableCatalogCutoverLocked() {
	d := cs.db
	for _, origName := range cs.dropOrigNames {
		old := d.tables.get(origName)
		if old != nil && (old.collection != nil || old.file != nil) {
			storagePath := d.tablePathForMeta(old.meta)
			d.retired = append(d.retired, retiredTable{
				name: origName, path: storagePath,
				journal: durable.RecoveryJournalPath(storagePath),
				file:    old.file, collection: old.collection,
			})
		}
		d.tables.remove(origName)
		d.catalog.Tables.remove(origName)
		if d.removeObjectGrantsLocked(origName) {
			cs.grantsChanged = true
		}
	}

	for i := range cs.ddlPlans {
		plan := &cs.ddlPlans[i]
		if plan.oldTable != nil {
			if plan.needsNewStorage && (plan.oldTable.collection != nil || plan.oldTable.file != nil) {
				storagePath := d.tablePathForMeta(plan.oldTable.meta)
				d.retired = append(d.retired, retiredTable{
					name: plan.originName, path: storagePath,
					journal: durable.RecoveryJournalPath(storagePath),
					file:    plan.oldTable.file, collection: plan.oldTable.collection,
				})
			}
			if plan.originName != plan.finalName {
				d.tables.remove(plan.originName)
				d.catalog.Tables.remove(plan.originName)
				if d.renameObjectGrantsLocked(plan.originName, plan.finalName) {
					cs.grantsChanged = true
				}
			}
		}
		d.tables.set(plan.finalName, plan.candidate)
		d.catalog.Tables.set(plan.finalName, plan.candidate.meta)
	}
}

func (cs *txDDLCommitState) applyViewAndGraphCutoverLocked() {
	d, t, ddl := cs.db, cs.tx, cs.ddl
	if cs.hasViewChanges {
		if d.catalog.Views == nil {
			d.catalog.Views = newNameTable[*viewMeta](0)
		}
		ddl.views.each(func(key []byte, rec *ddlViewRecord) bool {
			if rec.flags&ddlViewDropped == 0 {
				return true
			}
			viewName := byteview.String(key)
			d.catalog.Views.remove(viewName)
			if d.removeObjectGrantsLocked(viewName) {
				cs.grantsChanged = true
			}
			return true
		})
		ddl.views.each(func(key []byte, rec *ddlViewRecord) bool {
			if rec.flags&ddlViewCreated == 0 {
				return true
			}
			viewName := string(key)
			if vm, ok := t.views.find(viewName); ok && vm != nil {
				d.catalog.Views.set(viewName, vm)
			}
			return true
		})
	}

	if cs.hasPropertyGraphChanges {
		if d.catalog.PropertyGraphs == nil {
			d.catalog.PropertyGraphs = newNameTable[*propertyGraphMeta](0)
		}
		if d.propertyGraphs == nil {
			d.propertyGraphs = newNameTable[*propertyGraph](0)
		}
		ddl.graphs.each(func(key []byte, rec *ddlPropGraphRecord) bool {
			if rec.flags&ddlGraphDropped == 0 {
				return true
			}
			gName := byteview.String(key)
			d.catalog.PropertyGraphs.remove(gName)
			d.propertyGraphs.remove(gName)
			return true
		})
		for i := range cs.compiledPGs {
			pg := cs.compiledPGs[i]
			d.catalog.PropertyGraphs.set(pg.name, pg.meta)
			d.propertyGraphs.set(pg.name, pg.compiled)
		}
	}
}

func (cs *txDDLCommitState) applySequenceCatalogCutoverLocked() {
	d, ddl := cs.db, cs.ddl
	var droppedSeqNames []string
	ddl.seqs.each(func(key []byte, rec *ddlSeqRecord) bool {
		if rec.flags&ddlSeqDropped == 0 || rec.shadow != nil {
			return true
		}
		seqName := byteview.String(key)
		if d.catalog.Sequences.get(seqName) != nil {
			d.catalog.Sequences.remove(seqName)
			droppedSeqNames = append(droppedSeqNames, string(key))
		}
		return true
	})
	merged := &cs.mergedSeqs
	ddl.seqs.each(func(key []byte, rec *ddlSeqRecord) bool {
		shadow := rec.shadow
		if shadow == nil {
			return true
		}
		seqName := string(key)
		var state sequence.State
		if mergedState, ok := merged.get(seqName); ok {
			state = *mergedState
		} else {
			state = shadow.Position()
		}
		if shadow.Sequence == d.sequence(seqName) {
			state = *d.catalog.Sequences.get(seqName)
		} else {
			state.Version = sequence.NewID()
		}
		state.OwnerTable, state.OwnerColumn = shadow.table, shadow.column
		d.catalog.Sequences.set(seqName, &state)
		return true
	})
	cs.droppedSeqNames = droppedSeqNames
}

func (cs *txDDLCommitState) publishSequencesAndSignalsLocked() {
	d := cs.db
	_ = d.retireSequences(cs.droppedSeqNames)
	cs.ddl.seqs.each(func(key []byte, rec *ddlSeqRecord) bool {
		shadow := rec.shadow
		if shadow == nil {
			return true
		}
		seqName := string(key)
		live, state := d.sequence(seqName), d.catalog.Sequences.get(seqName)
		switch {
		case shadow.Sequence == live:
		case rec.base.altered && live != nil && live.Is(state.ID):
			live.Reset(*state)
		default:
			if live != nil {
				_ = d.retireSequences([]string{seqName})
			}
			d.installSequence(seqName, *state)
		}
		return true
	})

	if cs.grantsChanged {
		d.publishRBACSnapshotLocked()
	}
	d.advanceLayoutEpochLocked()
}

func (state *txTable) hasLivePendingRows() bool {
	if state == nil {
		return false
	}
	for wi := range state.writes.count() {
		if _, m := state.writes.at(wi); !m.remove {
			return true
		}
	}
	return false
}

// buildTxDDLStorageLocked builds and publishes a fresh durable.Table for
// candidate containing (old committed rows if copyExisting, overlaid with
// state.pending) validated against candidate's schema and indexes.
func (d *database) buildTxDDLStorageLocked(
	ctx context.Context,
	candidate *table,
	old *table,
	state *txTable,
	copyExisting bool,
) error {
	if err := d.ensureDataDir(); err != nil {
		return err
	}
	path := d.tablePathForMeta(candidate.meta)
	file, err := createPublishableTableTemp(d.dataDir, "."+filepath.Base(path)+".tmp-")
	if err != nil {
		return err
	}
	tmpPath := file.Name()
	collection, err := durable.Create(file, candidate.durableOptions())
	if err == nil {
		batch := make([]seedDocument, 0, collection.MaxBatchDocuments())
		batchBytes := 0
		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			if candidate.isColumnar() {
				if putErr := candidate.putColumnarSeeds(collection, batch); putErr != nil {
					return putErr
				}
			} else if updateErr := collection.Update(func(write *durable.WriteBatch) error {
				for i := range batch {
					if putErr := write.Put([]byte(batch[i].key), batch[i].document); putErr != nil {
						return putErr
					}
				}
				return nil
			}); updateErr != nil {
				return updateErr
			}
			for i := range batch {
				batch[i] = seedDocument{}
			}
			batch = batch[:0]
			batchBytes = 0
			return nil
		}
		emitDoc := func(key string, doc []byte) error {
			entryBytes := len(key) + len(doc)
			if entryBytes > collection.MaxBatchBytes() {
				return durable.ErrBatchTooLarge
			}
			if len(batch) == collection.MaxBatchDocuments() ||
				batchBytes > collection.MaxBatchBytes()-entryBytes {
				if flushErr := flush(); flushErr != nil {
					return flushErr
				}
			}
			batch = append(batch, seedDocument{key: key, document: doc})
			batchBytes += entryBytes
			return nil
		}

		if copyExisting && old != nil && old.collection != nil {
			var snap *durable.Snapshot
			snap, err = old.collection.Snapshot()
			if err == nil {
				err = old.rangeSnapshotRaw(snap, collection.MaxKeyBytes(), func(key, document []byte) error {
					if cpErr := contextCheckpoint(ctx); cpErr != nil {
						return cpErr
					}
					ks := string(key)
					if m, shadowed := state.writes.get(ks); shadowed {
						if m.remove {
							return nil
						}
						return emitDoc(ks, m.document())
					}
					return emitDoc(ks, append([]byte(nil), document...))
				})
				if closeErr := snap.Close(); closeErr != nil {
					err = errors.Join(err, closeErr)
				}
			}
		}
		if err == nil {
			for wi := range state.writes.count() {
				key, m := state.writes.at(wi)
				if m.remove {
					continue
				}
				if copyExisting && old != nil && old.collection != nil && m.existed {
					// Already emitted above during snapshot range.
					continue
				}
				if err = emitDoc(key, m.document()); err != nil {
					break
				}
			}
		}
		if err == nil {
			err = flush()
		}
	}
	if err != nil {
		return errors.Join(err, d.discardUnpublishedStorageLocked(collection, file, tmpPath))
	}
	file, collection, err = d.publishTableStorageLocked(
		tmpPath, path, file, collection, candidate.durableOptions(),
	)
	if err != nil {
		return fmt.Errorf("vibedb: publish transactional DDL SQL storage: %w", err)
	}
	candidate.file = file
	candidate.collection = collection
	candidate.meta.Materialized = true
	return nil
}
