package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/sequence"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// --- Atomic Commit of Transactional DDL + DML under d.mu.Lock() ---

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

	ddl := t.ddl
	var casErr error
	ddl.tables.each(func(key []byte, rec *ddlTableRecord) bool {
		if rec.flags&ddlTableHasBase == 0 {
			return true
		}
		name := byteview.String(key)
		cur := d.tables[name]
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
		if d.catalog.Views[name] != rec.base {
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
		if d.catalog.PropertyGraphs[name] != rec.base {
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
		curSeq := d.catalog.Sequences[name]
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
	if casErr != nil {
		return casErr
	}
	// Draws from an altered sequence wait until the commit is through.
	var merged ddlRecordMap[sequence.State]
	var seqErr error
	ddl.seqs.each(func(key []byte, rec *ddlSeqRecord) bool {
		shadow := rec.shadow
		if shadow == nil {
			return true
		}
		name := byteview.String(key)
		live := d.sequence(name)
		if !rec.base.altered || live == nil || shadow.Sequence == live {
			return true
		}
		if id, _ := shadow.ID(); !live.Is(id) {
			return true // dropped and created again after the ALTER
		}
		live.Lock()
		defer live.Unlock()
		now := live.Position()
		now.OwnerTable, now.OwnerColumn = rec.base.state.OwnerTable, rec.base.state.OwnerColumn
		state, ok := shadow.Position().Merge(rec.base.state, now, shadow.restarted)
		if !ok {
			seqErr = fmt.Errorf("%w: sequence %q was used or altered concurrently", ErrTransactionConflict, name)
			return false
		}
		*merged.getOrAdd(name) = state
		return true
	})
	if seqErr != nil {
		return seqErr
	}

	// 2. Serializable read-set checks on untouched existing tables.
	if t.isolation == IsolationSerializable {
		readNames := make([]string, 0, len(t.tables))
		for name, state := range t.tables {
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
			state := t.tables[name]
			origName := name
			if info, managed := ddl.tableInfo(name); managed && info.originName != "" {
				origName = info.originName
			}
			tbl := d.tables[origName]
			if tbl == nil {
				return fmt.Errorf("%w: serializable read table %q was dropped after BEGIN", ErrTransactionConflict, origName)
			}
			if state.conflicts != nil {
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
		}
	}

	// 3. Classify every table action and validate DML conflicts on existing tables.
	// Note: tables created AND later dropped in this tx have originName == "" and
	// are absent from ddl.tableInfo & ddl.droppedOrigNames, so they coalesce to
	// a clean no-op with zero I/O!
	type ddlTablePlan struct {
		finalName       string
		originName      string
		state           *txTable
		oldTable        *table
		candidate       *table
		needsNewStorage bool
		copyExisting    bool
	}

	var ddlPlans []ddlTablePlan
	var dmlOnlyDirty []commitDirtyTable

	sortedTableNames := make([]string, 0, len(t.tables))
	for name := range t.tables {
		sortedTableNames = append(sortedTableNames, name)
	}
	slices.Sort(sortedTableNames)

	for _, name := range sortedTableNames {
		state := t.tables[name]
		if state == nil {
			continue
		}
		info, managed := ddl.tableInfo(name)
		if !managed {
			if !stateHasDirtyOverlay(state) {
				continue
			}
			tbl := d.tables[name]
			if tbl == nil || tbl != state.incarnation {
				return fmt.Errorf("%w: table %q was dropped or replaced after BEGIN", ErrTransactionConflict, name)
			}
			key, historyOverflow, conflict := t.writeConflict(state)
			if conflict {
				if historyOverflow {
					return fmt.Errorf("%w: table %q exceeded its bounded conflict history after BEGIN", ErrTransactionConflict, name)
				}
				return fmt.Errorf("%w: table %q key %q changed after BEGIN", ErrTransactionConflict, name, key)
			}
			dmlOnlyDirty = append(dmlOnlyDirty, commitDirtyTable{name: name, state: state, table: tbl})
			continue
		}

		// Shadow-managed table (newly created or altered/truncated/renamed).
		var oldTbl *table
		if info.originName != "" {
			oldTbl = d.tables[info.originName]
			if oldTbl == nil {
				return fmt.Errorf("%w: table %q was dropped concurrently", ErrTransactionConflict, info.originName)
			}
			if !info.truncated && stateHasDirtyOverlay(state) && state.conflicts != nil {
				key, historyOverflow, conflict := t.writeConflict(state)
				if conflict {
					if historyOverflow {
						return fmt.Errorf("%w: table %q exceeded its bounded conflict history after BEGIN", ErrTransactionConflict, info.originName)
					}
					return fmt.Errorf("%w: table %q key %q changed after BEGIN", ErrTransactionConflict, info.originName, key)
				}
				if oldTbl.collection != nil {
					if err := t.validateWriteSet(oldTbl.collection, info.originName, state); err != nil {
						return err
					}
				}
			}
		}

		hasRows := txTableHasLivePendingRows(state)
		needsStorage := false
		copyExisting := false
		if info.originName == "" {
			// Newly created table: materialize durable file if it has rows or is a populated matview.
			needsStorage = hasRows || (state.incarnation.meta.isMaterializedView() && state.incarnation.meta.MaterializedView.Populated)
			copyExisting = false
		} else if info.truncated {
			// Truncated existing table: rebuild empty (plus any post-truncate pending rows).
			needsStorage = oldTbl.collection != nil || hasRows
			copyExisting = false
		} else {
			// Altered / indexed / renamed existing table.
			needsStorage = oldTbl.collection != nil || hasRows
			copyExisting = oldTbl.collection != nil
		}

		ddlPlans = append(ddlPlans, ddlTablePlan{
			finalName:       name,
			originName:      info.originName,
			state:           state,
			oldTable:        oldTbl,
			needsNewStorage: needsStorage,
			copyExisting:    copyExisting,
		})
	}

	// Collect purely dropped original tables.
	var dropOrigNames []string
	ddl.tables.each(func(key []byte, rec *ddlTableRecord) bool {
		if rec.flags&ddlTableDroppedOrig != 0 {
			if _, ok := d.tables[byteview.String(key)]; ok {
				dropOrigNames = append(dropOrigNames, string(key))
			}
		}
		return true
	})
	slices.Sort(dropOrigNames)

	// Check if the entire transaction coalesced to a complete no-op!
	hasViewChanges := ddl.views.any(func(r *ddlViewRecord) bool { return r.flags&(ddlViewCreated|ddlViewDropped) != 0 })
	hasPropertyGraphChanges := ddl.graphs.any(func(r *ddlPropGraphRecord) bool { return r.flags&(ddlGraphCreated|ddlGraphDropped) != 0 })
	hasSeqChanges := ddl.seqs.any(func(r *ddlSeqRecord) bool { return r.shadow != nil || r.flags&ddlSeqDropped != 0 })
	if len(ddlPlans) == 0 && len(dropOrigNames) == 0 && len(dmlOnlyDirty) == 0 && !hasViewChanges && !hasPropertyGraphChanges && !hasSeqChanges && t.distributedTarget == nil {
		return nil
	}

	// Check retirement capacity before creating any storage files.
	retireCount := 0
	for _, origName := range dropOrigNames {
		if old := d.tables[origName]; old != nil && (old.collection != nil || old.file != nil) {
			retireCount++
		}
	}
	for i := range ddlPlans {
		if ddlPlans[i].oldTable != nil && ddlPlans[i].needsNewStorage &&
			(ddlPlans[i].oldTable.collection != nil || ddlPlans[i].oldTable.file != nil) {
			retireCount++
		}
	}
	if retireCount > 0 {
		if err := d.checkRetirementCapacityLocked(retireCount); err != nil {
			return err
		}
	}

	// 4. Build all candidate tables and their durable tables in temp files BEFORE mutating d.tables/d.catalog!
	var builtCandidates []*table
	discardBuilt := func() {
		for _, c := range builtCandidates {
			_ = d.discardTableStorageLocked("", c)
		}
	}
	for i := range ddlPlans {
		plan := &ddlPlans[i]
		candMeta := cloneTableMeta(plan.state.incarnation.meta)
		if plan.needsNewStorage || plan.originName == "" {
			identity, idErr := d.newStorageIdentityLocked()
			if idErr != nil {
				discardBuilt()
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
			discardBuilt()
			return err
		}
		if err := durable.ValidateOptions(durableOptions(cand)); err != nil {
			discardBuilt()
			return fmt.Errorf("vibedb: commit table %q cannot be represented durably: %w", plan.finalName, err)
		}
		if plan.needsNewStorage {
			if err := d.buildTxDDLStorageLocked(
				backgroundContext, cand, plan.oldTable, plan.state,
				plan.copyExisting,
			); err != nil {
				discardBuilt()
				return transactionBatchError(err)
			}
			builtCandidates = append(builtCandidates, cand)
		} else if plan.oldTable != nil {
			// Metadata-only update on unmaterialized existing table (table == nil).
			cand.meta.Storage = plan.oldTable.meta.Storage
			cand.meta.Materialized = false
		}
		plan.candidate = cand
	}

	// Pre-compile any created/replaced property graphs before committing
	// dmlOnlyDirty tables so a compilation error never leaves DML committed.
	type compiledPGEntry struct {
		name     string
		meta     *propertyGraphMeta
		compiled *propertyGraph
	}
	var compiledPGs []compiledPGEntry
	if hasPropertyGraphChanges {
		var pgCompileErr error
		ddl.graphs.each(func(key []byte, rec *ddlPropGraphRecord) bool {
			if rec.flags&ddlGraphCreated == 0 {
				return true
			}
			name := string(key)
			if gm, ok := t.propertyGraphs[name]; ok && gm != nil {
				compiled, cErr := compilePropertyGraphFromMeta(name, gm)
				if cErr != nil {
					pgCompileErr = cErr
					return false
				}
				compiledPGs = append(compiledPGs, compiledPGEntry{name: name, meta: gm, compiled: compiled})
			}
			return true
		})
		if pgCompileErr != nil {
			discardBuilt()
			return pgCompileErr
		}
	}

	// 5. Commit dmlOnlyDirty tables (tables untouched by DDL in this tx).
	if len(dmlOnlyDirty) > 0 {
		for i := range dmlOnlyDirty {
			if dmlOnlyDirty[i].table.collection != nil {
				continue
			}
			if _, err := d.materializeLocked(dmlOnlyDirty[i].name, nil); err != nil {
				discardBuilt()
				return transactionBatchError(err)
			}
			dmlOnlyDirty[i].table = d.tables[dmlOnlyDirty[i].name]
		}
		for i := range dmlOnlyDirty {
			if err := t.validateWriteSet(dmlOnlyDirty[i].table.collection, dmlOnlyDirty[i].name, dmlOnlyDirty[i].state); err != nil {
				discardBuilt()
				return err
			}
		}
		for i := range dmlOnlyDirty {
			if err := validateTransactionUniqueCommit(dmlOnlyDirty[i].table, dmlOnlyDirty[i].state); err != nil {
				discardBuilt()
				return err
			}
			if err := d.validateTxExcludeLocked(dmlOnlyDirty[i].name, dmlOnlyDirty[i].state, nil); err != nil {
				discardBuilt()
				return err
			}
		}
		if err := t.validateForeignKeysAtCommitLocked(dmlOnlyDirty); err != nil {
			discardBuilt()
			return err
		}
		if len(dmlOnlyDirty) == 1 && t.distributedTarget == nil {
			if err := t.commitOneTable(dmlOnlyDirty[0].name, dmlOnlyDirty[0].table, dmlOnlyDirty[0].state); err != nil {
				discardBuilt()
				return err
			}
		} else {
			if err := t.commitManyTables(dmlOnlyDirty); err != nil {
				discardBuilt()
				return err
			}
		}
	}

	// 6. Detach replaced/dropped tables and adopt newly built tables in d.txnLog.
	var detachedOld []*durable.Table
	var adoptedNew []*durable.Table
	rollbackTxnLog := func() error {
		var rErr error
		for _, col := range adoptedNew {
			if err := d.txnLog.DetachTable(col); err != nil {
				rErr = errors.Join(rErr, err)
			}
		}
		for _, col := range detachedOld {
			if err := d.txnLog.AdoptTable(col); err != nil {
				d.retainTxnReattachLocked(col)
				rErr = errors.Join(rErr, err)
			}
		}
		return rErr
	}
	if d.txnLog != nil {
		for _, origName := range dropOrigNames {
			if old := d.tables[origName]; old != nil && old.collection != nil {
				if err := d.txnLog.DetachTable(old.collection); err != nil {
					rErr := rollbackTxnLog()
					discardBuilt()
					return errors.Join(err, rErr)
				}
				detachedOld = append(detachedOld, old.collection)
			}
		}
		for i := range ddlPlans {
			plan := &ddlPlans[i]
			if plan.oldTable != nil && plan.needsNewStorage && plan.oldTable.collection != nil {
				if err := d.txnLog.DetachTable(plan.oldTable.collection); err != nil {
					rErr := rollbackTxnLog()
					discardBuilt()
					return errors.Join(err, rErr)
				}
				detachedOld = append(detachedOld, plan.oldTable.collection)
			}
			if plan.candidate != nil && plan.candidate.collection != nil {
				if err := d.txnLog.AdoptTable(plan.candidate.collection); err != nil {
					rErr := rollbackTxnLog()
					discardBuilt()
					return errors.Join(err, rErr)
				}
				adoptedNew = append(adoptedNew, plan.candidate.collection)
			}
		}
	}

	// 7. Save rollback snapshot of in-memory catalog maps before cutting over.
	savedTables := maps.Clone(d.tables)
	savedCatalogTables := maps.Clone(d.catalog.Tables)
	savedCatalogViews := maps.Clone(d.catalog.Views)
	savedCatalogPropertyGraphs := maps.Clone(d.catalog.PropertyGraphs)
	savedPropertyGraphs := maps.Clone(d.propertyGraphs)
	savedCatalogSeqs := maps.Clone(d.catalog.Sequences)
	savedGrants := cloneCatalogGrants(d.catalog.Grants)
	previousPending := d.catalogWritePending
	retiredBefore := len(d.retired)
	grantsChanged := false

	// Apply drops of original tables.
	for _, origName := range dropOrigNames {
		old := d.tables[origName]
		if old != nil && (old.collection != nil || old.file != nil) {
			storagePath := d.tablePathForMeta(old.meta)
			d.retired = append(d.retired, retiredTable{
				name: origName, path: storagePath,
				journal: durable.RecoveryJournalPath(storagePath),
				file:    old.file, collection: old.collection,
			})
		}
		delete(d.tables, origName)
		delete(d.catalog.Tables, origName)
		if d.removeObjectGrantsLocked(origName) {
			grantsChanged = true
		}
	}

	// Apply altered / renamed / newly created tables.
	for i := range ddlPlans {
		plan := &ddlPlans[i]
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
				delete(d.tables, plan.originName)
				delete(d.catalog.Tables, plan.originName)
				if d.renameObjectGrantsLocked(plan.originName, plan.finalName) {
					grantsChanged = true
				}
			}
		}
		d.tables[plan.finalName] = plan.candidate
		d.catalog.Tables[plan.finalName] = plan.candidate.meta
	}

	// Apply views.
	if hasViewChanges {
		if d.catalog.Views == nil {
			d.catalog.Views = make(map[string]*viewMeta)
		}
		ddl.views.each(func(key []byte, rec *ddlViewRecord) bool {
			if rec.flags&ddlViewDropped == 0 {
				return true
			}
			viewName := byteview.String(key)
			delete(d.catalog.Views, viewName)
			if d.removeObjectGrantsLocked(viewName) {
				grantsChanged = true
			}
			return true
		})
		ddl.views.each(func(key []byte, rec *ddlViewRecord) bool {
			if rec.flags&ddlViewCreated == 0 {
				return true
			}
			viewName := string(key)
			if vm, ok := t.views[viewName]; ok && vm != nil {
				d.catalog.Views[viewName] = vm
			}
			return true
		})
	}

	// Apply persistent property graphs.
	if hasPropertyGraphChanges {
		if d.catalog.PropertyGraphs == nil {
			d.catalog.PropertyGraphs = make(map[string]*propertyGraphMeta)
		}
		if d.propertyGraphs == nil {
			d.propertyGraphs = make(map[string]*propertyGraph)
		}
		ddl.graphs.each(func(key []byte, rec *ddlPropGraphRecord) bool {
			if rec.flags&ddlGraphDropped == 0 {
				return true
			}
			gName := byteview.String(key)
			delete(d.catalog.PropertyGraphs, gName)
			delete(d.propertyGraphs, gName)
			return true
		})
		for i := range compiledPGs {
			pg := compiledPGs[i]
			d.catalog.PropertyGraphs[pg.name] = pg.meta
			d.propertyGraphs[pg.name] = pg.compiled
		}
	}

	// Apply sequences into d.catalog.Sequences.
	var droppedSeqNames []string
	ddl.seqs.each(func(key []byte, rec *ddlSeqRecord) bool {
		if rec.flags&ddlSeqDropped == 0 || rec.shadow != nil {
			return true
		}
		seqName := byteview.String(key)
		if d.catalog.Sequences[seqName] != nil {
			delete(d.catalog.Sequences, seqName)
			droppedSeqNames = append(droppedSeqNames, string(key))
		}
		return true
	})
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
			state = *d.catalog.Sequences[seqName]
		} else {
			state.Version = sequence.NewID()
		}
		state.OwnerTable, state.OwnerColumn = shadow.table, shadow.column
		d.catalog.Sequences[seqName] = &state
		return true
	})

	// 8. Atomically persist the entire catalog cut!
	published, persistErr := d.persistCatalogLocked()
	if persistErr != nil && !published {
		d.tables = savedTables
		d.catalog.Tables = savedCatalogTables
		d.catalog.Views = savedCatalogViews
		d.catalog.PropertyGraphs = savedCatalogPropertyGraphs
		d.propertyGraphs = savedPropertyGraphs
		d.catalog.Sequences = savedCatalogSeqs
		d.catalog.Grants = savedGrants
		d.retired = d.retired[:retiredBefore]
		d.catalogWritePending = previousPending
		rErr := rollbackTxnLog()
		discardBuilt()
		return errors.Join(persistErr, rErr)
	}

	_ = d.retireSequences(droppedSeqNames)
	ddl.seqs.each(func(key []byte, rec *ddlSeqRecord) bool {
		shadow := rec.shadow
		if shadow == nil {
			return true
		}
		seqName := string(key)
		live, state := d.sequence(seqName), d.catalog.Sequences[seqName]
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

	if grantsChanged {
		d.publishRBACSnapshotLocked()
	}
	d.advanceLayoutEpochLocked()
	if persistErr != nil {
		return persistErr
	}
	return d.settleDroppedTablesLocked()
}

func txTableHasLivePendingRows(state *txTable) bool {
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
	collection, err := durable.Create(file, durableOptions(candidate))
	if err == nil {
		batch := make([]seedDocument, 0, collection.MaxBatchDocuments())
		batchBytes := 0
		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			if candidate.isColumnar() {
				if putErr := putColumnarSeeds(candidate, collection, batch); putErr != nil {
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
				err = rangeTableSnapshotRaw(old, snap, collection.MaxKeyBytes(), func(key, document []byte) error {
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
		tmpPath, path, file, collection, durableOptions(candidate),
	)
	if err != nil {
		return fmt.Errorf("vibedb: publish transactional DDL SQL storage: %w", err)
	}
	candidate.file = file
	candidate.collection = collection
	candidate.meta.Materialized = true
	return nil
}
