package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/sequence"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// --- Transactional View & Materialized View DDL ---

func (t *tx) execViewDDL(
	ctx context.Context,
	prepared *preparedViewDDL,
) (sqldriver.Result, error) {
	if t.done {
		return nil, errors.New("vibedb: transaction is finished")
	}
	if prepared == nil {
		return nil, fmt.Errorf("vibedb: missing prepared view DDL")
	}
	if prepared.analyze != nil {
		return nil, ErrDDLInTransaction
	}
	if t.refusesWrites() {
		return nil, ErrReadOnlyTransaction
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if prepared.create != nil {
		if prepared.create.Materialized {
			return t.stageCreateMaterializedView(ctx, prepared.create)
		}
		return t.stageCreateView(ctx, prepared.create)
	}
	if prepared.drop != nil {
		if prepared.drop.Materialized {
			return t.stageDropMaterializedView(ctx, prepared.drop)
		}
		return t.stageDropView(ctx, prepared.drop)
	}
	if prepared.refresh != nil {
		return t.stageRefreshMaterializedView(ctx, prepared.refresh)
	}
	return nil, ErrDDLInTransaction
}

func (t *tx) stageCreateView(
	ctx context.Context,
	definition *sqlast.CreateViewStmt,
) (sqldriver.Result, error) {
	name := definition.Name
	if err := validateCatalogTableName(name); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE VIEW: %w", err)
	}
	d, err := t.rlockDBForDDL(ctx)
	if err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	effTables := t.effectiveTablesLocked()
	var oldMeta *viewMeta
	replacing := false
	if definition.OrReplace {
		if tbl, exists := effTables.find(name); exists {
			return nil, wrongCreateOrReplaceViewObjectType(name, definition.Pos, tbl)
		}
		oldMeta, replacing = t.views.find(name)
	} else {
		if _, exists := effTables.find(name); exists {
			return nil, fmt.Errorf("%w: relation %q is a table", ErrViewExists, name)
		}
		if _, exists := t.views.find(name); exists {
			if definition.IfNotExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrViewExists, name)
		}
		if _, exists := t.effectivePropertyGraphsLocked().find(name); exists {
			return nil, fmt.Errorf("%w: relation %q is a property graph", ErrViewExists, name)
		}
	}
	if !replacing {
		if err := checkNewViewCount(definition.OrReplace, name, t.views.len()+1); err != nil {
			return nil, err
		}
	}
	meta, err := buildViewMeta(ctx, t.conn.exec.Options.Cancel, name, definition.QuerySQL, definition.Columns, t.views, effTables, definition.QueryPos)
	if err != nil {
		return nil, err
	}
	var updatedDependents []namedMetaEntry[*viewMeta]
	if replacing {
		updatedDependents, err = revalidateShadowDependentViews(ctx, t.conn.exec.Options.Cancel, name, meta, t.views, effTables)
		if err = validateReplaceViewColumns(name, oldMeta.Outputs, meta.Outputs, err); err != nil {
			return nil, err
		}
	}
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	t.ensureViewsClonedLocked()
	t.recordBaseViewLocked(name)
	t.views.set(name, meta)
	ddl.markViewCreated(name)
	for _, dep := range updatedDependents {
		t.recordBaseViewLocked(dep.name)
		t.views.set(dep.name, dep.val)
		ddl.markViewCreated(dep.name)
	}
	ddl.opCount++
	return result{}, nil
}

func revalidateShadowDependentViews[T *table | *tempTable](
	ctx context.Context,
	cancel *query.CancelFlag,
	replacedName string,
	candidateMeta *viewMeta,
	views *nameTable[*viewMeta],
	tables *nameTable[T],
) ([]namedMetaEntry[*viewMeta], error) {
	var names [8]string
	order := appendDependentViews(names[:0], views, replacedName, true)
	return rebuildDependentViews(ctx, cancel, replacedName, candidateMeta, views, tables, order)
}

func (t *tx) stageDropView(
	ctx context.Context,
	drop *sqlast.DropViewStmt,
) (sqldriver.Result, error) {
	if drop == nil {
		return nil, fmt.Errorf("vibedb: missing DROP VIEW descriptor")
	}
	d, err := t.rlockDBForDDL(ctx)
	if err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if exists, err := checkDropViewTarget(drop, t.effectiveTablesLocked(), t.views, false, identityTable); err != nil || !exists {
		return result{}, err
	}
	if dep := firstDependentView(t.views, drop.Name, true); dep != "" {
		return nil, fmt.Errorf("%w: view %q is required by view %q; DROP dependent views first", ErrDependentObjects, drop.Name, dep)
	}
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	t.ensureViewsClonedLocked()
	t.recordBaseViewLocked(drop.Name)
	t.views.remove(drop.Name)
	ddl.markViewDropped(drop.Name)
	ddl.opCount++
	return result{}, nil
}

func (t *tx) stageCreateMaterializedView(
	ctx context.Context,
	definition *sqlast.CreateViewStmt,
) (sqldriver.Result, error) {
	name := definition.Name
	if err := validateCatalogTableName(name); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE MATERIALIZED VIEW: %w", err)
	}
	d, err := t.rlockDBForDDL(ctx)
	if err != nil {
		return nil, err
	}
	effTables := t.effectiveTablesLocked()
	if skip, err := checkCreateMatViewName(definition, effTables, t.views, t.effectivePropertyGraphsLocked(), isTableMatView); err != nil || skip {
		d.mu.RUnlock()
		return result{}, err
	}
	if effTables.len()+1 > maxCatalogTables {
		d.mu.RUnlock()
		return nil, fmt.Errorf("%w: maximum is %d", ErrTooManyTables, maxCatalogTables)
	}
	validated, err := buildViewMeta(
		ctx, t.conn.exec.Options.Cancel, name, definition.QuerySQL, definition.Columns,
		t.views, effTables, definition.QueryPos,
	)
	d.mu.RUnlock()
	if err != nil {
		return nil, err
	}

	var docs []seedDocument
	if !definition.WithNoData {
		docs, err = t.conn.collectMaterializedViewRows(ctx, definition.QuerySQL, validated.Outputs)
		if err != nil {
			return nil, err
		}
	}

	meta, primary, err := newMaterializedViewMeta(definition, validated.Outputs)
	if err != nil {
		return nil, err
	}
	candidate := &table{meta: meta, primary: primary}
	if err := durable.ValidateOptions(candidate.durableOptions()); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE MATERIALIZED VIEW %q: %w", name, err)
	}
	limits, err := candidate.mutationLimits()
	if err != nil {
		return nil, err
	}

	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	if err := t.prepareSavepointsForDDL(); err != nil {
		d.mu.RUnlock()
		return nil, err
	}
	ddl := t.ensureDDLState()
	t.recordBaseTableLocked(name)
	d.mu.RUnlock()

	t.ensureTables()
	state := &txTable{
		name:        name,
		incarnation: candidate,
		primaryKey:  matViewPrimaryKey,
		primary:     primary,
		limits:      limits,
	}
	state.overlaySource = query.NewFileOverlaySource(state)
	for _, doc := range docs {
		if err := t.stageKnown(state, doc.key, doc.document, false, false); err != nil {
			return nil, err
		}
	}
	t.tables.set(name, state)
	t.attachTableToSavepoints(state)
	ddl.unmarkTableDropped(name)
	ddl.setTableInfo(name, txShadowTableMeta{originName: ""})
	ddl.opCount++
	return result{}, nil
}

func (t *tx) stageDropMaterializedView(
	ctx context.Context,
	drop *sqlast.DropViewStmt,
) (sqldriver.Result, error) {
	if drop == nil {
		return nil, fmt.Errorf("vibedb: missing DROP MATERIALIZED VIEW descriptor")
	}
	name := drop.Name
	d, err := t.rlockDBForDDL(ctx)
	if err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	_, exists, err := checkDropMatViewTarget(drop, t.effectiveTablesLocked(), t.views, false, isTableMatView)
	if err != nil || !exists {
		return result{}, err
	}
	if dep := firstDependentView(t.views, name, false); dep != "" {
		return nil, fmt.Errorf("%w: materialized view %q is required by view %q; DROP dependent views first", ErrDependentObjects, name, dep)
	}
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	t.recordBaseTableLocked(name)

	t.dropShadowTableEntry(ddl, name, false)
	ddl.opCount++
	return result{}, nil
}

func (t *tx) stageRefreshMaterializedView(
	ctx context.Context,
	refresh *sqlast.RefreshMaterializedViewStmt,
) (sqldriver.Result, error) {
	name := refresh.Name
	d, err := t.rlockDBForDDL(ctx)
	if err != nil {
		return nil, err
	}
	tbl, err := checkRefreshMatViewTarget(refresh, t.effectiveTablesLocked(), t.views, false, isTableMatView)
	if err != nil {
		d.mu.RUnlock()
		return nil, err
	}
	mvQuery := tbl.meta.MaterializedView.Query
	mvOutputs := cloneStringSlice(tbl.meta.MaterializedView.Outputs)
	d.mu.RUnlock()

	var docs []seedDocument
	if !refresh.WithNoData {
		docs, err = t.conn.collectMaterializedViewRows(ctx, mvQuery, mvOutputs)
		if err != nil {
			return nil, err
		}
	}

	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	d.drainPendingConflictsLocked()
	if err := dbjob.Publish(ctx, uint64(len(docs))); err != nil {
		return nil, err
	}
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	state, err := t.ensureShadowTableMaterializedLocked(ctx, name)
	if err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	t.recordBaseTableLocked(name)

	if state.snapshot != nil {
		ddl.retainedSnapshots = appendUniqueSnapshot(ddl.retainedSnapshots, state.snapshot)
	}
	nextTable := state.incarnation.cloneShadow()
	nextTable.meta.MaterializedView.Populated = !refresh.WithNoData
	state.incarnation = nextTable
	state.truncated = true
	state.writes.clear()
	state.stagedBytes = 0
	for _, doc := range docs {
		if err := t.stageKnown(state, doc.key, doc.document, false, false); err != nil {
			return nil, err
		}
	}
	info, hasInfo := ddl.tableInfo(name)
	if !hasInfo {
		info = txShadowTableMeta{originName: name}
	}
	info.altered = true
	info.truncated = true
	ddl.setTableInfo(name, info)
	ddl.opCount++
	return result{}, nil
}

// --- Transactional Sequence DDL ---

func (t *tx) execSequenceDDL(
	ctx context.Context,
	prepared *preparedSequenceDDL,
) (sqldriver.Result, error) {
	if t.done {
		return nil, errors.New("vibedb: transaction is finished")
	}
	if prepared == nil {
		return nil, fmt.Errorf("vibedb: missing prepared sequence DDL")
	}
	if t.refusesWrites() {
		return nil, ErrReadOnlyTransaction
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	d, err := t.rlockDBForDDL(ctx)
	if err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	graphs := t.effectivePropertyGraphsLocked()
	names := sequenceNamespace{
		sequence: t.effectiveSequenceExistsLocked,
		relation: func(name string) string {
			_, hasTable := t.effectiveTableLocked(name)
			return relationKind(hasTable, t.views.get(name) != nil, graphs.get(name) != nil)
		},
		table: func(name string) (*tableMeta, bool) {
			if tbl, ok := t.effectiveTableLocked(name); ok {
				return tbl.meta, true
			}
			return nil, false
		},
	}
	names.count = d.catalog.Sequences.len()
	if t.ddl != nil {
		t.ddl.seqs.each(func(_ []byte, rec *ddlSeqRecord) bool {
			if rec.shadow != nil {
				names.count++
			}
			return true
		})
	}
	name, found, err := names.resolve(prepared)
	if err != nil {
		return nil, err
	}
	if !found || prepared.alter != nil && prepared.alter.HasOwnerTo {
		return result{}, nil
	}
	switch {
	case prepared.create != nil:
		if err := names.checkOwner(prepared.create.Options); err != nil {
			return nil, err
		}
		state, err := sequence.Create(prepared.create.Options, "BIGINT")
		if err != nil {
			return nil, err
		}
		if err := t.prepareSavepointsForDDL(); err != nil {
			return nil, err
		}
		t.createSequenceLocked(name, state)
	case prepared.alter != nil:
		opts := prepared.alter.Options
		if err := names.checkOwnerChange(name, t.sequenceLocked(name).table, opts); err != nil {
			return nil, err
		}
		if err := t.prepareSavepointsForDDL(); err != nil {
			return nil, err
		}
		if err := t.alterSequenceLocked(name, opts.HasRestart, func(s sequence.State) (sequence.State, error) { return s.Alter(opts) }); err != nil {
			return nil, err
		}
	default:
		var useErr error
		t.forEachEffectiveTableLocked(func(tableName string, tbl *table) bool {
			if err := checkSequenceUnused(name, tableName, tbl.meta); err != nil {
				useErr = err
				return false
			}
			return true
		})
		if useErr != nil {
			return nil, useErr
		}
		if err := t.prepareSavepointsForDDL(); err != nil {
			return nil, err
		}
		t.dropSequenceLocked(name)
	}
	t.ensureDDLState().opCount++
	return result{}, nil
}

// sequenceLocked returns the sequence the transaction sees under name.
func (t *tx) sequenceLocked(name string) *localSequence {
	d := t.conn.db
	if t.ddl != nil {
		if rec, ok := t.ddl.seqs.get(name); ok {
			if rec.shadow != nil {
				return rec.shadow
			}
			if rec.flags&ddlSeqDropped != 0 {
				return nil
			}
		}
	}
	meta, live := d.catalog.Sequences.get(name), d.sequence(name)
	if meta == nil || live == nil {
		return nil
	}
	return &localSequence{Sequence: live, table: meta.OwnerTable, column: meta.OwnerColumn}
}

// ownedSequencesLocked returns the sequences the transaction sees that
// column of table owns, or any column if it is empty.
func (t *tx) ownedSequencesLocked(table, column string) []string {
	var names []string
	add := func(name, ownerTable, ownerColumn string) {
		if ownerTable == table && (column == "" || ownerColumn == column) {
			names = append(names, name)
		}
	}
	ddl := t.ensureDDLState()
	ddl.seqs.each(func(key []byte, rec *ddlSeqRecord) bool {
		if rec.shadow != nil {
			add(byteview.String(key), rec.shadow.table, rec.shadow.column)
		}
		return true
	})
	for name, meta := range t.conn.db.catalog.Sequences.all {
		rec, ok := ddl.seqs.get(name)
		if !ok || (rec.shadow == nil && rec.flags&ddlSeqDropped == 0) {
			add(name, meta.OwnerTable, meta.OwnerColumn)
		}
	}
	return names
}

func (t *tx) createSequenceLocked(name string, state sequence.State) {
	t.putSequenceLocked(newLocalSequence(name, state))
}

// putSequenceLocked adds a sequence the transaction made.
func (t *tx) putSequenceLocked(seq *localSequence) {
	name := seq.Name()
	t.recordBaseSequenceLocked(name)
	ddl := t.ensureDDLState()
	rec := ddl.seqs.getOrAdd(name)
	rec.flags &^= ddlSeqDropped
	rec.shadow = seq
}

func (t *tx) dropSequenceLocked(name string) {
	t.recordBaseSequenceLocked(name)
	ddl := t.ensureDDLState()
	rec := ddl.seqs.getOrAdd(name)
	rec.shadow = nil
	rec.flags |= ddlSeqDropped
}

// alterSequenceLocked gives the transaction its own altered copy of a
// sequence, which the commit merges into the live one. restart says that
// change sets the position.
func (t *tx) alterSequenceLocked(name string, restart bool, change func(sequence.State) (sequence.State, error)) error {
	seq := t.sequenceLocked(name)
	if seq == nil {
		return fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
	}
	at := seq.Position()
	at.OwnerTable, at.OwnerColumn = seq.table, seq.column
	next, err := change(at)
	if err != nil {
		return err
	}
	t.recordBaseSequenceLocked(name)
	ddl := t.ensureDDLState()
	rec := ddl.seqs.getOrAdd(name)
	if seq.Sequence == t.conn.db.sequence(name) {
		rec.base.altered, rec.base.state = true, at
	}
	altered := seq.with(next)
	altered.restarted = altered.restarted || restart
	rec.shadow = altered
	return nil
}
