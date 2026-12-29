package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

func (t *tx) lockDBForWriteDDL(ctx context.Context) (*database, error) {
	d := t.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	d.drainPendingConflictsLocked()
	if d.closed {
		d.mu.Unlock()
		return nil, sqldriver.ErrBadConn
	}
	return d, nil
}

func (t *tx) rlockDBForDDL(ctx context.Context) (*database, error) {
	d := t.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	if d.closed {
		d.mu.RUnlock()
		return nil, sqldriver.ErrBadConn
	}
	return d, nil
}

func (t *tx) execDDLStatement(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	if t.done {
		return nil, errors.New("vibedb: transaction is finished")
	}
	if err := t.conn.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	if t.refusesWrites() {
		return nil, ErrReadOnlyTransaction
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	switch statement.Kind() {
	case query.DDLCreateTable:
		return t.stageCreateTable(ctx, statement)
	case query.DDLDropTable:
		return t.stageDropTable(ctx, statement)
	case query.DDLAlterTable:
		return t.stageAlterTable(ctx, statement)
	case query.DDLCreateIndex:
		return t.stageCreateIndex(ctx, statement)
	case query.DDLDropIndex:
		return t.stageDropIndex(ctx, statement)
	case query.DDLTruncate:
		return t.stageTruncate(ctx, statement)
	default:
		return nil, ErrDDLInTransaction
	}
}

func (t *tx) stageCreateTable(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	definition, err := statement.LowerTable()
	if err != nil {
		return nil, err
	}
	if err := validateCatalogTableName(definition.Name); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE: %w", err)
	}
	d, err := t.rlockDBForDDL(ctx)
	if err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()

	if _, exists := t.effectiveTableLocked(definition.Name); exists {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableExists, definition.Name)
	}
	if _, exists := t.views.find(definition.Name); exists {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: relation %q is an ordinary view", ErrTableExists, definition.Name)
	}
	if _, exists := t.effectivePropertyGraphsLocked().find(definition.Name); exists {
		return nil, fmt.Errorf("%w: relation %q is a property graph", ErrTableExists, definition.Name)
	}
	if err := checkCatalogTableCount(t.effectiveTableCountLocked() + 1); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE %q: %w", definition.Name, err)
	}
	if len(definition.PrimaryKey) > maxPrimaryKeyColumns {
		return nil, fmt.Errorf("vibedb: CREATE TABLE requires at most %d PRIMARY KEY JSON paths", maxPrimaryKeyColumns)
	}
	pointers, primaries, pointer, primary, err := resolveCreateTablePrimaryKeys(definition, statement.Tree().CreateTable)
	if err != nil {
		return nil, err
	}
	if err := d.clusterRoutingState().validatePlacementLocality(definition.Name, pointers); err != nil {
		return nil, err
	}

	uniqueIndexes := buildCreateTableUniqueIndexes(definition.Name, statement.Tree().CreateTable, pointers, false)

	var primaryKeysMeta []string
	var tablePrimaries []vibejson.CompiledPointer
	if len(pointers) > 1 {
		primaryKeysMeta = pointers
		tablePrimaries = primaries
	}
	schemaMetaVal := schemaMetaForCreate(definition.Schema, statement.Tree().CreateTable)
	var checkSQLs []string
	var checkNames []string
	var createdSeqs []shadowPendingSeq
	if ct := statement.Tree().CreateTable; ct != nil {
		var funcResolver func(string) bool
		if d.wasmFuncs != nil && d.wasmFuncs.Count() > 0 {
			funcResolver = d.wasmFuncs.HasFunc
		}
		if err := validateGeneratedColumnDefsWithResolver(ct.Columns, funcResolver); err != nil {
			return nil, err
		}
		checkSQLs, checkNames, err = collectCreateTableColumnMeta(definition.Name, ct, schemaMetaVal, false, func(colName string, state sequenceMeta) (string, error) {
			seqName := t.allocateShadowSequenceNameLocked(definition.Name, colName, createdSeqs)
			createdSeqs = append(createdSeqs, shadowPendingSeq{name: seqName, state: state})
			return seqName, nil
		})
		if err != nil {
			return nil, err
		}
	}
	if !hasNonEmptyString(checkNames) {
		checkNames = nil
	}
	columnar := false
	if ct := statement.Tree().CreateTable; ct != nil && ct.AccessMethod != "" {
		switch ct.AccessMethod {
		case "columnar":
			columnar = true
		case "row", "heap", "document":
		default:
			return nil, fmt.Errorf("vibedb: unsupported table access method %q", ct.AccessMethod)
		}
	}
	meta := &tableMeta{
		PrimaryKey:  pointer,
		PrimaryKeys: primaryKeysMeta,
		Schema:      schemaMetaVal,
		Indexes:     uniqueIndexes,
		Checks:      checkSQLs,
		CheckNames:  checkNames,
		Columnar:    columnar,
	}
	if err := meta.validateRules(); err != nil {
		return nil, err
	}
	if ct := statement.Tree().CreateTable; ct != nil {
		fkDefs := collectCreateTableForeignKeys(ct)
		if len(fkDefs) > 0 {
			fks, fkErr := t.buildShadowForeignKeysMetaLocked(definition.Name, meta, fkDefs)
			if fkErr != nil {
				return nil, fkErr
			}
			meta.ForeignKeys = fks
		}
	}
	candidate := &table{
		meta: meta, schema: definition.Schema, primary: primary, primaries: tablePrimaries,
	}
	if err := candidate.initColumnarLayout(); err != nil {
		return nil, err
	}
	if err := durable.ValidateOptions(candidate.durableOptions()); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE %q cannot be represented durably: %w", definition.Name, err)
	}
	limits, err := candidate.mutationLimits()
	if err != nil {
		return nil, err
	}

	// All validation succeeded — now mutate tx shadow state cleanly.
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	t.recordBaseTableLocked(definition.Name)

	t.ensureTables()
	state := &txTable{
		name:          definition.Name,
		incarnation:   candidate,
		primaryKey:    meta.PrimaryKey,
		primaryKeys:   primaryKeysMeta,
		primary:       primary,
		schema:        definition.Schema,
		uniqueIndexes: cloneUniqueIndexMeta(meta.Indexes),
		limits:        limits,
	}
	state.overlaySource = query.NewFileOverlaySource(state)
	t.tables.set(definition.Name, state)
	t.attachTableToSavepoints(state)

	ddl.unmarkTableDropped(definition.Name)
	ddl.setTableInfo(definition.Name, txShadowTableMeta{originName: ""})
	for i := range createdSeqs {
		t.createSequenceLocked(createdSeqs[i].name, createdSeqs[i].state)
	}
	ddl.opCount++
	return result{}, nil
}

type shadowPendingSeq struct {
	name  string
	state sequenceMeta
}

func (t *tx) allocateShadowSequenceNameLocked(owner, column string, pending []shadowPendingSeq) string {
	return columnSequenceName(owner, column, func(name string) bool {
		for i := range pending {
			if pending[i].name == name {
				return true
			}
		}
		_, hasTable := t.effectiveTableLocked(name)
		return hasTable || t.views.get(name) != nil || t.effectiveSequenceExistsLocked(name)
	})
}

// visitVisibleRows streams each row visible to the transaction.
func (state *txTable) visitVisibleRows(visit func(key string, doc []byte) error) error {
	if state == nil {
		return nil
	}
	if state.snapshot != nil && !state.truncated {
		if err := state.incarnation.rangeSnapshotRaw(state.snapshot, state.limits.MaxKeyBytes, func(key, doc []byte) error {
			ks := string(key)
			if m, shadowed := state.writes.get(ks); shadowed {
				if m.remove {
					return nil
				}
				return visit(ks, m.document())
			}
			return visit(ks, doc)
		}); err != nil {
			return err
		}
	}
	for wi := range state.writes.count() {
		key, m := state.writes.at(wi)
		if m.remove || (m.existed && !state.truncated) {
			continue
		}
		if err := visit(key, m.document()); err != nil {
			return err
		}
	}
	return nil
}
