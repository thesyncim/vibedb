package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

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
	d := t.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}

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
	var pointers []string
	var primaries []vibejson.CompiledPointer
	var pointer string
	var primary vibejson.CompiledPointer
	if len(definition.PrimaryKey) == 0 {
		pointer = syntheticRowIDPath
		compiled, cpErr := vibejson.CompilePointer(pointer)
		if cpErr != nil {
			return nil, fmt.Errorf("vibedb: compile synthetic primary-key path %q: %w", pointer, cpErr)
		}
		primary = compiled
		pointers = []string{pointer}
		primaries = []vibejson.CompiledPointer{primary}
	} else {
		pkPaths := statement.Tree().CreateTable.PrimaryKey
		pointers = make([]string, len(pkPaths))
		primaries = make([]vibejson.CompiledPointer, len(pkPaths))
		for i, path := range pkPaths {
			ptr := string(path.AppendPointer(nil))
			pointers[i] = ptr
			compiled, cpErr := vibejson.CompilePointer(ptr)
			if cpErr != nil {
				return nil, fmt.Errorf("vibedb: compile primary-key path %q: %w", ptr, cpErr)
			}
			primaries[i] = compiled
			if err := validatePrimarySchema(ptr, definition.Schema); err != nil {
				return nil, fmt.Errorf("vibedb: CREATE TABLE %q primary key: %w", definition.Name, err)
			}
		}
		pointer = pointers[0]
		primary = primaries[0]
	}
	if err := d.cluster.validatePlacementLocality(definition.Name, pointers); err != nil {
		return nil, err
	}

	var uniqueIndexes []indexMeta
	if ct := statement.Tree().CreateTable; ct != nil {
		idxOrdinal := 0
		addUnique := func(paths []string) {
			if len(paths) == 0 || slices.Equal(paths, pointers) {
				return
			}
			idxOrdinal++
			uniqueIndexes = append(uniqueIndexes, indexMeta{
				Name:   fmt.Sprintf("%s_uq_%d", definition.Name, idxOrdinal),
				Paths:  paths,
				Unique: true,
			})
		}
		for _, col := range ct.Columns {
			if col.Unique && col.Path != nil {
				addUnique([]string{string(col.Path.AppendPointer(nil))})
			}
		}
		for _, uq := range ct.UniqueConstraints {
			paths := make([]string, 0, len(uq))
			for _, p := range uq {
				if p != nil {
					paths = append(paths, string(p.AppendPointer(nil)))
				}
			}
			addUnique(paths)
		}
	}

	var primaryKeysMeta []string
	var tablePrimaries []vibejson.CompiledPointer
	if len(pointers) > 1 {
		primaryKeysMeta = pointers
		tablePrimaries = primaries
	}
	schemaMetaVal := schemaMetaForCreate(definition.Schema, statement.Tree().CreateTable)
	var checkSQLs []string
	var checkNames []string
	addCheck := func(name, sqlText string) {
		if sqlText == "" {
			return
		}
		checkSQLs = append(checkSQLs, sqlText)
		checkNames = append(checkNames, name)
	}
	var createdSeqs []shadowPendingSeq
	if ct := statement.Tree().CreateTable; ct != nil {
		var funcResolver func(string) bool
		if d.wasmFuncs != nil && d.wasmFuncs.Count() > 0 {
			funcResolver = d.wasmFuncs.HasFunc
		}
		if err := validateGeneratedColumnDefsWithResolver(ct.Columns, funcResolver); err != nil {
			return nil, err
		}
		if schemaMetaVal != nil {
			var colAttrs ddlRecordMap[createTableColAttr]
			for _, col := range ct.Columns {
				if col.Path != nil {
					colPath := string(col.Path.AppendPointer(nil))
					colName := strings.TrimPrefix(colPath, "/")
					var attr *createTableColAttr
					ensureAttr := func() *createTableColAttr {
						if attr == nil {
							attr = colAttrs.getOrAdd(colPath)
						}
						return attr
					}
					if col.HasDefault && col.DefaultSQL != "" {
						ensureAttr().defaultSQL = col.DefaultSQL
					}
					if col.HasGenerated && col.GeneratedSQL != "" {
						ensureAttr().generatedSQL = col.GeneratedSQL
					}
					if col.ExactNumeric {
						ensureAttr().exactNumeric = true
					}
					if col.SQLType != "" {
						ensureAttr().sqlType = col.SQLType
					}
					if col.Serial != sqlast.SerialNone || col.Identity != sqlast.IdentityNone {
						seqName := t.allocateShadowSequenceNameLocked(definition.Name, colName, createdSeqs)
						state, seqErr := columnSequence(col.Serial, col.IdentityOptions, definition.Name, colName)
						if seqErr != nil {
							return nil, seqErr
						}
						createdSeqs = append(createdSeqs, shadowPendingSeq{name: seqName, state: state})
						a := ensureAttr()
						a.identitySeq = seqName
						if col.Serial != sqlast.SerialNone {
							a.defaultSQL = "nextval('" + escapeSQLSingleQuote(seqName) + "')"
						} else if col.Identity == sqlast.IdentityAlways {
							a.identity = "always"
						} else if col.Identity == sqlast.IdentityByDefault {
							a.identity = "by_default"
						}
					}
				}
				if col.CheckSQL != "" {
					addCheck(col.CheckName, col.CheckSQL)
				}
			}
			for i := range schemaMetaVal.Fields {
				a, ok := colAttrs.get(schemaMetaVal.Fields[i].Path)
				if !ok {
					continue
				}
				if a.defaultSQL != "" {
					schemaMetaVal.Fields[i].DefaultSQL = a.defaultSQL
				}
				if a.identity != "" {
					schemaMetaVal.Fields[i].Identity = a.identity
				}
				if a.identitySeq != "" {
					schemaMetaVal.Fields[i].IdentitySequence = a.identitySeq
				}
				if a.generatedSQL != "" {
					schemaMetaVal.Fields[i].GeneratedExpr = a.generatedSQL
				}
				if a.exactNumeric {
					schemaMetaVal.Fields[i].ExactNumeric = true
				}
				if a.sqlType != "" {
					schemaMetaVal.Fields[i].SQLType = a.sqlType
				}
			}
		} else {
			for _, col := range ct.Columns {
				if col.CheckSQL != "" {
					addCheck(col.CheckName, col.CheckSQL)
				}
			}
		}
		for i, chkSQL := range ct.CheckSQLs {
			if chkSQL != "" {
				chkName := ""
				if i < len(ct.CheckNames) {
					chkName = ct.CheckNames[i]
				}
				addCheck(chkName, chkSQL)
			}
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

type createTableColAttr struct {
	defaultSQL   string
	identity     string
	identitySeq  string
	generatedSQL string
	sqlType      string
	exactNumeric bool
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
