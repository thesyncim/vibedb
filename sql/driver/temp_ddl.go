package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

// --- Temp DDL ----------------------------------------------------------------

func (c *conn) execCreateTempTable(ctx context.Context, s *stmt) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	tc := c.ensureTemps()
	ct := s.tree.CreateTable
	if ct == nil {
		return nil, errors.New("vibedb: internal CREATE TEMP TABLE AST is nil")
	}
	definition, err := s.mutation.LowerTable()
	if err != nil {
		return nil, err
	}
	name, _ := stripPGTempPrefix(definition.Name)
	if err := validateCatalogTableName(name); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TEMP TABLE: %w", err)
	}
	if tc.nameExists(name, c.memory != nil) {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableExists, name)
	}
	pointer, primary, primaryKeysMeta, tablePrimaries, err := compileTempPrimaryKeys(name, ct, definition.Schema)
	if err != nil {
		return nil, err
	}
	if len(ct.Excludes) != 0 {
		return nil, sqlast.NewFeatureNotSupportedError(s.text, 0, "EXCLUDE constraints on temporary or memory tables are not supported")
	}
	singlePKPtr := ""
	if len(ct.PrimaryKey) == 1 {
		singlePKPtr = pointer
	}
	uniqueIndexes := buildTempUniqueIndexes(name, ct, singlePKPtr)

	if err := validateGeneratedColumnDefs(ct.Columns); err != nil {
		return nil, err
	}

	schemaMetaVal := schemaMetaForCreate(definition.Schema, ct)
	createdSeqs, checkSQLs, checkNames, err := applyTempCreateColumnMeta(tc, name, ct, schemaMetaVal)
	if err != nil {
		return nil, err
	}
	meta := &tableMeta{
		PrimaryKey:  pointer,
		PrimaryKeys: primaryKeysMeta,
		Schema:      schemaMetaVal,
		Indexes:     uniqueIndexes,
		Checks:      checkSQLs,
	}
	if hasNonEmptyString(checkNames) {
		meta.CheckNames = checkNames
	}
	if err := meta.validateRules(); err != nil {
		return nil, err
	}

	var fks []memoryFK
	if c.memory != nil {
		fks, err = tc.prepareFKs(name, meta, ct)
		if err != nil {
			return nil, err
		}
	} else if len(collectCreateTableForeignKeys(ct)) != 0 {
		return nil, sqlast.NewFeatureNotSupportedError(s.text, 0, "temporary tables cannot have foreign keys")
	}
	for i := range createdSeqs {
		tc.sequences[createdSeqs[i].name] = createdSeqs[i].val
	}
	tc.tables[name] = &tempTable{
		fks:         fks,
		name:        name,
		meta:        meta,
		schema:      definition.Schema,
		primary:     primary,
		primaries:   tablePrimaries,
		syntheticPK: len(ct.PrimaryKey) == 0,
		onCommit:    ct.OnCommit,
	}
	for _, fk := range meta.ForeignKeys {
		tc.tables[fk.RefTable].incoming++
	}
	c.finishTempDDL(true)
	return result{}, nil
}

func compileTempPrimaryKeys(
	name string,
	ct *sqlast.CreateTableStmt,
	schema *store.Schema,
) (pointer string, primary vibejson.CompiledPointer, primaryKeysMeta []string, tablePrimaries []vibejson.CompiledPointer, err error) {
	if len(ct.PrimaryKey) > maxPrimaryKeyColumns {
		return "", primary, nil, nil, fmt.Errorf("vibedb: CREATE TEMP TABLE supports at most %d PRIMARY KEY JSON paths", maxPrimaryKeyColumns)
	}
	if len(ct.PrimaryKey) == 0 {
		return "", primary, nil, nil, nil
	}
	pointers := make([]string, len(ct.PrimaryKey))
	primaries := make([]vibejson.CompiledPointer, len(ct.PrimaryKey))
	for i, path := range ct.PrimaryKey {
		ptr := string(path.AppendPointer(nil))
		pointers[i] = ptr
		compiled, cpErr := vibejson.CompilePointer(ptr)
		if cpErr != nil {
			return "", primary, nil, nil, fmt.Errorf("vibedb: compile primary-key path %q: %w", ptr, cpErr)
		}
		primaries[i] = compiled
		if err := validatePrimarySchema(ptr, schema); err != nil {
			return "", primary, nil, nil, fmt.Errorf("vibedb: CREATE TEMP TABLE %q primary key: %w", name, err)
		}
	}
	pointer = pointers[0]
	primary = primaries[0]
	if len(pointers) > 1 {
		primaryKeysMeta = pointers
		tablePrimaries = primaries
	}
	return pointer, primary, primaryKeysMeta, tablePrimaries, nil
}

func buildTempUniqueIndexes(name string, ct *sqlast.CreateTableStmt, singlePKPtr string) []indexMeta {
	var uniqueIndexes []indexMeta
	idxOrdinal := 0
	addUnique := func(paths []string) {
		if len(paths) == 0 || (singlePKPtr != "" && len(paths) == 1 && paths[0] == singlePKPtr) {
			return
		}
		idxOrdinal++
		uniqueIndexes = append(uniqueIndexes, indexMeta{
			Name:   fmt.Sprintf("%s_uq_%d", name, idxOrdinal),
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
	return uniqueIndexes
}

func applyTempCreateColumnMeta(
	tc *tempCatalog,
	tableName string,
	ct *sqlast.CreateTableStmt,
	schemaMetaVal *schemaMeta,
) ([]tempNamedEntry[*localSequence], []string, []string, error) {
	type tempColAttr struct {
		path         string
		defaultSQL   string
		identity     string
		identitySeq  string
		generatedSQL string
		sqlType      string
		exactNumeric bool
	}
	var checkSQLs []string
	var checkNames []string
	addCheck := func(cname, sqlText string) {
		if sqlText == "" {
			return
		}
		checkSQLs = append(checkSQLs, sqlText)
		checkNames = append(checkNames, cname)
	}

	var createdSeqIdx bytemap.Set
	defer createdSeqIdx.Close()
	var createdSeqs []tempNamedEntry[*localSequence]
	var attrBuf [16]tempColAttr
	attrs := attrBuf[:0]
	if schemaMetaVal != nil && len(ct.Columns) > len(attrBuf) {
		attrs = make([]tempColAttr, 0, len(ct.Columns))
	}
	var pathBuf [64]byte
	for _, col := range ct.Columns {
		if schemaMetaVal != nil && col.Path != nil {
			colPath := string(col.Path.AppendPointer(pathBuf[:0]))
			colName := strings.TrimPrefix(colPath, "/")
			attr := tempColAttr{
				path:         colPath,
				exactNumeric: col.ExactNumeric,
				sqlType:      col.SQLType,
			}
			if col.HasDefault && col.DefaultSQL != "" {
				attr.defaultSQL = col.DefaultSQL
			}
			if col.HasGenerated && col.GeneratedSQL != "" {
				attr.generatedSQL = col.GeneratedSQL
			}
			if col.Serial != sqlast.SerialNone || col.Identity != sqlast.IdentityNone {
				seqName := tc.allocateOwnedSequenceName(tableName, colName, &createdSeqIdx)
				state, err := columnSequence(col.Serial, col.IdentityOptions, tableName, colName)
				if err != nil {
					return nil, nil, nil, err
				}
				createdSeqIdx.AddString(seqName)
				createdSeqs = append(createdSeqs, tempNamedEntry[*localSequence]{
					name: seqName,
					val:  newLocalSequence(seqName, state),
				})
				attr.identitySeq = seqName
				switch {
				case col.Serial != sqlast.SerialNone:
					attr.defaultSQL = "nextval('" + escapeSQLSingleQuote(seqName) + "')"
				case col.Identity == sqlast.IdentityAlways:
					attr.identity = "always"
				case col.Identity == sqlast.IdentityByDefault:
					attr.identity = "by_default"
				}
			}
			attrs = append(attrs, attr)
		}
		if col.CheckSQL != "" {
			addCheck(col.CheckName, col.CheckSQL)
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
	if schemaMetaVal == nil {
		return createdSeqs, checkSQLs, checkNames, nil
	}
	var attrIdx bytemap.Table[uint32]
	defer attrIdx.Close()
	if len(attrs) > 16 {
		attrIdx.Reserve(len(attrs))
		for i := range attrs {
			attrIdx.PutString(attrs[i].path, uint32(i))
		}
	}
	for i := range schemaMetaVal.Fields {
		f := &schemaMetaVal.Fields[i]
		pos := -1
		if attrIdx.Len() > 0 {
			if v, ok := attrIdx.GetString(f.Path); ok {
				pos = int(v)
			}
		} else {
			for j := range attrs {
				if attrs[j].path == f.Path {
					pos = j
					break
				}
			}
		}
		if pos < 0 {
			continue
		}
		a := &attrs[pos]
		if a.defaultSQL != "" {
			f.DefaultSQL = a.defaultSQL
		}
		if a.identity != "" {
			f.Identity = a.identity
		}
		if a.identitySeq != "" {
			f.IdentitySequence = a.identitySeq
		}
		if a.generatedSQL != "" {
			f.GeneratedExpr = a.generatedSQL
		}
		if a.exactNumeric {
			f.ExactNumeric = true
		}
		if a.sqlType != "" {
			f.SQLType = a.sqlType
		}
	}
	return createdSeqs, checkSQLs, checkNames, nil
}

func (c *conn) execCreateTempTableAsSelect(
	ctx context.Context,
	ct *sqlast.CreateTableStmt,
	args []any,
) (sqldriver.Result, error) {
	if ct == nil || ct.AsQuerySQL == "" {
		return nil, errors.New("vibedb: CREATE TEMP TABLE AS requires a SELECT query")
	}
	tc := c.ensureTemps()
	name, _ := stripPGTempPrefix(ct.Table)
	if tc.nameExists(name, c.memory != nil) {
		if ct.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableExists, name)
	}
	cols, collected, err := c.collectTempASSelectRows(ctx, ct.AsQuerySQL, args)
	if err != nil {
		return nil, err
	}
	schema, schemaMetaVal, wholeDoc, err := buildTempASSelectSchema(name, cols)
	if err != nil {
		return nil, err
	}
	tbl := &tempTable{
		name:        name,
		meta:        &tableMeta{Schema: schemaMetaVal},
		schema:      schema,
		syntheticPK: true,
		onCommit:    ct.OnCommit,
	}
	colKeyJSON := make([][]byte, len(cols))
	for i, col := range cols {
		colKeyJSON[i] = strconv.AppendQuote(nil, col)
	}
	for _, r := range collected {
		doc, err := encodeTempASSelectRow(colKeyJSON, wholeDoc, r)
		if err != nil {
			return nil, err
		}
		tbl.rows.insert(tbl.nextSyntheticKey(), doc)
	}
	tc.tables[name] = tbl
	c.finishTempDDL(true)
	return result{affected: int64(len(collected))}, nil
}

func (c *conn) collectTempASSelectRows(
	ctx context.Context,
	querySQL string,
	args []any,
) ([]string, [][]sqldriver.Value, error) {
	rawStmt, err := c.PrepareContext(ctx, querySQL)
	if err != nil {
		return nil, nil, err
	}
	qStmt, ok := rawStmt.(*stmt)
	if !ok {
		_ = rawStmt.Close()
		return nil, nil, errors.New("vibedb: unexpected statement type in CREATE TEMP TABLE AS")
	}
	defer func() { _ = qStmt.Close() }()

	namedArgs := make([]sqldriver.NamedValue, len(args))
	for i, a := range args {
		namedArgs[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: a}
	}
	rowset, err := qStmt.QueryContext(ctx, namedArgs)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = rowset.Close() }()

	cols := rowset.Columns()
	if len(cols) == 0 {
		return nil, nil, errors.New("vibedb: CREATE TEMP TABLE AS SELECT produced no columns")
	}
	var collected [][]sqldriver.Value
	for {
		vals := make([]sqldriver.Value, len(cols))
		nextErr := rowset.Next(vals)
		if nextErr == io.EOF {
			return cols, collected, nil
		}
		if nextErr != nil {
			return nil, nil, nextErr
		}
		collected = append(collected, vals)
	}
}

func buildTempASSelectSchema(name string, cols []string) (*store.Schema, *schemaMeta, bool, error) {
	// Build schema without forcing a primary key so duplicate rows from SELECT
	// are preserved identically to PostgreSQL CREATE TEMP TABLE ... AS SELECT.
	if len(cols) == 1 && cols[0] == sqlast.DocumentColumn {
		return nil, nil, true, nil
	}
	fields := make([]store.SchemaField, len(cols))
	for i, col := range cols {
		fields[i] = store.SchemaField{Path: "/" + col, Types: store.SchemaAny}
	}
	compiled, err := store.CompileSchema(store.SchemaDefinition{
		Root:   store.SchemaObject,
		Fields: fields,
	})
	if err != nil {
		return nil, nil, false, fmt.Errorf("vibedb: CREATE TEMP TABLE AS %q: %w", name, err)
	}
	return compiled, schemaMetaFrom(compiled), false, nil
}

func encodeTempASSelectRow(colKeyJSON [][]byte, wholeDoc bool, r []sqldriver.Value) ([]byte, error) {
	if wholeDoc {
		switch v := r[0].(type) {
		case []byte:
			return append([]byte(nil), v...), nil
		case string:
			return []byte(v), nil
		default:
			return nil, fmt.Errorf("vibedb: CREATE TEMP TABLE AS expected JSON document, got %T", r[0])
		}
	}
	buf := []byte{'{'}
	for i, keyJSON := range colKeyJSON {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, keyJSON...)
		buf = append(buf, ':')
		var err error
		buf, err = appendScalarJSON(buf, r[i])
		if err != nil {
			return nil, err
		}
	}
	return append(buf, '}'), nil
}

func (c *conn) execDropTempTable(ctx context.Context, drop *sqlast.DropTableStmt) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if drop == nil {
		return nil, errors.New("vibedb: internal DROP TABLE AST is nil")
	}
	tbl, bare, _ := c.temps.lookup(drop.Table)
	if tbl == nil {
		if c.memory != nil && c.temps.propertyGraphs[bare] != nil {
			return nil, wrongPropertyGraphObjectType("DROP TABLE", bare, drop.Pos)
		}
		if drop.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, drop.Table)
	}
	if drop.Cascade {
		if err := c.temps.checkMatViewDependents(bare, false); err != nil {
			return nil, err
		}
		for _, dep := range dependentViews(c.temps.views, bare, false) {
			delete(c.temps.views, dep)
		}
	} else if err := c.temps.checkViewDependents(bare, false); err != nil {
		return nil, err
	}
	if c.memory != nil && len(c.temps.propertyGraphs) != 0 {
		if drop.Cascade {
			for name, p := range c.temps.propertyGraphs {
				if p != nil && (p.Vertices == bare || p.Edges == bare) {
					delete(c.temps.propertyGraphs, name)
				}
			}
		} else if dep := firstDependentMemoryPropertyGraph(c.temps.propertyGraphs, bare); dep != "" {
			return nil, fmt.Errorf("%w: table %q is required by property graph %q; drop the property graph or use DROP TABLE ... CASCADE", ErrDependentObjects, bare, dep)
		}
	}
	if tbl.incoming > 0 {
		if drop.Cascade {
			c.temps.dropReferencingForeignKeys(bare)
		} else if child, fk := c.temps.fkSchema().firstReferencingForeignKeyLocked(bare, true); child != "" {
			return nil, fmt.Errorf("%w: %q is referenced by %s.%s", ErrDependentObjects, bare, child, fk)
		}
	}
	c.temps.dropTableMetadata(bare)
	c.finishTempDDL(false)
	return result{}, nil
}

func (c *conn) execTruncateTempTables(ctx context.Context, trunc *sqlast.TruncateStmt) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if trunc == nil {
		return nil, errors.New("vibedb: internal TRUNCATE AST is nil")
	}
	var single [1]*tempTable
	var singleName [1]string
	names := truncateTableNames(trunc, &singleName)
	targets := single[:0]
	bareNames := singleName[:0]
	for _, rawName := range names {
		tbl, bare, explicit := c.temps.lookup(rawName)
		if tbl == nil {
			if explicit || c.db == nil {
				return nil, fmt.Errorf("%w: %q", ErrTableNotFound, rawName)
			}
			return nil, fmt.Errorf("vibedb: TRUNCATE cannot mix permanent table %q with temporary tables in one statement", rawName)
		}
		if tbl.materialization != nil {
			return nil, fmt.Errorf("%w: cannot truncate materialized view %q", ErrWrongObjectType, bare)
		}
		targets = append(targets, tbl)
		bareNames = append(bareNames, bare)
	}
	for _, tbl := range targets {
		if tbl.incoming > 0 {
			for _, ref := range c.temps.fkSchema().referencingForeignKeysLocked(tbl.name) {
				if !slices.Contains(bareNames, ref.childTable) {
					return nil, fkReferencingError(tbl.name, ref.fk.Name, ref.childTable)
				}
			}
		}
	}
	for i, tbl := range targets {
		if d := tbl.rows.columns; d != nil && !c.inActiveTx() && d.schema == tbl.meta.Schema && d.resetForReuse() {
			c.temps.recycled = d
		}
		tbl.truncateRows()
		if trunc.RestartIdentity && c.temps != nil {
			for seqName, seq := range c.temps.sequences {
				if seq.table == bareNames[i] {
					state, err := restartSequence(seq.Position())
					if err != nil {
						return nil, err
					}
					c.temps.sequences[seqName] = seq.with(state)
				}
			}
		}
	}
	c.finishTempDDL(false)
	return result{}, nil
}

func (c *conn) execCreateTempIndex(ctx context.Context, s *stmt) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	def, err := s.mutation.LowerIndex()
	if err != nil {
		return nil, err
	}
	tbl, _, _ := c.temps.lookup(def.Table)
	if tbl == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, def.Table)
	}
	idxName := def.Definition.Name
	for _, existing := range tbl.meta.Indexes {
		if existing.Name == idxName {
			if def.IfNotExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrIndexExists, idxName)
		}
	}
	method := ""
	if def.Definition.Kind == store.IndexTin {
		if _, err := store.CompileTinDefinition(def.Definition); err != nil {
			return nil, err
		}
		method = "tin"
	}
	newIdx := indexMeta{
		Name:   idxName,
		Paths:  slices.Clone(def.Definition.Paths),
		Method: method,
		Unique: def.Unique,
	}
	if def.Unique {
		if err := validateTempUniqueIndexOverDocs(tbl, []indexMeta{newIdx}, &tbl.rows); err != nil {
			return nil, err
		}
	}
	tbl.meta.Indexes = append(tbl.meta.Indexes, newIdx)
	c.finishTempDDL(true)
	return result{}, nil
}

func (c *conn) execDropTempIndex(ctx context.Context, drop *sqlast.DropIndexStmt) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if drop == nil {
		return nil, errors.New("vibedb: internal DROP INDEX AST is nil")
	}
	target, err := c.findTempIndexTarget(drop)
	if err != nil {
		return nil, err
	}
	if target == nil {
		if drop.IfExists {
			return result{}, nil
		}
		if drop.HasTable {
			return nil, fmt.Errorf("%w: %q", ErrTableNotFound, drop.Table)
		}
		return nil, fmt.Errorf("%w: %q", ErrIndexNotFound, drop.Name)
	}
	if target.incoming != 0 {
		for _, ref := range c.temps.fkSchema().referencingForeignKeysLocked(target.name) {
			if _, name, _, ok := matchUniqueBacking(target.meta, ref.fk.RefColumns); ok && name == drop.Name {
				return nil, ErrDependentObjects
			}
		}
	}
	found := false
	next := target.meta.Indexes[:0]
	for _, idx := range target.meta.Indexes {
		if idx.Name == drop.Name {
			found = true
			continue
		}
		next = append(next, idx)
	}
	if !found {
		if drop.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrIndexNotFound, drop.Name)
	}
	target.meta.Indexes = next
	c.finishTempDDL(true)
	return result{}, nil
}

func (c *conn) findTempIndexTarget(drop *sqlast.DropIndexStmt) (*tempTable, error) {
	if drop.HasTable {
		tbl, _, _ := c.temps.lookup(drop.Table)
		return tbl, nil
	}
	if c.temps == nil {
		return nil, nil
	}
	var target *tempTable
	matches := 0
	for _, tbl := range c.temps.tables {
		if tbl.meta == nil {
			continue
		}
		for _, idx := range tbl.meta.Indexes {
			if idx.Name == drop.Name {
				matches++
				if matches > 1 {
					return nil, fmt.Errorf("%w: %q", ErrIndexAmbiguous, drop.Name)
				}
				target = tbl
				break
			}
		}
	}
	return target, nil
}

func (c *conn) execAlterTempTable(ctx context.Context, s *stmt) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	def, err := s.mutation.LowerAlterTable()
	if err != nil {
		return nil, err
	}
	tbl, bare, _ := c.temps.lookup(def.Table)
	if tbl == nil {
		if def.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, def.Table)
	}
	if len(tbl.meta.Triggers) > 0 {
		return nil, errTriggerDependency
	}
	alt := s.tree.AlterTable
	if c.memory == nil && alt != nil && (alt.ForeignKey != nil || alt.Column.ForeignKey != nil) {
		return nil, sqlast.NewFeatureNotSupportedError(s.text, 0, "temporary tables cannot have foreign keys")
	}
	if err := c.checkAlterTempDeps(bare, tbl, def.Action); err != nil {
		return nil, err
	}
	limits := tempMutationLimits()
	next := tbl.clone()

	switch def.Action {
	case sqlast.AlterAddColumn:
		noop, err := c.alterTempAddColumn(ctx, next, bare, def, alt, limits)
		if err != nil || noop {
			return result{}, err
		}
	case sqlast.AlterDropColumn:
		noop, err := c.alterTempDropColumn(next, bare, def, limits)
		if err != nil || noop {
			return result{}, err
		}
	case sqlast.AlterSetNotNull:
		if err := mutateTempColumnField(next, def.Field.Path, func(f *store.SchemaField) error {
			f.Required = true
			f.Types &^= store.SchemaNull
			return nil
		}); err != nil {
			return nil, err
		}
		if err := c.revalidateTempTableRows(next, limits); err != nil {
			return nil, err
		}
	case sqlast.AlterDropNotNull:
		if !next.syntheticPK && isTempPKPath(next.meta, def.Field.Path) {
			return nil, fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", ErrInvalidTableDefinition, def.Field.Path)
		}
		if err := mutateTempColumnField(next, def.Field.Path, func(f *store.SchemaField) error {
			f.Required = false
			f.Types |= store.SchemaNull
			return nil
		}); err != nil {
			return nil, err
		}
	case sqlast.AlterSetType:
		if err := c.alterTempSetType(next, def, alt, limits); err != nil {
			return nil, err
		}
	case sqlast.AlterSetDefault:
		if alt != nil {
			if err := setTempColumnDefault(next, &alt.Column, alt.Column.DefaultSQL, "have"); err != nil {
				return nil, err
			}
		}
	case sqlast.AlterDropDefault:
		if alt != nil {
			if err := setTempColumnDefault(next, &alt.Column, "", "drop"); err != nil {
				return nil, err
			}
		}
	case sqlast.AlterRenameColumn:
		if err := c.alterTempRenameColumn(next, bare, def, limits); err != nil {
			return nil, err
		}
	case sqlast.AlterRenameTable:
		if err := c.alterTempRenameTable(bare, next, def.NewName); err != nil {
			return nil, err
		}
		return result{}, nil
	case sqlast.AlterAddConstraint:
		if err := c.alterTempAddConstraint(ctx, s.text, bare, next, alt, limits); err != nil {
			return nil, err
		}
	case sqlast.AlterDropConstraint:
		if alt != nil {
			if !c.temps.dropMemoryForeignKey(next, alt.NewName) && !next.meta.dropCheckConstraint(alt.NewName) {
				if !def.IfExists && !alt.IfExists {
					return nil, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, alt.NewName, bare)
				}
			}
		}
	case sqlast.AlterRenameConstraint:
		if alt != nil {
			if next.meta.hasConstraintName(alt.NewName) {
				return nil, fmt.Errorf("%w: constraint %q for relation %q already exists", ErrConstraintExists, alt.NewName, bare)
			}
			if !next.meta.renameCheckConstraint(alt.OldName, alt.NewName) {
				return nil, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, alt.OldName, bare)
			}
		}
	}

	c.temps.tables[bare] = next
	c.finishTempDDL(true)
	return result{}, nil
}

func (c *conn) checkAlterTempDeps(bare string, tbl *tempTable, action sqlast.AlterTableAction) error {
	switch action {
	case sqlast.AlterRenameTable, sqlast.AlterRenameColumn, sqlast.AlterDropColumn, sqlast.AlterSetType, sqlast.AlterDropNotNull, sqlast.AlterDropConstraint:
	default:
		return nil
	}
	if c.memory != nil && len(c.temps.propertyGraphs) != 0 {
		if dep := firstDependentMemoryPropertyGraph(c.temps.propertyGraphs, bare); dep != "" {
			verb := "alter"
			if action == sqlast.AlterRenameTable {
				verb = "rename"
			}
			return fmt.Errorf("%w: cannot %s table %q because property graph %q depends on it", ErrDependentObjects, verb, bare, dep)
		}
	}
	if action == sqlast.AlterDropNotNull || action == sqlast.AlterDropConstraint {
		return nil
	}
	if tbl.incoming > 0 || len(tbl.fks) > 0 {
		return fmt.Errorf("%w: ALTER would invalidate memory foreign keys", ErrDependentObjects)
	}
	return c.temps.checkViewDependents(bare, false)
}

func (c *conn) alterTempAddColumn(
	ctx context.Context,
	next *tempTable,
	bare string,
	def query.AlterTableDefinition,
	alt *sqlast.AlterTableStmt,
	limits durable.Options,
) (bool, error) {
	fields := schemaFieldsFromMeta(next.meta.Schema)
	for _, f := range fields {
		if f.Path == def.Field.Path {
			if def.IfNotExists {
				return true, nil
			}
			return false, fmt.Errorf("%w: %q", ErrColumnExists, def.Field.Path)
		}
	}
	fields = append(fields, def.Field)
	schema, err := store.CompileSchema(store.SchemaDefinition{Root: store.SchemaObject, Fields: fields})
	if err != nil {
		return false, fmt.Errorf("vibedb: ALTER TABLE ADD COLUMN: %w", err)
	}
	if !next.syntheticPK {
		if err := validatePrimarySchema(next.meta.PrimaryKey, schema); err != nil {
			return false, fmt.Errorf("vibedb: ALTER TABLE primary key: %w", err)
		}
	}
	prevMeta := next.meta.Schema
	next.meta.Schema = schemaMetaFrom(schema)
	preserveSchemaFieldMetadata(next.meta.Schema, prevMeta)
	next.schema = schema
	added, err := newAddedColumn(&alt.Column, c.exprEnv())
	if err != nil {
		return false, err
	}
	if added.ownsSequence() {
		sequence := c.temps.allocateOwnedSequenceName(bare, added.key, nil)
		if err := added.newSequence(sequence, bare); err != nil {
			return false, err
		}
	}
	added.declare(next.meta)
	if err := added.prepare(next.meta); err != nil {
		return false, err
	}
	for key, document := range next.rows.all {
		row, err := added.rewrite(document, next.schema, limits.MaxDocumentBytes)
		if err != nil {
			return false, err
		}
		next.rows.put(key, row)
	}
	if alt.Column.ForeignKey != nil {
		if err := c.addMemoryForeignKey(ctx, next, bare, *alt.Column.ForeignKey); err != nil {
			return false, err
		}
	}
	if added.sequence != nil {
		c.temps.sequences[added.sequence.Name()] = added.sequence
	}
	return false, nil
}

func (c *conn) alterTempDropColumn(
	next *tempTable,
	bare string,
	def query.AlterTableDefinition,
	limits durable.Options,
) (bool, error) {
	if !next.syntheticPK && isTempPKPath(next.meta, def.Field.Path) {
		return false, fmt.Errorf("%w: cannot drop PRIMARY KEY column %q", ErrInvalidTableDefinition, def.Field.Path)
	}
	if next.meta.Schema == nil {
		if def.IfExists {
			return true, nil
		}
		return false, fmt.Errorf("vibedb: column %q does not exist", def.Field.Path)
	}
	found := false
	fields := make([]store.SchemaField, 0, len(next.meta.Schema.Fields))
	for _, f := range next.meta.Schema.Fields {
		if f.Path == def.Field.Path {
			found = true
			continue
		}
		fields = append(fields, store.SchemaField{Path: f.Path, Types: store.SchemaType(f.Types), Required: f.Required})
	}
	if !found {
		if def.IfExists {
			return true, nil
		}
		return false, fmt.Errorf("vibedb: column %q does not exist", def.Field.Path)
	}
	var schema *store.Schema
	var newMeta *schemaMeta
	if len(fields) > 0 {
		var err error
		schema, err = store.CompileSchema(store.SchemaDefinition{Root: store.SchemaObject, Fields: fields})
		if err != nil {
			return false, err
		}
		newMeta = schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(newMeta, next.meta.Schema)
	}
	next.meta.Schema = newMeta
	next.meta.invalidateCompiledConstraints()
	next.schema = schema
	colName, ok := unescapeTopLevelPointerKey(def.Field.Path)
	if !ok {
		return false, fmt.Errorf("vibedb: DROP COLUMN requires a top-level field")
	}
	for k, doc := range next.rows.all {
		updated, err := RewriteJSONDocumentDropColumn(doc, colName, limits.MaxDocumentBytes)
		if err != nil {
			return false, err
		}
		next.rows.put(k, updated)
	}
	if c.memory != nil {
		c.temps.alterOwnedSequenceColumn(bare, colName, "")
	}
	return false, nil
}

func (c *conn) alterTempSetType(
	next *tempTable,
	def query.AlterTableDefinition,
	alt *sqlast.AlterTableStmt,
	limits durable.Options,
) error {
	if err := mutateTempColumnField(next, def.Field.Path, func(f *store.SchemaField) error {
		newTypes := def.Field.Types
		if !f.Required {
			newTypes |= store.SchemaNull
		}
		f.Types = newTypes
		return nil
	}); err != nil {
		return err
	}
	if alt != nil && next.meta.Schema != nil {
		for i := range next.meta.Schema.Fields {
			if next.meta.Schema.Fields[i].Path == def.Field.Path {
				next.meta.Schema.Fields[i].ExactNumeric = alt.Column.ExactNumeric
				next.meta.Schema.Fields[i].SQLType = alt.Column.SQLType
				break
			}
		}
	}
	return c.revalidateTempTableRows(next, limits)
}

func (c *conn) alterTempRenameColumn(
	next *tempTable,
	bare string,
	def query.AlterTableDefinition,
	limits durable.Options,
) error {
	if !next.syntheticPK && isTempPKPath(next.meta, def.Field.Path) {
		return fmt.Errorf("vibedb: ALTER TABLE cannot rename primary key column %q", def.Field.Path)
	}
	oldCol, ok := unescapeTopLevelPointerKey(def.Field.Path)
	if !ok {
		return fmt.Errorf("vibedb: RENAME COLUMN requires a top-level field")
	}
	newPtr := string(appendUpdateColumnPointer(nil, def.NewName))
	if err := mutateTempColumnField(next, def.Field.Path, func(f *store.SchemaField) error {
		f.Path = newPtr
		return nil
	}); err != nil {
		return err
	}
	for k, doc := range next.rows.all {
		updated, err := rewriteJSONDocumentRenameColumn(doc, oldCol, def.NewName, limits.MaxDocumentBytes)
		if err != nil {
			return err
		}
		next.rows.put(k, updated)
	}
	if c.memory != nil {
		c.temps.alterOwnedSequenceColumn(bare, oldCol, def.NewName)
	}
	return nil
}

func (c *conn) alterTempRenameTable(bare string, next *tempTable, rawNewName string) error {
	newName, _ := stripPGTempPrefix(rawNewName)
	if err := validateCatalogTableName(newName); err != nil {
		return err
	}
	if c.temps.nameExists(newName, c.memory != nil) {
		return fmt.Errorf("%w: %q", ErrTableExists, newName)
	}
	next.name = newName
	delete(c.temps.tables, bare)
	for seqName, seq := range c.temps.sequences {
		if seq.table == bare {
			renamed := *seq
			renamed.table = newName
			c.temps.sequences[seqName] = &renamed
		}
	}
	c.temps.tables[newName] = next
	c.finishTempDDL(true)
	return nil
}

func (c *conn) alterTempAddConstraint(
	ctx context.Context,
	stmtText, bare string,
	next *tempTable,
	alt *sqlast.AlterTableStmt,
	limits durable.Options,
) error {
	if alt == nil {
		return nil
	}
	if len(alt.PrimaryKey) > 0 {
		return sqlast.NewFeatureNotSupportedError(stmtText, 0, "adding a primary key to a temporary or memory table is not supported")
	}
	if alt.Exclude != nil {
		return sqlast.NewFeatureNotSupportedError(stmtText, 0, "EXCLUDE constraints on temporary or memory tables are not supported")
	}
	if len(alt.UniqueColumns) > 0 {
		if err := addTempUniqueConstraint(next, bare, alt.NewName, alt.UniqueColumns); err != nil {
			return err
		}
	}
	// Validate and apply CHECK constraints before addMemoryForeignKey so a
	// failing CHECK cannot leave parent.incoming incremented on a live table.
	if alt.Column.CheckSQL != "" {
		next.meta.addCheckConstraint(alt.NewName, alt.Column.CheckSQL)
		if err := next.meta.validateRules(); err != nil {
			return err
		}
		if err := c.revalidateTempTableRows(next, limits); err != nil {
			return err
		}
	}
	if alt.ForeignKey != nil {
		if err := c.addMemoryForeignKey(ctx, next, bare, *alt.ForeignKey); err != nil {
			return err
		}
	}
	return nil
}

func schemaFieldsFromMeta(m *schemaMeta) []store.SchemaField {
	if m == nil {
		return nil
	}
	fields := make([]store.SchemaField, len(m.Fields))
	for i, f := range m.Fields {
		fields[i] = store.SchemaField{Path: f.Path, Types: store.SchemaType(f.Types), Required: f.Required}
	}
	return fields
}

func setTempColumnDefault(tbl *tempTable, col *sqlast.ColumnDef, value, op string) error {
	if col.Path == nil || tbl.meta.Schema == nil {
		return nil
	}
	var ptrBuf [64]byte
	ptrStr := string(col.Path.AppendPointer(ptrBuf[:0]))
	for i := range tbl.meta.Schema.Fields {
		f := &tbl.meta.Schema.Fields[i]
		if f.Path != ptrStr {
			continue
		}
		if f.GeneratedExpr != "" {
			return fmt.Errorf("%w: column %q is a generated column and cannot %s a DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptrStr, "/"), op)
		}
		if f.Identity != "" {
			return fmt.Errorf("%w: column %q is an identity column and cannot %s a DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptrStr, "/"), op)
		}
		f.DefaultSQL = value
		tbl.meta.invalidateCompiledConstraints()
		return nil
	}
	return nil
}

func isTempPKPath(meta *tableMeta, ptr string) bool {
	return meta != nil && (meta.PrimaryKey == ptr || slices.Contains(meta.PrimaryKeys, ptr))
}

func mutateTempColumnField(tbl *tempTable, ptr string, mutate func(*store.SchemaField) error) error {
	if tbl.meta == nil || tbl.meta.Schema == nil {
		return fmt.Errorf("vibedb: column %q does not exist", ptr)
	}
	fields := schemaFieldsFromMeta(tbl.meta.Schema)
	foundIdx := -1
	for i := range fields {
		if fields[i].Path == ptr {
			foundIdx = i
			break
		}
	}
	if foundIdx < 0 {
		return fmt.Errorf("vibedb: column %q does not exist", ptr)
	}
	if err := mutate(&fields[foundIdx]); err != nil {
		return err
	}
	schema, err := store.CompileSchema(store.SchemaDefinition{Root: store.SchemaObject, Fields: fields})
	if err != nil {
		return err
	}
	newMeta := schemaMetaFrom(schema)
	preserveSchemaFieldMetadata(newMeta, tbl.meta.Schema)
	if newPath := fields[foundIdx].Path; newPath != ptr {
		old := tbl.meta.Schema.Fields[foundIdx]
		for i := range newMeta.Fields {
			if newMeta.Fields[i].Path == newPath {
				copied := old
				copied.Path = newPath
				copied.Types = newMeta.Fields[i].Types
				copied.Required = newMeta.Fields[i].Required
				newMeta.Fields[i] = copied
				break
			}
		}
	}
	tbl.meta.Schema = newMeta
	tbl.meta.invalidateCompiledConstraints()
	tbl.schema = schema
	return nil
}

func (c *conn) revalidateTempTableRows(tbl *tempTable, limits durable.Options) error {
	var tape []vibejson.IndexEntry
	for k, doc := range tbl.rows.all {
		doc, err := applyGeneratedColumns(doc, tbl.meta, limits.MaxDocumentBytes, false)
		if err != nil {
			return err
		}
		if err := validateDocument(tbl.schema, doc, limits.MaxDocumentBytes, &tape); err != nil {
			return err
		}
		if err := validateCheckConstraints(tbl.meta, doc, c.sqlClock()); err != nil {
			return err
		}
		tbl.rows.put(k, doc)
	}
	return nil
}

// --- Temp DML ----------------------------------------------------------------

// addTempUniqueConstraint adds a unique index to next, a private table clone,
// after checking that its rows hold no duplicate.
func addTempUniqueConstraint(next *tempTable, bare, name string, cols []*sqlast.PathExpr) error {
	idx, err := uniqueConstraintIndex(bare, name, cols, next.meta)
	if err != nil {
		return err
	}
	if err := validateTempUniqueIndexOverDocs(next, []indexMeta{idx}, &next.rows); err != nil {
		return err
	}
	next.meta.Indexes = append(next.meta.Indexes, idx)
	return nil
}

func validateTempUniqueIndexOverDocs(tbl *tempTable, indexes []indexMeta, rows *memoryRows) error {
	compiled, err := compileUniqueIndexes(indexes)
	if err != nil {
		return err
	}
	if len(compiled) == 0 {
		return nil
	}
	var scratch []byte
	var seen bytemap.Table[uint32]
	defer seen.Close()
	seen.Reserve(rows.count)
	pks := make([]string, 0, rows.count)
	for _, idx := range compiled {
		seen.Reset()
		clear(pks)
		pks = pks[:0]
		for pk, doc := range rows.all {
			var participates bool
			scratch, participates, err = appendUniqueTupleKey(scratch[:0], doc, idx)
			if err != nil {
				return err
			}
			if !participates {
				continue
			}
			if prevIdx, dup := seen.Get(scratch); dup {
				if pks[prevIdx] != pk {
					return fmt.Errorf("%w: index %q on table %q", ErrUniqueConstraint, idx.name, tbl.name)
				}
			} else {
				seen.Put(scratch, uint32(len(pks)))
				pks = append(pks, pk)
			}
		}
	}
	return nil
}
