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
	if tc.tables[name] != nil || c.memory != nil && (tc.sequences[name] != nil || tc.views[name] != nil || tc.propertyGraphs[name] != nil) {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableExists, name)
	}
	if len(ct.PrimaryKey) > maxPrimaryKeyColumns {
		return nil, fmt.Errorf("vibedb: CREATE TEMP TABLE supports at most %d PRIMARY KEY JSON paths", maxPrimaryKeyColumns)
	}

	syntheticPK := len(ct.PrimaryKey) == 0
	var pointer string
	var primary vibejson.CompiledPointer
	var primaryKeysMeta []string
	var tablePrimaries []vibejson.CompiledPointer

	if !syntheticPK {
		pointers := make([]string, len(ct.PrimaryKey))
		primaries := make([]vibejson.CompiledPointer, len(ct.PrimaryKey))
		for i, path := range ct.PrimaryKey {
			ptr := string(path.AppendPointer(nil))
			pointers[i] = ptr
			compiled, cpErr := vibejson.CompilePointer(ptr)
			if cpErr != nil {
				return nil, fmt.Errorf("vibedb: compile primary-key path %q: %w", ptr, cpErr)
			}
			primaries[i] = compiled
			if err := validatePrimarySchema(ptr, definition.Schema); err != nil {
				return nil, fmt.Errorf("vibedb: CREATE TEMP TABLE %q primary key: %w", name, err)
			}
		}
		pointer = pointers[0]
		primary = primaries[0]
		if len(pointers) > 1 {
			primaryKeysMeta = pointers
			tablePrimaries = primaries
		}
	}

	var uniqueIndexes []indexMeta
	idxOrdinal := 0
	addUnique := func(paths []string) {
		if len(paths) == 0 || (!syntheticPK && len(paths) == 1 && len(primaryKeysMeta) == 0 && paths[0] == pointer) {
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
	if len(ct.Excludes) != 0 {
		return nil, sqlast.NewFeatureNotSupportedError(s.text, 0, "EXCLUDE constraints on temporary or memory tables are not supported")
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

	if err := validateGeneratedColumnDefs(ct.Columns); err != nil {
		return nil, err
	}

	schemaMetaVal := schemaMetaForCreate(definition.Schema, ct)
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
	var createdSeqs []tempNamedEntry[*localSequence]
	if schemaMetaVal != nil {
		type tempColAttr struct {
			path         string
			defaultSQL   string
			identity     string
			identitySeq  string
			generatedSQL string
			sqlType      string
			exactNumeric bool
		}
		var attrBuf [16]tempColAttr
		attrs := attrBuf[:0]
		if len(ct.Columns) > len(attrBuf) {
			attrs = make([]tempColAttr, 0, len(ct.Columns))
		}
		var pathBuf [64]byte
		for _, col := range ct.Columns {
			if col.Path != nil {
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
					seqName := tc.allocateOwnedSequenceName(name, colName, &createdSeqIdx)
					state, err := columnSequence(col.Serial, col.IdentityOptions, name, colName)
					if err != nil {
						return nil, err
					}
					createdSeqIdx.AddString(seqName)
					createdSeqs = append(createdSeqs, tempNamedEntry[*localSequence]{
						name: seqName,
						val:  newLocalSequence(seqName, state),
					})
					attr.identitySeq = seqName
					if col.Serial != sqlast.SerialNone {
						attr.defaultSQL = "nextval('" + escapeSQLSingleQuote(seqName) + "')"
					} else if col.Identity == sqlast.IdentityAlways {
						attr.identity = "always"
					} else if col.Identity == sqlast.IdentityByDefault {
						attr.identity = "by_default"
					}
				}
				attrs = append(attrs, attr)
			}
			if col.CheckSQL != "" {
				addCheck(col.CheckName, col.CheckSQL)
			}
		}
		var attrIdx bytemap.Table[uint32]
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
		syntheticPK: syntheticPK,
		onCommit:    ct.OnCommit,
	}
	for _, fk := range meta.ForeignKeys {
		tc.tables[fk.RefTable].incoming++
	}
	tc.epoch++
	if !c.inActiveTx() {
		tc.applyOnCommit()
	}
	return result{}, nil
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
	if tc.tables[name] != nil || c.memory != nil && (tc.sequences[name] != nil || tc.views[name] != nil || tc.propertyGraphs[name] != nil) {
		if ct.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableExists, name)
	}

	rawStmt, err := c.PrepareContext(ctx, ct.AsQuerySQL)
	if err != nil {
		return nil, err
	}
	qStmt, ok := rawStmt.(*stmt)
	if !ok {
		_ = rawStmt.Close()
		return nil, errors.New("vibedb: unexpected statement type in CREATE TEMP TABLE AS")
	}
	namedArgs := make([]sqldriver.NamedValue, len(args))
	for i, a := range args {
		namedArgs[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: a}
	}
	rowset, err := qStmt.QueryContext(ctx, namedArgs)
	if err != nil {
		_ = qStmt.Close()
		return nil, err
	}
	cols := rowset.Columns()
	if len(cols) == 0 {
		_ = rowset.Close()
		_ = qStmt.Close()
		return nil, errors.New("vibedb: CREATE TEMP TABLE AS SELECT produced no columns")
	}
	var collected [][]sqldriver.Value
	for {
		vals := make([]sqldriver.Value, len(cols))
		nextErr := rowset.Next(vals)
		if nextErr == io.EOF {
			break
		}
		if nextErr != nil {
			_ = rowset.Close()
			_ = qStmt.Close()
			return nil, nextErr
		}
		collected = append(collected, vals)
	}
	_ = rowset.Close()
	_ = qStmt.Close()

	// Build schema without forcing a primary key so duplicate rows from SELECT
	// are preserved identically to PostgreSQL CREATE TEMP TABLE ... AS SELECT.
	var schema *store.Schema
	var schemaMetaVal *schemaMeta
	wholeDoc := len(cols) == 1 && cols[0] == sqlast.DocumentColumn
	if !wholeDoc {
		fields := make([]store.SchemaField, len(cols))
		for i, col := range cols {
			fields[i] = store.SchemaField{
				Path:     "/" + col,
				Types:    store.SchemaAny,
				Required: false,
			}
		}
		compiled, err := store.CompileSchema(store.SchemaDefinition{
			Root:   store.SchemaObject,
			Fields: fields,
		})
		if err != nil {
			return nil, fmt.Errorf("vibedb: CREATE TEMP TABLE AS %q: %w", name, err)
		}
		schema = compiled
		schemaMetaVal = schemaMetaFrom(schema)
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
		var doc []byte
		if wholeDoc {
			switch v := r[0].(type) {
			case []byte:
				doc = append([]byte(nil), v...)
			case string:
				doc = []byte(v)
			default:
				return nil, fmt.Errorf("vibedb: CREATE TEMP TABLE AS expected JSON document, got %T", r[0])
			}
		} else {
			var buf []byte
			buf = append(buf, '{')
			for i := range cols {
				if i > 0 {
					buf = append(buf, ',')
				}
				buf = append(buf, colKeyJSON[i]...)
				buf = append(buf, ':')
				var encErr error
				buf, encErr = appendScalarJSON(buf, r[i])
				if encErr != nil {
					return nil, encErr
				}
			}
			buf = append(buf, '}')
			doc = buf
		}
		key := tbl.nextSyntheticKey()
		tbl.rows.insert(key, doc)
	}

	tc.tables[name] = tbl
	tc.epoch++
	if !c.inActiveTx() {
		tc.applyOnCommit()
	}
	return result{affected: int64(len(collected))}, nil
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
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{}, nil
}

func (c *conn) execTruncateTempTables(ctx context.Context, trunc *sqlast.TruncateStmt) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if trunc == nil {
		return nil, errors.New("vibedb: internal TRUNCATE AST is nil")
	}
	names := trunc.Tables
	if len(names) == 0 && trunc.Table != "" {
		names = []string{trunc.Table}
	}
	var single [1]*tempTable
	var singleName [1]string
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
	if !c.inActiveTx() && c.temps != nil {
		c.temps.applyOnCommit()
	}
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
	c.temps.epoch++
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{}, nil
}

func (c *conn) execDropTempIndex(ctx context.Context, drop *sqlast.DropIndexStmt) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if drop == nil {
		return nil, errors.New("vibedb: internal DROP INDEX AST is nil")
	}
	var target *tempTable
	if drop.HasTable {
		tbl, _, _ := c.temps.lookup(drop.Table)
		if tbl == nil {
			if drop.IfExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrTableNotFound, drop.Table)
		}
		target = tbl
	} else if c.temps != nil {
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
	}
	if target == nil {
		if drop.IfExists {
			return result{}, nil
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
	c.temps.epoch++
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{}, nil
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
	switch def.Action {
	case sqlast.AlterRenameTable, sqlast.AlterRenameColumn, sqlast.AlterDropColumn, sqlast.AlterSetType, sqlast.AlterDropNotNull, sqlast.AlterDropConstraint:
		if c.memory != nil && len(c.temps.propertyGraphs) != 0 {
			if dep := firstDependentMemoryPropertyGraph(c.temps.propertyGraphs, bare); dep != "" {
				if def.Action == sqlast.AlterRenameTable {
					return nil, fmt.Errorf("%w: cannot rename table %q because property graph %q depends on it", ErrDependentObjects, bare, dep)
				}
				return nil, fmt.Errorf("%w: cannot alter table %q because property graph %q depends on it", ErrDependentObjects, bare, dep)
			}
		}
		if def.Action == sqlast.AlterDropNotNull || def.Action == sqlast.AlterDropConstraint {
			break
		}
		if tbl.incoming > 0 || len(tbl.fks) > 0 {
			return nil, fmt.Errorf("%w: ALTER would invalidate memory foreign keys", ErrDependentObjects)
		}
		if err := c.temps.checkViewDependents(bare, false); err != nil {
			return nil, err
		}
	}
	limits := tempMutationLimits()
	next := tbl.clone()

	switch def.Action {
	case sqlast.AlterAddColumn:
		var fields []store.SchemaField
		if next.meta.Schema != nil {
			fields = make([]store.SchemaField, len(next.meta.Schema.Fields))
			for i, f := range next.meta.Schema.Fields {
				fields[i] = store.SchemaField{Path: f.Path, Types: store.SchemaType(f.Types), Required: f.Required}
			}
		}
		for _, f := range fields {
			if f.Path == def.Field.Path {
				if def.IfNotExists {
					return result{}, nil
				}
				return nil, fmt.Errorf("%w: %q", ErrColumnExists, def.Field.Path)
			}
		}
		fields = append(fields, def.Field)
		schema, err := store.CompileSchema(store.SchemaDefinition{Root: store.SchemaObject, Fields: fields})
		if err != nil {
			return nil, fmt.Errorf("vibedb: ALTER TABLE ADD COLUMN: %w", err)
		}
		if !next.syntheticPK {
			if err := validatePrimarySchema(next.meta.PrimaryKey, schema); err != nil {
				return nil, fmt.Errorf("vibedb: ALTER TABLE primary key: %w", err)
			}
		}
		prevMeta := next.meta.Schema
		next.meta.Schema = schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(next.meta.Schema, prevMeta)
		next.schema = schema
		added, err := newAddedColumn(&alt.Column, c.exprEnv())
		if err != nil {
			return nil, err
		}
		if added.ownsSequence() {
			sequence := c.temps.allocateOwnedSequenceName(bare, added.key, nil)
			if err := added.newSequence(sequence, bare); err != nil {
				return nil, err
			}
		}
		added.declare(next.meta)
		if err := added.prepare(next.meta); err != nil {
			return nil, err
		}
		for key, document := range next.rows.all {
			row, err := added.rewrite(document, next.schema, limits.MaxDocumentBytes)
			if err != nil {
				return nil, err
			}
			next.rows.put(key, row)
		}
		if alt != nil && alt.Column.ForeignKey != nil {
			if err := c.addMemoryForeignKey(ctx, next, bare, *alt.Column.ForeignKey); err != nil {
				return nil, err
			}
		}
		if added.sequence != nil {
			c.temps.sequences[added.sequence.Name()] = added.sequence
		}

	case sqlast.AlterDropColumn:
		if !next.syntheticPK && isTempPKPath(next.meta, def.Field.Path) {
			return nil, fmt.Errorf("%w: cannot drop PRIMARY KEY column %q", ErrInvalidTableDefinition, def.Field.Path)
		}
		if next.meta.Schema == nil {
			if def.IfExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("vibedb: column %q does not exist", def.Field.Path)
		}
		foundIdx := -1
		fields := make([]store.SchemaField, 0, len(next.meta.Schema.Fields))
		for i, f := range next.meta.Schema.Fields {
			if f.Path == def.Field.Path {
				foundIdx = i
				continue
			}
			fields = append(fields, store.SchemaField{Path: f.Path, Types: store.SchemaType(f.Types), Required: f.Required})
		}
		if foundIdx < 0 {
			if def.IfExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("vibedb: column %q does not exist", def.Field.Path)
		}
		var schema *store.Schema
		var newMeta *schemaMeta
		if len(fields) > 0 {
			var err error
			schema, err = store.CompileSchema(store.SchemaDefinition{Root: store.SchemaObject, Fields: fields})
			if err != nil {
				return nil, err
			}
			newMeta = schemaMetaFrom(schema)
			preserveSchemaFieldMetadata(newMeta, next.meta.Schema)
		}
		next.meta.Schema = newMeta
		next.meta.invalidateCompiledConstraints()
		next.schema = schema
		// Drop column field from existing rows.
		colName, ok := unescapeTopLevelPointerKey(def.Field.Path)
		if !ok {
			return nil, fmt.Errorf("vibedb: DROP COLUMN requires a top-level field")
		}
		for k, doc := range next.rows.all {
			updated, err := RewriteJSONDocumentDropColumn(doc, colName, limits.MaxDocumentBytes)
			if err != nil {
				return nil, err
			}
			next.rows.put(k, updated)
		}
		if c.memory != nil {
			c.temps.alterOwnedSequenceColumn(bare, colName, "")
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
		if err := mutateTempColumnField(next, def.Field.Path, func(f *store.SchemaField) error {
			newTypes := def.Field.Types
			if !f.Required {
				newTypes |= store.SchemaNull
			}
			f.Types = newTypes
			return nil
		}); err != nil {
			return nil, err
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
		if err := c.revalidateTempTableRows(next, limits); err != nil {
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
		if !next.syntheticPK && isTempPKPath(next.meta, def.Field.Path) {
			return nil, fmt.Errorf("vibedb: ALTER TABLE cannot rename primary key column %q", def.Field.Path)
		}
		oldCol, ok := unescapeTopLevelPointerKey(def.Field.Path)
		if !ok {
			return nil, fmt.Errorf("vibedb: RENAME COLUMN requires a top-level field")
		}
		newPtr := string(appendUpdateColumnPointer(nil, def.NewName))
		if err := mutateTempColumnField(next, def.Field.Path, func(f *store.SchemaField) error {
			f.Path = newPtr
			return nil
		}); err != nil {
			return nil, err
		}
		for k, doc := range next.rows.all {
			updated, err := rewriteJSONDocumentRenameColumn(doc, oldCol, def.NewName, limits.MaxDocumentBytes)
			if err != nil {
				return nil, err
			}
			next.rows.put(k, updated)
		}
		if c.memory != nil {
			c.temps.alterOwnedSequenceColumn(bare, oldCol, def.NewName)
		}

	case sqlast.AlterRenameTable:
		newName, _ := stripPGTempPrefix(def.NewName)
		if err := validateCatalogTableName(newName); err != nil {
			return nil, err
		}
		if c.temps.tables[newName] != nil || c.memory != nil && (c.temps.sequences[newName] != nil || c.temps.views[newName] != nil || c.temps.propertyGraphs[newName] != nil) {
			return nil, fmt.Errorf("%w: %q", ErrTableExists, newName)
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
		c.temps.epoch++
		if !c.inActiveTx() {
			c.temps.applyOnCommit()
		}
		return result{}, nil

	case sqlast.AlterAddConstraint:
		if alt != nil && len(alt.PrimaryKey) > 0 {
			return nil, sqlast.NewFeatureNotSupportedError(s.text, 0, "adding a primary key to a temporary or memory table is not supported")
		}
		if alt != nil && alt.Exclude != nil {
			return nil, sqlast.NewFeatureNotSupportedError(s.text, 0, "EXCLUDE constraints on temporary or memory tables are not supported")
		}
		if alt != nil && len(alt.UniqueColumns) > 0 {
			if err := addTempUniqueConstraint(next, bare, alt.NewName, alt.UniqueColumns); err != nil {
				return nil, err
			}
		}
		if alt != nil && alt.ForeignKey != nil {
			if err := c.addMemoryForeignKey(ctx, next, bare, *alt.ForeignKey); err != nil {
				return nil, err
			}
		}
		if alt != nil && alt.Column.CheckSQL != "" {
			next.meta.addCheckConstraint(alt.NewName, alt.Column.CheckSQL)
			if err := next.meta.validateRules(); err != nil {
				return nil, err
			}
			if err := c.revalidateTempTableRows(next, limits); err != nil {
				return nil, err
			}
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
	c.temps.epoch++
	if !c.inActiveTx() {
		c.temps.applyOnCommit()
	}
	return result{}, nil
}

func setTempColumnDefault(tbl *tempTable, col *sqlast.ColumnDef, value, op string) error {
	if col.Path == nil || tbl.meta.Schema == nil {
		return nil
	}
	var ptrBuf [64]byte
	ptr := col.Path.AppendPointer(ptrBuf[:0])
	ptrStr := string(ptr)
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
	if meta == nil {
		return false
	}
	if meta.PrimaryKey == ptr {
		return true
	}
	for _, pk := range meta.PrimaryKeys {
		if pk == ptr {
			return true
		}
	}
	return false
}

func mutateTempColumnField(tbl *tempTable, ptr string, mutate func(*store.SchemaField) error) error {
	if tbl.meta == nil || tbl.meta.Schema == nil {
		return fmt.Errorf("vibedb: column %q does not exist", ptr)
	}
	fields := make([]store.SchemaField, len(tbl.meta.Schema.Fields))
	foundIdx := -1
	for i, f := range tbl.meta.Schema.Fields {
		fields[i] = store.SchemaField{Path: f.Path, Types: store.SchemaType(f.Types), Required: f.Required}
		if f.Path == ptr {
			foundIdx = i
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
	if fields[foundIdx].Path != ptr {
		for _, old := range tbl.meta.Schema.Fields {
			if old.Path == ptr {
				for i := range newMeta.Fields {
					if newMeta.Fields[i].Path == fields[foundIdx].Path {
						newMeta.Fields[i].DefaultSQL = old.DefaultSQL
						newMeta.Fields[i].Identity = old.Identity
						newMeta.Fields[i].IdentitySequence = old.IdentitySequence
						newMeta.Fields[i].GeneratedExpr = old.GeneratedExpr
						newMeta.Fields[i].ExactNumeric = old.ExactNumeric
						newMeta.Fields[i].SQLType = old.SQLType
						break
					}
				}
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
			if prevIdx, dup := seen.Get(scratch); dup && pks[prevIdx] != pk {
				return fmt.Errorf("%w: index %q on table %q", ErrUniqueConstraint, idx.name, tbl.name)
			} else if !dup {
				seen.Put(scratch, uint32(len(pks)))
				pks = append(pks, pk)
			}
		}
	}
	return nil
}
