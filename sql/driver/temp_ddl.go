package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/bytemap"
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
	var pkPointers []string
	if len(ct.PrimaryKey) > 0 {
		if len(ct.PrimaryKey) > 1 {
			pkPointers = primaryKeysMeta
		} else {
			pkPointers = []string{pointer}
		}
	}
	uniqueIndexes := buildCreateTableUniqueIndexes(name, ct, pkPointers, false)

	if err := validateGeneratedColumnDefs(ct.Columns); err != nil {
		return nil, err
	}

	schemaMetaVal := schemaMetaForCreate(definition.Schema, ct)
	createdSeqs, checkSQLs, checkNames, err := tc.applyCreateColumnMeta(name, ct, schemaMetaVal)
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
		tc.sequences.set(createdSeqs[i].name, createdSeqs[i].val)
	}
	tc.tables.set(name, &tempTable{
		fks:         fks,
		name:        name,
		meta:        meta,
		schema:      definition.Schema,
		primary:     primary,
		primaries:   tablePrimaries,
		syntheticPK: len(ct.PrimaryKey) == 0,
		onCommit:    ct.OnCommit,
	})
	for _, fk := range meta.ForeignKeys {
		tc.tables.get(fk.RefTable).incoming++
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
	pointers, primaries, pointer, primary, err := compileTablePrimaryKeyPaths("CREATE TEMP TABLE", name, ct.PrimaryKey, schema)
	if err != nil {
		return "", primary, nil, nil, err
	}
	if len(pointers) > 1 {
		primaryKeysMeta = pointers
		tablePrimaries = primaries
	}
	return pointer, primary, primaryKeysMeta, tablePrimaries, nil
}

func (tc *tempCatalog) applyCreateColumnMeta(
	tableName string,
	ct *sqlast.CreateTableStmt,
	schemaMetaVal *schemaMeta,
) ([]namedMetaEntry[*localSequence], []string, []string, error) {
	var createdSeqIdx bytemap.Set
	defer createdSeqIdx.Close()
	var createdSeqs []namedMetaEntry[*localSequence]
	checkSQLs, checkNames, err := collectCreateTableColumnMeta(tableName, ct, schemaMetaVal, false, func(colName string, state sequenceMeta) (string, error) {
		seqName := tc.allocateOwnedSequenceName(tableName, colName, &createdSeqIdx)
		createdSeqIdx.AddString(seqName)
		createdSeqs = append(createdSeqs, namedMetaEntry[*localSequence]{
			name: seqName,
			val:  newLocalSequence(seqName, state),
		})
		return seqName, nil
	})
	if err != nil {
		return nil, nil, nil, err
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
	tc.tables.set(name, tbl)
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
		if c.memory != nil && c.temps.propertyGraphs.get(bare) != nil {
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
			c.temps.views.remove(dep)
		}
	} else if err := c.temps.checkViewDependents(bare, false); err != nil {
		return nil, err
	}
	if c.memory != nil && c.temps.propertyGraphs.len() != 0 {
		if drop.Cascade {
			for name, p := range c.temps.propertyGraphs.all {
				if p != nil && (p.Vertices == bare || p.Edges == bare) {
					c.temps.propertyGraphs.remove(name)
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
	c.syncTriggerFuncRefs()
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
			for seqName, seq := range c.temps.sequences.all {
				if seq.table == bareNames[i] {
					state, err := restartSequence(seq.Position())
					if err != nil {
						return nil, err
					}
					c.temps.sequences.set(seqName, seq.with(state))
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
		if err := tbl.validateUniqueIndexOverDocs([]indexMeta{newIdx}, &tbl.rows); err != nil {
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
			if _, name, _, ok := target.meta.matchUniqueBacking(ref.fk.RefColumns); ok && name == drop.Name {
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
	for _, tbl := range c.temps.tables.all {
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
