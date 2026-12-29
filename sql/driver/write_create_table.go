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
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

func (d *database) createTableLocked(statement *query.DMLStatement) (sqldriver.Result, error) {
	return d.createTableLockedContext(backgroundContext, statement)
}

func (d *database) createTableLockedContext(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	return d.createTableLockedContextJob(ctx, statement, 0)
}
func resolveCreateTablePrimaryKeys(
	definition query.TableDefinition,
	ct *sqlast.CreateTableStmt,
) (pointers []string, primaries []vibejson.CompiledPointer, pointer string, primary vibejson.CompiledPointer, err error) {
	if len(definition.PrimaryKey) == 0 {
		pointer = syntheticRowIDPath
		primary, err = vibejson.CompilePointer(pointer)
		if err != nil {
			return nil, nil, "", vibejson.CompiledPointer{}, fmt.Errorf("vibedb: compile synthetic primary-key path %q: %w", pointer, err)
		}
		return []string{pointer}, []vibejson.CompiledPointer{primary}, pointer, primary, nil
	}
	return compileTablePrimaryKeyPaths("CREATE TABLE", definition.Name, ct.PrimaryKey, definition.Schema)
}

func compileTablePrimaryKeyPaths(
	label, tableName string,
	pkPaths []*sqlast.PathExpr,
	schema *store.Schema,
) (pointers []string, primaries []vibejson.CompiledPointer, pointer string, primary vibejson.CompiledPointer, err error) {
	pointers = make([]string, len(pkPaths))
	primaries = make([]vibejson.CompiledPointer, len(pkPaths))
	for i, path := range pkPaths {
		ptr := string(path.AppendPointer(nil))
		pointers[i] = ptr
		compiled, cpErr := vibejson.CompilePointer(ptr)
		if cpErr != nil {
			return nil, nil, "", vibejson.CompiledPointer{}, fmt.Errorf("vibedb: compile primary-key path %q: %w", ptr, cpErr)
		}
		primaries[i] = compiled
		if err := validatePrimarySchema(ptr, schema); err != nil {
			return nil, nil, "", vibejson.CompiledPointer{}, fmt.Errorf("vibedb: %s %q primary key: %w", label, tableName, err)
		}
	}
	return pointers, primaries, pointers[0], primaries[0], nil
}

func buildCreateTableUniqueIndexes(
	tableName string,
	ct *sqlast.CreateTableStmt,
	pkPointers []string,
	pgNames bool,
) []indexMeta {
	if ct == nil {
		return nil
	}
	var uniqueIndexes []indexMeta
	idxOrdinal := 0
	addUnique := func(paths []string) {
		if len(paths) == 0 || slices.Equal(paths, pkPointers) {
			return
		}
		var name string
		if pgNames {
			colNames := make([]string, len(paths))
			for i, p := range paths {
				colNames[i] = columnNameFromPointer(p)
			}
			base := fmt.Sprintf("%s_%s_key", tableName, strings.Join(colNames, "_"))
			name = base
			for suffix := 1; ; suffix++ {
				dup := false
				for _, existing := range uniqueIndexes {
					if existing.Name == name {
						dup = true
						break
					}
				}
				if !dup {
					break
				}
				name = fmt.Sprintf("%s%d", base, suffix)
			}
		} else {
			idxOrdinal++
			name = fmt.Sprintf("%s_uq_%d", tableName, idxOrdinal)
		}
		uniqueIndexes = append(uniqueIndexes, indexMeta{
			Name:   name,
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

type createTableColAttr struct {
	defaultSQL   string
	identity     string
	identitySeq  string
	generatedSQL string
	sqlType      string
	exactNumeric bool
}

func collectCreateTableColumnMeta(
	tableName string,
	ct *sqlast.CreateTableStmt,
	schemaMetaVal *schemaMeta,
	autoCheckName bool,
	onSeq func(colName string, state sequenceMeta) (string, error),
) (checkSQLs []string, checkNames []string, err error) {
	if ct == nil {
		return nil, nil, nil
	}
	addCheck := func(cname, sqlText string) {
		if sqlText == "" {
			return
		}
		checkSQLs = append(checkSQLs, sqlText)
		checkNames = append(checkNames, cname)
	}
	var colAttrs ddlRecordMap[createTableColAttr]
	var pathBuf [64]byte
	for _, col := range ct.Columns {
		if schemaMetaVal != nil && col.Path != nil {
			hasDef := col.HasDefault && col.DefaultSQL != ""
			hasGen := col.HasGenerated && col.GeneratedSQL != ""
			hasSeq := col.Serial != sqlast.SerialNone || col.Identity != sqlast.IdentityNone
			if hasDef || hasGen || col.ExactNumeric || col.SQLType != "" || hasSeq {
				colPath := string(col.Path.AppendPointer(pathBuf[:0]))
				attr := colAttrs.getOrAdd(colPath)
				if hasDef {
					attr.defaultSQL = col.DefaultSQL
				}
				if hasGen {
					attr.generatedSQL = col.GeneratedSQL
				}
				if col.ExactNumeric {
					attr.exactNumeric = true
				}
				if col.SQLType != "" {
					attr.sqlType = col.SQLType
				}
				if hasSeq {
					colName := strings.TrimPrefix(colPath, "/")
					state, seqErr := columnSequence(col.Serial, col.IdentityOptions, tableName, colName)
					if seqErr != nil {
						return nil, nil, seqErr
					}
					seqName, addErr := onSeq(colName, state)
					if addErr != nil {
						return nil, nil, addErr
					}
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
			}
		}
		if col.CheckSQL != "" {
			chkName := col.CheckName
			if autoCheckName && chkName == "" && col.Path != nil {
				colName := columnNameFromPointer(string(col.Path.AppendPointer(pathBuf[:0])))
				base := tableName + "_" + colName + "_check"
				chkName = base
				for suffix := 1; slices.Contains(checkNames, chkName); suffix++ {
					chkName = fmt.Sprintf("%s%d", base, suffix)
				}
			}
			addCheck(chkName, col.CheckSQL)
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
	if schemaMetaVal != nil {
		for i := range schemaMetaVal.Fields {
			f := &schemaMetaVal.Fields[i]
			a, ok := colAttrs.get(f.Path)
			if !ok {
				continue
			}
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
	}
	return checkSQLs, checkNames, nil
}

func (d *database) createTableLockedContextJob(
	ctx context.Context,
	statement *query.DMLStatement,
	jobID uint64,
) (sqldriver.Result, error) {
	if ct := statement.Tree().CreateTable; ct != nil && ct.PartitionOf != nil {
		return d.createPartitionChildLockedContextJob(ctx, statement, jobID)
	}
	definition, err := statement.LowerTable()
	if err != nil {
		return nil, err
	}
	if err := validateCatalogTableName(definition.Name); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE: %w", err)
	}
	if _, exists := d.tables.find(definition.Name); exists {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableExists, definition.Name)
	}
	if _, exists := d.catalog.Views.find(definition.Name); exists {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf(
			"%w: relation %q is an ordinary view", ErrTableExists, definition.Name,
		)
	}
	if _, exists := d.catalog.PropertyGraphs.find(definition.Name); exists {
		return nil, fmt.Errorf("%w: relation %q is a property graph", ErrTableExists, definition.Name)
	}
	if err := checkCatalogTableCount(d.tables.len() + 1); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE %q: %w",
			definition.Name, err)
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
	storage, err := d.newStorageIdentityLocked()
	if err != nil {
		return nil, err
	}
	uniqueIndexes := buildCreateTableUniqueIndexes(definition.Name, statement.Tree().CreateTable, pointers, true)
	var primaryKeysMeta []string
	var tablePrimaries []vibejson.CompiledPointer
	if len(pointers) > 1 {
		primaryKeysMeta = pointers
		tablePrimaries = primaries
	}
	schemaMetaVal := schemaMetaForCreate(definition.Schema, statement.Tree().CreateTable)
	var checkSQLs []string
	var checkNames []string
	var createdSequences *nameTable[*sequenceMeta]
	if ct := statement.Tree().CreateTable; ct != nil {
		var funcResolver func(string) bool
		if d.wasmFuncs != nil && d.wasmFuncs.Count() > 0 {
			funcResolver = d.wasmFuncs.HasFunc
		}
		if err := validateGeneratedColumnDefsWithResolver(ct.Columns, funcResolver); err != nil {
			return nil, err
		}
		checkSQLs, checkNames, err = collectCreateTableColumnMeta(definition.Name, ct, schemaMetaVal, true, func(colName string, state sequenceMeta) (string, error) {
			if createdSequences == nil {
				createdSequences = newNameTable[*sequenceMeta](0)
			}
			seqName := d.allocateOwnedSequenceNameLocked(definition.Name, colName, createdSequences)
			createdSequences.set(seqName, &state)
			return seqName, nil
		})
		if err != nil {
			return nil, err
		}
	}
	if !hasNonEmptyString(checkNames) {
		checkNames = nil
	}
	if createdSequences.len() > 0 {
		if err := checkCatalogSequenceCount(d.catalog.Sequences.len() + createdSequences.len()); err != nil {
			return nil, fmt.Errorf("vibedb: CREATE TABLE %q: %w", definition.Name, err)
		}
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
	var partMeta *tablePartitionMeta
	if ct := statement.Tree().CreateTable; ct != nil && (ct.PartitionBy != nil || len(ct.StorageOptions) > 0) {
		retNS, intNS, clusterBy, skipCols, optErr := parsePartitionOptions(ct.StorageOptions)
		if optErr != nil {
			return nil, optErr
		}
		if ct.PartitionBy != nil {
			keyPtr := string(ct.PartitionBy.Column.AppendPointer(nil))
			keyType := ""
			if schemaMetaVal != nil {
				for i := range schemaMetaVal.Fields {
					if schemaMetaVal.Fields[i].Path == keyPtr {
						if schemaMetaVal.Fields[i].SQLType != "" {
							keyType = schemaMetaVal.Fields[i].SQLType
						} else {
							nonNull := store.SchemaType(schemaMetaVal.Fields[i].Types) &^ store.SchemaNull
							switch nonNull {
							case store.SchemaInteger:
								keyType = "BIGINT"
							case store.SchemaNumber, store.SchemaNumber | store.SchemaInteger:
								keyType = "NUMBER"
							case store.SchemaString:
								keyType = "TEXT"
							}
						}
						break
					}
				}
			}
			partMeta = &tablePartitionMeta{
				KeyColumn:   keyPtr,
				KeyType:     keyType,
				RetentionNS: retNS,
				IntervalNS:  intNS,
				ClusterBy:   clusterBy,
				SkipColumns: skipCols,
			}
		} else if retNS != 0 || intNS != 0 || len(clusterBy) != 0 || len(skipCols) != 0 {
			return nil, errors.New("vibedb: partition WITH options (retention, partition_interval, cluster_by, skip_columns) require PARTITION BY RANGE (...)")
		}
	}
	meta := &tableMeta{
		PrimaryKey:   pointer,
		PrimaryKeys:  primaryKeysMeta,
		Schema:       schemaMetaVal,
		Indexes:      uniqueIndexes,
		Checks:       checkSQLs,
		CheckNames:   checkNames,
		Storage:      storage,
		Columnar:     columnar,
		Partitioning: partMeta,
	}
	if err := meta.validateRules(); err != nil {
		return nil, err
	}
	if ct := statement.Tree().CreateTable; ct != nil {
		fkDefs := collectCreateTableForeignKeys(ct)
		if len(fkDefs) > 0 {
			if d.catalog.hasShardStore() || d.catalog.hasReplicatedShardStore() {
				fks := make([]foreignKeyMeta, 0, len(fkDefs))
				for _, fk := range fkDefs {
					cols := make([]string, 0, len(fk.Columns))
					for _, p := range fk.Columns {
						if p != nil {
							cols = append(cols, string(p.AppendPointer(nil)))
						}
					}
					refCols := make([]string, 0, len(fk.RefColumns))
					for _, p := range fk.RefColumns {
						if p != nil {
							refCols = append(refCols, string(p.AppendPointer(nil)))
						}
					}
					name := fk.Name
					if name == "" {
						name = allocateForeignKeyName(definition.Name, cols, fks)
					}
					fks = append(fks, foreignKeyMeta{
						Name:       name,
						Columns:    cols,
						RefTable:   fk.RefTable,
						RefColumns: refCols,
						OnDelete:   referentialActionToMeta(fk.OnDelete),
						OnUpdate:   referentialActionToMeta(fk.OnUpdate),
					})
				}
				meta.ForeignKeys = fks
			} else {
				fks, fkErr := d.buildForeignKeysMetaLocked(definition.Name, meta, fkDefs)
				if fkErr != nil {
					return nil, fkErr
				}
				meta.ForeignKeys = fks
			}
		}
	}
	candidate := &table{
		meta: meta, schema: definition.Schema, primary: primary, primaries: tablePrimaries,
		schemaRev: d.nextTableSchemaRevLocked(),
	}
	if err := candidate.initColumnarLayout(); err != nil {
		return nil, err
	}
	if err := durable.ValidateOptions(candidate.durableOptions()); err != nil {
		return nil, fmt.Errorf(
			"vibedb: CREATE TABLE %q cannot be represented durably: %w",
			definition.Name, err)
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	for seqName, seqMeta := range createdSequences.all {
		d.catalog.Sequences.set(seqName, seqMeta)
	}
	d.catalog.Tables.set(definition.Name, meta)
	d.tables.set(definition.Name, candidate)
	if published, err := d.persistCatalogJobLocked(jobID); err != nil {
		if !published {
			for seqName := range createdSequences.all {
				d.catalog.Sequences.remove(seqName)
			}
			d.catalog.Tables.remove(definition.Name)
			d.tables.remove(definition.Name)
		} else {
			for seqName, seqMeta := range createdSequences.all {
				d.installSequence(seqName, *seqMeta)
			}
			d.advanceLayoutEpochLocked()
		}
		return nil, err
	}
	for seqName, seqMeta := range createdSequences.all {
		d.installSequence(seqName, *seqMeta)
	}
	if ct := statement.Tree().CreateTable; ct != nil && len(ct.Excludes) > 0 {
		if err := d.registerTableExcludeConstraintsLocked(definition.Name, d.tables.get(definition.Name), ct.Excludes); err != nil {
			return nil, err
		}
	}
	d.advanceLayoutEpochLocked()
	return result{}, nil
}
