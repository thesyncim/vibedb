package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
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
				return nil, fmt.Errorf(
					"vibedb: CREATE TABLE %q primary key: %w",
					definition.Name, err,
				)
			}
		}
		pointer = pointers[0]
		primary = primaries[0]
	}
	if err := d.cluster.validatePlacementLocality(definition.Name, pointers); err != nil {
		return nil, err
	}
	storage, err := d.newStorageIdentityLocked()
	if err != nil {
		return nil, err
	}
	var uniqueIndexes []indexMeta
	if ct := statement.Tree().CreateTable; ct != nil {
		addUnique := func(paths []string) {
			if len(paths) == 0 || slices.Equal(paths, pointers) {
				return
			}
			colNames := make([]string, len(paths))
			for i, p := range paths {
				colNames[i] = columnNameFromPointer(p)
			}
			base := fmt.Sprintf("%s_%s_key", definition.Name, strings.Join(colNames, "_"))
			name := base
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
	var createdSequences *nameTable[*sequenceMeta]
	if ct := statement.Tree().CreateTable; ct != nil {
		var funcResolver func(string) bool
		if d.wasmFuncs != nil && d.wasmFuncs.Count() > 0 {
			funcResolver = d.wasmFuncs.HasFunc
		}
		if err := validateGeneratedColumnDefsWithResolver(ct.Columns, funcResolver); err != nil {
			return nil, err
		}
		if schemaMetaVal != nil {
			type createColumnMeta struct {
				pathOff      uint32
				pathLen      uint32
				defaultSQL   string
				identity     string
				identitySeq  string
				generatedSQL string
				sqlType      string
				exactNumeric bool
			}
			var colMetaIdx bytemap.Table[uint32]
			var colMetas []createColumnMeta
			var ptrArena []byte
			var ptrBuf []byte
			useIdx := len(ct.Columns) > 16
			lookupColMeta := func(ptr []byte) (int, bool) {
				if useIdx {
					idx, ok := colMetaIdx.Get(ptr)
					return int(idx), ok
				}
				for i := range colMetas {
					cm := &colMetas[i]
					if int(cm.pathLen) == len(ptr) && string(ptrArena[cm.pathOff:cm.pathOff+cm.pathLen]) == string(ptr) {
						return i, true
					}
				}
				return -1, false
			}
			lookupColMetaString := func(ptr string) (int, bool) {
				if useIdx {
					idx, ok := colMetaIdx.GetString(ptr)
					return int(idx), ok
				}
				for i := range colMetas {
					cm := &colMetas[i]
					if int(cm.pathLen) == len(ptr) && string(ptrArena[cm.pathOff:cm.pathOff+cm.pathLen]) == ptr {
						return i, true
					}
				}
				return -1, false
			}
			ensureColMeta := func(ptr []byte) *createColumnMeta {
				if idx, ok := lookupColMeta(ptr); ok {
					return &colMetas[idx]
				}
				off := uint32(len(ptrArena))
				ptrArena = append(ptrArena, ptr...)
				idx := len(colMetas)
				colMetas = append(colMetas, createColumnMeta{
					pathOff: off,
					pathLen: uint32(len(ptr)),
				})
				if useIdx {
					colMetaIdx.Put(ptr, uint32(idx))
				}
				return &colMetas[idx]
			}
			for _, col := range ct.Columns {
				if col.Path != nil {
					hasDef := col.HasDefault && col.DefaultSQL != ""
					hasGen := col.HasGenerated && col.GeneratedSQL != ""
					hasSeq := col.Serial != sqlast.SerialNone || col.Identity != sqlast.IdentityNone
					hasAttr := hasDef || hasGen || col.ExactNumeric || col.SQLType != "" || hasSeq
					if hasAttr {
						ptrBuf = col.Path.AppendPointer(ptrBuf[:0])
						cm := ensureColMeta(ptrBuf)
						if hasDef {
							cm.defaultSQL = col.DefaultSQL
						}
						if hasGen {
							cm.generatedSQL = col.GeneratedSQL
						}
						if col.ExactNumeric {
							cm.exactNumeric = true
						}
						if col.SQLType != "" {
							cm.sqlType = col.SQLType
						}
						if hasSeq {
							colName := strings.TrimPrefix(string(ptrBuf), "/")
							if createdSequences == nil {
								createdSequences = newNameTable[*sequenceMeta](0)
							}
							seqName := d.allocateOwnedSequenceNameLocked(definition.Name, colName, createdSequences)
							state, seqErr := columnSequence(col.Serial, col.IdentityOptions, definition.Name, colName)
							if seqErr != nil {
								return nil, seqErr
							}
							createdSequences.set(seqName, &state)
							cm.identitySeq = seqName
							if col.Serial != sqlast.SerialNone {
								cm.defaultSQL = "nextval('" + escapeSQLSingleQuote(seqName) + "')"
							} else if col.Identity == sqlast.IdentityAlways {
								cm.identity = "always"
							} else if col.Identity == sqlast.IdentityByDefault {
								cm.identity = "by_default"
							}
						}
					}
				}
				if col.CheckSQL != "" {
					chkName := col.CheckName
					if chkName == "" && col.Path != nil {
						ptrBuf = col.Path.AppendPointer(ptrBuf[:0])
						colName := columnNameFromPointer(string(ptrBuf))
						base := definition.Name + "_" + colName + "_check"
						chkName = base
						for suffix := 1; slices.Contains(checkNames, chkName); suffix++ {
							chkName = fmt.Sprintf("%s%d", base, suffix)
						}
					}
					addCheck(chkName, col.CheckSQL)
				}
			}
			if len(colMetas) > 0 {
				for i := range schemaMetaVal.Fields {
					idx, ok := lookupColMetaString(schemaMetaVal.Fields[i].Path)
					if !ok {
						continue
					}
					cm := &colMetas[idx]
					if cm.defaultSQL != "" {
						schemaMetaVal.Fields[i].DefaultSQL = cm.defaultSQL
					}
					if cm.identity != "" {
						schemaMetaVal.Fields[i].Identity = cm.identity
					}
					if cm.identitySeq != "" {
						schemaMetaVal.Fields[i].IdentitySequence = cm.identitySeq
					}
					if cm.generatedSQL != "" {
						schemaMetaVal.Fields[i].GeneratedExpr = cm.generatedSQL
					}
					if cm.exactNumeric {
						schemaMetaVal.Fields[i].ExactNumeric = true
					}
					if cm.sqlType != "" {
						schemaMetaVal.Fields[i].SQLType = cm.sqlType
					}
				}
			}
		} else {
			var ptrBuf []byte
			for _, col := range ct.Columns {
				if col.CheckSQL != "" {
					chkName := col.CheckName
					if chkName == "" && col.Path != nil {
						ptrBuf = col.Path.AppendPointer(ptrBuf[:0])
						colName := columnNameFromPointer(string(ptrBuf))
						base := definition.Name + "_" + colName + "_check"
						chkName = base
						for suffix := 1; slices.Contains(checkNames, chkName); suffix++ {
							chkName = fmt.Sprintf("%s%d", base, suffix)
						}
					}
					addCheck(chkName, col.CheckSQL)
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
			if d.catalog.ShardStore != nil || d.catalog.ReplicatedShardStore != nil {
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
