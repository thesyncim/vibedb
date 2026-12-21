package driver

import (
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/query"
	vibesql "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// SequenceInfo describes a standalone or cluster sequence exposed through
// virtual PostgreSQL catalog tables (pg_catalog.pg_sequences, pg_class, and
// information_schema.sequences).
type SequenceInfo struct {
	Catalog   string // optional database/catalog name; defaults to "vibedb"
	Name      string
	DataType  string // "SMALLINT", "INTEGER", or "BIGINT"
	Start     int64
	MinValue  int64
	MaxValue  int64
	Increment int64
	Cycle     bool
	Cache     int64
	HasLast   bool
	LastValue int64
}

// IsVirtualPGCatalogTable reports whether name refers to one of the built-in
// PostgreSQL virtual catalog tables (pg_catalog.*, unqualified pg_*, or
// information_schema.*).
func IsVirtualPGCatalogTable(name string) bool {
	return isVirtualCatalogTable(name)
}

// BuildVirtualPGCatalogDB constructs an ephemeral in-memory store.Database
// populated with the requested virtual catalog tables derived from the
// caller's catalog metadata (tables and views). Both embedded and distributed
// cluster endpoints share the exact same pg_catalog and information_schema
// layout and OID rules.
func BuildVirtualPGCatalogDB(tables []TableInfo, views []ViewInfo, depNames []string) (*store.Database, error) {
	return BuildVirtualPGCatalogDBWithSequences(tables, views, nil, depNames)
}

// BuildVirtualPGCatalogDBWithSequences constructs an ephemeral in-memory
// store.Database populated with the requested virtual pg_catalog and
// information_schema tables derived from tables, views, and cluster
// sequences.
func BuildVirtualPGCatalogDBWithSequences(
	tables []TableInfo,
	views []ViewInfo,
	sequences []SequenceInfo,
	depNames []string,
) (*store.Database, error) {
	return BuildVirtualPGCatalogDBWithCatalog(tables, views, sequences, nil, depNames)
}

func isInfoSchemaSequencesTable(name string) bool {
	return strings.EqualFold(name, "information_schema.sequences") ||
		strings.EqualFold(name, "pg_catalog.information_schema_sequences")
}

func populateInfoSchemaSequences(col *store.Table, snap *pgCatalogSnapshot, _ []SequenceInfo) error {
	return populateInfoSchemaSequencesFromSnap(col, snap)
}

// BuildVirtualPGCatalogWithFuncs builds both the ephemeral in-memory virtual
// catalog database (tables, views, sequences, and roles) and a matching
// CatalogFuncProvider from a single snapshot.
func BuildVirtualPGCatalogWithFuncs(
	tables []TableInfo,
	views []ViewInfo,
	sequences []SequenceInfo,
	roles []RoleInfo,
	depNames []string,
	dbName string,
	user string,
) (*store.Database, query.CatalogFuncProvider, error) {
	snap := snapshotPGCatalogFromInfoWithSequences(tables, views, sequences)
	if dbName != "" {
		snap.dbName = dbName
	}
	if len(roles) != 0 {
		sortedRoles := slices.Clone(roles)
		slices.SortFunc(sortedRoles, func(a, b RoleInfo) int { return strings.Compare(a.Name, b.Name) })
		for i := range sortedRoles {
			if sortedRoles[i].OID == 0 {
				sortedRoles[i].OID = snap.oids.oidFor("role:" + sortedRoles[i].Name)
			}
		}
		snap.roles = sortedRoles
	}
	var db store.Database
	seen := make(map[string]struct{}, len(depNames))
	for _, depName := range depNames {
		if _, dup := seen[depName]; dup {
			continue
		}
		seen[depName] = struct{}{}
		canonical := canonicalVirtualCatalogTable(depName)
		if canonical == "" {
			continue
		}
		col, err := db.CreateTable(depName, store.Options{})
		if err != nil {
			return nil, nil, err
		}
		if err := populateVirtualCatalogTable(col, canonical, snap); err != nil {
			return nil, nil, err
		}
	}
	return &db, newPGCatalogFuncProvider(snap, snap.catalogName(), user), nil
}

// ApplyVirtualPGCatalogOutputSchema marks text/name output columns projected
// from virtual pg_catalog and information_schema tables with
// query.OutputSQLText so pgwire emits unquoted text (OID 25) matching
// PostgreSQL and the embedded VibeDB endpoint.
func ApplyVirtualPGCatalogOutputSchema(tree *vibesql.SelectStmt, cols []query.OutputColumn) {
	isRoleTable := selectTargetsRoleCatalog(tree)
	for i := range cols {
		if cols[i].Representation != 0 || cols[i].Reduction != query.ReductionNone {
			continue
		}
		name := cols[i].Header
		if tree != nil && i < len(tree.Columns) {
			if path := tree.Columns[i].Path; path != nil && len(path.Segments) > 0 {
				if seg := path.Segments[len(path.Segments)-1]; !seg.IsIndex {
					name = seg.Key
				}
			}
		}
		switch {
		case isVirtualCatalogTextColumn(name):
			cols[i].Representation = query.OutputSQLText
		case isVirtualCatalogBoolColumn(name):
			cols[i].Representation = query.OutputSQLBool
		case isVirtualCatalogInt8Column(name, isRoleTable):
			cols[i].Reduction = query.ReductionWindowInteger
		}
	}
}

func snapshotPGCatalogFromInfoWithSequences(tables []TableInfo, views []ViewInfo, sequences []SequenceInfo) *pgCatalogSnapshot {
	snap := &pgCatalogSnapshot{
		oids:       newPGCatalogOIDAllocator(),
		tableByNam: make(map[string]*pgCatalogTableSnap, len(tables)),
	}
	sortedTables := slices.Clone(tables)
	slices.SortFunc(sortedTables, func(a, b TableInfo) int { return strings.Compare(a.Name, b.Name) })

	snap.tables = make([]pgCatalogTableSnap, 0, len(sortedTables))
	for _, tbl := range sortedTables {
		tblOID := snap.oids.oidFor("rel:" + tbl.Name)
		meta := &tableMeta{
			PrimaryKey:  tbl.PrimaryKey,
			PrimaryKeys: slices.Clone(tbl.PrimaryKeys),
			Checks:      slices.Clone(tbl.Checks),
			CheckNames:  slices.Clone(tbl.CheckNames),
		}
		for _, fk := range tbl.ForeignKeys {
			meta.ForeignKeys = append(meta.ForeignKeys, foreignKeyMeta{
				Name:       fk.Name,
				Columns:    slices.Clone(fk.Columns),
				RefTable:   fk.RefTable,
				RefColumns: slices.Clone(fk.RefColumns),
				OnDelete:   fk.OnDelete,
				OnUpdate:   fk.OnUpdate,
			})
		}
		if tbl.MaterializedView != nil {
			meta.MaterializedView = &materializedViewMeta{
				Query:     tbl.MaterializedView.Query,
				Columns:   slices.Clone(tbl.MaterializedView.Columns),
				Outputs:   slices.Clone(tbl.MaterializedView.Outputs),
				Populated: tbl.MaterializedView.Populated,
			}
		}
		var serialByPtr map[string]bool
		if len(tbl.Columns) != 0 {
			fields := make([]schemaFieldMeta, len(tbl.Columns))
			for i, c := range tbl.Columns {
				fields[i] = schemaFieldMeta{
					Path:             c.Path,
					Types:            uint16(c.Types),
					Required:         c.Required,
					DefaultSQL:       c.DefaultSQL,
					Identity:         c.Identity,
					IdentitySequence: c.IdentitySequence,
					GeneratedExpr:    c.GeneratedExpr,
					SQLType:          c.SQLType,
				}
				if c.Serial {
					if serialByPtr == nil {
						serialByPtr = make(map[string]bool, 2)
					}
					serialByPtr[c.Path] = true
				}
			}
			meta.Schema = &schemaMeta{Root: uint16(store.SchemaObject), Fields: fields}
		}
		for _, idx := range tbl.Indexes {
			meta.Indexes = append(meta.Indexes, indexMeta{
				Name:   idx.Name,
				Paths:  slices.Clone(idx.Paths),
				Unique: idx.Unique,
			})
		}

		var pkPtrs []string
		if !meta.isMaterializedView() {
			pkPtrs = tablePrimaryKeyPointers(meta)
		}
		pkSet := make(map[string]struct{}, len(pkPtrs))
		for _, p := range pkPtrs {
			pkSet[p] = struct{}{}
		}
		cols := make([]pgCatalogColSnap, 0, len(tbl.Columns)+len(pkPtrs))
		colByPtr := make(map[string]int64, len(tbl.Columns)+len(pkPtrs))
		seenPtr := make(map[string]struct{}, len(tbl.Columns)+len(pkPtrs))
		if meta.Schema != nil {
			for _, f := range meta.Schema.Fields {
				if meta.isMaterializedView() && f.Path == matViewPrimaryKey {
					continue
				}
				if _, dup := seenPtr[f.Path]; dup {
					continue
				}
				seenPtr[f.Path] = struct{}{}
				attnum := int64(len(cols) + 1)
				_, isPK := pkSet[f.Path]
				isSerial := serialByPtr[f.Path] || (f.Identity == "" && f.IdentitySequence != "")
				defaultSQL := f.DefaultSQL
				if defaultSQL == "" && isSerial && f.IdentitySequence != "" {
					defaultSQL = "nextval('" + escapeSQLSingleQuote(f.IdentitySequence) + "')"
				}
				cols = append(cols, pgCatalogColSnap{
					attnum:           attnum,
					name:             columnNameFromPointer(f.Path),
					pointer:          f.Path,
					pgType:           pgTypeForSchemaField(f),
					notNull:          f.Required || isPK,
					defaultSQL:       defaultSQL,
					identity:         f.Identity,
					identitySequence: f.IdentitySequence,
					serial:           isSerial,
					generatedExpr:    f.GeneratedExpr,
				})
				colByPtr[f.Path] = attnum
			}
		}
		if meta.isMaterializedView() && len(cols) == 0 {
			for _, outName := range meta.MaterializedView.Outputs {
				escaped := strings.ReplaceAll(strings.ReplaceAll(outName, "~", "~0"), "/", "~1")
				ptr := "/" + escaped
				if _, dup := seenPtr[ptr]; dup {
					continue
				}
				seenPtr[ptr] = struct{}{}
				attnum := int64(len(cols) + 1)
				cols = append(cols, pgCatalogColSnap{
					attnum:  attnum,
					name:    outName,
					pointer: ptr,
					pgType:  pgBuiltinTypes[18], // jsonb
				})
				colByPtr[ptr] = attnum
			}
		}
		for _, ptr := range pkPtrs {
			if _, ok := seenPtr[ptr]; ok {
				continue
			}
			seenPtr[ptr] = struct{}{}
			attnum := int64(len(cols) + 1)
			cols = append(cols, pgCatalogColSnap{
				attnum:  attnum,
				name:    columnNameFromPointer(ptr),
				pointer: ptr,
				pgType:  pgBuiltinTypes[18],
				notNull: true,
			})
			colByPtr[ptr] = attnum
		}
		for _, idx := range meta.Indexes {
			for _, ptr := range idx.Paths {
				if _, ok := seenPtr[ptr]; ok {
					continue
				}
				seenPtr[ptr] = struct{}{}
				attnum := int64(len(cols) + 1)
				cols = append(cols, pgCatalogColSnap{
					attnum:  attnum,
					name:    columnNameFromPointer(ptr),
					pointer: ptr,
					pgType:  pgBuiltinTypes[18],
				})
				colByPtr[ptr] = attnum
			}
		}
		var pkIdxOID int64
		if !meta.isMaterializedView() && len(pkPtrs) > 0 {
			pkIdxOID = snap.oids.oidFor("idx:" + tbl.Name + ":" + tbl.Name + "_pkey")
		}
		idxOIDs := make([]int64, len(meta.Indexes))
		for i, idx := range meta.Indexes {
			idxOIDs[i] = snap.oids.oidFor("idx:" + tbl.Name + ":" + idx.Name)
		}
		snap.tables = append(snap.tables, pgCatalogTableSnap{
			name:     tbl.Name,
			oid:      tblOID,
			meta:     meta,
			cols:     cols,
			colByPtr: colByPtr,
			pkIdxOID: pkIdxOID,
			idxOIDs:  idxOIDs,
		})
	}
	for i := range snap.tables {
		snap.tableByNam[snap.tables[i].name] = &snap.tables[i]
	}

	sortedViews := slices.Clone(views)
	slices.SortFunc(sortedViews, func(a, b ViewInfo) int { return strings.Compare(a.Name, b.Name) })
	snap.views = make([]pgCatalogViewSnap, 0, len(sortedViews))
	for _, v := range sortedViews {
		snap.views = append(snap.views, pgCatalogViewSnap{
			name: v.Name,
			oid:  snap.oids.oidFor("view:" + v.Name),
			meta: &viewMeta{
				Query:   v.Query,
				Columns: slices.Clone(v.Columns),
				Outputs: slices.Clone(v.Outputs),
			},
		})
	}

	if len(sequences) != 0 {
		sortedSeqs := slices.Clone(sequences)
		slices.SortFunc(sortedSeqs, func(a, b SequenceInfo) int { return strings.Compare(a.Name, b.Name) })
		snap.sequences = make([]pgCatalogSeqSnap, 0, len(sortedSeqs))
		for _, seq := range sortedSeqs {
			dt := seq.DataType
			if dt == "" {
				dt = "BIGINT"
			}
			cache := seq.Cache
			if cache < 1 {
				cache = 1
			}
			snap.sequences = append(snap.sequences, pgCatalogSeqSnap{
				catalog: seq.Catalog,
				name:    seq.Name,
				oid:     snap.oids.oidFor("seq:" + seq.Name),
				meta: sequenceMeta{
					DataType:       dt,
					Increment:      seq.Increment,
					MinValue:       seq.MinValue,
					MaxValue:       seq.MaxValue,
					Start:          seq.Start,
					Cache:          cache,
					Cycle:          seq.Cycle,
					IsCalled:       seq.HasLast,
					PersistedValue: seq.LastValue,
				},
				hasLast:   seq.HasLast,
				lastValue: seq.LastValue,
			})
		}
	}
	return snap
}

func pgTypeForSchemaField(f schemaFieldMeta) pgTypeRow {
	switch strings.ToUpper(f.SQLType) {
	case "DATE":
		return pgBuiltinTypes[13] // date (1082)
	case "TIME":
		return pgBuiltinTypes[19] // time (1083)
	case "TIMETZ":
		return pgBuiltinTypes[21] // timetz (1266)
	case "INTERVAL":
		return pgBuiltinTypes[20] // interval (1186)
	case "TIMESTAMP":
		return pgBuiltinTypes[14] // timestamp (1114)
	case "TIMESTAMPTZ":
		return pgBuiltinTypes[15] // timestamptz (1184)
	case "NUMERIC":
		return pgBuiltinTypes[16] // numeric (1700)
	case "SMALLINT":
		return pgBuiltinTypes[4] // int2 (21)
	case "INTEGER":
		return pgBuiltinTypes[5] // int4 (23)
	case "BIGINT":
		return pgBuiltinTypes[3] // int8 (20)
	case "UUID":
		return pgBuiltinTypes[17] // uuid (2950)
	case "BYTEA":
		return pgBuiltinTypes[1] // bytea (17)
	case "JSON":
		return pgBuiltinTypes[8] // json (114)
	case "JSONB":
		return pgBuiltinTypes[18] // jsonb (3802)
	}
	if f.ExactNumeric {
		return pgBuiltinTypes[16] // numeric (1700)
	}
	return pgTypeForSchemaMask(f.Types)
}
