package driver

import (
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/store"
)

// IsVirtualPGCatalogTable reports whether name refers to one of the built-in
// PostgreSQL virtual catalog tables (qualified with pg_catalog. or unqualified).
func IsVirtualPGCatalogTable(name string) bool {
	return isVirtualCatalogTable(name)
}

// BuildVirtualPGCatalogDB constructs an ephemeral in-memory store.Database
// populated with the requested virtual pg_catalog collections derived from the
// caller's catalog metadata (tables and views). Both embedded and distributed
// cluster endpoints share the exact same pg_catalog table layout and OID rules.
func BuildVirtualPGCatalogDB(tables []TableInfo, views []ViewInfo, depNames []string) (*store.Database, error) {
	snap := snapshotPGCatalogFromInfo(tables, views)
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
		col, err := db.CreateCollection(depName, store.Options{})
		if err != nil {
			return nil, err
		}
		if err := populateVirtualCatalogCollection(col, canonical, snap); err != nil {
			return nil, err
		}
	}
	return &db, nil
}

func snapshotPGCatalogFromInfo(tables []TableInfo, views []ViewInfo) *pgCatalogSnapshot {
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
			PrimaryKey: tbl.PrimaryKey,
			Checks:     slices.Clone(tbl.Checks),
		}
		if len(tbl.Columns) != 0 {
			fields := make([]schemaFieldMeta, len(tbl.Columns))
			for i, c := range tbl.Columns {
				fields[i] = schemaFieldMeta{
					Path:          c.Path,
					Types:         uint16(c.Types),
					Required:      c.Required,
					DefaultSQL:    c.DefaultSQL,
					GeneratedExpr: c.GeneratedExpr,
					SQLType:       c.SQLType,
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

		pkPtrs := tablePrimaryKeyPointers(meta)
		pkSet := make(map[string]struct{}, len(pkPtrs))
		for _, p := range pkPtrs {
			pkSet[p] = struct{}{}
		}
		cols := make([]pgCatalogColSnap, 0, len(tbl.Columns)+len(pkPtrs))
		colByPtr := make(map[string]int64, len(tbl.Columns)+len(pkPtrs))
		seenPtr := make(map[string]struct{}, len(tbl.Columns)+len(pkPtrs))
		if meta.Schema != nil {
			for _, f := range meta.Schema.Fields {
				if _, dup := seenPtr[f.Path]; dup {
					continue
				}
				seenPtr[f.Path] = struct{}{}
				attnum := int64(len(cols) + 1)
				_, isPK := pkSet[f.Path]
				cols = append(cols, pgCatalogColSnap{
					attnum:        attnum,
					name:          columnNameFromPointer(f.Path),
					pointer:       f.Path,
					pgType:        pgTypeForSchemaField(f),
					notNull:       f.Required || isPK,
					defaultSQL:    f.DefaultSQL,
					generatedExpr: f.GeneratedExpr,
				})
				colByPtr[f.Path] = attnum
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
		if len(pkPtrs) > 0 {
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
	return snap
}

func pgTypeForSchemaField(f schemaFieldMeta) pgTypeRow {
	switch strings.ToUpper(f.SQLType) {
	case "DATE":
		return pgBuiltinTypes[13] // date (1082)
	case "TIMESTAMP":
		return pgBuiltinTypes[14] // timestamp (1114)
	case "TIMESTAMPTZ":
		return pgBuiltinTypes[15] // timestamptz (1184)
	case "NUMERIC":
		return pgBuiltinTypes[16] // numeric (1700)
	case "UUID":
		return pgBuiltinTypes[17] // uuid (2950)
	case "BYTEA":
		return pgBuiltinTypes[1] // bytea (17)
	}
	if f.ExactNumeric {
		return pgBuiltinTypes[16] // numeric (1700)
	}
	return pgTypeForSchemaMask(f.Types)
}
