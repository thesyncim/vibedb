package driver

import (
	"slices"
	"strings"

	vibesql "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/bytemap"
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
		oids:     newPGCatalogOIDAllocator(),
		tableIdx: bytemap.NewTable[uint32](len(tables)),
	}
	sortedTables := slices.Clone(tables)
	slices.SortFunc(sortedTables, func(a, b TableInfo) int { return strings.Compare(a.Name, b.Name) })

	snap.tables = make([]pgCatalogTableSnap, 0, len(sortedTables))
	var serialSet bytemap.Set
	var pkSet bytemap.Set
	var seenPtr bytemap.Set
	for _, tbl := range sortedTables {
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
		serialSet.Reset()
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
					serialSet.AddString(c.Path)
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
			pkPtrs = meta.primaryKeyPointers()
		}
		cols, colByPtr := buildPGCatalogSchemaCols(meta, pkPtrs, &pkSet, &seenPtr, &serialSet)
		snap.tables = append(snap.tables, buildPGCatalogTableSnap(
			snap.oids, tbl.Name, meta, 0, cols, colByPtr, &seenPtr, pkPtrs,
		))
	}
	snap.indexTables()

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
					DataType:  dt,
					Increment: seq.Increment,
					MinValue:  seq.MinValue,
					MaxValue:  seq.MaxValue,
					Start:     seq.Start,
					Cache:     cache,
					Cycle:     seq.Cycle,
					Called:    seq.HasLast,
					Last:      seq.LastValue,
				},
				hasLast:   seq.HasLast,
				lastValue: seq.LastValue,
			})
		}
	}
	return snap
}

var pgSQLTypeMap = map[string]int{
	"DATE": 13, "TIME": 19, "TIMETZ": 21, "INTERVAL": 20,
	"TIMESTAMP": 14, "TIMESTAMPTZ": 15, "NUMERIC": 16,
	"SMALLINT": 4, "INTEGER": 5, "BIGINT": 3,
	"REAL": 9, "FLOAT4": 9, "FLOAT8": 10, "DOUBLE PRECISION": 10,
	"OID": 7, "NAME": 2,
	"UUID": 17, "BYTEA": 1, "JSON": 8, "JSONB": 18,
}

func pgTypeForSchemaField(f schemaFieldMeta) pgTypeRow {
	var fold foldBuffer
	if idx, ok := pgSQLTypeMap[fold.upper(f.SQLType)]; ok {
		return pgBuiltinTypes[idx]
	}
	switch kind, _ := modifiedSQLType(f.SQLType); kind {
	case typedVarchar:
		return pgBuiltinTypes[12] // varchar (1043)
	case typedBPChar:
		return pgBuiltinTypes[11] // bpchar (1042)
	case typedNumeric:
		return pgBuiltinTypes[16] // numeric (1700)
	case typedTime:
		return pgBuiltinTypes[19] // time (1083)
	case typedTimeTZ:
		return pgBuiltinTypes[21] // timetz (1266)
	}
	if f.ExactNumeric {
		return pgBuiltinTypes[16] // numeric (1700)
	}
	return pgTypeForSchemaMask(f.Types)
}
