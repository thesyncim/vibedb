package pgwire

import (
	"fmt"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func BenchmarkCatalogMetaInitAndSnapshot(b *testing.B) {
	ddls := make([]string, 0, 20)
	for i := range 16 {
		ddls = append(ddls, fmt.Sprintf(
			"CREATE TABLE tbl_%02d (id INT PRIMARY KEY, c1 TEXT DEFAULT 'a', c2 TEXT, c3 INT, c4 INT, c5 TEXT UNIQUE, c6 INT CHECK (c6 > 0), c7 TEXT)",
			i,
		))
	}
	for i := range 4 {
		ddls = append(ddls, fmt.Sprintf("CREATE SEQUENCE seq_%02d START 1 INCREMENT 1", i))
	}

	b.ReportAllocs()
	for b.Loop() {
		reg := newCatalogMetadataRegistry()
		for _, ddl := range ddls {
			reg.recordDDL(ddl, nil)
		}
		snap := reg.snapshot()
		if snap == nil || len(snap.tables) != 16 || len(snap.sequences) != 4 {
			b.Fatalf("unexpected snapshot: %+v", snap)
		}
	}
}

func BenchmarkRowDescCatalogLookup(b *testing.B) {
	const tableCount = 32
	const colCount = 16
	tables := make([]sqldriver.TableInfo, tableCount)
	for i := range tables {
		cols := make([]sqldriver.ColumnInfo, colCount)
		for c := range cols {
			cols[c] = sqldriver.ColumnInfo{
				Path:     fmt.Sprintf("/col_%02d", c),
				Required: c == 0,
				Types:    sqlast.TypeString,
			}
		}
		tables[i] = sqldriver.TableInfo{
			Name:       fmt.Sprintf("tbl_%02d", i),
			PrimaryKey: "/col_00",
			Columns:    cols,
		}
	}
	cat := &rowDescCatalog{cached: true}
	cat.initTables(tables)
	// Warm column index for one table.
	_ = cat.ensureTableCols(15)

	ptrHit := []byte("/col_11")
	ptrMiss := []byte("/col_missing")

	b.Run("table_hit", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := cat.findTable("tbl_15"); !ok {
				b.Fatal("expected hit")
			}
		}
	})
	b.Run("table_miss", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := cat.findTable("tbl_missing"); ok {
				b.Fatal("expected miss")
			}
		}
	})
	b.Run("col_bytes_hit", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := cat.lookupTableColumnBytes(15, ptrHit); !ok {
				b.Fatal("expected hit")
			}
		}
	})
	b.Run("col_bytes_miss", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := cat.lookupTableColumnBytes(15, ptrMiss); ok {
				b.Fatal("expected miss")
			}
		}
	})
}

func BenchmarkVirtualCatalogRows(b *testing.B) {
	reg := newCatalogMetadataRegistry()
	tables := make([]sqldriver.TableInfo, 16)
	for i := range tables {
		name := fmt.Sprintf("tbl_%02d", i)
		reg.recordDDL(fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, name TEXT, email TEXT UNIQUE, age INT CHECK (age >= 0))", name), nil)
		tables[i] = sqldriver.TableInfo{
			Name:       name,
			PrimaryKey: "/id",
			Columns: []sqldriver.ColumnInfo{
				{Path: "/id", Required: true, Types: sqlast.TypeInteger},
				{Path: "/name", Types: sqlast.TypeString},
				{Path: "/email", Types: sqlast.TypeString},
				{Path: "/age", Types: sqlast.TypeInteger},
			},
			Indexes: []sqldriver.IndexInfo{
				{Name: name + "_email_key", Paths: []string{"/email"}, Unique: true},
			},
		}
	}
	meta := reg.snapshot()
	for _, view := range []string{"information_schema.columns", "information_schema.table_constraints", "pg_tables"} {
		b.Run(view, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				cols, rows := buildVirtualCatalogRowsWithMeta(view, "vibedb", "postgres", tables, nil, meta)
				if len(cols) == 0 || rows.len() == 0 {
					b.Fatalf("empty result for %s", view)
				}
			}
		})
	}
}
