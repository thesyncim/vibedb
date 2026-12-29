package pgwire

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestVirtualCatalogTablesQueryParsingAndRows(t *testing.T) {
	tables := []sqldriver.TableInfo{
		{
			Name:       "users",
			PrimaryKey: "/id",
			Columns: []sqldriver.ColumnInfo{
				{Path: "/id", Types: sqlast.TypeString, Required: true},
				{Path: "/email", Types: sqlast.TypeString | sqlast.TypeNull, Required: false},
			},
			Indexes: []sqldriver.IndexInfo{
				{Name: "idx_users_email", Paths: []string{"/email"}},
			},
		},
	}
	views := []sqldriver.ViewInfo{
		{Name: "active_users", Query: "SELECT id FROM users"},
	}

	// Verify parser recognizes all 6 virtual catalog tables.
	for _, q := range []string{
		`SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name`,
		`SELECT column_name, is_nullable FROM information_schema.columns WHERE table_name = 'users' ORDER BY ordinal_position`,
		`SELECT table_name, view_definition FROM information_schema.views`,
		`SELECT tablename FROM pg_tables WHERE schemaname = 'public'`,
		`SELECT viewname FROM pg_catalog.pg_views`,
		`SELECT indexname FROM pg_indexes WHERE tablename = 'users'`,
	} {
		parsed, ok := parseVirtualCatalogQuery(q)
		if !ok {
			t.Fatalf("parseVirtualCatalogQuery(%q) = false, want true", q)
		}
		cols, rows := buildVirtualCatalogRows(parsed.table, "vibedb", "postgres", tables, views)
		if len(cols) == 0 || rows.len() == 0 {
			t.Fatalf("buildVirtualCatalogRows(%q) returned empty (%d cols, %d rows)", parsed.table, len(cols), rows.len())
		}
	}

	// Verify non-catalog query is NOT intercepted.
	if _, ok := parseVirtualCatalogQuery(`SELECT * FROM users`); ok {
		t.Fatal("ordinary table users was intercepted by virtual catalog shim")
	}
}

func TestVirtualCatalogMatViewsAndPGClassClusterSnapshot(t *testing.T) {
	tables := []sqldriver.TableInfo{
		{
			Name:       "orders",
			PrimaryKey: "/id",
			Columns: []sqldriver.ColumnInfo{
				{Path: "/id", Types: sqlast.TypeInteger, Required: true},
			},
		},
		{
			Name: "mv_orders",
			Columns: []sqldriver.ColumnInfo{
				{Path: "/id", Types: sqlast.TypeAny},
				{Path: "/total", Types: sqlast.TypeAny},
			},
			Indexes: []sqldriver.IndexInfo{
				{Name: "idx_mv_orders_id", Paths: []string{"/id"}},
			},
			MaterializedView: &sqldriver.MaterializedViewInfo{
				Query:     "SELECT id, amount AS total FROM orders",
				Outputs:   []string{"id", "total"},
				Populated: true,
			},
		},
	}
	views := []sqldriver.ViewInfo{
		{Name: "v_orders", Query: "SELECT id FROM orders"},
	}

	parsed, ok := parseVirtualCatalogQuery(`SELECT schemaname, matviewname, hasindexes, ispopulated, definition FROM pg_catalog.pg_matviews`)
	if !ok {
		t.Fatal("parseVirtualCatalogQuery(pg_matviews) = false")
	}
	cols, rows := buildVirtualCatalogRows(parsed.table, "app", "postgres", tables, views)
	if len(cols) != 7 || rows.len() != 1 {
		t.Fatalf("pg_matviews cols=%d rows=%d, want 7 cols and 1 row", len(cols), rows.len())
	}
	if rows.at(0, 0).val != "public" || rows.at(0, 1).val != "mv_orders" || rows.at(0, 4).val != "true" || rows.at(0, 5).val != "true" ||
		rows.at(0, 6).val != "SELECT id, amount AS total FROM orders" {
		t.Fatalf("unexpected pg_matviews row: %+v", rows.vals)
	}

	// pg_tables excludes mv_orders while keeping orders.
	_, tblRows := buildVirtualCatalogRows("pg_tables", "app", "postgres", tables, views)
	if tblRows.len() != 1 || tblRows.at(0, 1).val != "orders" {
		t.Fatalf("pg_tables = %+v, want only orders", tblRows)
	}
}
