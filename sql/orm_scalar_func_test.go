package sql

import (
	"strings"
	"testing"
)

func TestInformationSchemaAndPGCatalogParsing(t *testing.T) {
	queries := []string{
		`SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name`,
		`SELECT table_name FROM information_schema.tables WHERE table_schema = ANY (current_schemas(false))`,
		`SELECT table_name FROM information_schema.tables WHERE table_schema = ANY (pg_catalog.current_schemas(true))`,
		`SELECT table_name FROM information_schema.tables WHERE table_schema <> ALL (current_schemas(false))`,
		`SELECT c.table_name, c.column_name, c.data_type, c.is_nullable, c.column_default
		 FROM information_schema.columns c
		 JOIN information_schema.tables t ON t.table_name = c.table_name AND t.table_schema = c.table_schema
		 WHERE c.table_schema = 'public' AND c.table_name = ?
		 ORDER BY c.ordinal_position`,
		`SELECT tc.constraint_name, kcu.column_name, ccu.table_name, ccu.column_name, rc.delete_rule, rc.update_rule
		 FROM information_schema.table_constraints tc
		 JOIN information_schema.key_column_usage kcu ON tc.constraint_name = kcu.constraint_name
		 JOIN information_schema.referential_constraints rc ON rc.constraint_name = tc.constraint_name
		 JOIN information_schema.constraint_column_usage ccu ON ccu.constraint_name = rc.unique_constraint_name
		 WHERE tc.constraint_type = 'FOREIGN KEY'`,
		`SELECT schema_name FROM information_schema.schemata ORDER BY schema_name`,
		`SELECT sequence_name, start_value, increment FROM information_schema.sequences ORDER BY sequence_name`,
		`SELECT table_name, view_definition FROM information_schema.views`,
		`SELECT c.relname, a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod) AS col_type,
		        pg_catalog.pg_get_expr(d.adbin, d.adrelid) AS col_default,
		        pg_catalog.col_description(c.oid, a.attnum) AS col_comment,
		        pg_catalog.obj_description(c.oid, 'pg_class') AS tbl_comment
		 FROM pg_catalog.pg_class c
		 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		 JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
		 LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
		 LEFT JOIN pg_catalog.pg_description desc_tbl ON desc_tbl.objoid = c.oid AND desc_tbl.objsubid = 0
		 LEFT JOIN pg_catalog.pg_am am ON am.oid = c.relam
		 WHERE n.nspname = pg_catalog.current_schema()
		   AND pg_catalog.pg_table_is_visible(c.oid)
		   AND a.attnum > 0 AND NOT a.attisdropped
		 ORDER BY c.relname, a.attnum`,
		`SELECT conname, pg_catalog.pg_get_constraintdef(oid), pg_catalog.pg_get_constraintdef(oid, true) FROM pg_catalog.pg_constraint`,
		`SELECT indexrelid, pg_catalog.pg_get_indexdef(indexrelid), pg_catalog.pg_get_indexdef(indexrelid, 1, true) FROM pg_catalog.pg_index`,
		`SELECT pg_catalog.pg_get_serial_sequence('users', 'id'), current_database(), current_schema(), current_user, session_user, version()`,
		`SELECT 'users'::regclass, 'users'::regclass::oid, 'users'::name, '16384'::pg_catalog.oid, 'abc'::pg_catalog.text`,
		`SELECT CAST('users' AS pg_catalog.regclass), CAST('42' AS pg_catalog.oid), CAST('abc' AS pg_catalog.name)`,
		`SELECT e.enumlabel FROM pg_catalog.pg_enum e JOIN pg_catalog.pg_type t ON t.oid = e.enumtypid`,
		`SELECT datname, encoding FROM pg_catalog.pg_database`,
	}
	for _, q := range queries {
		stmt, err := Parse(q)
		if err != nil {
			t.Fatalf("Parse(%q) failed: %v", q, err)
		}
		if stmt == nil {
			t.Fatalf("Parse(%q) returned nil", q)
		}
	}

	// Table ref canonicalization for information_schema.*
	stmt, err := Parse(`SELECT table_name FROM INFORMATION_SCHEMA.TABLES`)
	if err != nil {
		t.Fatalf("Parse uppercase information_schema: %v", err)
	}
	if len(stmt.From) != 1 || stmt.From[0].Name != "information_schema.tables" || !strings.EqualFold(stmt.From[0].Alias, "tables") {
		t.Fatalf("From[0] = %+v, want name=information_schema.tables alias=tables", stmt.From[0])
	}

	// Non-pg_catalog schema cast must still be refused.
	if _, err := Parse(`SELECT 'abc'::public.text`); err == nil {
		t.Fatal("expected ::public.text cast to be rejected")
	}

	// Non-pg_catalog schema-qualified scalar function must still be refused.
	if _, err := Parse(`SELECT other_schema.format_type(23, -1)`); err == nil {
		t.Fatal("expected other_schema.format_type(...) to be rejected")
	} else if !strings.Contains(err.Error(), "format_type") && err == nil {
		t.Fatalf("unexpected error: %v", err)
	}
}
