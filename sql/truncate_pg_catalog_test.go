package sql

import (
	"slices"
	"testing"
)

func TestParseTruncateExtensions(t *testing.T) {
	cases := []struct {
		src              string
		tables           []string
		restartIdentity  bool
		continueIdentity bool
		cascade          bool
	}{
		{
			src:    `TRUNCATE docs`,
			tables: []string{"docs"},
		},
		{
			src:    `TRUNCATE TABLE a, b, c`,
			tables: []string{"a", "b", "c"},
		},
		{
			src:             `TRUNCATE TABLE jobs RESTART IDENTITY`,
			tables:          []string{"jobs"},
			restartIdentity: true,
		},
		{
			src:              `TRUNCATE jobs CONTINUE IDENTITY RESTRICT`,
			tables:           []string{"jobs"},
			continueIdentity: true,
		},
		{
			src:             `TRUNCATE parents, children RESTART IDENTITY CASCADE`,
			tables:          []string{"parents", "children"},
			restartIdentity: true,
			cascade:         true,
		},
		{
			src:     `TRUNCATE TABLE parents CASCADE`,
			tables:  []string{"parents"},
			cascade: true,
		},
	}

	var p Parser
	var stmt Statement
	for _, tc := range cases {
		if err := p.ParseStatement(&stmt, tc.src); err != nil {
			t.Fatalf("ParseStatement(%q): %v", tc.src, err)
		}
		if stmt.Kind != KindTruncate || stmt.Truncate == nil {
			t.Fatalf("ParseStatement(%q): kind=%v truncate=%v", tc.src, stmt.Kind, stmt.Truncate)
		}
		tr := stmt.Truncate
		if tr.Table != tc.tables[0] {
			t.Fatalf("ParseStatement(%q): Table=%q, want %q", tc.src, tr.Table, tc.tables[0])
		}
		if !slices.Equal(tr.Tables, tc.tables) {
			t.Fatalf("ParseStatement(%q): Tables=%v, want %v", tc.src, tr.Tables, tc.tables)
		}
		if len(tr.Positions) != len(tc.tables) {
			t.Fatalf("ParseStatement(%q): len(Positions)=%d, want %d", tc.src, len(tr.Positions), len(tc.tables))
		}
		if tr.RestartIdentity != tc.restartIdentity ||
			tr.ContinueIdentity != tc.continueIdentity ||
			tr.Cascade != tc.cascade {
			t.Fatalf("ParseStatement(%q): flags=(restart:%t continue:%t cascade:%t), want (%t, %t, %t)",
				tc.src, tr.RestartIdentity, tr.ContinueIdentity, tr.Cascade,
				tc.restartIdentity, tc.continueIdentity, tc.cascade)
		}
	}
}

func TestParsePGCatalogTableRefs(t *testing.T) {
	queries := []string{
		`SELECT relname FROM pg_catalog.pg_class`,
		`SELECT pg_class.relname FROM pg_catalog.pg_class WHERE pg_class.relkind = 'r'`,
		`SELECT c.relname, n.nspname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace`,
		`SELECT a.attname, t.typname FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_type t ON t.oid = a.atttypid`,
		`SELECT i.indisprimary, con.contype FROM pg_catalog.pg_index i LEFT JOIN pg_catalog.pg_constraint con ON con.conindid = i.indexrelid`,
		`SELECT d.adbin FROM PG_CATALOG.pg_attrdef d`,
	}
	var p Parser
	var stmt Statement
	for _, src := range queries {
		if err := p.ParseStatement(&stmt, src); err != nil {
			t.Fatalf("ParseStatement(%q): %v", src, err)
		}
		if stmt.Kind != KindSelect || stmt.Select == nil {
			t.Fatalf("ParseStatement(%q): got kind=%v", src, stmt.Kind)
		}
	}

	// Non-pg_catalog qualified names remain rejected.
	if err := p.ParseStatement(&stmt, `SELECT a FROM other_schema.docs`); err == nil {
		t.Fatal("expected other_schema.docs to be rejected")
	}
}
