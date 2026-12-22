package driver

import (
	"bytes"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

func TestFlatInsertDirectPlanEligibilityAndParity(t *testing.T) {
	cases := []struct {
		name    string
		ddl     string
		sql     string
		wantOK  bool
		wantErr bool
	}{
		{"plain", `CREATE TABLE plain (id TEXT PRIMARY KEY, grp TEXT, qty INTEGER)`, `INSERT INTO plain (id, grp, qty) VALUES ('k1', 'g1', 1)`, true, false},
		{"checked", `CREATE TABLE checked (id TEXT PRIMARY KEY, grp TEXT NOT NULL DEFAULT 'none', qty INTEGER CHECK (qty > 0))`, `INSERT INTO checked (id, qty) VALUES ('k1', 1)`, true, false},
		{"timestamp", `CREATE TABLE ts (id TEXT PRIMARY KEY, t TIMESTAMP)`, `INSERT INTO ts (id, t) VALUES ('k1', '2020-01-01')`, false, false},
		{"generated", `CREATE TABLE g (id TEXT PRIMARY KEY, qty INTEGER, d INTEGER GENERATED ALWAYS AS (qty * 2) STORED)`, `INSERT INTO g (id, qty) VALUES ('k1', 2)`, false, false},
		{"json", `CREATE TABLE j (id TEXT PRIMARY KEY, data JSONB)`, `INSERT INTO j (id, data) VALUES ('k1', '{}')`, false, false},
		{"identity", `CREATE TABLE idt (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v TEXT)`, `INSERT INTO idt (id, v) VALUES (1, 'a')`, false, true},
		{"html_special", `CREATE TABLE h (id TEXT PRIMARY KEY, grp TEXT, qty INTEGER)`, `INSERT INTO h (id, grp, qty) VALUES ('k1', 'a<b>c&d"e', 1)`, true, false},
		{"null_string_lit", `CREATE TABLE n (id TEXT PRIMARY KEY, grp TEXT, qty INTEGER)`, `INSERT INTO n (id, grp, qty) VALUES ('k1', 'null', 1)`, true, false},
		{"negative_zero", `CREATE TABLE z (id TEXT PRIMARY KEY, qty INTEGER)`, `INSERT INTO z (id, qty) VALUES ('k1', -0)`, true, false},
		{"float_into_int", `CREATE TABLE fi (id TEXT PRIMARY KEY, qty INTEGER)`, `INSERT INTO fi (id, qty) VALUES ('k1', 1.6)`, true, false},
		{"int4_overflow", `CREATE TABLE ov (id TEXT PRIMARY KEY, qty INTEGER)`, `INSERT INTO ov (id, qty) VALUES ('k1', 2147483648)`, true, true},
		{"check_violation", `CREATE TABLE ck (id TEXT PRIMARY KEY, grp TEXT DEFAULT 'none', qty INTEGER CHECK (qty > 0))`, `INSERT INTO ck (id, qty) VALUES ('k1', -5)`, true, true},
		{"bool_and_null", `CREATE TABLE bn (id TEXT PRIMARY KEY, ok BOOLEAN, note TEXT)`, `INSERT INTO bn (id, ok, note) VALUES ('k1', true, NULL)`, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := insertRowsConstraints(t, tc.ddl)
			var parser sqlast.Parser
			var stmt sqlast.Statement
			if err := parser.ParseStatement(&stmt, tc.sql); err != nil {
				t.Fatal(err)
			}
			var layout query.InsertFlatLayout
			enc := NewFlatInsertEncoder(&layout, stmt.Insert, c)
			rows := c.InsertRows(len(stmt.Insert.Rows), stmt.Insert.Overriding, ExprEnv{}, 1<<16, nil)
			var plan FlatInsertPlan
			enc.compileDirectPlan(&plan, rows.meta, rows.schema)
			if plan.ok != tc.wantOK {
				t.Fatalf("direct.ok = %v, want %v", plan.ok, tc.wantOK)
			}
			plan.Reset()
			var buf1, buf2 []byte
			_, got, err1 := rows.PrepareFlatInto(buf1, &enc, &plan, &stmt.Insert.Rows[0], nil, true)
			refused1 := rows.Refused()
			buf2, err2 := enc.EncodeInto(buf2, &stmt.Insert.Rows[0], nil, 1<<16)
			var want []byte
			if err2 == nil {
				want, err2 = rows.Prepare(buf2, true)
			}
			refused2 := rows.Refused()
			if tc.wantErr {
				if err1 == nil || err2 == nil {
					t.Fatalf("expected error: got err1=%v err2=%v", err1, err2)
				}
				if refused1 != refused2 || err1.Error() != err2.Error() {
					t.Fatalf("error mismatch: got (%v, refused=%v), want (%v, refused=%v)", err1, refused1, err2, refused2)
				}
				return
			}
			if err1 != nil || err2 != nil {
				t.Fatalf("unexpected error: err1=%v err2=%v", err1, err2)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("got %s, want %s", got, want)
			}
		})
	}
}

func TestFlatInsertDirectPlanWithStoreSchema(t *testing.T) {
	schema, err := store.CompileSchema(store.SchemaDefinition{
		Root: store.SchemaObject,
		Fields: []store.SchemaField{
			{Path: "/id", Types: store.SchemaString, Required: true},
			{Path: "/grp", Types: store.SchemaString, Required: true},
			{Path: "/qty", Types: store.SchemaInteger | store.SchemaNull},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	c := insertRowsConstraints(t, `CREATE TABLE checked (id TEXT PRIMARY KEY, grp TEXT NOT NULL DEFAULT 'none', qty INTEGER CHECK (qty > 0))`)
	c.schema = schema
	var parser sqlast.Parser
	var stmt sqlast.Statement
	if err := parser.ParseStatement(&stmt, `INSERT INTO checked (id, qty) VALUES ('k1', 7)`); err != nil {
		t.Fatal(err)
	}
	var layout query.InsertFlatLayout
	enc := NewFlatInsertEncoder(&layout, stmt.Insert, c)
	rows := c.InsertRows(1, stmt.Insert.Overriding, ExprEnv{}, 1<<16, nil)
	var plan FlatInsertPlan
	var buf []byte
	buf, got, err := rows.PrepareFlatInto(buf, &enc, &plan, &stmt.Insert.Rows[0], nil, true)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.ok {
		t.Fatal("expected direct plan to be eligible")
	}
	if string(got) != `{"grp":"none","id":"k1","qty":7}` {
		t.Fatalf("got %s", got)
	}
	// Wrong type falls back cleanly and reports SchemaViolationError.
	var badParser sqlast.Parser
	var badStmt sqlast.Statement
	if err := badParser.ParseStatement(&badStmt, `INSERT INTO checked (id, qty) VALUES (123, 7)`); err != nil {
		t.Fatal(err)
	}
	enc = NewFlatInsertEncoder(&layout, badStmt.Insert, c)
	plan.Reset()
	var schemaErr *store.SchemaViolationError
	if _, _, err := rows.PrepareFlatInto(buf[:0], &enc, &plan, &badStmt.Insert.Rows[0], nil, true); !errors.As(err, &schemaErr) {
		t.Fatalf("expected SchemaViolationError, got %v", err)
	}
	// Warmed allocation check on valid row.
	enc = NewFlatInsertEncoder(&layout, stmt.Insert, c)
	plan.Reset()
	buf = make([]byte, 0, 128)
	if allocs := testing.AllocsPerRun(200, func() {
		plan.Reset()
		var err error
		if buf, _, err = rows.PrepareFlatInto(buf[:0], &enc, &plan, &stmt.Insert.Rows[0], nil, true); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("allocs = %v, want 0", allocs)
	}
}
