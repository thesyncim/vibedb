package driver

import (
	"errors"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

func insertRowsConstraints(t testing.TB, ddl string) *ClusterTableConstraints {
	t.Helper()
	c, err := CompileClusterTableConstraints(ddl)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// TestInsertRowsOrder checks which rule refuses a row that breaks several.
// PostgreSQL 16 reports NOT NULL before CHECK.
func TestInsertRowsOrder(t *testing.T) {
	c := insertRowsConstraints(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, qty INTEGER CHECK (qty > 0), doubled INTEGER GENERATED ALWAYS AS (qty * 2) STORED)`)
	rows := c.InsertRows(0, sqlast.InsertOverridingNone, ExprEnv{}, 1<<10, nil)
	var schemaErr *store.SchemaViolationError
	if _, err := rows.Prepare([]byte(`{"id":1,"n":null,"qty":-1}`), true); !errors.As(err, &schemaErr) {
		t.Fatalf("NOT NULL and CHECK broken: %v", err)
	}
	if _, err := rows.Prepare([]byte(`{"id":1,"n":1,"qty":-1}`), true); !errors.Is(err, ErrCheckViolation) {
		t.Fatalf("CHECK broken: %v", err)
	}
	if _, err := rows.Prepare([]byte(`{"id":1,"n":1,"qty":1,"doubled":9}`), true); !errors.Is(err, ErrGeneratedColumnWrite) {
		t.Fatalf("generated column written: %v", err)
	}
	doc, err := rows.Prepare([]byte(`{"id":1,"n":1,"qty":4}`), true)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(doc); got != `{"id":1,"n":1,"qty":4,"doubled":8}` && got != `{"doubled":8,"id":1,"n":1,"qty":4}` {
		t.Fatalf("row = %s", got)
	}
}

func TestInsertRowsRefusesOversizedRow(t *testing.T) {
	for _, c := range []*ClusterTableConstraints{nil, insertRowsConstraints(t, `CREATE TABLE t (id TEXT PRIMARY KEY)`)} {
		rows := c.InsertRows(0, sqlast.InsertOverridingNone, ExprEnv{}, 8, nil)
		if _, err := rows.Prepare([]byte(`{"id":"0123456789"}`), true); err != durable.ErrDocumentTooLarge {
			t.Fatalf("oversized row: %v", err)
		}
	}
}

// TestInsertRowsAllocs gates preparing an encoder-canonical row of a typed,
// CHECK-constrained table at zero allocations once warmed.
func TestInsertRowsAllocs(t *testing.T) {
	c := insertRowsConstraints(t, `CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL CHECK (n > 0))`)
	rows := c.InsertRows(0, sqlast.InsertOverridingNone, ExprEnv{Clock: query.Clock{}}, 1<<10, nil)
	doc := []byte(`{"id":1,"n":1}`)
	if n := testing.AllocsPerRun(200, func() {
		if _, err := rows.Prepare(doc, true); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("%.1f allocs per row", n)
	}
}

// TestInsertRowsStayCanonical checks that a row the flat encoder wrote is
// canonical after Prepare, for every column type with input rules, though
// Prepare re-canonicalizes only rows a rule changed.
func TestInsertRowsStayCanonical(t *testing.T) {
	c := insertRowsConstraints(t, `CREATE TABLE t (id TEXT PRIMARY KEY, j JSONB, js JSON, n NUMERIC, ts TIMESTAMP, s TEXT DEFAULT 'z')`)
	for _, text := range []string{
		`INSERT INTO t (id, j) VALUES ('a', '{ "b" : 1,  "a": [1, 2] }')`,
		`INSERT INTO t (id, js) VALUES ('a', '{ "b" : 1 }')`,
		`INSERT INTO t (id, n, s) VALUES ('a', 1.50, 'x')`,
		`INSERT INTO t (s, n, id) VALUES ('q"é', 1E2, 'a')`,
		`INSERT INTO t (id, ts) VALUES ('a', '2020-01-01')`,
	} {
		var parser sqlast.Parser
		var statement sqlast.Statement
		if err := parser.ParseStatement(&statement, text); err != nil {
			t.Fatal(err)
		}
		var layout query.InsertFlatLayout
		encoder := NewFlatInsertEncoder(&layout, statement.Insert, c)
		doc, err := encoder.Encode(&statement.Insert.Rows[0], nil, 1<<16)
		if err != nil {
			t.Fatal(err)
		}
		rows := c.InsertRows(0, sqlast.InsertOverridingNone, ExprEnv{}, 1<<16, nil)
		row, err := rows.Prepare(doc, true)
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		want, err := vibejson.AppendCanonicalize(nil, row)
		if err != nil || string(row) != string(want) {
			t.Fatalf("%s: row %s, canonical %s (%v)", text, row, want, err)
		}
	}
}

func TestCheckReusesItsPlan(t *testing.T) {
	meta := &tableMeta{Checks: []string{"qty > 0 AND qty < 100"}}
	good, bad := []byte(`{"id":1,"qty":5}`), []byte(`{"id":1,"qty":-5}`)
	if err := meta.validateRowChecks(bad, false, ExprEnv{}); !errors.Is(err, ErrCheckViolation) {
		t.Fatal(err)
	}
	if n := testing.AllocsPerRun(200, func() {
		if err := meta.validateRowChecks(good, false, ExprEnv{}); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("%v allocations per CHECK", n)
	}
}
