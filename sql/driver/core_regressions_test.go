package driver

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
)

func TestCoreRegressionAssignsKeyEscapedAndGenerated(t *testing.T) {
	escapedMeta := &tableMeta{PrimaryKey: "/a~1b"}
	upd, err := sqlast.ParseStatement(`UPDATE t SET "a/b" = 2 WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	if !assignsKey(upd.Update, escapedMeta) {
		t.Fatal("expected assignsKey=true for escaped PK pointer /a~1b")
	}

	genMeta := &tableMeta{
		PrimaryKey: "/pk",
		Schema: &schemaMeta{
			Fields: []schemaFieldMeta{
				{Path: "/pk", GeneratedExpr: "a + 1"},
				{Path: "/a"},
			},
		},
	}
	updGen, err := sqlast.ParseStatement(`UPDATE t SET a = 5 WHERE pk = 1`)
	if err != nil {
		t.Fatal(err)
	}
	if !assignsKey(updGen.Update, genMeta) {
		t.Fatal("expected assignsKey=true when PK column is generated")
	}
}

func TestCoreRegressionTypedFloatMantissaAndHex(t *testing.T) {
	meta := &tableMeta{
		Schema: &schemaMeta{
			Fields: []schemaFieldMeta{
				{Path: "/f", Types: uint16(store.SchemaNumber | store.SchemaNull), SQLType: "DOUBLE PRECISION"},
			},
		},
	}
	for _, doc := range [][]byte{
		[]byte(`{"f":0e1}`),
		[]byte(`{"f":"0e-5"}`),
	} {
		out, err := coerceTypedColumns(doc, meta, 4096)
		if err != nil {
			t.Fatalf("coerceTypedColumns(%s) unexpected error: %v", doc, err)
		}
		if !bytes.Contains(out, []byte("0")) {
			t.Fatalf("coerceTypedColumns(%s) = %s, want 0", doc, out)
		}
	}
	if _, err := coerceTypedColumns([]byte(`{"f":"0x10"}`), meta, 4096); err != nil {
		// If accepted, it must parse as 16 (not silently store 0).
		if !strings.Contains(err.Error(), "22P02") && !strings.Contains(strings.ToLower(err.Error()), "invalid") {
			t.Fatalf("unexpected hex float error: %v", err)
		}
	} else {
		out, _ := coerceTypedColumns([]byte(`{"f":"0x10"}`), meta, 4096)
		if !bytes.Equal(out, []byte(`{"f":16}`)) {
			t.Fatalf("coerceTypedColumns(0x10) = %s, want {\"f\":16}", out)
		}
	}
}

func TestCoreRegressionUpdateDefaultNullAndExcludedContainer(t *testing.T) {
	meta := &tableMeta{
		Schema: &schemaMeta{
			Fields: []schemaFieldMeta{
				{Path: "/id", Types: uint16(store.SchemaInteger)},
				{Path: "/note", Types: uint16(store.SchemaString | store.SchemaNull)},
				{Path: "/tags", Types: uint16(store.SchemaArray | store.SchemaNull), SQLType: "TEXT[]"},
			},
		},
	}
	assigns := []sqlast.UpdateAssignment{
		{Column: "note", Value: sqlast.Operand{Kind: sqlast.OperandDefault}},
	}
	out, err := applyUpdateAssignmentDefaults([]byte(`{"id":1,"note":"hi"}`), assigns, meta, 4096, ExprEnv{})
	if err != nil {
		t.Fatalf("applyUpdateAssignmentDefaults: %v", err)
	}
	if !bytes.Contains(out, []byte(`"note":null`)) {
		t.Fatalf("expected note set to null on DEFAULT with no default SQL, got %s", out)
	}

	exclAssigns := []sqlast.UpdateAssignment{
		{Column: "tags", Value: sqlast.Operand{Kind: sqlast.OperandExcluded, Text: "tags"}},
	}
	materialized := make([]materializedAssignment, 1)
	if err := applyExcludedAssignmentValues([]byte(`{"id":1,"tags":["a","b"]}`), exclAssigns, materialized, meta); err != nil {
		t.Fatalf("applyExcludedAssignmentValues for ARRAY column failed: %v", err)
	}
	if string(materialized[0].value) != `["a","b"]` {
		t.Fatalf("materialized array value = %s, want [\"a\",\"b\"]", materialized[0].value)
	}
}

func TestCoreRegressionClusterSchemaAndConstraints(t *testing.T) {
	exclSQL := `CREATE TABLE r (id BIGINT PRIMARY KEY, room BIGINT, span DATERANGE, EXCLUDE USING gist (room WITH =, span WITH &&))`
	exclStmt, err := sqlast.ParseStatement(exclSQL)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateClusterSchemaStatement(exclSQL, exclStmt, ClusterSchemaOnline); err == nil {
		t.Fatal("expected ValidateClusterSchemaStatement to refuse EXCLUDE constraint")
	}

	arrSQL := `CREATE TABLE docs (id BIGINT PRIMARY KEY, tags TEXT[])`
	cc, err := CompileClusterTableConstraints(arrSQL)
	if err != nil {
		t.Fatalf("CompileClusterTableConstraints(ARRAY): %v", err)
	}
	if cc == nil || !cc.HasDefaults() || !cc.hasArrayCols {
		t.Fatalf("expected hasArrayCols and HasDefaults=true for ARRAY column")
	}
	coerced, err := cc.ApplyDefaultsWithIdentity([]byte(`{"id":1,"tags":"{x,y}"}`), 4096, sqlast.InsertOverridingNone, ExprEnv{})
	if err != nil {
		t.Fatalf("ApplyDefaultsWithIdentity(ARRAY): %v", err)
	}
	if !bytes.Contains(coerced, []byte(`["x","y"]`)) {
		t.Fatalf("expected coerced array literal, got %s", coerced)
	}

	largeDoc := bytes.Repeat([]byte("a"), 256)
	var id [16]byte
	id[0] = 7
	dtc := NewDistributedTargetCommit(id, 1, 1, largeDoc)
	if len(dtc.document) != len(largeDoc) || !bytes.Equal(dtc.document, largeDoc) {
		t.Fatalf("NewDistributedTargetCommit truncated doc: got %d bytes, want %d", len(dtc.document), len(largeDoc))
	}

	fixed := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	env := ExprEnv{Clock: query.Clock{Transaction: fixed.UnixMicro()}}
	if got := env.transactionNow(); !got.Equal(fixed) {
		t.Fatalf("ExprEnv.transactionNow() = %v, want %v", got, fixed)
	}
}

func TestCoreRegressionTypeModifiersAndPGSQLTypeMap(t *testing.T) {
	if got := (&pgCatalogColSnap{typmod: typeModifier("TIME(0)")}).atttypmod(); got != 0 {
		t.Fatalf("TIME(0) atttypmod = %d, want 0", got)
	}
	if got := (&pgCatalogColSnap{typmod: typeModifier("TIMETZ(0)")}).atttypmod(); got != 0 {
		t.Fatalf("TIMETZ(0) atttypmod = %d, want 0", got)
	}
	if got := (&pgCatalogColSnap{typmod: -1}).atttypmod(); got != -1 {
		t.Fatalf("unset atttypmod = %d, want -1", got)
	}
	for name, wantOID := range map[string]int64{
		"REAL":             700,
		"FLOAT4":           700,
		"FLOAT8":           701,
		"DOUBLE PRECISION": 701,
		"OID":              26,
		"NAME":             19,
	} {
		if got := pgTypeForSchemaField(schemaFieldMeta{SQLType: name}).oid; got != wantOID {
			t.Fatalf("pgTypeForSchemaField(%s).oid = %d, want %d", name, got, wantOID)
		}
	}
}

func TestCoreRegressionTempAlterDependenciesAndPKRekey(t *testing.T) {
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	stmts := []string{
		`CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER GENERATED ALWAYS AS (a * 2) STORED, c INTEGER UNIQUE)`,
		`INSERT INTO t (id, a, c) VALUES (1, 10, 100), (2, 20, 200)`,
	}
	for _, q := range stmts {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%q: %v", q, err)
		}
	}
	if _, err := db.Exec(`ALTER TABLE t RENAME COLUMN a TO a2`); err == nil {
		t.Fatal("expected RENAME COLUMN on generated dependency to fail")
	}
	if _, err := db.Exec(`ALTER TABLE t DROP COLUMN a`); err == nil {
		t.Fatal("expected DROP COLUMN on generated dependency to fail")
	}
	if _, err := db.Exec(`ALTER TABLE t RENAME COLUMN c TO c2`); err != nil {
		t.Fatalf("RENAME COLUMN c TO c2: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t (id, a, c2) VALUES (3, 30, 100)`); err == nil {
		t.Fatal("expected unique violation on renamed column c2")
	}
	if _, err := db.Exec(`ALTER TABLE t ALTER COLUMN id TYPE TEXT`); err != nil {
		t.Fatalf("ALTER COLUMN id TYPE TEXT: %v", err)
	}
	var got string
	if err := db.QueryRow(`SELECT id FROM t WHERE id = '1'`).Scan(&got); err != nil || got != "1" {
		t.Fatalf("lookup after PK TYPE TEXT = (%q, %v), want (\"1\", nil)", got, err)
	}
}

func TestCoreRegressionPrepareReplanOnDDLEpoch(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "prep.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	if _, err := sess.Exec(ctx, `CREATE TABLE p (id INTEGER PRIMARY KEY, x INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `INSERT INTO p VALUES (1, 10)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `PREPARE q1 AS SELECT * FROM p WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `ALTER TABLE p ADD COLUMN y INTEGER`); err != nil {
		t.Fatal(err)
	}
	cur, err := sess.Query(ctx, `EXECUTE q1`)
	if err != nil {
		t.Fatalf("EXECUTE after ALTER TABLE failed: %v", err)
	}
	defer cur.Close()
	if got := len(cur.Columns()); got != 3 {
		t.Fatalf("EXECUTE columns after ADD COLUMN = %d, want 3", got)
	}
}

func TestCoreRegressionPropertyGraphReadOnlyTxAndClosed(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "pg.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE v (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE e (id INTEGER PRIMARY KEY, src INTEGER, dst INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE INDEX idx_e_src ON e (src)`); err != nil {
		t.Fatal(err)
	}
	if err := sess.Begin(ctx, TxOptions{ReadOnly: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE PROPERTY GRAPH g VERTEX TABLES (v KEY (id)) EDGE TABLES (e KEY (id) SOURCE KEY (src) REFERENCES v (id) DESTINATION KEY (dst) REFERENCES v (id))`); !errors.Is(err, ErrReadOnlyTransaction) {
		t.Fatalf("CREATE PROPERTY GRAPH in read-only tx = %v, want ErrReadOnlyTransaction", err)
	}
	_ = sess.Rollback(ctx)
	_ = sess.Close()
	_ = db.Close()
}

func TestCoreRegressionTxDDLConcurrentDMLConflict(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "txddl_conflict.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	s1, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	s2, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if _, err := s1.Exec(ctx, `CREATE TABLE c (id INTEGER PRIMARY KEY, v INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec(ctx, `INSERT INTO c VALUES (1, 10)`); err != nil {
		t.Fatal(err)
	}
	if err := s1.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Exec(ctx, `ALTER TABLE c ADD COLUMN note TEXT`); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.Exec(ctx, `INSERT INTO c VALUES (2, 20)`); err != nil {
		t.Fatal(err)
	}
	if err := s1.Commit(ctx); !errors.Is(err, ErrTransactionConflict) {
		t.Fatalf("expected ErrTransactionConflict on DDL commit after concurrent DML, got %v", err)
	}
}
