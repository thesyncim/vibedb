package pgwire

import (
	"context"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestMergeWireSimpleAndExtended(t *testing.T) {
	c := connectSQLCatalog(t)

	requireWireOK(t, c.query(`CREATE TABLE merge_target (id INTEGER PRIMARY KEY, val INTEGER, tag TEXT)`))
	requireWireOK(t, c.query(`CREATE TABLE merge_src (id INTEGER PRIMARY KEY, val INTEGER, tag TEXT, op TEXT)`))

	requireWireOK(t, c.query(`INSERT INTO merge_target (id, val, tag) VALUES (1, 10, 'old1'), (2, 20, 'old2'), (3, 30, 'keep3')`))
	requireWireOK(t, c.query(`INSERT INTO merge_src (id, val, tag, op) VALUES (1, 100, 'upd1', 'u'), (2, 0, 'del2', 'd'), (4, 40, 'ins4', 'i')`))

	// Simple protocol MERGE without RETURNING -> CommandComplete("MERGE 3").
	msgs := requireQueryReady(t, c, `
		MERGE INTO merge_target AS t
		USING merge_src AS s
		ON t.id = s.id
		WHEN MATCHED AND s.op = 'd' THEN DELETE
		WHEN MATCHED THEN UPDATE SET val = s.val, tag = s.tag
		WHEN NOT MATCHED THEN INSERT (id, val, tag) VALUES (s.id, s.val, s.tag)
	`)
	if got := commandTagOf(t, msgs); got != "MERGE 3" {
		t.Fatalf("simple MERGE tag = %q, want %q", got, "MERGE 3")
	}

	rows := queryTextRows(t, c, `SELECT id, val, tag FROM merge_target ORDER BY id`)
	want := [][]string{
		{"1", "100", "upd1"},
		{"3", "30", "keep3"},
		{"4", "40", "ins4"},
	}
	if len(rows) != len(want) {
		t.Fatalf("merge_target rows = %v, want %v", rows, want)
	}
	for i := range want {
		for j := range want[i] {
			got := strings.Trim(rows[i][j], `"`)
			if got != want[i][j] {
				t.Fatalf("merge_target row[%d][%d] = %q, want %q (all=%v)", i, j, rows[i][j], want[i][j], rows)
			}
		}
	}

	// Simple protocol MERGE with 0 matching rows -> CommandComplete("MERGE 0").
	zeroMsgs := requireQueryReady(t, c, `
		MERGE INTO merge_target AS t
		USING (SELECT 999 AS id, 0 AS val) AS s
		ON t.id = s.id
		WHEN MATCHED THEN DELETE
	`)
	if got := commandTagOf(t, zeroMsgs); got != "MERGE 0" {
		t.Fatalf("zero-row MERGE tag = %q, want %q", got, "MERGE 0")
	}

	// Extended protocol parameterized MERGE without RETURNING.
	extMsgs := extendedSQL(c, `
		MERGE INTO merge_target AS t
		USING (SELECT $1::INTEGER AS id, $2::INTEGER AS val, $3::TEXT AS tag) AS s
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET val = s.val, tag = s.tag
		WHEN NOT MATCHED THEN INSERT (id, val, tag) VALUES (s.id, s.val, s.tag)
	`, [][]byte{[]byte("6"), []byte("60"), []byte("ext6")})
	if got := commandTagOf(t, extMsgs); got != "MERGE 1" {
		t.Fatalf("extended MERGE tag = %q, want %q", got, "MERGE 1")
	}

	// Extended protocol parameterized MERGE updating existing row.
	extUpdMsgs := extendedSQL(c, `
		MERGE INTO merge_target AS t
		USING (SELECT $1::INTEGER AS id, $2::INTEGER AS val, $3::TEXT AS tag) AS s
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET val = s.val, tag = s.tag
		WHEN NOT MATCHED THEN INSERT (id, val, tag) VALUES (s.id, s.val, s.tag)
	`, [][]byte{[]byte("6"), []byte("66"), []byte("ext6-upd")})
	if got := commandTagOf(t, extUpdMsgs); got != "MERGE 1" {
		t.Fatalf("extended MERGE update tag = %q, want %q", got, "MERGE 1")
	}
	checkRows := queryTextRows(t, c, `SELECT id, val, tag FROM merge_target WHERE id = 6`)
	if len(checkRows) != 1 || checkRows[0][0] != "6" || checkRows[0][1] != "66" || strings.Trim(checkRows[0][2], `"`) != "ext6-upd" {
		t.Fatalf("merge_target row 6 = %v, want [[6 66 ext6-upd]]", checkRows)
	}

	// public.-qualified MERGE INTO public.target USING public.source works cleanly.
	pubMsgs := requireQueryReady(t, c, `
		MERGE INTO public.merge_target AS t
		USING public.merge_src AS s
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET val = s.val
	`)
	if got := commandTagOf(t, pubMsgs); got != "MERGE 2" {
		t.Fatalf("public-qualified MERGE tag = %q, want %q", got, "MERGE 2")
	}

	// MERGE cardinality violation (two source rows match target id=3) -> SQLSTATE 21000.
	expectError(t, c.query(`
		MERGE INTO merge_target AS t
		USING (SELECT 3 AS id, 301 AS val UNION ALL SELECT 3 AS id, 302 AS val) AS s
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET val = s.val
	`), sqlstateCardinalityViolation)
}

func TestGeneratedColumnWireAndSQLSTATE(t *testing.T) {
	c := connectSQLCatalog(t)

	requireWireOK(t, c.query(`
		CREATE TABLE gen_items (
			id INTEGER PRIMARY KEY,
			price INTEGER NOT NULL,
			qty INTEGER NOT NULL,
			total INTEGER GENERATED ALWAYS AS (price * qty) STORED
		)
	`))

	// INSERT computes generated column automatically.
	insRows := queryTextRows(t, c, `INSERT INTO gen_items (id, price, qty) VALUES (1, 15, 4), (2, 7, 3) RETURNING id, total`)
	if len(insRows) != 2 || insRows[0][1] != "60" || insRows[1][1] != "21" {
		t.Fatalf("INSERT RETURNING generated total = %v, want totals 60 and 21", insRows)
	}

	// UPDATE of base column recomputes generated column.
	requireWireOK(t, c.query(`UPDATE gen_items SET qty = 10 WHERE id = 1`))
	updRows := queryTextRows(t, c, `SELECT id, total FROM gen_items WHERE id = 1`)
	if len(updRows) != 1 || updRows[0][1] != "150" {
		t.Fatalf("SELECT after UPDATE = %v, want [[1 150]]", updRows)
	}

	// Explicit INSERT into generated column -> SQLSTATE 428C9 (simple & extended).
	expectError(t, c.query(`INSERT INTO gen_items (id, price, qty, total) VALUES (3, 5, 2, 10)`), sqlstateGeneratedAlways)
	expectError(t, extendedSQL(c, `INSERT INTO gen_items (id, price, qty, total) VALUES ($1, $2, $3, $4)`, [][]byte{
		[]byte("3"), []byte("5"), []byte("2"), []byte("10"),
	}), sqlstateGeneratedAlways)

	// Explicit UPDATE of generated column -> SQLSTATE 428C9 (simple & extended).
	expectError(t, c.query(`UPDATE gen_items SET total = 999 WHERE id = 1`), sqlstateGeneratedAlways)
	expectError(t, extendedSQL(c, `UPDATE gen_items SET total = $1 WHERE id = $2`, [][]byte{
		[]byte("999"), []byte("1"),
	}), sqlstateGeneratedAlways)

	// MERGE attempting to update generated column -> SQLSTATE 428C9.
	expectError(t, c.query(`
		MERGE INTO gen_items AS t
		USING (SELECT 1 AS id, 500 AS total) AS s
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET total = s.total
	`), sqlstateGeneratedAlways)

	// MERGE updating base column recomputes generated column cleanly.
	mergeMsgs := requireQueryReady(t, c, `
		MERGE INTO gen_items AS t
		USING (SELECT 2 AS id, 10 AS qty) AS s
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET qty = s.qty
	`)
	if got := commandTagOf(t, mergeMsgs); got != "MERGE 1" {
		t.Fatalf("MERGE gen_items tag = %q, want %q", got, "MERGE 1")
	}
	afterMerge := queryTextRows(t, c, `SELECT id, total FROM gen_items WHERE id = 2`)
	if len(afterMerge) != 1 || afterMerge[0][1] != "70" {
		t.Fatalf("gen_items row 2 after MERGE = %v, want [[2 70]]", afterMerge)
	}
}

// mergeReturningBackend wraps an embeddedBackend so a prepared MERGE statement
// executes a real SELECT cursor while reporting Kind() == sqlast.KindMerge and
// ReturnsRows() == true, exercising pgwire's executeRuntimeQuery streaming path
// (RowDescription + DataRow + CommandComplete("MERGE <n>")).
type mergeReturningBackend struct {
	embeddedBackend
}

func (b mergeReturningBackend) NewSession(ctx context.Context, id SessionIdentity) (BackendSession, error) {
	sess, err := b.embeddedBackend.NewSession(ctx, id)
	if err != nil {
		return nil, err
	}
	return &mergeReturningSession{BackendSession: sess}, nil
}

type mergeReturningSession struct {
	BackendSession
}

func (s *mergeReturningSession) Prepare(ctx context.Context, _ string) (BackendStatement, error) {
	st, err := s.BackendSession.Prepare(ctx, `SELECT 1 AS id, 'alpha' AS tag UNION ALL SELECT 2 AS id, 'beta' AS tag`)
	if err != nil {
		return nil, err
	}
	return &mergeReturningStmt{BackendStatement: st}, nil
}

type mergeReturningStmt struct {
	BackendStatement
}

func (*mergeReturningStmt) Kind() sqlast.Kind { return sqlast.KindMerge }

func TestMergeReturningWireStreaming(t *testing.T) {
	srv, err := NewServerWithBackend(
		mergeReturningBackend{embeddedBackend: embeddedBackend{database: testDatabase(t, "users", corpus)}},
		Options{Auth: Trust()},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	c := dial(t, srv)
	c.startup(map[string]string{"user": "tester", "database": "vibedb"})

	// Simple protocol MERGE ... RETURNING streams RowDescription + 2 DataRows + CommandComplete("MERGE 2").
	msgs := requireQueryReady(t, c, `MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET tag = s.tag RETURNING t.id, t.tag`)
	if got := commandTagOf(t, msgs); got != "MERGE 2" {
		t.Fatalf("simple MERGE RETURNING tag = %q, want %q", got, "MERGE 2")
	}
	rows := rowsOf(t, msgs)
	if len(rows) != 2 || string(rows[0][0]) != "1" || strings.Trim(string(rows[0][1]), `"`) != "alpha" || string(rows[1][0]) != "2" || strings.Trim(string(rows[1][1]), `"`) != "beta" {
		t.Fatalf("simple MERGE RETURNING rows = %v, want [[1 alpha] [2 beta]]", rows)
	}

	// Extended protocol MERGE ... RETURNING streams RowDescription + 2 DataRows + CommandComplete("MERGE 2").
	extMsgs := extendedSQL(c, `MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET tag = s.tag RETURNING t.id, t.tag`, nil)
	if got := commandTagOf(t, extMsgs); got != "MERGE 2" {
		t.Fatalf("extended MERGE RETURNING tag = %q, want %q", got, "MERGE 2")
	}
	extRows := rowsOf(t, extMsgs)
	if len(extRows) != 2 || string(extRows[0][0]) != "1" || strings.Trim(string(extRows[0][1]), `"`) != "alpha" {
		t.Fatalf("extended MERGE RETURNING rows = %v, want [[1 alpha] [2 beta]]", extRows)
	}
}
