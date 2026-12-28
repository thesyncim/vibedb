package driver_test

import (
	"database/sql"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"testing"
)

func TestColumnarAlterTableExactNumericPrecision(t *testing.T) {
	const exactVal = "9007199254740993.25"

	queryAmt := func(t *testing.T, db *sql.DB, q string) string {
		t.Helper()
		var v any
		if err := db.QueryRow(q).Scan(&v); err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		if b, ok := v.([]byte); ok {
			return string(b)
		}
		return fmt.Sprint(v)
	}

	t.Run("AddColumnNumeric", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "add_col_numeric.vdb")
		db, err := sql.Open("vibedb", path)
		if err != nil {
			t.Fatalf("sql.Open: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE t (id BIGINT PRIMARY KEY) USING columnar`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO t (id) VALUES (1)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		if _, err := db.Exec(`ALTER TABLE t ADD COLUMN amt NUMERIC`); err != nil {
			t.Fatalf("ALTER TABLE ADD COLUMN: %v", err)
		}
		if _, err := db.Exec(`UPDATE t SET amt = 9007199254740993.25 WHERE id = 1`); err != nil {
			t.Fatalf("UPDATE: %v", err)
		}
		if got := queryAmt(t, db, `SELECT amt FROM t WHERE id = 1`); got != exactVal {
			t.Fatalf("live SELECT amt = %q, want %q", got, exactVal)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		db2, err := sql.Open("vibedb", path)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = db2.Close() }()
		if got := queryAmt(t, db2, `SELECT amt FROM t WHERE id = 1`); got != exactVal {
			t.Fatalf("reopened SELECT amt = %q, want %q", got, exactVal)
		}
	})

	t.Run("AlterColumnTypeFloatToNumeric", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "alter_type_numeric.vdb")
		db, err := sql.Open("vibedb", path)
		if err != nil {
			t.Fatalf("sql.Open: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE t (id BIGINT PRIMARY KEY, amt DOUBLE PRECISION) USING columnar`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO t (id, amt) VALUES (1, 1.5)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		if _, err := db.Exec(`ALTER TABLE t ALTER COLUMN amt TYPE NUMERIC`); err != nil {
			t.Fatalf("ALTER COLUMN TYPE NUMERIC: %v", err)
		}
		if _, err := db.Exec(`UPDATE t SET amt = 9007199254740993.25 WHERE id = 1`); err != nil {
			t.Fatalf("UPDATE: %v", err)
		}
		if got := queryAmt(t, db, `SELECT amt FROM t WHERE id = 1`); got != exactVal {
			t.Fatalf("live SELECT amt = %q, want %q", got, exactVal)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		db2, err := sql.Open("vibedb", path)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = db2.Close() }()
		if got := queryAmt(t, db2, `SELECT amt FROM t WHERE id = 1`); got != exactVal {
			t.Fatalf("reopened SELECT amt = %q, want %q", got, exactVal)
		}
	})

	t.Run("AlterColumnSetDataTypeNumericAndBackToFloat", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "alter_set_data_type.vdb")
		db, err := sql.Open("vibedb", path)
		if err != nil {
			t.Fatalf("sql.Open: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE t (id BIGINT PRIMARY KEY, amt DOUBLE PRECISION) USING columnar`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO t (id, amt) VALUES (1, 2.5)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		if _, err := db.Exec(`ALTER TABLE t ALTER COLUMN amt SET DATA TYPE NUMERIC`); err != nil {
			t.Fatalf("SET DATA TYPE NUMERIC: %v", err)
		}
		if _, err := db.Exec(`UPDATE t SET amt = 9007199254740993.25 WHERE id = 1`); err != nil {
			t.Fatalf("UPDATE exact: %v", err)
		}
		if got := queryAmt(t, db, `SELECT amt FROM t WHERE id = 1`); got != exactVal {
			t.Fatalf("after SET DATA TYPE NUMERIC: got %q, want %q", got, exactVal)
		}
		if _, err := db.Exec(`UPDATE t SET amt = 12.5 WHERE id = 1`); err != nil {
			t.Fatalf("UPDATE 12.5: %v", err)
		}
		if _, err := db.Exec(`ALTER TABLE t ALTER COLUMN amt TYPE DOUBLE PRECISION`); err != nil {
			t.Fatalf("TYPE DOUBLE PRECISION: %v", err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		db2, err := sql.Open("vibedb", path)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = db2.Close() }()
		if got := queryAmt(t, db2, `SELECT amt FROM t WHERE id = 1`); got != "12.5" {
			t.Fatalf("after TYPE DOUBLE PRECISION reopen: got %q, want 12.5", got)
		}
	})

	t.Run("RenameColumnNumeric", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "rename_numeric.vdb")
		db, err := sql.Open("vibedb", path)
		if err != nil {
			t.Fatalf("sql.Open: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE t (id BIGINT PRIMARY KEY, amt NUMERIC) USING columnar`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.Exec(`ALTER TABLE t RENAME COLUMN amt TO amt2`); err != nil {
			t.Fatalf("RENAME COLUMN: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO t (id, amt2) VALUES (1, 9007199254740993.25)`); err != nil {
			t.Fatalf("INSERT after rename: %v", err)
		}
		if got := queryAmt(t, db, `SELECT amt2 FROM t WHERE id = 1`); got != exactVal {
			t.Fatalf("live SELECT amt2 = %q, want %q", got, exactVal)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		db2, err := sql.Open("vibedb", path)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = db2.Close() }()
		if got := queryAmt(t, db2, `SELECT amt2 FROM t WHERE id = 1`); got != exactVal {
			t.Fatalf("reopened SELECT amt2 = %q, want %q", got, exactVal)
		}
	})
}

func TestColumnarSQLBulkInsertTopNGroupByCountStar(t *testing.T) {
	path := filepath.Join(t.TempDir(), "columnar_bulk_analytics.vdb")
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`
		CREATE TABLE orders (
			id BIGINT PRIMARY KEY,
			status INTEGER,
			amount DOUBLE PRECISION,
			qty BIGINT,
			region TEXT,
			customer_id BIGINT
		) USING columnar
	`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	// Empty table COUNT(*) = 0.
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM orders`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("empty COUNT(*) = (%d, %v), want (0, nil)", cnt, err)
	}

	// Bulk multi-row INSERT of 10,000 rows in two 5,000-row batches (> 64 limit).
	regions := []string{"us-east", "us-west", "eu-west", "ap-south"}
	for batchStart := 1; batchStart <= 10000; batchStart += 5000 {
		var sb strings.Builder
		sb.WriteString(`INSERT INTO orders (id, status, amount, qty, region, customer_id) VALUES `)
		for id := batchStart; id < batchStart+5000; id++ {
			if id > batchStart {
				sb.WriteByte(',')
			}
			amt := float64((id*31)%1000) / 10.0
			if id%2000 == 0 {
				fmt.Fprintf(&sb, "(%d,%d,NULL,%d,NULL,%d)", id, id%4, (id%10)+1, id%500)
			} else {
				fmt.Fprintf(&sb, "(%d,%d,%.1f,%d,'%s',%d)", id, id%4, amt, (id%10)+1, regions[id%len(regions)], id%500)
			}
		}
		if _, err := db.Exec(sb.String()); err != nil {
			t.Fatalf("bulk INSERT starting %d: %v", batchStart, err)
		}
	}

	// Intra-batch duplicate PK must fail.
	if _, err := db.Exec(`INSERT INTO orders (id, status, amount, qty, region, customer_id) VALUES (20001,1,1.0,1,'us-east',1),(20001,2,2.0,2,'us-west',2)`); err == nil {
		t.Fatalf("expected intra-batch duplicate PK error")
	}
	// Existing-table duplicate PK must fail.
	if _, err := db.Exec(`INSERT INTO orders (id, status, amount, qty, region, customer_id) VALUES (20002,1,1.0,1,'us-east',1),(500,2,2.0,2,'us-west',2)`); err == nil {
		t.Fatalf("expected cross-batch duplicate PK error")
	}

	// COUNT(*) after bulk insert.
	if err := db.QueryRow(`SELECT COUNT(*) FROM orders`).Scan(&cnt); err != nil || cnt != 10000 {
		t.Fatalf("COUNT(*) after insert = (%d, %v), want (10000, nil)", cnt, err)
	}

	// Top-N with DESC, tie-breaking ASC, LIMIT + OFFSET.
	rows, err := db.Query(`SELECT id, amount FROM orders ORDER BY amount DESC, id ASC LIMIT 5 OFFSET 2`)
	if err != nil {
		t.Fatalf("Top-N OFFSET query: %v", err)
	}
	// Every 2,000th amount is NULL, which DESC puts first, as in PostgreSQL.
	var got []string
	for rows.Next() {
		var id int64
		var amt sql.NullFloat64
		if err := rows.Scan(&id, &amt); err != nil {
			t.Fatalf("Scan Top-N: %v", err)
		}
		got = append(got, fmt.Sprint(id, amt.Float64, amt.Valid))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()
	if want := "[6000 0 false 8000 0 false 10000 0 false 129 99.9 true 1129 99.9 true]"; fmt.Sprint(got) != want {
		t.Fatalf("Top-N OFFSET = %v, want %s", got, want)
	}

	// GROUP BY with composite (INT, TEXT) + NULLs + ORDER BY.
	grows, err := db.Query(`SELECT status, region, COUNT(*), SUM(amount) FROM orders GROUP BY status, region ORDER BY status ASC, region ASC NULLS LAST`)
	if err != nil {
		t.Fatalf("GROUP BY ORDER BY: %v", err)
	}
	var groupTotal int64
	for grows.Next() {
		var st int
		var reg sql.NullString
		var gc int64
		var gsum sql.NullFloat64
		if err := grows.Scan(&st, &reg, &gc, &gsum); err != nil {
			t.Fatalf("Scan GROUP BY: %v", err)
		}
		groupTotal += gc
	}
	_ = grows.Close()
	if groupTotal != 10000 {
		t.Fatalf("GROUP BY total count = %d, want 10000", groupTotal)
	}

	// EXPLAIN must report columnar_vcsb_scan for both Top-N and GROUP BY ... ORDER BY.
	for _, q := range []string{
		`EXPLAIN SELECT id, amount FROM orders ORDER BY amount DESC, id ASC LIMIT 10`,
		`EXPLAIN SELECT status, region, COUNT(*) FROM orders GROUP BY status, region ORDER BY status, region`,
	} {
		var planText string
		if err := db.QueryRow(q).Scan(&planText); err != nil {
			t.Fatalf("EXPLAIN %q: %v", q, err)
		}
		if !strings.Contains(planText, "columnar_vcsb_scan") {
			t.Fatalf("EXPLAIN %q missing columnar_vcsb_scan: %s", q, planText)
		}
	}

	// UPDATE + DELETE + COUNT(*) + reopen verification.
	if _, err := db.Exec(`UPDATE orders SET status = 9 WHERE id = 42`); err != nil {
		t.Fatalf("UPDATE: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM orders WHERE id = 43`); err != nil {
		t.Fatalf("DELETE: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM orders`).Scan(&cnt); err != nil || cnt != 9999 {
		t.Fatalf("COUNT(*) after update+delete = (%d, %v), want (9999, nil)", cnt, err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db2, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()
	if err := db2.QueryRow(`SELECT COUNT(*) FROM orders`).Scan(&cnt); err != nil || cnt != 9999 {
		t.Fatalf("reopened COUNT(*) = (%d, %v), want (9999, nil)", cnt, err)
	}
}

func TestColumnarSQLDirectInsertEdgeCases(t *testing.T) {
	path := filepath.Join(t.TempDir(), "columnar_direct_edges.vdb")
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// 1. TEXT PRIMARY KEY with quotes, backslashes, newlines, UTF-8, and NUL bytes.
	if _, err := db.Exec(`CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT) USING columnar`); err != nil {
		t.Fatalf("CREATE TABLE kv: %v", err)
	}
	weirdKeys := []string{
		`plain`,
		`quote"here`,
		`back\slash`,
		"line1\nline2\t\r",
		"emoji-🚀-日本語",
		"with\x00nul\x00bytes",
	}
	for i, k := range weirdKeys {
		if _, err := db.Exec(`INSERT INTO kv (k, v) VALUES (?, ?)`, k, fmt.Sprintf("v-%d", i)); err != nil {
			t.Fatalf("INSERT weird key %q: %v", k, err)
		}
	}
	for i, k := range weirdKeys {
		var got string
		if err := db.QueryRow(`SELECT v FROM kv WHERE k = ?`, k).Scan(&got); err != nil {
			t.Fatalf("SELECT weird key %q: %v", k, err)
		}
		if want := fmt.Sprintf("v-%d", i); got != want {
			t.Fatalf("SELECT weird key %q = %q, want %q", k, got, want)
		}
	}
	// Oversized NUL-heavy TEXT PRIMARY KEY must fail cleanly with ErrKeyTooLarge (not panic/corrupt).
	nulHeavy := strings.Repeat("\x00", 300)
	if _, err := db.Exec(`INSERT INTO kv (k, v) VALUES (?, 'x')`, nulHeavy); err == nil {
		t.Fatalf("expected ErrKeyTooLarge for 300-NUL TEXT PRIMARY KEY")
	}

	// 2. DOUBLE PRIMARY KEY with -0.0 vs +0.0 duplicate detection.
	if _, err := db.Exec(`CREATE TABLE fp (k DOUBLE PRECISION PRIMARY KEY, v BIGINT) USING columnar`); err != nil {
		t.Fatalf("CREATE TABLE fp: %v", err)
	}
	negZero := math.Copysign(0, -1)
	if _, err := db.Exec(`INSERT INTO fp (k, v) VALUES (?, 1), (?, 2)`, 0.0, negZero); err == nil {
		t.Fatalf("expected duplicate PK error for +0.0 and -0.0 in same batch")
	}
	if _, err := db.Exec(`INSERT INTO fp (k, v) VALUES (?, 1)`, 0.0); err != nil {
		t.Fatalf("INSERT +0.0: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO fp (k, v) VALUES (?, 2)`, negZero); err == nil {
		t.Fatalf("expected duplicate PK error for -0.0 against existing +0.0")
	}

	// 3. Fallback parity: DEFAULT, NOT NULL, CHECK, ON CONFLICT DO NOTHING, explicit tx.
	if _, err := db.Exec(`
		CREATE TABLE guarded (
			id BIGINT PRIMARY KEY,
			tag TEXT DEFAULT 'def',
			req BIGINT NOT NULL,
			pos BIGINT CHECK (pos > 0)
		) USING columnar
	`); err != nil {
		t.Fatalf("CREATE TABLE guarded: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO guarded (id, req, pos) VALUES (1, 10, 5)`); err != nil {
		t.Fatalf("INSERT with omitted DEFAULT column: %v", err)
	}
	var tag string
	if err := db.QueryRow(`SELECT tag FROM guarded WHERE id = 1`).Scan(&tag); err != nil || tag != "def" {
		t.Fatalf("DEFAULT tag = (%q, %v), want ('def', nil)", tag, err)
	}
	if _, err := db.Exec(`INSERT INTO guarded (id, req, pos) VALUES (2, NULL, 5)`); err == nil {
		t.Fatalf("expected NOT NULL violation")
	}
	if _, err := db.Exec(`INSERT INTO guarded (id, req, pos) VALUES (3, 10, -1)`); err == nil {
		t.Fatalf("expected CHECK violation")
	}
	if _, err := db.Exec(`INSERT INTO guarded (id, req, pos) VALUES (1, 99, 5) ON CONFLICT DO NOTHING`); err != nil {
		t.Fatalf("ON CONFLICT DO NOTHING: %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO guarded (id, req, pos) VALUES (4, 20, 7)`); err != nil {
		t.Fatalf("tx INSERT: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM guarded`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("guarded COUNT(*) = (%d, %v), want (2, nil)", cnt, err)
	}
}
