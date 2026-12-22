package driver_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/sql/driver"
)

func TestColumnarSQLEndToEndLifecycle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "columnar_e2e.vdb")
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}

	// 1. CREATE TABLE ... USING columnar with all typed column kinds
	if _, err := db.Exec(`
		CREATE TABLE orders (
			id BIGINT PRIMARY KEY,
			status INTEGER,
			amount BIGINT,
			price DOUBLE PRECISION,
			active BOOLEAN,
			region TEXT,
			meta JSONB
		) USING columnar
	`); err != nil {
		t.Fatalf("CREATE TABLE USING columnar: %v", err)
	}

	// 2. Single-row INSERT
	if _, err := db.Exec(
		`INSERT INTO orders (id, status, amount, price, active, region, meta) VALUES (1, 1, 100, 1.5, true, 'us-east', '{"tag":"a"}')`,
	); err != nil {
		t.Fatalf("single INSERT: %v", err)
	}

	// 3. Multi-row & bulk INSERT (500 rows)
	const totalRows = 500
	for start := 2; start <= totalRows; start += 50 {
		end := start + 49
		if end > totalRows {
			end = totalRows
		}
		var sb strings.Builder
		sb.WriteString(`INSERT INTO orders (id, status, amount, price, active, region, meta) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			amt := fmt.Sprintf("%d", id*10)
			if id%10 == 0 {
				amt = "NULL"
			}
			fmt.Fprintf(&sb, "(%d, %d, %s, %.2f, %t, 'region-%d', '{\"n\":%d}')",
				id, id%5, amt, float64(id)*1.5, id%2 == 0, id%4, id)
		}
		if _, err := db.Exec(sb.String()); err != nil {
			t.Fatalf("bulk INSERT %d..%d: %v", start, end, err)
		}
	}

	// Duplicate PK must be rejected
	if _, err := db.Exec(
		`INSERT INTO orders (id, status, amount, price, active, region, meta) VALUES (1, 1, 1, 1.0, true, 'dup', '{}')`,
	); err == nil {
		t.Fatalf("expected duplicate PK error on columnar table")
	}

	// 4. SELECT aggregates WHERE status = 1
	// Note: id=1 has amount=100; id=6,11,16,... have amount=id*10 (unless id%10==0, which never happens for id%5==1)
	var wantCount, wantSum, wantMin, wantMax int64
	first := true
	for id := int64(1); id <= totalRows; id++ {
		if id%5 != 1 {
			continue
		}
		amt := id * 10
		if id == 1 {
			amt = 100
		}
		wantCount++
		wantSum += amt
		if first || amt < wantMin {
			wantMin = amt
		}
		if first || amt > wantMax {
			wantMax = amt
		}
		first = false
	}

	var gotSum, gotCount, gotMin, gotMax int64
	var gotAvg float64
	if err := db.QueryRow(
		`SELECT SUM(amount), COUNT(*), MIN(amount), MAX(amount), AVG(amount) FROM orders WHERE status = 1`,
	).Scan(&gotSum, &gotCount, &gotMin, &gotMax, &gotAvg); err != nil {
		t.Fatalf("SELECT aggregates: %v", err)
	}
	if gotSum != wantSum || gotCount != wantCount || gotMin != wantMin || gotMax != wantMax {
		t.Fatalf("aggregates got (sum=%d count=%d min=%d max=%d), want (%d %d %d %d)",
			gotSum, gotCount, gotMin, gotMax, wantSum, wantCount, wantMin, wantMax)
	}
	wantAvg := float64(wantSum) / float64(wantCount)
	if math.Abs(gotAvg-wantAvg) > 1e-6 {
		t.Fatalf("AVG got %v, want %v", gotAvg, wantAvg)
	}

	// 5. EXPLAIN and EXPLAIN ANALYZE report columnar_vcsb_scan + projected column count
	var explainText string
	if err := db.QueryRow(`EXPLAIN SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 1`).Scan(&explainText); err != nil {
		t.Fatalf("EXPLAIN: %v", err)
	}
	var explainDoc struct {
		Plan struct {
			AccessPath            string `json:"access_path"`
			ColumnarProjectedCols *int   `json:"columnar_projected_cols"`
		} `json:"plan"`
	}
	if err := json.Unmarshal([]byte(explainText), &explainDoc); err != nil {
		t.Fatalf("unmarshal EXPLAIN: %v (%s)", err, explainText)
	}
	if explainDoc.Plan.AccessPath != "columnar_vcsb_scan" {
		t.Fatalf("EXPLAIN access_path = %q, want columnar_vcsb_scan", explainDoc.Plan.AccessPath)
	}
	if explainDoc.Plan.ColumnarProjectedCols == nil || *explainDoc.Plan.ColumnarProjectedCols != 2 {
		t.Fatalf("EXPLAIN columnar_projected_cols = %v, want 2", explainDoc.Plan.ColumnarProjectedCols)
	}

	var analyzeText string
	if err := db.QueryRow(`EXPLAIN ANALYZE SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 1`).Scan(&analyzeText); err != nil {
		t.Fatalf("EXPLAIN ANALYZE: %v", err)
	}
	var analyzeDoc struct {
		Plan struct {
			Analyze struct {
				ColumnarScan          bool `json:"columnar_scan"`
				ColumnarProjectedCols int  `json:"columnar_projected_cols"`
			} `json:"analyze"`
		} `json:"plan"`
	}
	if err := json.Unmarshal([]byte(analyzeText), &analyzeDoc); err != nil {
		t.Fatalf("unmarshal EXPLAIN ANALYZE: %v (%s)", err, analyzeText)
	}
	if !analyzeDoc.Plan.Analyze.ColumnarScan || analyzeDoc.Plan.Analyze.ColumnarProjectedCols != 2 {
		t.Fatalf("EXPLAIN ANALYZE got columnar_scan=%v cols=%d, want true, 2 (%s)",
			analyzeDoc.Plan.Analyze.ColumnarScan, analyzeDoc.Plan.Analyze.ColumnarProjectedCols, analyzeText)
	}

	// 6. Primary-key point lookup (GetColumnarInto)
	var ptRegion string
	var ptAmt int64
	if err := db.QueryRow(`SELECT region, amount FROM orders WHERE id = 1`).Scan(&ptRegion, &ptAmt); err != nil {
		t.Fatalf("PK point lookup: %v", err)
	}
	if ptRegion != "us-east" || ptAmt != 100 {
		t.Fatalf("PK point lookup got (%q, %d), want (us-east, 100)", ptRegion, ptAmt)
	}

	// 7. GROUP BY + ORDER BY fallback
	rows, err := db.Query(`SELECT region, COUNT(*) FROM orders WHERE status = 1 GROUP BY region`)
	if err != nil {
		t.Fatalf("GROUP BY: %v", err)
	}
	groupCount := 0
	for rows.Next() {
		var r string
		var c int64
		if err := rows.Scan(&r, &c); err != nil {
			t.Fatalf("GROUP BY scan: %v", err)
		}
		groupCount++
	}
	_ = rows.Close()
	if groupCount == 0 {
		t.Fatalf("GROUP BY returned 0 groups")
	}

	var topID int64
	if err := db.QueryRow(`SELECT id FROM orders WHERE status = 1 ORDER BY id DESC LIMIT 1`).Scan(&topID); err != nil {
		t.Fatalf("ORDER BY DESC LIMIT 1: %v", err)
	}
	if topID != 496 {
		t.Fatalf("ORDER BY DESC topID = %d, want 496", topID)
	}

	// 8. CREATE INDEX on columnar table
	if _, err := db.Exec(`CREATE INDEX idx_orders_status ON orders (status)`); err != nil {
		t.Fatalf("CREATE INDEX: %v", err)
	}

	// 9. UPDATE and DELETE
	res, err := db.Exec(`UPDATE orders SET amount = 9999 WHERE id = 1`)
	if err != nil {
		t.Fatalf("UPDATE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("UPDATE affected = %d, want 1", n)
	}
	var updatedAmt int64
	if err := db.QueryRow(`SELECT amount FROM orders WHERE id = 1`).Scan(&updatedAmt); err != nil {
		t.Fatalf("SELECT after UPDATE: %v", err)
	}
	if updatedAmt != 9999 {
		t.Fatalf("updated amount = %d, want 9999", updatedAmt)
	}

	res, err = db.Exec(`DELETE FROM orders WHERE status = 0 AND id <= 200`)
	if err != nil {
		t.Fatalf("DELETE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 40 {
		t.Fatalf("DELETE status=0 AND id<=200 affected = %d, want 40", n)
	}

	// 10. Transactions: BEGIN / SAVEPOINT / ROLLBACK TO SAVEPOINT / COMMIT / ROLLBACK
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO orders (id, status, amount, price, active, region, meta) VALUES (9001, 1, 500, 5.0, true, 'tx', '{}')`); err != nil {
		t.Fatalf("tx INSERT: %v", err)
	}
	if _, err := tx.Exec(`SAVEPOINT sp1`); err != nil {
		t.Fatalf("SAVEPOINT: %v", err)
	}
	if _, err := tx.Exec(`DELETE FROM orders WHERE id = 1`); err != nil {
		t.Fatalf("tx DELETE: %v", err)
	}
	var txCntAfterDel int64
	if err := tx.QueryRow(`SELECT COUNT(*) FROM orders WHERE id = 1`).Scan(&txCntAfterDel); err != nil {
		t.Fatalf("tx SELECT after DELETE: %v", err)
	}
	if txCntAfterDel != 0 {
		t.Fatalf("tx SELECT after DELETE got %d, want 0", txCntAfterDel)
	}
	if _, err := tx.Exec(`ROLLBACK TO SAVEPOINT sp1`); err != nil {
		t.Fatalf("ROLLBACK TO SAVEPOINT: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("COMMIT: %v", err)
	}

	// Verify id=1 survived (rolled back to sp1) and id=9001 committed
	var postTxCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM orders WHERE id = 1 OR id = 9001`).Scan(&postTxCount); err != nil {
		t.Fatalf("post-tx SELECT: %v", err)
	}
	if postTxCount != 2 {
		t.Fatalf("post-tx count for id IN (1, 9001) = %d, want 2", postTxCount)
	}

	// Rolled-back transaction must not mutate persisted state
	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN tx2: %v", err)
	}
	if _, err := tx2.Exec(`DELETE FROM orders WHERE id = 9001`); err != nil {
		t.Fatalf("tx2 DELETE: %v", err)
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatalf("ROLLBACK tx2: %v", err)
	}

	// 11. JOIN columnar table with a second table
	if _, err := db.Exec(`CREATE TABLE regions (code TEXT PRIMARY KEY, label TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE regions: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO regions (code, label) VALUES ('tx', 'Texas')`); err != nil {
		t.Fatalf("INSERT regions: %v", err)
	}
	var joinedLabel string
	if err := db.QueryRow(`SELECT r.label FROM orders o JOIN regions r ON o.region = r.code WHERE o.id = 9001`).Scan(&joinedLabel); err != nil {
		t.Fatalf("JOIN columnar + doc: %v", err)
	}
	if joinedLabel != "Texas" {
		t.Fatalf("JOIN label = %q, want Texas", joinedLabel)
	}

	// Capture expected sum before close/reopen
	var sumBeforeClose, cntBeforeClose int64
	if err := db.QueryRow(`SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 1`).Scan(&sumBeforeClose, &cntBeforeClose); err != nil {
		t.Fatalf("SELECT before close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// 12. Reopen and verify full durability + columnar metadata preserved
	db2, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("reopen sql.Open: %v", err)
	}
	defer func() { _ = db2.Close() }()

	var sumAfterReopen, cntAfterReopen int64
	if err := db2.QueryRow(`SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 1`).Scan(&sumAfterReopen, &cntAfterReopen); err != nil {
		t.Fatalf("SELECT after reopen: %v", err)
	}
	if sumAfterReopen != sumBeforeClose || cntAfterReopen != cntBeforeClose {
		t.Fatalf("after reopen got (%d, %d), want (%d, %d)",
			sumAfterReopen, cntAfterReopen, sumBeforeClose, cntBeforeClose)
	}

	var reopenExplain string
	if err := db2.QueryRow(`EXPLAIN SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 1`).Scan(&reopenExplain); err != nil {
		t.Fatalf("EXPLAIN after reopen: %v", err)
	}
	if !strings.Contains(reopenExplain, `"columnar_vcsb_scan"`) {
		t.Fatalf("EXPLAIN after reopen lost columnar_vcsb_scan: %s", reopenExplain)
	}

	// 13. TRUNCATE preserves columnar mode
	if _, err := db2.Exec(`TRUNCATE TABLE orders`); err != nil {
		t.Fatalf("TRUNCATE: %v", err)
	}
	var cntAfterTrunc int64
	if err := db2.QueryRow(`SELECT COUNT(*) FROM orders`).Scan(&cntAfterTrunc); err != nil {
		t.Fatalf("COUNT after TRUNCATE: %v", err)
	}
	if cntAfterTrunc != 0 {
		t.Fatalf("COUNT after TRUNCATE = %d, want 0", cntAfterTrunc)
	}
	if _, err := db2.Exec(`INSERT INTO orders (id, status, amount, price, active, region, meta) VALUES (1, 1, 42, 1.0, true, 'fresh', '{}')`); err != nil {
		t.Fatalf("INSERT after TRUNCATE: %v", err)
	}
	var sumAfterTrunc int64
	if err := db2.QueryRow(`SELECT SUM(amount) FROM orders WHERE status = 1`).Scan(&sumAfterTrunc); err != nil {
		t.Fatalf("SUM after TRUNCATE: %v", err)
	}
	if sumAfterTrunc != 42 {
		t.Fatalf("SUM after TRUNCATE = %d, want 42", sumAfterTrunc)
	}
}

func TestColumnarSQLSecondaryFeaturesAndEdgeCases(t *testing.T) {
	path := filepath.Join(t.TempDir(), "columnar_edge.vdb")
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// 1. Parent columnar table with JSONB column
	if _, err := db.Exec(`
		CREATE TABLE customers (
			id BIGINT PRIMARY KEY,
			status INTEGER,
			name TEXT,
			meta JSONB
		) USING columnar
	`); err != nil {
		t.Fatalf("CREATE TABLE customers: %v", err)
	}
	if _, err := db.Exec(`
		INSERT INTO customers (id, status, name, meta) VALUES
			(1, 1, 'alice', '{"tier":"gold"}'),
			(2, 2, 'bob', '{"tier":"silver"}'),
			(3, 2, 'carol', '{"tier":"bronze"}')
	`); err != nil {
		t.Fatalf("INSERT customers: %v", err)
	}

	// 2. Projected JSONB column must return actual JSON, NOT NULL!
	var metaJSON string
	if err := db.QueryRow(`SELECT meta FROM customers WHERE id = 1`).Scan(&metaJSON); err != nil {
		t.Fatalf("SELECT JSONB meta: %v", err)
	}
	if !strings.Contains(metaJSON, `"gold"`) {
		t.Fatalf("SELECT meta = %q, want JSON containing gold", metaJSON)
	}
	// Also test without PK point lookup (forces columnar scan path on TypeDynamic)
	var metaScan string
	if err := db.QueryRow(`SELECT meta FROM customers WHERE status = 1`).Scan(&metaScan); err != nil {
		t.Fatalf("SELECT JSONB meta scan: %v", err)
	}
	if !strings.Contains(metaScan, `"gold"`) {
		t.Fatalf("SELECT meta (scan) = %q, want JSON containing gold", metaScan)
	}

	// 3. Nested OR predicate in SQL
	var nestedOrCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM customers WHERE status = 1 OR (status = 2 AND (id = 2 OR id = 3))`).Scan(&nestedOrCount); err != nil {
		t.Fatalf("nested OR SELECT: %v", err)
	}
	if nestedOrCount != 3 {
		t.Fatalf("nested OR COUNT(*) = %d, want 3", nestedOrCount)
	}

	// 4. INSERT ... SELECT ... ON CONFLICT DO NOTHING
	if _, err := db.Exec(`CREATE TABLE staging (id BIGINT PRIMARY KEY, status INTEGER, name TEXT, meta JSONB)`); err != nil {
		t.Fatalf("CREATE TABLE staging: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO staging (id, status, name, meta) VALUES (1, 9, 'dup', '{}'), (4, 1, 'dave', '{"tier":"platinum"}')`); err != nil {
		t.Fatalf("INSERT staging: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO customers (id, status, name, meta) SELECT id, status, name, meta FROM staging ON CONFLICT DO NOTHING`); err != nil {
		t.Fatalf("INSERT SELECT ON CONFLICT DO NOTHING: %v", err)
	}
	var custCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM customers`).Scan(&custCount); err != nil {
		t.Fatalf("COUNT customers after INSERT SELECT: %v", err)
	}
	if custCount != 4 {
		t.Fatalf("COUNT customers = %d, want 4", custCount)
	}

	// 5. ANALYZE on columnar table
	if _, err := db.Exec(`ANALYZE customers`); err != nil {
		t.Fatalf("ANALYZE customers: %v", err)
	}

	// 6. ALTER TABLE ADD COLUMN on non-empty columnar table (triggers storage rewrite)
	if _, err := db.Exec(`ALTER TABLE customers ADD COLUMN note TEXT`); err != nil {
		t.Fatalf("ALTER TABLE ADD COLUMN: %v", err)
	}
	if _, err := db.Exec(`UPDATE customers SET note = 'vip' WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE after ALTER TABLE: %v", err)
	}
	var note string
	if err := db.QueryRow(`SELECT note FROM customers WHERE id = 1`).Scan(&note); err != nil {
		t.Fatalf("SELECT note after ALTER TABLE: %v", err)
	}
	if note != "vip" {
		t.Fatalf("note = %q, want vip", note)
	}
	var explainAfterAlter string
	if err := db.QueryRow(`EXPLAIN SELECT COUNT(*) FROM customers WHERE status = 1`).Scan(&explainAfterAlter); err != nil {
		t.Fatalf("EXPLAIN after ALTER TABLE: %v", err)
	}
	if !strings.Contains(explainAfterAlter, `"columnar_vcsb_scan"`) {
		t.Fatalf("EXPLAIN after ALTER TABLE lost columnar_vcsb_scan: %s", explainAfterAlter)
	}

	// 7. FOREIGN KEY referencing columnar parent + ON DELETE CASCADE on columnar child
	if _, err := db.Exec(`
		CREATE TABLE invoices (
			id BIGINT PRIMARY KEY,
			customer_id BIGINT REFERENCES customers(id) ON DELETE CASCADE,
			total BIGINT
		) USING columnar
	`); err != nil {
		t.Fatalf("CREATE TABLE invoices: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO invoices (id, customer_id, total) VALUES (10, 1, 500), (11, 2, 300)`); err != nil {
		t.Fatalf("INSERT invoices: %v", err)
	}
	// Inserting invalid FK must fail
	if _, err := db.Exec(`INSERT INTO invoices (id, customer_id, total) VALUES (12, 999, 100)`); err == nil {
		t.Fatalf("expected FK violation for customer_id=999")
	}
	// Deleting parent customer 2 must cascade delete invoice 11
	if _, err := db.Exec(`DELETE FROM customers WHERE id = 2`); err != nil {
		t.Fatalf("DELETE customer 2 (cascade): %v", err)
	}
	var invCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM invoices`).Scan(&invCount); err != nil {
		t.Fatalf("COUNT invoices after cascade: %v", err)
	}
	if invCount != 1 {
		t.Fatalf("COUNT invoices after cascade = %d, want 1", invCount)
	}

	// 8. SELECT ... FOR UPDATE on columnar table
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN FOR UPDATE: %v", err)
	}
	var lockedName string
	if err := tx.QueryRow(`SELECT name FROM customers WHERE id = 1 FOR UPDATE`).Scan(&lockedName); err != nil {
		_ = tx.Rollback()
		t.Fatalf("SELECT FOR UPDATE: %v", err)
	}
	if lockedName != "alice" {
		_ = tx.Rollback()
		t.Fatalf("SELECT FOR UPDATE name = %q, want alice", lockedName)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("COMMIT FOR UPDATE: %v", err)
	}
}

func setupOrdersBenchDB(b *testing.B, columnar bool, rows int) string {
	b.Helper()
	path := filepath.Join(b.TempDir(), fmt.Sprintf("orders_col_%t.vdb", columnar))
	db, err := sql.Open("vibedb", path)
	if err != nil {
		b.Fatalf("sql.Open: %v", err)
	}
	ddl := `CREATE TABLE orders (
		id BIGINT PRIMARY KEY,
		status INTEGER,
		amount BIGINT,
		price DOUBLE PRECISION,
		active BOOLEAN,
		region TEXT
	)`
	if columnar {
		ddl += ` USING columnar`
	}
	if _, err := db.Exec(ddl); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	const chunk = 64
	for start := 1; start <= rows; start += chunk {
		end := start + chunk - 1
		if end > rows {
			end = rows
		}
		var sb strings.Builder
		sb.WriteString(`INSERT INTO orders (id, status, amount, price, active, region) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, %d, %d, %.2f, %t, 'region-%d')",
				id, id%5, id*10, float64(id)*1.5, id%2 == 0, id%4)
		}
		if _, err := db.Exec(sb.String()); err != nil {
			b.Fatalf("bulk INSERT %d..%d: %v", start, end, err)
		}
	}
	if err := db.Close(); err != nil {
		b.Fatalf("db.Close: %v", err)
	}
	return path
}

func BenchmarkEndToEndSQLColumnarVsDocument(b *testing.B) {
	const benchRows = 20000
	const q = `SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 1`

	colPath := setupOrdersBenchDB(b, true, benchRows)
	docPath := setupOrdersBenchDB(b, false, benchRows)

	for _, tc := range []struct {
		name string
		path string
	}{
		{"VCSB_Columnar_TypedRuntime", colPath},
		{"VCS1_Document_TypedRuntime", docPath},
	} {
		b.Run(tc.name, func(b *testing.B) {
			ctx := context.Background()
			rt, err := driver.Open(tc.path)
			if err != nil {
				b.Fatalf("driver.Open: %v", err)
			}
			defer func() { _ = rt.Close() }()
			sess, err := rt.NewSession(ctx)
			if err != nil {
				b.Fatalf("NewSession: %v", err)
			}
			defer func() { _ = sess.Close() }()
			ps, err := sess.Prepare(ctx, q)
			if err != nil {
				b.Fatalf("Prepare: %v", err)
			}
			defer func() { _ = ps.Close() }()

			// Warm up
			res, err := ps.Query(ctx, nil)
			if err != nil {
				b.Fatalf("warmup Query: %v", err)
			}
			if !res.Next() {
				b.Fatalf("expected 1 row")
			}
			_ = res.Close()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := ps.Query(ctx, nil)
				if err != nil {
					b.Fatalf("Query: %v", err)
				}
				if !res.Next() {
					b.Fatalf("expected 1 row")
				}
				if err := res.Close(); err != nil {
					b.Fatalf("Close: %v", err)
				}
			}
		})
	}

	for _, tc := range []struct {
		name string
		path string
	}{
		{"VCSB_Columnar_DatabaseSQL", colPath},
		{"VCS1_Document_DatabaseSQL", docPath},
	} {
		b.Run(tc.name, func(b *testing.B) {
			db, err := sql.Open("vibedb", tc.path)
			if err != nil {
				b.Fatalf("sql.Open: %v", err)
			}
			defer func() { _ = db.Close() }()
			stmt, err := db.Prepare(q)
			if err != nil {
				b.Fatalf("Prepare: %v", err)
			}
			defer func() { _ = stmt.Close() }()

			var sumAmt, cnt int64
			if err := stmt.QueryRow().Scan(&sumAmt, &cnt); err != nil {
				b.Fatalf("warmup Scan: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := stmt.QueryRow().Scan(&sumAmt, &cnt); err != nil {
					b.Fatalf("Scan: %v", err)
				}
			}
		})
	}
}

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
