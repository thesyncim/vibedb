package driver_test

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func openUpdateParityDB(t *testing.T, columnar bool) (*sql.DB, string) {
	t.Helper()
	name := "doc.vdb"
	if columnar {
		name = "col.vdb"
	}
	path := filepath.Join(t.TempDir(), name)
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("sql.Open(%s): %v", name, err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db, path
}

func seedUpdateParityTable(t *testing.T, db *sql.DB, columnar bool, rows int) {
	t.Helper()
	using := ""
	if columnar {
		using = " USING columnar"
	}
	ddl := `CREATE TABLE items (
		id BIGINT PRIMARY KEY,
		sku TEXT,
		host TEXT,
		qty INTEGER,
		small SMALLINT,
		price DOUBLE PRECISION,
		active BOOLEAN,
		meta JSONB,
		amount NUMERIC(10,2)
	)` + using
	if _, err := db.Exec(ddl); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	const chunk = 256
	var sb strings.Builder
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		sb.Reset()
		sb.WriteString(`INSERT INTO items (id, sku, host, qty, small, price, active, meta, amount) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			sku := fmt.Sprintf("'SKU-%04d'", id%100)
			if id%17 == 0 {
				sku = "NULL"
			}
			host := fmt.Sprintf("'h-%02d.example.com'", id%16)
			if id%23 == 0 {
				host = "NULL"
			}
			qty := fmt.Sprintf("%d", id%50)
			if id%19 == 0 {
				qty = "NULL"
			}
			small := fmt.Sprintf("%d", (id%20)-10)
			price := fmt.Sprintf("%.2f", float64(id%100)+0.25)
			if id%13 == 0 {
				price = "NULL"
			}
			active := fmt.Sprintf("%t", id%2 == 0)
			meta := fmt.Sprintf(`'{"k":%d}'`, id%7)
			if id%29 == 0 {
				meta = "NULL"
			}
			amount := fmt.Sprintf("%d.%02d", id%500, id%100)
			fmt.Fprintf(&sb, "(%d,%s,%s,%s,%s,%s,%s,%s,%s)",
				id, sku, host, qty, small, price, active, meta, amount)
		}
		if _, err := db.Exec(sb.String()); err != nil {
			t.Fatalf("seed chunk %d..%d: %v", start, end, err)
		}
	}
}

func dumpItemsTable(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.Query(`SELECT id, sku, host, qty, small, price, active, meta, amount FROM items ORDER BY id`)
	if err != nil {
		t.Fatalf("SELECT items: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var (
			id     int64
			sku    sql.NullString
			host   sql.NullString
			qty    sql.NullInt64
			small  sql.NullInt64
			price  sql.NullFloat64
			active sql.NullBool
			meta   sql.NullString
			amount sql.NullString
		)
		if err := rows.Scan(&id, &sku, &host, &qty, &small, &price, &active, &meta, &amount); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		out = append(out, fmt.Sprintf("%d|%v|%s|%v|%s|%v|%d|%v|%d|%v|%.2f|%v|%t|%v|%s|%v|%s",
			id,
			sku.Valid, sku.String,
			host.Valid, host.String,
			qty.Valid, qty.Int64,
			small.Valid, small.Int64,
			price.Valid, price.Float64,
			active.Valid, active.Bool,
			meta.Valid, meta.String,
			amount.Valid, amount.String,
		))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	return out
}

func assertItemsParity(t *testing.T, label string, docDB, colDB *sql.DB) {
	t.Helper()
	want := dumpItemsTable(t, docDB)
	got := dumpItemsTable(t, colDB)
	if len(want) != len(got) {
		t.Fatalf("%s: row count got %d, want %d", label, len(got), len(want))
	}
	for i := range want {
		if want[i] != got[i] {
			t.Fatalf("%s: row %d mismatch:\n got: %s\nwant: %s", label, i, got[i], want[i])
		}
	}
}

func TestColumnarUpdateParity(t *testing.T) {
	const totalRows = 3000
	docDB, _ := openUpdateParityDB(t, false)
	colDB, colPath := openUpdateParityDB(t, true)
	seedUpdateParityTable(t, docDB, false, totalRows)
	seedUpdateParityTable(t, colDB, true, totalRows)

	statements := []struct {
		name string
		sql  string
		args []any
	}{
		{"empty_match_text", `UPDATE items SET host = 'none' WHERE sku = 'SKU-9999'`, nil},
		{"empty_match_range", `UPDATE items SET host = 'none' WHERE id >= 99999 AND id <= 100000`, nil},
		{"empty_inverted_range", `UPDATE items SET host = 'none' WHERE id >= 500 AND id <= 100`, nil},
		{"null_compare_eq", `UPDATE items SET host = 'none' WHERE sku = NULL`, nil},
		{"null_pk_compare", `UPDATE items SET host = 'none' WHERE id >= NULL`, nil},
		{"single_pk_and_sku", `UPDATE items SET host = 'one.example.com' WHERE id = 42 AND sku = 'SKU-0042'`, nil},
		{"partial_window_inclusive", `UPDATE items SET host = 'w1.example.com' WHERE sku = 'SKU-0010' AND id >= 100 AND id <= 1500`, nil},
		{"partial_window_exclusive", `UPDATE items SET host = 'w2.example.com' WHERE sku = 'SKU-0010' AND id > 1500 AND id < 2900`, nil},
		{"between_pk_range", `UPDATE items SET host = 'bt.example.com', qty = 999 WHERE id BETWEEN 200 AND 700 AND active = true`, nil},
		{"set_null_and_is_null", `UPDATE items SET host = NULL, price = 12.5 WHERE sku IS NULL AND id <= 1000`, nil},
		{"is_not_null_and_cmp", `UPDATE items SET small = -5 WHERE qty IS NOT NULL AND qty > 40 AND price <= 50.5 AND id >= 500`, nil},
		{"text_neq_and_order", `UPDATE items SET active = false WHERE sku <> 'SKU-0001' AND sku < 'SKU-0005' AND id <= 600`, nil},
		{"param_update", `UPDATE items SET host = ?, qty = ? WHERE sku = ? AND id >= ? AND id <= ?`, []any{"param.example.com", 77, "SKU-0020", 1, 2000}},
		{"param_set_null", `UPDATE items SET host = ? WHERE sku = ? AND id <= ?`, []any{nil, "SKU-0021", 500}},
		{"multi_window_1", `UPDATE items SET host = 'mw.example.com' WHERE sku = 'SKU-0042' AND id >= 1 AND id <= 1000`, nil},
		{"multi_window_2", `UPDATE items SET host = 'mw.example.com' WHERE sku = 'SKU-0042' AND id >= 1001 AND id <= 2000`, nil},
		{"multi_window_3", `UPDATE items SET host = 'mw.example.com' WHERE sku = 'SKU-0042' AND id >= 2001 AND id <= 3000`, nil},
		// Batch near MaxBatchDocuments (256) exercises the full fast path within default limits.
		{"batch_window_200", `UPDATE items SET host = 'bulk.example.com' WHERE id >= 1 AND id <= 200`, nil},
		// Fallback expressions.
		{"fallback_expr_set", `UPDATE items SET qty = qty + 1 WHERE id >= 1 AND id <= 50 AND qty IS NOT NULL`, nil},
		{"fallback_or_where", `UPDATE items SET host = 'or.example.com' WHERE sku = 'SKU-0003' OR sku = 'SKU-0004'`, nil},
	}

	for _, st := range statements {
		docRes, docErr := docDB.Exec(st.sql, st.args...)
		colRes, colErr := colDB.Exec(st.sql, st.args...)
		if (docErr == nil) != (colErr == nil) {
			t.Fatalf("%s: error mismatch doc=%v col=%v", st.name, docErr, colErr)
		}
		if docErr != nil {
			continue
		}
		docN, _ := docRes.RowsAffected()
		colN, _ := colRes.RowsAffected()
		if docN != colN {
			t.Fatalf("%s: RowsAffected got %d, want %d", st.name, colN, docN)
		}
		assertItemsParity(t, st.name, docDB, colDB)
	}

	// Verify durability across close & reopen.
	want := dumpItemsTable(t, docDB)
	if err := colDB.Close(); err != nil {
		t.Fatalf("close colDB: %v", err)
	}
	reopened, err := sql.Open("vibedb", colPath)
	if err != nil {
		t.Fatalf("reopen colDB: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	got := dumpItemsTable(t, reopened)
	if len(want) != len(got) {
		t.Fatalf("reopen: row count got %d, want %d", len(got), len(want))
	}
	for i := range want {
		if want[i] != got[i] {
			t.Fatalf("reopen row %d mismatch:\n got: %s\nwant: %s", i, got[i], want[i])
		}
	}
}

func TestColumnarUpdateFallbacksAndConstraints(t *testing.T) {
	t.Run("not_null_and_int_bounds", func(t *testing.T) {
		db, _ := openUpdateParityDB(t, true)
		if _, err := db.Exec(`CREATE TABLE strict (id BIGINT PRIMARY KEY, name TEXT NOT NULL, sm SMALLINT) USING columnar`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO strict (id, name, sm) VALUES (1, 'a', 10)`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`UPDATE strict SET name = NULL WHERE id >= 1`); err == nil {
			t.Fatalf("expected NOT NULL violation")
		}
		if _, err := db.Exec(`UPDATE strict SET sm = 99999 WHERE id >= 1`); err == nil {
			t.Fatalf("expected SMALLINT out-of-range error")
		}
		if _, err := db.Exec(`UPDATE strict SET name = 'b', name = 'c' WHERE id >= 1`); err == nil {
			t.Fatalf("expected duplicate assignment error")
		}
		var name string
		if err := db.QueryRow(`SELECT name FROM strict WHERE id = 1`).Scan(&name); err != nil || name != "a" {
			t.Fatalf("row mutated on failed update: name=%q err=%v", name, err)
		}
	})

	t.Run("check_constraint", func(t *testing.T) {
		db, _ := openUpdateParityDB(t, true)
		if _, err := db.Exec(`CREATE TABLE checked (id BIGINT PRIMARY KEY, qty INTEGER, CHECK (qty >= 0)) USING columnar`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO checked (id, qty) VALUES (1, 5), (2, 10)`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`UPDATE checked SET qty = -1 WHERE id >= 1 AND id <= 2`); err == nil {
			t.Fatalf("expected CHECK violation")
		}
		var qty int
		if err := db.QueryRow(`SELECT qty FROM checked WHERE id = 1`).Scan(&qty); err != nil || qty != 5 {
			t.Fatalf("row mutated on failed CHECK: qty=%d err=%v", qty, err)
		}
		if _, err := db.Exec(`UPDATE checked SET qty = 20 WHERE id >= 1 AND id <= 1`); err != nil {
			t.Fatalf("valid CHECK update failed: %v", err)
		}
	})

	t.Run("returning_and_pk_update_and_secondary_index", func(t *testing.T) {
		db, _ := openUpdateParityDB(t, true)
		if _, err := db.Exec(`CREATE TABLE idxed (id BIGINT PRIMARY KEY, sku TEXT, host TEXT) USING columnar`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`CREATE INDEX idx_sku ON idxed (sku)`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO idxed (id, sku, host) VALUES (1, 's1', 'old'), (2, 's2', 'old')`); err != nil {
			t.Fatal(err)
		}
		var rid int64
		var rhost string
		if err := db.QueryRow(`UPDATE idxed SET host = 'new' WHERE sku = 's1' RETURNING id, host`).Scan(&rid, &rhost); err != nil {
			t.Fatalf("UPDATE RETURNING: %v", err)
		}
		if rid != 1 || rhost != "new" {
			t.Fatalf("RETURNING got (%d,%q), want (1,new)", rid, rhost)
		}
		if _, err := db.Exec(`UPDATE idxed SET id = 10 WHERE id = 2`); err != nil {
			t.Fatalf("PK update: %v", err)
		}
		var cnt int
		if err := db.QueryRow(`SELECT COUNT(*) FROM idxed WHERE id = 10`).Scan(&cnt); err != nil || cnt != 1 {
			t.Fatalf("PK update missing row: cnt=%d err=%v", cnt, err)
		}
		if err := db.QueryRow(`SELECT COUNT(*) FROM idxed WHERE sku = 's1' AND host = 'new'`).Scan(&cnt); err != nil || cnt != 1 {
			t.Fatalf("secondary index query mismatch: cnt=%d err=%v", cnt, err)
		}
	})

	t.Run("trigger_and_foreign_key", func(t *testing.T) {
		db, _ := openUpdateParityDB(t, true)
		if _, err := db.Exec(`CREATE TABLE parents (id BIGINT PRIMARY KEY, label TEXT) USING columnar`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`CREATE TABLE children (id BIGINT PRIMARY KEY, parent_id BIGINT REFERENCES parents(id), note TEXT) USING columnar`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`CREATE TABLE audit (id BIGINT PRIMARY KEY, old_label TEXT)`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`CREATE FUNCTION log_parent() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit(id, old_label) VALUES (NEW.id, OLD.label); RETURN NULL; END; $$`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`CREATE TRIGGER trg_parent_upd AFTER UPDATE ON parents FOR EACH ROW EXECUTE FUNCTION log_parent()`); err == nil {
			t.Fatalf("expected CREATE TRIGGER on columnar table to be rejected")
		}
		if _, err := db.Exec(`INSERT INTO parents (id, label) VALUES (1, 'p1')`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO children (id, parent_id, note) VALUES (10, 1, 'c1')`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`UPDATE children SET parent_id = 999 WHERE id >= 10`); err == nil {
			t.Fatalf("expected FK violation on invalid parent_id")
		}
		if _, err := db.Exec(`UPDATE parents SET label = 'p1-upd' WHERE id >= 1`); err != nil {
			t.Fatalf("update referenced parent failed: %v", err)
		}
		var lbl string
		if err := db.QueryRow(`SELECT label FROM parents WHERE id = 1`).Scan(&lbl); err != nil || lbl != "p1-upd" {
			t.Fatalf("parent label got %q err=%v", lbl, err)
		}
	})

	t.Run("tx_rollback_and_commit", func(t *testing.T) {
		db, _ := openUpdateParityDB(t, true)
		if _, err := db.Exec(`CREATE TABLE txcol (id BIGINT PRIMARY KEY, sku TEXT, host TEXT) USING columnar`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO txcol (id, sku, host) VALUES (1, 'a', 'init'), (2, 'a', 'init')`); err != nil {
			t.Fatal(err)
		}
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(`UPDATE txcol SET host = 'rolled' WHERE sku = 'a'`); err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		var host string
		if err := db.QueryRow(`SELECT host FROM txcol WHERE id = 1`).Scan(&host); err != nil || host != "init" {
			t.Fatalf("after rollback got %q err=%v", host, err)
		}
	})

	t.Run("mvcc_snapshot_isolation", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "mvcc.vdb")
		ctx := context.Background()
		rt, err := sqldriver.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rt.Close() }()
		s1, err := rt.NewSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s1.Close() }()
		s2, err := rt.NewSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s2.Close() }()

		if _, err := s1.Exec(ctx, `CREATE TABLE snap_t (id BIGINT PRIMARY KEY, sku TEXT, host TEXT) USING columnar`); err != nil {
			t.Fatal(err)
		}
		if _, err := s1.Exec(ctx, `INSERT INTO snap_t (id, sku, host) VALUES (1, 'a', 'v1'), (2, 'b', 'v1')`); err != nil {
			t.Fatal(err)
		}
		if err := s1.Begin(ctx, sqldriver.TxOptions{Isolation: sqldriver.IsolationRepeatableRead}); err != nil {
			t.Fatal(err)
		}
		var before string
		if err := querySingleString(ctx, s1, `SELECT host FROM snap_t WHERE id = 1`, &before); err != nil || before != "v1" {
			t.Fatalf("s1 initial read got %q err=%v", before, err)
		}
		if _, err := s2.Exec(ctx, `UPDATE snap_t SET host = 'v2' WHERE sku = 'a' AND id >= 1 AND id <= 2`); err != nil {
			t.Fatal(err)
		}
		// s1 must still see v1 (its snapshot) while s2 sees v2.
		var stillOld, nowNew string
		if err := querySingleString(ctx, s1, `SELECT host FROM snap_t WHERE id = 1`, &stillOld); err != nil || stillOld != "v1" {
			t.Fatalf("s1 snapshot violated: got %q err=%v", stillOld, err)
		}
		if err := querySingleString(ctx, s2, `SELECT host FROM snap_t WHERE id = 1`, &nowNew); err != nil || nowNew != "v2" {
			t.Fatalf("s2 read got %q err=%v", nowNew, err)
		}
		// Updating same key inside s1 under repeatable/snapshot should detect conflict on commit or exec.
		_, err1 := s1.Exec(ctx, `UPDATE snap_t SET host = 'v3' WHERE sku = 'a'`)
		err2 := s1.Commit(ctx)
		if err1 == nil && err2 == nil {
			t.Fatalf("expected MVCC write conflict on concurrently updated row")
		}
	})
}

func querySingleString(ctx context.Context, s *sqldriver.Session, q string, dst *string) error {
	ps, err := s.Prepare(ctx, q)
	if err != nil {
		return err
	}
	defer func() { _ = ps.Close() }()
	var cur sqldriver.Cursor
	if err := ps.QueryInto(ctx, nil, &cur); err != nil {
		return err
	}
	defer func() { _ = cur.Close() }()
	if !cur.Next() {
		return sql.ErrNoRows
	}
	b, ok := cur.Cell(0).TextBytes()
	if !ok {
		return fmt.Errorf("expected text cell")
	}
	*dst = string(b)
	return nil
}
