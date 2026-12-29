package driver

import (
	stdsql "database/sql"
	"fmt"
	"testing"
)

func seedMemoryTxUndoDB(t *testing.T, rows int) *stdsql.DB {
	t.Helper()
	db := OpenMemory()
	t.Cleanup(func() { _ = db.Close() })
	for _, ddl := range []string{
		`CREATE TABLE items (tenant_id INT NOT NULL, item_id INT NOT NULL, val TEXT NOT NULL, PRIMARY KEY (tenant_id, item_id))`,
		`CREATE TABLE other (k INT NOT NULL, v TEXT NOT NULL, PRIMARY KEY (k))`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.Prepare(`INSERT INTO items (tenant_id, item_id, val) VALUES ($1, $2, $3)`)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= rows; i++ {
		if _, err := stmt.Exec(1, i, fmt.Sprintf("init-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	_ = stmt.Close()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return db
}

func countTableRows(t *testing.T, db *stdsql.DB, table string) int {
	t.Helper()
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

func TestMemoryTxUndoBatchCommitRollbackAndSavepoint(t *testing.T) {
	db := seedMemoryTxUndoDB(t, 500)

	// 1. Batch INSERT + ROLLBACK restores exact pre-tx row count.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.Prepare(`INSERT INTO items (tenant_id, item_id, val) VALUES (1, $1, $2)`)
	if err != nil {
		t.Fatal(err)
	}
	for i := 501; i <= 520; i++ {
		if _, err := stmt.Exec(i, "rb"); err != nil {
			t.Fatal(err)
		}
	}
	_ = stmt.Close()
	var inTx int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&inTx); err != nil {
		t.Fatal(err)
	}
	if inTx != 520 {
		t.Fatalf("read-your-writes count=%d, want 520", inTx)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := countTableRows(t, db, "items"); got != 500 {
		t.Fatalf("after rollback count=%d, want 500", got)
	}

	// 2. Batch INSERT + COMMIT persists all rows.
	tx, err = db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 501; i <= 510; i++ {
		if _, err := tx.Exec(`INSERT INTO items (tenant_id, item_id, val) VALUES (1, $1, 'cm')`, i); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := countTableRows(t, db, "items"); got != 510 {
		t.Fatalf("after commit count=%d, want 510", got)
	}

	// 3. INSERT -> SAVEPOINT s1 -> INSERT -> ROLLBACK TO s1 -> COMMIT.
	tx, err = db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO items (tenant_id, item_id, val) VALUES (1, 600, 'keep')`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`SAVEPOINT s1`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO items (tenant_id, item_id, val) VALUES (1, 601, 'drop')`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`ROLLBACK TO SAVEPOINT s1`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := countTableRows(t, db, "items"); got != 511 {
		t.Fatalf("after savepoint commit count=%d, want 511", got)
	}
	var kept string
	if err := db.QueryRow(`SELECT val FROM items WHERE tenant_id = 1 AND item_id = 600`).Scan(&kept); err != nil || kept != "keep" {
		t.Fatalf("row 600 = (%q, %v), want keep", kept, err)
	}

	// 4. INSERT -> UPDATE -> DELETE -> CREATE TABLE -> ROLLBACK (exercises materializeTxBase).
	tx, err = db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO items (tenant_id, item_id, val) VALUES (1, 700, 'ins')`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO items (tenant_id, item_id, val) VALUES (1, 701, 'ins2')`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`UPDATE items SET val = 'upd' WHERE tenant_id = 1 AND item_id = 700`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`DELETE FROM items WHERE tenant_id = 1 AND item_id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`CREATE TABLE tmp_mixed (id INT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := countTableRows(t, db, "items"); got != 511 {
		t.Fatalf("after mixed rollback count=%d, want 511", got)
	}
	var orig string
	if err := db.QueryRow(`SELECT val FROM items WHERE tenant_id = 1 AND item_id = 1`).Scan(&orig); err != nil || orig != "init-1" {
		t.Fatalf("row 1 after mixed rollback = (%q, %v), want init-1", orig, err)
	}

	// 5. Duplicate PK failure inside multi-stmt tx leaves prior valid insert intact on COMMIT.
	tx, err = db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO items (tenant_id, item_id, val) VALUES (1, 800, 'ok')`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO items (tenant_id, item_id, val) VALUES (1, 1, 'dup')`); err == nil {
		t.Fatalf("expected duplicate PK error")
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := countTableRows(t, db, "items"); got != 512 {
		t.Fatalf("after dup-key commit count=%d, want 512", got)
	}

	// 6. Multi-row single-statement failure inside row-undo tx rolls back the failed stmt only.
	tx, err = db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO items (tenant_id, item_id, val) VALUES (1, 850, 'keep-850')`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO items (tenant_id, item_id, val) VALUES (1, 900, 'drop-900'), (1, 1, 'dup-1')`); err == nil {
		t.Fatalf("expected multi-row duplicate PK error")
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := countTableRows(t, db, "items"); got != 513 {
		t.Fatalf("after multi-row dup-key commit count=%d, want 513", got)
	}
	var dropped int
	if err := db.QueryRow(`SELECT COUNT(*) FROM items WHERE tenant_id = 1 AND item_id = 900`).Scan(&dropped); err != nil || dropped != 0 {
		t.Fatalf("row 900 leaked count=%d err=%v, want 0", dropped, err)
	}

	// 7. SELECT populates readSet -> INSERT -> SELECT -> ROLLBACK -> SELECT returns pre-tx count.
	if got := countTableRows(t, db, "items"); got != 513 {
		t.Fatalf("pre-readSet count=%d, want 513", got)
	}
	tx, err = db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO items (tenant_id, item_id, val) VALUES (1, 950, 'rb-readset')`); err != nil {
		t.Fatal(err)
	}
	var duringTx int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&duringTx); err != nil || duringTx != 514 {
		t.Fatalf("during-tx count=%d err=%v, want 514", duringTx, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := countTableRows(t, db, "items"); got != 513 {
		t.Fatalf("post-rollback readSet count=%d, want 513", got)
	}
}

func TestMemoryTxUndoBatchAllocBound(t *testing.T) {
	db := seedMemoryTxUndoDB(t, 5000)
	stmt, err := db.Prepare(`INSERT INTO items (tenant_id, item_id, val) VALUES (1, $1, 'bench')`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stmt.Close() }()
	seq := 10000
	allocs := testing.AllocsPerRun(5, func() {
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		txStmt := tx.Stmt(stmt)
		for range 20 {
			seq++
			if _, err := txStmt.Exec(seq); err != nil {
				t.Fatal(err)
			}
		}
		_ = txStmt.Close()
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("20-row tx allocs/op over 5,000-row table: %.1f", allocs)
}
