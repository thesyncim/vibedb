package driver

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestGeneratedStoredColumnsE2E(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "gen.db")
	db, err := sql.Open("vibedb", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	// 1. Arithmetic, string concat, CASE, COALESCE, NOT NULL, UNIQUE, CHECK.
	_, err = db.ExecContext(ctx, `
		CREATE TABLE line_items (
			id INTEGER PRIMARY KEY,
			first_name TEXT,
			last_name TEXT,
			price INTEGER NOT NULL,
			qty INTEGER NOT NULL,
			total INTEGER GENERATED ALWAYS AS (price * qty) STORED NOT NULL CHECK (total >= 0),
			tier TEXT GENERATED ALWAYS AS (CASE WHEN price * qty >= 100 THEN 'bulk' ELSE 'std' END) STORED,
			full_name TEXT GENERATED ALWAYS AS (COALESCE(first_name, '') || ' ' || COALESCE(last_name, '')) STORED UNIQUE
		)
	`)
	if err != nil {
		t.Fatalf("CREATE TABLE line_items: %v", err)
	}

	// INSERT omitting generated columns.
	if _, err := db.ExecContext(ctx, `INSERT INTO line_items (id, first_name, last_name, price, qty) VALUES (1, 'Ada', 'Lovelace', 25, 4)`); err != nil {
		t.Fatalf("INSERT 1: %v", err)
	}
	// INSERT with explicit DEFAULT for generated column.
	if _, err := db.ExecContext(ctx, `INSERT INTO line_items (id, first_name, last_name, price, qty, total) VALUES (2, 'Grace', 'Hopper', 10, 3, DEFAULT)`); err != nil {
		t.Fatalf("INSERT 2 with DEFAULT: %v", err)
	}

	var total int
	var tier, fullName string
	if err := db.QueryRowContext(ctx, `SELECT total, tier, full_name FROM line_items WHERE id = 1`).Scan(&total, &tier, &fullName); err != nil {
		t.Fatalf("SELECT id=1: %v", err)
	}
	if total != 100 || tier != "bulk" || fullName != "Ada Lovelace" {
		t.Fatalf("id=1 got (%d, %q, %q), want (100, 'bulk', 'Ada Lovelace')", total, tier, fullName)
	}
	if err := db.QueryRowContext(ctx, `SELECT total, tier, full_name FROM line_items WHERE id = 2`).Scan(&total, &tier, &fullName); err != nil {
		t.Fatalf("SELECT id=2: %v", err)
	}
	if total != 30 || tier != "std" || fullName != "Grace Hopper" {
		t.Fatalf("id=2 got (%d, %q, %q), want (30, 'std', 'Grace Hopper')", total, tier, fullName)
	}

	// Reject explicit non-DEFAULT INSERT into generated column.
	if _, err := db.ExecContext(ctx, `INSERT INTO line_items (id, first_name, last_name, price, qty, total) VALUES (3, 'Alan', 'Turing', 10, 2, 999)`); !errors.Is(err, ErrGeneratedColumnWrite) {
		t.Fatalf("INSERT explicit generated err = %v, want ErrGeneratedColumnWrite", err)
	}

	// Reject explicit non-DEFAULT UPDATE of generated column.
	if _, err := db.ExecContext(ctx, `UPDATE line_items SET total = 999 WHERE id = 1`); !errors.Is(err, ErrGeneratedColumnWrite) {
		t.Fatalf("UPDATE explicit generated err = %v, want ErrGeneratedColumnWrite", err)
	}

	// Reject CHECK violation on generated column.
	if _, err := db.ExecContext(ctx, `INSERT INTO line_items (id, first_name, last_name, price, qty) VALUES (3, 'Neg', 'Item', -5, 2)`); !errors.Is(err, ErrCheckViolation) {
		t.Fatalf("INSERT violating CHECK on generated col err = %v, want ErrCheckViolation", err)
	}

	// Reject UNIQUE violation on generated column.
	if _, err := db.ExecContext(ctx, `INSERT INTO line_items (id, first_name, last_name, price, qty) VALUES (4, 'Ada', 'Lovelace', 5, 5)`); err == nil {
		t.Fatalf("expected UNIQUE violation on generated column full_name, got nil")
	}

	// Secondary index on generated column + UPDATE recomputation + index consistency.
	if _, err := db.ExecContext(ctx, `CREATE INDEX idx_line_items_total ON line_items (total)`); err != nil {
		t.Fatalf("CREATE INDEX on generated col: %v", err)
	}

	// UPDATE base column -> generated column recomputes & index stays consistent.
	if _, err := db.ExecContext(ctx, `UPDATE line_items SET qty = 10 WHERE id = 2`); err != nil {
		t.Fatalf("UPDATE qty: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT total, tier FROM line_items WHERE total = 100 AND id = 2`).Scan(&total, &tier); err != nil {
		t.Fatalf("SELECT via index after UPDATE: %v", err)
	}
	if total != 100 || tier != "bulk" {
		t.Fatalf("id=2 after UPDATE got (%d, %q), want (100, 'bulk')", total, tier)
	}
	// Old indexed value (30) must no longer match id=2.
	var countOld int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM line_items WHERE total = 30`).Scan(&countOld); err != nil {
		t.Fatalf("SELECT COUNT old total: %v", err)
	}
	if countOld != 0 {
		t.Fatalf("count(total=30) = %d, want 0", countOld)
	}

	// UPDATE ... RETURNING returns recomputed generated column.
	if err := db.QueryRowContext(ctx, `UPDATE line_items SET price = 50, total = DEFAULT WHERE id = 2 RETURNING total, tier`).Scan(&total, &tier); err != nil {
		t.Fatalf("UPDATE RETURNING: %v", err)
	}
	if total != 500 || tier != "bulk" {
		t.Fatalf("UPDATE RETURNING got (%d, %q), want (500, 'bulk')", total, tier)
	}

	// ON CONFLICT DO UPDATE recomputes generated column and rejects explicit write.
	if _, err := db.ExecContext(ctx, `
		INSERT INTO line_items (id, first_name, last_name, price, qty) VALUES (1, 'Ada', 'Lovelace', 1, 1)
		ON CONFLICT (id) DO UPDATE SET total = 777
	`); !errors.Is(err, ErrGeneratedColumnWrite) {
		t.Fatalf("ON CONFLICT DO UPDATE explicit generated err = %v, want ErrGeneratedColumnWrite", err)
	}
	if _, err := db.ExecContext(ctx, `
		INSERT INTO line_items (id, first_name, last_name, price, qty) VALUES (1, 'Ada', 'Lovelace', 7, 8)
		ON CONFLICT (id) DO UPDATE SET price = EXCLUDED.price, qty = EXCLUDED.qty
	`); err != nil {
		t.Fatalf("ON CONFLICT DO UPDATE base cols: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT total, tier FROM line_items WHERE id = 1`).Scan(&total, &tier); err != nil {
		t.Fatalf("SELECT after upsert: %v", err)
	}
	if total != 56 || tier != "std" {
		t.Fatalf("after upsert got (%d, %q), want (56, 'std')", total, tier)
	}

	// INSERT ... SELECT into table with generated columns.
	if _, err := db.ExecContext(ctx, `CREATE TABLE src_items (id INTEGER PRIMARY KEY, f TEXT, l TEXT, p INTEGER, q INTEGER)`); err != nil {
		t.Fatalf("CREATE src_items: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO src_items (id, f, l, p, q) VALUES (10, 'Linus', 'Torvalds', 12, 10)`); err != nil {
		t.Fatalf("INSERT src_items: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO line_items (id, first_name, last_name, price, qty) SELECT id, f, l, p, q FROM src_items`); err != nil {
		t.Fatalf("INSERT ... SELECT: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT total, tier, full_name FROM line_items WHERE id = 10`).Scan(&total, &tier, &fullName); err != nil {
		t.Fatalf("SELECT id=10: %v", err)
	}
	if total != 120 || tier != "bulk" || fullName != "Linus Torvalds" {
		t.Fatalf("id=10 got (%d, %q, %q), want (120, 'bulk', 'Linus Torvalds')", total, tier, fullName)
	}
	// INSERT ... SELECT explicit write to generated column rejected.
	if _, err := db.ExecContext(ctx, `INSERT INTO line_items (id, first_name, last_name, price, qty, total) SELECT 11, f, l, p, q, 999 FROM src_items`); !errors.Is(err, ErrGeneratedColumnWrite) {
		t.Fatalf("INSERT SELECT explicit generated err = %v, want ErrGeneratedColumnWrite", err)
	}

	// ALTER TABLE ADD COLUMN ... GENERATED ALWAYS AS (...) STORED NOT NULL backfills existing rows.
	if _, err := db.ExecContext(ctx, `ALTER TABLE line_items ADD COLUMN double_total INTEGER GENERATED ALWAYS AS (price * qty * 2) STORED NOT NULL`); err != nil {
		t.Fatalf("ALTER TABLE ADD COLUMN generated: %v", err)
	}
	var dt int
	if err := db.QueryRowContext(ctx, `SELECT double_total FROM line_items WHERE id = 10`).Scan(&dt); err != nil {
		t.Fatalf("SELECT backfilled double_total: %v", err)
	}
	if dt != 240 {
		t.Fatalf("backfilled double_total = %d, want 240", dt)
	}

	// Reopen durability: close and reopen DB, verify generated metadata & enforcement survive.
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}
	db2, err := sql.Open("vibedb", dsn)
	if err != nil {
		t.Fatalf("reopen sql.Open: %v", err)
	}
	defer db2.Close()

	if _, err := db2.ExecContext(ctx, `INSERT INTO line_items (id, first_name, last_name, price, qty, total) VALUES (20, 'X', 'Y', 1, 1, 5)`); !errors.Is(err, ErrGeneratedColumnWrite) {
		t.Fatalf("after reopen explicit generated err = %v, want ErrGeneratedColumnWrite", err)
	}
	if _, err := db2.ExecContext(ctx, `UPDATE line_items SET price = 3 WHERE id = 10`); err != nil {
		t.Fatalf("after reopen UPDATE: %v", err)
	}
	if err := db2.QueryRowContext(ctx, `SELECT total, double_total FROM line_items WHERE id = 10`).Scan(&total, &dt); err != nil {
		t.Fatalf("after reopen SELECT: %v", err)
	}
	if total != 30 || dt != 60 {
		t.Fatalf("after reopen got (%d, %d), want (30, 60)", total, dt)
	}

	// Metadata preservation across TRUNCATE.
	if _, err := db2.ExecContext(ctx, `TRUNCATE TABLE line_items`); err != nil {
		t.Fatalf("TRUNCATE: %v", err)
	}
	if _, err := db2.ExecContext(ctx, `INSERT INTO line_items (id, first_name, last_name, price, qty, total) VALUES (30, 'Z', 'W', 2, 2, 9)`); !errors.Is(err, ErrGeneratedColumnWrite) {
		t.Fatalf("after TRUNCATE explicit generated err = %v, want ErrGeneratedColumnWrite", err)
	}
	if _, err := db2.ExecContext(ctx, `INSERT INTO line_items (id, first_name, last_name, price, qty) VALUES (30, 'Z', 'W', 2, 5)`); err != nil {
		t.Fatalf("after TRUNCATE INSERT: %v", err)
	}
	if err := db2.QueryRowContext(ctx, `SELECT total, double_total FROM line_items WHERE id = 30`).Scan(&total, &dt); err != nil {
		t.Fatalf("after TRUNCATE SELECT: %v", err)
	}
	if total != 10 || dt != 20 {
		t.Fatalf("after TRUNCATE got (%d, %d), want (10, 20)", total, dt)
	}
}

func TestGeneratedStoredColumnsDDLValidationAndTx(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "gen_ddl.db")
	db, err := sql.Open("vibedb", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	// Reject self-reference.
	if _, err := db.ExecContext(ctx, `CREATE TABLE bad_self (id INT PRIMARY KEY, g INT GENERATED ALWAYS AS (g + 1) STORED)`); err == nil {
		t.Fatal("expected error for self-referencing generated column, got nil")
	}
	// Reject referencing another generated column.
	if _, err := db.ExecContext(ctx, `CREATE TABLE bad_chain (id INT PRIMARY KEY, a INT, g1 INT GENERATED ALWAYS AS (a * 2) STORED, g2 INT GENERATED ALWAYS AS (g1 + 1) STORED)`); err == nil {
		t.Fatal("expected error for generated column referencing another generated column, got nil")
	}
	// Reject aggregate in generated expression.
	if _, err := db.ExecContext(ctx, `CREATE TABLE bad_agg (id INT PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (SUM(a)) STORED)`); err == nil {
		t.Fatal("expected error for aggregate in generated column, got nil")
	}

	// Valid table + transactional INSERT / UPDATE / ROLLBACK.
	if _, err := db.ExecContext(ctx, `CREATE TABLE tx_gen (id INT PRIMARY KEY, x INT NOT NULL, sq INT GENERATED ALWAYS AS (x * x) STORED NOT NULL)`); err != nil {
		t.Fatalf("CREATE tx_gen: %v", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO tx_gen (id, x) VALUES (1, 5)`); err != nil {
		t.Fatalf("tx INSERT: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tx_gen SET x = 7 WHERE id = 1`); err != nil {
		t.Fatalf("tx UPDATE: %v", err)
	}
	var sq int
	if err := tx.QueryRowContext(ctx, `SELECT sq FROM tx_gen WHERE id = 1`).Scan(&sq); err != nil {
		t.Fatalf("tx SELECT: %v", err)
	}
	if sq != 49 {
		t.Fatalf("tx sq = %d, want 49", sq)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT sq FROM tx_gen WHERE id = 1`).Scan(&sq); err != nil {
		t.Fatalf("post-commit SELECT: %v", err)
	}
	if sq != 49 {
		t.Fatalf("post-commit sq = %d, want 49", sq)
	}
}

func TestGeneratedStoredColumnsEdgeCases(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "gen_edge.db")
	db, err := sql.Open("vibedb", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	// 1. Reject referencing non-existent column in CREATE TABLE.
	if _, err := db.ExecContext(ctx, `CREATE TABLE bad_missing (id INT PRIMARY KEY, g INT GENERATED ALWAYS AS (no_such_col + 1) STORED)`); err == nil {
		t.Fatal("expected error for generated column referencing non-existent column, got nil")
	}

	// 2. UPDATE SET regular_col = DEFAULT must evaluate DefaultSQL (not NULL) and recompute generated columns.
	_, err = db.ExecContext(ctx, `
		CREATE TABLE defaults_gen (
			id INT PRIMARY KEY,
			status TEXT NOT NULL DEFAULT 'active',
			mult INT NOT NULL DEFAULT 10,
			val INT NOT NULL DEFAULT 3,
			score INT GENERATED ALWAYS AS (mult * val) STORED NOT NULL
		)
	`)
	if err != nil {
		t.Fatalf("CREATE defaults_gen: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO defaults_gen (id, status, mult, val) VALUES (1, 'paused', 2, 5)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE defaults_gen SET status = DEFAULT, mult = DEFAULT WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE SET regular_col = DEFAULT: %v", err)
	}
	var status string
	var mult, score int
	if err := db.QueryRowContext(ctx, `SELECT status, mult, score FROM defaults_gen WHERE id = 1`).Scan(&status, &mult, &score); err != nil {
		t.Fatalf("SELECT after UPDATE DEFAULT: %v", err)
	}
	if status != "active" || mult != 10 || score != 50 {
		t.Fatalf("after UPDATE DEFAULT got (%q, %d, %d), want ('active', 10, 50)", status, mult, score)
	}

	// ON CONFLICT DO UPDATE SET regular_col = DEFAULT must also evaluate DefaultSQL.
	if _, err := db.ExecContext(ctx, `UPDATE defaults_gen SET status = 'custom', mult = 4 WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE custom: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		INSERT INTO defaults_gen (id, status, mult, val) VALUES (1, 'ignored', 1, 5)
		ON CONFLICT (id) DO UPDATE SET status = DEFAULT, mult = DEFAULT
	`); err != nil {
		t.Fatalf("ON CONFLICT DO UPDATE SET DEFAULT: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT status, mult, score FROM defaults_gen WHERE id = 1`).Scan(&status, &mult, &score); err != nil {
		t.Fatalf("SELECT after ON CONFLICT DEFAULT: %v", err)
	}
	if status != "active" || mult != 10 || score != 50 {
		t.Fatalf("after ON CONFLICT DEFAULT got (%q, %d, %d), want ('active', 10, 50)", status, mult, score)
	}

	// 3. Reject ALTER TABLE ADD COLUMN with generated column referencing non-existent column.
	if _, err := db.ExecContext(ctx, `ALTER TABLE defaults_gen ADD COLUMN bad_g INT GENERATED ALWAYS AS (ghost + 1) STORED`); err == nil {
		t.Fatal("expected error for ALTER TABLE ADD COLUMN generated referencing non-existent column, got nil")
	}

	// 4. Reject ALTER TABLE DROP COLUMN and RENAME COLUMN when referenced by a generated column.
	if _, err := db.ExecContext(ctx, `ALTER TABLE defaults_gen DROP COLUMN mult`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("ALTER TABLE DROP COLUMN referenced by generated err = %v, want ErrDependentObjects", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE defaults_gen RENAME COLUMN mult TO multiplier`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("ALTER TABLE RENAME COLUMN referenced by generated err = %v, want ErrDependentObjects", err)
	}
}
