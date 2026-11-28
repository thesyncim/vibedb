package driver

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestMergeIntoE2E(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "merge.db")
	db, err := sql.Open("vibedb", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	// Target table with SERIAL, DEFAULT, GENERATED ALWAYS AS (...) STORED, CHECK, UNIQUE.
	_, err = db.ExecContext(ctx, `
		CREATE TABLE inventory (
			id INTEGER PRIMARY KEY,
			sku TEXT NOT NULL UNIQUE,
			qty INTEGER NOT NULL DEFAULT 0 CHECK (qty >= 0),
			unit_price INTEGER NOT NULL DEFAULT 10,
			total_value INTEGER GENERATED ALWAYS AS (qty * unit_price) STORED NOT NULL
		)
	`)
	if err != nil {
		t.Fatalf("CREATE inventory: %v", err)
	}
	_, err = db.ExecContext(ctx, `
		CREATE TABLE shipments (
			id INTEGER PRIMARY KEY,
			sku TEXT NOT NULL,
			delta INTEGER NOT NULL,
			unit_price INTEGER NOT NULL,
			action TEXT NOT NULL
		)
	`)
	if err != nil {
		t.Fatalf("CREATE shipments: %v", err)
	}

	// Seed target.
	for _, q := range []string{
		`INSERT INTO inventory (id, sku, qty, unit_price) VALUES (1, 'A', 10, 5)`,
		`INSERT INTO inventory (id, sku, qty, unit_price) VALUES (2, 'B', 20, 3)`,
		`INSERT INTO inventory (id, sku, qty, unit_price) VALUES (3, 'C', 5, 10)`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("seed target: %v", err)
		}
	}

	// Seed source:
	// id=1: matched, action='skip' -> DO NOTHING (must NOT count in RowsAffected)
	// id=2: matched, action='delete' -> DELETE (first-match-wins before UPDATE)
	// id=3: matched, action='add' -> UPDATE qty = i.qty + s.delta (recomputes total_value!)
	// id=4: not matched, action='skip' -> DO NOTHING (must NOT count in RowsAffected)
	// id=5: not matched, action='add' -> INSERT (computes total_value!)
	for _, q := range []string{
		`INSERT INTO shipments (id, sku, delta, unit_price, action) VALUES (1, 'A', 100, 5, 'skip')`,
		`INSERT INTO shipments (id, sku, delta, unit_price, action) VALUES (2, 'B', 0, 3, 'delete')`,
		`INSERT INTO shipments (id, sku, delta, unit_price, action) VALUES (3, 'C', 7, 10, 'add')`,
		`INSERT INTO shipments (id, sku, delta, unit_price, action) VALUES (4, 'D', 1, 1, 'skip')`,
		`INSERT INTO shipments (id, sku, delta, unit_price, action) VALUES (5, 'E', 4, 25, 'add')`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("seed source: %v", err)
		}
	}

	res, err := db.ExecContext(ctx, `
		MERGE INTO inventory AS i
		USING shipments AS s
		ON i.id = s.id
		WHEN MATCHED AND s.action = 'skip' THEN DO NOTHING
		WHEN MATCHED AND s.action = 'delete' THEN DELETE
		WHEN MATCHED THEN UPDATE SET qty = i.qty + s.delta
		WHEN NOT MATCHED AND s.action = 'skip' THEN DO NOTHING
		WHEN NOT MATCHED THEN INSERT (id, sku, qty, unit_price) VALUES (s.id, s.sku, s.delta, s.unit_price)
	`)
	if err != nil {
		t.Fatalf("MERGE INTO: %v", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		t.Fatalf("RowsAffected: %v", err)
	}
	// id=2 (DELETE) + id=3 (UPDATE) + id=5 (INSERT) = 3; id=1 and id=4 were DO NOTHING.
	if affected != 3 {
		t.Fatalf("RowsAffected = %d, want 3", affected)
	}

	// Verify final state.
	type invRow struct {
		id         int
		sku        string
		qty        int
		unitPrice  int
		totalValue int
	}
	rows, err := db.QueryContext(ctx, `SELECT id, sku, qty, unit_price, total_value FROM inventory ORDER BY id`)
	if err != nil {
		t.Fatalf("SELECT inventory: %v", err)
	}
	var got []invRow
	for rows.Next() {
		var r invRow
		if err := rows.Scan(&r.id, &r.sku, &r.qty, &r.unitPrice, &r.totalValue); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, r)
	}
	rows.Close()

	want := []invRow{
		{1, "A", 10, 5, 50},
		{3, "C", 12, 10, 120},
		{5, "E", 4, 25, 100},
	}
	if len(got) != len(want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d: got %+v, want %+v", i, got[i], want[i])
		}
	}

	// Reject explicit write to generated column inside MERGE UPDATE.
	_, err = db.ExecContext(ctx, `
		MERGE INTO inventory AS i
		USING (SELECT 1 AS id) AS s
		ON i.id = s.id
		WHEN MATCHED THEN UPDATE SET total_value = 999
	`)
	if !errors.Is(err, ErrGeneratedColumnWrite) {
		t.Fatalf("MERGE UPDATE generated col err = %v, want ErrGeneratedColumnWrite", err)
	}

	// Subquery source + MERGE ... RETURNING (PG 17+).
	retRows, err := db.QueryContext(ctx, `
		MERGE INTO inventory AS i
		USING (SELECT id, delta FROM shipments WHERE id IN (1, 3)) AS s
		ON i.id = s.id
		WHEN MATCHED THEN UPDATE SET qty = i.qty + 1
		RETURNING id, qty, total_value
	`)
	if err != nil {
		t.Fatalf("MERGE RETURNING: %v", err)
	}
	type retRow struct {
		id, qty, total int
	}
	var retGot []retRow
	for retRows.Next() {
		var r retRow
		if err := retRows.Scan(&r.id, &r.qty, &r.total); err != nil {
			t.Fatalf("Scan RETURNING: %v", err)
		}
		retGot = append(retGot, r)
	}
	retRows.Close()
	if len(retGot) != 2 {
		t.Fatalf("RETURNING len = %d (%+v), want 2", len(retGot), retGot)
	}
	// Verify recomputed total_value in RETURNING.
	for _, r := range retGot {
		if r.id == 1 && (r.qty != 11 || r.total != 55) {
			t.Fatalf("RETURNING id=1 got %+v, want qty=11 total=55", r)
		}
		if r.id == 3 && (r.qty != 13 || r.total != 130) {
			t.Fatalf("RETURNING id=3 got %+v, want qty=13 total=130", r)
		}
	}
}

func TestMergeIntoSerialFKAndTransactions(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "merge_tx_fk.db")
	db, err := sql.Open("vibedb", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	// Parent & child tables with FK + SERIAL + GENERATED.
	_, err = db.ExecContext(ctx, `CREATE TABLE parents (id INTEGER PRIMARY KEY, name TEXT NOT NULL)`)
	if err != nil {
		t.Fatalf("CREATE parents: %v", err)
	}
	_, err = db.ExecContext(ctx, `
		CREATE TABLE children (
			id BIGSERIAL PRIMARY KEY,
			parent_id INTEGER NOT NULL REFERENCES parents (id) ON DELETE CASCADE,
			label TEXT NOT NULL,
			tag TEXT GENERATED ALWAYS AS ('child:' || label) STORED NOT NULL
		)
	`)
	if err != nil {
		t.Fatalf("CREATE children: %v", err)
	}
	_, err = db.ExecContext(ctx, `INSERT INTO parents (id, name) VALUES (1, 'p1'), (2, 'p2')`)
	if err != nil {
		t.Fatalf("INSERT parents: %v", err)
	}

	// MERGE INTO children using SERIAL PK (omitting id on INSERT).
	_, err = db.ExecContext(ctx, `CREATE TABLE child_in (parent_id INTEGER PRIMARY KEY, label TEXT NOT NULL)`)
	if err != nil {
		t.Fatalf("CREATE child_in: %v", err)
	}
	_, err = db.ExecContext(ctx, `INSERT INTO child_in (parent_id, label) VALUES (1, 'alpha'), (2, 'beta')`)
	if err != nil {
		t.Fatalf("INSERT child_in: %v", err)
	}
	res, err := db.ExecContext(ctx, `
		MERGE INTO children AS c
		USING child_in AS s
		ON c.parent_id = s.parent_id
		WHEN NOT MATCHED THEN INSERT (parent_id, label) VALUES (s.parent_id, s.label)
	`)
	if err != nil {
		t.Fatalf("MERGE INTO children with SERIAL: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 2 {
		t.Fatalf("RowsAffected = %d, want 2", n)
	}

	var tag string
	if err := db.QueryRowContext(ctx, `SELECT tag FROM children WHERE parent_id = 1`).Scan(&tag); err != nil {
		t.Fatalf("SELECT tag: %v", err)
	}
	if tag != "child:alpha" {
		t.Fatalf("tag = %q, want 'child:alpha'", tag)
	}

	// FK violation mid-MERGE must roll back the ENTIRE MERGE atomically!
	_, err = db.ExecContext(ctx, `CREATE TABLE bad_in (parent_id INTEGER PRIMARY KEY, label TEXT NOT NULL)`)
	if err != nil {
		t.Fatalf("CREATE bad_in: %v", err)
	}
	// parent_id=1 exists (will update), parent_id=999 does NOT exist (FK violation!).
	_, err = db.ExecContext(ctx, `INSERT INTO bad_in (parent_id, label) VALUES (1, 'updated_alpha'), (999, 'orphan')`)
	if err != nil {
		t.Fatalf("INSERT bad_in: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		MERGE INTO children AS c
		USING bad_in AS s
		ON c.parent_id = s.parent_id
		WHEN MATCHED THEN UPDATE SET label = s.label
		WHEN NOT MATCHED THEN INSERT (parent_id, label) VALUES (s.parent_id, s.label)
	`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("MERGE FK violation err = %v, want ErrForeignKeyViolation", err)
	}
	// Verify atomic rollback: parent_id=1 must STILL have label='alpha'!
	if err := db.QueryRowContext(ctx, `SELECT tag FROM children WHERE parent_id = 1`).Scan(&tag); err != nil {
		t.Fatalf("SELECT after failed MERGE: %v", err)
	}
	if tag != "child:alpha" {
		t.Fatalf("after failed MERGE tag = %q, want 'child:alpha' (atomic rollback failed!)", tag)
	}

	// Transactional MERGE with SAVEPOINT / ROLLBACK TO SAVEPOINT / COMMIT.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
		t.Fatalf("SAVEPOINT sp1: %v", err)
	}
	// MERGE DELETE parent 2 -> ON DELETE CASCADE deletes child with parent_id=2!
	if _, err := tx.ExecContext(ctx, `
		MERGE INTO parents AS p
		USING (SELECT 2 AS id) AS s
		ON p.id = s.id
		WHEN MATCHED THEN DELETE
	`); err != nil {
		t.Fatalf("tx MERGE DELETE parent: %v", err)
	}
	var cnt int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM children WHERE parent_id = 2`).Scan(&cnt); err != nil {
		t.Fatalf("tx COUNT children: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("tx COUNT children(parent_id=2) = %d, want 0 (ON DELETE CASCADE)", cnt)
	}
	// Rollback to savepoint sp1 -> parent 2 and child 2 must reappear!
	if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
		t.Fatalf("ROLLBACK TO SAVEPOINT sp1: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM children WHERE parent_id = 2`).Scan(&cnt); err != nil {
		t.Fatalf("tx COUNT after rollback to sp1: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("tx COUNT children(parent_id=2) after rollback to sp1 = %d, want 1", cnt)
	}
	// Now do a MERGE UPDATE inside tx and COMMIT.
	if _, err := tx.ExecContext(ctx, `
		MERGE INTO children AS c
		USING (SELECT 2 AS parent_id, 'beta_v2' AS label) AS s
		ON c.parent_id = s.parent_id
		WHEN MATCHED THEN UPDATE SET label = s.label
	`); err != nil {
		t.Fatalf("tx MERGE UPDATE: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT tag FROM children WHERE parent_id = 2`).Scan(&tag); err != nil {
		t.Fatalf("post-commit SELECT tag: %v", err)
	}
	if tag != "child:beta_v2" {
		t.Fatalf("post-commit tag = %q, want 'child:beta_v2'", tag)
	}

	// Cardinality error: two source rows matching the same target row for UPDATE.
	_, err = db.ExecContext(ctx, `CREATE TABLE dup_src (seq INTEGER PRIMARY KEY, pid INTEGER NOT NULL, label TEXT NOT NULL)`)
	if err != nil {
		t.Fatalf("CREATE dup_src: %v", err)
	}
	_, err = db.ExecContext(ctx, `INSERT INTO dup_src (seq, pid, label) VALUES (1, 1, 'x'), (2, 1, 'y')`)
	if err != nil {
		t.Fatalf("INSERT dup_src: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		MERGE INTO children AS c
		USING dup_src AS s
		ON c.parent_id = s.pid
		WHEN MATCHED THEN UPDATE SET label = s.label
	`); !errors.Is(err, ErrMergeCardinality) {
		t.Fatalf("duplicate match err = %v, want ErrMergeCardinality", err)
	}
}

func TestMergeIntoEdgeCases(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "merge_edge.db")
	db, err := sql.Open("vibedb", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	// 1. Positional '?' bind parameters spread across USING, ON, WHEN AND, UPDATE SET, and INSERT VALUES.
	_, err = db.ExecContext(ctx, `CREATE TABLE tgt (id INT PRIMARY KEY, val INT NOT NULL)`)
	if err != nil {
		t.Fatalf("CREATE tgt: %v", err)
	}
	_, err = db.ExecContext(ctx, `CREATE TABLE src (id INT PRIMARY KEY, val INT NOT NULL)`)
	if err != nil {
		t.Fatalf("CREATE src: %v", err)
	}
	_, err = db.ExecContext(ctx, `INSERT INTO tgt (id, val) VALUES (1, 10), (2, 20)`)
	if err != nil {
		t.Fatalf("INSERT tgt: %v", err)
	}
	_, err = db.ExecContext(ctx, `INSERT INTO src (id, val) VALUES (1, 5), (2, 50), (3, 15), (4, 60)`)
	if err != nil {
		t.Fatalf("INSERT src: %v", err)
	}

	// Args:
	//   ?1 = 10  (USING WHERE val >= 10 -> selects rows 2(50), 3(15), 4(60))
	//   ?2 = 0   (ON t.id = s.id AND s.val > 0)
	//   ?3 = 40  (WHEN MATCHED AND s.val >= 40 -> matches id=2)
	//   ?4 = 7   (UPDATE SET val = t.val + 7 -> id=2 becomes 27)
	//   ?5 = 50  (WHEN NOT MATCHED AND s.val >= 50 -> matches id=4, skips id=3)
	//   ?6 = 100 (INSERT VALUES (s.id, s.val + 100) -> id=4 inserted with val=160)
	res, err := db.ExecContext(ctx, `
		MERGE INTO tgt AS t
		USING (SELECT id, val FROM src WHERE val >= ?) AS s
		ON t.id = s.id AND s.val > ?
		WHEN MATCHED AND s.val >= ? THEN UPDATE SET val = t.val + ?
		WHEN NOT MATCHED AND s.val >= ? THEN INSERT (id, val) VALUES (s.id, s.val + ?)
	`, 10, 0, 40, 7, 50, 100)
	if err != nil {
		t.Fatalf("parameterized MERGE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 2 {
		t.Fatalf("parameterized MERGE RowsAffected = %d, want 2", n)
	}
	var v1, v2, v4 int
	if err := db.QueryRowContext(ctx, `SELECT val FROM tgt WHERE id = 1`).Scan(&v1); err != nil {
		t.Fatalf("SELECT id=1: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT val FROM tgt WHERE id = 2`).Scan(&v2); err != nil {
		t.Fatalf("SELECT id=2: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT val FROM tgt WHERE id = 4`).Scan(&v4); err != nil {
		t.Fatalf("SELECT id=4: %v", err)
	}
	var cnt3 int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tgt WHERE id = 3`).Scan(&cnt3); err != nil {
		t.Fatalf("SELECT COUNT id=3: %v", err)
	}
	if v1 != 10 || v2 != 27 || v4 != 160 || cnt3 != 0 {
		t.Fatalf("parameterized MERGE state got (v1=%d, v2=%d, v4=%d, cnt3=%d), want (10, 27, 160, 0)", v1, v2, v4, cnt3)
	}

	// 2. MERGE ... RETURNING with target alias qualification (both >0 rows and 0 rows affected).
	rows, err := db.QueryContext(ctx, `
		MERGE INTO tgt AS t
		USING (SELECT 1 AS id, 99 AS val) AS s
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET val = s.val
		RETURNING t.id, t.val
	`)
	if err != nil {
		t.Fatalf("MERGE RETURNING t.id, t.val: %v", err)
	}
	var rid, rval int
	if !rows.Next() {
		rows.Close()
		t.Fatal("MERGE RETURNING expected 1 row, got 0")
	}
	if err := rows.Scan(&rid, &rval); err != nil {
		rows.Close()
		t.Fatalf("Scan RETURNING: %v", err)
	}
	rows.Close()
	if rid != 1 || rval != 99 {
		t.Fatalf("MERGE RETURNING got (%d, %d), want (1, 99)", rid, rval)
	}

	// 0-row MERGE RETURNING with target alias.
	rows0, err := db.QueryContext(ctx, `
		MERGE INTO tgt AS t
		USING (SELECT 999 AS id) AS s
		ON t.id = s.id
		WHEN MATCHED THEN DELETE
		RETURNING t.id, t.val
	`)
	if err != nil {
		t.Fatalf("0-row MERGE RETURNING t.id, t.val: %v", err)
	}
	cols0, err := rows0.Columns()
	if err != nil {
		rows0.Close()
		t.Fatalf("0-row Columns: %v", err)
	}
	if len(cols0) != 2 {
		rows0.Close()
		t.Fatalf("0-row Columns = %v, want 2 columns", cols0)
	}
	if rows0.Next() {
		rows0.Close()
		t.Fatal("0-row MERGE RETURNING expected 0 rows")
	}
	rows0.Close()

	// 3. WHEN NOT MATCHED THEN INSERT DEFAULT VALUES + SERIAL PK.
	_, err = db.ExecContext(ctx, `CREATE TABLE def_tgt (id SERIAL PRIMARY KEY, tag TEXT NOT NULL DEFAULT 'def')`)
	if err != nil {
		t.Fatalf("CREATE def_tgt: %v", err)
	}
	res, err = db.ExecContext(ctx, `
		MERGE INTO def_tgt AS d
		USING (SELECT 1 AS k UNION ALL SELECT 2 AS k) AS s
		ON d.id = s.k
		WHEN NOT MATCHED THEN INSERT DEFAULT VALUES
	`)
	if err != nil {
		t.Fatalf("MERGE INSERT DEFAULT VALUES: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 2 {
		t.Fatalf("INSERT DEFAULT VALUES RowsAffected = %d, want 2", n)
	}
	var defCnt int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM def_tgt WHERE tag = 'def'`).Scan(&defCnt); err != nil {
		t.Fatalf("SELECT COUNT def_tgt: %v", err)
	}
	if defCnt != 2 {
		t.Fatalf("def_tgt count = %d, want 2", defCnt)
	}

	// 4. Composite primary key in MERGE target + SQL comment after USING subquery.
	_, err = db.ExecContext(ctx, `CREATE TABLE comp_tgt (a INT, b INT, v INT NOT NULL, PRIMARY KEY (a, b))`)
	if err != nil {
		t.Fatalf("CREATE comp_tgt: %v", err)
	}
	_, err = db.ExecContext(ctx, `INSERT INTO comp_tgt (a, b, v) VALUES (1, 1, 10), (1, 2, 20)`)
	if err != nil {
		t.Fatalf("INSERT comp_tgt: %v", err)
	}
	res, err = db.ExecContext(ctx, `
		MERGE INTO comp_tgt AS c
		USING (SELECT 1 AS a, 2 AS b, 200 AS v) -- comment after subquery
		AS s
		ON c.a = s.a AND c.b = s.b
		WHEN MATCHED THEN UPDATE SET v = s.v
		WHEN NOT MATCHED THEN INSERT (a, b, v) VALUES (s.a, s.b, s.v)
	`)
	if err != nil {
		t.Fatalf("composite PK MERGE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("composite PK MERGE RowsAffected = %d, want 1", n)
	}
	var cv int
	if err := db.QueryRowContext(ctx, `SELECT v FROM comp_tgt WHERE a = 1 AND b = 2`).Scan(&cv); err != nil {
		t.Fatalf("SELECT comp_tgt: %v", err)
	}
	if cv != 200 {
		t.Fatalf("comp_tgt v = %d, want 200", cv)
	}
}
