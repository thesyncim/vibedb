package driver

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
)

func requirePartitionSQLState(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error with SQLSTATE %s, got nil", want)
	}
	var coded interface{ SQLState() string }
	if !errors.As(err, &coded) || coded.SQLState() != want {
		t.Fatalf("err = %v (%T), want SQLSTATE %s", err, err, want)
	}
}

func TestPartitionUpdateCrossPartitionRowMovement(t *testing.T) {
	for _, access := range []string{"", "USING columnar"} {
		name := "row"
		if access != "" {
			name = "columnar"
		}
		t.Run(name, func(t *testing.T) {
			db, dsn := openPartitionBugDB(t, "move_"+name+".vdb")
			ctx := context.Background()
			sess, err := db.NewSession(ctx)
			if err != nil {
				t.Fatalf("NewSession: %v", err)
			}
			defer sess.Close()

			codeDecl := "TEXT UNIQUE"
			execSQLMust(t, ctx, sess, fmt.Sprintf(`
				CREATE TABLE events (
					id BIGINT PRIMARY KEY,
					ts BIGINT NOT NULL,
					code %s,
					amount BIGINT CHECK (amount > 0),
					val TEXT
				) %s PARTITION BY RANGE (ts)
			`, codeDecl, access))
			execSQLMust(t, ctx, sess, `CREATE TABLE events_p0 PARTITION OF events FOR VALUES FROM (0) TO (100)`)
			execSQLMust(t, ctx, sess, `CREATE TABLE events_p1 PARTITION OF events FOR VALUES FROM (100) TO (200)`)
			execSQLMust(t, ctx, sess, `CREATE TABLE events_p2 PARTITION OF events FOR VALUES FROM (200) TO (300)`)

			execSQLMust(t, ctx, sess, `
				INSERT INTO events (id, ts, code, amount, val) VALUES
					(1, 10, 'c1', 10, 'a'),
					(2, 20, 'c2', 20, 'b'),
					(3, 120, 'c3', 30, 'c'),
					(4, 220, 'c4', 40, 'd')
			`)

			// 1. Simple autocommit cross-partition move (WHERE prunes to p0, target p1 is not in matched).
			res, err := sess.Exec(ctx, `UPDATE events SET ts = 150, val = 'moved' WHERE ts = 10`)
			if err != nil {
				t.Fatalf("simple move: %v", err)
			}
			if res.RowsAffected != 1 {
				t.Fatalf("simple move affected = %d, want 1", res.RowsAffected)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p0`); got != 1 {
				t.Fatalf("p0 count after move = %d, want 1", got)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p1`); got != 2 {
				t.Fatalf("p1 count after move = %d, want 2", got)
			}
			if got := queryPartString(t, ctx, sess, `SELECT val FROM events WHERE ts = 150`); got != "moved" {
				t.Fatalf("moved row via pruned SELECT = %q, want moved", got)
			}
			if got := queryPartString(t, ctx, sess, `SELECT val FROM events_p1 WHERE id = 1`); got != "moved" {
				t.Fatalf("moved row in p1 = %q, want moved", got)
			}

			// 2. Parameterized cross-partition move + RETURNING.
			cur, err := sess.Query(ctx, `UPDATE events SET ts = $1, val = $2 WHERE id = $3 RETURNING id, ts, val`, int64(250), "param_moved", int64(2))
			if err != nil {
				t.Fatalf("param move RETURNING: %v", err)
			}
			var gotRows int
			for cur.Next() {
				id, _ := cur.Cell(0).Int64()
				ts, _ := cur.Cell(1).Int64()
				v, _ := cur.Cell(2).Text()
				if id != 2 || ts != 250 || v != "param_moved" {
					t.Fatalf("unexpected RETURNING row: (%d, %d, %q)", id, ts, v)
				}
				gotRows++
			}
			_ = cur.Close()
			if gotRows != 1 {
				t.Fatalf("RETURNING rows = %d, want 1", gotRows)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p0`); got != 0 {
				t.Fatalf("p0 count = %d, want 0", got)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p2`); got != 2 {
				t.Fatalf("p2 count = %d, want 2", got)
			}

			// 3. Multi-row cycle move with no Halloween double-move (p1 -> p2, p2 -> p0, and in-place).
			res, err = sess.Exec(ctx, `
				UPDATE events SET ts = CASE
					WHEN ts >= 200 THEN ts - 200
					WHEN ts >= 100 THEN ts + 100
					ELSE ts
				END
			`)
			if err != nil {
				t.Fatalf("cycle move: %v", err)
			}
			if res.RowsAffected != 4 {
				t.Fatalf("cycle move affected = %d, want 4", res.RowsAffected)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p0`); got != 2 {
				t.Fatalf("p0 count after cycle = %d, want 2 (id=2,4)", got)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p1`); got != 0 {
				t.Fatalf("p1 count after cycle = %d, want 0", got)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p2`); got != 2 {
				t.Fatalf("p2 count after cycle = %d, want 2 (id=1,3)", got)
			}

			// 4. In-place partition key update (stays within same child).
			if _, err := sess.Exec(ctx, `UPDATE events SET ts = 60, val = 'inplace' WHERE id = 2`); err != nil {
				t.Fatalf("in-place key update: %v", err)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT ts FROM events_p0 WHERE id = 2`); got != 60 {
				t.Fatalf("in-place ts in p0 = %d, want 60", got)
			}

			// 5. Uncovered key fails with 23514 and atomically rolls back ALL rows in statement.
			_, err = sess.Exec(ctx, `UPDATE events SET ts = CASE WHEN id = 2 THEN 150 ELSE 999 END`)
			requirePartitionSQLState(t, err, "23514")
			if !errors.Is(err, ErrCheckViolation) {
				t.Fatalf("expected ErrCheckViolation, got %v", err)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p0`); got != 2 {
				t.Fatalf("p0 count after failed uncovered move = %d, want 2", got)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p1`); got != 0 {
				t.Fatalf("p1 count after failed uncovered move = %d, want 0", got)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p2`); got != 2 {
				t.Fatalf("p2 count after failed uncovered move = %d, want 2", got)
			}

			// 6. Target PK collision fails with 23505 and rolls back cleanly.
			// id=2 is in p0, id=1 is in p2; move id=2 to p2 while setting id=1.
			_, err = sess.Exec(ctx, `UPDATE events SET id = 1, ts = 210 WHERE id = 2`)
			if !errors.Is(err, ErrDuplicatePrimaryKey) {
				t.Fatalf("expected ErrDuplicatePrimaryKey on target child, got %v", err)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p0`); got != 2 {
				t.Fatalf("p0 count after PK collision = %d, want 2", got)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p2`); got != 2 {
				t.Fatalf("p2 count after PK collision = %d, want 2", got)
			}

			// 7. Target UNIQUE collision fails with 23505 and rolls back cleanly.
			// code='c1' is on id=1 in p2; move id=2 from p0 to p2 setting code='c1'.
			_, err = sess.Exec(ctx, `UPDATE events SET code = 'c1', ts = 210 WHERE id = 2`)
			if !errors.Is(err, ErrUniqueConstraint) {
				t.Fatalf("expected ErrUniqueConstraint on target child, got %v", err)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p0`); got != 2 {
				t.Fatalf("p0 count after UNIQUE collision = %d, want 2", got)
			}

			// 8. CHECK constraint violation on move fails with 23514 and rolls back cleanly.
			_, err = sess.Exec(ctx, `UPDATE events SET amount = -1, ts = 150 WHERE id = 2`)
			if !errors.Is(err, ErrCheckViolation) {
				t.Fatalf("expected ErrCheckViolation on move, got %v", err)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p0`); got != 2 {
				t.Fatalf("p0 count after CHECK violation = %d, want 2", got)
			}

			// 9. Explicit BEGIN: failed move rolls back only that statement, preserving earlier INSERT.
			if err := sess.Begin(ctx, TxOptions{}); err != nil {
				t.Fatalf("Begin: %v", err)
			}
			execSQLMust(t, ctx, sess, `INSERT INTO events (id, ts, code, amount, val) VALUES (5, 70, 'c5', 50, 'tx_keep')`)
			if err := sess.Savepoint(ctx, "sp_move_fail"); err != nil {
				t.Fatalf("Savepoint: %v", err)
			}
			_, err = sess.Exec(ctx, `UPDATE events SET ts = CASE WHEN id = 5 THEN 150 ELSE 500 END WHERE ts < 100`)
			requirePartitionSQLState(t, err, "23514")
			if p0State := sess.conn.tx.tables.get("events_p0"); p0State != nil && p0State.writes.count() != 1 {
				t.Fatalf("p0 pending writes after failed move = %d, want 1 (only id=5)", p0State.writes.count())
			}
			if p1State := sess.conn.tx.tables.get("events_p1"); p1State != nil && p1State.writes.count() != 0 {
				t.Fatalf("p1 pending writes after failed move = %d, want 0", p1State.writes.count())
			}
			if err := sess.RollbackTo(ctx, "sp_move_fail"); err != nil {
				t.Fatalf("RollbackTo: %v", err)
			}
			if err := sess.ReleaseSavepoint(ctx, "sp_move_fail"); err != nil {
				t.Fatalf("ReleaseSavepoint: %v", err)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p0`); got != 3 {
				t.Fatalf("p0 count inside tx after rolled-back move = %d, want 3", got)
			}
			if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events_p1`); got != 0 {
				t.Fatalf("p1 count inside tx after rolled-back move = %d, want 0", got)
			}
			execSQLMust(t, ctx, sess, `UPDATE events SET ts = 175, val = 'tx_moved' WHERE id = 5`)
			if err := sess.Commit(ctx); err != nil {
				t.Fatalf("Commit: %v", err)
			}

			// 10. Persistence across reopen.
			_ = sess.Close()
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			reopened, err := Open(dsn)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer reopened.Close()
			rsess, err := reopened.NewSession(ctx)
			if err != nil {
				t.Fatalf("reopen NewSession: %v", err)
			}
			defer rsess.Close()
			if got := queryPartInt64(t, ctx, rsess, `SELECT COUNT(*) FROM events`); got != 5 {
				t.Fatalf("total count after reopen = %d, want 5", got)
			}
			if got := queryPartString(t, ctx, rsess, `SELECT val FROM events_p1 WHERE id = 5`); got != "tx_moved" {
				t.Fatalf("p1 id=5 after reopen = %q, want tx_moved", got)
			}
		})
	}
}

func TestPartitionUpdateMoveToDefaultAndTimestamp(t *testing.T) {
	db, _ := openPartitionBugDB(t, "move_default_ts.vdb")
	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	execSQLMust(t, ctx, sess, `
		CREATE TABLE logs (
			id BIGINT PRIMARY KEY,
			ts TIMESTAMPTZ NOT NULL,
			msg TEXT
		) PARTITION BY RANGE (ts)
	`)
	execSQLMust(t, ctx, sess, `CREATE TABLE logs_jan PARTITION OF logs FOR VALUES FROM ('2026-01-01T00:00:00Z') TO ('2026-02-01T00:00:00Z')`)
	execSQLMust(t, ctx, sess, `CREATE TABLE logs_feb PARTITION OF logs FOR VALUES FROM ('2026-02-01T00:00:00Z') TO ('2026-03-01T00:00:00Z')`)
	execSQLMust(t, ctx, sess, `CREATE TABLE logs_def PARTITION OF logs FOR VALUES DEFAULT`)
	execSQLMust(t, ctx, sess, `INSERT INTO logs (id, ts, msg) VALUES (1, '2026-01-15T12:00:00Z', 'jan')`)

	// Move Jan -> Feb.
	execSQLMust(t, ctx, sess, `UPDATE logs SET ts = '2026-02-10T08:00:00Z', msg = 'feb' WHERE id = 1`)
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM logs_jan`); got != 0 {
		t.Fatalf("logs_jan count = %d, want 0", got)
	}
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM logs_feb`); got != 1 {
		t.Fatalf("logs_feb count = %d, want 1", got)
	}

	// Move Feb -> DEFAULT.
	execSQLMust(t, ctx, sess, `UPDATE logs SET ts = '2026-06-01T00:00:00Z', msg = 'def' WHERE id = 1`)
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM logs_feb`); got != 0 {
		t.Fatalf("logs_feb count = %d, want 0", got)
	}
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM logs_def`); got != 1 {
		t.Fatalf("logs_def count = %d, want 1", got)
	}
}

func TestPartitionAttachValidation(t *testing.T) {
	db, dsn := openPartitionBugDB(t, "attach_val.vdb")
	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	execSQLMust(t, ctx, sess, `
		CREATE TABLE events (
			id BIGINT PRIMARY KEY,
			ts BIGINT NOT NULL,
			tag TEXT NOT NULL,
			note TEXT
		) PARTITION BY RANGE (ts)
	`)
	execSQLMust(t, ctx, sess, `CREATE TABLE events_p0 PARTITION OF events FOR VALUES FROM (0) TO (100)`)

	// 1. Missing column -> 42P16.
	execSQLMust(t, ctx, sess, `CREATE TABLE c_missing (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, tag TEXT NOT NULL)`)
	_, err = sess.Exec(ctx, `ALTER TABLE events ATTACH PARTITION c_missing FOR VALUES FROM (100) TO (200)`)
	requirePartitionSQLState(t, err, "42P16")

	// 2. Extra column -> 42P16.
	execSQLMust(t, ctx, sess, `CREATE TABLE c_extra (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, tag TEXT NOT NULL, note TEXT, extra INT)`)
	_, err = sess.Exec(ctx, `ALTER TABLE events ATTACH PARTITION c_extra FOR VALUES FROM (100) TO (200)`)
	requirePartitionSQLState(t, err, "42P16")

	// 3. Column type mismatch (INT vs BIGINT) -> 42804.
	execSQLMust(t, ctx, sess, `CREATE TABLE c_bad_type (id BIGINT PRIMARY KEY, ts INTEGER NOT NULL, tag TEXT NOT NULL, note TEXT)`)
	_, err = sess.Exec(ctx, `ALTER TABLE events ATTACH PARTITION c_bad_type FOR VALUES FROM (100) TO (200)`)
	requirePartitionSQLState(t, err, "42804")

	// 4. NOT NULL mismatch (parent tag is NOT NULL, child tag is nullable) -> 23502.
	execSQLMust(t, ctx, sess, `CREATE TABLE c_nullable (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, tag TEXT, note TEXT)`)
	_, err = sess.Exec(ctx, `ALTER TABLE events ATTACH PARTITION c_nullable FOR VALUES FROM (100) TO (200)`)
	requirePartitionSQLState(t, err, "23502")

	// 5. Primary key mismatch -> 42P16.
	execSQLMust(t, ctx, sess, `CREATE TABLE c_bad_pk (id BIGINT NOT NULL, ts BIGINT PRIMARY KEY, tag TEXT NOT NULL, note TEXT)`)
	_, err = sess.Exec(ctx, `ALTER TABLE events ATTACH PARTITION c_bad_pk FOR VALUES FROM (100) TO (200)`)
	requirePartitionSQLState(t, err, "42P16")

	// 6. Out-of-bound rows -> 23514 (lower bound, upper bound exclusive).
	execSQLMust(t, ctx, sess, `CREATE TABLE c_oob_lo (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, tag TEXT NOT NULL, note TEXT)`)
	execSQLMust(t, ctx, sess, `INSERT INTO c_oob_lo (id, ts, tag, note) VALUES (1, 150, 'ok', 'a'), (2, 99, 'low', 'b')`)
	_, err = sess.Exec(ctx, `ALTER TABLE events ATTACH PARTITION c_oob_lo FOR VALUES FROM (100) TO (200)`)
	requirePartitionSQLState(t, err, "23514")

	execSQLMust(t, ctx, sess, `CREATE TABLE c_oob_hi (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, tag TEXT NOT NULL, note TEXT)`)
	execSQLMust(t, ctx, sess, `INSERT INTO c_oob_hi (id, ts, tag, note) VALUES (1, 150, 'ok', 'a'), (2, 200, 'edge', 'b')`)
	_, err = sess.Exec(ctx, `ALTER TABLE events ATTACH PARTITION c_oob_hi FOR VALUES FROM (100) TO (200)`)
	requirePartitionSQLState(t, err, "23514")

	// 7. DEFAULT partition containing row covered by existing child events_p0 -> 23514.
	execSQLMust(t, ctx, sess, `CREATE TABLE c_def_bad (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, tag TEXT NOT NULL, note TEXT)`)
	execSQLMust(t, ctx, sess, `INSERT INTO c_def_bad (id, ts, tag, note) VALUES (1, 50, 'overlap', 'x')`)
	_, err = sess.Exec(ctx, `ALTER TABLE events ATTACH PARTITION c_def_bad FOR VALUES DEFAULT`)
	requirePartitionSQLState(t, err, "23514")

	// 8. Columnar child with out-of-bound row -> 23514.
	execSQLMust(t, ctx, sess, `CREATE TABLE c_col_bad (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, tag TEXT NOT NULL, note TEXT) USING columnar`)
	execSQLMust(t, ctx, sess, `INSERT INTO c_col_bad (id, ts, tag, note) VALUES (1, 250, 'bad', 'c')`)
	_, err = sess.Exec(ctx, `ALTER TABLE events ATTACH PARTITION c_col_bad FOR VALUES FROM (100) TO (200)`)
	requirePartitionSQLState(t, err, "23514")

	// Verify catalog was left completely unchanged after all rejected ATTACHes.
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events`); got != 0 {
		t.Fatalf("parent count after rejected ATTACHes = %d, want 0", got)
	}

	// 9. Valid attach with reordered columns, alias type INT8, stricter NOT NULL on note, and in-bound rows.
	execSQLMust(t, ctx, sess, `CREATE TABLE c_good (note TEXT NOT NULL, tag TEXT NOT NULL, ts INT8 NOT NULL, id INT8 PRIMARY KEY)`)
	execSQLMust(t, ctx, sess, `INSERT INTO c_good (id, ts, tag, note) VALUES (1, 100, 'lo', 'ok'), (2, 199, 'hi', 'ok')`)
	execSQLMust(t, ctx, sess, `ALTER TABLE events ATTACH PARTITION c_good FOR VALUES FROM (100) TO (200)`)
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events WHERE ts >= 100 AND ts < 200`); got != 2 {
		t.Fatalf("parent count after valid ATTACH = %d, want 2", got)
	}

	// 10. Valid DEFAULT partition attach with only uncovered rows.
	execSQLMust(t, ctx, sess, `CREATE TABLE c_def_good (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, tag TEXT NOT NULL, note TEXT)`)
	execSQLMust(t, ctx, sess, `INSERT INTO c_def_good (id, ts, tag, note) VALUES (3, 500, 'def', 'ok')`)
	execSQLMust(t, ctx, sess, `ALTER TABLE events ATTACH PARTITION c_def_good FOR VALUES DEFAULT`)
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM events`); got != 3 {
		t.Fatalf("parent count after valid DEFAULT ATTACH = %d, want 3", got)
	}

	// Reopen and confirm rejected tables are still detached and valid ones stay attached.
	_ = sess.Close()
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := Open(dsn)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	rsess, err := reopened.NewSession(ctx)
	if err != nil {
		t.Fatalf("reopen NewSession: %v", err)
	}
	defer rsess.Close()
	if got := queryPartInt64(t, ctx, rsess, `SELECT COUNT(*) FROM events`); got != 3 {
		t.Fatalf("parent count after reopen = %d, want 3", got)
	}
	if got := queryPartInt64(t, ctx, rsess, `SELECT COUNT(*) FROM c_oob_lo`); got != 2 {
		t.Fatalf("c_oob_lo count after reopen = %d, want 2", got)
	}
}

func TestPartitionGlobalLimitUpdateDelete(t *testing.T) {
	db, _ := openPartitionBugDB(t, "global_limit.vdb")
	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	execSQLMust(t, ctx, sess, `
		CREATE TABLE items (
			id BIGINT PRIMARY KEY,
			ts BIGINT NOT NULL,
			val TEXT NOT NULL
		) PARTITION BY RANGE (ts)
	`)
	execSQLMust(t, ctx, sess, `CREATE TABLE items_p0 PARTITION OF items FOR VALUES FROM (0) TO (100)`)
	execSQLMust(t, ctx, sess, `CREATE TABLE items_p1 PARTITION OF items FOR VALUES FROM (100) TO (200)`)
	execSQLMust(t, ctx, sess, `CREATE TABLE items_p2 PARTITION OF items FOR VALUES FROM (200) TO (300)`)
	execSQLMust(t, ctx, sess, `CREATE TABLE items_p3 PARTITION OF items FOR VALUES FROM (300) TO (400)`)

	// 5 rows in each of p0, p1, p2 (15 total).
	for p := range 3 {
		for i := range 5 {
			id := int64(p*10 + i + 1)
			ts := int64(p*100 + i*10 + 1)
			execSQLMust(t, ctx, sess, fmt.Sprintf(`INSERT INTO items (id, ts, val) VALUES (%d, %d, 'orig')`, id, ts))
		}
	}

	// 1. UPDATE LIMIT 0 affects 0 rows.
	res, err := sess.Exec(ctx, `UPDATE items SET val = 'zero' LIMIT 0`)
	if err != nil {
		t.Fatalf("UPDATE LIMIT 0: %v", err)
	}
	if res.RowsAffected != 0 {
		t.Fatalf("UPDATE LIMIT 0 affected = %d, want 0", res.RowsAffected)
	}

	// 2. UPDATE LIMIT 7 affects exactly 7 rows across p0 and p1 (not 15!).
	res, err = sess.Exec(ctx, `UPDATE items SET val = 'hit' LIMIT 7`)
	if err != nil {
		t.Fatalf("UPDATE LIMIT 7: %v", err)
	}
	if res.RowsAffected != 7 {
		t.Fatalf("UPDATE LIMIT 7 affected = %d, want 7", res.RowsAffected)
	}
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM items WHERE val = 'hit'`); got != 7 {
		t.Fatalf("hit count = %d, want 7", got)
	}

	// 3. UPDATE with RETURNING and parameterized LIMIT.
	cur, err := sess.Query(ctx, `UPDATE items SET val = 'param' WHERE val = 'orig' LIMIT $1 RETURNING id`, int64(4))
	if err != nil {
		t.Fatalf("UPDATE LIMIT $1 RETURNING: %v", err)
	}
	var retIDs []int64
	for cur.Next() {
		id, _ := cur.Cell(0).Int64()
		retIDs = append(retIDs, id)
	}
	_ = cur.Close()
	if len(retIDs) != 4 {
		t.Fatalf("UPDATE LIMIT $1 RETURNING count = %d, want 4 (%v)", len(retIDs), retIDs)
	}
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM items WHERE val = 'param'`); got != 4 {
		t.Fatalf("param count = %d, want 4", got)
	}

	// 4. Key-modifying UPDATE (row movement) with global LIMIT 3 moves exactly 3 rows to p3.
	cur, err = sess.Query(ctx, `UPDATE items SET ts = 350 WHERE ts < 300 LIMIT 3 RETURNING id`)
	if err != nil {
		t.Fatalf("move UPDATE LIMIT 3 RETURNING: %v", err)
	}
	var movedIDs []int64
	for cur.Next() {
		id, _ := cur.Cell(0).Int64()
		movedIDs = append(movedIDs, id)
	}
	_ = cur.Close()
	if len(movedIDs) != 3 {
		t.Fatalf("move UPDATE LIMIT 3 RETURNING count = %d, want 3", len(movedIDs))
	}
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM items_p3`); got != 3 {
		t.Fatalf("p3 count after move LIMIT 3 = %d, want 3", got)
	}

	// 5. DELETE LIMIT 0 deletes 0 rows.
	res, err = sess.Exec(ctx, `DELETE FROM items LIMIT 0`)
	if err != nil {
		t.Fatalf("DELETE LIMIT 0: %v", err)
	}
	if res.RowsAffected != 0 {
		t.Fatalf("DELETE LIMIT 0 affected = %d, want 0", res.RowsAffected)
	}

	// 6. DELETE LIMIT 6 deletes exactly 6 rows across remaining partitions.
	res, err = sess.Exec(ctx, `DELETE FROM items LIMIT 6`)
	if err != nil {
		t.Fatalf("DELETE LIMIT 6: %v", err)
	}
	if res.RowsAffected != 6 {
		t.Fatalf("DELETE LIMIT 6 affected = %d, want 6", res.RowsAffected)
	}
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM items`); got != 9 {
		t.Fatalf("remaining count after DELETE LIMIT 6 = %d, want 9", got)
	}

	// 7. DELETE with parameterized LIMIT and RETURNING inside explicit BEGIN + rollback.
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	cur, err = sess.Query(ctx, `DELETE FROM items LIMIT $1 RETURNING id`, int64(4))
	if err != nil {
		t.Fatalf("DELETE LIMIT $1 RETURNING: %v", err)
	}
	var delIDs []int64
	for cur.Next() {
		id, _ := cur.Cell(0).Int64()
		delIDs = append(delIDs, id)
	}
	_ = cur.Close()
	if len(delIDs) != 4 || slices.Contains(delIDs, int64(0)) {
		t.Fatalf("DELETE LIMIT $1 RETURNING = %v, want 4 valid ids", delIDs)
	}
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM items`); got != 5 {
		t.Fatalf("count inside tx after DELETE LIMIT 4 = %d, want 5", got)
	}
	if err := sess.Rollback(ctx); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if got := queryPartInt64(t, ctx, sess, `SELECT COUNT(*) FROM items`); got != 9 {
		t.Fatalf("count after ROLLBACK = %d, want 9", got)
	}
}
