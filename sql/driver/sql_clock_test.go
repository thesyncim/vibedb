package driver

import (
	"context"
	stdsql "database/sql"
	sqldriver "database/sql/driver"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

// TestSQLClockIsTransactionStable pins PostgreSQL's value-function clock:
// now(), transaction_timestamp(), CURRENT_TIMESTAMP, LOCALTIMESTAMP and
// CURRENT_DATE report the transaction start in every statement and in every
// execution that serves one (DEFAULT, statements a trigger runs, CHECK, INSERT ... SELECT,
// UPDATE, upsert, MERGE, RETURNING, subqueries), statement_timestamp() is
// fixed per statement, and clock_timestamp() keeps moving.
func TestSQLClockIsTransactionStable(t *testing.T) {
	for _, mode := range []string{"file", "memory"} {
		t.Run(mode, func(t *testing.T) {
			var db *stdsql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = stdsql.Open("vibedb", filepath.Join(t.TempDir(), "catalog.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			t.Cleanup(func() { _ = db.Close() })
			ctx := context.Background()
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			var on interface {
				ExecContext(context.Context, string, ...any) (stdsql.Result, error)
				QueryRowContext(context.Context, string, ...any) *stdsql.Row
			} = conn
			exec := func(q string) {
				t.Helper()
				if _, err := on.ExecContext(ctx, q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			text := func(q string) string {
				t.Helper()
				var v string
				if err := on.QueryRowContext(ctx, q).Scan(&v); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				return v
			}
			want := func(q, expected string) {
				t.Helper()
				if got := text(q); got != expected {
					t.Fatalf("%s = %q, want %q", q, got, expected)
				}
			}
			exec(`CREATE TABLE t (id INT PRIMARY KEY, d TIMESTAMPTZ DEFAULT now(), v TIMESTAMPTZ,
				CHECK (v IS NULL OR v = now()))`)
			exec(`CREATE TABLE trail (id INT PRIMARY KEY, at TIMESTAMPTZ DEFAULT now())`)
			exec(`CREATE FUNCTION log_row() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO trail (id) VALUES (NEW.id);
  RETURN NULL;
END;
$$`)
			exec(`CREATE TRIGGER log_insert AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION log_row()`)

			// Outside a transaction block each statement is its own
			// transaction, so its start is the statement's.
			want(`SELECT (now() = statement_timestamp())::text`, "true")
			first := text(`SELECT now()::text`)
			time.Sleep(2 * time.Millisecond)
			if again := text(`SELECT now()::text`); again == first {
				t.Fatalf("now() did not move between autocommit statements: %s", again)
			}

			tx, err := conn.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()
			on = tx
			start := text(`SELECT now()::text`)
			time.Sleep(5 * time.Millisecond)
			pinned := `'` + start + `'::timestamptz`
			want(`SELECT (now() = `+pinned+`)::text`, "true")
			want(`SELECT (transaction_timestamp() = `+pinned+` AND current_timestamp = `+pinned+
				` AND localtimestamp = `+pinned+`::timestamp)::text`, "true")
			want(`SELECT current_date::text`, start[:len("2006-01-02")])
			want(`SELECT (statement_timestamp() > `+pinned+`)::text`, "true")
			want(`SELECT (clock_timestamp() > statement_timestamp())::text`, "true")
			want(`SELECT ((SELECT now()) = now())::text`, "true")
			want(`WITH c AS (SELECT now() AS n) SELECT (n = `+pinned+`)::text FROM c`, "true")

			exec(`INSERT INTO t (id, v) VALUES (1, now())`)
			time.Sleep(2 * time.Millisecond)
			exec(`INSERT INTO t (id, v) SELECT 2, now()`)
			exec(`INSERT INTO t (id, v) VALUES (3, NULL)`)
			exec(`UPDATE t SET v = now() WHERE id = 3 AND d = now()`)
			exec(`INSERT INTO t (id, v) VALUES (3, NULL) ON CONFLICT (id) DO UPDATE SET v = now()`)
			exec(`INSERT INTO t (id) VALUES (4)`)
			exec(`MERGE INTO t USING (SELECT 4 AS id) src ON t.id = src.id
				WHEN MATCHED THEN UPDATE SET v = now()`)
			var returned string
			if err := tx.QueryRowContext(ctx,
				`UPDATE t SET v = v WHERE id = 1 RETURNING (now() = `+pinned+`)::text`).Scan(&returned); err != nil {
				t.Fatal(err)
			}
			if returned != "true" {
				t.Fatalf("RETURNING now() = %s, want the transaction start", returned)
			}
			for id := 1; id <= 4; id++ {
				want(fmt.Sprintf(`SELECT (d = now())::text || ' ' || (v = now())::text FROM t WHERE id = %d`, id), "true true")
			}
			want(`SELECT count(*)::text FROM trail WHERE at = `+pinned, "4")
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			on = conn

			want(`SELECT count(*)::text FROM t WHERE d = `+pinned+` AND v = `+pinned, "4")
			want(`SELECT (now() > `+pinned+`)::text`, "true")
		})
	}
}

// TestSQLClockWarmPointQueryAllocations keeps the value-function clock off
// the allocator: stamping each statement and reading now() and
// statement_timestamp() costs a warmed point query nothing.
func TestSQLClockWarmPointQueryAllocations(t *testing.T) {
	connection := directTestConn(t)
	directExec(t, connection,
		`CREATE TABLE docs (id STRING PRIMARY KEY, n NUMBER NOT NULL)`, nil)
	directExec(t, connection, `INSERT INTO docs VALUES (?)`,
		[]sqldriver.NamedValue{{Ordinal: 1, Value: `{"id":"a","n":1}`}})
	statement, err := connection.Prepare(
		`SELECT n FROM docs WHERE id = ? AND statement_timestamp() >= now() AND now() = transaction_timestamp()`)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Close()
	args := []sqldriver.Value{"a"}
	dest := make([]sqldriver.Value, 1)
	if err := runDirectQuery(statement, args, dest); err != nil {
		t.Fatal(err)
	}
	var runErr error
	allocs := testing.AllocsPerRun(200, func() {
		runErr = runDirectQuery(statement, args, dest)
	})
	if runErr != nil {
		t.Fatal(runErr)
	}
	if allocs != 0 {
		t.Fatalf("warmed point query reading the SQL clock allocated %.2f times, want zero", allocs)
	}
}
