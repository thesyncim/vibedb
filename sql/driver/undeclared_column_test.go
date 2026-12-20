package driver_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
	_ "github.com/thesyncim/vibedb/sql/driver"
)

// A declared table binds names as PostgreSQL does in file and memory
// sessions, for temporary tables, and against DDL staged in the open
// transaction. Nothing undeclared is ever stored.
func TestPostgreSQLUndeclaredColumnIsUndefined(t *testing.T) {
	for _, dsn := range []string{filepath.Join(t.TempDir(), "undeclared.vdb"), ":memory:"} {
		t.Run(filepath.Base(dsn), func(t *testing.T) {
			db, err := sql.Open("vibedb", dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx := context.Background()
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			exec := func(q string) error {
				rows, err := conn.QueryContext(ctx, q)
				if err != nil {
					if _, execErr := conn.ExecContext(ctx, q); execErr == nil || !errors.Is(execErr, sqlast.ErrUndefinedColumn) {
						return execErr
					}
					return err
				}
				for rows.Next() {
				}
				if err := rows.Err(); err != nil {
					rows.Close()
					return err
				}
				return rows.Close()
			}
			must := func(q string) {
				t.Helper()
				if _, err := conn.ExecContext(ctx, q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			undefined := func(q string) {
				t.Helper()
				err := exec(q)
				var bound *sqlast.UndefinedColumnError
				if !errors.As(err, &bound) || !errors.Is(err, sqlast.ErrUndefinedColumn) {
					t.Errorf("%s: %v, want an undefined column", q, err)
				}
			}
			must(`CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, profile JSON)`)
			must(`CREATE TABLE s (id INTEGER PRIMARY KEY, b INTEGER)`)
			must(`INSERT INTO t (id, a) VALUES (1, 2)`)
			for _, q := range []string{
				`INSERT INTO t (id, nope) VALUES (2, 3)`,
				`UPDATE t SET nope = 1 WHERE id = 1`,
				`UPDATE t SET a = 1 WHERE nope = 1`,
				`DELETE FROM t WHERE nope = 1`,
				`SELECT nope FROM t`,
				`SELECT t.nope FROM t`,
				`INSERT INTO t (id, a) VALUES (3, 5) RETURNING nope`,
				`INSERT INTO t (id, a) VALUES (1, 5) ON CONFLICT (nope) DO NOTHING`,
				`INSERT INTO t (id, a) VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET nope = 1`,
				`INSERT INTO t (id, a) VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET a = excluded.nope`,
				`MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, nope) VALUES (s.id, s.b)`,
			} {
				undefined(q)
			}
			for _, q := range []string{
				`SELECT b, a FROM t JOIN s ON t.id = s.id`,
				`SELECT a AS z, COUNT(*) FROM t GROUP BY z`,
				`SELECT profile.team FROM t`,
				`SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.id = t.id AND b = a)`,
			} {
				if err := exec(q); err != nil {
					t.Errorf("%s: %v", q, err)
				}
			}

			must(`CREATE TEMP TABLE tt (id INTEGER PRIMARY KEY, x INTEGER)`)
			undefined(`INSERT INTO tt (id, nope) VALUES (1, 1)`)
			undefined(`SELECT nope FROM tt`)

			tx, err := conn.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, q := range []string{`ALTER TABLE s ADD COLUMN fresh INTEGER`, `INSERT INTO s (id, fresh) VALUES (7, 1)`} {
				if _, err := tx.ExecContext(ctx, q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			var bound *sqlast.UndefinedColumnError
			if _, err := tx.ExecContext(ctx, `INSERT INTO s (id, nope) VALUES (8, 1)`); !errors.As(err, &bound) {
				t.Errorf("undeclared column after staged DDL: %v", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}

			var doc string
			if err := conn.QueryRowContext(ctx, `SELECT "$doc" FROM t WHERE id = 1`).Scan(&doc); err != nil {
				t.Fatal(err)
			}
			if doc != `{"a":2,"id":1}` {
				t.Fatalf("stored row %s", doc)
			}
		})
	}
}

// A subquery nested in a SELECT-list subquery sees the outermost FROM, as in
// PostgreSQL, so its reference to x binds; the executor then refuses the
// two-level correlation with 0A000 rather than reading another relation's
// field.
func TestPostgreSQLNestedSelectListSubqueryBindsOutermostRange(t *testing.T) {
	for _, ddl := range []string{"(id STRING PRIMARY KEY)", "(PRIMARY KEY (id))"} {
		db, err := sql.Open("vibedb", ":memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		for _, statement := range []string{
			`CREATE TABLE o ` + ddl, `CREATE TABLE i ` + ddl,
			`INSERT INTO o VALUES ('{"id":"a"}'), ('{"id":"b"}')`,
			`INSERT INTO i VALUES ('{"id":"a"}'), ('{"id":"c"}')`,
		} {
			if _, err := db.Exec(statement); err != nil {
				t.Fatal(err)
			}
		}
		for _, query := range []string{
			`SELECT x.id, (SELECT y.id FROM i AS y WHERE EXISTS (SELECT 1 FROM i AS z WHERE z.id = x.id AND z.id = y.id)) FROM o AS x`,
			`SELECT x.id, (SELECT y.id FROM i AS y WHERE y.id IN (SELECT z.id FROM i AS z WHERE z.id = x.id)) FROM o AS x`,
		} {
			rows, err := db.Query(query)
			if rows != nil {
				rows.Close()
			}
			var unsupported *sqlast.FeatureNotSupportedError
			if !errors.As(err, &unsupported) {
				t.Errorf("%s %s: %v, want 0A000", ddl, query, err)
			}
		}
	}
}
