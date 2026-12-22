package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"testing"
)

// TestMemoryUniqueAfterUndo takes back statements and transactions that
// changed unique values. The old values must be taken again and the new ones
// free, whether the directory existed before the change or was built by it.
func TestMemoryUniqueAfterUndo(t *testing.T) {
	// Each script changes row 1 from v = 1 to v = 9 and undoes it.
	for _, tc := range []struct {
		name    string
		prepare []string
		script  []string
		fails   string
	}{
		{"rollback", nil, []string{`BEGIN`, `UPDATE t SET v = 9 WHERE id = 1`, `ROLLBACK`}, ""},
		{"rollback of all rows", nil, []string{`BEGIN`, `UPDATE t SET v = v + 8`, `ROLLBACK`}, ""},
		{"rollback of a delete", nil, []string{`BEGIN`, `DELETE FROM t WHERE id = 1`, `INSERT INTO t (id, v) VALUES (5, 9)`, `ROLLBACK`}, ""},
		{"savepoint", nil, []string{`BEGIN`, `SAVEPOINT s`, `UPDATE t SET v = 9 WHERE id = 1`, `ROLLBACK TO s`, `COMMIT`}, ""},
		{"savepoint after a write", nil, []string{`BEGIN`, `UPDATE t SET v = 8 WHERE id = 2`, `SAVEPOINT s`, `UPDATE t SET v = 9 WHERE id = 1`, `ROLLBACK TO s`, `UPDATE t SET v = 2 WHERE id = 2`, `COMMIT`}, ""},
		{"refused statement", nil, nil, `UPDATE t SET v = CASE id WHEN 1 THEN 9 ELSE 3 END`},
		{"refused insert", nil, nil, `INSERT INTO t (id, v) VALUES (5, 9), (6, 3)`},
		{"refused upsert", nil, nil, `INSERT INTO t (id, v) VALUES (1, 9), (2, 3) ON CONFLICT (id) DO UPDATE SET v = excluded.v`},
		{"refused by a referencing row", []string{
			`CREATE TABLE c (id INTEGER PRIMARY KEY, v INTEGER REFERENCES t (v))`,
			`INSERT INTO c (id, v) VALUES (1, 1)`,
		}, nil, `UPDATE t SET v = 9 WHERE id = 1`},
		{"refused by a trigger", []string{
			`CREATE TABLE seen (id INTEGER PRIMARY KEY)`,
			`INSERT INTO seen (id) VALUES (1)`,
			`CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO seen (id) VALUES (NEW.id); RETURN NULL; END; $$`,
			`CREATE TRIGGER g AFTER UPDATE ON t FOR EACH ROW EXECUTE FUNCTION f()`,
		}, nil, `UPDATE t SET v = 9 WHERE id = 1`},
	} {
		for _, warm := range []bool{false, true} {
			name := tc.name
			if warm {
				name += ", directory built before"
			}
			t.Run(name, func(t *testing.T) {
				db := OpenMemory()
				defer db.Close()
				conn, err := db.Conn(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				var tx *stdsql.Tx
				exec := func(text string) (err error) {
					switch {
					case text == "BEGIN":
						tx, err = conn.BeginTx(context.Background(), nil)
					case text == "COMMIT":
						err, tx = tx.Commit(), nil
					case text == "ROLLBACK":
						err, tx = tx.Rollback(), nil
					case tx != nil:
						_, err = tx.Exec(text)
					default:
						_, err = conn.ExecContext(context.Background(), text)
					}
					return err
				}
				must := func(text string) {
					t.Helper()
					if err := exec(text); err != nil {
						t.Fatalf("%s: %v", text, err)
					}
				}
				must(`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER UNIQUE)`)
				must(`INSERT INTO t (id, v) VALUES (1, 1), (2, 2), (3, 3)`)
				if warm {
					must(`UPDATE t SET v = 4 WHERE id = 3`)
					must(`UPDATE t SET v = 3 WHERE id = 3`)
				}
				for _, text := range tc.prepare {
					must(text)
				}
				for _, text := range tc.script {
					must(text)
				}
				if tc.fails != "" {
					if err := exec(tc.fails); err == nil {
						t.Fatalf("%s succeeded", tc.fails)
					}
				}
				for _, v := range []string{"1", "2", "3"} {
					if err := exec(`INSERT INTO t (id, v) VALUES (100, ` + v + `)`); !errors.Is(err, ErrUniqueConstraint) {
						t.Fatalf("taken value %s after the undo: %v", v, err)
					}
				}
				must(`INSERT INTO t (id, v) VALUES (100, 9)`)
			})
		}
	}
}
