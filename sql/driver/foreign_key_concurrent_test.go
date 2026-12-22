package driver

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
)

// Two transactions, one adding a reference and one removing the referenced
// row, cannot both commit, in either commit order. Neither read the other's
// write, so the commit must validate the foreign key reads. The memory engine has
// one connection, so its transactions never overlap.
func TestForeignKeyConcurrentTransactions(t *testing.T) {
	for _, tc := range []struct{ name, child, parent string }{
		{"insert/delete", `INSERT INTO c VALUES (10, 1)`, `DELETE FROM p WHERE id = 1`},
		{"update/delete", `UPDATE c SET pid = 1 WHERE id = 1`, `DELETE FROM p WHERE id = 1`},
		{"upsert/delete", `INSERT INTO c VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET pid = excluded.pid`, `DELETE FROM p WHERE id = 1`},
		{"insert/key update", `INSERT INTO c VALUES (10, 1)`, `UPDATE p SET id = 5 WHERE id = 1`},
		{"insert/cascade delete", `INSERT INTO cc VALUES (10, 1)`, `DELETE FROM p WHERE id = 1`},
		{"insert/unique update", `INSERT INTO cu VALUES (10, 'a')`, `UPDATE p SET code = 'z' WHERE id = 1`},
		{"self insert/delete", `INSERT INTO s VALUES (10, 1)`, `DELETE FROM s WHERE id = 1`},
	} {
		for _, childFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/child first=%t", tc.name, childFirst), func(t *testing.T) {
				db := openParityDB(t, "file")
				db.SetMaxOpenConns(4)
				for _, stmt := range []string{
					`CREATE TABLE p (id INTEGER PRIMARY KEY, code TEXT UNIQUE)`,
					`CREATE TABLE c (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p (id))`,
					`CREATE TABLE cc (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p (id) ON DELETE CASCADE)`,
					`CREATE TABLE cu (id INTEGER PRIMARY KEY, code TEXT REFERENCES p (code))`,
					`CREATE TABLE s (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES s (id))`,
					`INSERT INTO p VALUES (1, 'a')`, `INSERT INTO c VALUES (1, NULL)`, `INSERT INTO s VALUES (1, NULL)`,
				} {
					if _, err := db.Exec(stmt); err != nil {
						t.Fatalf("%s: %v", stmt, err)
					}
				}
				var txs [2]*sql.Tx
				for i := range txs {
					conn, err := db.Conn(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					defer conn.Close()
					if txs[i], err = conn.BeginTx(context.Background(), nil); err != nil {
						t.Fatal(err)
					}
					defer txs[i].Rollback()
				}
				child, parent := txs[0], txs[1]
				_, childErr := child.Exec(tc.child)
				_, parentErr := parent.Exec(tc.parent)
				commit := func(tx *sql.Tx, err *error) {
					if *err == nil {
						*err = tx.Commit()
					}
				}
				if childFirst {
					commit(child, &childErr)
					commit(parent, &parentErr)
				} else {
					commit(parent, &parentErr)
					commit(child, &childErr)
				}
				if (childErr == nil) == (parentErr == nil) {
					t.Errorf("child: %v; parent: %v; want exactly one to commit", childErr, parentErr)
				}
				var orphans int
				if err := db.QueryRow(`SELECT
						(SELECT count(*) FROM c LEFT JOIN p ON p.id = c.pid WHERE c.pid IS NOT NULL AND p.id IS NULL) +
						(SELECT count(*) FROM cc LEFT JOIN p ON p.id = cc.pid WHERE cc.pid IS NOT NULL AND p.id IS NULL) +
						(SELECT count(*) FROM cu LEFT JOIN p ON p.code = cu.code WHERE cu.code IS NOT NULL AND p.id IS NULL) +
						(SELECT count(*) FROM s LEFT JOIN s q ON q.id = s.pid WHERE s.pid IS NOT NULL AND q.id IS NULL)`).Scan(&orphans); err != nil {
					t.Fatal(err)
				}
				if orphans != 0 {
					t.Errorf("%d orphan rows", orphans)
				}
			})
		}
	}
}
