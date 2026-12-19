package driver

import (
	"context"
	"database/sql"
	"strings"
	"testing"
)

// TestSkipLockedTextPrimaryKey pins SKIP LOCKED over a text primary key. The
// lock path encoded each candidate key from the cell's JSON spelling, quotes
// included, so the point fetch of the locked rows found nothing and every
// SKIP LOCKED read returned no rows.
func TestSkipLockedTextPrimaryKey(t *testing.T) {
	openBothCatalogs(t, func(t *testing.T, db *sql.DB) {
		for _, q := range []string{
			`CREATE TABLE accounts (id TEXT PRIMARY KEY, v INT)`,
			`INSERT INTO accounts (id, v) VALUES ('a1', 1), ('n1', 2)`,
		} {
			if _, err := db.Exec(q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
		read := func(q string, querier interface {
			Query(string, ...any) (*sql.Rows, error)
		}) string {
			t.Helper()
			rows, err := querier.Query(q)
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			defer rows.Close()
			var ids []string
			for rows.Next() {
				var id string
				var v int
				if err := rows.Scan(&id, &v); err != nil {
					t.Fatal(err)
				}
				ids = append(ids, id)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			return strings.Join(ids, " ")
		}
		for _, strength := range []string{"UPDATE", "NO KEY UPDATE", "SHARE", "KEY SHARE"} {
			q := `SELECT id, v FROM accounts ORDER BY id FOR ` + strength + ` SKIP LOCKED`
			if got := read(q, db); got != "a1 n1" {
				t.Errorf("%s = [%s], want [a1 n1]", q, got)
			}
			q = `SELECT id, v FROM accounts ORDER BY id LIMIT 1 FOR ` + strength + ` SKIP LOCKED`
			if got := read(q, db); got != "a1" {
				t.Errorf("%s = [%s], want [a1]", q, got)
			}
		}
		if strings.HasSuffix(t.Name(), "/memory") {
			return // one connection: no second transaction to contend
		}
		db.SetMaxOpenConns(2)
		ctx := context.Background()
		holder, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer holder.Rollback()
		if got := read(`SELECT id, v FROM accounts WHERE id = 'a1' FOR UPDATE`, holder); got != "a1" {
			t.Fatalf("holder locked [%s], want [a1]", got)
		}
		if got := read(`SELECT id, v FROM accounts ORDER BY id FOR UPDATE SKIP LOCKED`, db); got != "n1" {
			t.Fatalf("SKIP LOCKED beside a held lock = [%s], want [n1]", got)
		}
	})
}
