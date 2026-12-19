package driver

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
)

// TestRowLockStrengthConflictMatrix pins PostgreSQL's row-level lock
// conflict table (explicit-locking.html, "Conflicting Row-Level Locks"):
// one transaction holds a lock of each strength on row 1 and another reads
// all rows with SKIP LOCKED at each strength. Row 1 is skipped exactly when
// the two strengths conflict, and NOWAIT fails with 55P03 in exactly those
// cases. A memory session has one connection, so it checks that every
// strength returns every row it does not contend for.
func TestRowLockStrengthConflictMatrix(t *testing.T) {
	strengths := []string{"KEY SHARE", "SHARE", "NO KEY UPDATE", "UPDATE"}
	// conflicts[held][requested], from the PostgreSQL table.
	conflicts := [4][4]bool{
		{false, false, false, true},
		{false, false, true, true},
		{false, true, true, true},
		{true, true, true, true},
	}
	openBothCatalogs(t, func(t *testing.T, db *sql.DB) {
		db.SetMaxOpenConns(4)
		for _, q := range []string{
			`CREATE TABLE lk (id INT PRIMARY KEY, v INT)`,
			`INSERT INTO lk (id, v) VALUES (1, 10), (2, 20), (3, 30)`,
		} {
			if _, err := db.Exec(q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
		ctx := context.Background()
		if strings.HasSuffix(t.Name(), "/memory") {
			for _, requested := range strengths {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				rows, err := tx.Query(`SELECT id FROM lk ORDER BY id FOR ` + requested + ` SKIP LOCKED`)
				if err != nil {
					t.Fatalf("FOR %s SKIP LOCKED: %v", requested, err)
				}
				n := 0
				for rows.Next() {
					n++
				}
				_ = rows.Close()
				if n != 3 {
					t.Errorf("FOR %s SKIP LOCKED returned %d rows, want 3", requested, n)
				}
				_ = tx.Rollback()
			}
			return
		}
		for hi, held := range strengths {
			for ri, requested := range strengths {
				holder, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				var id int
				if err := holder.QueryRow(`SELECT id FROM lk WHERE id = 1 FOR ` + held).Scan(&id); err != nil {
					t.Fatalf("holder FOR %s: %v", held, err)
				}
				reader, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				rows, err := reader.Query(`SELECT id FROM lk ORDER BY id FOR ` + requested + ` SKIP LOCKED`)
				if err != nil {
					t.Fatalf("held %s, FOR %s SKIP LOCKED: %v", held, requested, err)
				}
				var ids []string
				for rows.Next() {
					if err := rows.Scan(&id); err != nil {
						t.Fatal(err)
					}
					ids = append(ids, fmt.Sprint(id))
				}
				if err := rows.Err(); err != nil {
					t.Fatal(err)
				}
				_ = rows.Close()
				want := "1 2 3"
				if conflicts[hi][ri] {
					want = "2 3"
				}
				if got := strings.Join(ids, " "); got != want {
					t.Errorf("held FOR %s, FOR %s SKIP LOCKED returned [%s], want [%s]", held, requested, got, want)
				}
				var nowaitID int
				err = reader.QueryRow(`SELECT id FROM lk WHERE id = 1 FOR ` + requested + ` NOWAIT`).Scan(&nowaitID)
				if conflicts[hi][ri] {
					requireExtSQLState(t, err, "55P03")
				} else if err != nil {
					t.Errorf("held FOR %s, FOR %s NOWAIT: %v", held, requested, err)
				}
				_ = reader.Rollback()
				_ = holder.Rollback()
			}
		}
	})
}
