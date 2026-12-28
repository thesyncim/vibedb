package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPG18GroupingSetsRollupCube(t *testing.T) {
	path := filepath.Join(t.TempDir(), "grouping_sets.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	for _, q := range []string{
		`CREATE TABLE sales (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, active BOOLEAN, val INTEGER)`,
		`INSERT INTO sales (id, grp, active, val) VALUES
			(1, 1, TRUE, 10),
			(2, 1, FALSE, 20),
			(3, 2, TRUE, 30),
			(4, 2, TRUE, NULL)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	readAll := func(q string) string {
		t.Helper()
		rows, err := db.Query(q)
		if err != nil {
			t.Fatalf("query %s: %v", q, err)
		}
		defer rows.Close()
		cols, err := rows.Columns()
		if err != nil {
			t.Fatalf("columns: %v", err)
		}
		var out []string
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatalf("scan: %v", err)
			}
			parts := make([]string, len(vals))
			for i, v := range vals {
				if v == nil {
					parts[i] = "NULL"
				} else {
					parts[i] = fmt.Sprint(v)
				}
			}
			out = append(out, strings.Join(parts, ","))
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		return strings.Join(out, " | ")
	}

	// GROUPING SETS ((grp), (active), ()) + GROUPING(grp, active)
	gotGS := readAll(`
		SELECT grp, active, COUNT(*) AS cnt, SUM(val) AS sum_val, GROUPING(grp, active) AS gmask
		FROM sales
		GROUP BY GROUPING SETS ((grp), (active), ())
		ORDER BY grp ASC NULLS LAST, active ASC NULLS LAST, gmask ASC`)
	wantGS := strings.Join([]string{
		"1,NULL,2,30,1",
		"2,NULL,2,30,1",
		"NULL,false,1,20,2",
		"NULL,true,3,40,2",
		"NULL,NULL,4,60,3",
	}, " | ")
	if gotGS != wantGS {
		t.Fatalf("GROUPING SETS mismatch:\n got: %s\nwant: %s", gotGS, wantGS)
	}

	// ROLLUP (grp, active)
	gotRollup := readAll(`
		SELECT grp, active, COUNT(*) AS cnt, SUM(val) AS sum_val
		FROM sales
		GROUP BY ROLLUP (grp, active)
		ORDER BY grp ASC NULLS LAST, active ASC NULLS LAST`)
	wantRollup := strings.Join([]string{
		"1,false,1,20",
		"1,true,1,10",
		"1,NULL,2,30",
		"2,true,2,30",
		"2,NULL,2,30",
		"NULL,NULL,4,60",
	}, " | ")
	if gotRollup != wantRollup {
		t.Fatalf("ROLLUP mismatch:\n got: %s\nwant: %s", gotRollup, wantRollup)
	}

	// CUBE (grp, active)
	gotCube := readAll(`
		SELECT grp, active, COUNT(*) AS cnt, COALESCE(SUM(val), 0) AS sum_val
		FROM sales
		GROUP BY CUBE (grp, active)
		ORDER BY grp ASC NULLS LAST, active ASC NULLS LAST`)
	wantCube := strings.Join([]string{
		"1,false,1,20",
		"1,true,1,10",
		"1,NULL,2,30",
		"2,true,2,30",
		"2,NULL,2,30",
		"NULL,false,1,20",
		"NULL,true,3,40",
		"NULL,NULL,4,60",
	}, " | ")
	if gotCube != wantCube {
		t.Fatalf("CUBE mismatch:\n got: %s\nwant: %s", gotCube, wantCube)
	}

	// GROUP BY () on empty table returns 1 row.
	if _, err := db.Exec(`CREATE TABLE empty_sales (id INTEGER PRIMARY KEY, val INTEGER)`); err != nil {
		t.Fatalf("create empty: %v", err)
	}
	gotEmpty := readAll(`SELECT COUNT(*) AS cnt, SUM(val) AS sum_val FROM empty_sales GROUP BY ()`)
	if gotEmpty != "0,NULL" {
		t.Fatalf("GROUP BY () on empty table = %q, want %q", gotEmpty, "0,NULL")
	}

	// Single-set GROUP BY with GROUPING(grp) yields 0.
	gotSingle := readAll(`SELECT grp, GROUPING(grp) AS g FROM sales GROUP BY grp ORDER BY grp ASC`)
	if gotSingle != "1,0 | 2,0" {
		t.Fatalf("single GROUPING(grp) = %q, want %q", gotSingle, "1,0 | 2,0")
	}

	// Invalid GROUPING() argument must fail.
	if _, err := db.Query(`SELECT grp, GROUPING(val) FROM sales GROUP BY grp`); err == nil {
		t.Fatal("expected error for non-grouped GROUPING(val)")
	}

	// GROUP BY with Cartesian product: grp, ROLLUP(active).
	gotCross := readAll(`
		SELECT grp, active, COUNT(*) AS cnt, GROUPING(grp, active) AS g
		FROM sales
		GROUP BY grp, ROLLUP (active)
		ORDER BY grp ASC NULLS LAST, active ASC NULLS LAST`)
	wantCross := strings.Join([]string{
		"1,false,1,0",
		"1,true,1,0",
		"1,NULL,2,1",
		"2,true,2,0",
		"2,NULL,2,1",
	}, " | ")
	if gotCross != wantCross {
		t.Fatalf("grp, ROLLUP(active) mismatch:\n got: %s\nwant: %s", gotCross, wantCross)
	}
}

func TestPG18CastThenJSONArrow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cast_arrow.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	var typeofNull string
	if err := db.QueryRow(`SELECT jsonb_typeof('{"k":null}'::jsonb -> 'k')`).Scan(&typeofNull); err != nil {
		t.Fatalf("typeof cast->null: %v", err)
	}
	if typeofNull != "null" {
		t.Fatalf("typeof = %q, want \"null\"", typeofNull)
	}

	var isNull bool
	if err := db.QueryRow(`SELECT ('{"k":null}'::jsonb -> 'k') IS NULL`).Scan(&isNull); err != nil {
		t.Fatalf("(cast->null) IS NULL: %v", err)
	}
	if isNull {
		t.Fatal("('{\"k\":null}'::jsonb -> 'k') IS NULL = true, want false")
	}

	var textIsNull bool
	if err := db.QueryRow(`SELECT ('{"k":null}'::jsonb ->> 'k') IS NULL`).Scan(&textIsNull); err != nil {
		t.Fatalf("(cast->>null) IS NULL: %v", err)
	}
	if !textIsNull {
		t.Fatal("('{\"k\":null}'::jsonb ->> 'k') IS NULL = false, want true")
	}

	var nested string
	if err := db.QueryRow(`SELECT ('{"a":{"b":"ok"}}'::jsonb -> 'a' ->> 'b')`).Scan(&nested); err != nil {
		t.Fatalf("chained cast->a->>b: %v", err)
	}
	if nested != "ok" {
		t.Fatalf("nested = %q, want \"ok\"", nested)
	}
}

func TestPG18StandaloneRowLockDeadlockAndRelease(t *testing.T) {
	path := filepath.Join(t.TempDir(), "deadlock.vdb")
	db, connector := openConnectorDB(t, path)
	db.SetMaxOpenConns(4)

	if _, err := db.Exec(`CREATE TABLE dl (id INTEGER PRIMARY KEY, v INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO dl (id, v) VALUES (1, 10), (2, 20)`); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := tx1.ExecContext(ctx, `UPDATE dl SET v = 11 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.ExecContext(ctx, `UPDATE dl SET v = 22 WHERE id = 2`); err != nil {
		t.Fatal(err)
	}

	ch1 := make(chan error, 1)
	go func() {
		_, err := tx1.ExecContext(ctx, `UPDATE dl SET v = 12 WHERE id = 2`)
		ch1 <- err
	}()
	time.Sleep(50 * time.Millisecond)

	_, err2 := tx2.ExecContext(ctx, `UPDATE dl SET v = 21 WHERE id = 1`)
	if !errors.Is(err2, ErrDeadlockDetected) {
		_ = tx1.Rollback()
		_ = tx2.Rollback()
		t.Fatalf("tx2 expected ErrDeadlockDetected (40P01), got %v", err2)
	}
	requireExtSQLState(t, err2, "40P01")
	_ = tx2.Rollback()

	if err1 := <-ch1; err1 != nil {
		_ = tx1.Rollback()
		t.Fatalf("tx1 expected to succeed after tx2 deadlock abort, got %v", err1)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 commit: %v", err)
	}
	assertZeroLeakedRowLocks(t, connector)
}
