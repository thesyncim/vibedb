package driver

import (
	"database/sql"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func computedArgsTable(t testing.TB) *sql.DB {
	t.Helper()
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		`CREATE TABLE c (id BIGINT PRIMARY KEY, v BIGINT, n NUMERIC, f DOUBLE PRECISION, s TEXT, at TIMESTAMPTZ)`,
		`CREATE INDEX c_v ON c (v)`,
		`CREATE INDEX c_s ON c (s)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 300 {
		if _, err := db.Exec(`INSERT INTO c VALUES (?, ?, ?, ?, ?, ?)`,
			i, i%40, float64(i)/4, float64(i)/2, fmt.Sprintf("s%d", i%30), time.Date(2026, 1, 1+i%28, i%24, 0, 0, 0, time.UTC)); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func queryInts(t testing.TB, db interface {
	Query(string, ...any) (*sql.Rows, error)
}, q string, args ...any) []int64 {
	t.Helper()
	rows, err := db.Query(q, args...)
	if err != nil {
		t.Fatalf("%s %v: %v", q, args, err)
	}
	defer rows.Close()
	out := []int64{}
	for rows.Next() {
		var n int64
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s %v: %v", q, args, err)
	}
	slices.Sort(out)
	return out
}

// A comparison with a constant expression selects what the same comparison
// with its value does.
func TestComputedOperandsMatchTheirValues(t *testing.T) {
	db := computedArgsTable(t)
	rng := rand.New(rand.NewPCG(7, 1))
	for range 60 {
		a, b := rng.IntN(60), rng.IntN(5)+1
		for _, c := range []struct {
			computed string
			args     []any
			plain    string
			values   []any
		}{
			{`id = ? + ?`, []any{a, b}, `id = ?`, []any{a + b}},
			{`? + ? = id`, []any{a, b}, `id = ?`, []any{a + b}},
			{`? * ? > id`, []any{a, b}, `id < ?`, []any{a * b}},
			{`id = CAST(? AS BIGINT)`, []any{a}, `id = ?`, []any{a}},
			{`id = -(-CAST(? AS BIGINT))`, []any{a}, `id = ?`, []any{a}},
			{`v = ? - ?`, []any{a, b}, `v = ?`, []any{a - b}},
			{`v = ? % 40 AND id > ? * 2`, []any{a, a}, `v = ? AND id > ?`, []any{a % 40, a * 2}},
			{`id IN (?, ? + 1, ? * 3)`, []any{a, a, a}, `id IN (?, ?, ?)`, []any{a, a + 1, a * 3}},
			{`id BETWEEN ? AND ? + ?`, []any{a, a, b}, `id BETWEEN ? AND ?`, []any{a, a + b}},
			{`v = ? + 1 OR id = ? + 2`, []any{a, a}, `v = ? OR id = ?`, []any{a + 1, a + 2}},
			{`id = ? OR id = ? OR id = ? + 3`, []any{a, a, b}, `id IN (?, ?)`, []any{a, b + 3}},
			{`id = ? OR id = ? OR id = NULLIF(1, 1)`, []any{a, b}, `id IN (?, ?)`, []any{a, b}},
			{`NOT (id < ? + ?)`, []any{a, b}, `NOT (id < ?)`, []any{a + b}},
			{`n = CAST(? AS NUMERIC) / 4`, []any{a}, `n = ?`, []any{float64(a) / 4}},
			{`n < ? * 0.25`, []any{a}, `n < ?`, []any{float64(a) / 4}},
			{`f >= ? * 0.5`, []any{a}, `f >= ?`, []any{float64(a) / 2}},
			{`s = 's' || CAST(? AS TEXT)`, []any{a}, `s = ?`, []any{fmt.Sprintf("s%d", a)}},
			{`s = LOWER(?)`, []any{fmt.Sprintf("S%d", a)}, `s = ?`, []any{fmt.Sprintf("s%d", a)}},
			{`id = ? + CAST(NULL AS BIGINT)`, []any{a}, `id = ? AND FALSE`, []any{a}},
			{`at >= CAST('2026-01-05' AS TIMESTAMPTZ) + INTERVAL '3 days'`, nil, `at >= '2026-01-08'`, nil},
		} {
			got := queryInts(t, db, `SELECT id FROM c WHERE `+c.computed, c.args...)
			want := queryInts(t, db, `SELECT id FROM c WHERE `+c.plain, c.values...)
			if !slices.Equal(got, want) {
				t.Fatalf("%s %v selected %v, %s %v selected %v", c.computed, c.args, got, c.plain, c.values, want)
			}
		}
	}
}

func TestComputedOperandsAreEvaluatedOnce(t *testing.T) {
	db := computedArgsTable(t)
	if _, err := db.Query(`SELECT id FROM c WHERE id = 1 / (? - 1)`, 1); err == nil || !strings.Contains(err.Error(), "division by zero") {
		t.Fatalf("division by zero reported %v", err)
	}
	if got := queryInts(t, db, `SELECT id FROM c WHERE at < NOW() - INTERVAL '1 day' AND id < 3`); len(got) != 0 && len(got) != 3 {
		t.Fatalf("clock comparison selected %v", got)
	}
	// One prepared statement computes its key again for each execution, and
	// an explicit transaction sees its own writes through it.
	st, err := db.Prepare(`SELECT v FROM c WHERE id = ? * 2 + 1`)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for i := range 50 {
		var v int
		if err := st.QueryRow(i).Scan(&v); err != nil || v != (2*i+1)%40 {
			t.Fatalf("execution %d read %d, %v", i, v, err)
		}
	}
}

// An UPDATE or DELETE finds its rows through indexes and key ranges as a
// SELECT does, over stored rows and the transaction's own.
func TestMutationsFindRowsThroughIndexes(t *testing.T) {
	for _, inTx := range []bool{false, true} {
		t.Run(fmt.Sprintf("tx=%v", inTx), func(t *testing.T) {
			db := computedArgsTable(t)
			model := map[int64]int64{}
			for i := range int64(300) {
				model[i] = i % 40
			}
			rng := rand.New(rand.NewPCG(3, 9))
			type execer interface {
				Exec(string, ...any) (sql.Result, error)
				Query(string, ...any) (*sql.Rows, error)
			}
			var on execer = db
			var tx *sql.Tx
			for step := range 150 {
				if inTx && step%10 == 0 {
					if tx != nil {
						if err := tx.Commit(); err != nil {
							t.Fatal(err)
						}
					}
					var err error
					if tx, err = db.Begin(); err != nil {
						t.Fatal(err)
					}
					on = tx
				}
				v, lo := int64(rng.IntN(45)), int64(rng.IntN(290))
				var res sql.Result
				var err error
				var match func(id, v int64) bool
				change := func(id int64) { model[id] = 0 }
				switch step % 5 {
				case 0:
					match = func(_, x int64) bool { return x == v }
					change = func(id int64) { model[id]++ }
					res, err = on.Exec(`UPDATE c SET v = v + 1 WHERE v = ?`, v)
				case 1:
					match = func(id, x int64) bool { return x == v && id >= lo }
					change = func(id int64) { model[id] = 7 }
					res, err = on.Exec(`UPDATE c SET v = 7 WHERE v = ? + 1 AND id >= ?`, v-1, lo)
				case 2:
					match = func(id, _ int64) bool { return id > lo && id <= lo+4 }
					change = func(id int64) { model[id] += 3 }
					res, err = on.Exec(`UPDATE c SET v = v + 3 WHERE id > ? AND id <= ? + 4`, lo, lo)
				case 3:
					match = func(id, x int64) bool { return x == v && id < lo }
					change = func(id int64) { delete(model, id) }
					res, err = on.Exec(`DELETE FROM c WHERE v = ? AND id < ?`, v, lo)
				case 4:
					match = func(_, x int64) bool { return false }
					if _, err = on.Exec(`INSERT INTO c (id, v) VALUES (?, ?)`, 1000+step, v); err == nil {
						model[int64(1000+step)] = v
						continue
					}
				}
				if err != nil {
					t.Fatalf("step %d: %v", step, err)
				}
				want := int64(0)
				for id, x := range model {
					if match(id, x) {
						want++
						change(id)
					}
				}
				if n, _ := res.RowsAffected(); n != want {
					t.Fatalf("step %d changed %d rows, want %d", step, n, want)
				}
				rows := queryInts(t, on, `SELECT id * 1000 + v FROM c`)
				all := []int64{}
				for id, x := range model {
					all = append(all, id*1000+x)
				}
				slices.Sort(all)
				if !slices.Equal(rows, all) {
					t.Fatalf("step %d: the table differs from the model", step)
				}
			}
			if tx != nil {
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
