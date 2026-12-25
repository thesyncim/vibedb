package driver

import (
	"cmp"
	stdsql "database/sql"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"testing"
)

// Queries of one index key or a range of primary keys see every write that came before them, in and out
// of a transaction, whether its rows are in the file or still in memory.
func TestLookupsSeeRecentWrites(t *testing.T) {
	db, _ := openConnectorDB(t, filepath.Join(t.TempDir(), "catalog.vdb"))
	db.SetMaxOpenConns(1)
	type row struct {
		id, v, n int
		text     string
	}
	for _, ddl := range []string{
		`CREATE TABLE items (id BIGINT PRIMARY KEY, v BIGINT, n BIGINT, txt TEXT)`,
		`CREATE INDEX items_v_n ON items (v, n)`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	rng := rand.New(rand.NewPCG(5, 77))
	rows := map[int]row{}
	queries := []struct {
		sql   string
		keep  func(row) bool
		less  func(a, b row) int
		n     int
		byKey bool // $1 is a position in id order, not a value of v
	}{
		{sql: `SELECT id, v, n, txt FROM items WHERE id BETWEEN $1 * 20 AND $1 * 20 + 60`, byKey: true},
		{sql: `SELECT id, v, n, txt FROM items WHERE id >= $1 * 20 AND id < $1 * 20 + 61 AND n > 50 ORDER BY id DESC LIMIT 4`, byKey: true,
			keep: func(r row) bool { return r.n > 50 },
			less: func(a, b row) int { return cmp.Compare(b.id, a.id) }, n: 4},
		{sql: `SELECT id, v, n, txt FROM items WHERE v = $1`},
		{sql: `SELECT id, v, n, txt FROM items WHERE v = $1 AND n > 50`, keep: func(r row) bool { return r.n > 50 }},
		{sql: `SELECT id, v, n, txt FROM items WHERE v = $1 AND txt = 'even'`, keep: func(r row) bool { return r.text == "even" }},
		{sql: `SELECT id, v, n, txt FROM items WHERE v = $1 ORDER BY n DESC, id LIMIT 3`,
			less: func(a, b row) int { return cmp.Or(cmp.Compare(b.n, a.n), cmp.Compare(a.id, b.id)) }, n: 3},
		{sql: `SELECT id, v, n, txt FROM items WHERE v = $1 ORDER BY id`,
			less: func(a, b row) int { return cmp.Compare(a.id, b.id) }},
		{sql: `SELECT DISTINCT id, v, n, txt FROM items WHERE v = $1 AND n BETWEEN 10 AND 80`,
			keep: func(r row) bool { return r.n >= 10 && r.n <= 80 }},
	}
	type execer interface {
		Exec(string, ...any) (stdsql.Result, error)
		Query(string, ...any) (*stdsql.Rows, error)
	}
	step := func(on execer, round int) {
		t.Helper()
		id := rng.IntN(3000)
		r := row{id: id, v: rng.IntN(150), n: rng.IntN(100), text: []string{"even", "odd"}[rng.IntN(2)]}
		var err error
		switch old, ok := rows[id]; {
		case !ok:
			_, err = on.Exec(`INSERT INTO items VALUES ($1, $2, $3, $4)`, r.id, r.v, r.n, r.text)
			rows[id] = r
		case round%5 == 0:
			_, err = on.Exec(`DELETE FROM items WHERE id = $1`, id)
			delete(rows, id)
		case round%5 < 3:
			_, err = on.Exec(`UPDATE items SET v = $1, n = $2 WHERE id = $3`, r.v, r.n, id)
			old.v, old.n = r.v, r.n
			rows[id] = old
		default:
			_, err = on.Exec(`UPDATE items SET txt = $1 WHERE id = $2`, r.text, id)
			old.text = r.text
			rows[id] = old
		}
		if err != nil {
			t.Fatal(err)
		}
		q := queries[rng.IntN(len(queries))]
		v := rng.IntN(150)
		if rng.IntN(2) == 0 {
			v = rows[id].v
		}
		var want []row
		for _, r := range rows {
			if q.byKey && (r.id < v*20 || r.id > v*20+60) || !q.byKey && r.v != v {
				continue
			}
			if q.keep == nil || q.keep(r) {
				want = append(want, r)
			}
		}
		byID := func(a, b row) int { return cmp.Compare(a.id, b.id) }
		less := q.less
		if less == nil {
			less = byID
		}
		slices.SortFunc(want, less)
		if q.n != 0 && len(want) > q.n {
			want = want[:q.n]
		}
		result, err := on.Query(q.sql, v)
		if err != nil {
			t.Fatal(q.sql, err)
		}
		var got []row
		for result.Next() {
			var r row
			if err := result.Scan(&r.id, &r.v, &r.n, &r.text); err != nil {
				t.Fatal(err)
			}
			got = append(got, r)
		}
		if err := result.Err(); err != nil {
			t.Fatal(q.sql, err)
		}
		result.Close()
		if q.less == nil {
			slices.SortFunc(got, byID)
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("round %d: %s with %d\n got %v\nwant %v", round, q.sql, v, got, want)
		}
	}
	for round := 0; round < 4000; round++ {
		if round%40 != 0 {
			step(db, round)
			continue
		}
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		for range 5 {
			round++
			step(tx, round)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
}
