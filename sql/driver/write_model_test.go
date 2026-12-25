package driver

import (
	"database/sql"
	"fmt"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

type modelRow struct {
	u, g, p int64
	t       string
}

type modelExec interface {
	Exec(string, ...any) (sql.Result, error)
}

// writeModel is what the tables of TestWritesMatchModel must hold.
type writeModel struct {
	rows    map[int64]modelRow
	byU     map[int64]int64
	parents map[int64]bool
}

func (m *writeModel) clone() *writeModel {
	return &writeModel{maps.Clone(m.rows), maps.Clone(m.byU), maps.Clone(m.parents)}
}

func (m *writeModel) put(id int64, row modelRow) {
	if old, ok := m.rows[id]; ok {
		delete(m.byU, old.u)
	}
	m.rows[id], m.byU[row.u] = row, id
}

// allowed reports whether row may be stored at id.
func (m *writeModel) allowed(id int64, row modelRow) bool {
	owner, taken := m.byU[row.u]
	return m.parents[row.p] && (!taken || owner == id)
}

// step runs one random statement and applies it to the model. It reports
// whether the statement was refused, as the model says it must be.
func (m *writeModel) step(t *testing.T, db modelExec, rng *rand.Rand, version int) (refused bool) {
	t.Helper()
	const ids = 6000
	id := rng.Int64N(ids)
	row := modelRow{u: rng.Int64N(3 * ids), g: rng.Int64N(40), p: rng.Int64N(60), t: fmt.Sprintf("row %d", version)}
	if rng.IntN(40) == 0 {
		row.t += strings.Repeat("long ", 2000)
	}
	old, exists := m.rows[id]
	exec := func(allowed bool, affected int64, query string, args ...any) bool {
		t.Helper()
		result, err := db.Exec(query, args...)
		if (err == nil) != allowed {
			t.Fatalf("%s %.80v: %v, want success %v", query, args, err, allowed)
		}
		if err == nil {
			if n, err := result.RowsAffected(); err != nil || n != affected {
				t.Fatalf("%s %.80v: %d rows, %v, want %d", query, args, n, err, affected)
			}
		}
		return err == nil
	}
	switch rng.IntN(9) {
	case 0, 1:
		if !exec(!exists && m.allowed(id, row), 1, "INSERT INTO item VALUES (?,?,?,?,?)", id, row.u, row.g, row.p, row.t) {
			return true
		}
		m.put(id, row)
	case 2, 3:
		if !exec(m.allowed(id, row), 1, `INSERT INTO item VALUES (?,?,?,?,?) ON CONFLICT (id)
			DO UPDATE SET u=excluded.u, g=excluded.g, p=excluded.p, t=excluded.t`, id, row.u, row.g, row.p, row.t) {
			return true
		}
		m.put(id, row)
	case 4: // a conflict on the UNIQUE column updates the row that holds it
		owner, taken := m.byU[row.u]
		if !taken {
			owner = id
		}
		if !exec(taken || !exists && m.parents[row.p], 1, `INSERT INTO item VALUES (?,?,?,?,?) ON CONFLICT (u)
			DO UPDATE SET g=excluded.g, t=excluded.t`, id, row.u, row.g, row.p, row.t) {
			return true
		}
		if taken {
			row.p = m.rows[owner].p
		}
		m.put(owner, row)
	case 5:
		affected := int64(0)
		if exists {
			affected = 1
		}
		row.p, row.t = old.p, old.t
		if !exec(!exists || m.allowed(id, row), affected, "UPDATE item SET u=?, g=? WHERE id=?", row.u, row.g, id) {
			return true
		}
		if exists {
			m.put(id, row)
		}
	case 6: // by the indexed column
		var hit []int64
		for id, r := range m.rows {
			if r.g == row.g && r.p == row.p {
				hit = append(hit, id)
			}
		}
		exec(true, int64(len(hit)), "UPDATE item SET t=? WHERE g=? AND p=?", row.t, row.g, row.p)
		for _, id := range hit {
			r := m.rows[id]
			r.t = row.t
			m.rows[id] = r
		}
	case 7:
		affected := int64(0)
		if exists {
			affected = 1
			delete(m.byU, old.u)
			delete(m.rows, id)
		}
		exec(true, affected, "DELETE FROM item WHERE id=?", id)
	case 8:
		parent := rng.Int64N(70)
		if !m.parents[parent] {
			exec(true, 1, "INSERT INTO parent VALUES (?,?)", parent, "parent")
			m.parents[parent] = true
			break
		}
		used := false
		for _, r := range m.rows {
			used = used || r.p == parent
		}
		if !exec(!used, 1, "DELETE FROM parent WHERE id=?", parent) {
			return true
		}
		delete(m.parents, parent)
	}
	return false
}

func (m *writeModel) check(t *testing.T, db *sql.DB, rng *rand.Rand) {
	t.Helper()
	read := func(want []int64, query string, args ...any) {
		t.Helper()
		rows, err := db.Query(query, args...)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		at := 0
		for ; rows.Next(); at++ {
			var id int64
			var row modelRow
			if err := rows.Scan(&id, &row.u, &row.g, &row.p, &row.t); err != nil {
				t.Fatal(err)
			}
			if at >= len(want) || id != want[at] || row != m.rows[id] {
				t.Fatalf("%s: row %d is %d %.60v, want %.60v", query, at, id, row, m.rows[id])
			}
		}
		if err := rows.Err(); err != nil || at != len(want) {
			t.Fatalf("%s: %d rows, %v, want %d", query, at, err, len(want))
		}
	}
	all := slices.Sorted(maps.Keys(m.rows))
	read(all, "SELECT id,u,g,p,t FROM item ORDER BY id")
	g := rng.Int64N(40)
	read(slices.DeleteFunc(slices.Clone(all), func(id int64) bool { return m.rows[id].g != g }),
		"SELECT id,u,g,p,t FROM item WHERE g=? ORDER BY id", g)
	for range 20 {
		id := rng.Int64N(6000)
		row, exists := m.rows[id]
		var want []int64
		if exists {
			want = []int64{id}
			read(want, "SELECT id,u,g,p,t FROM item WHERE u=?", row.u)
		}
		read(want, "SELECT id,u,g,p,t FROM item WHERE id=?", id)
	}
}

// Every kind of write finds the rows, unique values and parents that earlier
// writes left in memory, in split leaves, in folded leaves and out of line.
func TestWritesMatchModel(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	open := func() *sql.DB {
		db, err := sql.Open("vibedb", path)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open()
	defer func() { db.Close() }()
	for _, ddl := range []string{
		"CREATE TABLE parent (id BIGINT PRIMARY KEY, t TEXT)",
		"CREATE TABLE item (id BIGINT PRIMARY KEY, u BIGINT UNIQUE, g BIGINT, p BIGINT REFERENCES parent(id), t TEXT)",
		"CREATE INDEX item_g ON item(g)",
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}
	rng := rand.New(rand.NewPCG(11, 1))
	m := &writeModel{map[int64]modelRow{}, map[int64]int64{}, map[int64]bool{}}
	rounds := 400
	if testing.Short() {
		rounds = 120
	}
	for round := range rounds {
		if round%3 != 0 {
			for at := range 20 {
				m.step(t, db, rng, round*100+at)
			}
		} else {
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			next, refused := m.clone(), false
			for at := range 1 + rng.IntN(12) {
				if refused = next.step(t, tx, rng, round*100+at); refused {
					break
				}
			}
			if refused || rng.IntN(5) == 0 {
				err = tx.Rollback()
			} else if err = tx.Commit(); err == nil {
				m = next
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		if round%10 == 9 {
			m.check(t, db, rng)
		}
		if round%100 == 99 {
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = open()
			m.check(t, db, rng)
		}
	}
}
