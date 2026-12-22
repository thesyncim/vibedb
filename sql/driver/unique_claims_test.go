package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

// uniqueOrderCases ran on PostgreSQL 16.16, each on a fresh table holding
// (1,1,1), (2,2,2), (3,3,3). want is the table afterwards; empty means 23505
// and no change.
var uniqueOrderCases = []struct{ name, statement, want string }{
	{"swap", `UPDATE u SET v = CASE id WHEN 1 THEN 2 WHEN 2 THEN 1 ELSE v END`, ""},
	{"shift up", `UPDATE u SET v = v + 1`, ""},
	{"shift down", `UPDATE u SET v = v - 1`, "1,0,1 2,1,2 3,2,3"},
	{"take a value a later row gives up", `UPDATE u SET v = CASE id WHEN 1 THEN 2 ELSE 9 END WHERE id < 3`, ""},
	{"take a value an earlier row gave up", `UPDATE u SET v = CASE id WHEN 1 THEN 9 ELSE 1 END WHERE id < 3`, "1,9,1 2,1,2 3,3,3"},
	{"one value for two rows", `UPDATE u SET v = 7 WHERE id < 3`, ""},
	{"null for two rows", `UPDATE u SET v = NULL WHERE id < 3`, "1,,1 2,,2 3,3,3"},
	{"second index", `UPDATE u SET w = 3 WHERE id = 1`, ""},
	{"own value again", `UPDATE u SET v = v, w = w`, "1,1,1 2,2,2 3,3,3"},
	{"move keys up", `UPDATE u SET id = id + 1`, "key"},
	{"move keys down", `UPDATE u SET id = id - 1`, "0,1,1 1,2,2 2,3,3"},
	{"move a key and take the value of the row after it", `UPDATE u SET id = id + 10, v = v + 1`, ""},
	{"move keys and hand values down", `UPDATE u SET id = id + 10, v = v - 1`, "11,0,1 12,1,2 13,2,3"},
	{"by key, a taken value", `UPDATE u SET v = 2 WHERE id = 1`, ""},
	{"by key, a free value", `UPDATE u SET v = 9 WHERE id = 1`, "1,9,1 2,2,2 3,3,3"},
	{"by key, move the key and keep the value", `UPDATE u SET id = 9 WHERE id = 1`, "2,2,2 3,3,3 9,1,1"},
	{"by key, move the key and take a value", `UPDATE u SET id = 9, v = 3 WHERE id = 1`, ""},
	{"two keys shift up", `UPDATE u SET v = v + 1 WHERE id IN (2, 1)`, ""},
	{"two keys shift down", `UPDATE u SET v = v - 1 WHERE id IN (2, 1)`, "1,0,1 2,1,2 3,3,3"},
	{"one value for two keys", `UPDATE u SET v = 7 WHERE id IN (1, 2)`, ""},
	{"upsert swap", `INSERT INTO u (id, v, w) VALUES (1,2,1), (2,1,2) ON CONFLICT (id) DO UPDATE SET v = excluded.v`, ""},
}

func uniqueOrderRows(t *testing.T, q interface {
	Query(string, ...any) (*stdsql.Rows, error)
}) string {
	t.Helper()
	rows, err := q.Query(`SELECT id, v, w FROM u ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id, w int
		var v stdsql.NullInt64
		if err := rows.Scan(&id, &v, &w); err != nil {
			t.Fatal(err)
		}
		value := ""
		if v.Valid {
			value = fmt.Sprint(v.Int64)
		}
		out = append(out, fmt.Sprintf("%d,%s,%d", id, value, w))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(out, " ")
}

func TestUniqueValuesCheckedRowByRow(t *testing.T) {
	const before = "1,1,1 2,2,2 3,3,3"
	for _, engine := range []string{"memory", "file", "file transaction", "temporary"} {
		// Rows go in out of key order, so only the engine can sort them.
		for _, test := range uniqueOrderCases {
			t.Run(engine+"/"+test.name, func(t *testing.T) {
				mode := "file"
				if engine == "memory" {
					mode = "memory"
				}
				db := openParityDB(t, mode)
				db.SetMaxOpenConns(1)
				create := `CREATE TABLE u (id INTEGER PRIMARY KEY, v INTEGER UNIQUE, w INTEGER UNIQUE)`
				if engine == "temporary" {
					create = strings.Replace(create, "CREATE", "CREATE TEMP", 1)
				}
				for _, text := range []string{create, `INSERT INTO u (id, v, w) VALUES (3,3,3), (1,1,1), (2,2,2)`} {
					if _, err := db.Exec(text); err != nil {
						t.Fatal(text, err)
					}
				}
				want, refused := test.want, error(nil)
				switch want {
				case "":
					want, refused = before, ErrUniqueConstraint
				case "key":
					want, refused = before, ErrDuplicatePrimaryKey
				}
				if engine != "file transaction" {
					_, err := db.Exec(test.statement)
					if !errors.Is(err, refused) {
						t.Fatalf("error = %v, want %v", err, refused)
					}
					if got := uniqueOrderRows(t, db); got != want {
						t.Fatalf("rows = %s, want %s", got, want)
					}
					return
				}
				tx, err := db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				// The transaction's own writes hold and hide values too.
				if _, err := tx.Exec(`UPDATE u SET w = w WHERE id = 2`); err != nil {
					t.Fatal(err)
				}
				if _, err := tx.Exec(test.statement); !errors.Is(err, refused) {
					t.Fatalf("error = %v, want %v", err, refused)
				}
				if got := uniqueOrderRows(t, tx); got != want {
					t.Fatalf("rows = %s, want %s", got, want)
				}
			})
		}
	}
}

// TestUniqueClaimsMatchesRowByRowModel compares random batches with a model
// that applies one change at a time and scans the table for a holder.
func TestUniqueClaimsMatchesRowByRowModel(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	metas := []indexMeta{
		{Name: "a", Paths: []string{"/a"}, Unique: true},
		{Name: "bc", Paths: []string{"/b", "/c"}, Unique: true},
	}
	indexes, err := compileUniqueIndexes(metas)
	if err != nil {
		t.Fatal(err)
	}
	doc := func() []byte {
		value := func(n int) string {
			if rng.Intn(6) == 0 {
				return "null"
			}
			return fmt.Sprint(rng.Intn(n))
		}
		return fmt.Appendf(nil, `{"a":%s,"b":%s,"c":%s}`, value(14), value(4), value(4))
	}
	holder := func(rows map[string][]byte, key string, document []byte) bool {
		for x := range indexes {
			want, ok, _ := appendUniqueTupleKey(nil, document, indexes[x])
			for other, row := range rows {
				if got, has, _ := appendUniqueTupleKey(nil, row, indexes[x]); ok && has && other != key && string(got) == string(want) {
					return true
				}
			}
		}
		return false
	}
	refused, accepted := 0, 0
	for range 4000 {
		rows := map[string][]byte{}
		var state txTable
		var memory memoryRows
		for k := range 8 {
			key, document := fmt.Sprint(k), doc()
			if rng.Intn(3) == 0 || holder(rows, key, document) {
				continue
			}
			rows[key] = document
			state.writes.insert(key, &txMutation{bytes: document})
			memory.put(key, document)
		}
		changes := make([]stagedTxMutation, 1+rng.Intn(6))
		want := len(changes)
		for i := range changes {
			key := fmt.Sprint(rng.Intn(10))
			changes[i] = stagedTxMutation{key: key, remove: rng.Intn(4) == 0}
			if !changes[i].remove {
				changes[i].document = doc()
			}
			if want < len(changes) {
				continue
			}
			if changes[i].remove {
				delete(rows, key)
			} else if holder(rows, key, changes[i].document) {
				want = i
			} else {
				rows[key] = changes[i].document
			}
		}
		got, err := checkUniqueChanges(context.Background(), indexes, uniqueBase{writes: &state.writes}, changes)
		if got != want || (err != nil) != (want < len(changes)) {
			t.Fatalf("stopped at %d (%v), want %d for %+v", got, err, want, changes)
		}
		if got := applyMemoryUnique(t, &memory, metas, changes); got != want {
			t.Fatalf("the memory directory stopped at %d, want %d for %+v", got, want, changes)
		}
		if want < len(changes) {
			refused++
		} else {
			accepted++
		}
	}
	if refused < 100 || accepted < 100 {
		t.Fatalf("refused %d and accepted %d batches: the test covers too little", refused, accepted)
	}
}

// applyMemoryUnique makes changes one at a time and returns the position of
// the first one the directory refuses.
func applyMemoryUnique(t *testing.T, rows *memoryRows, metas []indexMeta, changes []stagedTxMutation) int {
	t.Helper()
	for i, change := range changes {
		if change.remove {
			rows.remove(change.key)
			continue
		}
		directory, err := rows.openUnique(t.Context(), metas)
		if err != nil {
			t.Fatal(err)
		}
		row, _ := rows.readKey(change.key, nil)
		if directory.check(rows, change.key, change.document, row) != nil {
			return i
		}
		rows.put(change.key, change.document)
	}
	return len(changes)
}

// TestMemoryUniqueDirectoryFollowsRows compares a directory kept current
// through a thousand random writes with one built from the rows.
func TestMemoryUniqueDirectoryFollowsRows(t *testing.T) {
	metas := []indexMeta{{Name: "a", Paths: []string{"/a"}, Unique: true}}
	rng := rand.New(rand.NewSource(2))
	var rows memoryRows
	kept := 0
	for step := range 20000 {
		directory, err := rows.openUnique(t.Context(), metas)
		if err != nil {
			t.Fatal(err)
		}
		key := fmt.Sprint(rng.Intn(300))
		document := fmt.Appendf(nil, `{"a":%d}`, rng.Intn(1000))
		switch rng.Intn(5) {
		case 0:
			rows.remove(key)
		case 1:
			rows.removeRow(key, true)
		case 2:
			rows.putRow(key, document, true)
		case 3:
			rows.put(key, document)
		case 4:
			if step%97 == 0 {
				rows = rows.clone()
				directory = rows.unique
			}
			if step%89 == 0 && rows.count > 1 {
				rows.rewind(rows.count - 1)
			}
		}
		if rows.unique != directory {
			continue // dropped, and built anew next time
		}
		kept++
		value := fmt.Appendf(nil, `{"a":%d}`, rng.Intn(1000))
		want := false
		entries := 0
		for _, row := range rows.all {
			entries++
			want = want || string(row) == string(value)
		}
		got, err := directory.holder(&rows, 0, value, -1)
		if err != nil {
			t.Fatal(err)
		}
		if (got >= 0) != want || directory.tables[0].count != entries {
			t.Fatalf("step %d: holder of %s = %d, want found %v; %d entries for %d rows", step, value, got, want, directory.tables[0].count, entries)
		}
	}
	if kept < 10000 {
		t.Fatalf("the directory survived only %d of 20000 writes", kept)
	}
}

// TestMemoryUniqueKeyUpdates keeps one directory through many statements, on
// rows that were loaded as columns before the index existed.
func TestMemoryUniqueKeyUpdates(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	db.SetMaxOpenConns(1)
	insert := `INSERT INTO t (id, v) VALUES (0, 0)`
	for i := 1; i < 200; i++ {
		insert += fmt.Sprintf(`, (%d, %d)`, i, i)
	}
	for _, text := range []string{`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`, insert, `CREATE UNIQUE INDEX t_v ON t (v)`} {
		if _, err := db.Exec(text); err != nil {
			t.Fatal(err)
		}
	}
	model := make([]int, 200)
	for i := range model {
		model[i] = i
	}
	rng := rand.New(rand.NewSource(3))
	refused := 0
	for range 2000 {
		id, v := rng.Intn(200), rng.Intn(400)
		holder := slices.Index(model, v)
		_, err := db.Exec(fmt.Sprintf(`UPDATE t SET v = %d WHERE id = %d`, v, id))
		if holder >= 0 && holder != id {
			refused++
			if !errors.Is(err, ErrUniqueConstraint) {
				t.Fatalf("v = %d for id %d, held by %d: %v", v, id, holder, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		model[id] = v
	}
	if refused == 0 {
		t.Fatal("no update met a taken value")
	}
	for id, want := range model {
		var got int
		if err := db.QueryRow(fmt.Sprintf(`SELECT v FROM t WHERE id = %d`, id)).Scan(&got); err != nil || got != want {
			t.Fatalf("id %d: v = %d, %v, want %d", id, got, err, want)
		}
	}
}

// TestMemoryUniqueSurvivesRefusedInserts mixes inserts of several rows, some
// refused at their last row, with deletes and updates. A refused statement
// must leave neither its rows nor their values behind.
func TestMemoryUniqueSurvivesRefusedInserts(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER UNIQUE)`); err != nil {
		t.Fatal(err)
	}
	model := map[int]int{}
	taken := func(rows map[int]int, id, v int) bool {
		if _, ok := rows[id]; ok {
			return true
		}
		for _, held := range rows {
			if held == v {
				return true
			}
		}
		return false
	}
	rng := rand.New(rand.NewSource(4))
	refused, accepted := 0, 0
	for range 3000 {
		if rng.Intn(3) == 0 {
			id := rng.Intn(60)
			if _, err := db.Exec(fmt.Sprintf(`DELETE FROM t WHERE id = %d`, id)); err != nil {
				t.Fatal(err)
			}
			delete(model, id)
			continue
		}
		after, values, want := maps.Clone(model), []string{}, true
		for range 1 + rng.Intn(3) {
			id, v := rng.Intn(60), rng.Intn(80)
			values = append(values, fmt.Sprintf("(%d, %d)", id, v))
			if want = want && !taken(after, id, v); want {
				after[id] = v
			}
		}
		statement := `INSERT INTO t (id, v) VALUES ` + strings.Join(values, ", ")
		_, err := db.Exec(statement)
		if (err == nil) != want {
			t.Fatalf("%s: %v, want accepted %v", statement, err, want)
		}
		if want {
			accepted++
			model = after
		} else {
			refused++
		}
	}
	if refused < 100 || accepted < 100 {
		t.Fatalf("refused %d and accepted %d inserts: the test covers too little", refused, accepted)
	}
	var count, sum, wantSum int
	for _, v := range model {
		wantSum += v
	}
	if err := db.QueryRow(`SELECT count(*), coalesce(sum(v), 0) FROM t`).Scan(&count, &sum); err != nil || count != len(model) || sum != wantSum {
		t.Fatalf("%d rows with sum %d, %v; want %d with sum %d", count, sum, err, len(model), wantSum)
	}
}
