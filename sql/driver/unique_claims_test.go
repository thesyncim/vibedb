package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math/rand"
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
		for name, base := range map[string]uniqueBase{"writes": {writes: &state.writes}, "memory": {rows: &memory}} {
			got, err := checkUniqueChanges(context.Background(), indexes, base, changes)
			if got != want || (err != nil) != (want < len(changes)) {
				t.Fatalf("%s: stopped at %d (%v), want %d for %+v", name, got, err, want, changes)
			}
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
