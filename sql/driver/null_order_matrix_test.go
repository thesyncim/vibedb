package driver

import (
	"cmp"
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// nullOrderRow is one row of the NULL order tests; nil is NULL.
type nullOrderRow struct {
	id   int
	a, b *int
}

type nullOrderKey struct {
	column     string
	desc       bool
	nulls      string
	value      func(nullOrderRow) *int
	nullsFirst bool
}

func nullOrderKeys(column string, value func(nullOrderRow) *int) []nullOrderKey {
	var keys []nullOrderKey
	for _, desc := range []bool{false, true} {
		for _, nulls := range []string{"", " NULLS FIRST", " NULLS LAST"} {
			keys = append(keys, nullOrderKey{column, desc, nulls, value,
				nulls == " NULLS FIRST" || nulls == "" && desc})
		}
	}
	return keys
}

func (k nullOrderKey) String() string {
	if k.desc {
		return k.column + " DESC" + k.nulls
	}
	return k.column + k.nulls
}

func (k nullOrderKey) compare(x, y nullOrderRow) int {
	a, b := k.value(x), k.value(y)
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil || b == nil:
		if (a == nil) == k.nullsFirst {
			return -1
		}
		return 1
	case k.desc:
		return cmp.Compare(*b, *a)
	}
	return cmp.Compare(*a, *b)
}

// TestNullOrderMatchesPostgres sorts two nullable keys in every direction.
// Memory and file tables, with and without an index on the first key, must
// put NULL where PostgreSQL does, also when LIMIT keeps only a few rows.
func TestNullOrderMatchesPostgres(t *testing.T) {
	rows := make([]nullOrderRow, 600)
	for i := range rows {
		rows[i].id = i
		if i%3 != 0 {
			a := i * 7 % 23
			rows[i].a = &a
		}
		if i%5 != 0 {
			b := i*11%31 - 15
			rows[i].b = &b
		}
	}
	for _, mode := range []struct{ name, dsn string }{{"memory", ":memory:"}, {"file", filepath.Join(t.TempDir(), "nulls.vdb")}} {
		t.Run(mode.name, func(t *testing.T) {
			db, err := sql.Open("vibedb", mode.dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			for _, table := range []string{"plain", "indexed"} {
				nullOrderExec(t, db, `CREATE TABLE `+table+` (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)`)
				for _, row := range rows {
					if _, err := db.Exec(`INSERT INTO `+table+` (id, a, b) VALUES (?, ?, ?)`, row.id, nullOrderArg(row.a), nullOrderArg(row.b)); err != nil {
						t.Fatal(err)
					}
				}
			}
			nullOrderExec(t, db, `CREATE INDEX indexed_a ON indexed (a)`)
			nullOrderExec(t, db, `CREATE INDEX indexed_ab ON indexed (a, b)`)
			value := func(r nullOrderRow) *int { return r.a }
			for _, first := range nullOrderKeys("a", value) {
				for _, second := range nullOrderKeys("b", func(r nullOrderRow) *int { return r.b }) {
					want := slices.Clone(rows)
					slices.SortFunc(want, func(x, y nullOrderRow) int {
						return cmp.Or(first.compare(x, y), second.compare(x, y), cmp.Compare(x.id, y.id))
					})
					for _, table := range []string{"plain", "indexed"} {
						for _, tail := range []struct {
							sql           string
							offset, limit int
						}{{"", 0, len(rows)}, {" LIMIT 7", 0, 7}, {" LIMIT 9 OFFSET 195", 195, 9}, {" LIMIT 9 OFFSET 395", 395, 9}} {
							query := fmt.Sprintf(`SELECT id, a, b FROM %s ORDER BY %s, %s, id%s`, table, first, second, tail.sql)
							nullOrderExpect(t, db, query, want[tail.offset:][:tail.limit])
						}
					}
				}
			}
		})
	}
}

// TestNullOrderSingleKey sorts by one key and by one aggregate, where LIMIT
// queries take the typed column paths. Group 3 has only NULL values. The
// expected rows are PostgreSQL 16's.
func TestNullOrderSingleKey(t *testing.T) {
	for _, mode := range []struct{ name, dsn string }{{"memory", ":memory:"}, {"file", filepath.Join(t.TempDir(), "single.vdb")}} {
		t.Run(mode.name, func(t *testing.T) {
			db, err := sql.Open("vibedb", mode.dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			nullOrderExec(t, db, `CREATE TABLE s (id INTEGER PRIMARY KEY, g INTEGER, a INTEGER, f DOUBLE PRECISION)`)
			for id := 1; id <= 40; id++ {
				g, a, f := fmt.Sprint(id%5), fmt.Sprint(id), fmt.Sprint(float64(id)/2)
				if id%5 == 3 {
					a, f = "NULL", "NULL"
				}
				if id%5 == 4 {
					g = "NULL"
				}
				nullOrderExec(t, db, `INSERT INTO s (id, g, a, f) VALUES (`+fmt.Sprint(id)+`, `+g+`, `+a+`, `+f+`)`)
			}
			for _, tc := range []struct{ query, want string }{
				{`SELECT a FROM s ORDER BY a LIMIT 4`, "1 2 4 5"},
				{`SELECT a FROM s WHERE id > 20 ORDER BY a LIMIT 6`, "21 22 24 25 26 27"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(a) LIMIT 2`, "1 2"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(a) LIMIT 5`, "1 2 NULL 0 3"},
				{`SELECT a FROM s ORDER BY a DESC LIMIT 4`, "NULL NULL NULL NULL"},
				{`SELECT a FROM s WHERE id > 20 ORDER BY a DESC LIMIT 6`, "NULL NULL NULL NULL 40 39"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(a) DESC LIMIT 2`, "3 0"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(a) DESC LIMIT 5`, "3 0 NULL 2 1"},
				{`SELECT a FROM s ORDER BY a NULLS FIRST LIMIT 4`, "NULL NULL NULL NULL"},
				{`SELECT a FROM s WHERE id > 20 ORDER BY a NULLS FIRST LIMIT 6`, "NULL NULL NULL NULL 21 22"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(a) NULLS FIRST LIMIT 2`, "3 1"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(a) NULLS FIRST LIMIT 5`, "3 1 2 NULL 0"},
				{`SELECT a FROM s ORDER BY a DESC NULLS LAST LIMIT 4`, "40 39 37 36"},
				{`SELECT a FROM s WHERE id > 20 ORDER BY a DESC NULLS LAST LIMIT 6`, "40 39 37 36 35 34"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(a) DESC NULLS LAST LIMIT 2`, "0 NULL"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(a) DESC NULLS LAST LIMIT 5`, "0 NULL 2 1 3"},
				{`SELECT f FROM s ORDER BY f LIMIT 4`, "0.5 1 2 2.5"},
				{`SELECT f FROM s WHERE id > 20 ORDER BY f LIMIT 6`, "10.5 11 12 12.5 13 13.5"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(f) LIMIT 2`, "1 2"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(f) LIMIT 5`, "1 2 NULL 0 3"},
				{`SELECT f FROM s ORDER BY f DESC LIMIT 4`, "NULL NULL NULL NULL"},
				{`SELECT f FROM s WHERE id > 20 ORDER BY f DESC LIMIT 6`, "NULL NULL NULL NULL 20 19.5"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(f) DESC LIMIT 2`, "3 0"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(f) DESC LIMIT 5`, "3 0 NULL 2 1"},
				{`SELECT f FROM s ORDER BY f NULLS FIRST LIMIT 4`, "NULL NULL NULL NULL"},
				{`SELECT f FROM s WHERE id > 20 ORDER BY f NULLS FIRST LIMIT 6`, "NULL NULL NULL NULL 10.5 11"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(f) NULLS FIRST LIMIT 2`, "3 1"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(f) NULLS FIRST LIMIT 5`, "3 1 2 NULL 0"},
				{`SELECT f FROM s ORDER BY f DESC NULLS LAST LIMIT 4`, "20 19.5 18.5 18"},
				{`SELECT f FROM s WHERE id > 20 ORDER BY f DESC NULLS LAST LIMIT 6`, "20 19.5 18.5 18 17.5 17"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(f) DESC NULLS LAST LIMIT 2`, "0 NULL"},
				{`SELECT g FROM s GROUP BY g ORDER BY SUM(f) DESC NULLS LAST LIMIT 5`, "0 NULL 2 1 3"},
				{`SELECT g FROM s GROUP BY g ORDER BY g LIMIT 3`, "0 1 2"},
				{`SELECT g FROM s GROUP BY g ORDER BY AVG(a) LIMIT 5`, "1 2 NULL 0 3"},
				{`SELECT g FROM s GROUP BY g ORDER BY g DESC LIMIT 3`, "NULL 3 2"},
				{`SELECT g FROM s GROUP BY g ORDER BY AVG(a) DESC LIMIT 5`, "3 0 NULL 2 1"},
				{`SELECT g FROM s GROUP BY g ORDER BY g NULLS FIRST LIMIT 3`, "NULL 0 1"},
				{`SELECT g FROM s GROUP BY g ORDER BY AVG(a) NULLS FIRST LIMIT 5`, "3 1 2 NULL 0"},
				{`SELECT g FROM s GROUP BY g ORDER BY g DESC NULLS LAST LIMIT 3`, "3 2 1"},
				{`SELECT g FROM s GROUP BY g ORDER BY AVG(a) DESC NULLS LAST LIMIT 5`, "0 NULL 2 1 3"},
			} {
				rows, err := db.Query(tc.query)
				if err != nil {
					t.Fatalf("%s: %v", tc.query, err)
				}
				var got []string
				for rows.Next() {
					var v sql.NullString
					if err := rows.Scan(&v); err != nil {
						t.Fatal(err)
					}
					if !v.Valid {
						v.String = "NULL"
					}
					got = append(got, v.String)
				}
				err = rows.Err()
				rows.Close()
				if text := strings.Join(got, " "); err != nil || text != tc.want {
					t.Errorf("%s = %s, want %s (%v)", tc.query, text, tc.want, err)
				}
			}
		})
	}
}

func nullOrderArg(v *int) any {
	if v == nil {
		return nil
	}
	return *v
}

func nullOrderExpect(t *testing.T, db *sql.DB, query string, want []nullOrderRow) {
	t.Helper()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	at := 0
	for rows.Next() {
		var id int
		var a, b sql.NullInt64
		if err := rows.Scan(&id, &a, &b); err != nil {
			t.Fatal(err)
		}
		if at == len(want) || id != want[at].id || a.Valid != (want[at].a != nil) || b.Valid != (want[at].b != nil) {
			t.Fatalf("%s: row %d is id %d", query, at, id)
		}
		at++
	}
	if err := rows.Err(); err != nil || at != len(want) {
		t.Fatalf("%s: %d rows, want %d (%v)", query, at, len(want), err)
	}
}

// TestVectorIndexKeepsNullOrder searches by similarity, where DESC puts the
// rows without a vector first. The index has no such rows.
func TestVectorIndexKeepsNullOrder(t *testing.T) {
	db := openTestDB(t)
	nullOrderExec(t, db, `CREATE EXTENSION vector`)
	nullOrderExec(t, db, `CREATE TABLE docs (id INTEGER PRIMARY KEY, embedding VECTOR(2))`)
	for i := range 40 {
		nullOrderExec(t, db, fmt.Sprintf(`INSERT INTO docs (id, embedding) VALUES (%d, '[1,%d]')`, i, i))
	}
	nullOrderExec(t, db, `INSERT INTO docs (id) VALUES (100), (101)`)
	nullOrderExec(t, db, `CREATE INDEX docs_e ON docs (embedding) USING hnsw WITH (metric = 'cosine')`)
	for _, tc := range []struct {
		order string
		want  string
	}{
		{`embedding <=> '[1,0]'`, "[0 1 2]"},
		{`(1 - (embedding <=> '[1,0]')) DESC, id`, "[100 101 0]"},
		{`(1 - (embedding <=> '[1,0]')) DESC NULLS LAST`, "[0 1 2]"},
	} {
		if got := nullOrderIDs(t, db, `SELECT id FROM docs ORDER BY `+tc.order+` LIMIT 3`); got != tc.want {
			t.Errorf("ORDER BY %s = %s, want %s", tc.order, got, tc.want)
		}
	}
}

// TestVectorIndexEndsWithNullVectors asks for more rows than the index holds.
func TestVectorIndexEndsWithNullVectors(t *testing.T) {
	db := openTestDB(t)
	nullOrderExec(t, db, `CREATE EXTENSION vector`)
	nullOrderExec(t, db, `CREATE TABLE docs (id INTEGER PRIMARY KEY, embedding VECTOR(2))`)
	nullOrderExec(t, db, `INSERT INTO docs (id, embedding) VALUES (1, '[1,2]'), (2, '[1,0]'), (3, NULL), (4, '[1,1]'), (5, NULL)`)
	nullOrderExec(t, db, `CREATE INDEX docs_e ON docs (embedding) USING hnsw WITH (metric = 'cosine')`)
	if got := nullOrderIDs(t, db, `SELECT id FROM docs ORDER BY embedding <=> '[1,0]', id LIMIT 5`); got != "[2 4 1 3 5]" {
		t.Errorf("got %s", got)
	}
}

// TestSparseIndexKeepsRowsWithoutHits searches with a limit above the number
// of matches. Rows with a zero product and rows without a vector follow them.
func TestSparseIndexKeepsRowsWithoutHits(t *testing.T) {
	db := openTestDB(t)
	nullOrderExec(t, db, `CREATE EXTENSION vector`)
	nullOrderExec(t, db, `CREATE TABLE docs (id INTEGER PRIMARY KEY, kind TEXT, v SPARSEVEC(8))`)
	nullOrderExec(t, db, `INSERT INTO docs (id, kind, v) VALUES (1, 'a', '{1:1}/8'), (2, 'a', '{2:1}/8'), (3, 'a', NULL), (4, 'b', '{1:9}/8'), (5, 'a', '{1:-1}/8')`)
	nullOrderExec(t, db, `CREATE INDEX docs_v ON docs USING sparse (v)`)
	for _, tc := range []struct{ tail, want string }{
		{`ORDER BY v <#> '{1:1}/8' LIMIT 5`, "[4 1 2 5 3]"},
		{`ORDER BY v <#> '{1:1}/8' LIMIT 3`, "[4 1 2]"},
		{`WHERE kind = 'a' ORDER BY v <#> '{1:1}/8' LIMIT 4`, "[1 2 5 3]"},
		{`WHERE kind = 'a' ORDER BY v <#> '{1:1}/8' LIMIT 1`, "[1]"},
		{`WHERE kind = 'a' ORDER BY v <#> '{1:1}/8' LIMIT 2`, "[1 2]"},
		{`ORDER BY v <#> '{1:1}/8' NULLS FIRST LIMIT 2`, "[3 4]"},
	} {
		if got := nullOrderIDs(t, db, `SELECT id FROM docs `+tc.tail); got != tc.want {
			t.Errorf("%s = %s, want %s", tc.tail, got, tc.want)
		}
	}
}

func nullOrderIDs(t *testing.T, db *sql.DB, query string) string {
	t.Helper()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	var ids []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprint(ids)
}

func nullOrderExec(t *testing.T, db *sql.DB, query string) {
	t.Helper()
	if _, err := db.Exec(query); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}
