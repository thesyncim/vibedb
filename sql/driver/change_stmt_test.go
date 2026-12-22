package driver

import (
	stdsql "database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
)

// changeCases ran on PostgreSQL 16.16 with the rows stored in key order. want
// is the number of rows, the parents and their children; an error leaves
// everything as it was.
var changeCases = []struct {
	statement, want string
	refused         error
}{
	{`UPDATE cp SET v = 3, n = 100 WHERE id = 1`, "", ErrCheckViolation},
	{`UPDATE cp SET v = 7, n = CASE id WHEN 3 THEN 100 ELSE n END`, "", ErrUniqueConstraint},
	{`UPDATE cp SET v = CASE id WHEN 1 THEN 2 ELSE v END, n = CASE id WHEN 2 THEN NULL ELSE n END`, "", ErrUniqueConstraint},
	{`UPDATE cp SET v = CASE id WHEN 2 THEN 3 ELSE v END, n = CASE id WHEN 1 THEN 100 ELSE n END`, "", ErrCheckViolation},
	{`UPDATE cp SET id = id - 1, n = DEFAULT`, "3 0,1,7,14 1,2,7,14 2,3,7,14 | 11,0 12,1 13,2", nil},
	{`UPDATE cp SET id = id + 1`, "", ErrDuplicatePrimaryKey},
	{`UPDATE cp SET id = id + 10, n = n + 1 WHERE n <> 2`, "2 2,2,2,4 11,1,2,4 13,3,4,8 | 11,11 12,2 13,13", nil},
	{`DELETE FROM cp WHERE n >= 2`, "2 1,1,1,2 | 11,1 12,- 13,-", nil},
	{`DELETE FROM cp WHERE id IN (3, 1, 9)`, "2 2,2,2,4 | 11,- 12,2 13,-", nil},
	{`UPDATE cp SET n = 5 WHERE id = 9`, "0 1,1,1,2 2,2,2,4 3,3,3,6 | 11,1 12,2 13,3", nil},
}

type querier interface {
	Query(string, ...any) (*stdsql.Rows, error)
}

// tableText prints a query's rows, columns joined by commas and NULL as "-".
func tableText(t *testing.T, q querier, query string, columns int) string {
	t.Helper()
	rows, err := q.Query(query)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	values, into := make([]stdsql.NullInt64, columns), make([]any, columns)
	for i := range values {
		into[i] = &values[i]
	}
	var out []string
	for rows.Next() {
		if err := rows.Scan(into...); err != nil {
			t.Fatal(err)
		}
		cells := make([]string, columns)
		for i, value := range values {
			if cells[i] = "-"; value.Valid {
				cells[i] = fmt.Sprint(value.Int64)
			}
		}
		out = append(out, strings.Join(cells, ","))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(out, " ")
}

func TestTransactionChangesRowsInKeyOrder(t *testing.T) {
	const before = "1,1,1,2 2,2,2,4 3,3,3,6 | 11,1 12,2 13,3"
	for _, test := range changeCases {
		t.Run(test.statement, func(t *testing.T) {
			db := openParityDB(t, "file")
			parityExec(t, db,
				`CREATE TABLE cp (id INTEGER PRIMARY KEY, v INTEGER UNIQUE, n INTEGER NOT NULL DEFAULT 7 CHECK (n < 100), d INTEGER GENERATED ALWAYS AS (n * 2) STORED)`,
				`CREATE TABLE cc (id INTEGER PRIMARY KEY, p INTEGER REFERENCES cp (id) ON UPDATE CASCADE ON DELETE SET NULL)`,
				// Out of key order, so only the engine can sort them.
				`INSERT INTO cp (id, v, n) VALUES (3,3,3), (1,1,1), (2,2,2)`,
				`INSERT INTO cc (id, p) VALUES (11,1), (12,2), (13,3)`,
			)
			state := func(q querier) string {
				return tableText(t, q, `SELECT id, v, n, d FROM cp ORDER BY id`, 4) + " | " + tableText(t, q, `SELECT id, p FROM cc ORDER BY id`, 2)
			}
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			res, err := tx.Exec(test.statement)
			if test.refused != nil {
				if !errors.Is(err, test.refused) {
					t.Fatalf("error = %v, want %v", err, test.refused)
				}
				if err := tx.Rollback(); err != nil {
					t.Fatal(err)
				}
				if got := state(db); got != before {
					t.Fatalf("rows = %s, want %s", got, before)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			n, _ := res.RowsAffected()
			if got := fmt.Sprint(n, " ", state(tx)); got != test.want {
				t.Fatalf("in the transaction: %s, want %s", got, test.want)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if got := fmt.Sprint(n, " ", state(db)); got != test.want {
				t.Fatalf("after commit: %s, want %s", got, test.want)
			}
		})
	}
}

// RETURNING gives the old rows of a DELETE and the new rows of an UPDATE, in
// key order, over more than one batch.
func TestTransactionChangesReturnRowsInKeyOrder(t *testing.T) {
	db := openParityDB(t, "file")
	insert := []byte(`INSERT INTO t (id, v) VALUES (0, 0)`)
	for i := 1; i < 700; i++ {
		id := i * 577 % 700
		insert = fmt.Appendf(insert, `, (%d, %d)`, id, id)
	}
	parityExec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`, string(insert))
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var updated, deleted []string
	for i := range 700 {
		updated = append(updated, fmt.Sprintf("%d,%d", i, i+1))
		if i >= 100 {
			deleted = append(deleted, fmt.Sprintf("%d,%d", i, i+1))
		}
	}
	if got := tableText(t, tx, `UPDATE t SET v = v + 1 WHERE v >= 0 RETURNING id, v`, 2); got != strings.Join(updated, " ") {
		t.Fatalf("UPDATE returned %s", got)
	}
	if got := tableText(t, tx, `DELETE FROM t WHERE v > 100 RETURNING id, v`, 2); got != strings.Join(deleted, " ") {
		t.Fatalf("DELETE returned %s", got)
	}
	if got := tableText(t, tx, `SELECT count(*) FROM t`, 1); got != "100" {
		t.Fatalf("%s rows are left, want 100", got)
	}
}

// joinChangeCases ran on PostgreSQL 16.16 with the rows stored in key order.
// want is the number of rows and the table; empty means 23505.
var joinChangeCases = []struct{ statement, want string }{
	{`UPDATE jt SET v = js.v FROM js WHERE js.t = jt.id`, "3 1,10,1 2,20,2 3,30,3"},
	{`UPDATE jt SET v = jt.v + 1 FROM js WHERE js.t = jt.id`, ""},
	{`UPDATE jt SET v = jt.v - 1, n = DEFAULT FROM js WHERE js.t = jt.id`, "3 1,0,7 2,1,7 3,2,7"},
	{`UPDATE jt SET id = js.v FROM js WHERE js.t = jt.id AND js.v > 10`, "2 1,1,1 20,2,2 30,3,3"},
	{`UPDATE jt SET n = 9 FROM js WHERE jt.id = 1`, "1 1,1,9 2,2,2 3,3,3"},
	{`DELETE FROM jt USING js WHERE js.v > jt.id * 10 - 5 AND jt.id < 3`, "2 3,3,3"},
	{`DELETE FROM jt USING js WHERE js.t = jt.id AND js.v = 20`, "1 1,1,1 3,3,3"},
	{`DELETE FROM jt WHERE id IN (SELECT t FROM js WHERE v >= 20)`, "2 1,1,1"},
	{`UPDATE jt SET v = v - 1 WHERE EXISTS (SELECT 1 FROM js WHERE js.t = jt.id)`, "3 1,0,1 2,1,2 3,2,3"},
}

func TestTransactionChangesJoinedRowsInKeyOrder(t *testing.T) {
	const table = `SELECT id, v, n FROM jt ORDER BY id`
	for _, test := range joinChangeCases {
		t.Run(test.statement, func(t *testing.T) {
			db := openParityDB(t, "file")
			parityExec(t, db,
				`CREATE TABLE jt (id INTEGER PRIMARY KEY, v INTEGER UNIQUE, n INTEGER DEFAULT 7)`,
				`CREATE TABLE js (id INTEGER PRIMARY KEY, t INTEGER, v INTEGER)`,
				`INSERT INTO jt (id, v, n) VALUES (3,3,3), (1,1,1), (2,2,2)`,
				// The join meets the target rows in reverse key order.
				`INSERT INTO js (id, t, v) VALUES (30,1,10), (20,2,20), (10,3,30)`,
			)
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			res, err := tx.Exec(test.statement)
			if test.want == "" {
				if !errors.Is(err, ErrUniqueConstraint) {
					t.Fatalf("error = %v, want %v", err, ErrUniqueConstraint)
				}
				if got := tableText(t, tx, table, 3); got != "1,1,1 2,2,2 3,3,3" {
					t.Fatalf("a refused statement left %s", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			n, _ := res.RowsAffected()
			if got := fmt.Sprint(n, " ", tableText(t, tx, table, 3)); got != test.want {
				t.Fatalf("got %s, want %s", got, test.want)
			}
		})
	}
}

// RETURNING pairs each changed row with its own join partner, in key order.
func TestTransactionJoinReturningKeepsPartners(t *testing.T) {
	db := openParityDB(t, "file")
	parityExec(t, db,
		`CREATE TABLE jt (id INTEGER PRIMARY KEY, v INTEGER)`,
		`CREATE TABLE js (id INTEGER PRIMARY KEY, t INTEGER)`,
		`INSERT INTO jt (id, v) VALUES (3,3), (1,1), (2,2)`,
		`INSERT INTO js (id, t) VALUES (30,1), (20,2), (10,3)`,
	)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if got := tableText(t, tx, `UPDATE jt SET v = js.id FROM js WHERE js.t = jt.id RETURNING jt.id, jt.v, js.id`, 3); got != "1,30,30 2,20,20 3,10,10" {
		t.Fatalf("UPDATE returned %s", got)
	}
}

// A join-selected statement outside a transaction moves the children of its
// rows, whether or not it was prepared first. Read from PostgreSQL 16.16.
func TestJoinedChangesReachReferencingRows(t *testing.T) {
	for _, engine := range []string{"file", "memory"} {
		for _, prepared := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/prepared=%v", engine, prepared), func(t *testing.T) {
				db := openParityDB(t, engine)
				parityExec(t, db,
					`CREATE TABLE jp (id INTEGER PRIMARY KEY)`,
					`CREATE TABLE jc (id INTEGER PRIMARY KEY, p INTEGER REFERENCES jp(id) ON UPDATE CASCADE ON DELETE CASCADE)`,
					`INSERT INTO jp (id) VALUES (1), (2), (3)`,
					`INSERT INTO jc (id, p) VALUES (10,1), (20,2), (30,3)`,
				)
				for _, step := range []struct{ statement, parents, children string }{
					{`UPDATE jp t SET id = s.n FROM (VALUES (2, 7)) AS s(id, n) WHERE t.id = s.id`, "1 3 7", "10,1 20,7 30,3"},
					{`DELETE FROM jp t USING (VALUES (7)) AS s(id) WHERE t.id = s.id`, "1 3", "10,1 30,3"},
				} {
					if prepared {
						statement, err := db.Prepare(step.statement)
						if err != nil {
							t.Fatal(err)
						}
						defer statement.Close()
						if _, err := statement.Exec(); err != nil {
							t.Fatalf("%s: %v", step.statement, err)
						}
					} else {
						parityExec(t, db, step.statement)
					}
					if got := tableText(t, db, `SELECT id FROM jp ORDER BY id`, 1); got != step.parents {
						t.Fatalf("%s: parents %s, want %s", step.statement, got, step.parents)
					}
					if got := tableText(t, db, `SELECT id, p FROM jc ORDER BY id`, 2); got != step.children {
						t.Fatalf("%s: children %s, want %s", step.statement, got, step.children)
					}
				}
			})
		}
	}
}

// A transaction that looks unique values up in a directory of its writes
// answers as one that reads every row it wrote.
func TestTransactionUniqueDirectory(t *testing.T) {
	defer func(rows int) { uniqueDirectoryRows = rows }(uniqueDirectoryRows)
	const seeds = 12
	run := func(seed uint64, rows int) []string {
		uniqueDirectoryRows = rows
		db := openParityDB(t, "file")
		parityExec(t, db, `CREATE TABLE d (id INTEGER PRIMARY KEY, v INTEGER UNIQUE, w INTEGER, UNIQUE (w, v))`,
			`INSERT INTO d (id, v, w) VALUES (1,1,1), (2,2,2), (3,3,3), (4,4,4)`)
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		rng := rand.New(rand.NewPCG(seed, 1))
		n := func() int { return rng.IntN(16) }
		log, saved := []string{}, false
		for range 80 {
			var text string
			switch kind := rng.IntN(12); {
			case kind < 3:
				text = fmt.Sprintf(`INSERT INTO d (id, v, w) VALUES (%d, %d, %d), (%d, %d, 1)`, n(), n(), n(), n(), n())
			case kind < 6:
				text = fmt.Sprintf(`UPDATE d SET v = %d WHERE id = %d`, n(), n())
			case kind == 6:
				text = fmt.Sprintf(`UPDATE d SET v = v - 1 WHERE id > %d`, n())
			case kind == 7:
				text = fmt.Sprintf(`UPDATE d SET v = NULL WHERE id = %d`, n())
			case kind == 8:
				text = fmt.Sprintf(`UPDATE d SET id = %d WHERE id = %d`, n(), n())
			case kind == 9:
				text = fmt.Sprintf(`DELETE FROM d WHERE v = %d`, n())
			case kind == 10 || !saved:
				text, saved = `SAVEPOINT s`, true
			default:
				text = `ROLLBACK TO SAVEPOINT s`
			}
			_, err := tx.Exec(text)
			log = append(log, fmt.Sprintf("%s: %v | %s", text, err, tableText(t, tx, `SELECT id, v, w FROM d ORDER BY id`, 3)))
		}
		return log
	}
	refused := 0
	for seed := range uint64(seeds) {
		want, got := run(seed, 1<<30), run(seed, 1)
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("seed %d, statement %d:\n got %s\nwant %s", seed, i, got[i], want[i])
			}
			if strings.Contains(want[i], "already claimed") {
				refused++
			}
		}
	}
	if refused < 2*seeds {
		t.Fatalf("only %d statements broke a unique index", refused)
	}
}
