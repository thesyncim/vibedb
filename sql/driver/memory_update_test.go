package driver

import (
	"errors"
	"fmt"
	"testing"
)

func TestMemoryChangesRowsInKeyOrder(t *testing.T) {
	const before = "1,1,1,2 2,2,2,4 3,3,3,6 | 11,1 12,2 13,3"
	for _, test := range changeCases {
		t.Run(test.statement, func(t *testing.T) {
			db := OpenMemory()
			defer db.Close()
			db.SetMaxOpenConns(1)
			parityExec(t, db,
				`CREATE TABLE cp (id INTEGER PRIMARY KEY, v INTEGER UNIQUE, n INTEGER NOT NULL DEFAULT 7 CHECK (n < 100), d INTEGER GENERATED ALWAYS AS (n * 2) STORED)`,
				`CREATE TABLE cc (id INTEGER PRIMARY KEY, p INTEGER REFERENCES cp (id) ON UPDATE CASCADE ON DELETE SET NULL)`,
				`INSERT INTO cp (id, v, n) VALUES (3,3,3), (1,1,1), (2,2,2)`,
				`INSERT INTO cc (id, p) VALUES (11,1), (12,2), (13,3)`,
			)
			state := func(q querier) string {
				return tableText(t, q, `SELECT id, v, n, d FROM cp ORDER BY id`, 4) + " | " + tableText(t, q, `SELECT id, p FROM cc ORDER BY id`, 2)
			}
			res, err := db.Exec(test.statement)
			if test.refused != nil {
				if !errors.Is(err, test.refused) {
					t.Fatalf("error = %v, want %v", err, test.refused)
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
			if got := fmt.Sprint(n, " ", state(db)); got != test.want {
				t.Fatalf("got %s, want %s", got, test.want)
			}
		})
	}
}

func TestMemoryChangesJoinedRowsInKeyOrder(t *testing.T) {
	const table = `SELECT id, v, n FROM jt ORDER BY id`
	for _, test := range joinChangeCases {
		t.Run(test.statement, func(t *testing.T) {
			db := OpenMemory()
			defer db.Close()
			db.SetMaxOpenConns(1)
			parityExec(t, db,
				`CREATE TABLE jt (id INTEGER PRIMARY KEY, v INTEGER UNIQUE, n INTEGER DEFAULT 7)`,
				`CREATE TABLE js (id INTEGER PRIMARY KEY, t INTEGER, v INTEGER)`,
				`INSERT INTO jt (id, v, n) VALUES (3,3,3), (1,1,1), (2,2,2)`,
				`INSERT INTO js (id, t, v) VALUES (30,1,10), (20,2,20), (10,3,30)`,
			)
			res, err := db.Exec(test.statement)
			if test.want == "" {
				if !errors.Is(err, ErrUniqueConstraint) {
					t.Fatalf("error = %v, want %v", err, ErrUniqueConstraint)
				}
				if got := tableText(t, db, table, 3); got != "1,1,1 2,2,2 3,3,3" {
					t.Fatalf("rows after error = %s", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			n, _ := res.RowsAffected()
			if got := fmt.Sprint(n, " ", tableText(t, db, table, 3)); got != test.want {
				t.Fatalf("got %s, want %s", got, test.want)
			}
		})
	}
}
