package driver

import (
	"database/sql"
	"errors"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func eachEmbeddedMode(t *testing.T, run func(*testing.T, *sql.DB)) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			db, _ := openFKTestDB(t)
			if mode == "memory" {
				db = OpenMemory()
				defer db.Close()
			}
			db.SetMaxOpenConns(1)
			run(t, db)
		})
	}
}

// A unique index that the engine can't enforce as declared is refused, however
// it is written, in and out of a transaction and before its name is looked up.
func TestUniqueIndexRuleIsRefusedWhenItCannotBeKept(t *testing.T) {
	eachEmbeddedMode(t, func(t *testing.T, db *sql.DB) {
		mustExecFK(t, db, `CREATE TABLE u (id INTEGER PRIMARY KEY, a INTEGER, email TEXT, live BOOLEAN)`)
		mustExecFK(t, db, `CREATE UNIQUE INDEX taken ON u (a)`)
		for _, q := range []string{
			`CREATE UNIQUE INDEX ON u ((a % 100))`,
			`CREATE UNIQUE INDEX x ON u (lower(email))`,
			`CREATE UNIQUE INDEX CONCURRENTLY x ON u (lower(email))`,
			`CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS taken ON u (lower(email))`,
			`CREATE UNIQUE INDEX x ON ONLY u USING btree (lower(email) DESC NULLS LAST)`,
			`CREATE UNIQUE INDEX x ON u (a, lower(email))`,
			`CREATE UNIQUE INDEX x ON u (lower(email), a)`,
			`CREATE UNIQUE INDEX x ON u ((email || 'x'))`,
			`CREATE UNIQUE INDEX x ON u (a) WHERE live`,
			`CREATE UNIQUE INDEX IF NOT EXISTS taken ON u (a) WHERE a > 0`,
			`CREATE UNIQUE INDEX x ON u (a) INCLUDE (email) WHERE live`,
			`CREATE UNIQUE INDEX x ON u USING gin (email)`,
			`CREATE UNIQUE INDEX x ON u USING gin (email gin_trgm_ops)`,
			`CREATE UNIQUE INDEX x ON u USING hnsw (email)`,
			`CREATE UNIQUE INDEX x ON u (email COLLATE "C")`,
			`CREATE UNIQUE INDEX x ON u (email) NULLS NOT DISTINCT`,
		} {
			var refused *sqlast.FeatureNotSupportedError
			if _, err := db.Exec(q); !errors.As(err, &refused) {
				t.Errorf("%s: %v, want a refusal", q, err)
			}
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(q); !errors.As(err, &refused) {
				t.Errorf("transaction: %s: %v, want a refusal", q, err)
			}
			tx.Rollback()
		}
		// A column in parentheses is a column, and these options keep the rule.
		mustExecFK(t, db, `CREATE UNIQUE INDEX plain ON u ((email)) NULLS DISTINCT`)
		mustExecFK(t, db, `CREATE UNIQUE INDEX options ON u (a DESC NULLS LAST, email) INCLUDE (live)`)
		mustExecFK(t, db, `INSERT INTO u (id, a, email) VALUES (1, 1, 'a@x'), (2, 2, NULL), (3, 3, NULL)`)
		if _, err := db.Exec(`INSERT INTO u (id, a, email) VALUES (4, 4, 'a@x')`); !errors.Is(err, ErrUniqueConstraint) {
			t.Errorf("duplicate: %v", err)
		}
		// The included column is no part of the key.
		mustExecFK(t, db, `CREATE TABLE inc (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)`)
		mustExecFK(t, db, `CREATE UNIQUE INDEX inc_a ON inc (a) INCLUDE (b)`)
		mustExecFK(t, db, `INSERT INTO inc (id, a, b) VALUES (1, 1, 1)`)
		if _, err := db.Exec(`INSERT INTO inc (id, a, b) VALUES (2, 1, 2)`); !errors.Is(err, ErrUniqueConstraint) {
			t.Errorf("duplicate key with another included value: %v", err)
		}
	})
}

// A stored generated column with a unique index keeps an expression unique.
func TestUniqueGeneratedColumnKeepsAnExpressionUnique(t *testing.T) {
	eachEmbeddedMode(t, func(t *testing.T, db *sql.DB) {
		mustExecFK(t, db, `CREATE TABLE u (id INTEGER PRIMARY KEY, email TEXT, email_key TEXT GENERATED ALWAYS AS (lower(email)) STORED)`)
		mustExecFK(t, db, `CREATE UNIQUE INDEX u_email ON u (email_key)`)
		mustExecFK(t, db, `INSERT INTO u (id, email) VALUES (1, 'A@x'), (2, NULL), (3, NULL)`)
		if _, err := db.Exec(`INSERT INTO u (id, email) VALUES (4, 'a@X')`); !errors.Is(err, ErrUniqueConstraint) {
			t.Errorf("duplicate insert: %v", err)
		}
		if _, err := db.Exec(`UPDATE u SET email = 'a@X' WHERE id = 2`); !errors.Is(err, ErrUniqueConstraint) {
			t.Errorf("duplicate update: %v", err)
		}
		if got := rowsText(t, db, `SELECT id, email FROM u ORDER BY id`); got != "1,A@x 2,NULL 3,NULL" {
			t.Errorf("rows: %s", got)
		}
	})
}

// A lookup index on an expression or with WHERE holds every row's column
// value, so no query may lose rows or gain any through it.
func TestLookupIndexOnAnExpressionOrConditionKeepsQueriesExact(t *testing.T) {
	eachEmbeddedMode(t, func(t *testing.T, db *sql.DB) {
		mustExecFK(t, db, `CREATE TABLE d (id INTEGER PRIMARY KEY, a INTEGER, s TEXT, live BOOLEAN)`)
		mustExecFK(t, db, `INSERT INTO d (id, a, s, live) VALUES (1, 5, 'Abc', true), (2, 105, 'abc', false), (3, 5, 'ABC', NULL), (4, NULL, NULL, true), (5, 6, 'xyz', true)`)
		queries := map[string]string{
			`SELECT id FROM d WHERE a % 100 = 5 ORDER BY id`:                              "1 2 3",
			`SELECT id FROM d WHERE a = 5 ORDER BY id`:                                    "1 3",
			`SELECT id FROM d WHERE a = 5 AND live ORDER BY id`:                           "1",
			`SELECT id FROM d WHERE a > 5 ORDER BY a, id`:                                 "5 2",
			`SELECT id FROM d WHERE lower(s) = 'abc' ORDER BY id`:                         "1 2 3",
			`SELECT id FROM d WHERE lower(s) = 'Abc' ORDER BY id`:                         "",
			`SELECT id FROM d WHERE s = 'abc' ORDER BY id`:                                "2",
			`SELECT id FROM d WHERE s LIKE 'Ab%' ORDER BY id`:                             "1",
			`SELECT id FROM d WHERE lower(s) LIKE '%bc' ORDER BY id`:                      "1 2 3",
			`SELECT count(*) FROM d WHERE a IS NULL`:                                      "1",
			`SELECT x.id, y.id FROM d x JOIN d y ON lower(x.s) = y.s ORDER BY x.id, y.id`: "1,2 2,2 3,2 5,5",
			`SELECT id FROM d WHERE lower(s) IN ('abc', 'xyz') ORDER BY id`:               "1 2 3 5",
			`SELECT max(a) FROM d WHERE NOT live`:                                         "105",
			`SELECT count(DISTINCT lower(s)), count(DISTINCT s) FROM d`:                   "2,4",
			`SELECT lower(s), count(*) FROM d WHERE a > 0 GROUP BY 1 ORDER BY 2`:          "xyz,1 abc,3",
		}
		check := func(when string) {
			t.Helper()
			for q, want := range queries {
				if got := rowsText(t, db, q); got != want {
					t.Errorf("%s: %s: %q, want %q", when, q, got, want)
				}
			}
		}
		check("without indexes")
		for _, q := range []string{
			`CREATE INDEX d_mod ON d ((a % 100))`,
			`CREATE INDEX d_lower ON d (lower(s))`,
			`CREATE INDEX d_live ON d (a) WHERE live`,
			`CREATE INDEX d_two ON d (a, lower(s) DESC) WHERE a > 5`,
		} {
			mustExecFK(t, db, q)
			check(q)
		}
		mustExecFK(t, db, `UPDATE d SET live = CASE WHEN live THEN false WHEN NOT live THEN true END, s = s WHERE id <> 3`)
		mustExecFK(t, db, `UPDATE d SET live = CASE WHEN live THEN false WHEN NOT live THEN true END WHERE id <> 3`)
		check("after updates")
	})
}
