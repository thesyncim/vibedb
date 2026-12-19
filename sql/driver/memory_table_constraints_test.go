package driver

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

// Expected outcomes were read from PostgreSQL running the same script.
func TestAlterTableAddUniqueMatchesFileCatalog(t *testing.T) {
	steps := []struct {
		q       string
		want    error
		refused bool
	}{
		{q: "CREATE TABLE u(id INTEGER PRIMARY KEY, v INTEGER, w INTEGER)"},
		{q: "INSERT INTO u VALUES (1, 1, 1), (2, 1, NULL), (3, 2, NULL)"},
		{q: "ALTER TABLE u ADD UNIQUE (v)", want: ErrUniqueConstraint},
		{q: "ALTER TABLE u ADD UNIQUE (w)"},
		{q: "INSERT INTO u VALUES (4, 3, NULL)"},
		{q: "INSERT INTO u VALUES (5, 4, 1)", want: ErrUniqueConstraint},
		{q: "ALTER TABLE u ADD CONSTRAINT u_w_key UNIQUE (v)", want: ErrIndexExists},
		{q: "ALTER TABLE u ADD UNIQUE (w)"},
		{q: "INSERT INTO u VALUES (6, 5, 1)", want: ErrUniqueConstraint},
		{q: "ALTER TABLE u ADD UNIQUE (nosuch)", want: query.ErrUndefinedColumn},
		{q: "CREATE TABLE j(id INTEGER PRIMARY KEY, profile JSONB)"},
		{q: "ALTER TABLE j ADD UNIQUE (profile.email)"},
		{q: `INSERT INTO j VALUES (1, '{"email":"a"}'), (2, '{"email":"a"}')`, want: ErrUniqueConstraint},
		{q: "ALTER TABLE j ADD UNIQUE (nosuch.email)", want: query.ErrUndefinedColumn},
	}
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			db := openParityDB(t, mode)
			for _, step := range steps {
				_, err := db.Exec(step.q)
				if step.want == nil && err != nil || step.want != nil && !errors.Is(err, step.want) {
					t.Fatalf("%s: got %v, want %v", step.q, err, step.want)
				}
			}
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec("ALTER TABLE u ADD CONSTRAINT u_v UNIQUE (v)"); !errors.Is(err, ErrUniqueConstraint) {
				t.Fatalf("unique constraint over duplicate rows in a transaction: %v", err)
			}
			_ = tx.Rollback()
			tx, err = db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			parityExec(t, tx, "DELETE FROM u WHERE id = 2", "ALTER TABLE u ADD CONSTRAINT u_v UNIQUE (v)")
			if _, err := tx.Exec("INSERT INTO u VALUES (7, 1, NULL)"); !errors.Is(err, ErrUniqueConstraint) {
				t.Fatalf("constraint added in the transaction was not enforced: %v", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			parityExec(t, db, "INSERT INTO u VALUES (7, 1, NULL)")

			// A transaction cannot rebuild a table's key or enforce an
			// exclusion, so it refuses both instead of ignoring them.
			tx, err = db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			for _, q := range []string{
				"ALTER TABLE u ADD PRIMARY KEY (v)",
				"ALTER TABLE u ADD CONSTRAINT u_ex EXCLUDE USING btree (w WITH =)",
			} {
				if _, err := tx.Exec(q); !isFeatureNotSupported(err) {
					t.Fatalf("%s in a transaction: got %v, want feature not supported", q, err)
				}
			}
			_ = tx.Rollback()
		})
	}
}

// A constraint a memory table cannot enforce is refused, never accepted and
// ignored.
func TestMemoryTableRefusesUnenforcedConstraints(t *testing.T) {
	db := openParityDB(t, "memory")
	parityExec(t, db,
		"CREATE TABLE k(id INTEGER PRIMARY KEY, x INTEGER)",
		"CREATE TABLE n(x INTEGER)",
	)
	for _, q := range []string{
		"CREATE TABLE e(id INTEGER PRIMARY KEY, x INTEGER, EXCLUDE USING btree (x WITH =))",
		"ALTER TABLE k ADD CONSTRAINT k_x EXCLUDE USING btree (x WITH =)",
		"ALTER TABLE k ADD PRIMARY KEY (x)",
		"ALTER TABLE n ADD PRIMARY KEY (x)",
	} {
		if _, err := db.Exec(q); !isFeatureNotSupported(err) {
			t.Fatalf("%s: got %v, want feature not supported", q, err)
		}
	}
}
