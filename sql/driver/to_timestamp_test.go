package driver

import (
	stdsql "database/sql"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestDatabaseSQLToTimestampFromEpochSeconds(t *testing.T) {
	db := openTestDB(t)
	for _, statement := range []string{
		`CREATE TABLE leases (
			name text NOT NULL,
			held_until timestamp with time zone DEFAULT to_timestamp((0)::double precision) NOT NULL,
			beat double precision,
			PRIMARY KEY (name)
		)`,
		`INSERT INTO leases (name, beat) VALUES ('a', 1700000000.5)`,
		`INSERT INTO leases (name, held_until) VALUES ('b', to_timestamp(1.5))`,
		`INSERT INTO leases (name) VALUES ('c')`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}

	rows, err := db.Query(`SELECT name, held_until, to_timestamp(beat) FROM leases ORDER BY name`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	type row struct {
		name, heldUntil string
		fromBeat        stdsql.NullString
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.name, &r.heldUntil, &r.fromBeat); err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := []row{
		{"a", "1970-01-01T00:00:00Z", stdsql.NullString{String: "2023-11-14T22:13:20.5Z", Valid: true}},
		{"b", "1970-01-01T00:00:01.5Z", stdsql.NullString{}},
		{"c", "1970-01-01T00:00:00Z", stdsql.NullString{}},
	}
	if len(got) != len(want) {
		t.Fatalf("rows = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d = %+v, want %+v", i, got[i], want[i])
		}
	}

	for _, statement := range []string{
		`SELECT to_timestamp(253402300800) FROM leases`,
		`SELECT to_timestamp(-62135596801) FROM leases`,
	} {
		var s string
		if err := db.QueryRow(statement).Scan(&s); !errors.Is(err, query.ErrScalarNumericRange) {
			t.Errorf("%s = %q, %v; want a range error", statement, s, err)
		}
	}
	var s string
	if err := db.QueryRow(`SELECT to_timestamp('2024', 'YYYY') FROM leases`).Scan(&s); !errors.Is(err, query.ErrScalarType) {
		t.Errorf("two-argument to_timestamp = %q, %v; want an unsupported-form error", s, err)
	}
}
