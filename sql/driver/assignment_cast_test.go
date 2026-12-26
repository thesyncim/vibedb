package driver

import (
	"database/sql"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func assignmentCastMeta() *tableMeta {
	return &tableMeta{Schema: &schemaMeta{Fields: []schemaFieldMeta{
		{Path: "/id", SQLType: "INTEGER"},
		{Path: "/t", Types: uint16(store.SchemaString | store.SchemaNull)},
		{Path: "/b", Types: uint16(store.SchemaBool | store.SchemaNull)},
	}}}
}

// TestAssignmentCasts pins what a TEXT, VARCHAR(n) or BOOLEAN column stores for
// a value of another type, and which values have no assignment cast. Expected
// values come from PostgreSQL 16.
func TestAssignmentCasts(t *testing.T) {
	openBothCatalogs(t, func(t *testing.T, db *sql.DB) {
		mustExecFK(t, db, `CREATE TABLE co (id INT PRIMARY KEY, b BOOLEAN DEFAULT 'yes', t TEXT DEFAULT 'none',
			i INT, n NUMERIC(8,2), f DOUBLE PRECISION, v VARCHAR(4), ts TIMESTAMP)`)
		check := func(id int, wantB, wantT, wantV string) {
			t.Helper()
			var b, s, v sql.NullString
			if err := db.QueryRow(`SELECT b, t, v FROM co WHERE id = ?`, id).Scan(&b, &s, &v); err != nil {
				t.Fatal(err)
			}
			if b.String != wantB || s.String != wantT || v.String != wantV {
				t.Errorf("row %d = %q %q %q, want %q %q %q", id, b.String, s.String, v.String, wantB, wantT, wantV)
			}
		}
		mustExecFK(t, db, `INSERT INTO co (id, b, t, v) VALUES (1, 't', 5, 1234), (2, 'no', 1.50, true), (3, ' ON ', false, 'ab     ')`)
		check(1, "true", "5", "1234")
		check(2, "false", "1.50", "true")
		check(3, "true", "false", "ab  ")
		mustExecFK(t, db, `INSERT INTO co (id, t) VALUES (4, 1.5e3)`)
		check(4, "true", "1500", "")
		mustExecFK(t, db, `INSERT INTO co (id) VALUES (5)`)
		check(5, "true", "none", "")
		mustExecFK(t, db, `INSERT INTO co (id, b, t) VALUES (?, ?, ?)`, 6, "off", "plain")
		check(6, "false", "plain", "")
		mustExecFK(t, db, `UPDATE co SET b = 'f', t = id, v = 7 WHERE id = 1`)
		check(1, "false", "1", "7")
		mustExecFK(t, db, `UPDATE co SET t = b WHERE id = 1`)
		check(1, "false", "false", "7")
		mustExecFK(t, db, `INSERT INTO co (id, b) VALUES (1, 'y') ON CONFLICT (id) DO UPDATE SET b = 'y', t = 3`)
		check(1, "true", "3", "7")
		mustExecFK(t, db, `INSERT INTO co (id, t) SELECT 100 + id, id FROM co WHERE id = 2`)
		check(102, "true", "2", "")

		for _, c := range []struct{ sql, state string }{
			{`INSERT INTO co (id, b) VALUES (9, 'maybe')`, "22P02"},
			{`INSERT INTO co (id, b) VALUES (9, 1)`, "42804"},
			{`UPDATE co SET b = 1 WHERE id = 1`, "42804"},
			{`UPDATE co SET b = id WHERE id = 1`, "42804"},
			{`INSERT INTO co (id, i) VALUES (9, true)`, "42804"},
			{`INSERT INTO co (id, n) VALUES (9, true)`, "42804"},
			{`INSERT INTO co (id, f) VALUES (9, false)`, "42804"},
			{`INSERT INTO co (id, ts) VALUES (9, 5)`, "42804"},
			{`INSERT INTO co (id, v) VALUES (9, 12345)`, "22001"},
			{`INSERT INTO co (id, v) VALUES (9, false)`, "22001"},
		} {
			_, err := db.Exec(c.sql)
			var state interface{ SQLState() string }
			if !errors.As(err, &state) || state.SQLState() != c.state {
				t.Errorf("%s: %v, want SQLSTATE %s", c.sql, err, c.state)
			}
		}
		_, err := db.Exec(`INSERT INTO co (id, ts) VALUES (9, 5)`)
		if want := `column "ts" is of type timestamp without time zone but expression is of type integer`; err == nil || err.Error() != want {
			t.Errorf("error = %v, want %s", err, want)
		}
	})
}

// TestAssignmentCastInPlace pins the hot path: text in a TEXT column and a
// boolean in a BOOLEAN column are stored as written and allocate nothing.
func TestAssignmentCastInPlace(t *testing.T) {
	meta := assignmentCastMeta()
	doc := []byte(`{"id":7,"t":"hello","b":true}`)
	if allocs := testing.AllocsPerRun(100, func() {
		out, err := coerceTypedColumns(doc, meta, 1<<20)
		if err != nil || &out[0] != &doc[0] {
			t.Fatalf("coerce = %s, %v", out, err)
		}
	}); allocs != 0 {
		t.Fatalf("allocs = %v, want 0", allocs)
	}
	// A float8 value keeps float8's own spelling.
	out, err := coerceTypedColumns([]byte(`{"id":7,"t":1e+20,"b":"n"}`), meta, 1<<20)
	if err != nil || string(out) != `{"id":7,"t":"1e+20","b":false}` {
		t.Fatalf("assign = %s, %v", out, err)
	}
}

// TestClusterConstraintsAssignmentCasts covers the cluster write path.
func TestClusterConstraintsAssignmentCasts(t *testing.T) {
	c, err := CompileClusterTableConstraints(`CREATE TABLE co (id INT PRIMARY KEY, t TEXT, b BOOLEAN)`)
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.CoerceTypedColumns([]byte(`{"id":1,"t":5,"b":"t"}`), 1<<20)
	if err != nil || string(out) != `{"id":1,"t":"5","b":true}` {
		t.Fatalf("assign = %s, %v", out, err)
	}
	if _, err = c.CoerceTypedColumns([]byte(`{"id":1,"b":1}`), 1<<20); err == nil {
		t.Fatal("an integer was assigned to a boolean column")
	}
}
