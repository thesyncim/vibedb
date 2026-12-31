package driver

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

// jsonbInputCases pair written text with the stored value. The values equal
// PostgreSQL 16's apart from two known differences: PostgreSQL prints a space
// after ':' and ',', and puts shorter keys first ({"b": 1, "aa": 2}).
var jsonbInputCases = []struct{ in, want string }{
	{`{"bb": 1.0,  "a":1, "a":[1e2,-0,-0.0,1.50]}`, `{"a":[100,0,0.0,1.50],"bb":1.0}`},
	{`{"b":1,"aa":2}`, `{"aa":2,"b":1}`},
	{`[{"x":{"k":1,"k":2}},"\u0061",1E-2]`, `[{"x":{"k":2}},"a",0.01]`},
	{` {} `, `{}`},
}

var jsonbInputErrors = map[string]string{
	`{"a":`:          "22P02",
	`[1,`:            "22P02",
	`{"a":"\ud800"}`: "22P02",
	`{"a":"\u0000"}`: "22P05",
	`{"a":1e200000}`: "22003",
}

func wantSQLState(t *testing.T, in string, err error, code string) {
	t.Helper()
	var state interface{ SQLState() string }
	if !errors.As(err, &state) || state.SQLState() != code {
		t.Fatalf("%s: %v, want SQLSTATE %s", in, err, code)
	}
}

func TestJSONBInputNormalizes(t *testing.T) {
	for _, dsn := range []string{":memory:", filepath.Join(t.TempDir(), "db")} {
		db, err := sql.Open("vibedb", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		exec := func(q string, args ...any) {
			t.Helper()
			if _, err := db.Exec(q, args...); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
		exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, b JSONB, n INTEGER)`)
		for _, c := range jsonbInputCases {
			check := func(how string) {
				t.Helper()
				var got string
				if err := db.QueryRow(`SELECT b FROM t WHERE id = 1`).Scan(&got); err != nil {
					t.Fatal(err)
				}
				if got != c.want {
					t.Fatalf("%s %s: stored %s, want %s", how, c.in, got, c.want)
				}
			}
			exec(`DELETE FROM t`)
			exec(`INSERT INTO t (id, b) VALUES (1, '` + c.in + `')`)
			check("INSERT literal")
			exec(`UPDATE t SET n = 1 WHERE id = 1`)
			check("UPDATE of another column")
			exec(`UPDATE t SET b = '[]' WHERE id = 1`)
			exec(`UPDATE t SET b = $1 WHERE id = 1`, c.in)
			check("UPDATE parameter")
			exec(`UPDATE t SET b = '[]' WHERE id = 1`)
			exec(`INSERT INTO t (id, b) VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET b = excluded.b`, c.in)
			check("ON CONFLICT")
		}
		for in, code := range jsonbInputErrors {
			_, err := db.Exec(`INSERT INTO t (id, b) VALUES (9, $1)`, in)
			wantSQLState(t, in, err, code)
		}
	}
}

// TestJSONBInputCluster runs the same cases through the constraints the
// gateway applies to the rows it writes.
func TestJSONBInputCluster(t *testing.T) {
	c, err := CompileClusterTableConstraints(`CREATE TABLE t (id INTEGER PRIMARY KEY, b JSONB)`)
	if err != nil {
		t.Fatal(err)
	}
	row := func(in string) []byte {
		return append(append([]byte(`{"b":`), appendJSONStringBytes(nil, []byte(in))...), `,"id":1}`...)
	}
	for _, tc := range jsonbInputCases {
		want := `{"b":` + tc.want + `,"id":1}`
		got, err := c.CoerceJSONColumns(row(tc.in), 1<<20)
		if err != nil || string(got) != want {
			t.Fatalf("CoerceJSONColumns %s: %s %v, want %s", tc.in, got, err, want)
		}
		if got, err = c.ApplyGenerated(row(tc.in), 1<<20); err != nil || string(got) != want {
			t.Fatalf("ApplyGenerated %s: %s %v, want %s", tc.in, got, err, want)
		}
	}
	for in, code := range jsonbInputErrors {
		_, err := c.CoerceJSONColumns(row(in), 1<<20)
		wantSQLState(t, in, err, code)
	}
}

func TestJSONBInputGenerated(t *testing.T) {
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		`CREATE TABLE t (id INTEGER PRIMARY KEY, src JSON, b JSONB GENERATED ALWAYS AS (src) STORED)`,
		`INSERT INTO t (id, src) VALUES (1, '{"a":1e2,"a":2e2}')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	var got string
	if err := db.QueryRow(`SELECT b FROM t`).Scan(&got); err != nil || got != `{"a":200}` {
		t.Fatalf("generated JSONB column: %s %v", got, err)
	}
}

// A JSONB value already in stored form costs no allocation to check.
func TestJSONBInputZeroAllocs(t *testing.T) {
	c, err := CompileClusterTableConstraints(`CREATE TABLE t (id INTEGER PRIMARY KEY, b JSONB)`)
	if err != nil {
		t.Fatal(err)
	}
	doc := []byte(`{"b":{"service":"checkout","status":200,"tags":["a","b"],"took":1.25},"id":1}`)
	if !raceDetectorEnabled() {
		if n := testing.AllocsPerRun(200, func() {
			if _, err := c.CoerceJSONColumns(doc, 1<<20); err != nil {
				t.Fatal(err)
			}
		}); n != 0 {
			t.Fatalf("%v allocations for a normal value", n)
		}
	}
}

func BenchmarkJSONBInput(b *testing.B) {
	doc := []byte(`{"b":{"service":"checkout","status":200,"tags":["a","b"],"took":1.25},"id":1}`)
	for _, typ := range []string{"JSON", "JSONB"} {
		c, err := CompileClusterTableConstraints(`CREATE TABLE t (id INTEGER PRIMARY KEY, b ` + typ + `)`)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(typ, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := c.CoerceJSONColumns(doc, 1<<20); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
