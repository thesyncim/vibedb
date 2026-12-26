package driver

import "testing"

// Text beside a number or a boolean takes its PostgreSQL 16 spelling.
func TestConcatOfTextAndOtherTypes(t *testing.T) {
	db := openTestDB(t)
	for _, statement := range []string{
		`CREATE TABLE cc (id INT PRIMARY KEY, i INT, b BIGINT, n NUMERIC(10,2), d DOUBLE PRECISION, f BOOLEAN, t TEXT)`,
		`INSERT INTO cc VALUES (1, 5, 9007199254740993, 1.5, 1e20, true, 'x'), (2, null, -1, 0.10, 0.1, false, null), (3, 7, 0, 12345678.90, 123456789.125, null, 'z')`,
		`UPDATE cc SET t = 'u' || id WHERE id = 2`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	for _, test := range [][2]string{
		{`SELECT 'a' || 1`, "a1"},
		{`SELECT 'a' || 1.50`, "a1.50"},
		{`SELECT true || 'a'`, "truea"},
		{`SELECT '1' || 2 + 3`, "15"},
		{`SELECT 'a' || 1e20::float8`, "a1e+20"},
		{`SELECT (d * 2)::text FROM cc WHERE id = 1`, "2e+20"},
		{`SELECT t || i || n || d || f FROM cc WHERE id = 1`, "x51.501e+20true"},
		{`SELECT b || t || '-' || i + 1 FROM cc WHERE id = 3`, "0z-8"},
		{`SELECT t || '' FROM cc WHERE id = 2`, "u2"},
		{`SELECT coalesce(t || i, 'none') FROM cc WHERE id = 2`, "none"},
		{`SELECT count(*) || ' rows ' || max(i) FROM cc`, "3 rows 7"},
		{`SELECT string_agg(t || id, ',' ORDER BY id) FROM cc`, "x1,u22,z3"},
		{`SELECT 'g' || i % 2 FROM cc WHERE 'v' || i = 'v7' GROUP BY 'g' || i % 2`, "g1"},
	} {
		var got string
		if err := db.QueryRow(test[0]).Scan(&got); err != nil || got != test[1] {
			t.Errorf("%s: got %q, want %q, %v", test[0], got, test[1], err)
		}
	}
	for _, statement := range []string{`SELECT 1 || 2`, `SELECT i || b FROM cc`} {
		var got string
		if err := db.QueryRow(statement).Scan(&got); err == nil {
			t.Errorf("%s gave %q", statement, got)
		}
	}
}
