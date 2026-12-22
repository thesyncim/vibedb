package driver

import (
	"database/sql"
	"errors"
	"strings"
	"testing"
)

// Typed columns run PostgreSQL's input function on every write and store the
// type's output spelling. Expected values come from PostgreSQL 18; vector
// errors follow pgvector.
func TestTypedColumnInputMatchesPostgreSQL(t *testing.T) {
	openBothCatalogs(t, func(t *testing.T, db *sql.DB) {
		mustExecFK(t, db, `CREATE TABLE typed (
			id INTEGER PRIMARY KEY, d DATE, tm TIME, tz TIME WITH TIME ZONE,
			iv INTERVAL, u UUID, b BYTEA, v VECTOR(3))`)

		mustExecFK(t, db, `INSERT INTO typed (id, d, tm, tz, iv, u, b, v) VALUES
			(1, 'January 5, 2024', '1:02 pm', '10:11:12.5 -08:30', '1 day 2 hours',
			 '{A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11}', 'abc', '[1, 2.5, 3]')`)
		mustExecFK(t, db, `INSERT INTO typed (id, d, tm, tz, iv, u, b, v) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			2, "20240105", "10:11:12.1234567", "10:11+02", "P1Y2M3DT4H5M6S",
			"A0EEBC999C0B4EF8BB6D6BB9BD380A11", `\x0A0B`, "[0.1,1234567,1e20]")
		mustExecFK(t, db, `INSERT INTO typed (id, d, iv) VALUES (3, 'infinity', '@ 1 day ago')`)
		mustExecFK(t, db, `UPDATE typed SET tm = '24:00', iv = '90 minutes' WHERE id = 3`)

		want := map[int][7]string{
			1: {"2024-01-05", "13:02:00", "10:11:12.5-08:30", "1 day 02:00:00",
				"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", `\x616263`, "[1,2.5,3]"},
			2: {"2024-01-05", "10:11:12.123457", "10:11:00+02", "1 year 2 mons 3 days 04:05:06",
				"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", `\x0a0b`, "[0.1,1.234567e+06,1e+20]"},
			3: {"infinity", "24:00:00", "", "01:30:00", "", "", ""},
		}
		rows, err := db.Query(`SELECT id, d, tm, tz, iv, u, b, v FROM typed ORDER BY id`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var id int
			var got [7]sql.NullString
			if err := rows.Scan(&id, &got[0], &got[1], &got[2], &got[3], &got[4], &got[5], &got[6]); err != nil {
				t.Fatal(err)
			}
			for i, g := range got {
				if g.String != want[id][i] {
					t.Errorf("row %d column %d = %q, want %q", id, i, g.String, want[id][i])
				}
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}

		rejects := []struct {
			sql   string
			args  []any
			state string
		}{
			{`INSERT INTO typed (id, d) VALUES (10, 'garbage')`, nil, "22007"},
			{`INSERT INTO typed (id, d) VALUES (10, ?)`, []any{"2024-13-01"}, "22008"},
			{`INSERT INTO typed (id, d) VALUES (10, '2024-02-30')`, nil, "22008"},
			{`INSERT INTO typed (id, tm) VALUES (10, '25:00')`, nil, "22008"},
			{`INSERT INTO typed (id, tm) VALUES (10, 'noon-ish')`, nil, "22007"},
			{`INSERT INTO typed (id, tz) VALUES (10, '10:11:12+16')`, nil, "22009"},
			{`INSERT INTO typed (id, iv) VALUES (10, '1 fortnight')`, nil, "22007"},
			{`INSERT INTO typed (id, iv) VALUES (10, '2147483648 days')`, nil, "22015"},
			{`INSERT INTO typed (id, u) VALUES (10, 'not-a-uuid')`, nil, "22P02"},
			{`INSERT INTO typed (id, b) VALUES (10, '\xzz')`, nil, "22023"},
			{`INSERT INTO typed (id, b) VALUES (10, '\x0')`, nil, "22023"},
			{`INSERT INTO typed (id, b) VALUES (10, 'a\q')`, nil, "22P02"},
			{`INSERT INTO typed (id, v) VALUES (10, '[1,2]')`, nil, "22000"},
			{`INSERT INTO typed (id, v) VALUES (10, '[1,2,3,4]')`, nil, "22000"},
			{`INSERT INTO typed (id, v) VALUES (10, ?)`, []any{"not a vector"}, "22P02"},
			{`INSERT INTO typed (id, v) VALUES (10, '[1,"x",3]')`, nil, "22P02"},
			{`INSERT INTO typed (id, v) VALUES (10, '[]')`, nil, "22000"},
			{`INSERT INTO typed (id, v) VALUES (10, '[1,NaN,3]')`, nil, "22P02"},
			{`INSERT INTO typed (id, v) VALUES (10, '[1,1e39,3]')`, nil, "22003"},
			{`UPDATE typed SET d = 'garbage' WHERE id = 1`, nil, "22007"},
			{`UPDATE typed SET v = 'nope' WHERE id = 1`, nil, "22P02"},
			{`INSERT INTO typed (id, u) SELECT 11, 'zzz'`, nil, "22P02"},
			{`INSERT INTO typed (id, d) VALUES (12, '2024-01-01'), (13, 'nope')`, nil, "22007"},
			{`INSERT INTO typed (id, d) VALUES (1, '2024-01-01') ON CONFLICT (id) DO UPDATE SET d = 'nope'`, nil, "22007"},
		}
		for _, tc := range rejects {
			_, err := db.Exec(tc.sql, tc.args...)
			var coded interface{ SQLState() string }
			if !errors.As(err, &coded) || coded.SQLState() != tc.state {
				t.Errorf("%s: err = %v, want SQLSTATE %s", tc.sql, err, tc.state)
			} else if !strings.Contains(err.Error(), "column") {
				t.Errorf("%s: error %q does not name the column", tc.sql, err)
			}
		}
		var n int
		if err := db.QueryRow(`SELECT count(*) FROM typed`).Scan(&n); err != nil || n != 3 {
			t.Fatalf("rows after rejected writes = %d, %v; want 3", n, err)
		}

		// Upserts, defaults and transactions take the same input functions.
		mustExecFK(t, db, `INSERT INTO typed (id, d) VALUES (1, '2024-01-01') ON CONFLICT (id) DO UPDATE SET d = 'Feb 2, 2024'`)
		mustExecFK(t, db, `CREATE TABLE stamped (id INTEGER PRIMARY KEY, d DATE DEFAULT current_date, iv INTERVAL DEFAULT '1 week')`)
		mustExecFK(t, db, `INSERT INTO stamped (id) VALUES (1)`)
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(`UPDATE typed SET iv = '1.5 hour ago' WHERE id = 2`); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(`UPDATE typed SET u = 'bad' WHERE id = 2`); err == nil {
			t.Fatal("transactional UPDATE accepted an invalid uuid")
		}
		_ = tx.Rollback()
		var d, iv, stampedIV string
		if err := db.QueryRow(`SELECT d FROM typed WHERE id = 1`).Scan(&d); err != nil || d != "2024-02-02" {
			t.Fatalf("upserted date = %q, %v", d, err)
		}
		if err := db.QueryRow(`SELECT iv FROM typed WHERE id = 2`).Scan(&iv); err != nil || iv != "1 year 2 mons 3 days 04:05:06" {
			t.Fatalf("interval after rollback = %q, %v", iv, err)
		}
		if err := db.QueryRow(`SELECT d, iv FROM stamped`).Scan(&d, &stampedIV); err != nil ||
			len(d) != 10 || stampedIV != "7 days" {
			t.Fatalf("defaults = %q, %q, %v", d, stampedIV, err)
		}
	})
}

// Infinite timestamps are stored, compared, sorted and computed with as in
// PostgreSQL 16.
func TestInfiniteTimestampsMatchPostgreSQL(t *testing.T) {
	db := openTestDB(t)
	for _, stmt := range []string{
		`CREATE TABLE spans (id INT PRIMARY KEY, a TIMESTAMP, b TIMESTAMPTZ)`,
		`CREATE INDEX spans_b ON spans (b)`,
		`INSERT INTO spans VALUES (1, 'infinity', ' Infinity '), (2, '2024-01-02 03:04:05', '9999-12-31 00:00:00+00'),
			(3, '-infinity', '-INFINITY'), (4, '0001-01-01 00:00:00', '0001-01-01 00:00:00+00'), (5, NULL, NULL)`,
		`UPDATE spans SET a = '+infinity' WHERE id = 1`,
	} {
		mustExecFK(t, db, stmt)
	}
	for query, want := range map[string]string{
		`SELECT string_agg(id::text, ',' ORDER BY a, id) FROM spans`:                               "3,4,2,1,5",
		`SELECT string_agg(id::text, ',' ORDER BY b DESC, id) FROM spans WHERE b IS NOT NULL`:      "1,2,4,3",
		`SELECT string_agg(id::text, ',' ORDER BY id) FROM spans WHERE b > '2020-01-01'`:           "1,2",
		`SELECT string_agg(id::text, ',' ORDER BY id) FROM spans WHERE b < TIMESTAMPTZ 'infinity'`: "2,3,4",
		`SELECT id::text FROM spans WHERE a = 'infinity'::timestamp`:                               "1",
		`SELECT id::text FROM spans WHERE b = '-infinity'`:                                         "3",
		`SELECT id::text FROM spans WHERE a = (SELECT max(a) FROM spans)`:                          "1",
		`SELECT (a + INTERVAL '1 day')::text FROM spans WHERE id = 1`:                              "infinity",
		`SELECT (b - INTERVAL '2 mons')::text FROM spans WHERE id = 3`:                             "-infinity",
		`SELECT date_trunc('day', a)::text FROM spans WHERE id = 3`:                                "-infinity",
	} {
		var got string
		if err := db.QueryRow(query).Scan(&got); err != nil || got != want {
			t.Errorf("%s = %q, %v; want %s", query, got, err, want)
		}
	}
	for _, query := range []string{
		`INSERT INTO spans (id, a) VALUES (6, 'inf')`,
		`UPDATE spans SET b = 'infinity x' WHERE id = 1`,
	} {
		if _, err := db.Exec(query); err == nil {
			t.Errorf("%s is accepted", query)
		}
	}
}
