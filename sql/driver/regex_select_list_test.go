package driver

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func nullBoolText(b sql.NullBool) string {
	if !b.Valid {
		return "NULL"
	}
	if b.Bool {
		return "t"
	}
	return "f"
}

// TestRegexAndSimilarToInSelectList pins PostgreSQL's results for ~, ~*, !~,
// !~* and [NOT] SIMILAR TO as select-list values and as WHERE predicates,
// including NULL propagation, run-time patterns and the default escape.
func TestRegexAndSimilarToInSelectList(t *testing.T) {
	openBothCatalogs(t, func(t *testing.T, db *sql.DB) {
		for _, q := range []string{
			`CREATE TABLE rx (id INT PRIMARY KEY, grp TEXT, pat TEXT)`,
			`INSERT INTO rx (id, grp, pat) VALUES (1, 'x', 'x%'), (2, 'xy', 'y%'), (3, 'y', '(x|y)'), (4, NULL, 'x')`,
		} {
			if _, err := db.Exec(q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
		rows, err := db.Query(`SELECT id, grp ~ 'x', grp !~ 'x', grp ~* 'X', grp !~* 'X',
			grp SIMILAR TO 'x%', grp NOT SIMILAR TO 'x', grp SIMILAR TO pat
			FROM rx ORDER BY id`)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for rows.Next() {
			var id int
			var b [7]sql.NullBool
			if err := rows.Scan(&id, &b[0], &b[1], &b[2], &b[3], &b[4], &b[5], &b[6]); err != nil {
				t.Fatal(err)
			}
			cells := []string{fmt.Sprint(id)}
			for _, v := range b {
				cells = append(cells, nullBoolText(v))
			}
			got = append(got, strings.Join(cells, " "))
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		_ = rows.Close()
		want := []string{
			"1 t f t f t f t",
			"2 t f t f t t f",
			"3 f t f t f t t",
			"4 NULL NULL NULL NULL NULL NULL NULL",
		}
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Fatalf("select-list results:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}

		for _, tc := range []struct {
			query string
			args  []any
			want  string
		}{
			{`SELECT id FROM rx WHERE grp ~ 'x' AND grp NOT SIMILAR TO 'x' ORDER BY id`, nil, "2"},
			{`SELECT id FROM rx WHERE grp SIMILAR TO pat ORDER BY id`, nil, "1 3"},
			{`SELECT id FROM rx WHERE grp SIMILAR TO ? ORDER BY id`, []any{"x%"}, "1 2"},
			{`SELECT id FROM rx WHERE grp || 'z' SIMILAR TO '%yz' ORDER BY id`, nil, "2 3"},
		} {
			rows, err := db.Query(tc.query, tc.args...)
			if err != nil {
				t.Fatalf("%s: %v", tc.query, err)
			}
			var ids []string
			for rows.Next() {
				var id int
				if err := rows.Scan(&id); err != nil {
					t.Fatal(err)
				}
				ids = append(ids, fmt.Sprint(id))
			}
			_ = rows.Close()
			if g := strings.Join(ids, " "); g != tc.want {
				t.Errorf("%s = %q, want %q", tc.query, g, tc.want)
			}
		}

		for _, tc := range []struct {
			expr string
			want bool
		}{
			{`'abc' SIMILAR TO 'a(b|c)c'`, true},
			{`'abc' SIMILAR TO 'a(b|c)'`, false},
			{`'a%c' SIMILAR TO 'a\%c'`, true},
			{`'abc' SIMILAR TO 'a\%c'`, false},
			{`'a%c' SIMILAR TO 'a#%c' ESCAPE '#'`, true},
			{`'a\c' SIMILAR TO 'a\c' ESCAPE ''`, true},
			{`'a.c' SIMILAR TO 'a.c'`, true},
			{`'abc' SIMILAR TO 'a.c'`, false},
			{`'abc' SIMILAR TO 'a_c'`, true},
			{`'a]' SIMILAR TO '[]a]%'`, true},
			{`'a^' SIMILAR TO 'a^'`, true},
			{`'aaa' SIMILAR TO 'a{2,3}'`, true},
			{`'abc' ~ '^a.c$'`, true},
			{`'ABC' ~* 'b'`, true},
			{`'abc' !~ 'z'`, true},
		} {
			var got bool
			if err := db.QueryRow(`SELECT ` + tc.expr).Scan(&got); err != nil {
				t.Fatalf("SELECT %s: %v", tc.expr, err)
			}
			if got != tc.want {
				t.Errorf("SELECT %s = %v, want %v", tc.expr, got, tc.want)
			}
		}

		var b sql.NullBool
		err = db.QueryRow(`SELECT 'x' SIMILAR TO 'x' ESCAPE 'ab'`).Scan(&b)
		requireExtSQLState(t, err, "22025")
		err = db.QueryRow(`SELECT 'abc' SIMILAR TO 'a\"b\"c\"' `).Scan(&b)
		requireExtSQLState(t, err, "2200C")
	})
}

func TestSimilarToRegexMatchesPostgreSQL(t *testing.T) {
	// Expected strings are PostgreSQL 16's similar_to_escape output.
	for _, tc := range []struct {
		pattern, escape string
		hasEscape       bool
		want            string
	}{
		{`abc`, ``, false, `^(?:abc)$`},
		{`a%b_c`, ``, false, `^(?:a.*b.c)$`},
		{`a(b|c)`, ``, false, `^(?:a(?:b|c))$`},
		{`a.b^c$`, ``, false, `^(?:a\.b\^c\$)$`},
		{`a\%b`, ``, false, `^(?:a\%b)$`},
		{`a\b`, ``, true, `^(?:a\\b)$`},
		{`a#%b`, `#`, true, `^(?:a\%b)$`},
		{`[]%_]`, ``, false, `^(?:[]%_])$`},
		{`[^a]`, ``, false, `^(?:[^a])$`},
		{`a\"b\"c`, ``, false, `^(?:a){1,1}?(b){1,1}(?:c)$`},
	} {
		got, err := sqlast.SimilarToRegex(tc.pattern, tc.escape, tc.hasEscape)
		if err != nil || got != tc.want {
			t.Errorf("SimilarToRegex(%q, %q, %v) = %q, %v; want %q", tc.pattern, tc.escape, tc.hasEscape, got, err, tc.want)
		}
	}
}
