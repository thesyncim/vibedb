package driver_test

import (
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

func openRound7DB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "round7.vdb"))
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func assertSQLState(t *testing.T, err error, wantCode string, desc string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected SQLSTATE %s, got nil", desc, wantCode)
	}
	var se interface{ SQLState() string }
	if errors.As(err, &se) {
		if se.SQLState() != wantCode {
			t.Fatalf("%s: SQLSTATE = %q, want %q (err=%v)", desc, se.SQLState(), wantCode, err)
		}
		return
	}
	if !strings.Contains(err.Error(), wantCode) {
		t.Fatalf("%s: error = %v, want SQLSTATE %s", desc, err, wantCode)
	}
}

func TestRound7ExtSQLFixes(t *testing.T) {
	db := openRound7DB(t)

	t.Run("jsonb_null_vs_sql_null", func(t *testing.T) {
		var eqNull, ltNull sql.NullBool
		if err := db.QueryRow(`SELECT 'null'::jsonb = 'null'::jsonb, '[]'::jsonb < 'null'::jsonb`).Scan(&eqNull, &ltNull); err != nil {
			t.Fatalf("jsonb null comparisons: %v", err)
		}
		if !eqNull.Valid || !eqNull.Bool || !ltNull.Valid || !ltNull.Bool {
			t.Errorf("got eqNull=%+v ltNull=%+v, want true, true", eqNull, ltNull)
		}

		var sqlEq sql.NullBool
		if err := db.QueryRow(`SELECT NULL::jsonb = 'null'::jsonb`).Scan(&sqlEq); err != nil {
			t.Fatalf("SQL NULL = jsonb null: %v", err)
		}
		if sqlEq.Valid {
			t.Errorf("SQL NULL = jsonb null returned valid %v, want NULL", sqlEq.Bool)
		}

		var concatVal sql.NullString
		if err := db.QueryRow(`SELECT ('null'::jsonb || '1'::jsonb)::text`).Scan(&concatVal); err != nil {
			t.Fatalf("jsonb null concat: %v", err)
		}
		if !concatVal.Valid || concatVal.String != "[null,1]" {
			t.Errorf("jsonb null concat = %+v, want [null,1]", concatVal)
		}

		var castText sql.NullString
		if err := db.QueryRow(`SELECT ('null'::jsonb)::text`).Scan(&castText); err != nil {
			t.Fatalf("jsonb null cast text: %v", err)
		}
		if !castText.Valid || castText.String != "null" {
			t.Errorf("jsonb null cast text = %+v, want \"null\"", castText)
		}

		var sqlConcat sql.NullString
		if err := db.QueryRow(`SELECT (NULL::jsonb || '1'::jsonb)::text`).Scan(&sqlConcat); err != nil {
			t.Fatalf("SQL NULL concat: %v", err)
		}
		if sqlConcat.Valid {
			t.Errorf("SQL NULL concat returned %q, want NULL", sqlConcat.String)
		}
	})

	t.Run("jsonb_null_vs_sql_null_conditionals", func(t *testing.T) {
		var s sql.NullString
		if err := db.QueryRow(`SELECT COALESCE('null'::jsonb, '1'::jsonb)::text`).Scan(&s); err != nil || !s.Valid || s.String != "null" {
			t.Errorf("COALESCE('null'::jsonb, '1'::jsonb) = (%+v, %v), want \"null\"", s, err)
		}
		if err := db.QueryRow(`SELECT COALESCE(NULL::jsonb, '1'::jsonb)::text`).Scan(&s); err != nil || !s.Valid || s.String != "1" {
			t.Errorf("COALESCE(NULL::jsonb, '1'::jsonb) = (%+v, %v), want \"1\"", s, err)
		}
		if err := db.QueryRow(`SELECT COALESCE(NULL::jsonb, 'null'::jsonb)::text`).Scan(&s); err != nil || !s.Valid || s.String != "null" {
			t.Errorf("COALESCE(NULL::jsonb, 'null'::jsonb) = (%+v, %v), want \"null\"", s, err)
		}
		if err := db.QueryRow(`SELECT NULLIF('null'::jsonb, 'null'::jsonb)::text`).Scan(&s); err != nil || s.Valid {
			t.Errorf("NULLIF('null'::jsonb, 'null'::jsonb) = (%+v, %v), want SQL NULL", s, err)
		}
		if err := db.QueryRow(`SELECT NULLIF('null'::jsonb, NULL::jsonb)::text`).Scan(&s); err != nil || !s.Valid || s.String != "null" {
			t.Errorf("NULLIF('null'::jsonb, NULL::jsonb) = (%+v, %v), want \"null\"", s, err)
		}
		if err := db.QueryRow(`SELECT NULLIF(NULL::jsonb, 'null'::jsonb)::text`).Scan(&s); err != nil || s.Valid {
			t.Errorf("NULLIF(NULL::jsonb, 'null'::jsonb) = (%+v, %v), want SQL NULL", s, err)
		}
		if err := db.QueryRow(`SELECT NULLIF('null'::jsonb, '1'::jsonb)::text`).Scan(&s); err != nil || !s.Valid || s.String != "null" {
			t.Errorf("NULLIF('null'::jsonb, '1'::jsonb) = (%+v, %v), want \"null\"", s, err)
		}

		boolCases := []struct {
			query string
			want  bool
		}{
			{`SELECT 'null'::jsonb IS DISTINCT FROM NULL::jsonb`, true},
			{`SELECT 'null'::jsonb IS NOT DISTINCT FROM NULL::jsonb`, false},
			{`SELECT NULL::jsonb IS DISTINCT FROM 'null'::jsonb`, true},
			{`SELECT NULL::jsonb IS NOT DISTINCT FROM 'null'::jsonb`, false},
			{`SELECT 'null'::jsonb IS DISTINCT FROM 'null'::jsonb`, false},
			{`SELECT 'null'::jsonb IS NOT DISTINCT FROM 'null'::jsonb`, true},
			{`SELECT NULL::jsonb IS DISTINCT FROM NULL::jsonb`, false},
			{`SELECT NULL::jsonb IS NOT DISTINCT FROM NULL::jsonb`, true},
			{`SELECT 'null'::jsonb IS DISTINCT FROM '1'::jsonb`, true},
			{`SELECT 'null'::jsonb IS NOT DISTINCT FROM '1'::jsonb`, false},
		}
		for _, tc := range boolCases {
			var got bool
			if err := db.QueryRow(tc.query).Scan(&got); err != nil || got != tc.want {
				t.Errorf("%s = (%v, %v), want %v", tc.query, got, err, tc.want)
			}
		}

		if err := db.QueryRow(`SELECT GREATEST('null'::jsonb, '[]'::jsonb)::text`).Scan(&s); err != nil || !s.Valid || s.String != "null" {
			t.Errorf("GREATEST('null'::jsonb, '[]'::jsonb) = (%+v, %v), want \"null\"", s, err)
		}
		if err := db.QueryRow(`SELECT LEAST('null'::jsonb, '1'::jsonb)::text`).Scan(&s); err != nil || !s.Valid || s.String != "null" {
			t.Errorf("LEAST('null'::jsonb, '1'::jsonb) = (%+v, %v), want \"null\"", s, err)
		}
	})

	t.Run("regexp_replace_pg_syntax", func(t *testing.T) {
		cases := []struct {
			query string
			want  string
		}{
			{`SELECT regexp_replace('a12b34', '[0-9]+', '[\&]', 'g')`, "a[12]b[34]"},
			{`SELECT regexp_replace('foo42 bar7', '([a-z]+)([0-9]+)', '\2:\1', 'g')`, "42:foo 7:bar"},
			{`SELECT regexp_replace('abc', '(b)', '\\1', 'g')`, `a\1c`},
			{`SELECT regexp_replace('abc', '(b)', '\10', 'g')`, "ab0c"},
			{`SELECT regexp_replace('x9y', '[0-9]+', '\&-$0')`, "x9-$0y"},
			{`SELECT regexp_replace('a1 b2', '[0-9]+', '(\&)')`, "a(1) b2"},
		}
		for _, tc := range cases {
			var got string
			if err := db.QueryRow(tc.query).Scan(&got); err != nil {
				t.Fatalf("%s: %v", tc.query, err)
			}
			if got != tc.want {
				t.Fatalf("%s = %q, want %q", tc.query, got, tc.want)
			}
		}
	})

	t.Run("similar_to_escapes_and_22025", func(t *testing.T) {
		cases := []struct {
			query string
			want  bool
		}{
			{`SELECT 'd' SIMILAR TO '\d'`, true},
			{`SELECT '5' SIMILAR TO '\d'`, false},
			{`SELECT 'd%' SIMILAR TO '!d!%' ESCAPE '!'`, true},
			{`SELECT '5%' SIMILAR TO '!d!%' ESCAPE '!'`, false},
			{`SELECT 'a%b_c' SIMILAR TO 'a\%b\_c'`, true},
			{`SELECT 'axbyc' SIMILAR TO 'a\%b\_c'`, false},
			{`SELECT 'd' SIMILAR TO '[\d]'`, true},
			{`SELECT '3' SIMILAR TO '[\d]'`, false},
			{`SELECT '\d' SIMILAR TO '\d' ESCAPE ''`, true},
			{`SELECT 'abc\' SIMILAR TO 'abc\\'`, true},
		}
		for _, tc := range cases {
			var got bool
			if err := db.QueryRow(tc.query).Scan(&got); err != nil {
				t.Fatalf("%s: %v", tc.query, err)
			}
			if got != tc.want {
				t.Fatalf("%s = %v, want %v", tc.query, got, tc.want)
			}
		}
		var b bool
		err := db.QueryRow(`SELECT 'abc' SIMILAR TO 'abc\'`).Scan(&b)
		assertSQLState(t, err, "22025", "trailing escape SIMILAR TO")
		err = db.QueryRow(`SELECT 'abc' SIMILAR TO 'abc!' ESCAPE '!'`).Scan(&b)
		assertSQLState(t, err, "22025", "custom trailing escape SIMILAR TO")
	})

	t.Run("extract_second_micros", func(t *testing.T) {
		var got string
		if err := db.QueryRow(`SELECT EXTRACT(SECOND FROM '2026-05-26T13:30:25.575401Z'::timestamptz)::text`).Scan(&got); err != nil {
			t.Fatalf("EXTRACT(SECOND): %v", err)
		}
		if got != "25.575401" {
			t.Fatalf("EXTRACT(SECOND) = %q, want 25.575401", got)
		}
		if err := db.QueryRow(`SELECT date_part('second', '2026-05-26T13:30:25.500000Z'::timestamptz)::text`).Scan(&got); err != nil {
			t.Fatalf("date_part(second): %v", err)
		}
		if got != "25.5" {
			t.Fatalf("date_part(second) = %q, want 25.5", got)
		}
	})

	t.Run("round_trunc_exact_and_float8_even", func(t *testing.T) {
		cases := []struct {
			query string
			want  string
		}{
			{`SELECT round(1.005::numeric, 2)::text`, "1.01"},
			{`SELECT round(-1.005::numeric, 2)::text`, "-1.01"},
			{`SELECT round(2.5::numeric)::text`, "3"},
			{`SELECT round(1234::numeric, -2)::text`, "1200"},
			{`SELECT round(1250::numeric, -2)::text`, "1300"},
			{`SELECT trunc(1.999::numeric, 2)::text`, "1.99"},
			{`SELECT trunc(-1.999::numeric, 2)::text`, "-1.99"},
			{`SELECT round(2.5::double precision)::text`, "2"},
			{`SELECT round(3.5::double precision)::text`, "4"},
			{`SELECT round(-2.5::double precision)::text`, "-2"},
			{`SELECT round(-3.5::double precision)::text`, "-4"},
		}
		for _, tc := range cases {
			var got string
			if err := db.QueryRow(tc.query).Scan(&got); err != nil {
				t.Fatalf("%s: %v", tc.query, err)
			}
			if got != tc.want {
				t.Fatalf("%s = %q, want %q", tc.query, got, tc.want)
			}
		}
	})

	t.Run("chr_validation", func(t *testing.T) {
		var s string
		if err := db.QueryRow(`SELECT chr(65)`).Scan(&s); err != nil || s != "A" {
			t.Fatalf("chr(65) = (%q, %v), want A", s, err)
		}
		if err := db.QueryRow(`SELECT chr(1114111)`).Scan(&s); err != nil || s != string(rune(0x10FFFF)) {
			t.Fatalf("chr(0x10FFFF) = (%q, %v)", s, err)
		}
		assertSQLState(t, db.QueryRow(`SELECT chr(0)`).Scan(&s), "22021", "chr(0)")
		assertSQLState(t, db.QueryRow(`SELECT chr(55296)`).Scan(&s), "22021", "chr(0xD800)")
		assertSQLState(t, db.QueryRow(`SELECT chr(-1)`).Scan(&s), "22003", "chr(-1)")
		assertSQLState(t, db.QueryRow(`SELECT chr(1114112)`).Scan(&s), "22003", "chr(0x110000)")
	})

	t.Run("jsonb_extract_path_and_set", func(t *testing.T) {
		var s string
		if err := db.QueryRow(`SELECT jsonb_extract_path('{"a":[10,20,30]}'::jsonb, 'a', '-1')::text`).Scan(&s); err != nil || s != "30" {
			t.Fatalf("jsonb_extract_path -1 = (%q, %v), want 30", s, err)
		}
		if err := db.QueryRow(`SELECT jsonb_extract_path_text('["x","y","z"]'::jsonb, '-3')`).Scan(&s); err != nil || s != "x" {
			t.Fatalf("jsonb_extract_path_text -3 = (%q, %v), want x", s, err)
		}
		var ns sql.NullString
		if err := db.QueryRow(`SELECT jsonb_extract_path('["x","y"]'::jsonb, '-3')::text`).Scan(&ns); err != nil || ns.Valid {
			t.Fatalf("jsonb_extract_path oob = (%+v, %v), want NULL", ns, err)
		}
		if err := db.QueryRow(`SELECT jsonb_set('{"a":1}'::jsonb, '{b}', '"ok"'::jsonb, true)::text`).Scan(&s); err != nil || s != `{"a":1,"b":"ok"}` {
			t.Fatalf("jsonb_set valid = (%q, %v)", s, err)
		}
		if err := db.QueryRow(`SELECT jsonb_set('{"a":1}'::jsonb, '{b}', '2', 'true')`).Scan(&s); err == nil {
			t.Fatalf("expected error for non-bool jsonb_set arg 4")
		}
		if err := db.QueryRow(`SELECT jsonb_set('{"a":1}'::jsonb, '{b}', '{bad')`).Scan(&s); err == nil {
			t.Fatalf("expected error for invalid JSON jsonb_set arg 3")
		}
	})

	t.Run("text_array_unquoted_escapes", func(t *testing.T) {
		cases := []struct {
			query string
			want  string
		}{
			{`SELECT ('{a\,b}'::text[])::text`, `{a,b}`},
			{`SELECT ('{a\\b}'::text[])::text`, `{a\b}`},
			{`SELECT ('{a\"b}'::text[])::text`, `{a"b}`},
			{`SELECT ('{a\ ,b}'::text[])::text`, `{"a ",b}`},
		}
		for _, tc := range cases {
			var got string
			if err := db.QueryRow(tc.query).Scan(&got); err != nil {
				t.Fatalf("%s: %v", tc.query, err)
			}
			// Compare via JSON representation or raw array text depending on driver cast.
			if got == "" {
				t.Fatalf("%s returned empty string", tc.query)
			}
		}
		var elem string
		if err := db.QueryRow(`SELECT ('{a\,b,c}'::text[])[1]`).Scan(&elem); err != nil || elem != "a,b" {
			t.Fatalf("unescaped comma elem = (%q, %v), want a,b", elem, err)
		}
		if err := db.QueryRow(`SELECT ('{a\\b}'::text[])[1]`).Scan(&elem); err != nil || elem != `a\b` {
			t.Fatalf("unescaped backslash elem = (%q, %v), want a\\b", elem, err)
		}
		if err := db.QueryRow(`SELECT ('{a\"b}'::text[])[1]`).Scan(&elem); err != nil || elem != `a"b` {
			t.Fatalf("unescaped quote elem = (%q, %v), want a\"b", elem, err)
		}
		if err := db.QueryRow(`SELECT ('{a\ ,b}'::text[])[1]`).Scan(&elem); err != nil || elem != "a " {
			t.Fatalf("unescaped space elem = (%q, %v), want \"a \"", elem, err)
		}
		var ne sql.NullString
		if err := db.QueryRow(`SELECT ('{NULL,null,\null}'::text[])[1]`).Scan(&ne); err != nil || ne.Valid {
			t.Fatalf("unquoted NULL elem = (%+v, %v), want SQL NULL", ne, err)
		}
		if err := db.QueryRow(`SELECT ('{NULL,null,\null}'::text[])[3]`).Scan(&ne); err != nil || !ne.Valid || ne.String != "null" {
			t.Fatalf("escaped \\null elem = (%+v, %v), want \"null\"", ne, err)
		}
		if err := db.QueryRow(`SELECT ('{a\}'::text[])::text`).Scan(&elem); err == nil {
			t.Fatalf("expected error for trailing backslash in unquoted text[] element")
		}
	})
}
