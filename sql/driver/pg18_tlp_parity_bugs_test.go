package driver

import (
	stdsql "database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestPG18TLPParityBugs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pg18_tlp_bugs.vdb")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	runExec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}
	runRows := func(q string, sortRows bool) []string {
		t.Helper()
		rows, err := db.Query(q)
		if err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		defer rows.Close()
		cols, err := rows.Columns()
		if err != nil {
			t.Fatalf("columns %q: %v", q, err)
		}
		var out []string
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatalf("scan %q: %v", q, err)
			}
			parts := make([]string, len(vals))
			for i, v := range vals {
				switch x := v.(type) {
				case nil:
					parts[i] = "NULL"
				case []byte:
					parts[i] = string(x)
				default:
					parts[i] = fmt.Sprint(x)
				}
			}
			out = append(out, strings.Join(parts, ","))
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err %q: %v", q, err)
		}
		if sortRows {
			slices.Sort(out)
		}
		return out
	}

	// Setup tables matching W64-19 PG 18.6 parity bug reports.
	runExec(`CREATE TABLE t_any (id INT PRIMARY KEY, tags INT[])`)
	runExec(`INSERT INTO t_any VALUES (1, ARRAY[1,2,3]), (2, ARRAY[1,NULL,3]), (3, ARRAY[2,4]), (4, ARRAY[0,-1]), (5, '{}'::int[]), (6, NULL)`)

	runExec(`CREATE TABLE gs_sales (id INT PRIMARY KEY, region TEXT, dept TEXT, channel TEXT, amount INT)`)
	runExec(`INSERT INTO gs_sales VALUES
		(1, 'east', 'books', 'web', 100),
		(2, 'east', 'books', 'store', 50),
		(3, 'east', 'music', 'web', 75),
		(4, 'west', 'books', 'web', 200),
		(5, 'west', 'music', 'store', 125),
		(6, 'west', 'music', NULL, 25),
		(7, NULL, 'books', 'web', 40)`)

	runExec(`CREATE TABLE bp_t (id INT PRIMARY KEY, code CHAR(5), label TEXT)`)
	runExec(`INSERT INTO bp_t VALUES (1, 'ab', 'ab'), (2, 'ab   ', 'ab   ')`)

	runExec(`CREATE TABLE jb_docs (id INT PRIMARY KEY, doc JSONB)`)
	runExec(`INSERT INTO jb_docs VALUES (1, '{"name":"alice"}'::jsonb), (2, '[10,20,30]'::jsonb)`)

	runExec(`CREATE TABLE arr_t (id INT PRIMARY KEY)`)
	runExec(`INSERT INTO arr_t VALUES (1), (2), (3), (4), (5)`)

	cases := []struct {
		name     string
		sql      string
		sortRows bool
		want     string
	}{
		// Bug 1: 3VL WHERE NOT (x = ANY(arr)) / ALL(arr) with NULL array & NULL elements.
		{"1_not_any_null", `SELECT id FROM t_any WHERE NOT ((1 = ANY(tags))) ORDER BY id`, false, "3 | 4 | 5"},
		{"1b_not_any_null_elem", `SELECT id FROM t_any WHERE NOT ((99 = ANY(tags))) ORDER BY id`, false, "1 | 3 | 4 | 5"},
		{"1c_not_all_null", `SELECT id FROM t_any WHERE NOT ((1 <> ALL(tags))) ORDER BY id`, false, "1 | 2"},
		{"1d_not_all_null_elem", `SELECT id FROM t_any WHERE NOT ((99 <> ALL(tags))) ORDER BY id`, false, ""},
		{"1e_any_positive", `SELECT id FROM t_any WHERE 1 = ANY(tags) ORDER BY id`, false, "1 | 2"},

		// Bug 2: GROUPING SETS + FILTER (WHERE ...).
		{
			"2_gs_filter",
			`SELECT region, dept, SUM(amount) FILTER (WHERE channel = 'web'), COUNT(*) FILTER (WHERE channel = 'store') FROM gs_sales GROUP BY GROUPING SETS ((region), (dept), ())`,
			true,
			"NULL,NULL,40,0 | NULL,NULL,415,2 | NULL,books,340,1 | NULL,music,75,1 | east,NULL,175,1 | west,NULL,200,1",
		},

		// Bug 3: ROLLUP(expr) and DISTINCT + GROUPING SETS.
		{
			"3a_rollup_expr",
			`SELECT CASE WHEN amount >= 100 THEN 'high' ELSE 'low' END AS bucket, COUNT(*) FROM gs_sales GROUP BY ROLLUP (CASE WHEN amount >= 100 THEN 'high' ELSE 'low' END)`,
			true,
			"NULL,7 | high,3 | low,4",
		},
		{
			"3b_distinct_gs",
			`SELECT DISTINCT region, dept FROM gs_sales GROUP BY GROUPING SETS ((region), (dept), ())`,
			true,
			"NULL,NULL | NULL,books | NULL,music | east,NULL | west,NULL",
		},

		// Bug 4: CHAR(5) comparison against padded literal preserves BPCHAR semantics.
		{"4_bpchar_padded_cmp", `SELECT COUNT(*) FROM bp_t WHERE code = 'ab   '`, false, "2"},
		{"4b_bpchar_in_padded", `SELECT COUNT(*) FROM bp_t WHERE code IN ('ab   ', 'zz   ')`, false, "2"},
		{"4c_text_preserves_spaces", `SELECT COUNT(*) FROM bp_t WHERE label = 'ab   '`, false, "1"},
		{"4d_text_eq_spaces", `SELECT 'ab'::text = 'ab  '::text`, false, "false"},
		{"4e_bpchar_cast_eq", `SELECT 'ab'::char(5) = 'ab   '`, false, "true"},

		// Bug 5: octet_length(CHAR(n)) reports blank-padded byte length; length() strips.
		{"5_octet_length_char5", `SELECT octet_length('ab'::char(5))`, false, "5"},
		{"5b_length_char5", `SELECT length('ab'::char(5))`, false, "2"},
		{"5c_octet_length_multibyte", `SELECT octet_length('é'::char(5))`, false, "6"},
		{"5d_octet_length_empty", `SELECT octet_length(''::char(5))`, false, "5"},
		{"5e_char_truncate", `SELECT 'abcdef'::char(5)::text`, false, "abcde"},

		// Bug 6: (12345::oid)::text emits positional integer, not scientific notation.
		{"6_oid_text", `SELECT (12345::oid)::text`, false, "12345"},
		{"6b_oid_max_text", `SELECT (4294967295::oid)::text`, false, "4294967295"},

		// Bug 7: JSONB ->> on mixed object/array table returns NULL for array rows.
		{"7_jsonb_mixed_arrow", `SELECT doc->>'name' FROM jb_docs ORDER BY id`, false, "alice | NULL"},

		// Bug 8: JSONB equality is key-order and whitespace insensitive.
		{"8_jsonb_eq_keyorder", `SELECT '{"b": 2, "a": 1}'::jsonb = '{"a":1,"b":2}'::jsonb`, false, "true"},
		{"8b_jsonb_eq_nested", `SELECT '{"x":[1,{"b":2,"a":1.0}],"y":true}'::jsonb = '{"y":true,"x":[1.0,{"a":1,"b":2}]}'::jsonb`, false, "true"},
		{"8c_jsonb_neq", `SELECT '{"a":1,"b":2}'::jsonb = '{"a":1,"b":3}'::jsonb`, false, "false"},

		// Bug 9: Array prefix and element-by-element ordering.
		{"9_array_prefix_lt", `SELECT ARRAY[1, 2] < ARRAY[1, 2, 0]`, false, "true"},
		{"9b_array_elem_num_lt", `SELECT ARRAY[1, 2] < ARRAY[1, 10]`, false, "true"},
		{"9c_array_prefix_gt", `SELECT ARRAY[1, 2, 0] > ARRAY[1, 2]`, false, "true"},

		// Bug 10: Array ::text renders PostgreSQL braces, JSON stays JSON brackets.
		{"10_array_agg_text", `SELECT array_agg(id ORDER BY id)::text FROM arr_t`, false, "{1,2,3,4,5}"},
		{"10b_array_text_quoting", `SELECT ARRAY['a', 'b c', NULL, 'NULL', 'x"y']::text`, false, `{a,"b c",NULL,"NULL","x\"y"}`},
		{"10c_jsonb_array_text_unchanged", `SELECT '[1,2]'::jsonb::text`, false, "[1,2]"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := strings.Join(runRows(tc.sql, tc.sortRows), " | ")
			if got != tc.want {
				t.Fatalf("SQL %q:\n got: %q\nwant: %q", tc.sql, got, tc.want)
			}
		})
	}
}
