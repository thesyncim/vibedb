package query

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func runSQLJSONRows(t testing.TB, seg *store.Segment, sql string, args ...any) [][]string {
	t.Helper()
	stmt, err := PrepareStatement(sql)
	if err != nil {
		t.Fatalf("PrepareStatement(%q): %v", sql, err)
	}
	defer stmt.Release()
	var exec Exec
	cur, err := stmt.RunInto(&exec, FromSegment(seg), args)
	if err != nil {
		t.Fatalf("RunInto(%q): %v", sql, err)
	}
	width := len(stmt.Columns())
	var out [][]string
	for cur.Next() {
		row := make([]string, width)
		for i := range width {
			row[i] = string(cur.Cell(i).JSON())
		}
		out = append(out, row)
	}
	return out
}

func TestJSONBOperatorsExtractContainsExistsAndNulls(t *testing.T) {
	seg := mustSegment(t,
		`{"id":"1","payload":{"user":{"name":"alice","age":30},"tags":["go","db",42],"meta":{"active":true,"scores":[10,20,30]}},"arr":["first","second"]}`,
		`{"id":"2","payload":{"user":{"name":"bob","age":25},"tags":["rust","db"],"meta":{"active":false,"scores":[5]}},"arr":["only"]}`,
		`{"id":"3","payload":{"user":{"name":null},"tags":[1,2,3],"meta":{}},"arr":[]}`,
		`{"id":"4","payload":null,"arr":null}`,
		`{"id":"5","payload":123,"arr":{"k":"v"}}`,
	)

	// Nested -> / ->> chains, array -> 0 / ->> 0, out-of-bounds & wrong-type -> NULL.
	rows := runSQLJSONRows(t, seg, `
		SELECT
			id,
			payload -> 'user' ->> 'name',
			payload -> 'user' -> 'age',
			arr -> 0,
			arr ->> 0,
			arr -> 5,
			arr ->> 5,
			payload -> 'meta' -> 'scores' -> 1,
			payload -> 'meta' -> 'scores' ->> 2
		FROM documents
		ORDER BY id`)
	want := [][]string{
		{`"1"`, `"alice"`, `30`, `"first"`, `"first"`, `null`, `null`, `20`, `"30"`},
		{`"2"`, `"bob"`, `25`, `"only"`, `"only"`, `null`, `null`, `null`, `null`},
		{`"3"`, `null`, `null`, `null`, `null`, `null`, `null`, `null`, `null`},
		{`"4"`, `null`, `null`, `null`, `null`, `null`, `null`, `null`, `null`},
		{`"5"`, `null`, `null`, `null`, `null`, `null`, `null`, `null`, `null`},
	}
	if !reflectDeepEqualRows(rows, want) {
		t.Fatalf("extract rows =\n%v\nwant\n%v", rows, want)
	}

	// Recursive @> containment with PostgreSQL single-quoted literal, ::jsonb cast, and ? parameter.
	for _, tc := range []struct {
		name string
		sql  string
		args []any
		want []string
	}{
		{
			name: "quoted recursive object containment",
			sql:  `SELECT id FROM documents WHERE payload @> '{"user":{"name":"alice"},"meta":{"active":true}}' ORDER BY id`,
			want: []string{`"1"`},
		},
		{
			name: "quoted array subset containment with jsonb cast",
			sql:  `SELECT id FROM documents WHERE payload @> '{"tags":["db"]}'::jsonb ORDER BY id`,
			want: []string{`"1"`, `"2"`},
		},
		{
			name: "nested arrow then quoted containment",
			sql:  `SELECT id FROM documents WHERE payload -> 'meta' @> '{"scores":[20]}' ORDER BY id`,
			want: []string{`"1"`},
		},
		{
			name: "parameterized containment",
			sql:  `SELECT id FROM documents WHERE payload @> ? ORDER BY id`,
			args: []any{`{"user":{"age":25}}`},
			want: []string{`"2"`},
		},
		{
			name: "parameterized containment with null arg returns empty",
			sql:  `SELECT id FROM documents WHERE payload @> ? ORDER BY id`,
			args: []any{nil},
			want: nil,
		},
		{
			name: "key exists on object",
			sql:  `SELECT id FROM documents WHERE payload ? 'user' ORDER BY id`,
			want: []string{`"1"`, `"2"`, `"3"`},
		},
		{
			name: "key exists on nested array string element",
			sql:  `SELECT id FROM documents WHERE payload -> 'tags' ? 'go' ORDER BY id`,
			want: []string{`"1"`},
		},
		{
			name: "key exists on array ignores numeric element",
			sql:  `SELECT id FROM documents WHERE payload -> 'tags' ? '42' ORDER BY id`,
			want: nil,
		},
		{
			name: "NOT key exists excludes NULL rows per SQL 3VL",
			sql:  `SELECT id FROM documents WHERE NOT (payload ? 'missing') ORDER BY id`,
			want: []string{`"1"`, `"2"`, `"3"`, `"5"`},
		},
		{
			name: "WHERE chained ->> and ORDER BY ->> DESC",
			sql:  `SELECT id FROM documents WHERE payload -> 'user' ->> 'name' IS NOT NULL ORDER BY payload -> 'user' ->> 'name' DESC`,
			want: []string{`"2"`, `"1"`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotRows := runSQLJSONRows(t, seg, tc.sql, tc.args...)
			var got []string
			for _, r := range gotRows {
				got = append(got, r[0])
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}

	// SELECT projections of @> and ? (and CASE WHEN with @> / ?).
	projRows := runSQLJSONRows(t, seg, `
		SELECT
			id,
			payload @> '{"meta":{"active":true}}' AS is_active,
			payload ? 'user' AS has_user,
			CASE WHEN payload -> 'tags' ? 'go' THEN 'gopher' ELSE 'other' END AS kind
		FROM documents
		ORDER BY id`)
	wantProj := [][]string{
		{`"1"`, `true`, `true`, `"gopher"`},
		{`"2"`, `false`, `true`, `"other"`},
		{`"3"`, `false`, `true`, `"other"`},
		{`"4"`, `null`, `null`, `"other"`},
		{`"5"`, `false`, `false`, `"other"`},
	}
	if !reflectDeepEqualRows(projRows, wantProj) {
		t.Fatalf("projection rows =\n%v\nwant\n%v", projRows, wantProj)
	}
}

func TestWindowFunctionsComprehensiveAndJSONBIntegration(t *testing.T) {
	seg := mustSegment(t,
		`{"id":"a","dept":"eng","score":100,"val":10,"payload":{"team":"eng","rank_key":100,"label":"alpha"}}`,
		`{"id":"b","dept":"eng","score":100,"val":20,"payload":{"team":"eng","rank_key":100,"label":"beta"}}`,
		`{"id":"c","dept":"eng","score":80,"val":30,"payload":{"team":"eng","rank_key":80,"label":"gamma"}}`,
		`{"id":"d","dept":"ops","score":90,"val":40,"payload":{"team":"ops","rank_key":90,"label":"delta"}}`,
		`{"id":"e","dept":"ops","score":null,"val":null,"payload":{"team":"ops","rank_key":null,"label":"eps"}}`,
		`{"id":"f","dept":null,"score":50,"val":5,"payload":{"team":null,"rank_key":50,"label":"zeta"}}`,
		`{"id":"g","dept":null,"score":50,"val":15,"payload":{"team":null,"rank_key":50,"label":"eta"}}`,
	)

	// 1. Ranking (ROW_NUMBER, RANK, DENSE_RANK with ties & NULLs in PARTITION BY / ORDER BY),
	//    LAG/LEAD with offset & default, running aggregates with ORDER BY (peer RANGE default)
	//    and partition aggregates without ORDER BY (whole partition).
	rows := runSQLJSONRows(t, seg, `
		SELECT
			id,
			ROW_NUMBER() OVER (PARTITION BY dept ORDER BY score DESC, id ASC) AS rn,
			RANK() OVER (PARTITION BY dept ORDER BY score DESC) AS rnk,
			DENSE_RANK() OVER (PARTITION BY dept ORDER BY score DESC) AS drnk,
			LAG(val, 1, -1) OVER (PARTITION BY dept ORDER BY score DESC, id ASC) AS prev_val,
			LEAD(val, 1, 999) OVER (PARTITION BY dept ORDER BY score DESC, id ASC) AS next_val,
			SUM(val) OVER (PARTITION BY dept ORDER BY score DESC) AS run_sum,
			SUM(val) OVER (PARTITION BY dept) AS part_sum,
			COUNT(*) OVER (PARTITION BY dept) AS part_cnt,
			COUNT(val) OVER (PARTITION BY dept) AS val_cnt,
			MIN(val) OVER (PARTITION BY dept) AS part_min,
			MAX(val) OVER (PARTITION BY dept) AS part_max,
			AVG(val) OVER (PARTITION BY dept) AS part_avg
		FROM documents
		ORDER BY id`)
	// Note: PostgreSQL DESC puts NULLs FIRST by default.
	// Partition "eng": (a:100,10), (b:100,20), (c:80,30) -> peer sum for 100 is 30, for 80 is 60; part_sum=60, cnt=3, avg=20.0000000000000000 (numeric avg scale)
	// Partition "ops": (e:null,null), (d:90,40) -> e is first (NULLS FIRST for DESC), rnk=1; d is second, rnk=2
	// Partition null: (f:50,5), (g:50,15) -> both score=50, rnk=1, drnk=1, run_sum=20, part_sum=20, cnt=2, avg=10
	want := [][]string{
		{`"a"`, `1`, `1`, `1`, `-1`, `20`, `30`, `60`, `3`, `3`, `10`, `30`, `20.0000000000000000`},
		{`"b"`, `2`, `1`, `1`, `10`, `30`, `30`, `60`, `3`, `3`, `10`, `30`, `20.0000000000000000`},
		{`"c"`, `3`, `3`, `2`, `20`, `999`, `60`, `60`, `3`, `3`, `10`, `30`, `20.0000000000000000`},
		{`"d"`, `2`, `2`, `2`, `null`, `999`, `40`, `40`, `2`, `1`, `40`, `40`, `40.0000000000000000`},
		{`"e"`, `1`, `1`, `1`, `-1`, `40`, `null`, `40`, `2`, `1`, `40`, `40`, `40.0000000000000000`},
		{`"f"`, `1`, `1`, `1`, `-1`, `15`, `20`, `20`, `2`, `2`, `5`, `15`, `10.0000000000000000`},
		{`"g"`, `2`, `1`, `1`, `5`, `999`, `20`, `20`, `2`, `2`, `5`, `15`, `10.0000000000000000`},
	}
	if !reflectDeepEqualRows(rows, want) {
		t.Fatalf("window rows =\n%v\nwant\n%v", rows, want)
	}

	// 2. WHERE runs BEFORE window evaluation + outer ORDER BY + LIMIT + OFFSET.
	filtered := runSQLJSONRows(t, seg, `
		SELECT
			id,
			ROW_NUMBER() OVER (PARTITION BY dept ORDER BY id) AS rn,
			COUNT(*) OVER (PARTITION BY dept) AS cnt
		FROM documents
		WHERE payload @> '{"team":"eng"}' AND id <> 'b'
		ORDER BY id DESC
		LIMIT 1 OFFSET 1`)
	wantFiltered := [][]string{
		{`"a"`, `1`, `2`},
	}
	if !reflectDeepEqualRows(filtered, wantFiltered) {
		t.Fatalf("filtered window rows = %v, want %v", filtered, wantFiltered)
	}

	// 3. Empty result set produces 0 rows cleanly.
	empty := runSQLJSONRows(t, seg, `
		SELECT id, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY score), SUM(val) OVER ()
		FROM documents
		WHERE dept = 'nonexistent'`)
	if len(empty) != 0 {
		t.Fatalf("empty window rows = %v, want 0 rows", empty)
	}

	// 4. Scalar & JSONB expressions inside OVER (PARTITION BY ... ORDER BY ...) and window arguments.
	jsonbWin := runSQLJSONRows(t, seg, `
		SELECT
			id,
			ROW_NUMBER() OVER (PARTITION BY payload ->> 'team' ORDER BY (payload ->> 'rank_key')::numeric DESC, id ASC) AS rn,
			SUM(val * 2) OVER (PARTITION BY payload ->> 'team') AS doubled_sum,
			LAG(payload ->> 'label', 1, 'none') OVER (PARTITION BY payload ->> 'team' ORDER BY id ASC) AS prev_label
		FROM documents
		WHERE payload ? 'team' AND dept IS NOT NULL
		ORDER BY id`)
	wantJSONBWin := [][]string{
		{`"a"`, `1`, `120`, `"none"`},
		{`"b"`, `2`, `120`, `"alpha"`},
		{`"c"`, `3`, `120`, `"beta"`},
		{`"d"`, `2`, `80`, `"none"`},
		{`"e"`, `1`, `80`, `"delta"`},
	}
	if !reflectDeepEqualRows(jsonbWin, wantJSONBWin) {
		t.Fatalf("jsonb window rows =\n%v\nwant\n%v", jsonbWin, wantJSONBWin)
	}
}

func TestAttackPriorAttemptEdgeCases(t *testing.T) {
	seg := mustSegment(t,
		`{"id":"1","dept":"eng","val":10,"payload":{"team":"eng","rank_key":100,"tags":["go"]}}`,
		`{"id":"2","dept":"eng","val":20,"payload":{"team":"eng","rank_key":80,"tags":["rust"]}}`,
		`{"id":"3","dept":"ops","val":30,"payload":null}`,
		`{"id":"4","dept":"ops","val":40}`,
	)

	t.Run("EXPLAIN_window_scalar_partition_order_arg", func(t *testing.T) {
		stmt, err := PrepareStatement(`SELECT id, ROW_NUMBER() OVER (PARTITION BY payload ->> 'team' ORDER BY (payload ->> 'rank_key')::numeric DESC), SUM(val * 2) OVER (PARTITION BY payload ->> 'team') FROM documents`)
		if err != nil {
			t.Fatalf("PrepareStatement: %v", err)
		}
		defer stmt.Release()
		plan, err := stmt.Explain()
		if err != nil {
			t.Fatalf("Explain: %v", err)
		}
		planText := string(plan)
		if strings.Contains(planText, `"partition_by":[""]`) || strings.Contains(planText, `"path":""`) {
			t.Fatalf("EXPLAIN emitted empty window scalar path: %s", planText)
		}
		if !strings.Contains(planText, `"argument":`) {
			t.Fatalf("EXPLAIN omitted scalar window argument: %s", planText)
		}
	})

	t.Run("GROUP_BY_window_scalar_ungrouped_rejected", func(t *testing.T) {
		for _, q := range []string{
			`SELECT dept, ROW_NUMBER() OVER (PARTITION BY payload ->> 'team') FROM documents GROUP BY dept`,
			`SELECT dept, ROW_NUMBER() OVER (ORDER BY val + 1) FROM documents GROUP BY dept`,
			`SELECT dept, SUM(val * 2) OVER (PARTITION BY dept) FROM documents GROUP BY dept`,
		} {
			if _, err := PrepareStatement(q); err == nil {
				t.Errorf("expected error for ungrouped scalar in window: %s", q)
			}
		}
	})

	t.Run("SELECT_contains_null_matches_WHERE_contains_null", func(t *testing.T) {
		whereRows := runSQLJSONRows(t, seg, `SELECT id FROM documents WHERE payload @> 'null' ORDER BY id`)
		selRows := runSQLJSONRows(t, seg, `SELECT id, payload @> 'null' FROM documents ORDER BY id`)
		// A stored null is SQL NULL, like the missing payload of id=4, so both
		// answers are NULL and WHERE keeps neither row.
		if len(whereRows) != 0 {
			t.Fatalf("WHERE payload @> 'null' = %v, want no rows", whereRows)
		}
		wantSel := [][]string{
			{`"1"`, `false`},
			{`"2"`, `false`},
			{`"3"`, `null`},
			{`"4"`, `null`},
		}
		if !reflectDeepEqualRows(selRows, wantSel) {
			t.Fatalf("SELECT payload @> 'null' =\n%v\nwant\n%v", selRows, wantSel)
		}
	})

	t.Run("NOT_contains_skips_null", func(t *testing.T) {
		for _, c := range []struct {
			where string
			args  []any
			want  [][]string
		}{
			{`NOT (payload @> '{"team":"none"}')`, nil, [][]string{{`"1"`}, {`"2"`}}},
			{`NOT (payload @> ?)`, []any{`{"team":"none"}`}, [][]string{{`"1"`}, {`"2"`}}},
			{`NOT (payload @> 'null')`, nil, [][]string{{`"1"`}, {`"2"`}}},
			{`NOT (payload @> NULL)`, nil, nil},
			{`payload @> NULL::jsonb`, nil, nil},
			{`NOT (payload @> ?)`, []any{nil}, nil},
		} {
			rows := runSQLJSONRows(t, seg, `SELECT id FROM documents WHERE `+c.where+` ORDER BY id`, c.args...)
			if !reflectDeepEqualRows(rows, c.want) {
				t.Errorf("WHERE %s = %v, want %v", c.where, rows, c.want)
			}
		}
	})

	t.Run("SELECT_contains_param_bytes", func(t *testing.T) {
		rows := runSQLJSONRows(t, seg, `SELECT id, payload @> ? FROM documents ORDER BY id`, []byte(`{"team":"eng"}`))
		want := [][]string{
			{`"1"`, `true`},
			{`"2"`, `true`},
			{`"3"`, `null`},
			{`"4"`, `null`},
		}
		if !reflectDeepEqualRows(rows, want) {
			t.Fatalf("SELECT payload @> ? ([]byte) =\n%v\nwant\n%v", rows, want)
		}
	})

	t.Run("ORDER_BY_contains_and_exists", func(t *testing.T) {
		rows1 := runSQLJSONRows(t, seg, `SELECT id FROM documents ORDER BY payload @> '{"team":"eng"}' DESC NULLS LAST, id ASC`)
		if len(rows1) != 4 || rows1[0][0] != `"1"` || rows1[1][0] != `"2"` {
			t.Fatalf("ORDER BY @> = %v", rows1)
		}
		rows2 := runSQLJSONRows(t, seg, `SELECT id FROM documents ORDER BY payload ? 'team' DESC, id ASC`)
		if len(rows2) != 4 {
			t.Fatalf("ORDER BY ? = %v", rows2)
		}
	})

	t.Run("window_scalar_sort_reuse", func(t *testing.T) {
		stmt, err := PrepareStatement(`SELECT id, ROW_NUMBER() OVER (PARTITION BY payload ->> 'team' ORDER BY (payload ->> 'rank_key')::numeric DESC), RANK() OVER (PARTITION BY payload ->> 'team' ORDER BY (payload ->> 'rank_key')::numeric DESC) FROM documents`)
		if err != nil {
			t.Fatalf("PrepareStatement: %v", err)
		}
		defer stmt.Release()
		plan, err := stmt.Explain()
		if err != nil {
			t.Fatalf("Explain: %v", err)
		}
		if !strings.Contains(string(plan), `"sort_reused":true`) {
			t.Fatalf("expected sort_reused:true for identical scalar window specs, got %s", plan)
		}
	})

	t.Run("window_scalar_with_param", func(t *testing.T) {
		rows := runSQLJSONRows(t, seg, `SELECT id, SUM(val * ?) OVER (PARTITION BY dept ORDER BY id) FROM documents ORDER BY id`, 3)
		want := [][]string{
			{`"1"`, `30`},
			{`"2"`, `90`},
			{`"3"`, `90`},
			{`"4"`, `210`},
		}
		if !reflectDeepEqualRows(rows, want) {
			t.Fatalf("window scalar with param =\n%v\nwant\n%v", rows, want)
		}
	})

	t.Run("window_scalar_with_table_alias", func(t *testing.T) {
		rows := runSQLJSONRows(t, seg, `SELECT d.id, ROW_NUMBER() OVER (PARTITION BY d.payload ->> 'team' ORDER BY d.val DESC) FROM documents d WHERE d.payload IS NOT NULL ORDER BY d.id`)
		want := [][]string{
			{`"1"`, `2`},
			{`"2"`, `1`},
		}
		if !reflectDeepEqualRows(rows, want) {
			t.Fatalf("window scalar with alias =\n%v\nwant\n%v", rows, want)
		}
	})
}

func reflectDeepEqualRows(a, b [][]string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !slices.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

func buildJSONBWindowBenchSegment(b *testing.B, n int) *store.Segment {
	b.Helper()
	docs := make([]string, n)
	teams := []string{"eng", "ops", "sec", "ml"}
	for i := range n {
		team := teams[i%len(teams)]
		docs[i] = fmt.Sprintf(
			`{"id":"r%04d","team":%q,"score":%d,"val":%d,"payload":{"user":{"name":"u%04d","team":%q},"tags":["t%d","common"],"meta":{"active":%t,"level":%d}}}`,
			i, team, (i*17)%100, (i%50)+1, i, team, i%10, i%2 == 0, i%5,
		)
	}
	return mustSegment(b, docs...)
}

func BenchmarkJSONBOperators(b *testing.B) {
	seg := buildJSONBWindowBenchSegment(b, 512)
	cases := []struct {
		name string
		sql  string
	}{
		{"ArrowExtract", `SELECT payload -> 'user' -> 'name' FROM documents`},
		{"DoubleArrowText", `SELECT payload -> 'user' ->> 'name' FROM documents`},
		{"ArrayIndexExtract", `SELECT payload -> 'tags' ->> 0 FROM documents`},
		{"ContainsQuotedRecursive", `SELECT id FROM documents WHERE payload @> '{"meta":{"active":true,"level":2}}'`},
		{"KeyExistsObject", `SELECT id FROM documents WHERE payload ? 'meta'`},
		{"KeyExistsArray", `SELECT id FROM documents WHERE payload -> 'tags' ? 'common'`},
		{"SelectContainsAndKeyExists", `SELECT payload @> '{"meta":{"active":true}}', payload ? 'meta' FROM documents`},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				b.Fatalf("PrepareStatement(%s): %v", tc.sql, err)
			}
			defer stmt.Release()
			var exec Exec
			// Warm once.
			cur, err := stmt.RunInto(&exec, FromSegment(seg), nil)
			if err != nil {
				b.Fatal(err)
			}
			for cur.Next() {
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				cur, err := stmt.RunInto(&exec, FromSegment(seg), nil)
				if err != nil {
					b.Fatal(err)
				}
				for cur.Next() {
				}
			}
		})
	}
}

func BenchmarkWindowFunctionsSQL(b *testing.B) {
	seg := buildJSONBWindowBenchSegment(b, 512)
	cases := []struct {
		name string
		sql  string
	}{
		{
			name: "RankingAndRunningSum",
			sql: strings.TrimSpace(`
				SELECT id,
					ROW_NUMBER() OVER (PARTITION BY team ORDER BY score DESC),
					RANK() OVER (PARTITION BY team ORDER BY score DESC),
					DENSE_RANK() OVER (PARTITION BY team ORDER BY score DESC),
					SUM(val) OVER (PARTITION BY team ORDER BY score DESC)
				FROM documents`),
		},
		{
			name: "LagLeadAndMultipleSpecs",
			sql: strings.TrimSpace(`
				SELECT id,
					LAG(val, 1, 0) OVER (PARTITION BY team ORDER BY score DESC),
					LEAD(val, 1, 0) OVER (PARTITION BY team ORDER BY score DESC),
					AVG(val) OVER (PARTITION BY team),
					COUNT(*) OVER ()
				FROM documents
				WHERE payload @> '{"meta":{"active":true}}'
				ORDER BY id
				LIMIT 50`),
		},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				b.Fatalf("PrepareStatement(%s): %v", tc.sql, err)
			}
			defer stmt.Release()
			var exec Exec
			cur, err := stmt.RunInto(&exec, FromSegment(seg), nil)
			if err != nil {
				b.Fatal(err)
			}
			for cur.Next() {
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				cur, err := stmt.RunInto(&exec, FromSegment(seg), nil)
				if err != nil {
					b.Fatal(err)
				}
				for cur.Next() {
				}
			}
		})
	}
}
