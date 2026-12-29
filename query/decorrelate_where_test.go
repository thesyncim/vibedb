package query

import (
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

func prepareWhereDecorrelateMode(t testing.TB, sql string, disable bool) *Statement {
	t.Helper()
	prev := disableWhereDecorrelateForTest.Swap(disable)
	defer disableWhereDecorrelateForTest.Store(prev)
	stmt, err := PrepareStatement(sql)
	if err != nil {
		t.Fatalf("PrepareStatement(disable=%v, %q): %v", disable, sql, err)
	}
	return stmt
}

func assertWhereDecorrelated(t *testing.T, stmt *Statement, want bool) {
	t.Helper()
	got := stmt.tree != nil && len(stmt.tree.From) > 1 && stmt.tree.From[1].Kind == sqlast.RelationDerived
	if got != want {
		t.Fatalf("decorrelated = %v (len(From)=%d), want %v for %q", got, len(stmt.tree.From), want, stmt.text)
	}
}

func buildWhereDecorrelateDB(t *testing.T, emptyInner bool) store.DatabaseSnapshot {
	t.Helper()
	var db store.Database
	orders, err := db.CreateTable("orders", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	lines, err := db.CreateTable("lines", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	// Covers: matched rows, all-NULL agg input, unmatched key, NULL key,
	// partial NULL multi-key, duplicate outer keys, NULL outer budget.
	for k, doc := range map[string]string{
		"o1": `{"id":1,"tenant":10,"budget":25,"cnt_want":3,"active":true,"tier":"pro"}`,
		"o2": `{"id":1,"tenant":10,"budget":10,"cnt_want":3,"active":true,"tier":"pro"}`,
		"o3": `{"id":2,"tenant":10,"budget":50,"cnt_want":0,"active":true,"tier":"free"}`,
		"o4": `{"id":3,"tenant":20,"budget":25,"cnt_want":0,"active":false,"tier":"pro"}`,
		"o5": `{"id":4,"tenant":20,"budget":0,"cnt_want":0,"active":true,"tier":"pro"}`,
		"o6": `{"id":null,"tenant":10,"budget":10,"cnt_want":0,"active":true,"tier":"pro"}`,
		"o7": `{"id":5,"tenant":null,"budget":10,"cnt_want":0,"active":true,"tier":"pro"}`,
		"o8": `{"id":null,"tenant":null,"budget":10,"cnt_want":0,"active":true,"tier":"pro"}`,
		"o9": `{"id":1,"tenant":10,"budget":null,"cnt_want":3,"active":true,"tier":"pro"}`,
	} {
		if _, err := orders.Put([]byte(k), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	if !emptyInner {
		for k, doc := range map[string]string{
			"l1": `{"id":1,"order_id":1,"tenant":10,"status":"paid","amount":10}`,
			"l2": `{"id":2,"order_id":1,"tenant":10,"status":"paid","amount":10}`,
			"l3": `{"id":3,"order_id":1,"tenant":10,"status":"open","amount":40}`,
			"l4": `{"id":4,"order_id":1,"tenant":99,"status":"paid","amount":500}`,
			"l5": `{"id":5,"order_id":2,"tenant":10,"status":"paid","amount":null}`,
			"l6": `{"id":6,"order_id":null,"tenant":10,"status":"paid","amount":999}`,
			"l7": `{"id":7,"order_id":5,"tenant":null,"status":"paid","amount":1}`,
			"l8": `{"id":8,"order_id":null,"tenant":null,"status":"paid","amount":1}`,
		} {
			if _, err := lines.Put([]byte(k), []byte(doc)); err != nil {
				t.Fatal(err)
			}
		}
	}
	return db.Snapshot()
}

func TestDecorrelateWhereScalarAggregateParity(t *testing.T) {
	cases := []struct {
		name  string
		empty bool
		sql   string
	}{
		{
			name: "gt_avg_tpch_shape",
			sql:  `SELECT o.id, o.budget FROM orders o WHERE o.budget > (SELECT AVG(l.amount) FROM lines l WHERE l.order_id = o.id) ORDER BY o.id, o.budget`,
		},
		{
			name: "eq_sum_with_local_filter",
			sql:  `SELECT o.id, o.budget FROM orders o WHERE o.budget = (SELECT SUM(l.amount) FROM lines l WHERE l.order_id = o.id AND l.status = 'paid') ORDER BY o.id, o.budget`,
		},
		{
			name: "ge_max",
			sql:  `SELECT o.id, o.budget FROM orders o WHERE o.budget >= (SELECT MAX(l.amount) FROM lines l WHERE l.order_id = o.id) ORDER BY o.id, o.budget`,
		},
		{
			name: "lt_min",
			sql:  `SELECT o.id, o.budget FROM orders o WHERE o.budget < (SELECT MIN(l.amount) FROM lines l WHERE l.order_id = o.id) ORDER BY o.id, o.budget`,
		},
		{
			name: "ne_avg",
			sql:  `SELECT o.id, o.budget FROM orders o WHERE o.budget <> (SELECT AVG(l.amount) FROM lines l WHERE l.order_id = o.id) ORDER BY o.id, o.budget`,
		},
		{
			name: "count_star_zero_and_null_keys",
			sql:  `SELECT o.id, o.tenant, o.budget FROM orders o WHERE o.cnt_want = (SELECT COUNT(*) FROM lines l WHERE l.order_id = o.id) ORDER BY o.id, o.tenant, o.budget`,
		},
		{
			name: "count_col_ignores_null_inputs",
			sql:  `SELECT o.id, o.tenant, o.budget FROM orders o WHERE o.cnt_want = (SELECT COUNT(l.amount) FROM lines l WHERE l.order_id = o.id) ORDER BY o.id, o.tenant, o.budget`,
		},
		{
			name: "scalar_compare_count_eq_zero",
			sql:  `SELECT o.id, o.tenant, o.budget FROM orders o WHERE (SELECT COUNT(*) FROM lines l WHERE l.order_id = o.id) = 0 ORDER BY o.id, o.tenant, o.budget`,
		},
		{
			name: "scalar_compare_scaled_avg",
			sql:  `SELECT o.id, o.budget FROM orders o WHERE o.budget > 2 * (SELECT AVG(l.amount) FROM lines l WHERE l.order_id = o.id AND l.status = 'paid') ORDER BY o.id, o.budget`,
		},
		{
			name: "coalesce_first_arg_sum",
			sql:  `SELECT o.id, o.budget FROM orders o WHERE COALESCE((SELECT SUM(l.amount) FROM lines l WHERE l.order_id = o.id), 0) < o.budget ORDER BY o.id, o.budget`,
		},
		{
			name: "multi_key_correlation_with_local_filter",
			sql:  `SELECT o.id, o.tenant, o.budget FROM orders o WHERE o.budget > (SELECT AVG(l.amount) FROM lines l WHERE l.tenant = o.tenant AND l.order_id = o.id AND l.status = 'paid') ORDER BY o.id, o.tenant, o.budget`,
		},
		{
			name: "multi_key_count_zero_null_keys_never_match",
			sql:  `SELECT o.id, o.tenant, o.budget FROM orders o WHERE 0 = (SELECT COUNT(*) FROM lines l WHERE l.tenant = o.tenant AND l.order_id = o.id) ORDER BY o.id, o.tenant, o.budget`,
		},
		{
			name: "extra_and_conjuncts",
			sql:  `SELECT o.id, o.budget FROM orders o WHERE o.active = true AND o.budget >= (SELECT AVG(l.amount) FROM lines l WHERE l.tenant = o.tenant AND l.order_id = o.id) AND o.tier = 'pro' ORDER BY o.id, o.budget`,
		},
		{
			name: "multiple_where_subqueries",
			sql:  `SELECT o.id, o.budget FROM orders o WHERE o.budget >= (SELECT MIN(l.amount) FROM lines l WHERE l.order_id = o.id) AND o.cnt_want <= (SELECT COUNT(*) FROM lines l WHERE l.order_id = o.id) ORDER BY o.id, o.budget`,
		},
		{
			name: "order_by_limit_offset",
			sql:  `SELECT o.id, o.budget FROM orders o WHERE (SELECT COUNT(*) FROM lines l WHERE l.order_id = o.id) >= 0 ORDER BY o.budget, o.id LIMIT 4 OFFSET 2`,
		},
		{
			name:  "empty_inner_count_zero",
			empty: true,
			sql:   `SELECT o.id, o.tenant, o.budget FROM orders o WHERE o.cnt_want = (SELECT COUNT(*) FROM lines l WHERE l.order_id = o.id) ORDER BY o.id, o.tenant, o.budget`,
		},
		{
			name:  "empty_inner_sum_null",
			empty: true,
			sql:   `SELECT o.id FROM orders o WHERE o.budget > (SELECT SUM(l.amount) FROM lines l WHERE l.order_id = o.id) ORDER BY o.id`,
		},
		{
			name:  "empty_inner_avg_null",
			empty: true,
			sql:   `SELECT o.id FROM orders o WHERE o.budget <> (SELECT AVG(l.amount) FROM lines l WHERE l.order_id = o.id) ORDER BY o.id`,
		},
		{
			name:  "empty_inner_min_max_null",
			empty: true,
			sql:   `SELECT o.id FROM orders o WHERE o.budget <= (SELECT MAX(l.amount) FROM lines l WHERE l.order_id = o.id) ORDER BY o.id`,
		},
	}

	fullSnap := buildWhereDecorrelateDB(t, false)
	emptySnap := buildWhereDecorrelateDB(t, true)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snap := fullSnap
			if tc.empty {
				snap = emptySnap
			}
			unnested := prepareWhereDecorrelateMode(t, tc.sql, false)
			defer unnested.Release()
			assertWhereDecorrelated(t, unnested, true)

			nested := prepareWhereDecorrelateMode(t, tc.sql, true)
			defer nested.Release()
			assertWhereDecorrelated(t, nested, false)

			got := runQueryStrings(t, unnested, snap, "orders")
			want := runQueryStrings(t, nested, snap, "orders")
			if strings.Join(got, ",") != strings.Join(want, ",") {
				t.Fatalf("parity mismatch:\n  unnested: %v\n  nested:   %v", got, want)
			}
		})
	}
}

func TestDecorrelateWhereGuardsAndNoMutation(t *testing.T) {
	snap := buildWhereDecorrelateDB(t, false)

	declined := []struct {
		name string
		sql  string
	}{
		{
			name: "or_wrapper",
			sql:  `SELECT o.id FROM orders o WHERE o.budget > (SELECT AVG(l.amount) FROM lines l WHERE l.order_id = o.id) OR o.tier = 'free' ORDER BY o.id`,
		},
		{
			name: "not_wrapper",
			sql:  `SELECT o.id FROM orders o WHERE NOT (o.budget > (SELECT AVG(l.amount) FROM lines l WHERE l.order_id = o.id)) ORDER BY o.id`,
		},
		{
			name: "is_null_wrapper",
			sql:  `SELECT o.id FROM orders o WHERE (SELECT SUM(l.amount) FROM lines l WHERE l.order_id = o.id) IS NULL ORDER BY o.id`,
		},
		{
			name: "outer_distinct",
			sql:  `SELECT DISTINCT o.id FROM orders o WHERE o.budget > (SELECT AVG(l.amount) FROM lines l WHERE l.order_id = o.id) ORDER BY o.id`,
		},
		{
			name: "outer_group_by",
			sql:  `SELECT o.tenant, COUNT(*) FROM orders o WHERE o.budget > (SELECT AVG(l.amount) FROM lines l WHERE l.order_id = o.id) GROUP BY o.tenant ORDER BY o.tenant`,
		},
		{
			name: "outer_cte",
			sql:  `WITH x AS (SELECT 1 AS v) SELECT o.id FROM orders o WHERE o.budget > (SELECT AVG(l.amount) FROM lines l WHERE l.order_id = o.id) ORDER BY o.id`,
		},
		{
			name: "inner_having",
			sql:  `SELECT o.id FROM orders o WHERE (SELECT SUM(l.amount) FROM lines l WHERE l.order_id = o.id HAVING COUNT(*) >= 0) < o.budget ORDER BY o.id`,
		},
		{
			name: "inner_limit",
			sql:  `SELECT o.id FROM orders o WHERE (SELECT COUNT(*) FROM lines l WHERE l.order_id = o.id LIMIT 1) = 0 ORDER BY o.id`,
		},
		{
			name: "inner_distinct",
			sql:  `SELECT o.id FROM orders o WHERE (SELECT SUM(DISTINCT l.amount) FROM lines l WHERE l.order_id = o.id) < o.budget ORDER BY o.id`,
		},
		{
			name: "mixed_with_correlated_in",
			sql:  `SELECT o.id FROM orders o WHERE o.budget > (SELECT AVG(l.amount) FROM lines l WHERE l.order_id = o.id) AND o.id IN (SELECT l2.order_id FROM lines l2 WHERE l2.order_id = o.id) ORDER BY o.id`,
		},
		{
			name: "coalesce_fallback_lazy_arg",
			sql:  `SELECT o.id FROM orders o WHERE COALESCE(o.budget, (SELECT SUM(l.amount) FROM lines l WHERE l.order_id = o.id)) > 20 ORDER BY o.id`,
		},
		{
			name: "case_lazy_branch",
			sql:  `SELECT o.id FROM orders o WHERE (CASE WHEN o.active = true THEN (SELECT SUM(l.amount) FROM lines l WHERE l.order_id = o.id) ELSE 0 END) > 15 ORDER BY o.id`,
		},
	}

	for _, tc := range declined {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				// Some unsupported shapes (e.g. mixed correlated predicate + scalar agg)
				// may legitimately fail closed at prepare; never panic or mutate.
				return
			}
			defer stmt.Release()
			assertWhereDecorrelated(t, stmt, false)
			_ = runQueryStrings(t, stmt, snap, "orders")
		})
	}

	t.Run("does_not_mutate_caller_ast", func(t *testing.T) {
		sql := `SELECT o.id FROM orders o WHERE o.active = true AND o.budget > (SELECT AVG(l.amount) FROM lines l WHERE l.order_id = o.id) ORDER BY o.id`
		parsed, err := sqlast.Parse(sql)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		origFromLen := len(parsed.From)
		origWhere := parsed.Where
		origKind := parsed.Where.Kids[1].Kind
		origSub := parsed.Where.Kids[1].Subquery

		stmt, err := PrepareParsedStatement(sql, parsed)
		if err != nil {
			t.Fatalf("PrepareParsedStatement: %v", err)
		}
		defer stmt.Release()
		assertWhereDecorrelated(t, stmt, true)

		if len(parsed.From) != origFromLen || parsed.Where != origWhere ||
			parsed.Where.Kids[1].Kind != origKind || parsed.Where.Kids[1].Subquery != origSub {
			t.Fatalf("caller AST was mutated by decorrelateWhereSubqueries")
		}
	})
}

func TestDecorrelateWhereCorrelatedInNotIn3VL(t *testing.T) {
	var db store.Database
	orders, err := db.CreateTable("orders", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	lines, err := db.CreateTable("lines", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for k, doc := range map[string]string{
		"o1": `{"id":"o1","k1":1,"k2":10,"val":7,"active":true}`,
		"o2": `{"id":"o2","k1":2,"k2":20,"val":5,"active":true}`,
		"o3": `{"id":"o3","k1":3,"k2":30,"val":7,"active":true}`,
		"o4": `{"id":"o4","k1":null,"k2":10,"val":null,"active":true}`,
		"o5": `{"id":"o5","k1":1,"k2":10,"val":null,"active":true}`,
		"o6": `{"id":"o6","k1":1,"k2":10,"val":99,"active":false}`,
	} {
		if _, err := orders.Put([]byte(k), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	for k, doc := range map[string]string{
		"l1": `{"k1":1,"k2":10,"val":7}`,
		"l2": `{"k1":1,"k2":99,"val":99}`,
		"l3": `{"k1":3,"k2":30,"val":null}`,
		"l4": `{"k1":null,"k2":10,"val":7}`,
	} {
		if _, err := lines.Put([]byte(k), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	snap := db.Snapshot()

	cases := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "multi_key_in",
			sql:  `SELECT o.id FROM orders o WHERE o.active = true AND o.val IN (SELECT l.val FROM lines l WHERE l.k1 = o.k1 AND l.k2 = o.k2) ORDER BY o.id`,
			want: []string{`"o1"`},
		},
		{
			name: "multi_key_not_in_exact_3vl",
			// o1: 7 NOT IN (7) -> FALSE
			// o2: 5 NOT IN (empty) -> TRUE
			// o3: 7 NOT IN (NULL) -> UNKNOWN
			// o4: NULL NOT IN (empty) -> TRUE
			// o5: NULL NOT IN (7) -> UNKNOWN
			// o6: active=false -> FALSE
			sql:  `SELECT o.id FROM orders o WHERE o.active = true AND o.val NOT IN (SELECT l.val FROM lines l WHERE l.k1 = o.k1 AND l.k2 = o.k2) ORDER BY o.id`,
			want: []string{`"o2"`, `"o4"`},
		},
		{
			name: "not_wrapper_around_in",
			sql:  `SELECT o.id FROM orders o WHERE o.active = true AND NOT (o.val IN (SELECT l.val FROM lines l WHERE l.k1 = o.k1 AND l.k2 = o.k2)) ORDER BY o.id`,
			want: []string{`"o2"`, `"o4"`},
		},
		{
			name: "not_wrapper_around_not_in",
			sql:  `SELECT o.id FROM orders o WHERE o.active = true AND NOT (o.val NOT IN (SELECT l.val FROM lines l WHERE l.k1 = o.k1 AND l.k2 = o.k2)) ORDER BY o.id`,
			want: []string{`"o1"`},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement(%q): %v", tc.sql, err)
			}
			defer stmt.Release()
			got := runQueryStrings(t, stmt, snap, "orders")
			if strings.Join(got, ",") != strings.Join(tc.want, ",") {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func BenchmarkDecorrelateWhereScalarAggregate(b *testing.B) {
	snap := buildDecorrelateDB(b, 200, 10)
	const q = `SELECT o.id, o.budget FROM orders o WHERE o.budget > 18 * (SELECT AVG(l.amount) FROM lines l WHERE l.order_id = o.id AND l.status = 'paid') ORDER BY o.id`

	stmtUnnested := prepareWhereDecorrelateMode(b, q, false)
	defer stmtUnnested.Release()
	stmtNested := prepareWhereDecorrelateMode(b, q, true)
	defer stmtNested.Release()

	var exec Exec
	defer exec.Release()
	src := FromDatabase(snap, "orders")

	runAll := func(stmt *Statement) int {
		cur, err := stmt.RunInto(&exec, src, nil)
		if err != nil {
			b.Fatal(err)
		}
		n := 0
		for cur.Next() {
			n++
		}
		return n
	}

	wantRows := runAll(stmtNested)
	if gotRows := runAll(stmtUnnested); gotRows != wantRows {
		b.Fatalf("row count mismatch: unnested=%d nested=%d", gotRows, wantRows)
	}
	if wantRows == 0 {
		b.Fatalf("expected non-empty benchmark result set, got 0 rows")
	}

	b.Run("Unnested_LeftAggJoin", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if n := runAll(stmtUnnested); n != wantRows {
				b.Fatalf("got %d rows, want %d", n, wantRows)
			}
		}
	})
	b.Run("NestedLoop_Baseline", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if n := runAll(stmtNested); n != wantRows {
				b.Fatalf("got %d rows, want %d", n, wantRows)
			}
		}
	})
}
