package query

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func runQueryStrings(t testing.TB, stmt *Statement, snap store.DatabaseSnapshot, table string) []string {
	t.Helper()
	var exec Exec
	defer exec.Release()
	cur, err := stmt.RunInto(&exec, FromDatabase(snap, table), nil)
	if err != nil {
		t.Fatalf("RunInto(%q): %v", stmt.text, err)
	}
	ncols := cur.Width()
	var out []string
	var buf []byte
	for cur.Next() {
		buf = buf[:0]
		for c := range ncols {
			if c > 0 {
				buf = append(buf, '|')
			}
			cell := cur.Cell(c)
			if cell.IsNull() {
				buf = append(buf, "NULL"...)
			} else {
				buf = cell.AppendJSON(buf)
			}
		}
		out = append(out, string(buf))
	}
	return out
}

func buildDecorrelateDB(t testing.TB, numOrders, linesPerOrder int) store.DatabaseSnapshot {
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
	for o := 1; o <= numOrders; o++ {
		if _, err := orders.Put(fmt.Appendf(nil, "o%d", o), []byte(fmt.Sprintf(`{"id":%d,"tenant":%d,"budget":1000}`, o, o%3))); err != nil {
			t.Fatal(err)
		}
		for l := 0; l < linesPerOrder; l++ {
			idx := (o-1)*linesPerOrder + l
			status := "paid"
			if l%2 == 1 {
				status = "open"
			}
			amt := fmt.Sprintf("%d", (l+1)*10)
			if l == 0 && o%7 == 0 {
				amt = "null"
			}
			if _, err := lines.Put(fmt.Appendf(nil, "l%d", idx), []byte(fmt.Sprintf(`{"id":%d,"order_id":%d,"tenant":%d,"status":%q,"amount":%s}`, idx, o, o%3, status, amt))); err != nil {
				t.Fatal(err)
			}
		}
	}
	return db.Snapshot()
}

func TestDecorrelateScalarAggregateParityAndNulls(t *testing.T) {
	var db store.Database
	orders, err := db.CreateTable("orders", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	lines, err := db.CreateTable("lines", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	// o1: 2 paid lines (10, 20), 1 open line (5)
	// o2: 1 line with NULL amount
	// o3: 0 matching lines
	// o4: NULL order key (must NOT match line with NULL order_id!)
	for k, doc := range map[string]string{
		"o1": `{"id":1,"tenant":10,"budget":100}`,
		"o2": `{"id":2,"tenant":10,"budget":50}`,
		"o3": `{"id":3,"tenant":20,"budget":25}`,
		"o4": `{"id":null,"tenant":10,"budget":10}`,
	} {
		if _, err := orders.Put([]byte(k), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	for k, doc := range map[string]string{
		"l1": `{"id":1,"order_id":1,"tenant":10,"status":"paid","amount":10}`,
		"l2": `{"id":2,"order_id":1,"tenant":10,"status":"paid","amount":20}`,
		"l3": `{"id":3,"order_id":1,"tenant":10,"status":"open","amount":5}`,
		"l4": `{"id":4,"order_id":2,"tenant":10,"status":"paid","amount":null}`,
		"l5": `{"id":5,"order_id":null,"tenant":10,"status":"paid","amount":999}`,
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
			name: "count_star_with_unmatched_and_null_keys",
			sql:  `SELECT o.id, (SELECT COUNT(*) FROM lines l WHERE l.order_id = o.id) AS cnt FROM orders o ORDER BY o.id`,
			want: []string{"1|3", "2|1", "3|0", "NULL|0"},
		},
		{
			name: "count_col_ignores_null_values",
			sql:  `SELECT o.id, (SELECT COUNT(l.amount) FROM lines l WHERE l.order_id = o.id) AS cnt FROM orders o ORDER BY o.id`,
			want: []string{"1|3", "2|0", "3|0", "NULL|0"},
		},
		{
			name: "sum_with_filter_and_nulls",
			sql:  `SELECT o.id, (SELECT SUM(l.amount) FROM lines l WHERE l.order_id = o.id AND l.status = 'paid') AS total FROM orders o ORDER BY o.id`,
			want: []string{"1|30", "2|NULL", "3|NULL", "NULL|NULL"},
		},
		{
			name: "min_max_avg",
			sql:  `SELECT o.id, (SELECT MIN(l.amount) FROM lines l WHERE l.order_id = o.id) AS mn, (SELECT MAX(l.amount) FROM lines l WHERE l.order_id = o.id) AS mx FROM orders o ORDER BY o.id`,
			want: []string{"1|5|20", "2|NULL|NULL", "3|NULL|NULL", "NULL|NULL|NULL"},
		},
		{
			name: "multi_key_correlation",
			sql:  `SELECT o.id, (SELECT COUNT(*) FROM lines l WHERE l.tenant = o.tenant AND l.order_id = o.id) AS cnt FROM orders o ORDER BY o.id`,
			want: []string{"1|3", "2|1", "3|0", "NULL|0"},
		},
		{
			name: "compound_expression_coalesce",
			sql:  `SELECT o.id, o.budget - COALESCE((SELECT SUM(l.amount) FROM lines l WHERE l.order_id = o.id AND l.status = 'paid'), 0) AS rem FROM orders o ORDER BY o.id`,
			want: []string{"1|70", "2|50", "3|25", "NULL|10"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement(%q): %v", tc.sql, err)
			}
			defer stmt.Release()
			// Confirm the rewrite turned it into a grouped LEFT JOIN (no scalar subquery remaining).
			if sc := stmt.scalarStatement(); sc != nil && sc.subqueries != nil && len(sc.subqueries.entries) > 0 {
				t.Fatalf("expected %s to decorrelate into LEFT JOIN, still has %d scalar subqueries", tc.name, len(sc.subqueries.entries))
			}
			got := runQueryStrings(t, stmt, snap, "orders")
			if strings.Join(got, ",") != strings.Join(tc.want, ",") {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDecorrelateExistsNotExistsInNotInNullLogic(t *testing.T) {
	snap := subqueryDatabase(t)
	cases := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "correlated_exists",
			sql:  `SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM customers c WHERE c.id = o.customer AND c.tier = 'pro') ORDER BY o.id`,
			want: []string{`"o1"`, `"o3"`},
		},
		{
			name: "correlated_not_exists_keeps_null_outer",
			sql:  `SELECT o.id FROM orders o WHERE NOT EXISTS (SELECT 1 FROM customers c WHERE c.id = o.customer AND c.tier = 'pro') ORDER BY o.id`,
			want: []string{`"o2"`, `"o4"`},
		},
		{
			name: "correlated_in",
			sql:  `SELECT o.id FROM orders o WHERE o.customer IN (SELECT c.id FROM customers c WHERE c.id = o.customer AND c.tier = 'pro') ORDER BY o.id`,
			want: []string{`"o1"`, `"o3"`},
		},
		{
			name: "correlated_not_in_null_empty_set_is_true",
			// For o4 (customer IS NULL), the correlated subquery returns 0 rows,
			// and SQL defines NULL NOT IN (empty set) = TRUE (matching PostgreSQL 16).
			sql:  `SELECT o.id FROM orders o WHERE o.customer NOT IN (SELECT c.id FROM customers c WHERE c.id = o.customer AND c.tier = 'free') ORDER BY o.id`,
			want: []string{`"o1"`, `"o3"`, `"o4"`},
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

	// Verify same-type 3-valued NOT IN with a NULL row returned by the correlated subquery:
	// o1: 7 NOT IN (7) -> FALSE; o2: 5 NOT IN (empty) -> TRUE; o3: 7 NOT IN (NULL) -> UNKNOWN; o4: NULL NOT IN (empty) -> TRUE.
	t.Run("correlated_not_in_null_member_is_unknown", func(t *testing.T) {
		var db store.Database
		ord, err := db.CreateTable("orders", store.Options{})
		if err != nil {
			t.Fatal(err)
		}
		cust, err := db.CreateTable("customers", store.Options{})
		if err != nil {
			t.Fatal(err)
		}
		for k, doc := range map[string]string{
			"o1": `{"id":"o1","cid":"c1","val":7}`,
			"o2": `{"id":"o2","cid":"c2","val":5}`,
			"o3": `{"id":"o3","cid":"c3","val":7}`,
			"o4": `{"id":"o4","cid":null,"val":null}`,
		} {
			if _, err := ord.Put([]byte(k), []byte(doc)); err != nil {
				t.Fatal(err)
			}
		}
		for k, doc := range map[string]string{
			"c1": `{"id":"c1","tier":"pro","val":7}`,
			"c2": `{"id":"c2","tier":"free","val":9}`,
			"c3": `{"id":"c3","tier":"pro","val":null}`,
		} {
			if _, err := cust.Put([]byte(k), []byte(doc)); err != nil {
				t.Fatal(err)
			}
		}
		stmt, err := PrepareStatement(`SELECT o.id FROM orders o WHERE o.val NOT IN (SELECT c.val FROM customers c WHERE c.id = o.cid AND c.tier = 'pro') ORDER BY o.id`)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()
		got := runQueryStrings(t, stmt, db.Snapshot(), "orders")
		want := []string{`"o2"`, `"o4"`}
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("got %v, want %v", got, want)
		}
	})
}

func BenchmarkDecorrelatedScalarAggregate(b *testing.B) {
	snap := buildDecorrelateDB(b, 200, 10)
	// Decorrelated: rewritten into single-pass grouped LEFT JOIN (O(N+M)).
	stmtDecor, err := PrepareStatement(
		`SELECT o.id, (SELECT SUM(l.amount) FROM lines l WHERE l.order_id = o.id AND l.status = 'paid') AS total FROM orders o ORDER BY o.id`,
	)
	if err != nil {
		b.Fatal(err)
	}
	defer stmtDecor.Release()

	// Non-decorrelated baseline: HAVING TRUE blocks decorrelation and forces per-row O(N*M) nested execution.
	stmtNested, err := PrepareStatement(
		`SELECT o.id, (SELECT SUM(l.amount) FROM lines l WHERE l.order_id = o.id AND l.status = 'paid' HAVING COUNT(*) >= 0) AS total FROM orders o ORDER BY o.id`,
	)
	if err != nil {
		b.Fatal(err)
	}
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

	b.Run("Decorrelated_LeftAggJoin", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if n := runAll(stmtDecor); n != 200 {
				b.Fatalf("got %d rows, want 200", n)
			}
		}
	})
	b.Run("NestedLoop_Baseline", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if n := runAll(stmtNested); n != 200 {
				b.Fatalf("got %d rows, want 200", n)
			}
		}
	})
}
