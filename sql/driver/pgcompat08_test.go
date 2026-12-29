package driver

import (
	"database/sql"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func queryIntRows(t *testing.T, db *sql.DB, q string, args ...any) []int64 {
	t.Helper()
	rows, err := db.Query(q, args...)
	if err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			t.Fatalf("scan %q: %v", q, err)
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err %q: %v", q, err)
	}
	return out
}

func queryNullableIntRows(t *testing.T, db *sql.DB, q string, args ...any) []sql.NullInt64 {
	t.Helper()
	rows, err := db.Query(q, args...)
	if err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	defer rows.Close()
	var out []sql.NullInt64
	for rows.Next() {
		var v sql.NullInt64
		if err := rows.Scan(&v); err != nil {
			t.Fatalf("scan %q: %v", q, err)
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err %q: %v", q, err)
	}
	return out
}

func TestPGCompat08FetchWithTies(t *testing.T) {
	openBothCatalogs(t, func(t *testing.T, db *sql.DB) {
		for _, stmt := range []string{
			`CREATE TABLE scores (id INT PRIMARY KEY, grp TEXT, val INT)`,
			`INSERT INTO scores (id, grp, val) VALUES
				(1, 'a', 10),
				(2, 'a', 20),
				(3, 'b', 20),
				(4, 'b', 20),
				(5, 'c', 30),
				(6, 'c', NULL),
				(7, 'c', NULL)`,
		} {
			if _, err := db.Exec(stmt); err != nil {
				t.Fatalf("exec %q: %v", stmt, err)
			}
		}

		cases := []struct {
			name string
			sql  string
			args []any
			want []int64
		}{
			{
				name: "basic asc tie",
				sql:  `SELECT id FROM scores WHERE val IS NOT NULL ORDER BY val ASC, id ASC FETCH FIRST 2 ROWS WITH TIES`,
				want: []int64{1, 2},
			},
			{
				name: "tie on single key asc",
				sql:  `SELECT id FROM scores WHERE val IS NOT NULL ORDER BY val ASC FETCH FIRST 2 ROWS WITH TIES`,
				want: []int64{1, 2, 3, 4},
			},
			{
				name: "tie on single key desc",
				sql:  `SELECT id FROM scores WHERE val IS NOT NULL ORDER BY val DESC FETCH NEXT 2 ROWS WITH TIES`,
				want: []int64{5, 2, 3, 4},
			},
			{
				name: "implicit single row with ties",
				sql:  `SELECT id FROM scores WHERE val >= 20 ORDER BY val ASC FETCH FIRST ROW WITH TIES`,
				want: []int64{2, 3, 4},
			},
			{
				name: "zero rows with ties",
				sql:  `SELECT id FROM scores ORDER BY val ASC FETCH FIRST 0 ROWS WITH TIES`,
				want: nil,
			},
			{
				name: "offset plus fetch with ties",
				sql:  `SELECT id FROM scores WHERE val IS NOT NULL ORDER BY val ASC OFFSET 1 ROW FETCH NEXT 1 ROW WITH TIES`,
				want: []int64{2, 3, 4},
			},
			{
				name: "nulls first tie",
				sql:  `SELECT id FROM scores ORDER BY val ASC NULLS FIRST FETCH FIRST 1 ROW WITH TIES`,
				want: []int64{6, 7},
			},
			{
				name: "nulls last tie",
				sql:  `SELECT id FROM scores ORDER BY val DESC NULLS LAST FETCH FIRST 1 ROW WITH TIES`,
				want: []int64{5},
			},
			{
				name: "nulls last extending into nulls",
				sql:  `SELECT id FROM scores ORDER BY val ASC NULLS LAST FETCH FIRST 6 ROWS WITH TIES`,
				want: []int64{1, 2, 3, 4, 5, 6, 7},
			},
			{
				name: "limit exceeds row count",
				sql:  `SELECT id FROM scores WHERE val IS NOT NULL ORDER BY val ASC FETCH FIRST 20 ROWS WITH TIES`,
				want: []int64{1, 2, 3, 4, 5},
			},
			{
				name: "parameterized fetch with ties",
				sql:  `SELECT id FROM scores WHERE val IS NOT NULL ORDER BY val ASC FETCH FIRST ? ROWS WITH TIES`,
				args: []any{int64(2)},
				want: []int64{1, 2, 3, 4},
			},
			{
				name: "parameterized zero fetch with ties",
				sql:  `SELECT id FROM scores ORDER BY val ASC FETCH FIRST ? ROWS WITH TIES`,
				args: []any{int64(0)},
				want: nil,
			},
			{
				name: "multi-key order by tie",
				sql:  `SELECT id FROM scores WHERE val IS NOT NULL ORDER BY grp ASC, val DESC FETCH FIRST 3 ROWS WITH TIES`,
				want: []int64{2, 1, 3, 4},
			},
			{
				name: "union all with ties",
				sql:  `SELECT val FROM scores WHERE id IN (1, 2) UNION ALL SELECT val FROM scores WHERE id IN (3, 4, 5) ORDER BY val ASC FETCH FIRST 2 ROWS WITH TIES`,
				want: []int64{10, 20, 20, 20},
			},
			{
				name: "union all offset with ties",
				sql:  `SELECT val FROM scores WHERE id IN (1, 2) UNION ALL SELECT val FROM scores WHERE id IN (3, 4, 5) ORDER BY val ASC OFFSET 1 ROW FETCH NEXT 1 ROW WITH TIES`,
				want: []int64{20, 20, 20},
			},
			{
				name: "intersect with ties",
				sql:  `SELECT id FROM scores WHERE val = 20 INTERSECT SELECT id FROM scores WHERE val >= 20 ORDER BY id ASC FETCH FIRST 2 ROWS WITH TIES`,
				want: []int64{2, 3},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got := queryIntRows(t, db, tc.sql, tc.args...)
				if len(got) == 0 && len(tc.want) == 0 {
					return
				}
				// For single-key ties, row order among tied rows is unspecified; compare sorted multiset?
				// Check exact prefix length and exact ID set.
				if !reflect.DeepEqual(got, tc.want) {
					// Allow any permutation within tied groups for single-key tests.
					if tc.name == "tie on single key asc" || tc.name == "tie on single key desc" ||
						tc.name == "implicit single row with ties" || tc.name == "offset plus fetch with ties" ||
						tc.name == "nulls first tie" || tc.name == "nulls last extending into nulls" ||
						tc.name == "limit exceeds row count" || tc.name == "parameterized fetch with ties" ||
						tc.name == "multi-key order by tie" {
						if sameMultiset(got, tc.want) {
							return
						}
					}
					t.Fatalf("got %v, want %v", got, tc.want)
				}
			})
		}

		// WITH TIES without ORDER BY must fail with 42601.
		if _, err := db.Query(`SELECT id FROM scores FETCH FIRST 2 ROWS WITH TIES`); err == nil {
			t.Fatal("expected error for FETCH ... WITH TIES without ORDER BY")
		} else if !strings.Contains(err.Error(), "ORDER BY") {
			t.Fatalf("unexpected error: %v", err)
		}

		// Scalar subquery with FETCH FIRST 1 ROW WITH TIES must fail with cardinality violation when tied.
		var v int64
		if err := db.QueryRow(`SELECT (SELECT id FROM scores WHERE val = 20 ORDER BY val FETCH FIRST 1 ROW WITH TIES)`).Scan(&v); err == nil {
			t.Fatal("expected cardinality violation for tied scalar subquery WITH TIES")
		}

		// SELECT * with ORDER BY ... FETCH FIRST ... WITH TIES
		rows, err := db.Query(`SELECT * FROM scores WHERE val IS NOT NULL ORDER BY val ASC FETCH FIRST 2 ROWS WITH TIES`)
		if err != nil {
			t.Fatalf("SELECT * WITH TIES: %v", err)
		}
		count := 0
		for rows.Next() {
			var id int64
			var grp string
			var val sql.NullInt64
			if err := rows.Scan(&id, &grp, &val); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			count++
		}
		rows.Close()
		if count != 4 {
			t.Fatalf("SELECT * WITH TIES returned %d rows, want 4", count)
		}
	})
}

func sameMultiset(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	counts := make(map[int64]int, len(a))
	for _, x := range a {
		counts[x]++
	}
	for _, x := range b {
		counts[x]--
		if counts[x] < 0 {
			return false
		}
	}
	return true
}

func TestPGCompat08ThreeValuedNullComparisons(t *testing.T) {
	openBothCatalogs(t, func(t *testing.T, db *sql.DB) {
		for _, stmt := range []string{
			`CREATE TABLE n (id INT PRIMARY KEY, x INT, s TEXT)`,
			`INSERT INTO n (id, x, s) VALUES (1, 10, 'a'), (2, NULL, NULL), (3, 30, 'c')`,
		} {
			if _, err := db.Exec(stmt); err != nil {
				t.Fatalf("exec %q: %v", stmt, err)
			}
		}

		for _, op := range []string{"=", "!=", "<>", "<", "<=", ">", ">="} {
			t.Run("where_"+op, func(t *testing.T) {
				if got := queryIntRows(t, db, fmt.Sprintf(`SELECT id FROM n WHERE x %s NULL ORDER BY id`, op)); len(got) != 0 {
					t.Fatalf("WHERE x %s NULL returned %v, want empty", op, got)
				}
				if got := queryIntRows(t, db, fmt.Sprintf(`SELECT id FROM n WHERE NOT (x %s NULL) ORDER BY id`, op)); len(got) != 0 {
					t.Fatalf("WHERE NOT (x %s NULL) returned %v, want empty", op, got)
				}
				if got := queryIntRows(t, db, fmt.Sprintf(`SELECT id FROM n WHERE s %s NULL ORDER BY id`, op)); len(got) != 0 {
					t.Fatalf("WHERE s %s NULL returned %v, want empty", op, got)
				}
				if got := queryIntRows(t, db, fmt.Sprintf(`SELECT id FROM n WHERE NULL %s x ORDER BY id`, op)); len(got) != 0 {
					t.Fatalf("WHERE NULL %s x returned %v, want empty", op, got)
				}
			})
		}

		// 3VL truth tests
		if got := queryIntRows(t, db, `SELECT id FROM n WHERE (x = NULL) IS UNKNOWN ORDER BY id`); !reflect.DeepEqual(got, []int64{1, 2, 3}) {
			t.Fatalf("(x = NULL) IS UNKNOWN = %v, want [1 2 3]", got)
		}
		if got := queryIntRows(t, db, `SELECT id FROM n WHERE (x = NULL) IS NOT TRUE ORDER BY id`); !reflect.DeepEqual(got, []int64{1, 2, 3}) {
			t.Fatalf("(x = NULL) IS NOT TRUE = %v, want [1 2 3]", got)
		}
		if got := queryIntRows(t, db, `SELECT id FROM n WHERE (x = NULL) IS FALSE ORDER BY id`); len(got) != 0 {
			t.Fatalf("(x = NULL) IS FALSE = %v, want empty", got)
		}
		if got := queryIntRows(t, db, `SELECT id FROM n WHERE (x = NULL) IS TRUE ORDER BY id`); len(got) != 0 {
			t.Fatalf("(x = NULL) IS TRUE = %v, want empty", got)
		}
		if got := queryIntRows(t, db, `SELECT id FROM n WHERE (x = NULL) IS NOT FALSE ORDER BY id`); !reflect.DeepEqual(got, []int64{1, 2, 3}) {
			t.Fatalf("(x = NULL) IS NOT FALSE = %v, want [1 2 3]", got)
		}
		if got := queryIntRows(t, db, `SELECT id FROM n WHERE x = NULL OR id = 1 ORDER BY id`); !reflect.DeepEqual(got, []int64{1}) {
			t.Fatalf("x = NULL OR id = 1 = %v, want [1]", got)
		}
		if got := queryIntRows(t, db, `SELECT id FROM n WHERE x = NULL AND id = 1 ORDER BY id`); len(got) != 0 {
			t.Fatalf("x = NULL AND id = 1 = %v, want empty", got)
		}
		if got := queryIntRows(t, db, `SELECT id FROM n WHERE CASE WHEN x = NULL THEN 1 ELSE 2 END = 2 ORDER BY id`); !reflect.DeepEqual(got, []int64{1, 2, 3}) {
			t.Fatalf("CASE WHEN x = NULL = %v, want [1 2 3]", got)
		}
		if got := queryIntRows(t, db, `SELECT id FROM n WHERE CASE WHEN x = NULL THEN 1 WHEN x IS NULL THEN 2 ELSE 3 END = 2 ORDER BY id`); !reflect.DeepEqual(got, []int64{2}) {
			t.Fatalf("CASE WHEN x = NULL / IS NULL = %v, want [2]", got)
		}

		// SELECT list projection of x = NULL and NOT (x = NULL) must be SQL NULL.
		rows, err := db.Query(`SELECT x = NULL, NOT (x = NULL), (x = NULL) IS UNKNOWN, (x = NULL) IS NOT TRUE, (x = NULL) IS FALSE FROM n ORDER BY id`)
		if err != nil {
			t.Fatalf("SELECT 3VL list: %v", err)
		}
		defer rows.Close()
		rowCount := 0
		for rows.Next() {
			var eq, notEq sql.NullBool
			var isUnk, isNotTrue, isFalse bool
			if err := rows.Scan(&eq, &notEq, &isUnk, &isNotTrue, &isFalse); err != nil {
				t.Fatal(err)
			}
			if eq.Valid {
				t.Fatalf("row %d: x = NULL was %v, want NULL", rowCount, eq.Bool)
			}
			if notEq.Valid {
				t.Fatalf("row %d: NOT (x = NULL) was %v, want NULL", rowCount, notEq.Bool)
			}
			if !isUnk || !isNotTrue || isFalse {
				t.Fatalf("row %d: IS UNKNOWN=%v IS NOT TRUE=%v IS FALSE=%v", rowCount, isUnk, isNotTrue, isFalse)
			}
			rowCount++
		}
		if rowCount != 3 {
			t.Fatalf("got %d rows, want 3", rowCount)
		}

		// Row-value comparisons with NULL
		if got := queryIntRows(t, db, `SELECT id FROM n WHERE (id, x) = (1, NULL) ORDER BY id`); len(got) != 0 {
			t.Fatalf("(id, x) = (1, NULL) = %v, want empty", got)
		}
		if got := queryIntRows(t, db, `SELECT id FROM n WHERE (id, x) <> (1, NULL) ORDER BY id`); !reflect.DeepEqual(got, []int64{2, 3}) {
			t.Fatalf("(id, x) <> (1, NULL) = %v, want [2 3]", got)
		}

		// UPDATE / DELETE with x = NULL affect 0 rows.
		res, err := db.Exec(`UPDATE n SET x = 999 WHERE x = NULL`)
		if err != nil {
			t.Fatalf("UPDATE WHERE x = NULL: %v", err)
		}
		if affected, _ := res.RowsAffected(); affected != 0 {
			t.Fatalf("UPDATE WHERE x = NULL affected %d rows, want 0", affected)
		}
		res, err = db.Exec(`DELETE FROM n WHERE x = NULL`)
		if err != nil {
			t.Fatalf("DELETE WHERE x = NULL: %v", err)
		}
		if affected, _ := res.RowsAffected(); affected != 0 {
			t.Fatalf("DELETE WHERE x = NULL affected %d rows, want 0", affected)
		}

		// HAVING COUNT(*) = NULL returns 0 groups.
		if got := queryIntRows(t, db, `SELECT id FROM n GROUP BY id HAVING COUNT(*) = NULL`); len(got) != 0 {
			t.Fatalf("HAVING COUNT(*) = NULL = %v, want empty", got)
		}
	})
}

func TestPGCompat08MultiLevelCorrelatedSubqueries(t *testing.T) {
	openBothCatalogs(t, func(t *testing.T, db *sql.DB) {
		for _, stmt := range []string{
			`CREATE TABLE lvl_a (id INT PRIMARY KEY, tag TEXT, need INT)`,
			`CREATE TABLE lvl_b (id INT PRIMARY KEY, aid INT, code INT)`,
			`CREATE TABLE lvl_c (id INT PRIMARY KEY, bid INT, aid INT, score INT)`,
			`CREATE TABLE lvl_d (id INT PRIMARY KEY, cid INT, aid INT, label TEXT)`,
			`INSERT INTO lvl_a VALUES (1, 'alpha', 100), (2, 'beta', 200), (3, 'gamma', NULL)`,
			`INSERT INTO lvl_b VALUES (10, 1, 5), (11, 1, 6), (20, 2, 7), (30, 99, 8)`,
			`INSERT INTO lvl_c VALUES
				(100, 10, 1, 50),
				(101, 10, 2, 60),
				(200, 20, 2, 70),
				(201, 20, 99, 80)`,
			`INSERT INTO lvl_d VALUES
				(1000, 100, 1, 'd-match-1'),
				(2000, 200, 2, 'd-match-2'),
				(3000, 201, 99, 'd-other')`,
		} {
			if _, err := db.Exec(stmt); err != nil {
				t.Fatalf("exec %q: %v", stmt, err)
			}
		}

		// 1. 2-level EXISTS referencing both parent (b) and grandparent (a).
		got := queryIntRows(t, db, `
			SELECT a.id FROM lvl_a AS a
			WHERE EXISTS (
				SELECT 1 FROM lvl_b AS b
				WHERE b.aid = a.id AND EXISTS (
					SELECT 1 FROM lvl_c AS c
					WHERE c.bid = b.id AND c.aid = a.id
				)
			)
			ORDER BY a.id`)
		if !reflect.DeepEqual(got, []int64{1, 2}) {
			t.Fatalf("2-level EXISTS (both levels) = %v, want [1 2]", got)
		}

		// 2. 2-level EXISTS referencing ONLY grandparent (middle query has no ref to a).
		got = queryIntRows(t, db, `
			SELECT a.id FROM lvl_a AS a
			WHERE EXISTS (
				SELECT 1 FROM lvl_b AS b
				WHERE b.code = 5 AND EXISTS (
					SELECT 1 FROM lvl_c AS c
					WHERE c.aid = a.id
				)
			)
			ORDER BY a.id`)
		if !reflect.DeepEqual(got, []int64{1, 2}) {
			t.Fatalf("2-level EXISTS (grandparent only) = %v, want [1 2]", got)
		}

		// 3. 2-level NOT EXISTS (a=3 has NULL/no match).
		got = queryIntRows(t, db, `
			SELECT a.id FROM lvl_a AS a
			WHERE NOT EXISTS (
				SELECT 1 FROM lvl_b AS b
				WHERE b.aid = a.id AND EXISTS (
					SELECT 1 FROM lvl_c AS c
					WHERE c.bid = b.id AND c.aid = a.id AND c.score >= 70
				)
			)
			ORDER BY a.id`)
		if !reflect.DeepEqual(got, []int64{1, 3}) {
			t.Fatalf("2-level NOT EXISTS = %v, want [1 3]", got)
		}

		// 4. 2-level scalar subquery in SELECT list (middle references b.id, inner references a.id).
		nullInts := queryNullableIntRows(t, db, `
			SELECT (
				SELECT (
					SELECT c.score FROM lvl_c AS c
					WHERE c.bid = b.id AND c.aid = a.id
				)
				FROM lvl_b AS b
				WHERE b.aid = a.id AND b.id IN (10, 20)
			)
			FROM lvl_a AS a
			ORDER BY a.id`)
		wantNullInts := []sql.NullInt64{
			{Int64: 50, Valid: true},
			{Int64: 70, Valid: true},
			{Valid: false},
		}
		if !reflect.DeepEqual(nullInts, wantNullInts) {
			t.Fatalf("2-level scalar subquery = %+v, want %+v", nullInts, wantNullInts)
		}

		// 5. 2-level scalar subquery where middle query does NOT reference grandparent directly.
		nullInts = queryNullableIntRows(t, db, `
			SELECT (
				SELECT (
					SELECT c.id FROM lvl_c AS c
					WHERE c.aid = a.id AND c.bid = b.id
				)
				FROM lvl_b AS b
				WHERE b.id = 10
			)
			FROM lvl_a AS a
			ORDER BY a.id`)
		wantNullInts = []sql.NullInt64{
			{Int64: 100, Valid: true},
			{Int64: 101, Valid: true},
			{Valid: false},
		}
		if !reflect.DeepEqual(nullInts, wantNullInts) {
			t.Fatalf("2-level scalar subquery (grandparent only) = %+v, want %+v", nullInts, wantNullInts)
		}

		// 6. 2-level EXISTS with nested correlated scalar subquery referencing grandparent.
		got = queryIntRows(t, db, `
			SELECT a.id FROM lvl_a AS a
			WHERE EXISTS (
				SELECT 1 FROM lvl_b AS b
				WHERE b.aid = a.id
				  AND (SELECT c.score FROM lvl_c AS c WHERE c.bid = b.id AND c.aid = a.id) = 70
			)
			ORDER BY a.id`)
		if !reflect.DeepEqual(got, []int64{2}) {
			t.Fatalf("2-level EXISTS with nested scalar subquery = %v, want [2]", got)
		}

		// 7. 3-level correlated EXISTS (great-grandchild referencing great-grandparent!).
		got = queryIntRows(t, db, `
			SELECT a.id FROM lvl_a AS a
			WHERE EXISTS (
				SELECT 1 FROM lvl_b AS b
				WHERE b.aid = a.id AND EXISTS (
					SELECT 1 FROM lvl_c AS c
					WHERE c.bid = b.id AND EXISTS (
						SELECT 1 FROM lvl_d AS d
						WHERE d.cid = c.id AND d.aid = a.id
					)
				)
			)
			ORDER BY a.id`)
		if !reflect.DeepEqual(got, []int64{1, 2}) {
			t.Fatalf("3-level EXISTS = %v, want [1 2]", got)
		}

		// 8. 3-level correlated scalar subquery in SELECT list!
		rows, err := db.Query(`
			SELECT a.id, (
				SELECT (
					SELECT (
						SELECT d.label FROM lvl_d AS d WHERE d.cid = c.id AND d.aid = a.id
					)
					FROM lvl_c AS c WHERE c.bid = b.id AND c.aid = a.id
				)
				FROM lvl_b AS b WHERE b.aid = a.id AND b.id IN (10, 20)
			)
			FROM lvl_a AS a
			ORDER BY a.id`)
		if err != nil {
			t.Fatalf("3-level scalar subquery: %v", err)
		}
		defer rows.Close()
		var gotLabels []sql.NullString
		for rows.Next() {
			var id int64
			var label sql.NullString
			if err := rows.Scan(&id, &label); err != nil {
				t.Fatal(err)
			}
			gotLabels = append(gotLabels, label)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		wantLabels := []sql.NullString{
			{String: "d-match-1", Valid: true},
			{String: "d-match-2", Valid: true},
			{Valid: false},
		}
		if !reflect.DeepEqual(gotLabels, wantLabels) {
			t.Fatalf("3-level scalar subquery = %+v, want %+v", gotLabels, wantLabels)
		}

		// 9. Multi-level correlation with bound placeholders at each level.
		got = queryIntRows(t, db, `
			SELECT a.id FROM lvl_a AS a
			WHERE EXISTS (
				SELECT 1 FROM lvl_b AS b
				WHERE b.aid = a.id AND b.code >= ? AND EXISTS (
					SELECT 1 FROM lvl_c AS c
					WHERE c.bid = b.id AND c.aid = a.id AND c.score >= ?
				)
			)
			ORDER BY a.id`, int64(5), int64(60))
		if !reflect.DeepEqual(got, []int64{2}) {
			t.Fatalf("2-level EXISTS with params = %v, want [2]", got)
		}

		// 10. Multi-level correlation with NULL outer column (3VL -> no match).
		got = queryIntRows(t, db, `
			SELECT a.id FROM lvl_a AS a
			WHERE EXISTS (
				SELECT 1 FROM lvl_b AS b
				WHERE EXISTS (
					SELECT 1 FROM lvl_c AS c
					WHERE c.score = a.need
				)
			)
			ORDER BY a.id`)
		if len(got) != 0 {
			t.Fatalf("2-level EXISTS with NULL outer column = %v, want empty", got)
		}
	})
}
