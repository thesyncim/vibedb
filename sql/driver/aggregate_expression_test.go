package driver

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// An expression may read DISTINCT, FILTER, ordered and other extended
// aggregates, alone or with plain ones, in the select list, ORDER BY and
// HAVING. Every result and header is PostgreSQL 16's.
func TestExpressionsOverExtendedAggregates(t *testing.T) {
	db := openTestDB(t)
	for _, s := range []string{
		"CREATE TABLE a(id INTEGER PRIMARY KEY, g INTEGER, v INTEGER, s TEXT)",
		"INSERT INTO a VALUES (1,1,10,'x'),(2,1,20,'y'),(3,2,30,'x'),(4,2,NULL,'z'),(5,1,10,'x')",
	} {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(s, err)
		}
	}
	for _, tc := range []struct{ query, want string }{
		{"SELECT COUNT(DISTINCT g) + 1 FROM a", "?column? ; 3"},
		{"SELECT g, SUM(v) FILTER (WHERE v > 10) * 2 AS dbl FROM a GROUP BY g ORDER BY g", "g|dbl ; 1|40 ; 2|60"},
		{"SELECT g, STRING_AGG(s, ',' ORDER BY id DESC) || '!' FROM a GROUP BY g ORDER BY g", "g|?column? ; 1|x,y,x! ; 2|z,x!"},
		{"SELECT g * 10 + COUNT(DISTINCT v), SUM(v) - MIN(v) FROM a GROUP BY g ORDER BY 1", "?column?|?column? ; 12|30 ; 21|0"},
		{"SELECT g FROM a GROUP BY g HAVING COUNT(DISTINCT s) + 1 > 2 ORDER BY g", "g ; 1 ; 2"},
		{"SELECT g, BOOL_AND(v > 5) OR g = 2, (ARRAY_AGG(v ORDER BY id))[2] + 1 FROM a GROUP BY g ORDER BY COUNT(DISTINCT s) * -1, g", "g|?column?|?column? ; 1|true|21 ; 2|true|NULL"},
		{"SELECT COALESCE(SUM(v) FILTER (WHERE s = 'q'), 0) FROM a", "coalesce ; 0"},
		{"SELECT DISTINCT COUNT(DISTINCT s) + 0 FROM a GROUP BY g", "?column? ; 2"},
		{"SELECT g, COUNT(DISTINCT v) + 1 FROM a GROUP BY g ORDER BY g LIMIT 1 OFFSET 1", "g|?column? ; 2|2"},
		{"SELECT COUNT(DISTINCT g) + 1 FROM a WHERE id > 100", "?column? ; 1"},
		{"SELECT g, COUNT(DISTINCT s) * 2 FROM a GROUP BY g HAVING SUM(v) FILTER (WHERE v > 10) + 1 > 30 ORDER BY g", "g|?column? ; 2|4"},
		{"SELECT g FROM a GROUP BY g HAVING COUNT(DISTINCT s) * 10 >= SUM(v) ORDER BY g", "g"},
		{"SELECT g FROM a GROUP BY g HAVING COUNT(DISTINCT s) > 1 AND COUNT(*) + 0 = 3", "g ; 1"},
		{"SELECT g FROM a GROUP BY g HAVING COUNT(DISTINCT v) = 0 + 1", "g ; 2"},
		{"SELECT g FROM a GROUP BY g HAVING COUNT(DISTINCT v) IN (1, 0 + 3)", "g ; 2"},
		{"SELECT g FROM a GROUP BY g HAVING COUNT(DISTINCT v) BETWEEN 1 AND 0 + 1", "g ; 2"},
		{"SELECT g FROM a GROUP BY g HAVING COUNT(DISTINCT v) IS DISTINCT FROM 1", "g ; 1"},
		{"SELECT g, (ARRAY_AGG(id ORDER BY id DESC))[1] = 5 FROM a GROUP BY g ORDER BY g", "g|?column? ; 1|true ; 2|false"},
		{"SELECT id FROM a WHERE (v) NOT IN (10) ORDER BY id", "id ; 2 ; 3"},
		{"WITH a AS (SELECT 9 AS id) SELECT x.id FROM public.a x WHERE id < 3 ORDER BY 1", "id ; 1 ; 2"},
		{"SELECT STRING_AGG(s, '''' ORDER BY id) AS joined FROM a WHERE id < 3", "joined ; x'y"},
		{"SELECT g, COUNT(*) + 0 FROM a GROUP BY g HAVING COUNT(DISTINCT s) > 1 ORDER BY g", "g|?column? ; 1|3 ; 2|2"},
		{"SELECT g, (SELECT MAX(id) FROM a) - COUNT(DISTINCT v) FROM a GROUP BY g ORDER BY g", "g|?column? ; 1|3 ; 2|4"},
	} {
		if got := aggregateTranscript(t, db, tc.query); got != tc.want {
			t.Errorf("%s:\ngot  %s\nwant %s", tc.query, got, tc.want)
		}
	}
}

// These read as another function, or as a typeless array, in earlier parsers.
func TestAggregateFormsRefused(t *testing.T) {
	for _, query := range []string{
		"SELECT BOOL_OR(v > 1) OVER () FROM a",
		"SELECT STRING_AGG(s, ',') OVER () FROM a",
		"SELECT SUM(v ORDER BY id) OVER () FROM a",
		"SELECT id FROM a WHERE s ?| ARRAY[]",
	} {
		if _, err := sqlast.ParseStatement(query); err == nil {
			t.Errorf("%s was accepted", query)
		}
	}
}

// aggregateTranscript renders a query's header and rows as psql -A does,
// rows separated by " ; " and NULL spelled out.
func aggregateTranscript(t *testing.T, db *sql.DB, query string) string {
	t.Helper()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	lines := []string{strings.Join(cols, "|")}
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		cells := make([]string, len(vals))
		for i, v := range vals {
			switch v := v.(type) {
			case nil:
				cells[i] = "NULL"
			case []byte:
				cells[i] = string(v)
			default:
				cells[i] = fmt.Sprint(v)
			}
		}
		lines = append(lines, strings.Join(cells, "|"))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	rows.Close()
	return strings.Join(lines, " ; ")
}

// A correlated value subquery over the group's key shares a statement with
// an aggregate over an expression or an expression over an extended
// aggregate. Every result is PostgreSQL 16's.
func TestCorrelatedSubqueryBesideStagedAggregates(t *testing.T) {
	db := openTestDB(t)
	for _, s := range []string{
		"CREATE TABLE a(id INTEGER PRIMARY KEY, g INTEGER, v INTEGER, s TEXT)",
		"INSERT INTO a VALUES (1,1,10,'x'),(2,1,20,'y'),(3,2,30,'x'),(4,2,NULL,'z'),(5,1,10,'x')",
		"CREATE TABLE b2(id INTEGER PRIMARY KEY, aid INTEGER, w INTEGER)",
		"INSERT INTO b2 VALUES (1,1,5),(2,1,6),(3,3,7),(4,2,1)",
	} {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(s, err)
		}
	}
	for _, tc := range []struct{ query, want string }{
		{"SELECT g, (SELECT COUNT(*) FROM b2 WHERE b2.aid = a.g) AS n, SUM(v * 2) FROM a GROUP BY g ORDER BY g", "g|n|sum ; 1|2|80 ; 2|1|60"},
		{"SELECT g, (SELECT MAX(w) FROM b2 WHERE b2.aid = a.g) + COUNT(DISTINCT s) AS m FROM a GROUP BY g ORDER BY g", "g|m ; 1|8 ; 2|3"},
		{"SELECT g, EXISTS (SELECT 1 FROM b2 WHERE b2.aid = a.g AND b2.w > 5) AS e, SUM(v + 1) FROM a GROUP BY g ORDER BY g", "g|e|sum ; 1|true|43 ; 2|false|31"},
	} {
		if got := aggregateTranscript(t, db, tc.query); got != tc.want {
			t.Errorf("%s:\ngot  %s\nwant %s", tc.query, got, tc.want)
		}
	}
}
