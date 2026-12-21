package driver

import (
	"fmt"
	"strings"
	"testing"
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
		{"SELECT g, COUNT(*) + 0 FROM a GROUP BY g HAVING COUNT(DISTINCT s) > 1 ORDER BY g", "g|?column? ; 1|3 ; 2|2"},
		{"SELECT g, (SELECT MAX(id) FROM a) - COUNT(DISTINCT v) FROM a GROUP BY g ORDER BY g", "g|?column? ; 1|3 ; 2|4"},
	} {
		rows, err := db.Query(tc.query)
		if err != nil {
			t.Fatalf("%s: %v", tc.query, err)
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
			t.Fatalf("%s: %v", tc.query, err)
		}
		rows.Close()
		if got := strings.Join(lines, " ; "); got != tc.want {
			t.Errorf("%s:\ngot  %s\nwant %s", tc.query, got, tc.want)
		}
	}
}
