package driver

import (
	"fmt"
	"strings"
	"testing"
)

func TestZZAggProbe(t *testing.T) {
	db := openTestDB(t)
	for _, s := range []string{
		"CREATE TABLE a(id INTEGER PRIMARY KEY, g INTEGER, v INTEGER)",
		"CREATE TABLE b(id INTEGER PRIMARY KEY, aid INTEGER, w INTEGER)",
		"INSERT INTO a VALUES (1,1,10),(2,1,20),(3,2,30),(4,2,NULL)",
		"INSERT INTO b VALUES (1,1,5),(2,1,6),(3,3,7)",
	} {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(s, err)
		}
	}
	for _, q := range []string{
		"SELECT COUNT(DISTINCT g) + 1 FROM a",
		"SELECT g, SUM(v) FILTER (WHERE v > 10) * 2 FROM a GROUP BY g ORDER BY g",
		"SELECT g, STRING_AGG(v::text, ',' ORDER BY v DESC) || '!' FROM a GROUP BY g ORDER BY g",
		"SELECT id, (SELECT SUM(w * 2) FROM b WHERE b.aid = a.id) FROM a ORDER BY id",
		"SELECT g, (SELECT COUNT(*) FROM b WHERE b.aid = a.g), SUM(v * 2) FROM a GROUP BY g ORDER BY g",
		"SELECT id, (SELECT (SELECT COUNT(*) FROM b WHERE b.aid = a.id) FROM b AS b2 LIMIT 1) FROM a ORDER BY id",
		"SELECT id, (SELECT MAX(b2.w) FROM b AS b2 WHERE EXISTS (SELECT 1 FROM b WHERE b.aid = a.id AND b.w = b2.w)) FROM a ORDER BY id",
	} {
		rows, err := db.Query(q)
		if err != nil {
			fmt.Printf("Q %s\n  ERR %v\n", q, err)
			continue
		}
		cols, _ := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			rows.Scan(ptrs...)
			out = append(out, fmt.Sprint(vals...))
		}
		err = rows.Err()
		rows.Close()
		fmt.Printf("Q %s\n  %s %v\n", q, strings.Join(out, " | "), err)
	}
}
