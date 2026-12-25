package pgwire

import (
	"strings"
	"testing"
)

// TestOutputsMatchPostgres holds what PostgreSQL 16 returns for each query:
// the column names, their types and the rows.
func TestOutputsMatchPostgres(t *testing.T) {
	c := connectSQLCatalog(t)
	for _, sql := range []string{
		`SET vibedb.typed_results = on`,
		`CREATE TABLE cats (id INT PRIMARY KEY, name TEXT NOT NULL, region INT NOT NULL)`,
		`INSERT INTO cats VALUES (1,'a',1),(2,'b c',2),(3,'d',1),(4,'e',2),(5,'f',3)`,
		`CREATE TABLE pets (id INT PRIMARY KEY, cat INT NOT NULL, age BIGINT NOT NULL)`,
		`INSERT INTO pets VALUES (1,1,10),(2,2,20)`,
	} {
		wireOK(t, c.query(sql))
	}
	for _, tc := range []struct {
		sql, names string
		oids       []int32
		rows       string
	}{
		{`SELECT upper(name), count(*) FROM cats GROUP BY upper(name) ORDER BY 1 LIMIT 2`, "upper count", []int32{oidText, oidInt8}, "A|1 B C|1"},
		{`SELECT CASE WHEN id < 3 THEN 'low' ELSE 'high' END, count(*) FROM cats GROUP BY 1 ORDER BY 1`, "case count", []int32{oidText, oidInt8}, "high|3 low|2"},
		{`SELECT string_agg(name, ',' ORDER BY id DESC) FROM cats`, "string_agg", []int32{oidText}, "f,e,d,b c,a"},
		{`SELECT array_agg(id ORDER BY id), array_agg(name ORDER BY id) FROM cats WHERE id < 4`, "array_agg array_agg", []int32{1007, 1009}, `{1,2,3}|{a,"b c",d}`},
		{`SELECT a FROM (SELECT region, array_agg(id ORDER BY id) a FROM cats GROUP BY region) t ORDER BY region LIMIT 1`, "a", []int32{1007}, "{1,3}"},
		{`SELECT region, 1, 'k', region + 1, string_agg(name, ',' ORDER BY id) FROM cats GROUP BY region ORDER BY region LIMIT 1`,
			"region ?column? ?column? ?column? string_agg", nil, "1|1|k|2|a,d"},
		{`SELECT (SELECT max(id) FROM cats), bool_and(id > 0) FROM cats`, "max bool_and", nil, "5|t"},
		{`SELECT (region + 1) * 2 FROM cats GROUP BY region + 1 ORDER BY 1`, "?column?", nil, "4 6 8"},
		{`SELECT region + 1 FROM cats GROUP BY region + 1 ORDER BY count(*), (region + 1) * -1`, "?column?", nil, "4 3 2"},
		{`SELECT region + 1, count(*) FROM cats GROUP BY region + 1 HAVING (region + 1) * 2 > 5 ORDER BY 1`, "?column? count", nil, "3|2 4|1"},
		{`SELECT c.name, p.age, max(p.id) OVER (ORDER BY p.id) FROM cats c JOIN pets p ON p.cat = c.id ORDER BY p.id`,
			"name age max", nil, "a|10|1 b c|20|2"},
		{`SELECT id::bigint, (id + 1)::int, -id, true, NULL FROM cats WHERE id = 1`, "id int4 ?column? ?column? ?column?", nil, "1|2|-1|t|"},
	} {
		msgs := c.query(tc.sql)
		wireOK(t, msgs)
		var names []string
		for i, col := range decodeRowDescription(t, find(t, msgs, msgRowDescription).body) {
			names = append(names, col.name)
			if tc.oids != nil && col.oid != tc.oids[i] {
				t.Errorf("%s: column %d has type %d, want %d", tc.sql, i, col.oid, tc.oids[i])
			}
		}
		if got := strings.Join(names, " "); got != tc.names {
			t.Errorf("%s: names %q, want %q", tc.sql, got, tc.names)
		}
		var rows []string
		for _, row := range rowsOf(t, msgs) {
			var cells []string
			for _, cell := range row {
				cells = append(cells, string(cell))
			}
			rows = append(rows, strings.Join(cells, "|"))
		}
		if got := strings.Join(rows, " "); got != tc.rows {
			t.Errorf("%s: rows %q, want %q", tc.sql, got, tc.rows)
		}
	}
}
