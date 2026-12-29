package driver

import (
	"database/sql"
	"fmt"
	"reflect"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

type viewMergeMap map[string]query.SQLViewDefinition

func (m viewMergeMap) ResolveSQLView(name string) (query.SQLViewDefinition, bool, error) {
	definition, ok := m[name]
	return definition, ok, nil
}

// Every query over every view answers the same rows, in the same order and
// under the same names, from its views, from its views written as WITH
// queries, and from the text over stored tables that a cluster runs.
func TestMergedViewsAnswerAsTheirDefinitions(t *testing.T) {
	db := openTestDB(t)
	exec := func(text string) {
		t.Helper()
		if _, err := db.Exec(text); err != nil {
			t.Fatalf("%s: %v", text, err)
		}
	}
	exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, v INTEGER, s TEXT)`)
	exec(`INSERT INTO t VALUES (1,1,10,'x'),(2,1,20,'y'),(3,2,NULL,'x'),(4,2,40,NULL),(5,3,10,'z'),(6,3,60,'x')`)
	bodies := []string{
		`SELECT id AS x, v AS y FROM t`,
		`SELECT id AS x, g AS y FROM t WHERE g = 1 OR g = 3`,
		`SELECT u.v AS x, u.id AS y FROM t AS u WHERE NOT (u.g = 2) AND u.s IS NOT NULL`,
		`SELECT id AS y, v AS x FROM t WHERE s IN ('x', 'y') AND id BETWEEN 1 AND 5`,
		`SELECT id AS x, v + 1 AS y FROM t`,
		`SELECT g AS x, COUNT(*) AS y FROM t GROUP BY g`,
		`SELECT id AS x, v AS y FROM t ORDER BY id DESC LIMIT 3`,
		`SELECT DISTINCT g AS x, g AS y FROM t`,
		`SELECT a.id AS x, b.v AS y FROM t a JOIN t b ON a.g = b.id`,
		`SELECT id AS x, v AS y FROM t WHERE g IN (SELECT g FROM t WHERE v = 10)`,
		`SELECT id AS x, g AS y FROM t WHERE g = 1 UNION ALL SELECT id, v FROM t WHERE g = 2`,
	}
	definitions := viewMergeMap{}
	with := ""
	for i, body := range bodies {
		base := fmt.Sprintf("v%d", i)
		for _, view := range [][2]string{
			{base, body},
			{base + "n", "SELECT y AS x, x AS y FROM " + base + " WHERE x > 1"},
			{base + "m", "SELECT x, y FROM " + base + "n WHERE y < 5 OR x IS NULL"},
		} {
			exec("CREATE VIEW " + view[0] + " AS " + view[1])
			definitions[view[0]] = query.SQLViewDefinition{Name: view[0], Query: view[1]}
			with += ", " + view[0] + " AS (" + view[1] + ")"
		}
	}
	with = "WITH " + strings.TrimPrefix(with, ", ") + " "
	for name := range definitions {
		for _, outer := range []string{
			`SELECT * FROM $v ORDER BY x, y`,
			`SELECT y FROM $v ORDER BY y, x`,
			`SELECT x, y AS x2, x FROM $v AS w WHERE w.y = 1 OR w.x = 3 ORDER BY w.x, w.y`,
			`SELECT y AS x, x AS y FROM $v ORDER BY x, 2`,
			`SELECT *, x + 1 AS more FROM $v ORDER BY more, y`,
			`SELECT COUNT(*) AS n, SUM(y) AS total, MIN(x) AS least FROM $v WHERE x > 1`,
			`SELECT y, COUNT(DISTINCT x) AS n FROM $v GROUP BY y HAVING COUNT(*) > 0 ORDER BY y`,
			`SELECT DISTINCT y FROM $v ORDER BY y`,
			`SELECT DISTINCT ON (y) y, x FROM $v ORDER BY y, x`,
			`SELECT x, ROW_NUMBER() OVER (PARTITION BY y ORDER BY x) AS n FROM $v ORDER BY y, x`,
			`SELECT CASE WHEN x > 2 THEN y ELSE x END AS c FROM $v ORDER BY c, x, y`,
			`SELECT a.x, b.y FROM $v a JOIN $v b ON a.x = b.x ORDER BY a.x, b.y, a.y`,
			`SELECT a.x, t.s FROM t LEFT JOIN $v a ON a.x = t.id ORDER BY t.id, a.x, a.y`,
			`SELECT x FROM $v WHERE x IN (SELECT y FROM $v) ORDER BY x, y`,
			`SELECT id, (SELECT COUNT(*) FROM $v WHERE y = 1) AS n FROM t ORDER BY id`,
			`SELECT x FROM $v WHERE x = 1 UNION SELECT y FROM $v ORDER BY x`,
			`TABLE $v ORDER BY x, y LIMIT 3`,
			`WITH t AS (SELECT x, y FROM $v) SELECT y FROM t ORDER BY y, x`,
			`SELECT y FROM (SELECT x, y FROM $v WHERE x > 0) AS d WHERE y > 0 ORDER BY y, x LIMIT 3 OFFSET 1`,
			`SELECT x FROM $v ORDER BY y * 2 DESC, x LIMIT 2`,
		} {
			text := strings.ReplaceAll(outer, "$v", name)
			tree, err := sqlast.Parse(text)
			if err != nil {
				t.Fatalf("%s: %v", text, err)
			}
			if _, err := query.ExpandSQLViews(text, tree, definitions, query.SQLViewExpansionOptions{Merge: true}); err != nil {
				t.Fatalf("%s: %v", text, err)
			}
			printed, err := sqlast.AppendSelect(nil, tree)
			if err != nil {
				t.Fatalf("%s: %v", text, err)
			}
			again, err := sqlast.Parse(string(printed))
			if err != nil {
				t.Fatalf("%s\nprints %s: %v", text, printed, err)
			}
			// ORDER BY of a TABLE names output columns, and of the SELECT it becomes, columns.
			table := strings.HasPrefix(text, "TABLE")
			if reprinted, err := sqlast.AppendSelect(nil, again); err != nil || !table && string(reprinted) != string(printed) {
				t.Fatalf("%s\nprints   %s\nand then %s, %v", text, printed, reprinted, err)
			}
			want, wantErr := viewMergeRows(db.Query(text))
			got, gotErr := viewMergeRows(db.Query(string(printed)))
			if (gotErr == nil) != (wantErr == nil) || !reflect.DeepEqual(got, want) {
				t.Errorf("%s\nprints %s\ngot  %v, %v\nwant %v, %v", text, printed, got, gotErr, want, wantErr)
			}
			if !strings.HasPrefix(text, "WITH") {
				if cte, err := viewMergeRows(db.Query(with + text)); err == nil && !reflect.DeepEqual(got, cte) {
					t.Errorf("%s\nprints %s\ngot  %v\nwith %v", text, printed, got, cte)
				}
			}
			if wantErr != nil {
				t.Errorf("%s: %v", text, wantErr)
			}
		}
	}
}

// viewMergeRows reads the header and every row.
func viewMergeRows(rows *sql.Rows, err error) ([][]any, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	header := make([]any, len(names))
	for i, name := range names {
		header[i] = name
	}
	out := [][]any{header}
	for rows.Next() {
		row, targets := make([]any, len(names)), make([]any, len(names))
		for i := range row {
			targets[i] = &row[i]
		}
		if err := rows.Scan(targets...); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}
