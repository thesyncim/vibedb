package driver

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// columnPlanQueries run over the tables columnPlanSession fills. Every one has
// a column plan.
var columnPlanQueries = []string{
	`SELECT count(*) FROM items i JOIN orders o ON o.item_id = i.id`,
	`SELECT count(*), sum(o.qty), min(i.val), max(i.name) FROM items i JOIN orders o ON o.item_id = i.id WHERE o.status = 'paid'`,
	`SELECT i.grp, count(*), sum(i.val) FROM items i JOIN orders o ON o.item_id = i.id GROUP BY i.grp`,
	`SELECT i.grp, count(*) c FROM items i JOIN orders o ON o.item_id = i.id GROUP BY i.grp ORDER BY c DESC, 1 LIMIT 4 OFFSET 1`,
	`SELECT sum(o.qty * i.val), avg(o.qty + i.val) FROM items i JOIN orders o ON o.item_id = i.id`,
	`SELECT o.id, i.name, i.ok, i.big FROM orders o JOIN items i ON o.item_id = i.id WHERE i.val BETWEEN 10 AND 60 AND o.qty <> 3`,
	`SELECT o.id, i.name FROM orders o LEFT JOIN items i ON o.item_id = i.id AND i.val < 40`,
	`SELECT o.id, i.name FROM orders o LEFT JOIN items i ON o.item_id = i.id WHERE i.name IS NULL OR i.val > 90`,
	`SELECT c.name, count(i.id), sum(i.val), avg(i.val) FROM cats c LEFT JOIN items i ON i.grp = c.id AND i.val < 5 GROUP BY c.name ORDER BY c.name DESC`,
	`SELECT c.name, i.val, o.status FROM cats c JOIN items i ON i.grp = c.id JOIN orders o ON o.item_id = i.id WHERE o.qty = 2 ORDER BY 2 DESC, 1, 3, o.id LIMIT 30`,
	`SELECT a.id, b.id FROM items a JOIN items b ON a.val = b.val AND a.id < b.id ORDER BY a.id, b.id LIMIT 25`,
	`SELECT a.id FROM items a JOIN items b ON a.name = b.name AND a.grp = b.grp WHERE a.id <> b.id`,
	`SELECT a.id, c.id FROM items a, cats c WHERE a.name = c.name`,
	`SELECT i.id FROM items i JOIN cats c ON c.id = i.grp WHERE i.val > c.id * 9 ORDER BY i.id`,
	`SELECT count(*) FROM items i WHERE EXISTS (SELECT 1 FROM orders o WHERE o.item_id = i.id AND o.status = 'open')`,
	`SELECT i.id FROM items i WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.item_id = i.id AND o.qty > 2) ORDER BY i.id DESC NULLS LAST LIMIT 40`,
	`SELECT id FROM items WHERE grp IN (SELECT id FROM cats WHERE name <> 'c3') AND val > 20`,
	`SELECT id FROM items WHERE val > (SELECT avg(val) FROM items) ORDER BY id`,
	`SELECT id FROM items WHERE val <= (SELECT avg(qty) FROM orders WHERE qty > 100)`,
	`SELECT status, count(DISTINCT item_id), count(DISTINCT qty), sum(DISTINCT qty) FROM orders GROUP BY status`,
	`SELECT count(DISTINCT name), count(name), count(val), min(name) FROM items`,
	`SELECT grp, sum(val) FILTER (WHERE val > 50), count(*) FILTER (WHERE ok) FROM items GROUP BY grp ORDER BY grp NULLS FIRST`,
	`SELECT grp, avg(val)::int, sum(val) + count(*) FROM items GROUP BY grp HAVING count(*) > 3 ORDER BY 2, 1`,
	`SELECT CASE WHEN val < 20 THEN 'low' WHEN val < 70 THEN name ELSE 'high' END b, count(*) FROM items GROUP BY 1 ORDER BY 1`,
	`SELECT CASE grp WHEN 1 THEN 10 WHEN 2 THEN val END, count(*) FROM items GROUP BY 1`,
	`SELECT val % 7, val / 7, count(*) FROM items GROUP BY 1, 2 ORDER BY 1, 2`,
	`SELECT upper(name), lower(name), sum(length(name)) FROM items GROUP BY 1, 2`,
	`SELECT coalesce(name, 'none'), nullif(grp, 2), count(*) FROM items GROUP BY 1, 2`,
	`SELECT sum(length(name)), sum(abs(val - 50)), sum(-val) FROM items`,
	`SELECT count(*) FROM items WHERE name LIKE '%a%'`,
	`SELECT id FROM items WHERE name NOT LIKE 'n_1%' AND name LIKE 'n%'`,
	`SELECT ok, grp, count(*), max(big), sum(big) FROM items WHERE grp IN (1, 2, 5) OR name LIKE 'é%' GROUP BY ok, grp`,
	`WITH t AS (SELECT grp, sum(val) s, avg(val) a FROM items GROUP BY grp) SELECT c.name, t.s, t.a FROM t JOIN cats c ON c.id = t.grp ORDER BY t.a DESC, 1 LIMIT 5`,
	`SELECT x.n, count(*) FROM (SELECT item_id, count(*) n FROM orders GROUP BY item_id) x JOIN items i ON i.id = x.item_id GROUP BY x.n ORDER BY 1`,
	`SELECT i.id, i.note FROM items i JOIN orders o ON o.item_id = i.id WHERE NOT (i.ok OR i.val < 30)`,
}

func columnPlanSession(t *testing.T, rows int) *Session {
	_, session := openBenchSession(t, "column_plan.vdb")
	options := &session.conn.exec.Options
	options.ResultRows, options.ResultBytes, options.IntermediateBytes, options.MemoryBytes = 1<<20, 1<<30, 1<<30, 1<<30
	execSessionSQL(t, session, `CREATE TABLE items (id INT PRIMARY KEY, grp INT, val INT, name TEXT, ok BOOLEAN, big BIGINT, note NUMERIC)`)
	execSessionSQL(t, session, `CREATE TABLE orders (id INT PRIMARY KEY, item_id INT, qty INT, status TEXT)`)
	execSessionSQL(t, session, `CREATE TABLE cats (id INT PRIMARY KEY, name TEXT)`)
	rng := rand.New(rand.NewPCG(1, 2))
	null := func(value string) string {
		if rng.IntN(9) == 0 {
			return "NULL"
		}
		return value
	}
	names := []string{`'plain'`, `'it''s "quoted" \ and	tabbed'`, `'é ünï'`, `''`, `'Straße a'`, `'ABC'`}
	insert := func(table string, from, to int, row func(i int) string) {
		for from < to {
			var values []string
			for ; from < to && len(values) < 100; from++ {
				values = append(values, row(from))
			}
			execSessionSQL(t, session, `INSERT INTO `+table+` VALUES `+strings.Join(values, ","))
		}
	}
	insert("cats", 0, 12, func(i int) string { return fmt.Sprintf(`(%d, 'c%d')`, i, i%10) })
	item := func(i int) string {
		name := fmt.Sprintf(`'n%d'`, rng.IntN(max(40, rows/20)))
		if rng.IntN(max(3, rows/200)) == 0 {
			name = names[rng.IntN(len(names))]
		}
		return fmt.Sprintf(`(%d, %s, %s, %s, %s, %s, %s)`, i, null(fmt.Sprint(rng.IntN(12))), null(fmt.Sprint(rng.IntN(max(100, rows/10)))),
			null(name), null(fmt.Sprint(rng.IntN(2) == 0)), null(fmt.Sprint(rng.Int64N(1<<40)-1<<39)), null(fmt.Sprintf("%d.%d", i, rng.IntN(1000))))
	}
	order := func(i int) string {
		return fmt.Sprintf(`(%d, %s, %d, %s)`, i, null(fmt.Sprint(rng.IntN(rows+rows/8+1))), rng.IntN(6), null([]string{`'paid'`, `'open'`, `'void'`}[rng.IntN(3)]))
	}
	insert("items", 0, rows, item)
	insert("orders", 0, 2*rows, order)
	// Rows of leaves rewritten since, and rows still outside any leaf.
	execSessionSQL(t, session, `UPDATE items SET val = val + 1 WHERE id % 17 = 3`)
	execSessionSQL(t, session, `UPDATE items SET name = 'changed' WHERE id % 171 = 3`)
	execSessionSQL(t, session, `DELETE FROM orders WHERE id % 13 = 5`)
	insert("orders", 2*rows, 2*rows+20, order)
	return session
}

func TestColumnPlansMatchTheRowExecutor(t *testing.T) {
	for _, rows := range []int{0, 40, 1500, 40_000} {
		t.Run(fmt.Sprint(rows), func(t *testing.T) {
			session := columnPlanSession(t, rows)
			workers := 1
			for _, sql := range columnPlanQueries {
				prepared := prepareBenchSQL(t, session, sql)
				run := func(byRow bool) []string {
					session.conn.exec.Options.RowExecutor = byRow
					got := queryAllSessionRows(t, context.Background(), prepared)
					if columns := session.conn.exec.Stats.ColumnPlan; columns == byRow {
						t.Errorf("%s:\ncolumn plan ran = %v", sql, columns)
					}
					if !byRow {
						workers = max(workers, session.conn.exec.Stats.Workers)
					}
					if !strings.Contains(sql, "ORDER BY") {
						slices.Sort(got)
					}
					return got
				}
				want, got := run(true), run(false)
				if !slices.Equal(got, want) {
					t.Errorf("%s:\n got %d %q\nwant %d %q", sql, len(got), got[:min(5, len(got))], len(want), want[:min(5, len(want))])
				}
				if again := run(false); !slices.Equal(again, want) {
					t.Errorf("%s: a second run differs", sql)
				}
			}
			if rows == 40_000 && runtime.GOMAXPROCS(0) > 1 && workers == 1 {
				t.Error("no query ran on several cores")
			}
		})
	}
}
