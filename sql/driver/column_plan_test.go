package driver

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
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
	`SELECT id, row_number() OVER (ORDER BY val DESC, id), rank() OVER (PARTITION BY grp ORDER BY val DESC), dense_rank() OVER (PARTITION BY grp ORDER BY val DESC NULLS LAST) FROM items ORDER BY id`,
	`SELECT id, val, lag(val) OVER (ORDER BY id), lead(name, 3) OVER (ORDER BY id), lag(id, 2, -5) OVER (ORDER BY id) FROM items ORDER BY id LIMIT 20 OFFSET 3`,
	`SELECT id, sum(val) OVER (ORDER BY id), avg(big) OVER (ORDER BY id), count(name) OVER (ORDER BY id), count(*) OVER () FROM items ORDER BY id`,
	`SELECT id, sum(val) OVER (ORDER BY val), count(*) OVER (ORDER BY val), max(id) OVER (ORDER BY val) FROM items ORDER BY val, id LIMIT 10`,
	`SELECT val, sum(val) OVER (ORDER BY val), count(*) OVER (ORDER BY val) FROM items ORDER BY val LIMIT 10`,
	`SELECT id, min(name) OVER w, max(val) OVER w, sum(big) OVER w, avg(val) OVER w FROM items WINDOW w AS (PARTITION BY ok, grp ORDER BY id ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING) ORDER BY id`,
	`SELECT id, first_value(name) OVER w, last_value(val) OVER w, nth_value(id, 2) OVER w, max(name) OVER w FROM items WINDOW w AS (PARTITION BY name ORDER BY id DESC ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) ORDER BY id`,
	`SELECT id, ntile(7) OVER (PARTITION BY ok ORDER BY id), sum(val) OVER (PARTITION BY grp, ok) FROM items ORDER BY 1`,
	`SELECT id, count(val) OVER (ORDER BY val GROUPS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) c FROM items ORDER BY c DESC, id LIMIT 33`,
	`SELECT * FROM (SELECT id, grp, val, row_number() OVER (PARTITION BY grp ORDER BY val DESC, id) rn FROM items) t WHERE rn <= 3 ORDER BY grp, rn`,
	`SELECT t.*, c.name FROM (SELECT * FROM (SELECT id, grp g FROM items) x) t JOIN cats c ON c.id = t.g ORDER BY t.id LIMIT 50`,
	`SELECT *, lag(s) OVER (ORDER BY s, grp) FROM (SELECT grp, sum(val) s FROM items GROUP BY grp) t ORDER BY s, grp`,
	`SELECT grp, sum(val) s, rank() OVER (ORDER BY grp DESC), count(*) OVER () FROM items GROUP BY grp ORDER BY 3`,
	`SELECT i.id, o.id, row_number() OVER (PARTITION BY i.id ORDER BY o.id), i.val * 2 FROM items i JOIN orders o ON o.item_id = i.id WHERE i.val > 10 ORDER BY 1, 2`,
	`SELECT upper(name), id, lead(id, 1, 0) OVER (PARTITION BY upper(name) ORDER BY id) FROM items ORDER BY id DESC LIMIT 50`,
	`SELECT id, name FROM items ORDER BY id LIMIT 90 OFFSET 700`,
	`SELECT id, name FROM items ORDER BY id LIMIT 90 OFFSET 30000`,
	`SELECT id, name FROM items LIMIT 5 OFFSET 39998`,
	`SELECT id, name FROM items WHERE val > 7 ORDER BY id LIMIT 90 OFFSET 700`,
	`SELECT * FROM (SELECT grp AS x, count(*) AS y FROM items GROUP BY grp) t ORDER BY x, y DESC`,
	`SELECT id FROM items UNION SELECT item_id FROM orders ORDER BY 1 LIMIT 100`,
	`SELECT grp, name FROM items UNION SELECT id, name FROM cats UNION SELECT qty, status FROM orders`,
	`SELECT grp, name FROM items UNION ALL SELECT id, name FROM cats UNION ALL (SELECT qty, status FROM orders ORDER BY 1 DESC, 2 LIMIT 7)`,
	`SELECT val, 'items' FROM items WHERE val < 20 UNION ALL SELECT big, name FROM items WHERE ok ORDER BY 1 DESC NULLS LAST, 2 LIMIT 30 OFFSET 2`,
	`SELECT grp FROM items INTERSECT SELECT qty FROM orders ORDER BY 1`,
	`SELECT id FROM items EXCEPT SELECT item_id FROM orders ORDER BY 1`,
	`SELECT id, grp FROM items EXCEPT (SELECT id, qty FROM orders UNION SELECT id, id FROM items)`,
	`(SELECT grp, count(*) FROM items GROUP BY grp UNION SELECT qty, count(*) FROM orders GROUP BY qty) INTERSECT SELECT id, id * 3 FROM cats`,
	`SELECT u.x, count(*) FROM (SELECT grp x FROM items UNION ALL SELECT qty FROM orders) u GROUP BY u.x ORDER BY 1`,
	`SELECT t.g, t.s FROM (SELECT x.g, sum(x.v) s FROM (SELECT grp g, val v FROM items WHERE val > 3) x GROUP BY x.g) t WHERE t.s > 5 ORDER BY 1`,
	`SELECT id, val, name FROM items ORDER BY name DESC NULLS LAST, val, id LIMIT 60`,
	`SELECT id, ok, big, grp FROM items ORDER BY ok, grp DESC, big DESC NULLS LAST, id`,
	`SELECT grp, array_agg(id ORDER BY id), array_agg(name ORDER BY val DESC, id) FROM items WHERE grp < 4 GROUP BY grp ORDER BY grp`,
	`SELECT string_agg(name, ', ' ORDER BY name DESC, id), array_agg(ok ORDER BY id) FILTER (WHERE val > 20), count(*) FROM items WHERE id < 900`,
	`SELECT status, string_agg(status, '' ORDER BY id), json_agg(qty ORDER BY qty NULLS FIRST, id), sum(qty) FROM orders WHERE id < 700 GROUP BY status ORDER BY 1`,
	`SELECT array_agg(name), string_agg(name, '"') FROM cats`,
	`SELECT count(*), sum(id) FROM items WHERE val IN (-3, 7, 60, NULL, 7)`,
	`SELECT * FROM items ORDER BY val DESC, id LIMIT 20`,
	`SELECT * FROM items WHERE grp = 3`,
	`SELECT * FROM items WHERE val > 20 AND name <> 'changed' ORDER BY name, id DESC LIMIT 30 OFFSET 7`,
	`SELECT i.*, i.val FROM items i WHERE i.val IS NULL ORDER BY i.id`,
	`SELECT o.*, i.* FROM orders o JOIN items i ON i.id = o.item_id WHERE i.grp = 2 AND o.qty > 3 ORDER BY o.id LIMIT 300`,
	`SELECT c.*, i.* FROM cats c LEFT JOIN items i ON i.grp = c.id AND i.id < 5 ORDER BY c.id, i.id`,
	`SELECT * FROM bodies WHERE body LIKE '%raft%' ORDER BY id DESC`,
	`SELECT * FROM items WHERE id < 0 AND val > 3 ORDER BY val`,
	`SELECT id, name, val, grp FROM items ORDER BY val, id LIMIT 7`,
	`SELECT name, name, ok, big FROM items WHERE val = 7`,
	`SELECT name FROM items WHERE val > 1 ORDER BY id`,
	`SELECT i.name, o.status, c.name, o.qty FROM orders o JOIN items i ON i.id = o.item_id JOIN cats c ON c.id = i.grp WHERE o.qty > 2 ORDER BY o.id LIMIT 90`,
	`SELECT c.name, i.name, i.val FROM cats c LEFT JOIN items i ON i.grp = c.id AND i.id < 5 ORDER BY c.id, i.id`,
	`SELECT id, body FROM bodies WHERE id % 3 = 1`,
	`SELECT * FROM pages ORDER BY v, id LIMIT 11`,
	`SELECT page, id FROM pages WHERE v > 9`,
	`SELECT body, id, length(body) FROM bodies ORDER BY length(body) DESC, id LIMIT 12`,
	`SELECT count(*), sum(id) FROM items WHERE val IN (3, 67, 66, -9223372036854775808, 9223372036854775807)`,
	`SELECT count(*) FROM items WHERE val NOT IN (1, 2, 3, 65)`,
	`SELECT count(*), sum(id) FROM items WHERE val NOT IN (1, NULL)`,
	`SELECT array_agg(DISTINCT qty ORDER BY qty), string_agg(DISTINCT status, ',' ORDER BY status) FROM orders`,
	`SELECT grp, string_agg(name, '-' ORDER BY id) FROM items WHERE name IS NULL OR id < 0 GROUP BY grp ORDER BY grp`,
	`SELECT array_agg(id), string_agg(name, ',') FROM cats WHERE id > 100`,
	`SELECT i.grp, string_agg(c.name, '|' ORDER BY c.id, i.id) FROM items i JOIN cats c ON c.id = i.grp WHERE i.id < 300 GROUP BY i.grp HAVING count(*) > 2 ORDER BY 1`,
	`SELECT array_agg(big ORDER BY big DESC NULLS LAST, id) FROM items`,
	`SELECT count(*) FROM bodies WHERE body LIKE '%raft%'`,
	`SELECT id FROM bodies WHERE body NOT LIKE '%raft%'`,
	`SELECT id, body FROM bodies WHERE body LIKE 'vector%raft%log ' ORDER BY id`,
	`SELECT id FROM bodies WHERE body LIKE '%log ' OR body LIKE 'raft%'`,
	`SELECT id FROM bodies WHERE body LIKE '%r_ft%' AND body LIKE '%'`,
	`SELECT id FROM bodies WHERE body LIKE '%"%' OR body LIKE '%é%' OR body LIKE ''`,
	`SELECT sum(length(body)), sum(octet_length(body)), count(body) FROM bodies`,
	`SELECT length(body), count(*), min(body) FROM bodies WHERE body LIKE '%a%' GROUP BY 1 ORDER BY 1`,
	`SELECT count(*), sum(id) FROM bodies WHERE (body > 'raft' OR body = 'log ') AND body <> 'raft log ' AND id > 3`,
	`SELECT sum(length(body)) FROM bodies WHERE body IS NOT NULL AND (body = 'raft ' OR length(body) > 20) AND id % 3 = 0`,
	`SELECT upper(body) FROM bodies WHERE body LIKE '%quorum%' AND body LIKE '%transaction%' ORDER BY id LIMIT 20`,
}

func columnPlanSession(t *testing.T, rows int) *Session {
	_, session := openBenchSession(t, "column_plan.vdb")
	options := &session.conn.exec.Options
	options.ResultRows, options.ResultBytes, options.IntermediateBytes, options.MemoryBytes = 1<<20, 1<<30, 1<<30, 1<<30
	execSessionSQL(t, session, `CREATE TABLE items (id INT PRIMARY KEY, grp INT, val INT, name TEXT, ok BOOLEAN, big BIGINT, note NUMERIC)`)
	execSessionSQL(t, session, `CREATE TABLE orders (id INT PRIMARY KEY, item_id INT, qty INT, status TEXT)`)
	execSessionSQL(t, session, `CREATE TABLE cats (id INT PRIMARY KEY, name TEXT)`)
	execSessionSQL(t, session, `CREATE TABLE bodies (id INT PRIMARY KEY, body TEXT)`)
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
	words := strings.Fields("columnar compression vector search quantization raft transaction log quorum cursor")
	bodies := rand.New(rand.NewPCG(5, 6))
	insert("bodies", 0, rows/2+3, func(i int) string {
		var body strings.Builder
		for range bodies.IntN(12) {
			body.WriteString(words[bodies.IntN(len(words))] + " ")
		}
		// The first rows are plain, then some have characters of several
		// bytes, and the last ones have escapes and NULLs.
		switch part := 6 * i / (rows + 1); {
		case part > 0 && bodies.IntN(20) == 0:
			body.WriteString("é日 ")
		case part > 1 && bodies.IntN(20) == 0:
			body.WriteString("\"raft\\ \n")
		case part > 1 && bodies.IntN(20) == 0:
			return fmt.Sprintf(`(%d, NULL)`, i)
		}
		return fmt.Sprintf(`(%d, '%s')`, i, body.String())
	})
	// Some rows are too large for a leaf.
	execSessionSQL(t, session, `CREATE TABLE pages (id INT PRIMARY KEY, v INT, page TEXT)`)
	insert("pages", 0, 60, func(i int) string {
		size := 40
		if i%7 == 3 {
			size = 90_000
		}
		return fmt.Sprintf(`(%d, %d, '%s')`, i, i*7%31, strings.Repeat(string(rune('a'+i%26)), size+i))
	})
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
					if !strings.Contains(sql[strings.LastIndex(sql, "FROM"):], "ORDER BY") {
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

// Placeholders of nested queries, windows and set operations count from the
// start of the statement.
func TestColumnPlansBindPlaceholders(t *testing.T) {
	session := columnPlanSession(t, 1500)
	for _, tc := range []struct {
		sql  string
		args []any
	}{
		{`SELECT id, lag(val, $1, $2) OVER (ORDER BY id), sum(val) OVER (ORDER BY id ROWS BETWEEN $3 PRECEDING AND CURRENT ROW), nth_value(id, $4) OVER (ORDER BY id) FROM items WHERE val > $5 ORDER BY id LIMIT $6 OFFSET $7`,
			[]any{int64(2), int64(-9), int64(3), int64(4), int64(20), int64(30), int64(5)}},
		{`SELECT grp FROM items WHERE val < $1 UNION SELECT qty FROM orders WHERE id > $2 AND qty <> $3 ORDER BY 1 LIMIT $4 OFFSET $5`,
			[]any{int64(9), int64(2000), int64(2), int64(4), int64(1)}},
		{`SELECT y.id FROM (SELECT x.id, x.val FROM (SELECT id, val FROM items WHERE val > $2) x WHERE x.id > $3) y WHERE y.val < $4 AND y.id <> $1 ORDER BY y.id`,
			[]any{int64(177), int64(30), int64(100), int64(90)}},
		{`(SELECT id FROM items WHERE id < $1 UNION SELECT qty FROM orders WHERE qty < $2 ORDER BY 1 DESC LIMIT $3) EXCEPT (SELECT id FROM cats WHERE id > $4) ORDER BY 1`,
			[]any{int64(40), int64(4), int64(35), int64(8)}},
		{`WITH t AS (SELECT id, grp FROM items WHERE val > $1) SELECT t.id FROM t WHERE t.grp = $2 AND EXISTS (SELECT 1 FROM orders o WHERE o.item_id = t.id AND o.qty > $3) ORDER BY t.id`,
			[]any{int64(10), int64(3), int64(2)}},
	} {
		prepared := prepareBenchSQL(t, session, tc.sql)
		run := func(byRow bool) []string {
			session.conn.exec.Options.RowExecutor = byRow
			return queryAllSessionRows(t, context.Background(), prepared, tc.args...)
		}
		want, got := run(true), run(false)
		if !session.conn.exec.Stats.ColumnPlan {
			t.Errorf("%s: no column plan ran", tc.sql)
		}
		if len(want) == 0 || !slices.Equal(got, want) {
			t.Errorf("%s:\n got %d %q\nwant %d %q", tc.sql, len(got), got[:min(5, len(got))], len(want), want[:min(5, len(want))])
		}
		// The wire protocol binds a number like this.
		for i, arg := range tc.args {
			number := query.Number(fmt.Sprint(arg))
			tc.args[i] = &number
		}
		if got := run(false); !session.conn.exec.Stats.ColumnPlan || !slices.Equal(got, want) {
			t.Errorf("%s: columns %v with other numbers:\n got %d %q\nwant %d", tc.sql, session.conn.exec.Stats.ColumnPlan, len(got), got[:min(5, len(got))], len(want))
		}
	}
}
