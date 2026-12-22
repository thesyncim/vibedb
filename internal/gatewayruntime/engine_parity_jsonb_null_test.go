//go:build darwin || linux

package gatewayruntime

import (
	"fmt"
	"strings"
)

// engineParityJSONBNull runs JSONB conditions over a column that is NULL in
// rows 3 and 5. A condition on NULL is NULL, so neither the condition nor its
// NOT may select, change or delete those rows, on any plan.
func engineParityJSONBNull() engineParityScenario {
	scenario := engineParityScenario{
		name: "jsonb_null",
		schema: []string{
			`CREATE TABLE {p}t (id INTEGER PRIMARY KEY, d INTEGER, meta JSONB, z INTEGER, m INTEGER)`,
			`CREATE TABLE {p}s (id INTEGER PRIMARY KEY, code TEXT)`,
			`CREATE TABLE {p}i (id INTEGER PRIMARY KEY, code TEXT)`,
			`CREATE INDEX {p}i_code ON {p}i (code)`,
			`CREATE TABLE {p}c (id INTEGER PRIMARY KEY, meta JSONB, CHECK (NOT (meta @> '{"a":1}')), CHECK (meta @> '{"b":1}'))`,
		},
		postgres: map[string]string{},
	}
	add := func(name, sql string) {
		scenario.script = append(scenario.script, engineParityStatement{name, sql})
	}
	pin := func(name, sql, want string) {
		add(name, sql)
		scenario.postgres[name] = want
	}
	const seed = `INSERT INTO {p}t (id, d, meta, z, m) VALUES (1, 1, '{"a":1}', 0, 0), (2, 1, '{"a":2}', 0, 0), (3, 1, NULL, 0, 0), (4, 2, '{}', 0, 0), (5, 2, NULL, 0, 0), (6, 2, '{"b":1}', 0, 0)`
	add("seed", seed)
	add("seed s", `INSERT INTO {p}s (id, code) VALUES (1, 'x'), (2, 'y')`)
	add("seed i", `INSERT INTO {p}i (id, code) VALUES (1, 'x'), (2, 'y')`)
	for n, c := range []struct{ where, rows string }{
		{`meta @> '{"a":1}'`, "1"},
		{`NOT (meta @> '{"a":1}')`, "2;4;6"},
		{`meta @> 'null'`, ""},
		{`NOT (meta @> 'null')`, "1;2;4;6"},
		{`NOT (meta @> NULL)`, ""},
		{`NOT (meta @> '{"a":1}' AND z = 0)`, "2;4;6"},
		{`NOT (meta @> '{"a":1}' OR z = 9)`, "2;4;6"},
		{`meta IS NOT NULL AND NOT (meta @> '{"a":1}')`, "2;4;6"},
		{`NOT (meta ? 'a')`, "4;6"},
		{`NOT (meta ?| ARRAY['a','b'])`, "4"},
		{`NOT (meta ?& ARRAY['a','b'])`, "1;2;4;6"},
		{`NOT (meta -> 'a' @> '1')`, "2"},
		{`NOT (meta -> 'a' ? 'x')`, "1;2"},
		{`NOT (meta ->> 'a' = '1')`, "2"},
		{`meta -> 'a' IS NULL`, "3;4;5;6"},
		{`meta ->> 'a' IS NULL`, "3;4;5;6"},
		{`jsonb_typeof(meta) IS NULL`, "3;5"},
		{`NOT (jsonb_typeof(meta) = 'array')`, "1;2;4;6"},
		{`NOT (jsonb_extract_path_text(meta, 'a') = '1')`, "2"},
		{`jsonb_strip_nulls(meta) IS NULL`, "3;5"},
		{`jsonb_pretty(meta) IS NULL`, "3;5"},
	} {
		joined := strings.ReplaceAll(strings.ReplaceAll(c.where, "meta", "t.meta"), "z =", "t.z =")
		count := fmt.Sprint(len(strings.FieldsFunc(c.rows, func(r rune) bool { return r == ';' })))
		var left []string
		for _, id := range strings.Split("1;2;3;4;5;6", ";") {
			if !strings.Contains(c.rows, id) {
				left = append(left, id)
			}
		}
		pin("select "+c.where, `SELECT id FROM {p}t WHERE `+c.where+` ORDER BY id`, c.rows)
		pin("join "+c.where, `SELECT t.id FROM {p}t t JOIN {p}s s ON t.d = s.id WHERE (`+joined+`) AND s.code IS NOT NULL ORDER BY t.id`, c.rows)
		pin("index join "+c.where, `SELECT t.id FROM {p}t t JOIN {p}i s ON t.d = s.id WHERE (`+joined+`) AND s.code IS NOT NULL ORDER BY t.id`, c.rows)
		pin("filter "+c.where, `SELECT count(*) FILTER (WHERE `+c.where+`) FROM {p}t`, count)
		pin("case "+c.where, `SELECT count(*) FROM {p}t WHERE CASE WHEN `+c.where+` THEN true ELSE false END`, count)
		add("update "+c.where, fmt.Sprintf(`UPDATE {p}t SET m = %d WHERE %s`, n+1, c.where))
		pin("updated "+c.where, fmt.Sprintf(`SELECT id FROM {p}t WHERE m = %d ORDER BY id`, n+1), c.rows)
		add("begin "+c.where, `BEGIN`)
		add("tx delete "+c.where, `DELETE FROM {p}t WHERE `+c.where)
		pin("tx left "+c.where, `SELECT id FROM {p}t ORDER BY id`, strings.Join(left, ";"))
		add("rollback "+c.where, `ROLLBACK`)
	}
	add("delete", `DELETE FROM {p}t WHERE NOT (meta @> '{"a":1}')`)
	pin("left", `SELECT id FROM {p}t ORDER BY id`, "1;3;5")
	add("check null", `INSERT INTO {p}c (id, meta) VALUES (1, NULL)`)
	add("check match", `INSERT INTO {p}c (id, meta) VALUES (2, '{"b":1}')`)
	pin("check refuses", `INSERT INTO {p}c (id, meta) VALUES (3, '{"a":1,"b":1}')`, "23514")
	pin("check rows", `SELECT id FROM {p}c ORDER BY id`, "1;2")
	return scenario
}
