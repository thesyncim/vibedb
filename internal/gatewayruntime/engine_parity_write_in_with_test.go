//go:build darwin || linux

package gatewayruntime

// engineParityWriteInWith writes inside WITH and returns joined columns, each
// in a transaction that is rolled back so a refusal leaves equal tables, then
// asks for columns that don't exist: those are errors, never NULL.
func engineParityWriteInWith() engineParityScenario {
	const refused = "0A000: a cluster refuses it"
	scenario := engineParityScenario{
		name: "write_in_with",
		schema: []string{
			`CREATE TABLE {p}t (id INTEGER PRIMARY KEY, a INTEGER NOT NULL)`,
			`CREATE TABLE {p}s (id INTEGER PRIMARY KEY, b INTEGER NOT NULL)`,
		},
		postgres: map[string]string{},
		known: map[string]string{
			"insert": refused, "insert rows": refused,
			"update": refused, "delete": refused, "delete rows": refused,
			"joined returning":     refused,
			"unknown without from": "0A000 instead of 42703",
		},
	}
	add := func(name, sql, want string) {
		scenario.script = append(scenario.script, engineParityStatement{name, sql})
		scenario.postgres[name] = want
	}
	add("seed t", `INSERT INTO {p}t (id, a) VALUES (1, 1), (2, 2)`, "")
	add("seed s", `INSERT INTO {p}s (id, b) VALUES (1, 10), (2, 20)`, "")
	for _, c := range []struct{ name, sql, want, read, rows string }{
		{"insert", `WITH n AS (INSERT INTO {p}t (id, a) VALUES (3, 3) RETURNING id) SELECT id FROM n`, "3", "insert rows", "1,1;2,2;3,3"},
		{"update", `WITH u AS (UPDATE {p}t SET a = 9 WHERE id = 1 RETURNING id, a) SELECT id, a FROM u`, "1,9", "", ""},
		{"delete", `WITH d AS (DELETE FROM {p}t WHERE id = 2 RETURNING id) SELECT id FROM d`, "2", "delete rows", "1,1"},
		{"joined returning", `UPDATE {p}t AS t SET a = s.b FROM {p}s AS s WHERE s.id = t.id AND t.id = 1 RETURNING t.id, s.b AS other`, "1,10", "", ""},
	} {
		add("begin "+c.name, `BEGIN`, "")
		add(c.name, c.sql, c.want)
		if c.read != "" {
			add(c.read, `SELECT id, a FROM {p}t ORDER BY id`, c.rows)
		}
		add("rollback "+c.name, `ROLLBACK`, "")
	}
	add("nested", `SELECT * FROM (WITH d AS (DELETE FROM {p}t RETURNING id) SELECT id FROM d) q`, "0A000")
	add("in a view", `CREATE VIEW {p}v AS WITH d AS (DELETE FROM {p}t RETURNING id) SELECT id FROM d`, "0A000")
	add("rows", `SELECT id, a FROM {p}t ORDER BY id`, "1,1;2,2")
	add("unknown without from", `SELECT nope`, "42703")
	add("unknown", `SELECT nope FROM {p}t`, "42703")
	add("unknown in a cte", `WITH c AS (SELECT id FROM {p}t) SELECT nope FROM c`, "42703")
	add("unknown in a join", `SELECT t.nope, s.b FROM {p}t t JOIN {p}s s ON s.id = t.id`, "42703")
	add("unknown returning", `UPDATE {p}t SET a = 0 RETURNING nope`, "42703")
	add("unknown joined returning", `UPDATE {p}t t SET a = s.b FROM {p}s s WHERE s.id = t.id RETURNING s.nope`, "42703")
	add("rows after", `SELECT id, a FROM {p}t ORDER BY id`, "1,1;2,2")
	return scenario
}
