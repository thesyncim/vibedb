//go:build darwin || linux

package gatewayruntime

// engineParityJoinedDeletes deletes the rows a join selects. The statements
// that are refused today come last, so they decide no other answer.
func engineParityJoinedDeletes() engineParityScenario {
	scenario := engineParityScenario{
		name: "joined_deletes",
		schema: []string{
			`CREATE TABLE {p}k (a INTEGER, b INTEGER, v INTEGER, PRIMARY KEY (a, b))`,
			`CREATE TABLE {p}o (id INTEGER PRIMARY KEY, n INTEGER)`,
			`CREATE TABLE {p}s (id INTEGER PRIMARY KEY, a INTEGER)`,
		},
		postgres: map[string]string{},
		known: map[string]string{
			"returning":           "0A000: RETURNING of a joined source column under an alias is refused",
			"with":                "0A000: WITH before a DELETE is refused",
			"with in a condition": "0A000: WITH before a DELETE is refused",
		},
	}
	for _, c := range []struct{ name, sql, want string }{
		{"seed k", `INSERT INTO {p}k (a, b, v) VALUES (1, 1, 0), (2, 1, 0), (2, 2, 0), (3, 1, 0)`, ""},
		{"seed o", `INSERT INTO {p}o (id, n) VALUES (1, 1), (2, 2), (3, 2), (4, 4), (5, 5), (6, 6)`, ""},
		{"seed s", `INSERT INTO {p}s (id, a) VALUES (1, 2), (2, 2), (3, 4), (4, 9)`, ""},
		{"key of two columns", `DELETE FROM {p}k k USING {p}s s WHERE k.a = s.a AND k.a = 2`, ""},
		{"no match", `DELETE FROM {p}k USING {p}s WHERE {p}k.a = {p}s.a`, ""},
		{"rows k", `SELECT a, b, v FROM {p}k ORDER BY a, b`, "1,1,0;3,1,0"},
		{"matched twice", `DELETE FROM {p}o USING {p}s WHERE {p}o.id = {p}s.a AND {p}s.id < 3`, ""},
		{"self", `DELETE FROM {p}o USING {p}o x WHERE {p}o.n = x.id AND x.id = 1 AND {p}o.id = 1`, ""},
		{"rows o", `SELECT id, n FROM {p}o ORDER BY id`, "3,2;4,4;5,5;6,6"},
		{"returning", `DELETE FROM {p}o AS t USING {p}s AS u WHERE t.id = u.a RETURNING t.id, t.n, u.id AS source`, "4,4,3"},
		{"with", `WITH w AS (SELECT id FROM {p}s WHERE id > 3) DELETE FROM {p}o USING w WHERE {p}o.id = w.id + 1`, ""},
		{"with in a condition", `WITH w AS (SELECT 6 AS id) DELETE FROM {p}o WHERE id IN (SELECT id FROM w)`, ""},
	} {
		scenario.script = append(scenario.script, engineParityStatement{c.name, c.sql})
		scenario.postgres[c.name] = c.want
	}
	return scenario
}
