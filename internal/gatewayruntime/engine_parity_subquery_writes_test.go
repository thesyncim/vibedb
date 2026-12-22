//go:build darwin || linux

package gatewayruntime

import "strconv"

// engineParitySubqueryWrites runs one condition over a second table, or over
// the written table itself, as a SELECT, an UPDATE and a DELETE, in autocommit
// and in a transaction, and checks the rows each write leaves.
func engineParitySubqueryWrites() engineParityScenario {
	scenario := engineParityScenario{
		name: "subquery_writes",
		schema: []string{
			`CREATE TABLE {p}o (id INTEGER PRIMARY KEY, n INTEGER, note TEXT)`,
			`CREATE TABLE {p}r (id INTEGER PRIMARY KEY, n INTEGER)`,
			`CREATE TABLE {p}c (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES {p}r (id))`,
			`CREATE TABLE {p}l (id INTEGER PRIMARY KEY, pid INTEGER)`,
		},
		postgres: map[string]string{},
	}
	add := func(name, sql, want string) {
		scenario.script = append(scenario.script, engineParityStatement{name, sql})
		scenario.postgres[name] = want
	}
	const (
		seed   = `INSERT INTO {p}o (id, n, note) VALUES (1, 5, 'a'), (2, 42, 'b'), (3, 7, 'c'), (4, NULL, 'd'), (5, 9, 'e')`
		left   = `SELECT id FROM {p}o ORDER BY id`
		marked = `SELECT id FROM {p}o WHERE note = 'x' ORDER BY id`
	)
	add("source rows", `INSERT INTO {p}r (id, n) VALUES (2, 42), (3, 5), (9, 7), (10, NULL)`, "")
	for _, c := range []struct{ name, where, matched, rest string }{
		{"in", `id IN (SELECT id FROM {p}r)`, "2;3", "1;4;5"},
		{"in filtered", `id IN (SELECT id FROM {p}r WHERE n > 9)`, "2", "1;3;4;5"},
		{"in quoted", `id IN (SELECT id FROM {p}r WHERE n > '9')`, "2", "1;3;4;5"},
		{"not in", `id NOT IN (SELECT id FROM {p}r)`, "1;4;5", "2;3"},
		{"not in null", `n NOT IN (SELECT n FROM {p}r)`, "", "1;2;3;4;5"},
		{"exists", `EXISTS (SELECT 1 FROM {p}r WHERE {p}r.n = {p}o.n)`, "1;2;3", "4;5"},
		{"not exists", `NOT EXISTS (SELECT 1 FROM {p}r WHERE {p}r.n = {p}o.n)`, "4;5", "1;2;3"},
		{"scalar", `n = (SELECT max(n) FROM {p}r)`, "2", "1;3;4;5"},
		{"scalar computed", `COALESCE(n, 0) < (SELECT max(n) FROM {p}r)`, "1;3;4;5", "2"},
		{"self", `n < (SELECT max(n) FROM {p}o)`, "1;3;5", "2;4"},
		{"mixed", `id > 1 AND (n = 9 OR id IN (SELECT id FROM {p}r))`, "2;3;5", "1;4"},
	} {
		add(c.name+" seed", seed, "")
		add(c.name+" select", `SELECT id FROM {p}o WHERE `+c.where+` ORDER BY id`, c.matched)
		add(c.name+" select whole rows", `SELECT count(*) FROM (SELECT * FROM {p}o WHERE `+c.where+`) x`, strconv.Itoa((len(c.matched)+1)/2))
		add(c.name+" update", `UPDATE {p}o SET note = 'x' WHERE `+c.where, "")
		add(c.name+" rows updated", marked, c.matched)
		add(c.name+" begin", `BEGIN`, "")
		add(c.name+" tx delete", `DELETE FROM {p}o WHERE `+c.where, "")
		add(c.name+" tx rows left", left, c.rest)
		add(c.name+" rollback", `ROLLBACK`, "")
		add(c.name+" delete", `DELETE FROM {p}o WHERE `+c.where, "")
		add(c.name+" rows left", left, c.rest)
		add(c.name+" clear", `DELETE FROM {p}o`, "")
	}
	add("last seed", seed, "")
	// The length, because text columns are sent as JSON unless a session asks
	// for typed results.
	add("update returning", `UPDATE {p}o SET note = 'returned' WHERE id IN (SELECT id FROM {p}r WHERE n > 9) RETURNING id, length(note)`, "2,8")
	add("delete returning", `DELETE FROM {p}o WHERE n = (SELECT max(n) FROM {p}r) RETURNING id, length(note)`, "2,8")
	add("last rows", left, "1;3;4;5")

	// How users clear references to rows that are gone, on a column with a
	// foreign key and on one without.
	add("child rows", `INSERT INTO {p}c (id, pid) VALUES (1, 2), (2, NULL), (3, 9)`, "")
	add("loose rows", `INSERT INTO {p}l (id, pid) VALUES (1, 2), (2, NULL), (3, 77), (4, 9)`, "")
	add("clear child orphans", `UPDATE {p}c SET pid = NULL WHERE pid IS NOT NULL AND pid NOT IN (SELECT id FROM {p}r)`, "")
	add("child rows left", `SELECT id FROM {p}c WHERE pid IS NOT NULL ORDER BY id`, "1;3")
	add("clear loose orphans", `UPDATE {p}l SET pid = NULL WHERE pid IS NOT NULL AND pid NOT IN (SELECT id FROM {p}r) RETURNING id`, "3")
	add("loose rows left", `SELECT id FROM {p}l WHERE pid IS NOT NULL ORDER BY id`, "1;4")
	return scenario
}
