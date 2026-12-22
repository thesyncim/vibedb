//go:build darwin || linux

package gatewayruntime

import "testing"

// A statement that would remove what a foreign key relies on is refused and
// changes nothing. Codes and texts are PostgreSQL 16's, except where the
// cluster refuses more.
func TestForeignKeyReferencedTableDDLCluster(t *testing.T) {
	open := startForeignKeyCluster(t)
	a, b := open("a", 0), open("b", 1)
	run := func(sql, want string) {
		t.Helper()
		got := a.run(t, sql)
		if text := got.sqlstate + " " + got.message; got.sqlstate != "" && text != want || got.sqlstate == "" && want != "" {
			t.Errorf("%s: %s, want %q", sql, got, want)
		}
	}
	const (
		truncated = `0A000 cannot truncate a table referenced in a foreign key constraint`
		dropped   = `2BP01 cannot drop table fk_p because other objects depend on it`
		several   = `0A000 TRUNCATE of several tables is not supported on the cluster endpoint: truncate them one at a time`
	)
	run(`CREATE TABLE fk_p (id INTEGER PRIMARY KEY)`, ``)
	run(`CREATE TABLE fk_c (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES fk_p (id))`, ``)
	run(`CREATE TABLE fk_s (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES fk_s (id))`, ``)
	run(`INSERT INTO fk_p (id) VALUES (1), (2)`, ``)
	run(`INSERT INTO fk_c (id, pid) VALUES (1, 1)`, ``)
	run(`INSERT INTO fk_s (id, pid) VALUES (1, 1)`, ``)
	for _, refused := range [][2]string{
		{`TRUNCATE fk_p`, truncated},
		{`TRUNCATE fk_p CASCADE`, truncated},
		{`TRUNCATE fk_p, fk_c`, several},
		{`TRUNCATE fk_c, fk_s`, several},
		{`DROP TABLE fk_p`, dropped},
		{`DROP TABLE fk_p CASCADE`, dropped},
	} {
		run(refused[0], refused[1])
		run(`BEGIN`, ``)
		run(refused[0], refused[1])
		run(`ROLLBACK`, ``)
	}
	for _, table := range []string{"fk_p", "fk_c", "fk_s"} {
		want := "1"
		if table == "fk_p" {
			want = "2"
		}
		if got := b.run(t, `SELECT count(*) FROM `+table).outcome(); got != want {
			t.Errorf("%s has %s rows, want %s", table, got, want)
		}
	}
	run(`TRUNCATE fk_s`, ``)
	run(`DROP TABLE fk_s`, ``)
	run(`TRUNCATE fk_c`, ``)
	run(`DROP TABLE fk_c`, ``)
	run(`TRUNCATE fk_p`, ``)
	run(`DROP TABLE fk_p`, ``)

	// List statements act on every table they name.
	run(`CREATE TABLE ga (id INTEGER PRIMARY KEY)`, ``)
	run(`CREATE TABLE gb (id INTEGER PRIMARY KEY)`, ``)
	run(`CREATE ROLE reader`, ``)
	run(`GRANT SELECT ON ga, gb TO reader`, ``)
	run(`SET ROLE reader`, ``)
	run(`SELECT count(*) FROM ga`, ``)
	run(`SELECT count(*) FROM gb`, ``)
	run(`RESET ROLE`, ``)
	run(`REVOKE SELECT ON ga, gb FROM reader`, ``)
	run(`SET ROLE reader`, ``)
	for _, table := range []string{"ga", "gb"} {
		if got := a.run(t, `SELECT count(*) FROM `+table); got.sqlstate != "42501" {
			t.Errorf("SELECT from %s after REVOKE: %s", table, got)
		}
	}
}
