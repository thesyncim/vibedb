package driver

import (
	"context"
	"testing"
)

// The statement memory limits are off until someone sets them.
func TestLargeStatementsRunWithoutLimits(t *testing.T) {
	_, session := openBenchSession(t, "no_limits.vdb")
	for _, sql := range []string{
		`CREATE TABLE a (id BIGINT PRIMARY KEY, grp INT, val BIGINT, name TEXT)`,
		`INSERT INTO a SELECT g, g % 50, g * 3, 'a name of some length ' || (g % 977)::text FROM generate_series(1, 150000) g`,
		`UPDATE a SET val = val + 1 WHERE id % 3 = 1`,
	} {
		execSessionSQL(t, session, sql)
	}
	for _, c := range []struct{ sql, want string }{
		{`SELECT count(*), sum(val) FROM a`, "150000|33750275000"},
		{`SELECT count(*) FROM (SELECT x.id, y.name FROM a x JOIN a y ON x.id = y.id OFFSET 0) z`, "150000"},
		{`WITH RECURSIVE t(n) AS (SELECT id FROM a WHERE id = 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3000) SELECT count(*), max(n) FROM t`, "3000|3000"},
	} {
		got := queryAllSessionRows(t, context.Background(), prepareBenchSQL(t, session, c.sql))
		if len(got) != 1 || got[0] != c.want {
			t.Errorf("%s = %q, want %s", c.sql, got, c.want)
		}
	}
}

func TestMutationJoinsUseTheirKeys(t *testing.T) {
	_, session := openBenchSession(t, "mutation_join.vdb")
	const rows = 2000
	for _, sql := range []string{
		`CREATE TABLE a (id BIGINT PRIMARY KEY, val BIGINT)`,
		`CREATE TABLE b (id BIGINT PRIMARY KEY, val BIGINT)`,
		`CREATE TABLE c (id BIGINT PRIMARY KEY, val BIGINT)`,
		`INSERT INTO a SELECT g, g FROM generate_series(1, 2000) g`,
		`INSERT INTO b SELECT g, g * 2 FROM generate_series(1, 2000) g`,
	} {
		execSessionSQL(t, session, sql)
	}
	for _, sql := range []string{
		`UPDATE a SET val = b.val + 1 FROM b WHERE b.id = a.id`,
		`INSERT INTO c SELECT a.id, b.val FROM a, b WHERE a.id = b.id`,
		`DELETE FROM a USING b WHERE b.id = a.id`,
	} {
		session.conn.exec.Stats.JoinPairs = 0
		execSessionSQL(t, session, sql)
		if pairs := session.conn.exec.Stats.JoinPairs; pairs > rows {
			t.Errorf("%s compared %d pairs of rows", sql, pairs)
		}
	}
	got := queryAllSessionRows(t, context.Background(), prepareBenchSQL(t, session, `SELECT count(*), sum(val) FROM c`))
	if len(got) != 1 || got[0] != "2000|4002000" {
		t.Errorf("c holds %q", got)
	}
}
