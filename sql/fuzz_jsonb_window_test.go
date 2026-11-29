package sql_test

import (
	"errors"
	"testing"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// FuzzSQLJSONBWindowForUpdateTruncate fuzzes the full SQL parser + resolver +
// query planner/compiler pipeline across JSONB operators, window functions,
// row locking clauses (FOR UPDATE / NOWAIT / SKIP LOCKED), TRUNCATE, and
// CREATE TABLE ... USING columnar.
func FuzzSQLJSONBWindowForUpdateTruncate(f *testing.F) {
	seeds := []string{
		// JSONB operators
		`SELECT payload -> 'user' ->> 'name', tags ->> 0, payload @> '{"active":true}'::jsonb, payload ? 'user' FROM events WHERE tags ? 'go'`,
		`SELECT id FROM events WHERE payload @> ? AND payload -> 'meta' ->> 'tier' = '1' ORDER BY payload ->> 'name' DESC`,
		`SELECT payload -> 'a' -> 0 -> 'b' ->> 'c' FROM docs WHERE NOT (payload @> '{"x":[1,null,true]}'::pg_catalog.json)`,
		`SELECT id FROM docs WHERE payload @> '{"broken":'`,
		`SELECT id FROM docs WHERE payload ? ?`,
		// Window functions
		`SELECT id, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY score DESC, id ASC), RANK() OVER (PARTITION BY dept ORDER BY score DESC), DENSE_RANK() OVER (PARTITION BY dept ORDER BY score DESC) FROM events`,
		`SELECT LAG(amount, 1, 0) OVER (PARTITION BY dept ORDER BY id ASC), LEAD(amount, 2, -1) OVER (ORDER BY id DESC), SUM(amount) OVER (PARTITION BY dept ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), COUNT(*) OVER () FROM events WHERE payload @> '{"active":true}' ORDER BY id LIMIT 10 OFFSET 2`,
		`SELECT SUM(val) OVER w, AVG(val) OVER (w ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES) FROM t WINDOW w AS (PARTITION BY grp ORDER BY id NULLS LAST)`,
		`SELECT ROW_NUMBER() OVER () FROM t WHERE ROW_NUMBER() OVER () = 1`,
		`SELECT NTILE(4) OVER (ORDER BY score), FIRST_VALUE(id) OVER (PARTITION BY grp ORDER BY score), LAST_VALUE(id) OVER (PARTITION BY grp ORDER BY score) FROM t`,
		// Locking clauses (FOR UPDATE / FOR SHARE / NOWAIT / SKIP LOCKED)
		`SELECT id, balance FROM accounts WHERE id = ? FOR UPDATE`,
		`SELECT id, balance FROM accounts WHERE id = ? FOR UPDATE NOWAIT`,
		`SELECT id FROM jobs WHERE status = 'pending' ORDER BY id ASC LIMIT 1 FOR UPDATE SKIP LOCKED`,
		`SELECT a.id FROM accounts a JOIN ledger l ON a.id = l.acct_id FOR UPDATE OF a SKIP LOCKED`,
		`SELECT id FROM accounts WHERE id = 1 FOR SHARE NOWAIT`,
		`SELECT id FROM accounts FOR NO KEY UPDATE SKIP LOCKED`,
		`SELECT id FROM accounts FOR KEY SHARE`,
		`SELECT COUNT(*) FROM accounts FOR UPDATE`,
		// TRUNCATE
		`TRUNCATE events`,
		`TRUNCATE TABLE events`,
		`TRUNCATE TABLE events, dims RESTART IDENTITY CASCADE`,
		`TRUNCATE TABLE ONLY events CONTINUE IDENTITY RESTRICT`,
		`TRUNCATE TABLE`,
		// CREATE TABLE ... USING columnar
		`CREATE TABLE items (id BIGINT PRIMARY KEY, grp INTEGER, val BIGINT, score DOUBLE PRECISION, amt NUMERIC(18, 4), active BOOLEAN, region TEXT, meta JSONB) USING columnar`,
		`CREATE TABLE IF NOT EXISTS metrics (id SERIAL PRIMARY KEY, ts BIGINT NOT NULL, price DOUBLE PRECISION, tags JSONB) USING columnar`,
		`CREATE TABLE t (id INTEGER PRIMARY KEY, score INTEGER GENERATED ALWAYS AS (id * 2) STORED) USING columnar`,
		`CREATE TABLE t (id INTEGER PRIMARY KEY) USING heap`,
		`CREATE TABLE t (id INTEGER PRIMARY KEY) USING unknown_method`,
		// Malformed / boundary inputs
		`SELECT payload -> FROM t`,
		`SELECT SUM(x) OVER (PARTITION BY ORDER BY) FROM t`,
		`SELECT id FROM t FOR UPDATE NOWAIT SKIP LOCKED`,
		`TRUNCATE TABLE ""`,
		"\x00\xffSELECT -> OVER () FOR UPDATE TRUNCATE USING columnar",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, src string) {
		var p sqlast.Parser
		var stmt sqlast.Statement
		err := p.ParseStatement(&stmt, src)
		if !utf8.ValidString(src) && err == nil {
			t.Fatal("ParseStatement accepted invalid UTF-8")
		}
		if err != nil {
			var parseErr *sqlast.ParseError
			if errors.As(err, &parseErr) {
				if parseErr.Pos < 0 || parseErr.Pos > len(src) {
					t.Fatalf("parse error offset %d outside [0, %d]", parseErr.Pos, len(src))
				}
				_ = parseErr.Error()
			}
			return
		}

		// Statement parsed & resolved cleanly; now drive the query planner/compiler.
		switch stmt.Kind {
		case sqlast.KindSelect:
			if stmt.Select == nil {
				t.Fatal("KindSelect has nil Select")
			}
			compiled, prepErr := query.PrepareParsedStatement(src, stmt.Select)
			if prepErr == nil && compiled != nil {
				_ = compiled.Columns()
				compiled.Release()
			}
		case sqlast.KindInsert, sqlast.KindUpdate, sqlast.KindDelete,
			sqlast.KindCreateTable, sqlast.KindDropTable, sqlast.KindTruncate,
			sqlast.KindCreateIndex, sqlast.KindDropIndex, sqlast.KindAlterTable:
			dml, prepErr := query.PrepareParsedDML(src, &stmt)
			if prepErr == nil && dml != nil {
				_ = dml.Kind()
			}
		}
	})
}
