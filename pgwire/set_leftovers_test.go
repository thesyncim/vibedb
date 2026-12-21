package pgwire

import (
	"strings"
	"testing"
)

// The statements and their results are a PostgreSQL 16 psql transcript.
// Each line of a result is one backend message: a DataRow's first column, a
// non-SELECT CommandComplete tag, "ERROR <SQLSTATE> <message>" or
// "<severity> <SQLSTATE> <message>" for a notice. An ERROR line that ends at
// its SQLSTATE does not compare the message.
func TestSetCommandsMatchPostgreSQL(t *testing.T) {
	c := connect(t)
	steps := []struct{ sql, want string }{
		// One Query message is one implicit transaction: a failure undoes
		// its SET, SET LOCAL lasts to the end of the message, and SET
		// TRANSACTION applies to it and is refused after its first query.
		{`SET application_name = 'base'`, `SET`},
		{`SELECT 1; SET application_name = 'inbatch'; SELECT 1/0`, "1\nSET\nERROR 22012"},
		{`SHOW application_name`, `base`},
		{`SELECT 1; SET application_name = 'kept'`, "1\nSET"},
		{`SHOW application_name`, `kept`},
		{`SELECT 1; SET LOCAL application_name = 'loc'; SHOW application_name`, "1\nSET\nloc"},
		{`SHOW application_name`, `kept`},
		{`BEGIN; SELECT 1; SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`, "BEGIN\n1\nERROR 25001 SET TRANSACTION ISOLATION LEVEL must be called before any query"},
		{`SHOW transaction_isolation`, `ERROR 25P02`},
		{`ROLLBACK`, `ROLLBACK`},
		{`SELECT 1; SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`, "1\nERROR 25001 SET TRANSACTION ISOLATION LEVEL must be called before any query"},
		{`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE; SHOW transaction_isolation; SELECT 1`, "SET\nserializable\n1"},
		{`BEGIN; SET TRANSACTION READ ONLY; SHOW transaction_read_only; COMMIT`, "BEGIN\nSET\non\nCOMMIT"},
		{`SET foo.bar = 'x'; SELECT current_setting('foo.bar')`, "SET\nx"},

		// ROLLBACK TO reverts every parameter change made after its
		// savepoint, SET LOCAL and set_config included.
		{`SET application_name = 'a0'`, `SET`},
		{`BEGIN`, `BEGIN`},
		{`SET application_name = 'a1'`, `SET`},
		{`SET work_mem = '2MB'`, `SET`},
		{`SAVEPOINT s`, `SAVEPOINT`},
		{`SET application_name = 'a2'`, `SET`},
		{`SET LOCAL work_mem = '8MB'`, `SET`},
		{`SELECT set_config('app.x', 'v', false)`, `v`},
		{`SHOW application_name`, `a2`},
		{`SHOW work_mem`, `8MB`},
		{`SHOW app.x`, `v`},
		{`ROLLBACK TO s`, `ROLLBACK`},
		{`SHOW application_name`, `a1`},
		{`SHOW work_mem`, `2MB`},
		{`SHOW app.x`, ``},
		{`COMMIT`, `COMMIT`},
		{`SHOW application_name`, `a1`},
		{`SHOW work_mem`, `2MB`},
		{`RESET work_mem`, `RESET`},

		// Only a list-valued parameter takes several values.
		{`SET app.y = a, b`, `ERROR 22023 SET app.y takes only one argument`},
		{`SET search_path = public, pg_catalog`, `SET`},
		{`SHOW search_path`, `public, pg_catalog`},
		{`RESET search_path`, `RESET`},
		{`SET work_mem = 1, 2`, `ERROR 22023 SET work_mem takes only one argument`},
		{`SET LOCAL application_name = a, b`, "WARNING 25P01 SET LOCAL can only be used in transaction blocks\nERROR 22023 SET application_name takes only one argument"},

		// READ UNCOMMITTED runs as READ COMMITTED under its own name, and
		// [NOT] DEFERRABLE is recorded and reported.
		{`SET default_transaction_isolation = 'serializable'`, `SET`},
		{`SHOW transaction_isolation`, `serializable`},
		{`SET default_transaction_deferrable = on`, `SET`},
		{`SHOW transaction_deferrable`, `on`},
		{`BEGIN ISOLATION LEVEL READ UNCOMMITTED`, `BEGIN`},
		{`SHOW transaction_isolation`, `read uncommitted`},
		{`SHOW transaction_deferrable`, `on`},
		{`SET TRANSACTION ISOLATION LEVEL READ COMMITTED`, `SET`},
		{`SHOW transaction_isolation`, `read committed`},
		{`SELECT 1`, `1`},
		{`SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED`, `ERROR 25001 SET TRANSACTION ISOLATION LEVEL must be called before any query`},
		{`ROLLBACK`, `ROLLBACK`},
		{`BEGIN ISOLATION LEVEL READ COMMITTED`, `BEGIN`},
		{`SELECT 1`, `1`},
		{`SET TRANSACTION ISOLATION LEVEL READ COMMITTED`, `SET`},
		{`SET TRANSACTION NOT DEFERRABLE`, `ERROR 25001 SET TRANSACTION [NOT] DEFERRABLE must be called before any query`},
		{`ROLLBACK`, `ROLLBACK`},
		{`BEGIN NOT DEFERRABLE`, `BEGIN`},
		{`SHOW transaction_deferrable`, `off`},
		{`SET TRANSACTION DEFERRABLE`, `SET`},
		{`SHOW transaction_deferrable`, `on`},
		{`ROLLBACK`, `ROLLBACK`},
		{`SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ UNCOMMITTED, NOT DEFERRABLE`, `SET`},
		{`SHOW default_transaction_isolation`, `read uncommitted`},
		{`SHOW default_transaction_deferrable`, `off`},
		{`SHOW transaction_isolation`, `read uncommitted`},
		{`BEGIN READ ONLY DEFERRABLE ISOLATION LEVEL SERIALIZABLE`, `BEGIN`},
		{`SHOW transaction_isolation`, `serializable`},
		{`SHOW transaction_deferrable`, `on`},
		{`SHOW transaction_read_only`, `on`},
		{`ROLLBACK`, `ROLLBACK`},
	}
	for _, step := range steps {
		var got []string
		for _, m := range c.query(step.sql) {
			switch m.tag {
			case msgDataRow:
				got = append(got, string(decodeDataRow(t, m.body)[0]))
			case msgCommandComplete:
				if tag := (&fields{b: m.body}).cstring(); !strings.HasPrefix(tag, "SELECT") && tag != "SHOW" {
					got = append(got, tag)
				}
			case msgErrorResponse:
				fs := errorFields(m.body)
				got = append(got, "ERROR "+fs['C']+" "+fs['M'])
			case msgNoticeResponse:
				fs := errorFields(m.body)
				got = append(got, fs['V']+" "+fs['C']+" "+fs['M'])
			}
		}
		want := strings.Split(step.want, "\n")
		match := len(got) == len(want) || (len(got) == 0 && step.want == "")
		for i := 0; match && i < len(got); i++ {
			match = strings.HasPrefix(got[i], want[i])
		}
		if !match {
			t.Fatalf("%s:\ngot  %q\nwant %q", step.sql, strings.Join(got, "\n"), step.want)
		}
	}
}
