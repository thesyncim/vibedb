package gateway

import (
	"encoding/binary"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

func firstWireCell(t *testing.T, msgs map[byte][][]byte) string {
	t.Helper()
	if errs := msgs['E']; len(errs) > 0 {
		fields := sqlDiagnosticErrorFields(t, msgs)
		t.Fatalf("unexpected SQL error %s: %s", fields['C'], fields['M'])
	}
	rows := wireRows(t, msgs)
	if len(rows) != 1 || len(rows[0]) == 0 {
		t.Fatalf("got rows %v, want 1 row with >= 1 column", rows)
	}
	return rows[0][0]
}

func newSessionEvalTestGateway(t *testing.T) *pgwire.Server {
	t.Helper()
	store, err := driver.NewFileRBACStore(filepath.Join(t.TempDir(), "cluster.rbac"))
	if err != nil {
		t.Fatal(err)
	}
	return newSettingsTestGateway(t, store)
}

func parseFrame(name, query string) []byte {
	var body []byte
	body = typedProtocolCString(body, name)
	body = typedProtocolCString(body, query)
	body = binary.BigEndian.AppendUint16(body, 0)
	return typedProtocolFrame('P', body)
}

func bindFrame(portal, stmt string) []byte {
	var body []byte
	body = typedProtocolCString(body, portal)
	body = typedProtocolCString(body, stmt)
	body = binary.BigEndian.AppendUint16(body, 0)
	body = binary.BigEndian.AppendUint16(body, 0)
	body = binary.BigEndian.AppendUint16(body, 0)
	return typedProtocolFrame('B', body)
}

func executeFrame(portal string, maxRows uint32) []byte {
	var body []byte
	body = typedProtocolCString(body, portal)
	body = binary.BigEndian.AppendUint32(body, maxRows)
	return typedProtocolFrame('E', body)
}

func syncFrame() []byte {
	return typedProtocolFrame('S', nil)
}

func TestRF3PGStatActivityArbitrarySQL(t *testing.T) {
	srv := newSessionEvalTestGateway(t)
	admin := requireSCRAMSession(t, srv, "admin", "admin-pw", "app")
	wireRequireOK(t, admin.query(t, `CREATE ROLE alice WITH LOGIN PASSWORD 'alice-pw'`), 'I')
	wireRequireOK(t, admin.query(t, `CREATE ROLE bob WITH LOGIN PASSWORD 'bob-pw'`), 'I')
	wireRequireOK(t, admin.query(t, `SET application_name = 'inspector'`), 'I')
	wireRequireOK(t, admin.query(t, `SET vibedb.typed_results = on`), 'I')

	alice := requireSCRAMSession(t, srv, "alice", "alice-pw", "app")
	wireRequireOK(t, alice.query(t, `SET application_name = 'worker-1'`), 'I')
	wireRequireOK(t, alice.query(t, `BEGIN`), 'T')

	// COUNT(*) unqualified and pg_catalog-qualified.
	if got := firstWireCell(t, admin.query(t, `SELECT COUNT(*) FROM pg_stat_activity`)); got != "2" {
		t.Fatalf("COUNT(*) from pg_stat_activity = %q, want 2", got)
	}
	if got := firstWireCell(t, admin.query(t, `SELECT COUNT(*) FROM pg_catalog.pg_stat_activity`)); got != "2" {
		t.Fatalf("COUNT(*) from pg_catalog.pg_stat_activity = %q, want 2", got)
	}

	unquote := func(s string) string { return strings.Trim(s, `"`) }

	// GROUP BY + ORDER BY.
	grouped := wireRows(t, admin.query(t, `SELECT state, COUNT(*) AS n FROM pg_stat_activity GROUP BY state ORDER BY state`))
	if len(grouped) != 2 {
		t.Fatalf("GROUP BY state rows = %v, want 2", grouped)
	}
	if unquote(grouped[0][0]) != "active" || grouped[0][1] != "1" ||
		unquote(grouped[1][0]) != "idle in transaction" || grouped[1][1] != "1" {
		t.Fatalf("unexpected GROUP BY state rows = %v", grouped)
	}

	// SELECT * with range predicate and ordering.
	allRows := wireRows(t, admin.query(t, `SELECT * FROM pg_stat_activity WHERE pid > 0 ORDER BY application_name`))
	if len(allRows) != 2 || len(allRows[0]) != 8 {
		t.Fatalf("SELECT * rows = %v, want 2 rows x 8 cols", allRows)
	}
	if unquote(allRows[0][3]) != "inspector" || unquote(allRows[1][3]) != "worker-1" {
		t.Fatalf("unexpected application_name order: %q, %q", allRows[0][3], allRows[1][3])
	}

	// Aliases and scalar expressions.
	exprRows := wireRows(t, admin.query(t, `SELECT a.application_name AS app, upper(a.state) AS st FROM pg_stat_activity a WHERE a.state = 'active' AND a.pid > 0 LIMIT 1`))
	if len(exprRows) != 1 || unquote(exprRows[0][0]) != "inspector" || exprRows[0][1] != "ACTIVE" {
		t.Fatalf("alias/expr rows = %v, want [[inspector ACTIVE]]", exprRows)
	}

	// Subquery and CTE.
	if got := firstWireCell(t, admin.query(t, `SELECT COUNT(*) FROM (SELECT pid, state FROM pg_stat_activity WHERE state = 'active') s`)); got != "1" {
		t.Fatalf("subquery COUNT(*) = %q, want 1", got)
	}
	cteRows := wireRows(t, admin.query(t, `WITH act AS (SELECT pid, usename, state FROM pg_stat_activity) SELECT usename, COUNT(*) FROM act GROUP BY usename ORDER BY usename`))
	if len(cteRows) != 2 || unquote(cteRows[0][0]) != "admin" || unquote(cteRows[1][0]) != "alice" {
		t.Fatalf("CTE rows = %v", cteRows)
	}

	// Join with pg_catalog.pg_database (verifies RF3 session database matches datname).
	dbJoin := wireRows(t, admin.query(t, `SELECT a.application_name, d.datname FROM pg_stat_activity a JOIN pg_catalog.pg_database d ON a.datname = d.datname ORDER BY a.application_name`))
	if len(dbJoin) != 2 || unquote(dbJoin[0][1]) != "app" {
		t.Fatalf("pg_database join rows = %v, want 2 rows with datname=app", dbJoin)
	}

	// Inside an explicit transaction (must not poison transaction state).
	wireRequireOK(t, admin.query(t, `BEGIN`), 'T')
	if got := firstWireCell(t, admin.query(t, `SELECT COUNT(*) FROM pg_stat_activity`)); got != "2" {
		t.Fatalf("in-tx COUNT(*) = %q, want 2", got)
	}
	wireRequireOK(t, admin.query(t, `COMMIT`), 'I')

	// Prepared statement re-execution observes live snapshot changes.
	typedProtocolPipeline(admin.conn, parseFrame("cnt_act", `SELECT COUNT(*) FROM pg_stat_activity`), syncFrame())
	if parseMsgs := sqlDiagnosticProtocolMessages(t, admin.conn, admin.reader); len(parseMsgs['E']) != 0 {
		t.Fatalf("parse cnt_act failed: %s", wireErrorCode(t, parseMsgs))
	}
	execCnt := func() string {
		typedProtocolPipeline(admin.conn, bindFrame("", "cnt_act"), executeFrame("", 0), syncFrame())
		return firstWireCell(t, sqlDiagnosticProtocolMessages(t, admin.conn, admin.reader))
	}
	if got := execCnt(); got != "2" {
		t.Fatalf("1st prepared exec count = %q, want 2", got)
	}
	_ = requireSCRAMSession(t, srv, "bob", "bob-pw", "app")
	if got := execCnt(); got != "3" {
		t.Fatalf("2nd prepared exec count after bob connected = %q, want 3", got)
	}
}

func TestRF3PGStatStatementsArbitrarySQL(t *testing.T) {
	srv := newSessionEvalTestGateway(t)
	admin := requireSCRAMSession(t, srv, "admin", "admin-pw", "app")
	wireRequireOK(t, admin.query(t, `SET vibedb.typed_results = on`), 'I')
	wireRequireOK(t, admin.query(t, `SELECT COUNT(*) FROM pg_stat_activity`), 'I')
	for range 3 {
		wireRequireOK(t, admin.query(t, `SELECT upper('ok')`), 'I')
	}
	wireRequireOK(t, admin.query(t, `SELECT lower('OK')`), 'I')

	cntStr := firstWireCell(t, admin.query(t, `SELECT COUNT(*) FROM pg_stat_statements`))
	cnt, err := strconv.Atoi(cntStr)
	if err != nil || cnt < 2 {
		t.Fatalf("COUNT(*) from pg_stat_statements = %q (err=%v), want >= 2", cntStr, err)
	}
	cntQualStr := firstWireCell(t, admin.query(t, `SELECT COUNT(*) FROM pg_catalog.pg_stat_statements`))
	cntQual, err := strconv.Atoi(cntQualStr)
	if err != nil || cntQual < cnt {
		t.Fatalf("qualified COUNT(*) = %q, unqualified = %q (err=%v)", cntQualStr, cntStr, err)
	}

	unquote := func(s string) string { return strings.Trim(s, `"`) }
	aggRows := wireRows(t, admin.query(t, `SELECT usename, SUM(calls), MIN(min_exec_time), MAX(max_exec_time), SUM(total_exec_time) FROM pg_stat_statements GROUP BY usename`))
	if len(aggRows) != 1 || unquote(aggRows[0][0]) != "admin" {
		t.Fatalf("GROUP BY usename rows = %v", aggRows)
	}
	sumCalls, err := strconv.ParseFloat(aggRows[0][1], 64)
	if err != nil || sumCalls < 4 {
		t.Fatalf("SUM(calls) = %q (err=%v), want >= 4", aggRows[0][1], err)
	}

	// SELECT * with filter and ordering (verifies all 10 columns including "rows").
	starRows := wireRows(t, admin.query(t, `SELECT * FROM pg_stat_statements WHERE calls >= 1 ORDER BY total_exec_time DESC LIMIT 5`))
	if len(starRows) < 1 || len(starRows[0]) != 10 {
		t.Fatalf("SELECT * pg_stat_statements rows = %v, want >= 1 row x 10 cols", starRows)
	}

	// Join pg_stat_activity with pg_stat_statements.
	joinRows := wireRows(t, admin.query(t, `SELECT a.usename, COUNT(s.queryid) FROM pg_stat_activity a JOIN pg_stat_statements s ON a.usename = s.usename GROUP BY a.usename`))
	if len(joinRows) != 1 || unquote(joinRows[0][0]) != "admin" {
		t.Fatalf("activity x statements join rows = %v", joinRows)
	}

	// Fast-path unquoted projection remains intact.
	fastRows := wireRows(t, admin.query(t, `SELECT datname, usename, calls, query FROM pg_stat_statements WHERE usename = 'admin' ORDER BY calls DESC LIMIT 1`))
	if len(fastRows) != 1 || fastRows[0][0] != "app" || fastRows[0][1] != "admin" {
		t.Fatalf("fast-path rows = %v", fastRows)
	}
}

func TestRF3CurrentSettingAndSetConfigExpressions(t *testing.T) {
	srv := newSessionEvalTestGateway(t)
	c := requireSCRAMSession(t, srv, "admin", "admin-pw", "app")
	wireRequireOK(t, c.query(t, `SET vibedb.typed_results = on`), 'I')

	// SET then read inside general expressions and non-literal arguments.
	wireRequireOK(t, c.query(t, `SET app.tenant = 'acme'`), 'I')
	if got := firstWireCell(t, c.query(t, `SELECT upper(current_setting('app.tenant'))`)); got != "ACME" {
		t.Fatalf("upper(current_setting) = %q, want ACME", got)
	}
	if got := firstWireCell(t, c.query(t, `SELECT current_setting('app.' || 'tenant')`)); got != "acme" {
		t.Fatalf("non-literal current_setting = %q, want acme", got)
	}
	if got := firstWireCell(t, c.query(t, `SELECT pg_catalog.current_setting('app.tenant') || '!'`)); got != "acme!" {
		t.Fatalf("pg_catalog.current_setting expr = %q, want acme!", got)
	}

	// set_config with non-literal args and inside expression.
	if got := firstWireCell(t, c.query(t, `SELECT set_config('app.' || 'k', upper('abc'), false) || '!'`)); got != "ABC!" {
		t.Fatalf("set_config expr = %q, want ABC!", got)
	}
	if got := firstWireCell(t, c.query(t, `SELECT current_setting('app.k')`)); got != "ABC" {
		t.Fatalf("current_setting('app.k') after set_config = %q, want ABC", got)
	}
	if got := firstWireCell(t, c.query(t, `SELECT pg_catalog.set_config('app.q', lower('XYZ'), false)`)); got != "xyz" {
		t.Fatalf("pg_catalog.set_config expr = %q, want xyz", got)
	}

	// COALESCE and CASE (including short-circuit avoiding 42704).
	if got := firstWireCell(t, c.query(t, `SELECT COALESCE(current_setting('app.unset', true), 'fallback')`)); got != "fallback" {
		t.Fatalf("COALESCE missing_ok = %q, want fallback", got)
	}
	if got := firstWireCell(t, c.query(t, `SELECT CASE WHEN current_setting('app.tenant') = 'acme' THEN 'yes' ELSE 'no' END`)); got != "yes" {
		t.Fatalf("CASE current_setting = %q, want yes", got)
	}
	if got := firstWireCell(t, c.query(t, `SELECT CASE WHEN true THEN 'ok' ELSE current_setting('app.unset') END`)); got != "ok" {
		t.Fatalf("short-circuit CASE = %q, want ok", got)
	}

	// CTE using set_config and reading it back.
	cteRows := wireRows(t, c.query(t, `WITH c AS (SELECT set_config('app.cte', 'v1', false) AS v) SELECT v, current_setting('app.cte') FROM c`))
	if len(cteRows) != 1 || cteRows[0][0] != "v1" || cteRows[0][1] != "v1" {
		t.Fatalf("CTE set_config rows = %v, want [[v1 v1]]", cteRows)
	}

	// Combined with pg_stat_activity.
	wireRequireOK(t, c.query(t, `SET app.user = 'admin'`), 'I')
	combRows := wireRows(t, c.query(t, `SELECT COUNT(*), current_setting('app.tenant') FROM pg_stat_activity WHERE usename = current_setting('app.user')`))
	if len(combRows) != 1 || combRows[0][0] != "1" || combRows[0][1] != "acme" {
		t.Fatalf("combined stat+setting rows = %v, want [[1 acme]]", combRows)
	}

	// Exact SQLSTATEs inside expressions.
	for _, tc := range []struct {
		sql  string
		code string
	}{
		{`SELECT upper(current_setting('app.missing'))`, "42704"},
		{`SELECT COALESCE(current_setting('no_such_param'), 'x')`, "42704"},
		{`SELECT current_setting('123.bad') || ''`, "42602"},
		{`SELECT current_setting('vibedb.nope') || ''`, "42602"},
		{`SELECT set_config('hnsw.nope', upper('1'), false)`, "42602"},
		{`SELECT set_config(NULL, upper('v'), false)`, "22004"},
	} {
		assertWireSQLState(t, tc.sql, c.query(t, tc.sql), tc.code)
	}

	// missing_ok = true yields NULL for unset, unknown, malformed, reserved prefix.
	for _, sql := range []string{
		`SELECT current_setting('app.missing', true) IS NULL`,
		`SELECT current_setting('no_such_param', true) IS NULL`,
		`SELECT current_setting('123.bad', true) IS NULL`,
		`SELECT current_setting('vibedb.nope', true) IS NULL`,
	} {
		if got := firstWireCell(t, c.query(t, sql)); !strings.HasPrefix(strings.ToLower(got), "t") {
			t.Errorf("%s = %q, want true", sql, got)
		}
	}

	// Transaction rollback semantics for set_config inside expressions.
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	if got := firstWireCell(t, c.query(t, `SELECT set_config('app.tx', upper('rolled'), false) || '!'`)); got != "ROLLED!" {
		t.Fatalf("in-tx set_config = %q, want ROLLED!", got)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')
	if got := firstWireCell(t, c.query(t, `SELECT COALESCE(current_setting('app.tx', true), 'empty')`)); got != "" && got != "empty" {
		t.Fatalf("after ROLLBACK app.tx = %q, want empty", got)
	}

	// SET LOCAL (is_local = true) inside expression reverts on COMMIT.
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	if got := firstWireCell(t, c.query(t, `SELECT set_config('app.loc', upper('tmp'), true)`)); got != "TMP" {
		t.Fatalf("in-tx local set_config = %q, want TMP", got)
	}
	if got := firstWireCell(t, c.query(t, `SELECT upper(current_setting('app.loc'))`)); got != "TMP" {
		t.Fatalf("in-tx read app.loc = %q, want TMP", got)
	}
	wireRequireOK(t, c.query(t, `COMMIT`), 'I')
	if got := firstWireCell(t, c.query(t, `SELECT COALESCE(current_setting('app.loc', true), 'gone')`)); got != "" && got != "gone" {
		t.Fatalf("after COMMIT app.loc = %q, want gone/empty", got)
	}

	// Savepoint rollback semantics for set_config inside expressions.
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	if got := firstWireCell(t, c.query(t, `SELECT set_config('app.sp', 'before', false) || ''`)); got != "before" {
		t.Fatalf("before savepoint set_config = %q", got)
	}
	wireRequireOK(t, c.query(t, `SAVEPOINT s1`), 'T')
	if got := firstWireCell(t, c.query(t, `SELECT set_config('app.sp', upper('after'), false) || ''`)); got != "AFTER" {
		t.Fatalf("after savepoint set_config = %q", got)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK TO s1`), 'T')
	if got := firstWireCell(t, c.query(t, `SELECT upper(current_setting('app.sp'))`)); got != "BEFORE" {
		t.Fatalf("after ROLLBACK TO s1 app.sp = %q, want BEFORE", got)
	}
	wireRequireOK(t, c.query(t, `COMMIT`), 'I')
	if got := firstWireCell(t, c.query(t, `SELECT current_setting('app.sp')`)); got != "before" {
		t.Fatalf("after COMMIT app.sp = %q, want before", got)
	}
}
