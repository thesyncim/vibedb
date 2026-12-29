package pgwire

import (
	"strconv"
	"strings"
	"testing"
)

func errorCodeOf(msgs []backendMessage) string {
	for _, m := range msgs {
		if m.tag == msgErrorResponse {
			return errorFields(m.body)['C']
		}
	}
	return ""
}

func firstCellStr(t *testing.T, msgs []backendMessage) string {
	t.Helper()
	if code := errorCodeOf(msgs); code != "" {
		for _, m := range msgs {
			if m.tag == msgErrorResponse {
				t.Fatalf("unexpected error %s: %s", code, errorFields(m.body)['M'])
			}
		}
	}
	rows := rowsOf(t, msgs)
	if len(rows) != 1 || len(rows[0]) == 0 {
		t.Fatalf("got rows %v, want 1 row with >= 1 column", rows)
	}
	return string(rows[0][0])
}

func TestPgStatActivityArbitrarySQL(t *testing.T) {
	srv := newTestServer(t, Options{})

	c1 := dial(t, srv)
	c1.startup(map[string]string{"user": "alice", "database": "appdb", "application_name": "worker-1"})
	commandTagOf(t, c1.query(`BEGIN`))

	c2 := dial(t, srv)
	c2.startup(map[string]string{"user": "admin", "database": "appdb", "application_name": "inspector"})
	commandTagOf(t, c2.query(`SET vibedb.typed_results = on`))
	commandTagOf(t, c2.query(`CREATE TABLE app_users (name TEXT PRIMARY KEY, role TEXT)`))
	commandTagOf(t, c2.query(`INSERT INTO app_users VALUES ('alice', 'worker'), ('admin', 'ops')`))

	// SELECT COUNT(*) previously returned 42P01.
	if got := firstCellStr(t, c2.query(`SELECT COUNT(*) FROM pg_stat_activity`)); got != "2" {
		t.Fatalf("COUNT(*) from pg_stat_activity = %q, want 2", got)
	}
	if got := firstCellStr(t, c2.query(`SELECT COUNT(*) FROM pg_catalog.pg_stat_activity`)); got != "2" {
		t.Fatalf("COUNT(*) from pg_catalog.pg_stat_activity = %q, want 2", got)
	}

	// GROUP BY + ORDER BY.
	unquote := func(b []byte) string { return strings.Trim(string(b), `"`) }
	grouped := rowsOf(t, c2.query(`SELECT state, COUNT(*) AS n FROM pg_stat_activity GROUP BY state ORDER BY state`))
	if len(grouped) != 2 {
		t.Fatalf("GROUP BY state rows = %q, want 2", grouped)
	}
	if unquote(grouped[0][0]) != "active" || string(grouped[0][1]) != "1" ||
		unquote(grouped[1][0]) != "idle in transaction" || string(grouped[1][1]) != "1" {
		t.Fatalf("unexpected GROUP BY state rows = %q", grouped)
	}

	// Range predicate + all exposed columns + SELECT *.
	allRows := rowsOf(t, c2.query(`SELECT * FROM pg_stat_activity WHERE pid > 0 ORDER BY application_name`))
	if len(allRows) != 2 || len(allRows[0]) != 8 {
		t.Fatalf("SELECT * rows = %q, want 2 rows x 8 cols", allRows)
	}
	if unquote(allRows[0][3]) != "inspector" || unquote(allRows[1][3]) != "worker-1" {
		t.Fatalf("unexpected application_name ordering: %q, %q", allRows[0][3], allRows[1][3])
	}
	for _, colIdx := range []int{1, 2, 4, 5, 6, 7} {
		if unquote(allRows[0][colIdx]) == "" {
			t.Fatalf("expected non-empty column %d in %q", colIdx, allRows[0])
		}
	}

	// Aliases and expressions.
	exprRows := rowsOf(t, c2.query(`SELECT a.application_name AS app, upper(a.state) AS st FROM pg_stat_activity a WHERE a.state = 'active' AND a.pid > 0 LIMIT 1`))
	if len(exprRows) != 1 || unquote(exprRows[0][0]) != "inspector" || string(exprRows[0][1]) != "ACTIVE" {
		t.Fatalf("alias/expr rows = %q, want [[inspector ACTIVE]]", exprRows)
	}

	// Subquery.
	if got := firstCellStr(t, c2.query(`SELECT COUNT(*) FROM (SELECT pid, state FROM pg_stat_activity WHERE state = 'active') s`)); got != "1" {
		t.Fatalf("subquery COUNT(*) = %q, want 1", got)
	}

	// CTE.
	cteRows := rowsOf(t, c2.query(`WITH act AS (SELECT pid, usename, state FROM pg_stat_activity) SELECT usename, COUNT(*) FROM act GROUP BY usename ORDER BY usename`))
	if len(cteRows) != 2 || unquote(cteRows[0][0]) != "admin" || unquote(cteRows[1][0]) != "alice" {
		t.Fatalf("CTE rows = %q", cteRows)
	}

	// Join with pg_catalog.pg_database.
	dbJoin := rowsOf(t, c2.query(`SELECT a.application_name, d.datname FROM pg_stat_activity a JOIN pg_catalog.pg_database d ON a.datname = d.datname ORDER BY a.application_name`))
	if len(dbJoin) != 2 || unquote(dbJoin[0][1]) != "appdb" {
		t.Fatalf("pg_database join rows = %q", dbJoin)
	}

	// Join with user table.
	userJoin := rowsOf(t, c2.query(`SELECT a.application_name, u.role FROM pg_stat_activity a JOIN app_users u ON a.usename = u.name ORDER BY a.application_name`))
	if len(userJoin) != 2 || unquote(userJoin[0][1]) != "ops" || unquote(userJoin[1][1]) != "worker" {
		t.Fatalf("user join rows = %q", userJoin)
	}

	// Inside an explicit transaction (must not poison the transaction).
	commandTagOf(t, c2.query(`BEGIN`))
	if got := firstCellStr(t, c2.query(`SELECT COUNT(*) FROM pg_stat_activity`)); got != "2" {
		t.Fatalf("in-tx COUNT(*) = %q, want 2", got)
	}
	commandTagOf(t, c2.query(`COMMIT`))

	// Prepared statement re-execution observes live snapshot changes.
	c2.send(msgParse, parseMsg("cnt_act", `SELECT COUNT(*) FROM pg_stat_activity`))
	c2.send(msgSync, nil)
	if errMsg := errorCodeOf(c2.until(msgReadyForQuery)); errMsg != "" {
		t.Fatalf("parse cnt_act failed: %s", errMsg)
	}
	execCnt := func() string {
		c2.send(msgBind, bindMsg("", "cnt_act", nil, nil, nil))
		c2.send(msgExecute, executeMsg("", 0))
		c2.send(msgSync, nil)
		return firstCellStr(t, c2.until(msgReadyForQuery))
	}
	if got := execCnt(); got != "2" {
		t.Fatalf("1st exec count = %q, want 2", got)
	}
	c3 := dial(t, srv)
	c3.startup(map[string]string{"user": "bob", "database": "appdb", "application_name": "extra"})
	if got := execCnt(); got != "3" {
		t.Fatalf("2nd exec count after new session = %q, want 3", got)
	}
}

func TestPgStatStatementsArbitrarySQL(t *testing.T) {
	srv := newTestServer(t, Options{})
	c := dial(t, srv)
	c.startup(map[string]string{"user": "alice", "database": "appdb", "application_name": "stats-test"})
	commandTagOf(t, c.query(`SET vibedb.typed_results = on`))
	commandTagOf(t, c.query(`CREATE TABLE stat_items (id INT PRIMARY KEY, v TEXT)`))
	for i := 1; i <= 3; i++ {
		commandTagOf(t, c.query(`INSERT INTO stat_items VALUES (`+strconv.Itoa(i)+`, 'ok')`))
	}

	cntStr := firstCellStr(t, c.query(`SELECT COUNT(*) FROM pg_stat_statements`))
	cnt, err := strconv.Atoi(cntStr)
	if err != nil || cnt < 2 {
		t.Fatalf("COUNT(*) from pg_stat_statements = %q (err=%v), want >= 2", cntStr, err)
	}
	cntQualStr := firstCellStr(t, c.query(`SELECT COUNT(*) FROM pg_catalog.pg_stat_statements`))
	cntQual, err := strconv.Atoi(cntQualStr)
	if err != nil || cntQual < cnt {
		t.Fatalf("qualified COUNT(*) = %q, unqualified = %q (err=%v)", cntQualStr, cntStr, err)
	}

	unquote := func(b []byte) string { return strings.Trim(string(b), `"`) }
	aggRows := rowsOf(t, c.query(`SELECT usename, SUM(calls), MIN(min_exec_time), MAX(max_exec_time), SUM(total_exec_time) FROM pg_stat_statements GROUP BY usename`))
	if len(aggRows) != 1 || unquote(aggRows[0][0]) != "alice" {
		t.Fatalf("GROUP BY usename rows = %q", aggRows)
	}
	sumCalls, err := strconv.ParseFloat(string(aggRows[0][1]), 64)
	if err != nil || sumCalls < 4 {
		t.Fatalf("SUM(calls) = %q (err=%v), want >= 4", aggRows[0][1], err)
	}

	// SELECT * with filter and ORDER BY expression/column.
	starRows := rowsOf(t, c.query(`SELECT * FROM pg_stat_statements WHERE calls >= 2 ORDER BY total_exec_time DESC LIMIT 5`))
	if len(starRows) < 1 || len(starRows[0]) != 10 {
		t.Fatalf("SELECT * pg_stat_statements rows = %q, want >= 1 row x 10 cols", starRows)
	}

	// Join pg_stat_activity with pg_stat_statements.
	joinRows := rowsOf(t, c.query(`SELECT a.usename, COUNT(s.queryid) FROM pg_stat_activity a JOIN pg_stat_statements s ON a.usename = s.usename GROUP BY a.usename`))
	if len(joinRows) != 1 || unquote(joinRows[0][0]) != "alice" {
		t.Fatalf("activity x statements join rows = %q", joinRows)
	}

	// Preserve existing fast-path unquoted text output.
	fastRows := rowsOf(t, c.query(`SELECT datname, usename, calls, query FROM pg_stat_statements WHERE usename = 'alice' ORDER BY calls DESC LIMIT 1`))
	if len(fastRows) != 1 || string(fastRows[0][0]) != "appdb" || string(fastRows[0][1]) != "alice" {
		t.Fatalf("fast-path rows = %q", fastRows)
	}
}

func TestCurrentSettingAndSetConfigExpressions(t *testing.T) {
	srv := newTestServer(t, Options{})
	c := dial(t, srv)
	c.startup(map[string]string{"user": "alice", "database": "appdb", "application_name": "guc-test"})
	commandTagOf(t, c.query(`SET vibedb.typed_results = on`))
	commandTagOf(t, c.query(`CREATE TABLE guc_items (id INT PRIMARY KEY, tenant TEXT)`))
	commandTagOf(t, c.query(`INSERT INTO guc_items VALUES (1, 'acme'), (2, 'globex')`))

	// SET then read inside general expressions and non-literal args.
	commandTagOf(t, c.query(`SET app.tenant = 'acme'`))
	if got := firstCellStr(t, c.query(`SELECT upper(current_setting('app.tenant'))`)); got != "ACME" {
		t.Fatalf("upper(current_setting) = %q, want ACME", got)
	}
	if got := firstCellStr(t, c.query(`SELECT current_setting('app.' || 'tenant')`)); got != "acme" {
		t.Fatalf("non-literal current_setting = %q, want acme", got)
	}
	if got := firstCellStr(t, c.query(`SELECT pg_catalog.current_setting('app.tenant') || '!'`)); got != "acme!" {
		t.Fatalf("pg_catalog.current_setting expr = %q, want acme!", got)
	}

	// set_config with non-literal args and inside expression.
	if got := firstCellStr(t, c.query(`SELECT set_config('app.' || 'k', upper('abc'), false) || '!'`)); got != "ABC!" {
		t.Fatalf("set_config expr = %q, want ABC!", got)
	}
	if got := firstCellStr(t, c.query(`SELECT current_setting('app.k')`)); got != "ABC" {
		t.Fatalf("current_setting('app.k') after set_config = %q, want ABC", got)
	}
	if got := firstCellStr(t, c.query(`SELECT pg_catalog.set_config('app.q', lower('XYZ'), false)`)); got != "xyz" {
		t.Fatalf("pg_catalog.set_config expr = %q, want xyz", got)
	}

	// WHERE clause.
	whereRows := rowsOf(t, c.query(`SELECT id FROM guc_items WHERE tenant = current_setting('app.tenant')`))
	if len(whereRows) != 1 || string(whereRows[0][0]) != "1" {
		t.Fatalf("WHERE current_setting rows = %q, want [[1]]", whereRows)
	}

	// COALESCE and CASE (including short-circuit avoiding 42704).
	if got := firstCellStr(t, c.query(`SELECT COALESCE(current_setting('app.unset', true), 'fallback')`)); got != "fallback" {
		t.Fatalf("COALESCE missing_ok = %q, want fallback", got)
	}
	if got := firstCellStr(t, c.query(`SELECT CASE WHEN current_setting('app.tenant') = 'acme' THEN 'yes' ELSE 'no' END`)); got != "yes" {
		t.Fatalf("CASE current_setting = %q, want yes", got)
	}
	if got := firstCellStr(t, c.query(`SELECT CASE WHEN true THEN 'ok' ELSE current_setting('app.unset') END`)); got != "ok" {
		t.Fatalf("short-circuit CASE = %q, want ok", got)
	}

	// CTE using set_config and reading it back.
	cteRows := rowsOf(t, c.query(`WITH c AS (SELECT set_config('app.cte', 'v1', false) AS v) SELECT v, current_setting('app.cte') FROM c`))
	if len(cteRows) != 1 || string(cteRows[0][0]) != "v1" || string(cteRows[0][1]) != "v1" {
		t.Fatalf("CTE set_config rows = %q, want [[v1 v1]]", cteRows)
	}

	// Combined with pg_stat_activity.
	commandTagOf(t, c.query(`SET app.user = 'alice'`))
	combRows := rowsOf(t, c.query(`SELECT COUNT(*), current_setting('app.tenant') FROM pg_stat_activity WHERE usename = current_setting('app.user')`))
	if len(combRows) != 1 || string(combRows[0][0]) != "1" || string(combRows[0][1]) != "acme" {
		t.Fatalf("combined stat+setting rows = %q, want [[1 acme]]", combRows)
	}

	// Exact SQLSTATEs inside expressions.
	errCases := []struct {
		sql  string
		code string
	}{
		{`SELECT upper(current_setting('app.missing'))`, "42704"},
		{`SELECT COALESCE(current_setting('no_such_param'), 'x')`, "42704"},
		{`SELECT current_setting('123.bad') || ''`, "42602"},
		{`SELECT current_setting('vibedb.nope') || ''`, "42602"},
		{`SELECT set_config('hnsw.nope', upper('1'), false)`, "42602"},
		{`SELECT set_config(NULL, upper('v'), false)`, "22004"},
	}
	for _, tc := range errCases {
		if got := errorCodeOf(c.query(tc.sql)); got != tc.code {
			t.Errorf("%s: SQLSTATE = %q, want %q", tc.sql, got, tc.code)
		}
	}

	// missing_ok = true yields NULL for unset, unknown, malformed, reserved prefix.
	for _, sql := range []string{
		`SELECT current_setting('app.missing', true) IS NULL`,
		`SELECT current_setting('no_such_param', true) IS NULL`,
		`SELECT current_setting('123.bad', true) IS NULL`,
		`SELECT current_setting('vibedb.nope', true) IS NULL`,
	} {
		if got := firstCellStr(t, c.query(sql)); !strings.HasPrefix(strings.ToLower(got), "t") {
			t.Errorf("%s = %q, want true", sql, got)
		}
	}

	// Transaction rollback semantics for set_config inside expressions.
	// Custom parameters revert to empty string on rollback (matching SET / set_leftovers_test.go).
	commandTagOf(t, c.query(`BEGIN`))
	if got := firstCellStr(t, c.query(`SELECT set_config('app.tx', upper('rolled'), false) || '!'`)); got != "ROLLED!" {
		t.Fatalf("in-tx set_config = %q, want ROLLED!", got)
	}
	commandTagOf(t, c.query(`ROLLBACK`))
	if got := firstCellStr(t, c.query(`SELECT COALESCE(current_setting('app.tx', true), 'empty')`)); got != "" && got != "empty" {
		t.Fatalf("after ROLLBACK app.tx = %q, want empty", got)
	}

	// SET LOCAL (is_local = true) inside expression reverts on COMMIT.
	commandTagOf(t, c.query(`BEGIN`))
	if got := firstCellStr(t, c.query(`SELECT set_config('app.loc', upper('tmp'), true)`)); got != "TMP" {
		t.Fatalf("in-tx local set_config = %q, want TMP", got)
	}
	if got := firstCellStr(t, c.query(`SELECT upper(current_setting('app.loc'))`)); got != "TMP" {
		t.Fatalf("in-tx read app.loc = %q, want TMP", got)
	}
	commandTagOf(t, c.query(`COMMIT`))
	if got := firstCellStr(t, c.query(`SELECT COALESCE(current_setting('app.loc', true), 'gone')`)); got != "" && got != "gone" {
		t.Fatalf("after COMMIT app.loc = %q, want gone/empty", got)
	}

	// Savepoint rollback semantics for set_config inside expressions.
	commandTagOf(t, c.query(`BEGIN`))
	if got := firstCellStr(t, c.query(`SELECT set_config('app.sp', 'before', false) || ''`)); got != "before" {
		t.Fatalf("before savepoint set_config = %q", got)
	}
	commandTagOf(t, c.query(`SAVEPOINT s1`))
	if got := firstCellStr(t, c.query(`SELECT set_config('app.sp', upper('after'), false) || ''`)); got != "AFTER" {
		t.Fatalf("after savepoint set_config = %q", got)
	}
	commandTagOf(t, c.query(`ROLLBACK TO s1`))
	if got := firstCellStr(t, c.query(`SELECT upper(current_setting('app.sp'))`)); got != "BEFORE" {
		t.Fatalf("after ROLLBACK TO s1 app.sp = %q, want BEFORE", got)
	}
	commandTagOf(t, c.query(`COMMIT`))
	if got := firstCellStr(t, c.query(`SELECT current_setting('app.sp')`)); got != "before" {
		t.Fatalf("after COMMIT app.sp = %q, want before", got)
	}
}
