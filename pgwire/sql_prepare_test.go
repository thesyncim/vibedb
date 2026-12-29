package pgwire

import (
	"strings"
	"testing"
)

func TestSQLPrepareExecuteDeallocateBasic(t *testing.T) {
	c := connectSQLCatalog(t)
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))
	requireWireOK(t, c.query(`CREATE TABLE prep_items (id INTEGER PRIMARY KEY, name TEXT, qty INTEGER)`))

	// PREPARE + EXECUTE INSERT.
	m := c.query(`PREPARE ins_item (integer, text, integer) AS INSERT INTO prep_items (id, name, qty) VALUES ($1, $2, $3)`)
	requireWireOK(t, m)
	if tag := commandTagOf(t, m); tag != "PREPARE" {
		t.Fatalf("PREPARE tag = %q, want PREPARE", tag)
	}
	m = c.query(`EXECUTE ins_item (1, 'alpha', 10)`)
	requireWireOK(t, m)
	if tag := commandTagOf(t, m); tag != "INSERT 0 1" {
		t.Fatalf("EXECUTE INSERT tag = %q, want INSERT 0 1", tag)
	}
	requireWireOK(t, c.query(`EXECUTE ins_item (2, 'beta', 20)`))

	// Untyped PREPARE + SELECT with repeated and out-of-order placeholders.
	requireWireOK(t, c.query(`PREPARE get_item AS SELECT id, name, qty FROM prep_items WHERE id = $1`))
	rows := rowsOf(t, c.query(`EXECUTE get_item (2)`))
	if len(rows) != 1 || string(rows[0][0]) != "2" || string(rows[0][1]) != "beta" || string(rows[0][2]) != "20" {
		t.Fatalf("EXECUTE get_item (2) = %q", rows)
	}

	requireWireOK(t, c.query(`PREPARE match_pair AS SELECT id FROM prep_items WHERE name = $2 AND (id = $1 OR id = $1)`))
	rows = rowsOf(t, c.query(`EXECUTE match_pair (1, 'alpha')`))
	if len(rows) != 1 || string(rows[0][0]) != "1" {
		t.Fatalf("EXECUTE match_pair = %q", rows)
	}

	// No-parameter SELECT, TABLE, VALUES, WITH, and parenthesized query.
	requireWireOK(t, c.query(`PREPARE count_all AS SELECT COUNT(*) FROM prep_items`))
	rows = rowsOf(t, c.query(`EXECUTE count_all`))
	if len(rows) != 1 || string(rows[0][0]) != "2" {
		t.Fatalf("EXECUTE count_all = %q", rows)
	}
	requireWireOK(t, c.query(`PREPARE tbl_all AS TABLE prep_items`))
	if rows = rowsOf(t, c.query(`EXECUTE tbl_all`)); len(rows) != 2 {
		t.Fatalf("EXECUTE tbl_all = %q, want 2 rows", rows)
	}
	requireWireOK(t, c.query(`PREPARE vals_q (integer, text) AS VALUES ($1, $2)`))
	rows = rowsOf(t, c.query(`EXECUTE vals_q (9, 'nine')`))
	if len(rows) != 1 || string(rows[0][0]) != "9" || string(rows[0][1]) != "nine" {
		t.Fatalf("EXECUTE vals_q = %q", rows)
	}
	requireWireOK(t, c.query(`PREPARE cte_q (integer) AS WITH x AS (SELECT $1::integer AS v) SELECT v FROM x`))
	rows = rowsOf(t, c.query(`EXECUTE cte_q (7)`))
	if len(rows) != 1 || string(rows[0][0]) != "7" {
		t.Fatalf("EXECUTE cte_q = %q", rows)
	}
	requireWireOK(t, c.query(`PREPARE paren_q AS (SELECT 1) UNION (SELECT 2)`))
	if rows = rowsOf(t, c.query(`EXECUTE paren_q`)); len(rows) != 2 {
		t.Fatalf("EXECUTE paren_q = %q, want 2 rows", rows)
	}

	// UPDATE + RETURNING.
	requireWireOK(t, c.query(`PREPARE upd_item (integer, integer) AS UPDATE prep_items SET qty = $2 WHERE id = $1 RETURNING id, qty`))
	rows = rowsOf(t, c.query(`EXECUTE upd_item (1, 99)`))
	if len(rows) != 1 || string(rows[0][0]) != "1" || string(rows[0][1]) != "99" {
		t.Fatalf("EXECUTE upd_item = %q", rows)
	}

	// DELETE.
	requireWireOK(t, c.query(`PREPARE del_item (integer) AS DELETE FROM prep_items WHERE id = $1`))
	m = c.query(`EXECUTE del_item (2)`)
	requireWireOK(t, m)
	if tag := commandTagOf(t, m); tag != "DELETE 1" {
		t.Fatalf("EXECUTE del_item tag = %q, want DELETE 1", tag)
	}

	// DEALLOCATE + DEALLOCATE ALL.
	m = c.query(`DEALLOCATE ins_item`)
	requireWireOK(t, m)
	if tag := commandTagOf(t, m); tag != "DEALLOCATE" {
		t.Fatalf("DEALLOCATE tag = %q, want DEALLOCATE", tag)
	}
	expectError(t, c.query(`EXECUTE ins_item (3, 'c', 3)`), sqlstateInvalidStatementName)
	m = c.query(`DEALLOCATE ALL`)
	requireWireOK(t, m)
	if tag := commandTagOf(t, m); tag != "DEALLOCATE ALL" {
		t.Fatalf("DEALLOCATE ALL tag = %q, want DEALLOCATE ALL", tag)
	}
	expectError(t, c.query(`EXECUTE get_item (1)`), sqlstateInvalidStatementName)
}

func TestSQLPrepareExecuteCaseFoldingAndQuoting(t *testing.T) {
	c := connectSQLCatalog(t)
	requireWireOK(t, c.query(`PREPARE MixedCase AS SELECT 42`))
	rows := rowsOf(t, c.query(`EXECUTE mixedcase`))
	if len(rows) != 1 || string(rows[0][0]) != "42" {
		t.Fatalf("EXECUTE mixedcase = %q", rows)
	}
	requireWireOK(t, c.query(`DEALLOCATE MIXEDCASE`))
	expectError(t, c.query(`EXECUTE mixedcase`), sqlstateInvalidStatementName)

	requireWireOK(t, c.query(`PREPARE "My""Plan" (integer) AS SELECT $1`))
	expectError(t, c.query(`EXECUTE myplan (1)`), sqlstateInvalidStatementName)
	rows = rowsOf(t, c.query(`EXECUTE "My""Plan" (17)`))
	if len(rows) != 1 || string(rows[0][0]) != "17" {
		t.Fatalf("EXECUTE quoted = %q", rows)
	}
	requireWireOK(t, c.query(`DEALLOCATE PREPARE "My""Plan"`))
	expectError(t, c.query(`EXECUTE "My""Plan" (17)`), sqlstateInvalidStatementName)
}

func TestSQLPrepareExecuteLiteralsCastsAndExpressions(t *testing.T) {
	c := connectSQLCatalog(t)
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))
	requireWireOK(t, c.query(`CREATE TABLE prep_lits (id INTEGER PRIMARY KEY, val TEXT, n INTEGER, flag BOOLEAN)`))
	requireWireOK(t, c.query(`PREPARE echo_text (text) AS SELECT $1`))
	requireWireOK(t, c.query(`PREPARE echo_int (integer) AS SELECT $1`))
	requireWireOK(t, c.query(`PREPARE echo_bool (boolean) AS SELECT $1`))
	requireWireOK(t, c.query(`PREPARE echo_any AS SELECT $1`))
	requireWireOK(t, c.query(`PREPARE ins_null (integer, text, integer, boolean) AS INSERT INTO prep_lits VALUES ($1, $2, $3, $4)`))

	// Doubled quotes, escape strings, dollar-quoted strings.
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{`EXECUTE echo_text ('it''s fine')`, "it's fine"},
		{`EXECUTE echo_text (E'a\nb\tc\'d\\e\x41\u0042\U00000043\101')`, "a\nb\tc'd\\eABCA"},
		{`EXECUTE echo_text ($$hi'there$$)`, "hi'there"},
		{`EXECUTE echo_text ($tag$a;b$tag$)`, "a;b"},
		{`EXECUTE echo_text ('42'::text)`, "42"},
		{`EXECUTE echo_text ('foo' || 'bar')`, "foobar"},
		{`EXECUTE echo_text (upper('hello'))`, "HELLO"},
		{`EXECUTE echo_int (-42)`, "-42"},
		{`EXECUTE echo_int (- 7)`, "-7"},
		{`EXECUTE echo_int ('42'::int4)`, "42"},
		{`EXECUTE echo_int (CAST('99' AS integer))`, "99"},
		{`EXECUTE echo_int ('12'::text::int4)`, "12"},
		{`EXECUTE echo_int (INTEGER '55')`, "55"},
		{`EXECUTE echo_int (1 + 2 * 3)`, "7"},
		{`EXECUTE echo_int (abs(-9))`, "9"},
		{`EXECUTE echo_any (-3.5)`, "-3.5"},
		{`EXECUTE echo_any (1.5e2)`, "1.5e2"},
		{`EXECUTE echo_any (CAST(1 + 2 AS integer))`, "3"},
		{`EXECUTE echo_bool (TRUE)`, "t"},
		{`EXECUTE echo_bool (false)`, "f"},
		{`EXECUTE echo_bool (BOOLEAN 't')`, "t"},
	} {
		rows := rowsOf(t, c.query(tc.sql))
		if len(rows) != 1 || string(rows[0][0]) != tc.want {
			t.Fatalf("%s = %q, want %q", tc.sql, rows, tc.want)
		}
	}

	// Typed literal DATE.
	requireWireOK(t, c.query(`PREPARE echo_date (date) AS SELECT $1`))
	rows := rowsOf(t, c.query(`EXECUTE echo_date (DATE '2025-01-02')`))
	if len(rows) != 1 || strings.Trim(string(rows[0][0]), `"`) != "2025-01-02" {
		t.Fatalf("EXECUTE echo_date = %q", rows)
	}

	// NULL argument.
	requireWireOK(t, c.query(`EXECUTE ins_null (1, NULL, NULL::integer, NULL)`))
	rows = rowsOf(t, c.query(`SELECT id, val IS NULL, n IS NULL, flag IS NULL FROM prep_lits WHERE id = 1`))
	if len(rows) != 1 || string(rows[0][1]) != "t" || string(rows[0][2]) != "t" || string(rows[0][3]) != "t" {
		t.Fatalf("NULL insert rows = %q", rows)
	}

	// Expression error (division by zero).
	expectError(t, c.query(`EXECUTE echo_int (1 / 0)`), sqlstateDivisionByZero)
}

func TestSQLPrepareExtendedInteropAndCatalogView(t *testing.T) {
	c := connectSQLCatalog(t)
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))
	requireWireOK(t, c.query(`CREATE TABLE prep_interop (id INTEGER PRIMARY KEY, name TEXT)`))
	requireWireOK(t, c.query(`INSERT INTO prep_interop VALUES (1, 'one'), (2, 'two')`))

	// Create one statement via SQL PREPARE and one via extended Parse.
	requireWireOK(t, c.query(`PREPARE sql_stmt (integer) AS SELECT name FROM prep_interop WHERE id = $1`))
	c.send(msgParse, parseMsg("wire_stmt", `SELECT id, name FROM prep_interop WHERE id = $1`))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))

	// Execute SQL-prepared statement via extended protocol (Describe/Bind/Execute).
	c.send(msgDescribe, describeMsg(targetStatement, "sql_stmt"))
	c.send(msgBind, bindMsg("", "sql_stmt", nil, [][]byte{[]byte("1")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	msgs := c.until(msgReadyForQuery)
	requireWireOK(t, msgs)
	if rows := rowsOf(t, msgs); len(rows) != 1 || string(rows[0][0]) != "one" {
		t.Fatalf("extended Execute of SQL PREPARE = %q", rows)
	}

	// Execute extended-prepared statement via SQL EXECUTE.
	rows := rowsOf(t, c.query(`EXECUTE wire_stmt (2)`))
	if len(rows) != 1 || string(rows[0][0]) != "2" || string(rows[0][1]) != "two" {
		t.Fatalf("SQL EXECUTE of wire Parse = %q", rows)
	}

	// Verify pg_prepared_statements shows both statements accurately.
	rows = rowsOf(t, c.query(`SELECT name, parameter_types, result_types, from_sql, statement FROM pg_prepared_statements ORDER BY name`))
	if len(rows) != 2 {
		t.Fatalf("pg_prepared_statements = %q, want 2 rows", rows)
	}
	if string(rows[0][0]) != "sql_stmt" || string(rows[0][1]) != "{integer}" ||
		string(rows[0][2]) != "{text}" || string(rows[0][3]) != "true" ||
		!strings.HasPrefix(string(rows[0][4]), "PREPARE sql_stmt") {
		t.Fatalf("sql_stmt row = %q", rows[0])
	}
	if string(rows[1][0]) != "wire_stmt" || string(rows[1][3]) != "false" {
		t.Fatalf("wire_stmt row = %q", rows[1])
	}

	// Filter pg_prepared_statements with WHERE inside a transaction.
	requireWireOK(t, c.query(`BEGIN`))
	txMsgs := c.query(`SELECT name FROM pg_prepared_statements WHERE from_sql = true`)
	requireWireOK(t, txMsgs)
	rows = rowsOf(t, txMsgs)
	if len(rows) != 1 || string(rows[0][0]) != "sql_stmt" {
		t.Fatalf("pg_prepared_statements in tx = %q", rows)
	}
	requireWireOK(t, c.query(`COMMIT`))

	// Deallocate extended statement via SQL, and SQL statement via extended Close.
	requireWireOK(t, c.query(`DEALLOCATE wire_stmt`))
	c.send(msgClose, closeMsg(targetStatement, "sql_stmt"))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))
	expectError(t, c.query(`EXECUTE sql_stmt (1)`), sqlstateInvalidStatementName)
	expectError(t, c.query(`EXECUTE wire_stmt (1)`), sqlstateInvalidStatementName)
}

func TestSQLPrepareTransactionsRollbackDiscardAndBatch(t *testing.T) {
	c := connectSQLCatalog(t)
	requireWireOK(t, c.query(`CREATE TABLE prep_tx (id INTEGER PRIMARY KEY)`))

	// PREPARE inside a rolled-back transaction survives ROLLBACK, while DML rolls back.
	requireWireOK(t, c.query(`BEGIN`))
	requireWireOK(t, c.query(`PREPARE tx_ins (integer) AS INSERT INTO prep_tx (id) VALUES ($1)`))
	requireWireOK(t, c.query(`EXECUTE tx_ins (10)`))
	requireWireOK(t, c.query(`ROLLBACK`))

	rows := rowsOf(t, c.query(`SELECT COUNT(*) FROM prep_tx`))
	if len(rows) != 1 || string(rows[0][0]) != "0" {
		t.Fatalf("after ROLLBACK count = %q, want 0", rows)
	}
	requireWireOK(t, c.query(`EXECUTE tx_ins (20)`))
	rows = rowsOf(t, c.query(`SELECT id FROM prep_tx`))
	if len(rows) != 1 || string(rows[0][0]) != "20" {
		t.Fatalf("after surviving PREPARE insert = %q, want 20", rows)
	}

	// Failed transaction rejects EXECUTE with 25P02.
	requireWireOK(t, c.query(`BEGIN`))
	expectError(t, c.query(`EXECUTE tx_ins (20)`), sqlstateUniqueViolation)
	expectError(t, c.query(`EXECUTE tx_ins (30)`), sqlstateFailedTransaction)
	requireWireOK(t, c.query(`ROLLBACK`))

	// DISCARD ALL removes SQL-prepared statements.
	requireWireOK(t, c.query(`DISCARD ALL`))
	expectError(t, c.query(`EXECUTE tx_ins (40)`), sqlstateInvalidStatementName)

	// Multi-statement simple query: PREPARE + EXECUTE + DEALLOCATE.
	msgs := c.query(`PREPARE batch_q (integer) AS SELECT $1 + 10; EXECUTE batch_q (5); DEALLOCATE batch_q`)
	requireWireOK(t, msgs)
	if rows := rowsOf(t, msgs); len(rows) != 1 || string(rows[0][0]) != "15" {
		t.Fatalf("batch PREPARE/EXECUTE/DEALLOCATE = %q", rows)
	}
	expectError(t, c.query(`EXECUTE batch_q (1)`), sqlstateInvalidStatementName)
}

func TestSQLPrepareExecuteErrors(t *testing.T) {
	c := connectSQLCatalog(t)
	requireWireOK(t, c.query(`PREPARE dup_stmt (integer) AS SELECT $1`))
	expectError(t, c.query(`PREPARE dup_stmt AS SELECT 1`), sqlstateDuplicateStatement)

	// Duplicate against extended Parse.
	c.send(msgParse, parseMsg("ext_dup", `SELECT 1`))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))
	expectError(t, c.query(`PREPARE ext_dup AS SELECT 2`), sqlstateDuplicateStatement)

	// Unknown statement.
	expectError(t, c.query(`EXECUTE no_such_stmt`), sqlstateInvalidStatementName)

	// Wrong parameter count.
	fields := expectError(t, c.query(`EXECUTE dup_stmt`), sqlstateSyntaxError)
	if !strings.Contains(fields['D'], "Expected 1 parameters but got 0.") {
		t.Fatalf("wrong param count detail = %q", fields['D'])
	}
	expectError(t, c.query(`EXECUTE dup_stmt (1, 2)`), sqlstateSyntaxError)

	// Invalid type conversion and incompatible cast.
	expectError(t, c.query(`EXECUTE dup_stmt ('abc')`), sqlstateInvalidTextRepresentation)
	expectError(t, c.query(`EXECUTE dup_stmt (true::boolean)`), sqlstateDatatypeMismatch)

	// Unknown type name.
	expectError(t, c.query(`PREPARE bad_type (no_such_type) AS SELECT $1`), sqlstateUndefinedObject)

	// Syntax errors.
	for _, bad := range []string{
		`PREPARE`,
		`PREPARE p AS`,
		`PREPARE p () AS SELECT 1`,
		`PREPARE p SELECT 1`,
		`PREPARE p AS CREATE TABLE x (id INT)`,
		`PREPARE p AS BEGIN`,
		`PREPARE p AS SET work_mem = '4MB'`,
		`PREPARE p AS PREPARE q AS SELECT 1`,
		`PREPARE p AS EXECUTE dup_stmt`,
		`PREPARE p AS DEALLOCATE dup_stmt`,
		`PREPARE p (int, int) AS SELECT $1`,
		`EXECUTE dup_stmt ()`,
		`EXECUTE dup_stmt ($1)`,
		`EXECUTE dup_stmt (?)`,
		`EXECUTE dup_stmt (DEFAULT)`,
	} {
		expectError(t, c.query(bad), sqlstateSyntaxError)
	}

	// Multi-statement PREPARE body rejected on extended Parse.
	c.send(msgParse, parseMsg("", `PREPARE multi_p AS SELECT 1; SELECT 2`))
	c.send(msgSync, nil)
	expectError(t, c.until(msgReadyForQuery), sqlstateSyntaxError)

	// Extended Parse/Bind/Execute of PREPARE and EXECUTE themselves.
	c.send(msgParse, parseMsg("", `PREPARE via_wire (integer) AS SELECT $1 + 1`))
	c.send(msgBind, bindMsg("", "", nil, nil, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	requireWireOK(t, c.until(msgReadyForQuery))

	c.send(msgParse, parseMsg("", `EXECUTE via_wire (41)`))
	c.send(msgBind, bindMsg("", "", nil, nil, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	msgs := c.until(msgReadyForQuery)
	requireWireOK(t, msgs)
	if rows := rowsOf(t, msgs); len(rows) != 1 || string(rows[0][0]) != "42" {
		t.Fatalf("extended Execute of SQL EXECUTE = %q", rows)
	}
}
