package pgwire

import (
	"fmt"
	"testing"
)

func requireCursorTag(t *testing.T, msgs []backendMessage, want string) {
	t.Helper()
	if has(msgs, msgErrorResponse) {
		t.Fatalf("want tag %q, got error: %s", want, formatError(find(t, msgs, msgErrorResponse).body))
	}
	if got := commandTagOf(t, msgs); got != want {
		t.Fatalf("CommandComplete tag = %q, want %q (msgs=%s)", got, want, tags(msgs))
	}
}

func requireCursorRows(t *testing.T, msgs []backendMessage, wantTag string, wantFirstCol ...string) {
	t.Helper()
	requireCursorTag(t, msgs, wantTag)
	rows := rowsOf(t, msgs)
	if len(rows) != len(wantFirstCol) {
		t.Fatalf("%s: got %d rows (%q), want %d (%q)", wantTag, len(rows), rows, len(wantFirstCol), wantFirstCol)
	}
	for i, w := range wantFirstCol {
		if got := string(rows[i][0]); got != w {
			t.Fatalf("%s: row %d col 0 = %q, want %q (all=%q)", wantTag, i, got, w, rows)
		}
	}
}

func setupCursorTable(t *testing.T, c *testClient) {
	t.Helper()
	requireCursorTag(t, c.query(`CREATE TABLE cur_items (id INT PRIMARY KEY, name TEXT)`), "CREATE TABLE")
	requireCursorTag(t, c.query(`INSERT INTO cur_items VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')`), "INSERT 0 5")
}

func TestHoldCursorSimpleLifecycleAndSnapshot(t *testing.T) {
	c := connectSQLCatalog(t)
	setupCursorTable(t, c)

	// Non-hold DECLARE outside a transaction fails with 25P01.
	expectError(t, c.query(`DECLARE bad_c CURSOR FOR SELECT id FROM cur_items`), sqlstateNoActiveTransaction)

	// WITH HOLD DECLARE outside a transaction succeeds and persists.
	requireCursorTag(t, c.query(`DECLARE top_hold CURSOR WITH HOLD FOR SELECT id FROM cur_items WHERE id <= 2 ORDER BY id`), "DECLARE CURSOR")
	requireCursorRows(t, c.query(`FETCH 1 FROM top_hold`), "FETCH 1", "1")
	requireCursorRows(t, c.query(`FETCH ALL FROM top_hold`), "FETCH 1", "2")
	requireCursorTag(t, c.query(`CLOSE top_hold`), "CLOSE CURSOR")

	// WITH HOLD cursor inside a transaction captures DECLARE-time snapshot and survives COMMIT.
	requireCursorTag(t, c.query(`BEGIN`), "BEGIN")
	requireCursorTag(t, c.query(`INSERT INTO cur_items VALUES (6, 'f')`), "INSERT 0 1")
	requireCursorTag(t, c.query(`DECLARE h CURSOR WITH HOLD FOR SELECT id FROM cur_items ORDER BY id`), "DECLARE CURSOR")
	requireCursorTag(t, c.query(`DECLARE nh CURSOR WITHOUT HOLD FOR SELECT id FROM cur_items ORDER BY id`), "DECLARE CURSOR")
	// Mutations after DECLARE must not affect the cursor snapshot.
	requireCursorTag(t, c.query(`INSERT INTO cur_items VALUES (7, 'g')`), "INSERT 0 1")
	requireCursorTag(t, c.query(`DELETE FROM cur_items WHERE id = 1`), "DELETE 1")
	requireCursorRows(t, c.query(`FETCH 2 FROM h`), "FETCH 2", "1", "2")
	requireCursorRows(t, c.query(`FETCH 1 FROM nh`), "FETCH 1", "1")
	requireCursorTag(t, c.query(`COMMIT`), "COMMIT")

	// Non-hold cursor is closed on COMMIT.
	expectError(t, c.query(`FETCH 1 FROM nh`), sqlstateInvalidCursorName)

	// WITH HOLD cursor remains readable across subsequent transactions and ROLLBACKs.
	requireCursorRows(t, c.query(`FETCH 2 FROM h`), "FETCH 2", "3", "4")
	requireCursorTag(t, c.query(`BEGIN`), "BEGIN")
	requireCursorTag(t, c.query(`DELETE FROM cur_items`), "DELETE 6")
	requireCursorTag(t, c.query(`ROLLBACK`), "ROLLBACK")
	requireCursorRows(t, c.query(`FETCH ALL FROM h`), "FETCH 2", "5", "6")
	requireCursorRows(t, c.query(`FETCH NEXT FROM h`), "FETCH 0")
	requireCursorTag(t, c.query(`CLOSE h`), "CLOSE CURSOR")
	expectError(t, c.query(`FETCH 1 FROM h`), sqlstateInvalidCursorName)
}

func TestHoldCursorClosedOnRollbackAndAbortedCommit(t *testing.T) {
	c := connectSQLCatalog(t)
	setupCursorTable(t, c)

	// Committed hold cursor survives a later ROLLBACK; newly declared hold cursor does not.
	requireCursorTag(t, c.query(`DECLARE kept CURSOR WITH HOLD FOR SELECT id FROM cur_items WHERE id <= 2 ORDER BY id`), "DECLARE CURSOR")
	requireCursorTag(t, c.query(`BEGIN`), "BEGIN")
	requireCursorTag(t, c.query(`DECLARE rolled CURSOR WITH HOLD FOR SELECT id FROM cur_items ORDER BY id`), "DECLARE CURSOR")
	requireCursorRows(t, c.query(`FETCH 1 FROM rolled`), "FETCH 1", "1")
	requireCursorTag(t, c.query(`ROLLBACK`), "ROLLBACK")

	expectError(t, c.query(`FETCH 1 FROM rolled`), sqlstateInvalidCursorName)
	requireCursorRows(t, c.query(`FETCH ALL FROM kept`), "FETCH 2", "1", "2")

	// COMMIT in an aborted transaction acts as ROLLBACK and closes hold cursors created in that tx.
	requireCursorTag(t, c.query(`BEGIN`), "BEGIN")
	requireCursorTag(t, c.query(`DECLARE aborted_h CURSOR WITH HOLD FOR SELECT id FROM cur_items ORDER BY id`), "DECLARE CURSOR")
	expectError(t, c.query(`SELECT nonexistent_col FROM cur_items`), sqlstateUndefinedColumn)
	requireCursorTag(t, c.query(`COMMIT`), "ROLLBACK")
	expectError(t, c.query(`FETCH 1 FROM aborted_h`), sqlstateInvalidCursorName)
	// Previously committed hold cursor is still open.
	requireCursorRows(t, c.query(`FETCH FIRST FROM kept`), "FETCH 1", "1")
}

func TestHoldCursorSavepointSemantics(t *testing.T) {
	c := connectSQLCatalog(t)
	setupCursorTable(t, c)

	requireCursorTag(t, c.query(`BEGIN`), "BEGIN")
	requireCursorTag(t, c.query(`DECLARE outer_c CURSOR FOR SELECT id FROM cur_items ORDER BY id`), "DECLARE CURSOR")
	requireCursorTag(t, c.query(`SAVEPOINT sp1`), "SAVEPOINT")
	requireCursorTag(t, c.query(`DECLARE inner_h CURSOR WITH HOLD FOR SELECT id FROM cur_items ORDER BY id`), "DECLARE CURSOR")
	requireCursorRows(t, c.query(`FETCH 2 FROM outer_c`), "FETCH 2", "1", "2")
	requireCursorTag(t, c.query(`ROLLBACK TO SAVEPOINT sp1`), "ROLLBACK")

	// Cursor declared before savepoint remains open and its position is NOT rewound.
	requireCursorRows(t, c.query(`FETCH 1 FROM outer_c`), "FETCH 1", "3")
	// Cursor declared after savepoint is closed by ROLLBACK TO.
	expectError(t, c.query(`FETCH 1 FROM inner_h`), sqlstateInvalidCursorName)
	requireCursorTag(t, c.query(`ROLLBACK`), "ROLLBACK")
}

func TestCursorFetchAndMoveDirections(t *testing.T) {
	c := connectSQLCatalog(t)
	setupCursorTable(t, c)

	requireCursorTag(t, c.query(`BEGIN`), "BEGIN")
	requireCursorTag(t, c.query(`DECLARE sc SCROLL CURSOR FOR SELECT id FROM cur_items ORDER BY id`), "DECLARE CURSOR")

	// Initial position is before first row (0).
	requireCursorRows(t, c.query(`FETCH PRIOR FROM sc`), "FETCH 0")
	requireCursorRows(t, c.query(`FETCH 0 FROM sc`), "FETCH 0")
	requireCursorRows(t, c.query(`FETCH RELATIVE 0 FROM sc`), "FETCH 0")

	// Forward variants and optional FROM/IN.
	requireCursorRows(t, c.query(`FETCH sc`), "FETCH 1", "1")
	requireCursorRows(t, c.query(`FETCH NEXT IN sc`), "FETCH 1", "2")
	requireCursorRows(t, c.query(`FETCH FORWARD sc`), "FETCH 1", "3")
	requireCursorRows(t, c.query(`FETCH FORWARD 0 FROM sc`), "FETCH 0")
	requireCursorRows(t, c.query(`FETCH RELATIVE 0 FROM sc`), "FETCH 1", "3")
	requireCursorRows(t, c.query(`FETCH 2 sc`), "FETCH 2", "4", "5")
	requireCursorRows(t, c.query(`FETCH NEXT FROM sc`), "FETCH 0")

	// Backward variants.
	requireCursorRows(t, c.query(`FETCH PRIOR FROM sc`), "FETCH 1", "5")
	requireCursorRows(t, c.query(`FETCH BACKWARD 2 FROM sc`), "FETCH 2", "4", "3")
	requireCursorRows(t, c.query(`FETCH -1 FROM sc`), "FETCH 1", "2")
	requireCursorRows(t, c.query(`FETCH BACKWARD -2 FROM sc`), "FETCH 2", "3", "4")
	requireCursorRows(t, c.query(`FETCH BACKWARD ALL FROM sc`), "FETCH 3", "3", "2", "1")
	requireCursorRows(t, c.query(`FETCH BACKWARD FROM sc`), "FETCH 0")

	// FIRST / LAST / ABSOLUTE / RELATIVE.
	requireCursorRows(t, c.query(`FETCH LAST FROM sc`), "FETCH 1", "5")
	requireCursorRows(t, c.query(`FETCH FIRST FROM sc`), "FETCH 1", "1")
	requireCursorRows(t, c.query(`FETCH ABSOLUTE 3 FROM sc`), "FETCH 1", "3")
	requireCursorRows(t, c.query(`FETCH ABSOLUTE -2 FROM sc`), "FETCH 1", "4")
	requireCursorRows(t, c.query(`FETCH ABSOLUTE 0 FROM sc`), "FETCH 0")
	requireCursorRows(t, c.query(`FETCH RELATIVE 2 FROM sc`), "FETCH 1", "2")
	requireCursorRows(t, c.query(`FETCH RELATIVE -1 FROM sc`), "FETCH 1", "1")
	requireCursorRows(t, c.query(`FETCH RELATIVE -10 FROM sc`), "FETCH 0")
	requireCursorRows(t, c.query(`FETCH FORWARD ALL FROM sc`), "FETCH 5", "1", "2", "3", "4", "5")

	// MOVE commands.
	requireCursorTag(t, c.query(`MOVE ABSOLUTE 0 FROM sc`), "MOVE 0")
	requireCursorTag(t, c.query(`MOVE 2 FROM sc`), "MOVE 2")
	requireCursorRows(t, c.query(`FETCH 1 FROM sc`), "FETCH 1", "3")
	requireCursorTag(t, c.query(`MOVE RELATIVE 0 FROM sc`), "MOVE 1")
	requireCursorTag(t, c.query(`MOVE 0 FROM sc`), "MOVE 0")
	requireCursorTag(t, c.query(`MOVE BACKWARD 1 FROM sc`), "MOVE 1")
	requireCursorRows(t, c.query(`FETCH 1 FROM sc`), "FETCH 1", "3")
	requireCursorTag(t, c.query(`MOVE ALL FROM sc`), "MOVE 2")
	requireCursorRows(t, c.query(`FETCH 1 FROM sc`), "FETCH 0")
	requireCursorTag(t, c.query(`MOVE BACKWARD ALL FROM sc`), "MOVE 5")
	requireCursorRows(t, c.query(`FETCH FIRST FROM sc`), "FETCH 1", "1")
	requireCursorTag(t, c.query(`COMMIT`), "COMMIT")
}

func TestCursorNoScrollAndErrors(t *testing.T) {
	c := connectSQLCatalog(t)
	setupCursorTable(t, c)

	requireCursorTag(t, c.query(`BEGIN`), "BEGIN")
	requireCursorTag(t, c.query(`DECLARE ns NO SCROLL CURSOR FOR SELECT id FROM cur_items ORDER BY id`), "DECLARE CURSOR")
	// Duplicate cursor name -> 42P03 (including case folding).
	expectError(t, c.query(`DECLARE NS CURSOR FOR SELECT 1`), sqlstateDuplicateCursor)
	// Restart transaction after the error.
	requireCursorTag(t, c.query(`ROLLBACK`), "ROLLBACK")
	requireCursorTag(t, c.query(`BEGIN`), "BEGIN")
	requireCursorTag(t, c.query(`DECLARE ns NO SCROLL CURSOR FOR SELECT id FROM cur_items ORDER BY id`), "DECLARE CURSOR")

	requireCursorRows(t, c.query(`FETCH 2 FROM ns`), "FETCH 2", "1", "2")
	for _, bad := range []string{
		`FETCH PRIOR FROM ns`,
		`FETCH FIRST FROM ns`,
		`FETCH LAST FROM ns`,
		`FETCH ABSOLUTE 1 FROM ns`,
		`FETCH RELATIVE -1 FROM ns`,
		`FETCH BACKWARD 1 FROM ns`,
		`FETCH BACKWARD ALL FROM ns`,
		`FETCH -1 FROM ns`,
		`MOVE BACKWARD 1 FROM ns`,
		`MOVE PRIOR FROM ns`,
	} {
		expectError(t, c.query(bad), sqlstateObjectNotInPrereqState)
		// Failed statement aborts transaction; restart cleanly.
		requireCursorTag(t, c.query(`ROLLBACK`), "ROLLBACK")
		requireCursorTag(t, c.query(`BEGIN`), "BEGIN")
		requireCursorTag(t, c.query(`DECLARE ns NO SCROLL CURSOR FOR SELECT id FROM cur_items ORDER BY id`), "DECLARE CURSOR")
		requireCursorRows(t, c.query(`FETCH 2 FROM ns`), "FETCH 2", "1", "2")
	}
	requireCursorTag(t, c.query(`COMMIT`), "COMMIT")

	// Missing cursor errors -> 34000.
	expectError(t, c.query(`FETCH 1 FROM missing_c`), sqlstateInvalidCursorName)
	expectError(t, c.query(`MOVE 1 FROM missing_c`), sqlstateInvalidCursorName)
	expectError(t, c.query(`CLOSE missing_c`), sqlstateInvalidCursorName)

	// Syntax errors -> 42601.
	expectError(t, c.query(`DECLARE c SCROLL NO SCROLL CURSOR FOR SELECT 1`), sqlstateSyntaxError)
	expectError(t, c.query(`DECLARE c CURSOR FOR`), sqlstateSyntaxError)
	expectError(t, c.query(`DECLARE c CURSOR WITH HOLD FOR INSERT INTO cur_items VALUES (9, 'z')`), sqlstateSyntaxError)
}

func TestCursorCloseAllDiscardAllAndQuotedNames(t *testing.T) {
	c := connectSQLCatalog(t)
	setupCursorTable(t, c)

	requireCursorTag(t, c.query(`DECLARE "MyCur" CURSOR WITH HOLD FOR SELECT id FROM cur_items WHERE id <= 2 ORDER BY id`), "DECLARE CURSOR")
	requireCursorTag(t, c.query(`DECLARE "all" CURSOR WITH HOLD FOR SELECT id FROM cur_items WHERE id = 3`), "DECLARE CURSOR")
	requireCursorTag(t, c.query(`DECLARE c2 CURSOR WITH HOLD FOR SELECT id FROM cur_items WHERE id = 4`), "DECLARE CURSOR")

	// CLOSE "all" closes only the cursor literally named "all", not CLOSE ALL.
	requireCursorTag(t, c.query(`CLOSE "all"`), "CLOSE CURSOR")
	expectError(t, c.query(`FETCH 1 FROM "all"`), sqlstateInvalidCursorName)
	requireCursorRows(t, c.query(`FETCH 1 FROM "MyCur"`), "FETCH 1", "1")
	requireCursorRows(t, c.query(`FETCH 1 FROM c2`), "FETCH 1", "4")

	// CLOSE ALL closes remaining cursors.
	requireCursorTag(t, c.query(`CLOSE ALL`), "CLOSE CURSOR")
	expectError(t, c.query(`FETCH 1 FROM "MyCur"`), sqlstateInvalidCursorName)
	expectError(t, c.query(`FETCH 1 FROM c2`), sqlstateInvalidCursorName)

	// DISCARD ALL closes holdable cursors.
	requireCursorTag(t, c.query(`DECLARE d1 CURSOR WITH HOLD FOR SELECT id FROM cur_items ORDER BY id`), "DECLARE CURSOR")
	requireCursorTag(t, c.query(`DISCARD ALL`), "DISCARD")
	expectError(t, c.query(`FETCH 1 FROM d1`), sqlstateInvalidCursorName)
}

func TestCursorExtendedProtocolAndBinary(t *testing.T) {
	c := connectSQLCatalog(t)
	setupCursorTable(t, c)

	// Extended query DECLARE with $1 parameter, WITH HOLD, Describe, Bind, Execute.
	c.send(msgParse, parseMsg("decl", `DECLARE ec CURSOR WITH HOLD FOR SELECT id, name FROM cur_items WHERE id >= $1 ORDER BY id`, oidInt4))
	c.send(msgDescribe, describeMsg(targetStatement, "decl"))
	c.send(msgBind, bindMsg("", "decl", []int16{formatText}, [][]byte{[]byte("3")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	msgs := c.until(msgReadyForQuery)
	if has(msgs, msgErrorResponse) {
		t.Fatalf("extended DECLARE failed: %s", formatError(find(t, msgs, msgErrorResponse).body))
	}
	if got := decodeParameterDescription(t, find(t, msgs, msgParameterDesc).body); len(got) != 1 || got[0] != oidInt4 {
		t.Fatalf("DECLARE ParameterDescription = %v, want [%d]", got, oidInt4)
	}
	if !has(msgs, msgNoData) {
		t.Fatalf("expected NoData for DECLARE, got %s", tags(msgs))
	}
	requireCursorTag(t, msgs, "DECLARE CURSOR")

	// Extended query FETCH with Describe.
	c.send(msgParse, parseMsg("", `FETCH 2 FROM ec`))
	c.send(msgDescribe, describeMsg(targetStatement, ""))
	c.send(msgBind, bindMsg("", "", nil, nil, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	msgs = c.until(msgReadyForQuery)
	requireCursorRows(t, msgs, "FETCH 2", "3", "4")
	if cols := decodeRowDescription(t, find(t, msgs, msgRowDescription).body); len(cols) != 2 || cols[0].name != "id" || cols[1].name != "name" {
		t.Fatalf("FETCH RowDescription = %+v", cols)
	}

	// Extended query MOVE and CLOSE.
	requireCursorTag(t, c.extendedSQL(`MOVE BACKWARD 1 FROM ec`, nil), "MOVE 1")
	requireCursorRows(t, c.extendedSQL(`FETCH ALL FROM ec`, nil), "FETCH 2", "4", "5")
	requireCursorTag(t, c.extendedSQL(`CLOSE ec`, nil), "CLOSE CURSOR")

	// BINARY cursor sets format=1 in RowDescription.
	requireCursorTag(t, c.query(`DECLARE bc BINARY CURSOR WITH HOLD FOR SELECT id FROM cur_items WHERE id = 1`), "DECLARE CURSOR")
	bmsgs := c.query(`FETCH 1 FROM bc`)
	requireCursorTag(t, bmsgs, "FETCH 1")
	bcols := decodeRowDescription(t, find(t, bmsgs, msgRowDescription).body)
	if len(bcols) != 1 || bcols[0].format != formatBinary {
		t.Fatalf("BINARY cursor RowDescription format = %+v, want binary (%d)", bcols, formatBinary)
	}
	requireCursorTag(t, c.query(`CLOSE bc`), "CLOSE CURSOR")

	// Fixed-result cursor (SELECT 1).
	requireCursorTag(t, c.query(`DECLARE fc CURSOR WITH HOLD FOR SELECT 1`), "DECLARE CURSOR")
	requireCursorRows(t, c.query(`FETCH ALL FROM fc`), "FETCH 1", "1")
	requireCursorRows(t, c.query(`FETCH FIRST FROM fc`), "FETCH 1", "1")
	requireCursorTag(t, c.query(`CLOSE fc`), "CLOSE CURSOR")

	// Multi-statement simple query containing BEGIN; DECLARE; FETCH; MOVE; COMMIT.
	mmsgs := c.query(`BEGIN; DECLARE mc CURSOR FOR SELECT id FROM cur_items ORDER BY id; MOVE 1 FROM mc; FETCH 2 FROM mc; COMMIT;`)
	if has(mmsgs, msgErrorResponse) {
		t.Fatalf("multi-statement cursor batch failed: %s", formatError(find(t, mmsgs, msgErrorResponse).body))
	}
	var gotTags []string
	for _, m := range mmsgs {
		if m.tag == msgCommandComplete {
			gotTags = append(gotTags, string(m.body[:len(m.body)-1]))
		}
	}
	wantTags := []string{"BEGIN", "DECLARE CURSOR", "MOVE 1", "FETCH 2", "COMMIT"}
	if fmt.Sprint(gotTags) != fmt.Sprint(wantTags) {
		t.Fatalf("multi-statement tags = %v, want %v", gotTags, wantTags)
	}
	if rows := rowsOf(t, mmsgs); len(rows) != 2 || string(rows[0][0]) != "2" || string(rows[1][0]) != "3" {
		t.Fatalf("multi-statement rows = %q, want 2, 3", rows)
	}
}

func TestHoldCursorResultLimits(t *testing.T) {
	srv, err := NewServer(testDatabase(t, "users", corpus), Options{
		Auth:           Trust(),
		MaxResultRows:  2,
		MaxResultBytes: UnlimitedResults,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	c := dial(t, srv)
	c.startup(map[string]string{"user": "tester"})

	// Server row limit enforced with 54000.
	expectError(t, c.query(`DECLARE over_rows CURSOR WITH HOLD FOR SELECT id FROM users ORDER BY id`), sqlstateProgramLimitExceeded)
	expectError(t, c.query(`FETCH 1 FROM over_rows`), sqlstateInvalidCursorName)

	// Session byte limit enforced with 54000.
	srv2, err := NewServer(testDatabase(t, "users", corpus), Options{Auth: Trust()})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(func() { _ = srv2.Close() })
	c2 := dial(t, srv2)
	c2.startup(map[string]string{"user": "tester"})
	requireCursorTag(t, c2.query(`SET vibedb.max_result_bytes = 64`), "SET")
	expectError(t, c2.query(`DECLARE over_bytes CURSOR WITH HOLD FOR SELECT id, name FROM users ORDER BY id`), sqlstateProgramLimitExceeded)
	expectError(t, c2.query(`FETCH 1 FROM over_bytes`), sqlstateInvalidCursorName)
}
