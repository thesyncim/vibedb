package gateway

import (
	"fmt"
	"strconv"
	"testing"
)

func TestTempTableRF3ClusterAutocommitAndIsolation(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	sessA := openSQLDiagnosticWireSession(t, h.server)
	sessB := openSQLDiagnosticWireSession(t, h.server)

	h.resetCounters()

	// Create rich temp table on Session A (SERIAL, DEFAULT, CHECK, UNIQUE, composite/no-PK variants)
	// with ZERO cluster Raft/2PC overhead.
	wireRequireOK(t, sessA.query(t, `
		CREATE TEMP TABLE scratch (
			id SERIAL PRIMARY KEY,
			code TEXT UNIQUE,
			score INT DEFAULT 10 CHECK (score >= 0)
		)
	`), 'I')
	ret := wireRows(t, sessA.query(t, `INSERT INTO scratch (code) VALUES ('alpha') RETURNING id, score`))
	if len(ret) != 1 || ret[0][0] != "1" || ret[0][1] != "10" {
		t.Fatalf("INSERT RETURNING on temp table = %v, want [[1 10]]", ret)
	}
	// A unique index that would drop the expression or the condition.
	requireWireSQLState(t, "expression", sessA.query(t, `CREATE UNIQUE INDEX u ON scratch (lower(code))`), "0A000")
	requireWireSQLState(t, "condition", sessA.query(t, `CREATE UNIQUE INDEX u ON scratch (score) WHERE score > 5`), "0A000")
	// CHECK violation -> SQLSTATE 23514.
	if code := wireErrorSQLState(t, sessA.query(t, `INSERT INTO scratch (code, score) VALUES ('bad', -1)`)); code != "23514" {
		t.Fatalf("CHECK violation SQLSTATE = %s, want 23514", code)
	}
	// UNIQUE violation -> SQLSTATE 23505.
	if code := wireErrorSQLState(t, sessA.query(t, `INSERT INTO scratch (code, score) VALUES ('alpha', 5)`)); code != "23505" {
		t.Fatalf("UNIQUE violation SQLSTATE = %s, want 23505", code)
	}

	// Composite PK temp table (not restricted by cluster single-PK limits!).
	wireRequireOK(t, sessA.query(t, `CREATE TEMP TABLE comp_temp (a INT, b INT, val TEXT, PRIMARY KEY (a, b))`), 'I')
	wireRequireOK(t, sessA.query(t, `INSERT INTO comp_temp (a, b, val) VALUES (1, 2, 'ok')`), 'I')
	wireRequireOK(t, sessA.query(t, `UPDATE comp_temp SET val = 'updated' WHERE a = 1 AND b = 2`), 'I')
	compRows := wireRows(t, sessA.query(t, `SELECT val FROM comp_temp WHERE a = 1 AND b = 2`))
	if len(compRows) != 1 || compRows[0][0] != `"updated"` {
		t.Fatalf("comp_temp rows = %v, want [[%q]]", compRows, `"updated"`)
	}

	// Zero distributed transaction/Raft work occurred for pure temp-table SQL.
	if h.stageCalls.Load() != 0 || h.singleHits.Load() != 0 {
		t.Fatalf("temp tables unexpectedly invoked distributed txn layer: stage=%d single=%d",
			h.stageCalls.Load(), h.singleHits.Load())
	}

	// Session B cannot see Session A's temp table (SQLSTATE 42P01).
	if code := wireErrorSQLState(t, sessB.query(t, `SELECT id FROM scratch`)); code != "42P01" {
		t.Fatalf("sessB reading sessA temp table SQLSTATE = %s, want 42P01", code)
	}

	// Session B can independently create its own temp table named "scratch".
	wireRequireOK(t, sessB.query(t, `CREATE TEMPORARY TABLE scratch (k TEXT, v INT)`), 'I')
	wireRequireOK(t, sessB.query(t, `INSERT INTO scratch (k, v) VALUES ('b1', 42), ('b1', 42)`), 'I')
	rowsB := wireRows(t, sessB.query(t, `SELECT SUM(v) FROM scratch WHERE k = 'b1'`))
	if len(rowsB) != 1 || rowsB[0][0] != "84" {
		t.Fatalf("sessB scratch sum = %v, want [[84]]", rowsB)
	}

	// Non-temporary ON COMMIT is rejected with SQLSTATE 42601.
	if code := wireErrorSQLState(t, sessA.query(t, `CREATE TABLE bad_perm (id TEXT PRIMARY KEY) ON COMMIT DROP`)); code != "42601" {
		t.Fatalf("non-temp ON COMMIT SQLSTATE = %s, want 42601", code)
	}

	// ALTER TABLE, CREATE INDEX, TRUNCATE, DROP TABLE on temp table.
	wireRequireOK(t, sessA.query(t, `ALTER TABLE scratch ADD COLUMN note TEXT DEFAULT 'hi'`), 'I')
	wireRequireOK(t, sessA.query(t, `CREATE INDEX idx_scratch_score ON scratch (score)`), 'I')
	noteRows := wireRows(t, sessA.query(t, `SELECT note FROM scratch WHERE id = 1`))
	if len(noteRows) != 1 || noteRows[0][0] != `"hi"` {
		t.Fatalf("altered temp note = %v, want [[%q]]", noteRows, `"hi"`)
	}
	wireRequireOK(t, sessA.query(t, `TRUNCATE TABLE scratch`), 'I')
	emptyRows := wireRows(t, sessA.query(t, `SELECT COUNT(*) FROM scratch`))
	if len(emptyRows) != 1 || emptyRows[0][0] != "0" {
		t.Fatalf("truncated temp count = %v, want [[0]]", emptyRows)
	}
	wireRequireOK(t, sessA.query(t, `DROP TABLE scratch`), 'I')
	if code := wireErrorSQLState(t, sessA.query(t, `SELECT id FROM scratch`)); code != "42P01" {
		t.Fatalf("dropped temp SQLSTATE = %s, want 42P01", code)
	}
	// Session B's "scratch" is completely unaffected by Session A's DROP.
	rowsBAfter := wireRows(t, sessB.query(t, `SELECT COUNT(*) FROM scratch`))
	if len(rowsBAfter) != 1 || rowsBAfter[0][0] != "2" {
		t.Fatalf("sessB scratch after sessA drop = %v, want [[2]]", rowsBAfter)
	}
}

func TestTempTableRF3ClusterShadowingPermanentTable(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	sessA := openSQLDiagnosticWireSession(t, h.server)
	sessB := openSQLDiagnosticWireSession(t, h.server)

	// Seed permanent RF3 table "messages" on both shards.
	wireRequireOK(t, sessA.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 100), ('%s', 200)`, h.leftKey, h.rightKey)), 'I')
	// Warm read cache on sessA against permanent "messages".
	permWarm := wireRows(t, sessA.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(permWarm) != 2 {
		t.Fatalf("permanent messages warm read = %v, want 2 rows", permWarm)
	}

	// Session A creates temp table "messages", shadowing permanent RF3 "messages".
	wireRequireOK(t, sessA.query(t, `CREATE TEMP TABLE messages (id TEXT PRIMARY KEY, n INT)`), 'I')
	wireRequireOK(t, sessA.query(t, `INSERT INTO messages (id, n) VALUES ('temp-only', 7)`), 'I')

	// Session A sees ONLY the temp row (read cache invalidated!).
	tempRead := wireRows(t, sessA.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(tempRead) != 1 || tempRead[0][0] != `"temp-only"` || tempRead[0][1] != "7" {
		t.Fatalf("sessA shadowed read = %v, want [[\"temp-only\" 7]]", tempRead)
	}

	// Session B still sees the 2 permanent RF3 rows!
	permReadB := wireRows(t, sessB.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(permReadB) != 2 {
		t.Fatalf("sessB permanent read = %v, want 2 rows", permReadB)
	}

	// Session A drops its temp table -> permanent RF3 "messages" is visible again and untouched!
	wireRequireOK(t, sessA.query(t, `DROP TABLE messages`), 'I')
	restored := wireRows(t, sessA.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(restored) != 2 {
		t.Fatalf("sessA after dropping shadowing temp = %v, want 2 permanent rows", restored)
	}
}

func TestTempTableRF3ClusterOnCommitRollbackAndSavepoints(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	sess := openSQLDiagnosticWireSession(t, h.server)

	// 1. ON COMMIT DELETE ROWS inside interactive transaction alongside RF3 write.
	wireRequireOK(t, sess.query(t, `BEGIN`), 'T')
	wireRequireOK(t, sess.query(t, `CREATE TEMP TABLE tx_del (id INT PRIMARY KEY, v TEXT) ON COMMIT DELETE ROWS`), 'T')
	wireRequireOK(t, sess.query(t, `INSERT INTO tx_del (id, v) VALUES (1, 'ephemeral')`), 'T')
	wireRequireOK(t, sess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 55)`, h.leftKey)), 'T')
	inTx := wireRows(t, sess.query(t, `SELECT v FROM tx_del WHERE id = 1`))
	if len(inTx) != 1 || inTx[0][0] != `"ephemeral"` {
		t.Fatalf("tx_del in tx = %v, want [[\"ephemeral\"]]", inTx)
	}
	wireRequireOK(t, sess.query(t, `COMMIT`), 'I')
	// Permanent write committed, temp table exists with 0 rows.
	afterDel := wireRows(t, sess.query(t, `SELECT COUNT(*) FROM tx_del`))
	if len(afterDel) != 1 || afterDel[0][0] != "0" {
		t.Fatalf("tx_del after commit = %v, want [[0]]", afterDel)
	}
	permRows := wireRows(t, sess.query(t, `SELECT n FROM messages`))
	if len(permRows) != 1 || permRows[0][0] != "55" {
		t.Fatalf("messages after commit = %v, want [[55]]", permRows)
	}

	// 2. ON COMMIT DROP inside interactive transaction.
	wireRequireOK(t, sess.query(t, `BEGIN`), 'T')
	wireRequireOK(t, sess.query(t, `CREATE TEMP TABLE tx_drop (id INT PRIMARY KEY) ON COMMIT DROP`), 'T')
	wireRequireOK(t, sess.query(t, `INSERT INTO tx_drop (id) VALUES (10)`), 'T')
	inTxDrop := wireRows(t, sess.query(t, `SELECT id FROM tx_drop`))
	if len(inTxDrop) != 1 || inTxDrop[0][0] != "10" {
		t.Fatalf("tx_drop in tx = %v, want [[10]]", inTxDrop)
	}
	wireRequireOK(t, sess.query(t, `COMMIT`), 'I')
	if code := wireErrorSQLState(t, sess.query(t, `SELECT id FROM tx_drop`)); code != "42P01" {
		t.Fatalf("tx_drop after commit SQLSTATE = %s, want 42P01", code)
	}

	// 3. SAVEPOINT / ROLLBACK TO SAVEPOINT across both RF3 perm table and temp table!
	wireRequireOK(t, sess.query(t, `BEGIN`), 'T')
	wireRequireOK(t, sess.query(t, `CREATE TEMP TABLE sp_temp (id INT PRIMARY KEY, v INT)`), 'T')
	wireRequireOK(t, sess.query(t, `INSERT INTO sp_temp (id, v) VALUES (1, 10)`), 'T')
	wireRequireOK(t, sess.query(t, `SAVEPOINT sp1`), 'T')
	wireRequireOK(t, sess.query(t, `INSERT INTO sp_temp (id, v) VALUES (2, 20)`), 'T')
	wireRequireOK(t, sess.query(t, `CREATE TEMP TABLE sp_inner (id INT PRIMARY KEY)`), 'T')
	wireRequireOK(t, sess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 999)`, h.rightKey)), 'T')
	wireRequireOK(t, sess.query(t, `ROLLBACK TO SAVEPOINT sp1`), 'T')
	// Both sp_inner and rightKey insert are rolled back; sp_temp has only row 1!
	if code := wireErrorSQLState(t, sess.query(t, `SELECT id FROM sp_inner`)); code != "42P01" {
		t.Fatalf("sp_inner after rollback to sp1 SQLSTATE = %s, want 42P01", code)
	}
	// Recover from failed statement via ROLLBACK TO SAVEPOINT sp1.
	wireRequireOK(t, sess.query(t, `ROLLBACK TO SAVEPOINT sp1`), 'T')
	spRows := wireRows(t, sess.query(t, `SELECT id, v FROM sp_temp ORDER BY id`))
	if len(spRows) != 1 || spRows[0][0] != "1" || spRows[0][1] != "10" {
		t.Fatalf("sp_temp after rollback to sp1 = %v, want [[1 10]]", spRows)
	}
	wireRequireOK(t, sess.query(t, `COMMIT`), 'I')

	// Verify rightKey was rolled back and sp_temp persisted (default ON COMMIT PRESERVE ROWS).
	permAfter := wireRows(t, sess.query(t, `SELECT id FROM messages`))
	if len(permAfter) != 1 {
		t.Fatalf("messages after savepoint rollback + commit = %v, want 1 row", permAfter)
	}
	spAfter := wireRows(t, sess.query(t, `SELECT id, v FROM sp_temp`))
	if len(spAfter) != 1 || spAfter[0][0] != "1" {
		t.Fatalf("sp_temp after commit = %v, want [[1 10]]", spAfter)
	}

	// 4. Full ROLLBACK undoes temp table creation.
	wireRequireOK(t, sess.query(t, `BEGIN`), 'T')
	wireRequireOK(t, sess.query(t, `CREATE TEMP TABLE doomed (id INT PRIMARY KEY)`), 'T')
	wireRequireOK(t, sess.query(t, `ROLLBACK`), 'I')
	if code := wireErrorSQLState(t, sess.query(t, `SELECT id FROM doomed`)); code != "42P01" {
		t.Fatalf("doomed after rollback SQLSTATE = %s, want 42P01", code)
	}
}

func TestTempTableRF3ClusterHybridETLAndJoins(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	sess := openSQLDiagnosticWireSession(t, h.server)

	// 1. Staging ETL: load rows into temp table, then INSERT INTO permanent RF3 messages SELECT ... FROM temp_stage (multi-shard!).
	wireRequireOK(t, sess.query(t, `CREATE TEMP TABLE temp_stage (id TEXT PRIMARY KEY, n INT, label TEXT)`), 'I')
	wireRequireOK(t, sess.query(t, fmt.Sprintf(
		`INSERT INTO temp_stage (id, n, label) VALUES ('%s', 10, 'west'), ('%s', 20, 'east')`,
		h.leftKey, h.rightKey,
	)), 'I')

	// Run ETL inside an interactive multi-shard transaction!
	wireRequireOK(t, sess.query(t, `BEGIN`), 'T')
	wireRequireOK(t, sess.query(t, `INSERT INTO messages (id, n) SELECT id, n FROM temp_stage ORDER BY id`), 'T')
	// Hybrid JOIN inside the same open transaction sees uncommitted writes to BOTH perm RF3 and temp tables!
	wireRequireOK(t, sess.query(t, fmt.Sprintf(`INSERT INTO temp_stage (id, n, label) VALUES ('%s', 30, 'extra')`, h.leftKey2)), 'T')
	wireRequireOK(t, sess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 30)`, h.leftKey2)), 'T')
	joinedInTx := wireRows(t, sess.query(t, `
		SELECT m.id, m.n, t.label
		FROM messages m
		JOIN temp_stage t ON m.id = t.id
		ORDER BY m.n
	`))
	if len(joinedInTx) != 3 ||
		joinedInTx[0][1] != "10" || joinedInTx[0][2] != `"west"` ||
		joinedInTx[1][1] != "20" || joinedInTx[1][2] != `"east"` ||
		joinedInTx[2][1] != "30" || joinedInTx[2][2] != `"extra"` {
		t.Fatalf("hybrid join inside interactive RF3 tx = %v", joinedInTx)
	}
	wireRequireOK(t, sess.query(t, `COMMIT`), 'I')

	// Verify permanent RF3 table has all 3 committed rows across both shards.
	permRows := wireRows(t, sess.query(t, `SELECT id, n FROM messages ORDER BY n`))
	if len(permRows) != 3 || permRows[0][1] != "10" || permRows[1][1] != "20" || permRows[2][1] != "30" {
		t.Fatalf("permanent messages after ETL commit = %v", permRows)
	}

	// 2. Export pattern: INSERT INTO temp_export SELECT ... FROM permanent messages!
	wireRequireOK(t, sess.query(t, `CREATE TEMP TABLE temp_export (id TEXT PRIMARY KEY, n INT)`), 'I')
	wireRequireOK(t, sess.query(t, `INSERT INTO temp_export (id, n) SELECT id, n FROM messages WHERE n >= 20 ORDER BY n`), 'I')
	expRows := wireRows(t, sess.query(t, `SELECT id, n FROM temp_export ORDER BY n`))
	if len(expRows) != 2 || expRows[0][1] != "20" || expRows[1][1] != "30" {
		t.Fatalf("temp_export rows = %v, want n=20,30", expRows)
	}

	// 3. Hybrid CREATE TEMP TABLE ... AS SELECT ... FROM permanent RF3 messages!
	wireRequireOK(t, sess.query(t, `CREATE TEMP TABLE temp_ctas AS SELECT id, n FROM messages ORDER BY n`), 'I')
	ctasRows := wireRows(t, sess.query(t, `SELECT COUNT(*) FROM temp_ctas`))
	if len(ctasRows) != 1 || ctasRows[0][0] != "3" {
		t.Fatalf("temp_ctas count = %v, want [[3]]", ctasRows)
	}

	// 4. Autocommit hybrid JOIN between permanent RF3 messages and temp_stage.
	joinedAuto := wireRows(t, sess.query(t, `
		SELECT m.n, t.label FROM messages m JOIN temp_stage t ON m.id = t.id WHERE t.label = 'east'
	`))
	if len(joinedAuto) != 1 || joinedAuto[0][0] != "20" || joinedAuto[0][1] != `"east"` {
		t.Fatalf("autocommit hybrid join = %v, want [[20 \"east\"]]", joinedAuto)
	}
}

func TestTempTableRF3ClusterCopyAndTeardownOnDisconnect(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	sess1 := openSQLDiagnosticWireSession(t, h.server)

	wireRequireOK(t, sess1.query(t, `CREATE TEMP TABLE bulk_temp (id INT PRIMARY KEY, name TEXT)`), 'I')

	// COPY FROM STDIN into temp table over live pgwire.
	wireRequireOK(t, copyIn(t, sess1, `COPY bulk_temp (id, name) FROM STDIN`, "1\talice\n2\tbob\n3\tcarol\n"), 'I')
	rows := wireRows(t, sess1.query(t, `SELECT id, name FROM bulk_temp ORDER BY id`))
	if len(rows) != 3 || rows[0][1] != `"alice"` || rows[2][1] != `"carol"` {
		t.Fatalf("bulk_temp after COPY FROM = %v", rows)
	}

	// COPY TO STDOUT from temp table over live pgwire.
	copyMsgs := sess1.query(t, `COPY bulk_temp (id, name) TO STDOUT`)
	wireRequireOK(t, copyMsgs, 'I')
	if len(copyMsgs['d']) == 0 {
		t.Fatalf("expected CopyData messages from COPY TO STDOUT, got none")
	}

	// DISCARD ALL drops session temp tables.
	wireRequireOK(t, sess1.query(t, `DISCARD ALL`), 'I')
	if code := wireErrorSQLState(t, sess1.query(t, `SELECT id FROM bulk_temp`)); code != "42P01" {
		t.Fatalf("bulk_temp after DISCARD ALL SQLSTATE = %s, want 42P01", code)
	}

	// Re-create temp table and disconnect -> new session sees clean slate.
	wireRequireOK(t, sess1.query(t, `CREATE TEMP TABLE tear_down (id INT PRIMARY KEY)`), 'I')
	wireRequireOK(t, sess1.query(t, `INSERT INTO tear_down (id) VALUES (1)`), 'I')
	_ = sess1.conn.Close()

	sess2 := openSQLDiagnosticWireSession(t, h.server)
	if code := wireErrorSQLState(t, sess2.query(t, `SELECT id FROM tear_down`)); code != "42P01" {
		t.Fatalf("sess2 seeing closed sess1 temp table SQLSTATE = %s, want 42P01", code)
	}
	// Verify permanent table is still healthy after disconnect.
	wireRequireOK(t, sess2.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey)), 'I')
	check := wireRows(t, sess2.query(t, `SELECT id FROM messages`))
	if len(check) != 1 || check[0][0] != strconv.Quote(h.leftKey) {
		t.Fatalf("permanent messages after sess1 disconnect = %v", check)
	}
}

func TestTempTableRF3ClusterExtendedProtocolAndReadOnly(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	sess := openSQLDiagnosticWireSession(t, h.server)

	wireRequireOK(t, sess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 42)`, h.leftKey)), 'I')

	// Warm unnamed extended prepared statement on permanent "messages".
	selectSQL := `SELECT n FROM messages WHERE id = $1`
	permExt := wireRows(t, wireExtendedQuery(t, sess, selectSQL, [][]byte{[]byte(h.leftKey)}))
	if len(permExt) != 1 || permExt[0][0] != "42" {
		t.Fatalf("extended permanent read = %v, want [[42]]", permExt)
	}

	// Shadow "messages" using explicit pg_temp.messages qualification and insert via extended protocol.
	wireRequireOK(t, sess.query(t, `CREATE TABLE pg_temp.messages (id TEXT PRIMARY KEY, n INT)`), 'I')
	insExt := wireRows(t, wireExtendedQuery(t, sess,
		`INSERT INTO pg_temp.messages (id, n) VALUES ($1, $2) RETURNING id, n`,
		[][]byte{[]byte(h.leftKey), []byte("999")},
	))
	if len(insExt) != 1 || insExt[0][1] != "999" {
		t.Fatalf("extended INSERT RETURNING on pg_temp.messages = %v, want n=999", insExt)
	}

	// Exact same unnamed Parse SQL MUST invalidate permanent cached plan and read shadowing temp row!
	shadowExt := wireRows(t, wireExtendedQuery(t, sess, selectSQL, [][]byte{[]byte(h.leftKey)}))
	if len(shadowExt) != 1 || shadowExt[0][0] != "999" {
		t.Fatalf("extended shadowed read = %v, want [[999]]", shadowExt)
	}

	// Dropping pg_temp.messages restores permanent row on exact same unnamed Parse SQL.
	wireRequireOK(t, sess.query(t, `DROP TABLE pg_temp.messages`), 'I')
	restoredExt := wireRows(t, wireExtendedQuery(t, sess, selectSQL, [][]byte{[]byte(h.leftKey)}))
	if len(restoredExt) != 1 || restoredExt[0][0] != "42" {
		t.Fatalf("extended restored permanent read = %v, want [[42]]", restoredExt)
	}

	// BEGIN READ ONLY rejects CREATE TEMP TABLE with SQLSTATE 25006.
	wireRequireOK(t, sess.query(t, `BEGIN READ ONLY`), 'T')
	if code := wireErrorSQLState(t, sess.query(t, `CREATE TEMP TABLE ro_fail (id INT PRIMARY KEY)`)); code != "25006" {
		t.Fatalf("CREATE TEMP TABLE in READ ONLY tx SQLSTATE = %s, want 25006", code)
	}
	wireRequireOK(t, sess.query(t, `ROLLBACK`), 'I')
}
