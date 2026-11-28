package pgwire

import (
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func openTestPGWireServer(t *testing.T, name string) (*testClient, *sqldriver.Database) {
	t.Helper()
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), name+".vdb"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	srv, err := NewServer(db, Options{Database: "test", Auth: Trust()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })

	c := dial(t, srv)
	c.startup(map[string]string{"user": "postgres", "database": "test"})
	return c, db
}

func TestPGWireLiveMergeReturningStreaming(t *testing.T) {
	c, _ := openTestPGWireServer(t, "merge_returning")

	requireQueryReady(t, c, `CREATE TABLE tgt (id INTEGER PRIMARY KEY, tag TEXT, val INTEGER)`)
	requireQueryReady(t, c, `INSERT INTO tgt (id, tag, val) VALUES (1, 'old1', 10), (2, 'old2', 20)`)

	// 1. Simple query protocol: live MERGE ... RETURNING with both UPDATE and INSERT.
	msgs := requireQueryReady(t, c, `
		MERGE INTO tgt AS t
		USING (SELECT 1 AS id, 'updated' AS tag, 100 AS val UNION ALL SELECT 3 AS id, 'inserted' AS tag, 300 AS val) AS s
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET tag = s.tag, val = s.val
		WHEN NOT MATCHED THEN INSERT (id, tag, val) VALUES (s.id, s.tag, s.val)
		RETURNING t.id, t.tag, t.val
	`)
	if got := commandTagOf(t, msgs); got != "MERGE 2" {
		t.Fatalf("simple MERGE RETURNING tag = %q, want %q", got, "MERGE 2")
	}
	if !has(msgs, msgRowDescription) {
		t.Fatalf("simple MERGE RETURNING missing RowDescription: %s", tags(msgs))
	}
	rows := rowsOf(t, msgs)
	if len(rows) != 2 {
		t.Fatalf("simple MERGE RETURNING row count = %d (%v), want 2", len(rows), rows)
	}
	if string(rows[0][0]) != "1" || strings.Trim(string(rows[0][1]), `"`) != "updated" || string(rows[0][2]) != "100" {
		t.Fatalf("simple MERGE RETURNING row 0 = %q, want [1 updated 100]", rows[0])
	}
	if string(rows[1][0]) != "3" || strings.Trim(string(rows[1][1]), `"`) != "inserted" || string(rows[1][2]) != "300" {
		t.Fatalf("simple MERGE RETURNING row 1 = %q, want [3 inserted 300]", rows[1])
	}

	// 2. Extended query protocol: live MERGE ... RETURNING with bound parameters.
	extMsgs := extendedSQL(c, `
		MERGE INTO tgt AS t
		USING (SELECT $1::int AS id, $2::text AS tag, $3::int AS val) AS s
		ON t.id = s.id
		WHEN MATCHED THEN UPDATE SET tag = s.tag, val = s.val
		RETURNING t.id, t.tag, t.val
	`, [][]byte{[]byte("2"), []byte("ext_updated"), []byte("250")})
	if has(extMsgs, msgErrorResponse) {
		t.Fatalf("extended MERGE RETURNING failed: %s", formatError(find(t, extMsgs, msgErrorResponse).body))
	}
	if got := commandTagOf(t, extMsgs); got != "MERGE 1" {
		t.Fatalf("extended MERGE RETURNING tag = %q, want %q", got, "MERGE 1")
	}
	extRows := rowsOf(t, extMsgs)
	if len(extRows) != 1 || string(extRows[0][0]) != "2" || strings.Trim(string(extRows[0][1]), `"`) != "ext_updated" || string(extRows[0][2]) != "250" {
		t.Fatalf("extended MERGE RETURNING rows = %q, want [[2 ext_updated 250]]", extRows)
	}

	// 3. 0-row MERGE ... RETURNING still sends RowDescription + 0 rows + MERGE 0.
	zeroMsgs := requireQueryReady(t, c, `
		MERGE INTO tgt AS t
		USING (SELECT 999 AS id) AS s
		ON t.id = s.id
		WHEN MATCHED THEN DELETE
		RETURNING t.id, t.tag
	`)
	if got := commandTagOf(t, zeroMsgs); got != "MERGE 0" {
		t.Fatalf("0-row MERGE RETURNING tag = %q, want %q", got, "MERGE 0")
	}
	if !has(zeroMsgs, msgRowDescription) {
		t.Fatalf("0-row MERGE RETURNING missing RowDescription: %s", tags(zeroMsgs))
	}
	if got := rowsOf(t, zeroMsgs); len(got) != 0 {
		t.Fatalf("0-row MERGE RETURNING rows = %v, want 0", got)
	}

	// 4. Mixed DELETE + UPDATE + INSERT in one MERGE with expression in RETURNING.
	mixMsgs := requireQueryReady(t, c, `
		MERGE INTO tgt AS t
		USING (
			SELECT 1 AS id, 'del' AS tag, 0 AS val
			UNION ALL SELECT 2 AS id, 'upd2' AS tag, 25 AS val
			UNION ALL SELECT 4 AS id, 'ins4' AS tag, 40 AS val
		) AS s
		ON t.id = s.id
		WHEN MATCHED AND s.tag = 'del' THEN DELETE
		WHEN MATCHED THEN UPDATE SET tag = s.tag, val = s.val
		WHEN NOT MATCHED THEN INSERT (id, tag, val) VALUES (s.id, s.tag, s.val)
		RETURNING t.id, t.val + 1 AS bumped
	`)
	if got := commandTagOf(t, mixMsgs); got != "MERGE 3" {
		t.Fatalf("mixed MERGE RETURNING tag = %q, want %q", got, "MERGE 3")
	}
	mixRows := rowsOf(t, mixMsgs)
	if len(mixRows) != 3 {
		t.Fatalf("mixed MERGE RETURNING rows = %v, want 3", mixRows)
	}
	wantMix := [][2]float64{{1, 101}, {2, 26}, {4, 41}}
	for i, want := range wantMix {
		gotID, err1 := strconv.ParseFloat(string(mixRows[i][0]), 64)
		gotVal, err2 := strconv.ParseFloat(string(mixRows[i][1]), 64)
		if err1 != nil || err2 != nil || gotID != want[0] || gotVal != want[1] {
			t.Fatalf("mixed row %d = %q, want [%.0f %.0f]", i, mixRows[i], want[0], want[1])
		}
	}

	// 5. MERGE ... RETURNING * inside an explicit transaction that rolls back.
	requireQueryReady(t, c, `BEGIN`)
	starMsgs := requireQueryReady(t, c, `
		MERGE INTO tgt AS t
		USING (SELECT 5 AS id, 'temp' AS tag, 50 AS val) AS s
		ON t.id = s.id
		WHEN NOT MATCHED THEN INSERT (id, tag, val) VALUES (s.id, s.tag, s.val)
		RETURNING *
	`)
	if got := commandTagOf(t, starMsgs); got != "MERGE 1" {
		t.Fatalf("MERGE RETURNING * tag = %q, want %q", got, "MERGE 1")
	}
	if starRows := rowsOf(t, starMsgs); len(starRows) != 1 || !strings.Contains(string(starRows[0][0]), `"temp"`) {
		t.Fatalf("MERGE RETURNING * rows = %q, want 1 row containing \"temp\"", starRows)
	}
	requireQueryReady(t, c, `ROLLBACK`)
	afterRollback := queryTextRows(t, c, `SELECT id FROM tgt WHERE id = 5`)
	if len(afterRollback) != 0 {
		t.Fatalf("row 5 survived ROLLBACK: %v", afterRollback)
	}
}

func TestPGWireRBACEndToEndAndSQLSTATE42501(t *testing.T) {
	c, _ := openTestPGWireServer(t, "rbac_wire")

	requireQueryReady(t, c, `CREATE TABLE secrets (id INTEGER PRIMARY KEY, body TEXT)`)
	requireQueryReady(t, c, `INSERT INTO secrets (id, body) VALUES (1, 'top-secret')`)

	if got := commandTagOf(t, requireQueryReady(t, c, `CREATE ROLE reader`)); got != "CREATE ROLE" {
		t.Fatalf("CREATE ROLE tag = %q, want %q", got, "CREATE ROLE")
	}
	// Duplicate role maps to 42710 (duplicate_object).
	expectError(t, c.query(`CREATE ROLE reader`), sqlstateDuplicateObject)

	if got := commandTagOf(t, requireQueryReady(t, c, `ALTER ROLE reader WITH NOLOGIN`)); got != "ALTER ROLE" {
		t.Fatalf("ALTER ROLE tag = %q, want %q", got, "ALTER ROLE")
	}
	if got := commandTagOf(t, requireQueryReady(t, c, `GRANT SELECT ON secrets TO reader`)); got != "GRANT" {
		t.Fatalf("GRANT tag = %q, want %q", got, "GRANT")
	}
	if got := commandTagOf(t, requireQueryReady(t, c, `SET ROLE reader`)); got != "SET" {
		t.Fatalf("SET ROLE tag = %q, want %q", got, "SET")
	}

	// SELECT is permitted for reader.
	got := queryTextRows(t, c, `SELECT id, body FROM secrets WHERE id = 1`)
	if len(got) != 1 || strings.Trim(got[0][1], `"`) != "top-secret" {
		t.Fatalf("SELECT as reader = %v, want [[1 top-secret]]", got)
	}

	// INSERT / UPDATE / DELETE are denied with SQLSTATE 42501 (insufficient_privilege).
	expectError(t, c.query(`INSERT INTO secrets (id, body) VALUES (2, 'nope')`), sqlstateInsufficientPrivilege)
	expectError(t, c.query(`UPDATE secrets SET body = 'hacked' WHERE id = 1`), sqlstateInsufficientPrivilege)
	expectError(t, c.query(`DELETE FROM secrets WHERE id = 1`), sqlstateInsufficientPrivilege)
	// Extended protocol also maps permission denied to 42501.
	expectError(t, extendedSQL(c, `INSERT INTO secrets (id, body) VALUES ($1::int, $2::text)`, [][]byte{[]byte("2"), []byte("nope")}), sqlstateInsufficientPrivilege)

	// RESET ROLE restores superuser privileges.
	if got := commandTagOf(t, requireQueryReady(t, c, `RESET ROLE`)); got != "RESET" {
		t.Fatalf("RESET ROLE tag = %q, want %q", got, "RESET")
	}
	if got := commandTagOf(t, requireQueryReady(t, c, `INSERT INTO secrets (id, body) VALUES (2, 'allowed')`)); got != "INSERT 0 1" {
		t.Fatalf("INSERT after RESET ROLE tag = %q, want %q", got, "INSERT 0 1")
	}

	// REVOKE removes SELECT privilege; reader now gets 42501 on SELECT.
	if got := commandTagOf(t, requireQueryReady(t, c, `REVOKE SELECT ON secrets FROM reader`)); got != "REVOKE" {
		t.Fatalf("REVOKE tag = %q, want %q", got, "REVOKE")
	}
	requireQueryReady(t, c, `SET ROLE reader`)
	expectError(t, c.query(`SELECT id FROM secrets`), sqlstateInsufficientPrivilege)

	requireQueryReady(t, c, `RESET ROLE`)
	if got := commandTagOf(t, requireQueryReady(t, c, `DROP ROLE reader`)); got != "DROP ROLE" {
		t.Fatalf("DROP ROLE tag = %q, want %q", got, "DROP ROLE")
	}
	// Dropping missing role maps to 42704 (undefined_object).
	expectError(t, c.query(`DROP ROLE reader`), sqlstateUndefinedObject)

	// GUC syntax `SET role = admin` still returns 0A000 (not 42601).
	expectError(t, c.query(`SET role = admin`), sqlstateFeatureNotSupported)

	// Extended query protocol SET ROLE / RESET ROLE and SET ROLE inside explicit tx.
	requireQueryReady(t, c, `CREATE ROLE ext_reader`)
	requireQueryReady(t, c, `GRANT SELECT ON secrets TO ext_reader`)
	if got := commandTagOf(t, extendedSQL(c, `SET ROLE ext_reader`, nil)); got != "SET" {
		t.Fatalf("extended SET ROLE tag = %q, want %q", got, "SET")
	}
	expectError(t, extendedSQL(c, `DELETE FROM secrets WHERE id = 1`, nil), sqlstateInsufficientPrivilege)
	if got := commandTagOf(t, extendedSQL(c, `SET ROLE NONE`, nil)); got != "SET" {
		t.Fatalf("extended SET ROLE NONE tag = %q, want %q", got, "SET")
	}
	requireQueryReady(t, c, `BEGIN`)
	if got := commandTagOf(t, requireQueryReady(t, c, `SET ROLE ext_reader`)); got != "SET" {
		t.Fatalf("tx SET ROLE tag = %q, want %q", got, "SET")
	}
	txRows := queryTextRows(t, c, `SELECT id FROM secrets WHERE id = 1`)
	if len(txRows) != 1 || txRows[0][0] != "1" {
		t.Fatalf("tx SELECT as ext_reader = %v, want [[1]]", txRows)
	}
	requireQueryReady(t, c, `COMMIT`)
	if got := commandTagOf(t, extendedSQL(c, `RESET ROLE`, nil)); got != "RESET" {
		t.Fatalf("extended RESET ROLE tag = %q, want %q", got, "RESET")
	}
	// Dropping a role with outstanding grants is refused with 2BP01 until revoked.
	expectError(t, c.query(`DROP ROLE ext_reader`), sqlstateDependentObjectsStillExist)
	requireQueryReady(t, c, `REVOKE SELECT ON secrets FROM ext_reader`)
	requireQueryReady(t, c, `DROP ROLE ext_reader`)
}

func TestPGWireMatViewsCatalogAndSQLSTATE55000(t *testing.T) {
	c, _ := openTestPGWireServer(t, "matview_wire")

	requireQueryReady(t, c, `CREATE TABLE orders (id INTEGER PRIMARY KEY, amount INTEGER)`)
	requireQueryReady(t, c, `INSERT INTO orders (id, amount) VALUES (1, 10), (2, 25)`)

	// CREATE OR REPLACE VIEW tag.
	if got := commandTagOf(t, requireQueryReady(t, c, `CREATE VIEW v_orders AS SELECT id, amount FROM orders`)); got != "CREATE VIEW" {
		t.Fatalf("CREATE VIEW tag = %q, want %q", got, "CREATE VIEW")
	}
	if got := commandTagOf(t, requireQueryReady(t, c, `CREATE OR REPLACE VIEW v_orders AS SELECT id, amount FROM orders WHERE amount > 15`)); got != "CREATE VIEW" {
		t.Fatalf("CREATE OR REPLACE VIEW tag = %q, want %q", got, "CREATE VIEW")
	}

	// CREATE MATERIALIZED VIEW ... WITH NO DATA.
	if got := commandTagOf(t, requireQueryReady(t, c, `CREATE MATERIALIZED VIEW mv_orders AS SELECT id, amount FROM orders WITH NO DATA`)); got != "CREATE MATERIALIZED VIEW" {
		t.Fatalf("CREATE MATERIALIZED VIEW tag = %q, want %q", got, "CREATE MATERIALIZED VIEW")
	}

	// Querying unpopulated matview fails with SQLSTATE 55000 (object_not_in_prerequisite_state).
	expectError(t, c.query(`SELECT id, amount FROM mv_orders`), sqlstateObjectNotInPrereqState)
	expectError(t, extendedSQL(c, `SELECT id, amount FROM mv_orders`, nil), sqlstateObjectNotInPrereqState)

	// pg_catalog.pg_matviews lists mv_orders with ispopulated = false; pg_tables excludes it.
	mvRows := queryTextRows(t, c, `SELECT schemaname, matviewname, ispopulated FROM pg_catalog.pg_matviews`)
	if len(mvRows) != 1 || mvRows[0][0] != "public" || mvRows[0][1] != "mv_orders" || mvRows[0][2] != "false" {
		t.Fatalf("pg_matviews before refresh = %v, want [[public mv_orders false]]", mvRows)
	}
	tblRows := queryTextRows(t, c, `SELECT tablename FROM pg_catalog.pg_tables`)
	for _, r := range tblRows {
		if r[0] == "mv_orders" {
			t.Fatalf("pg_tables should not include materialized view mv_orders: %v", tblRows)
		}
	}
	infoRows := queryTextRows(t, c, `SELECT table_name FROM information_schema.tables`)
	for _, r := range infoRows {
		if r[0] == "mv_orders" {
			t.Fatalf("information_schema.tables should not include materialized view mv_orders: %v", infoRows)
		}
	}

	// REFRESH MATERIALIZED VIEW populates it.
	if got := commandTagOf(t, requireQueryReady(t, c, `REFRESH MATERIALIZED VIEW mv_orders`)); got != "REFRESH MATERIALIZED VIEW" {
		t.Fatalf("REFRESH MATERIALIZED VIEW tag = %q, want %q", got, "REFRESH MATERIALIZED VIEW")
	}
	mvData := queryTextRows(t, c, `SELECT id, amount FROM mv_orders ORDER BY id`)
	if len(mvData) != 2 || mvData[0][1] != "10" || mvData[1][1] != "25" {
		t.Fatalf("mv_orders rows after refresh = %v, want [[1 10] [2 25]]", mvData)
	}
	mvRowsAfter := queryTextRows(t, c, `SELECT matviewname, ispopulated FROM pg_catalog.pg_matviews`)
	if len(mvRowsAfter) != 1 || mvRowsAfter[0][0] != "mv_orders" || mvRowsAfter[0][1] != "true" {
		t.Fatalf("pg_matviews after refresh = %v, want [[mv_orders true]]", mvRowsAfter)
	}

	// DROP MATERIALIZED VIEW removes it.
	if got := commandTagOf(t, requireQueryReady(t, c, `DROP MATERIALIZED VIEW mv_orders`)); got != "DROP MATERIALIZED VIEW" {
		t.Fatalf("DROP MATERIALIZED VIEW tag = %q, want %q", got, "DROP MATERIALIZED VIEW")
	}
	if got := queryTextRows(t, c, `SELECT matviewname FROM pg_catalog.pg_matviews`); len(got) != 0 {
		t.Fatalf("pg_matviews after DROP = %v, want empty", got)
	}
	expectError(t, c.query(`DROP MATERIALIZED VIEW mv_orders`), sqlstateUndefinedTable)
}

func TestPGWireAnalyzeEndToEnd(t *testing.T) {
	c, _ := openTestPGWireServer(t, "analyze_wire")

	requireQueryReady(t, c, `CREATE TABLE metrics (id INTEGER PRIMARY KEY, v INTEGER)`)
	requireQueryReady(t, c, `INSERT INTO metrics (id, v) VALUES (1, 10), (2, 20)`)

	if got := commandTagOf(t, requireQueryReady(t, c, `ANALYZE metrics`)); got != "ANALYZE" {
		t.Fatalf("ANALYZE table tag = %q, want %q", got, "ANALYZE")
	}
	if got := commandTagOf(t, requireQueryReady(t, c, `ANALYZE`)); got != "ANALYZE" {
		t.Fatalf("ANALYZE db tag = %q, want %q", got, "ANALYZE")
	}
	if got := commandTagOf(t, requireQueryReady(t, c, `ANALYSE metrics`)); got != "ANALYZE" {
		t.Fatalf("ANALYSE table tag = %q, want %q", got, "ANALYZE")
	}
}

func TestPGWireCopyFromTypedObjectArrayAndAny(t *testing.T) {
	c, _ := openTestPGWireServer(t, "copy_object_array")

	requireQueryReady(t, c, `CREATE TABLE events (id INTEGER PRIMARY KEY, meta OBJECT, tags ARRAY, payload JSON)`)

	// 1. COPY FROM STDIN (TEXT format) with structured OBJECT, ARRAY, JSON, and NULL.
	c.send(msgQuery, append([]byte(`COPY events (id, meta, tags, payload) FROM STDIN`), 0))
	if resp := c.recv(); resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse for TEXT, got %q (%s)", resp.tag, string(resp.body))
	}
	c.send(msgCopyData, []byte("1\t{\"env\":\"prod\",\"n\":42}\t[\"a\",\"b\"]\t{\"nested\":[1,2]}\n"))
	c.send(msgCopyData, []byte("2\t\\N\t[10,20,30]\t[true,false]\n"))
	c.send(msgCopyData, []byte("\\.\n"))
	c.send(msgCopyDone, nil)
	doneMsgs := c.until(msgReadyForQuery)
	if tag := copyCommandTag(t, doneMsgs); tag != "COPY 2" {
		t.Fatalf("COPY TEXT tag = %q, want %q", tag, "COPY 2")
	}

	// 2. COPY FROM STDIN (CSV format with HEADER) with quoted JSON objects/arrays.
	c.send(msgQuery, append([]byte(`COPY events (id, meta, tags, payload) FROM STDIN WITH (FORMAT csv, HEADER true)`), 0))
	if resp := c.recv(); resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse for CSV, got %q (%s)", resp.tag, string(resp.body))
	}
	c.send(msgCopyData, []byte("id,meta,tags,payload\n"))
	c.send(msgCopyData, []byte("3,\"{\"\"env\"\":\"\"staging\"\",\"\"ok\"\":true}\",\"[\"\"x\"\",\"\"y\"\"]\",\"{\"\"k\"\":\"\"v\"\"}\"\n"))
	c.send(msgCopyDone, nil)
	doneMsgs = c.until(msgReadyForQuery)
	if tag := copyCommandTag(t, doneMsgs); tag != "COPY 1" {
		t.Fatalf("COPY CSV tag = %q, want %q", tag, "COPY 1")
	}

	// 3. Verify stored values are real structured JSON (accessible via JSON operators, not escaped strings).
	got := queryTextRows(t, c, `SELECT id, meta->>'env', tags->>0 FROM events ORDER BY id`)
	if len(got) != 3 {
		t.Fatalf("events rows = %v, want 3", got)
	}
	if got[0][0] != "1" || got[0][1] != "prod" || got[0][2] != "a" {
		t.Fatalf("row 1 = %v, want [1 prod a]", got[0])
	}
	if got[1][0] != "2" || got[1][2] != "10" {
		t.Fatalf("row 2 = %v, want [2 <nil> 10]", got[1])
	}
	if got[2][0] != "3" || got[2][1] != "staging" || got[2][2] != "x" {
		t.Fatalf("row 3 = %v, want [3 staging x]", got[2])
	}
	// Verify JSON/ANY payload column stored real array (row 2) and real object (row 3).
	p2 := queryTextRows(t, c, `SELECT payload->>0 FROM events WHERE id = 2`)
	if len(p2) != 1 || p2[0][0] != "true" {
		t.Fatalf("row 2 payload->>0 = %v, want [[true]]", p2)
	}
	p3 := queryTextRows(t, c, `SELECT payload->>'k' FROM events WHERE id = 3`)
	if len(p3) != 1 || p3[0][0] != "v" {
		t.Fatalf("row 3 payload->>'k' = %v, want [[v]]", p3)
	}

	// 4. Reject invalid JSON / wrong JSON kind cleanly with 22P02 and roll back implicit COPY tx.
	c.send(msgQuery, append([]byte(`COPY events (id, meta, tags) FROM STDIN`), 0))
	if resp := c.recv(); resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse for invalid test, got %q", resp.tag)
	}
	c.send(msgCopyData, []byte("4\t[1,2,3]\t[\"ok\"]\n"))
	c.send(msgCopyDone, nil)
	errMsgs := c.until(msgReadyForQuery)
	fields := expectError(t, errMsgs, sqlstateInvalidTextRepresentation)
	if !strings.Contains(fields['M'], "json object") {
		t.Fatalf("expected json object error message, got %q", fields['M'])
	}
	// Row 4 must not exist.
	after := queryTextRows(t, c, `SELECT COUNT(*) FROM events`)
	if len(after) != 1 || after[0][0] != "3" {
		t.Fatalf("events count after failed COPY = %v, want [[3]]", after)
	}

	// 5. Reject object in ARRAY column and malformed JSON in OBJECT column with 22P02.
	c.send(msgQuery, append([]byte(`COPY events (id, meta, tags) FROM STDIN`), 0))
	if resp := c.recv(); resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse for array mismatch, got %q", resp.tag)
	}
	c.send(msgCopyData, []byte("5\t{\"ok\":true}\t{\"not\":\"array\"}\n"))
	c.send(msgCopyDone, nil)
	expectError(t, c.until(msgReadyForQuery), sqlstateInvalidTextRepresentation)

	c.send(msgQuery, append([]byte(`COPY events (id, meta, tags) FROM STDIN`), 0))
	if resp := c.recv(); resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse for malformed json, got %q", resp.tag)
	}
	c.send(msgCopyData, []byte("6\t{bad\t[]\n"))
	c.send(msgCopyDone, nil)
	expectError(t, c.until(msgReadyForQuery), sqlstateInvalidTextRepresentation)

	// 6. CSV with embedded newline in JSON object + FORCE_NULL on meta.
	c.send(msgQuery, append([]byte(`COPY events (id, meta, tags, payload) FROM STDIN WITH (FORMAT csv, FORCE_NULL (meta))`), 0))
	if resp := c.recv(); resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse for CSV newline/FORCE_NULL, got %q", resp.tag)
	}
	c.send(msgCopyData, []byte("7,\"{\n\"\"msg\"\": \"\"hi\"\"}\",\"[1,2]\",\"{}\"\n8,\"\",\"[3]\",\"[]\"\n"))
	c.send(msgCopyDone, nil)
	doneMsgs = c.until(msgReadyForQuery)
	if tag := copyCommandTag(t, doneMsgs); tag != "COPY 2" {
		t.Fatalf("COPY CSV newline/FORCE_NULL tag = %q, want %q", tag, "COPY 2")
	}
	r7 := queryTextRows(t, c, `SELECT meta->>'msg', tags->>1 FROM events WHERE id = 7`)
	if len(r7) != 1 || r7[0][0] != "hi" || r7[0][1] != "2" {
		t.Fatalf("row 7 = %v, want [[hi 2]]", r7)
	}
}
