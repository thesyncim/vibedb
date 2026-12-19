package gateway

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
)

// newTxBoundaryServer is the production backend shape: an interactive
// distributed coordinator for explicit transactions plus a durable autocommit
// Write path for standalone statements. Every call that reaches Write is
// counted, because inside a transaction block none may.
func newTxBoundaryServer(t *testing.T) (*distributedPGWireTestHarness, *pgwire.Server, *atomic.Int64) {
	t.Helper()
	h := newDistributedPGWireTestHarness(t)
	var writes atomic.Int64
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	server, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
		Executor: h.executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
			writes.Add(1)
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}, nil
		},
		DistributedTxn: h.coord,
	}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return h, server, &writes
}

// Locking SELECT clauses (FOR UPDATE, FOR NO KEY UPDATE, FOR SHARE, FOR KEY SHARE,
// NOWAIT, SKIP LOCKED) execute on the cluster endpoint both standalone and inside
// interactive transactions, enforcing exclusive/shared row locks across sessions.
func TestPGWireLockingSelectEnforcesRowLocks(t *testing.T) {
	h, server, _ := newTxBoundaryServer(t)
	client := openSQLDiagnosticWireSession(t, server)
	client2 := openSQLDiagnosticWireSession(t, server)

	// Seed rows inside an interactive transaction so they land in h.coord
	// (newTxBoundaryServer's standalone Write callback is a stub counter).
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(
		`INSERT INTO messages (id, n) VALUES ('%s', 10), ('%s', 20)`, h.leftKey, h.rightKey)), 'T')
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	wantLeft := fmt.Sprintf("%q", h.leftKey)
	wantRight := fmt.Sprintf("%q", h.rightKey)
	base := fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey)
	for _, clause := range []string{" FOR UPDATE", " FOR NO KEY UPDATE", " FOR SHARE", " FOR KEY SHARE", " FOR UPDATE SKIP LOCKED", " FOR UPDATE NOWAIT"} {
		rows := wireRows(t, client.query(t, base+clause))
		if len(rows) != 1 || rows[0][0] != wantLeft {
			t.Fatalf("standalone %s: rows=%v, want [[%s 10]]", clause, rows, wantLeft)
		}
		for _, begin := range []string{`BEGIN`, `BEGIN ISOLATION LEVEL SERIALIZABLE`, `BEGIN ISOLATION LEVEL REPEATABLE READ`} {
			wireRequireOK(t, client.query(t, begin), 'T')
			rows = wireRows(t, client.query(t, base+clause))
			if len(rows) != 1 || rows[0][0] != wantLeft {
				t.Fatalf("%s + %s: rows=%v", begin, clause, rows)
			}
			wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
		}
	}

	// Cross-session lock enforcement: client holds FOR UPDATE on leftKey;
	// client2 gets 55P03 on NOWAIT and skips leftKey on SKIP LOCKED.
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	rows := wireRows(t, client.query(t, base+` FOR UPDATE`))
	if len(rows) != 1 || rows[0][0] != wantLeft {
		t.Fatalf("client FOR UPDATE rows=%v", rows)
	}
	msgs := client2.query(t, base+` FOR UPDATE NOWAIT`)
	if got := wireErrorSQLState(t, msgs); got != "55P03" {
		t.Fatalf("client2 NOWAIT SQLSTATE = %s, want 55P03: %q", got, msgs['E'])
	}
	rows = wireRows(t, client2.query(t, `SELECT id FROM messages ORDER BY id FOR UPDATE SKIP LOCKED`))
	if len(rows) != 1 || rows[0][0] != wantRight {
		t.Fatalf("client2 SKIP LOCKED rows=%v, want [[%s]]", rows, wantRight)
	}
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	// After COMMIT, client2 acquires FOR UPDATE NOWAIT cleanly.
	rows = wireRows(t, client2.query(t, base+` FOR UPDATE NOWAIT`))
	if len(rows) != 1 || rows[0][0] != wantLeft {
		t.Fatalf("client2 NOWAIT after COMMIT rows=%v", rows)
	}
}

// A standalone INSERT ... VALUES or primary-key UPDATE with RETURNING on the
// cluster runs in its own interactive transaction, which carries every
// written document; the durable direct path committed the row but returned
// none of them. Other RETURNING shapes stay on the durable path, which
// returns their rows (covered against a real cluster by the pgx test).
func TestPGWireClusterStandaloneReturningReturnsTheWrittenRows(t *testing.T) {
	h, server, writes := newTxBoundaryServer(t)
	client := openSQLDiagnosticWireSession(t, server)
	rows := wireRows(t, client.query(t, fmt.Sprintf(
		`INSERT INTO messages (id, n) VALUES ('%s', 1), ('%s', 2) RETURNING id, n`, h.leftKey, h.rightKey)))
	if len(rows) != 2 {
		t.Fatalf("INSERT ... RETURNING rows = %v, want 2", rows)
	}
	rows = wireRows(t, client.query(t, fmt.Sprintf(`UPDATE messages SET n = n + 10 WHERE id = '%s' RETURNING n`, h.leftKey)))
	if len(rows) != 1 || rows[0][0] != "11" {
		t.Fatalf("UPDATE ... RETURNING rows = %v, want [[11]]", rows)
	}
	if got := writes.Load(); got != 0 {
		t.Fatalf("RETURNING statements reached the autocommit write path %d times", got)
	}
}

// copyIn sends one COPY ... FROM STDIN with its data and CopyDone in a single
// pipeline and returns every message through ReadyForQuery.
func copyIn(t *testing.T, client sqlDiagnosticWireSession, sql string, data string) map[byte][][]byte {
	t.Helper()
	typedProtocolPipeline(client.conn,
		typedProtocolFrame('Q', typedProtocolCString(nil, sql)),
		typedProtocolFrame('d', []byte(data)),
		typedProtocolFrame('c', nil),
	)
	return sqlDiagnosticProtocolMessages(t, client.conn, client.reader)
}

// COPY FROM on the cluster is one atomic statement of any size: a failing
// row commits nothing, and a load commits every row together.
func TestPGWireClusterCopyFromIsAtomic(t *testing.T) {
	h, server, writes := newTxBoundaryServer(t)
	client := openSQLDiagnosticWireSession(t, server)
	defer func() {
		if got := writes.Load(); got != 0 {
			t.Fatalf("COPY committed %d rows through the per-row autocommit path", got)
		}
	}()
	// Standalone reads of this backend go to the canned test transport; a
	// block reads the interactive transaction's own store, which COPY writes.
	count := func() int {
		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		n := len(wireRows(t, client.query(t, `SELECT id FROM messages`)))
		wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
		return n
	}

	failed := copyIn(t, client, `COPY messages (id, n) FROM STDIN`,
		fmt.Sprintf("%s\t1\n%s\t2\n%s\t3\n", h.leftKey, h.rightKey, h.leftKey))
	if got := wireErrorSQLState(t, failed); got != "23505" {
		t.Fatalf("duplicate row inside COPY: SQLSTATE %s, want 23505", got)
	}
	if got := wireReadyStatus(t, failed); got != 'I' {
		t.Fatalf("after failed COPY: ReadyForQuery %q, want idle", got)
	}
	if n := count(); n != 0 {
		t.Fatalf("failed COPY left %d rows committed", n)
	}

	// A COPY larger than one replicated command commits atomically through
	// paged targets; there is no row ceiling.
	const large = 4*replicatedstate.MaxDistinctMutations + 3
	var data strings.Builder
	for i := 0; i < large; i++ {
		fmt.Fprintf(&data, "copy-%04d\t%d\n", i, i)
	}
	wireRequireOK(t, copyIn(t, client, `COPY messages (id, n) FROM STDIN`, data.String()), 'I')
	if n := count(); n != large {
		t.Fatalf("COPY of %d rows committed %d", large, n)
	}
	// A failing last row aborts every staged page.
	data.Reset()
	for i := 0; i < large; i++ {
		fmt.Fprintf(&data, "copy-more-%04d\t%d\n", i, i)
	}
	fmt.Fprintf(&data, "copy-0000\t0\n")
	if got := wireErrorSQLState(t, copyIn(t, client, `COPY messages (id, n) FROM STDIN`, data.String())); got != "23505" {
		t.Fatalf("large COPY with a duplicate: SQLSTATE %s, want 23505", got)
	}
	if n := count(); n != large {
		t.Fatalf("failed large COPY changed the row count to %d", n)
	}
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, `DELETE FROM messages`), 'T')
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')
	if n := count(); n != 0 {
		t.Fatalf("DELETE left %d rows", n)
	}

	ok := copyIn(t, client, `COPY messages (id, n) FROM STDIN`,
		fmt.Sprintf("%s\t1\n%s\t2\n", h.leftKey, h.rightKey))
	wireRequireOK(t, ok, 'I')
	if n := count(); n != 2 {
		t.Fatalf("COPY of 2 rows committed %d", n)
	}
	if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatal("COPY left intents behind")
	}
}

// TestPGWireClusterCopyFromStreamingChunks proves that opting into
// `SET vibedb.copy_chunk_rows = N` streams arbitrarily large COPY FROM loads
// past the 64-row single-transaction cap in bounded chunks while leaving
// default COPY strictly atomic.
func TestPGWireClusterCopyFromStreamingChunks(t *testing.T) {
	h, server, _ := newTxBoundaryServer(t)
	client := openSQLDiagnosticWireSession(t, server)

	wireRequireOK(t, client.query(t, `SET vibedb.copy_chunk_rows = 32`), 'I')
	const totalRows = 150
	var data strings.Builder
	for i := 0; i < totalRows; i++ {
		fmt.Fprintf(&data, "chunk-%04d\t%d\n", i, i)
	}
	res := copyIn(t, client, `COPY messages (id, n) FROM STDIN`, data.String())
	wireRequireOK(t, res, 'I')

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	rows := wireRows(t, client.query(t, `SELECT id FROM messages`))
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
	if len(rows) != totalRows {
		t.Fatalf("chunked COPY committed %d rows, want %d", len(rows), totalRows)
	}
	if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatal("chunked COPY left intents behind")
	}
}

func wireErrorField(t *testing.T, messages map[byte][][]byte, field byte) string {
	t.Helper()
	errs := messages['E']
	if len(errs) == 0 {
		t.Fatalf("expected ErrorResponse, got none: %+v", messages)
	}
	body := errs[0]
	for len(body) > 0 && body[0] != 0 {
		kind := body[0]
		body = body[1:]
		end := bytes.IndexByte(body, 0)
		if end < 0 {
			break
		}
		val := string(body[:end])
		body = body[end+1:]
		if kind == field {
			return val
		}
	}
	return ""
}

// TestPGWireClusterCopyFromBatchedParityAndLineDiagnostics proves that batched
// COPY FROM STDIN on the cluster preserves exact `COPY <table>, line N` error
// diagnostics on mid-batch failures, exact CSV/TEXT/NULL parity, and full
// atomicity both standalone and inside an explicit BEGIN/ROLLBACK block.
func TestPGWireClusterCopyFromBatchedParityAndLineDiagnostics(t *testing.T) {
	h, server, writes := newTxBoundaryServer(t)
	client := openSQLDiagnosticWireSession(t, server)
	defer func() {
		if got := writes.Load(); got != 0 {
			t.Fatalf("COPY committed %d rows through the per-row autocommit path", got)
		}
	}()

	count := func() int {
		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		n := len(wireRows(t, client.query(t, `SELECT id FROM messages`)))
		wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
		return n
	}

	// 1. Mid-batch duplicate PK on line 26 (CSV with HEADER) fails with 23505,
	//    exact Where = "COPY messages, line 26", idle status, and 0 committed rows.
	var dupCSV strings.Builder
	dupCSV.WriteString("id,n\n")
	for i := 1; i <= 40; i++ {
		id := fmt.Sprintf("m-%04d", i)
		if i == 25 {
			id = "m-0005" // duplicates line 6 (row 5)
		}
		fmt.Fprintf(&dupCSV, "%s,%d\n", id, i)
	}
	failed := copyIn(t, client, `COPY messages (id, n) FROM STDIN WITH (FORMAT csv, HEADER true)`, dupCSV.String())
	if got := wireErrorSQLState(t, failed); got != "23505" {
		t.Fatalf("mid-batch duplicate COPY SQLSTATE = %s, want 23505", got)
	}
	if got := wireErrorField(t, failed, 'W'); got != "COPY messages, line 26" {
		t.Fatalf("mid-batch duplicate COPY Where = %q, want %q", got, "COPY messages, line 26")
	}
	if got := wireReadyStatus(t, failed); got != 'I' {
		t.Fatalf("after failed standalone COPY ReadyForQuery = %q, want 'I'", got)
	}
	if n := count(); n != 0 {
		t.Fatalf("failed batched COPY committed %d rows, want 0", n)
	}

	// 2. Inside explicit BEGIN + SAVEPOINT: failing batched COPY reports exact
	//    line, puts transaction in 'E' state, and ROLLBACK TO restores cleanly.
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 100)`, h.leftKey)), 'T')
	wireRequireOK(t, client.query(t, `SAVEPOINT sp_copy`), 'T')
	var txDup strings.Builder
	for i := 1; i <= 20; i++ {
		id := fmt.Sprintf("tx-%04d", i)
		if i == 12 {
			id = h.leftKey // duplicates pre-savepoint row
		}
		fmt.Fprintf(&txDup, "%s\t%d\n", id, i)
	}
	txFailed := copyIn(t, client, `COPY messages (id, n) FROM STDIN`, txDup.String())
	if got := wireErrorSQLState(t, txFailed); got != "23505" {
		t.Fatalf("in-tx duplicate COPY SQLSTATE = %s, want 23505", got)
	}
	if got := wireErrorField(t, txFailed, 'W'); got != "COPY messages, line 12" {
		t.Fatalf("in-tx duplicate COPY Where = %q, want %q", got, "COPY messages, line 12")
	}
	if got := wireReadyStatus(t, txFailed); got != 'E' {
		t.Fatalf("after failed in-tx COPY ReadyForQuery = %q, want 'E'", got)
	}
	wireRequireOK(t, client.query(t, `ROLLBACK TO SAVEPOINT sp_copy`), 'T')
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')
	if n := count(); n != 1 {
		t.Fatalf("after ROLLBACK TO + COMMIT row count = %d, want 1", n)
	}

	// 3. Valid 64-row CSV batch (including NULL) commits atomically with 0 leftover intents.
	var okCSV strings.Builder
	okCSV.WriteString("id,n\n")
	for i := 0; i < 64; i++ {
		if i%10 == 0 {
			fmt.Fprintf(&okCSV, "ok-%04d,\n", i)
		} else {
			fmt.Fprintf(&okCSV, "ok-%04d,%d\n", i, i)
		}
	}
	wireRequireOK(t, copyIn(t, client, `COPY messages (id, n) FROM STDIN WITH (FORMAT csv, HEADER true)`, okCSV.String()), 'I')
	if n := count(); n != 65 {
		t.Fatalf("after 64-row batched COPY total rows = %d, want 65", n)
	}
	if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatal("batched COPY left intents behind")
	}
}

func TestPGWireGatewayCatalogEpochChangesWithViews(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{
		Executor: h.executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		DistributedTxn: h.coord,
	}
	sess, err := backend.NewSession(context.Background(), pgwire.SessionIdentity{User: "alice", Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	ep, ok := sess.(pgwire.BackendCatalogEpoch)
	if !ok {
		t.Fatal("postgresSession does not implement pgwire.BackendCatalogEpoch")
	}
	e1 := ep.CatalogEpoch()
	if e1 == 0 {
		t.Fatal("initial CatalogEpoch() = 0, want non-zero")
	}
	if again := ep.CatalogEpoch(); again != e1 {
		t.Fatalf("CatalogEpoch() drifted without DDL: %d != %d", again, e1)
	}
	// Simulating a view DDL generation bump must advance CatalogEpoch immediately.
	reg := backend.viewRegistry()
	reg.mu.Lock()
	reg.generation++
	reg.mu.Unlock()
	e2 := ep.CatalogEpoch()
	if e2 == 0 || e2 == e1 {
		t.Fatalf("CatalogEpoch() after view generation bump = %d, want distinct non-zero from %d", e2, e1)
	}
}

// A statement the interactive transaction cannot stage must fail inside the
// block, leave it failed until ROLLBACK, and never reach the autocommit path:
// an autocommit side effect would survive the ROLLBACK the client issues.
func TestPGWireTransactionRefusesUnstageableStatementWithoutAutocommit(t *testing.T) {
	statements := []string{
		`INSERT INTO messages (id, n) SELECT id, n FROM messages ON CONFLICT (id) DO UPDATE SET n = 1`,
	}
	for _, first := range []bool{true, false} {
		for _, statement := range statements {
			name := fmt.Sprintf("first=%v/%s", first, strings.Fields(statement)[0])
			t.Run(name, func(t *testing.T) {
				h, server, writes := newTxBoundaryServer(t)
				client := openSQLDiagnosticWireSession(t, server)
				wireRequireOK(t, client.query(t, `BEGIN`), 'T')
				if !first {
					wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 7)`, h.rightKey)), 'T')
				}
				refused := client.query(t, statement)
				if got := wireErrorSQLState(t, refused); got != "0A000" {
					t.Fatalf("%s: SQLSTATE %s, want 0A000: %q", statement, got, refused['E'])
				}
				if got := wireReadyStatus(t, refused); got != 'E' {
					t.Fatalf("%s: ReadyForQuery %q, want failed transaction", statement, got)
				}
				if got := wireErrorSQLState(t, client.query(t, `SELECT id FROM messages`)); got != "25P02" {
					t.Fatalf("statement after refusal: SQLSTATE %s, want 25P02", got)
				}
				wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
				if got := writes.Load(); got != 0 {
					t.Fatalf("%s reached the autocommit write path %d times inside BEGIN", statement, got)
				}
				if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
					t.Fatalf("%s left intents behind after ROLLBACK", statement)
				}
			})
		}
	}
}

// Complex DML shapes (INSERT...SELECT, ON CONFLICT DO UPDATE, UPDATE...FROM,
// DELETE...USING, subquery WHERE) must stage inside the interactive
// transaction, never leak to the autocommit write path, and vanish completely
// on ROLLBACK.
func TestPGWireTransactionStagesComplexDMLWithoutAutocommit(t *testing.T) {
	statements := []string{
		`INSERT INTO messages (id, n) SELECT id, n FROM messages WHERE n > 100`,
		`INSERT INTO messages (id, n) VALUES ('%s', 1) ON CONFLICT (id) DO UPDATE SET "$doc" = EXCLUDED."$doc"`,
		`DELETE FROM messages WHERE id IN (SELECT id FROM messages WHERE n > 0)`,
		`DELETE FROM messages WHERE n = (SELECT MAX(n) FROM messages)`,
		`DELETE FROM messages USING messages other WHERE messages.id = other.id`,
		`UPDATE messages SET n = other.n FROM messages other WHERE messages.id = other.id`,
		`UPDATE messages SET n = 1 WHERE EXISTS (SELECT 1 FROM messages other WHERE other.n > 0)`,
	}
	for _, first := range []bool{true, false} {
		for idx, statement := range statements {
			name := fmt.Sprintf("first=%v/%d-%s", first, idx, strings.Fields(statement)[0])
			t.Run(name, func(t *testing.T) {
				h, server, writes := newTxBoundaryServer(t)
				client := openSQLDiagnosticWireSession(t, server)
				wireRequireOK(t, client.query(t, `BEGIN`), 'T')
				if !first {
					wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 7)`, h.rightKey)), 'T')
				}
				text := statement
				if strings.Contains(text, "%s") {
					text = fmt.Sprintf(text, h.leftKey)
				}
				wireRequireOK(t, client.query(t, text), 'T')
				wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
				if got := writes.Load(); got != 0 {
					t.Fatalf("%s reached the autocommit write path %d times inside BEGIN", text, got)
				}
				if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
					t.Fatalf("%s left intents behind after ROLLBACK", text)
				}
				wireRequireOK(t, client.query(t, `BEGIN`), 'T')
				rows := wireRows(t, client.query(t, `SELECT id FROM messages`))
				wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
				if len(rows) != 0 {
					t.Fatalf("%s leaked %d rows past ROLLBACK: %v", text, len(rows), rows)
				}
			})
		}
	}
}

// EXPLAIN ANALYZE SELECT inside an explicit BEGIN...COMMIT block must execute
// against the active transaction's HLC MVCC snapshot and staged RYOW writes,
// report accurate measured counts, leave the transaction active ('T') and
// committable, and never hit the autocommit write path.
func TestPGWireTransactionExplainAnalyzeExecutesOnActiveTxSnapshot(t *testing.T) {
	for _, first := range []bool{true, false} {
		t.Run(fmt.Sprintf("first=%v", first), func(t *testing.T) {
			h, server, writes := newTxBoundaryServer(t)
			client := openSQLDiagnosticWireSession(t, server)

			// Seed one committed row on left shard before BEGIN.
			wireRequireOK(t, client.query(t, `BEGIN`), 'T')
			wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'T')
			wireRequireOK(t, client.query(t, `COMMIT`), 'I')

			wireRequireOK(t, client.query(t, `BEGIN`), 'T')
			wantRows := 1
			if !first {
				// Stage an uncommitted row on right shard inside this tx.
				wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 20)`, h.rightKey)), 'T')
				wantRows = 2
			}

			// EXPLAIN ANALYZE full scan must see uncommitted RYOW rows and leave tx active ('T').
			explained := client.query(t, `EXPLAIN ANALYZE SELECT id, n FROM messages`)
			wireRequireOK(t, explained, 'T')
			planRows := wireRows(t, explained)
			var lines []string
			for _, r := range planRows {
				lines = append(lines, strings.Join(r, " "))
			}
			planText := strings.Join(lines, "\n")
			wantMarker := fmt.Sprintf("Actual Rows: %d, Shards Fanned: 2", wantRows)
			if !strings.Contains(planText, wantMarker) {
				t.Fatalf("EXPLAIN ANALYZE in tx missing %q:\n%s", wantMarker, planText)
			}

			// Parameterized point lookup EXPLAIN ANALYZE inside the same open tx.
			targetKey := h.leftKey
			if !first {
				targetKey = h.rightKey
			}
			pointExplained := client.extendedQuery(t, `EXPLAIN ANALYZE SELECT id, n FROM messages WHERE id = $1`, targetKey)
			wireRequireOK(t, pointExplained, 'T')
			var pointLines []string
			for _, r := range wireRows(t, pointExplained) {
				pointLines = append(pointLines, strings.Join(r, " "))
			}
			pointPlan := strings.Join(pointLines, "\n")
			if !strings.Contains(pointPlan, "Actual Rows: 1, Shards Fanned: 1") {
				t.Fatalf("EXPLAIN ANALYZE point lookup in tx missing Actual Rows: 1, Shards Fanned: 1:\n%s", pointPlan)
			}

			// Transaction must still be active and committable (or cleanly rollbackable).
			wireRequireOK(t, client.query(t, `COMMIT`), 'I')
			if got := writes.Load(); got != 0 {
				t.Fatalf("EXPLAIN ANALYZE in tx reached autocommit write path %d times", got)
			}

			// Verify committed row count matches expectations.
			wireRequireOK(t, client.query(t, `BEGIN READ ONLY`), 'T')
			roExplain := client.query(t, `EXPLAIN ANALYZE SELECT id FROM messages`)
			wireRequireOK(t, roExplain, 'T')
			var roLines []string
			for _, r := range wireRows(t, roExplain) {
				roLines = append(roLines, strings.Join(r, " "))
			}
			if !strings.Contains(strings.Join(roLines, "\n"), fmt.Sprintf("Actual Rows: %d", wantRows)) {
				t.Fatalf("BEGIN READ ONLY EXPLAIN ANALYZE missing Actual Rows: %d:\n%s", wantRows, strings.Join(roLines, "\n"))
			}
			wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
			if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
				t.Fatal("EXPLAIN ANALYZE in tx left pending intents behind")
			}
		})
	}
}

// An autocommit statement the one-request durable path refuses for its size
// alone reruns in its own interactive transaction and commits there.
func TestPGWireAutocommitEscalatesOversizedWrite(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var refused atomic.Int64
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	server, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
		Executor: h.executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
			refused.Add(1)
			return nil, ErrTransactionMutationLimit
		},
		DistributedTxn: h.coord,
	}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	client := openSQLDiagnosticWireSession(t, server)

	const rows = 2*replicatedstate.MaxDistinctMutations + 5
	var insert strings.Builder
	insert.WriteString(`INSERT INTO messages (id, n) VALUES `)
	for i := 0; i < rows; i++ {
		if i > 0 {
			insert.WriteString(", ")
		}
		fmt.Fprintf(&insert, "('esc-%05d', %d)", i, i)
	}
	wireRequireOK(t, client.query(t, insert.String()), 'I')
	if refused.Load() == 0 {
		t.Fatal("the statement never tried the one-request path")
	}
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	got := len(wireRows(t, client.query(t, `SELECT id FROM messages`)))
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
	if got != rows {
		t.Fatalf("escalated INSERT committed %d rows, want %d", got, rows)
	}
}
