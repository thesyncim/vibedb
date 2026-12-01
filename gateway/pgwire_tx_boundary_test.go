package gateway

import (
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

// The cluster takes no row locks. A locking SELECT is admitted only inside a
// SERIALIZABLE (or READ COMMITTED) block, whose commit validates every row it
// read; every other placement is refused by name rather than run as a plain
// read that locks nothing.
func TestPGWireLockingSelectGuaranteeOrRefusal(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)
	other := openSQLDiagnosticWireSession(t, h.server)
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey)), 'I')

	refused := func(t *testing.T, sql string, status byte) {
		t.Helper()
		msgs := client.query(t, sql)
		if got := wireErrorSQLState(t, msgs); got != "0A000" {
			t.Fatalf("%s: SQLSTATE %s, want 0A000: %q", sql, got, msgs['E'])
		}
		if got := wireReadyStatus(t, msgs); got != status {
			t.Fatalf("%s: ReadyForQuery %q, want %q", sql, got, status)
		}
	}
	lock := fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s' FOR UPDATE`, h.leftKey)
	refused(t, lock, 'I')
	wireRequireOK(t, client.query(t, `BEGIN ISOLATION LEVEL REPEATABLE READ`), 'T')
	refused(t, lock, 'E')
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
	for _, wait := range []string{" SKIP LOCKED", " NOWAIT"} {
		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		refused(t, lock+wait, 'E')
		wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
	}

	// Admitted: a concurrent committed write to a row this block read with FOR
	// UPDATE makes this block's writing COMMIT fail with 40001.
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	if rows := wireRows(t, client.query(t, lock)); len(rows) != 1 {
		t.Fatalf("FOR UPDATE rows = %v", rows)
	}
	wireRequireOK(t, other.query(t, fmt.Sprintf(`UPDATE messages SET n = 2 WHERE id = '%s'`, h.leftKey)), 'I')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 3)`, h.rightKey)), 'T')
	if got := wireErrorSQLState(t, client.query(t, `COMMIT`)); got != "40001" {
		t.Fatalf("COMMIT after a concurrent write to a FOR UPDATE row: SQLSTATE %s, want 40001", got)
	}
	if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatal("aborted COMMIT left intents behind")
	}
}

// A standalone INSERT/UPDATE/DELETE ... RETURNING on the cluster runs in its
// own interactive transaction, which carries every written document; the
// durable autocommit path committed the row but returned none of them.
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
	rows = wireRows(t, client.query(t, fmt.Sprintf(`DELETE FROM messages WHERE id = '%s' RETURNING n`, h.rightKey)))
	if len(rows) != 1 || rows[0][0] != "2" {
		t.Fatalf("DELETE ... RETURNING rows = %v, want [[2]]", rows)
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

// COPY FROM on the cluster is one atomic statement: a failing row or a load
// past the transaction's row bound commits nothing, and a load within it
// commits every row together.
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

	limit := replicatedstate.MaxDistinctMutations
	var data strings.Builder
	for i := 0; i <= limit; i++ {
		fmt.Fprintf(&data, "copy-%04d\t%d\n", i, i)
	}
	tooLarge := copyIn(t, client, `COPY messages (id, n) FROM STDIN`, data.String())
	if got := wireErrorSQLState(t, tooLarge); got != "54000" {
		t.Fatalf("COPY of %d rows: SQLSTATE %s, want 54000", limit+1, got)
	}
	if n := count(); n != 0 {
		t.Fatalf("refused COPY left %d rows committed", n)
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

// A statement the interactive transaction cannot stage must fail inside the
// block, leave it failed until ROLLBACK, and never reach the autocommit path:
// an autocommit side effect would survive the ROLLBACK the client issues.
func TestPGWireTransactionRefusesUnstageableStatementWithoutAutocommit(t *testing.T) {
	statements := []string{
		`INSERT INTO messages (id, n) SELECT id, n FROM messages`,
		`INSERT INTO messages (id, n) VALUES ('%s', 1) ON CONFLICT (id) DO UPDATE SET "$doc" = EXCLUDED."$doc"`,
		`DELETE FROM messages WHERE id IN (SELECT id FROM messages WHERE n > 0)`,
		`DELETE FROM messages WHERE n = (SELECT MAX(n) FROM messages)`,
		`DELETE FROM messages USING messages other WHERE messages.id = other.id`,
		`UPDATE messages SET n = other.n FROM messages other WHERE messages.id = other.id`,
		`UPDATE messages SET n = 1 WHERE EXISTS (SELECT 1 FROM messages other WHERE other.n > 0)`,
		`EXPLAIN ANALYZE SELECT id FROM messages`,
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
				text := statement
				if strings.Contains(text, "%s") {
					text = fmt.Sprintf(text, h.leftKey)
				}
				refused := client.query(t, text)
				if got := wireErrorSQLState(t, refused); got != "0A000" {
					t.Fatalf("%s: SQLSTATE %s, want 0A000: %q", text, got, refused['E'])
				}
				if got := wireReadyStatus(t, refused); got != 'E' {
					t.Fatalf("%s: ReadyForQuery %q, want failed transaction", text, got)
				}
				if got := wireErrorSQLState(t, client.query(t, `SELECT id FROM messages`)); got != "25P02" {
					t.Fatalf("statement after refusal: SQLSTATE %s, want 25P02", got)
				}
				wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
				if got := writes.Load(); got != 0 {
					t.Fatalf("%s reached the autocommit write path %d times inside BEGIN", text, got)
				}
				if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
					t.Fatalf("%s left intents behind after ROLLBACK", text)
				}
			})
		}
	}
}
