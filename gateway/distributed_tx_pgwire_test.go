package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// distributedPGWireTestHarness runs the PostgreSQL endpoint's interactive
// transactions on the two-shard "messages" catalog over an in-memory store
// that applies each COMMIT's lowered request atomically with the replicated
// state machine's compare semantics. Real RF3 groups and the request ledger
// are exercised by internal/raftservice/interactive_commit_rf3_test.go.
type distributedPGWireTestHarness struct {
	*interactiveMemoryHarness
	leftKey   string
	leftKey2  string
	rightKey  string
	rightKey2 string
}

func newDistributedPGWireTestHarness(t *testing.T) *distributedPGWireTestHarness {
	t.Helper()
	executor, _ := newSQLRF3TestExecutor(t)
	h := &distributedPGWireTestHarness{interactiveMemoryHarness: newInteractiveMemoryHarness(t, executor)}
	snapshot := executor.catalog.Current()
	left := shardKeys(t, snapshot, "messages", "left", "k", 2)
	right := shardKeys(t, snapshot, "messages", "right", "k", 2)
	h.leftKey, h.leftKey2 = left[0], left[1]
	h.rightKey, h.rightKey2 = right[0], right[1]
	return h
}

func wireReadyStatus(t *testing.T, messages map[byte][][]byte) byte {
	t.Helper()
	ready := messages['Z']
	if len(ready) == 0 || len(ready[len(ready)-1]) != 1 {
		t.Fatalf("missing ReadyForQuery: %+v", ready)
	}
	return ready[len(ready)-1][0]
}

func wireErrorSQLState(t *testing.T, messages map[byte][][]byte) string {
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
		if kind == 'C' {
			return val
		}
	}
	t.Fatalf("ErrorResponse missing SQLSTATE field: %q", errs[0])
	return ""
}

func wireRequireOK(t *testing.T, messages map[byte][][]byte, wantStatus byte) {
	t.Helper()
	if len(messages['E']) != 0 {
		t.Fatalf("unexpected ErrorResponse (SQLSTATE=%s): %q", wireErrorSQLState(t, messages), messages['E'])
	}
	if got := wireReadyStatus(t, messages); got != wantStatus {
		t.Fatalf("ReadyForQuery = %q, want %q", got, wantStatus)
	}
}

func wireRequireError(t *testing.T, messages map[byte][][]byte, wantState string, wantStatus byte) {
	t.Helper()
	if state := wireErrorSQLState(t, messages); state != wantState {
		t.Fatalf("SQLSTATE = %q, want %q: %q", state, wantState, messages['E'])
	}
	if got := wireReadyStatus(t, messages); got != wantStatus {
		t.Fatalf("ReadyForQuery = %q, want %q", got, wantStatus)
	}
}

func wireRows(t *testing.T, messages map[byte][][]byte) [][]string {
	t.Helper()
	if len(messages['E']) != 0 {
		t.Fatalf("unexpected ErrorResponse (SQLSTATE=%s): %q", wireErrorSQLState(t, messages), messages['E'])
	}
	rows := make([][]string, 0, len(messages['D']))
	for _, body := range messages['D'] {
		if len(body) < 2 {
			t.Fatalf("truncated DataRow: %q", body)
		}
		cols := int(binary.BigEndian.Uint16(body[:2]))
		off := 2
		row := make([]string, cols)
		for c := 0; c < cols; c++ {
			if off+4 > len(body) {
				t.Fatalf("truncated DataRow column %d", c)
			}
			n := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
			off += 4
			if n < 0 {
				row[c] = "<NULL>"
				continue
			}
			if off+n > len(body) {
				t.Fatalf("truncated DataRow column %d payload", c)
			}
			row[c] = string(body[off : off+n])
			off += n
		}
		rows = append(rows, row)
	}
	return rows
}

func wireValue(t *testing.T, session sqlDiagnosticWireSession, id string) string {
	t.Helper()
	rows := wireRows(t, session.query(t, fmt.Sprintf(`SELECT n FROM messages WHERE id = '%s'`, id)))
	if len(rows) == 0 {
		return "<absent>"
	}
	return rows[0][0]
}

func TestDistributedPGWireAtomicMultiShardCommit(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	writer := openSQLDiagnosticWireSession(t, h.server)
	reader := openSQLDiagnosticWireSession(t, h.server)

	wireRequireOK(t, writer.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'I')
	commitsBefore := h.store.commits.Load()

	wireRequireOK(t, writer.query(t, `BEGIN`), 'T')
	wireRequireOK(t, writer.query(t, fmt.Sprintf(`UPDATE messages SET n = n + 5 WHERE id = '%s'`, h.leftKey)), 'T')
	wireRequireOK(t, writer.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 200)`, h.rightKey)), 'T')

	// Read-your-own-writes across both shards before COMMIT.
	if rows := wireRows(t, writer.query(t, `SELECT id, n FROM messages ORDER BY id`)); len(rows) != 2 {
		t.Fatalf("writer read-your-own-writes = %v, want 2 rows", rows)
	}
	// Nothing reached any shard before COMMIT.
	if got := wireValue(t, reader, h.leftKey); got != "10" {
		t.Fatalf("uncommitted update visible: %s", got)
	}
	if got := wireValue(t, reader, h.rightKey); got != "<absent>" {
		t.Fatalf("uncommitted insert visible: %s", got)
	}
	if h.store.commits.Load() != commitsBefore {
		t.Fatal("a statement inside BEGIN reached the store")
	}

	wireRequireOK(t, writer.query(t, `COMMIT`), 'I')
	if got := h.store.commits.Load() - commitsBefore; got != 1 {
		t.Fatalf("COMMIT applied %d requests, want exactly one", got)
	}
	if got := h.store.lastTargets.Load(); got != 2 {
		t.Fatalf("COMMIT request spans %d groups, want 2", got)
	}
	if got := wireValue(t, reader, h.leftKey); got != "15" {
		t.Fatalf("left after commit = %s, want 15", got)
	}
	if got := wireValue(t, reader, h.rightKey); got != "200" {
		t.Fatalf("right after commit = %s, want 200", got)
	}
}

func TestDistributedPGWireSingleShardCommitIsOneRequest(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)
	before := h.store.commits.Load()

	wireRequireOK(t, client.query(t, `START TRANSACTION`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey)), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`UPDATE messages SET n = 42 WHERE id = '%s'`, h.leftKey)), 'T')
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	if h.store.commits.Load()-before != 1 || h.store.lastTargets.Load() != 1 {
		t.Fatalf("single-shard COMMIT: requests=%d groups=%d, want 1 and 1",
			h.store.commits.Load()-before, h.store.lastTargets.Load())
	}
	if got := wireValue(t, client, h.leftKey); got != "42" {
		t.Fatalf("persisted row = %s, want 42", got)
	}
}

func TestDistributedPGWireReadOnlyReadCommittedCommitTouchesNoShard(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey)), 'I')
	before := h.store.commits.Load()

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	_ = wireRows(t, client.query(t, fmt.Sprintf(`SELECT n FROM messages WHERE id = '%s'`, h.leftKey)))
	_ = wireRows(t, client.query(t, `SELECT id, n FROM messages ORDER BY id`))
	readsBefore := h.store.reads.Load()
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')
	if h.store.commits.Load() != before || h.store.reads.Load() != readsBefore {
		t.Fatalf("read-only READ COMMITTED COMMIT touched the store: requests=%d reads=%d",
			h.store.commits.Load()-before, h.store.reads.Load()-readsBefore)
	}
}

func TestDistributedPGWireSavepointRollbackToAndRelease(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'T')
	wireRequireOK(t, client.query(t, `SAVEPOINT s1`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 20)`, h.rightKey)), 'T')
	if rows := wireRows(t, client.query(t, `SELECT id FROM messages ORDER BY id`)); len(rows) != 2 {
		t.Fatalf("rows before ROLLBACK TO = %v, want 2", rows)
	}
	wireRequireOK(t, client.query(t, `ROLLBACK TO SAVEPOINT s1`), 'T')
	if rows := wireRows(t, client.query(t, `SELECT id FROM messages ORDER BY id`)); len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) {
		t.Fatalf("rows after ROLLBACK TO = %v, want [[%q]]", rows, h.leftKey)
	}
	wireRequireOK(t, client.query(t, `SAVEPOINT s2`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 30)`, h.leftKey2)), 'T')
	wireRequireOK(t, client.query(t, `RELEASE SAVEPOINT s2`), 'T')
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	finalRows := wireRows(t, client.query(t, `SELECT id, n FROM messages ORDER BY id`))
	got := map[string]string{}
	for _, row := range finalRows {
		got[row[0]] = row[1]
	}
	if len(got) != 2 || got[strconv.Quote(h.leftKey)] != "10" || got[strconv.Quote(h.leftKey2)] != "30" {
		t.Fatalf("final rows = %v, want %q=10 and %q=30 only", got, h.leftKey, h.leftKey2)
	}
}

func TestDistributedPGWireRollbackWritesNothing(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)
	before := h.store.commits.Load()

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 11)`, h.leftKey)), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 22)`, h.rightKey)), 'T')
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')

	if rows := wireRows(t, client.query(t, `SELECT id FROM messages ORDER BY id`)); len(rows) != 0 {
		t.Fatalf("rows after ROLLBACK = %v, want empty", rows)
	}
	if h.store.commits.Load() != before || h.store.rowCount() != 0 {
		t.Fatalf("ROLLBACK reached the store: requests=%d rows=%d", h.store.commits.Load()-before, h.store.rowCount())
	}
}

// TestDistributedPGWireReadCommittedGuardsWrittenRows pins what READ
// COMMITTED gives: each statement reads the latest committed row, and a
// written row commits only if it still holds the value the transaction last
// observed for it.
func TestDistributedPGWireReadCommittedGuardsWrittenRows(t *testing.T) {
	t.Run("RowChangedAfterTheWriteAbortsCommit", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		a := openSQLDiagnosticWireSession(t, h.server)
		b := openSQLDiagnosticWireSession(t, h.server)
		wireRequireOK(t, a.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 100)`, h.leftKey)), 'I')

		wireRequireOK(t, a.query(t, `BEGIN`), 'T')
		wireRequireOK(t, a.query(t, fmt.Sprintf(`UPDATE messages SET n = n + 1 WHERE id = '%s'`, h.leftKey)), 'T')
		wireRequireOK(t, b.query(t, fmt.Sprintf(`UPDATE messages SET n = n + 10 WHERE id = '%s'`, h.leftKey)), 'I')
		wireRequireError(t, a.query(t, `COMMIT`), "40001", 'I')
		if got := wireValue(t, b, h.leftKey); got != "110" {
			t.Fatalf("value after the aborted lost update = %s, want 110", got)
		}
	})
	t.Run("ConcurrentInsertOfTheSameKeyIsAUniqueViolation", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		a := openSQLDiagnosticWireSession(t, h.server)
		b := openSQLDiagnosticWireSession(t, h.server)

		// The key is absent when a inserts it, so the statement succeeds; b
		// inserts it first, and a's COMMIT is refused by the primary key.
		wireRequireOK(t, a.query(t, `BEGIN`), 'T')
		wireRequireOK(t, a.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1), ('%s', 1)`, h.leftKey, h.rightKey)), 'T')
		wireRequireOK(t, b.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 2)`, h.rightKey)), 'I')
		wireRequireError(t, a.query(t, `COMMIT`), "23505", 'I')
		if got := wireValue(t, b, h.rightKey); got != "2" || h.store.rowCount() != 1 {
			t.Fatalf("after the refused COMMIT right=%s rows=%d", got, h.store.rowCount())
		}
	})
	t.Run("StatementReadsTheLatestCommittedRow", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		a := openSQLDiagnosticWireSession(t, h.server)
		b := openSQLDiagnosticWireSession(t, h.server)
		wireRequireOK(t, a.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 100)`, h.leftKey)), 'I')

		wireRequireOK(t, a.query(t, `BEGIN`), 'T')
		if got := wireValue(t, a, h.leftKey); got != "100" {
			t.Fatalf("first read = %s", got)
		}
		wireRequireOK(t, b.query(t, fmt.Sprintf(`UPDATE messages SET n = n + 10 WHERE id = '%s'`, h.leftKey)), 'I')
		// The next statement sees B's committed row (no snapshot), and the
		// update computes from it, so B's write is not lost.
		if got := wireValue(t, a, h.leftKey); got != "110" {
			t.Fatalf("READ COMMITTED re-read = %s, want 110", got)
		}
		wireRequireOK(t, a.query(t, fmt.Sprintf(`UPDATE messages SET n = n + 1 WHERE id = '%s'`, h.leftKey)), 'T')
		wireRequireOK(t, a.query(t, `COMMIT`), 'I')
		if got := wireValue(t, b, h.leftKey); got != "111" {
			t.Fatalf("value = %s, want 111", got)
		}
	})
	t.Run("WriteSkewCommits", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		t1 := openSQLDiagnosticWireSession(t, h.server)
		t2 := openSQLDiagnosticWireSession(t, h.server)
		wireRequireOK(t, t1.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1), ('%s', 1)`, h.leftKey, h.rightKey)), 'I')

		wireRequireOK(t, t1.query(t, `BEGIN`), 'T')
		wireRequireOK(t, t2.query(t, `BEGIN`), 'T')
		_ = wireValue(t, t1, h.leftKey)
		_ = wireValue(t, t2, h.rightKey)
		wireRequireOK(t, t1.query(t, fmt.Sprintf(`UPDATE messages SET n = 99 WHERE id = '%s'`, h.rightKey)), 'T')
		wireRequireOK(t, t1.query(t, `COMMIT`), 'I')
		wireRequireOK(t, t2.query(t, fmt.Sprintf(`UPDATE messages SET n = 88 WHERE id = '%s'`, h.leftKey)), 'T')
		// T2 read right before T1 changed it; READ COMMITTED does not
		// validate reads, so both commit.
		wireRequireOK(t, t2.query(t, `COMMIT`), 'I')
		if wireValue(t, t1, h.leftKey) != "88" || wireValue(t, t1, h.rightKey) != "99" {
			t.Fatal("READ COMMITTED write skew did not commit both writes")
		}
	})
}

// TestDistributedPGWireSerializableValidatesReads pins what SERIALIZABLE
// adds: every primary-key read is validated at COMMIT, and reads it cannot
// validate are refused.
func TestDistributedPGWireSerializableValidatesReads(t *testing.T) {
	t.Run("WriteSkewAbortsTheSecondCommit", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		t1 := openSQLDiagnosticWireSession(t, h.server)
		t2 := openSQLDiagnosticWireSession(t, h.server)
		wireRequireOK(t, t1.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1), ('%s', 1)`, h.leftKey, h.rightKey)), 'I')

		wireRequireOK(t, t1.query(t, `BEGIN ISOLATION LEVEL SERIALIZABLE`), 'T')
		wireRequireOK(t, t2.query(t, `BEGIN ISOLATION LEVEL SERIALIZABLE`), 'T')
		_ = wireValue(t, t1, h.leftKey)
		_ = wireValue(t, t2, h.rightKey)
		wireRequireOK(t, t1.query(t, fmt.Sprintf(`UPDATE messages SET n = 99 WHERE id = '%s'`, h.rightKey)), 'T')
		wireRequireOK(t, t2.query(t, fmt.Sprintf(`UPDATE messages SET n = 88 WHERE id = '%s'`, h.leftKey)), 'T')
		// Sequential commits: T1 commits before T2 starts committing, so the
		// abort below comes from T2's validated read of right, not from two
		// requests colliding in flight.
		wireRequireOK(t, t1.query(t, `COMMIT`), 'I')
		wireRequireError(t, t2.query(t, `COMMIT`), "40001", 'I')
		if wireValue(t, t1, h.leftKey) != "1" || wireValue(t, t1, h.rightKey) != "99" {
			t.Fatal("serializable write skew committed both writes")
		}
	})
	t.Run("ReadOnlyCommitValidates", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		a := openSQLDiagnosticWireSession(t, h.server)
		b := openSQLDiagnosticWireSession(t, h.server)
		wireRequireOK(t, a.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey)), 'I')
		before := h.store.commits.Load()

		wireRequireOK(t, a.query(t, `BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY`), 'T')
		_ = wireValue(t, a, h.leftKey)
		_ = wireValue(t, a, h.rightKey) // absent: validated as absent
		wireRequireOK(t, a.query(t, `COMMIT`), 'I')
		if h.store.commits.Load()-before != 1 {
			t.Fatal("read-only SERIALIZABLE COMMIT did not submit its check-only request")
		}

		wireRequireOK(t, a.query(t, `BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY`), 'T')
		_ = wireValue(t, a, h.rightKey)
		wireRequireOK(t, b.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 2)`, h.rightKey)), 'I')
		wireRequireError(t, a.query(t, `COMMIT`), "40001", 'I')
	})
	t.Run("ChangedReReadFailsTheStatement", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		a := openSQLDiagnosticWireSession(t, h.server)
		b := openSQLDiagnosticWireSession(t, h.server)
		wireRequireOK(t, a.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey)), 'I')
		wireRequireOK(t, a.query(t, `BEGIN ISOLATION LEVEL SERIALIZABLE`), 'T')
		_ = wireValue(t, a, h.leftKey)
		wireRequireOK(t, b.query(t, fmt.Sprintf(`UPDATE messages SET n = 2 WHERE id = '%s'`, h.leftKey)), 'I')
		wireRequireError(t, a.query(t, fmt.Sprintf(`SELECT n FROM messages WHERE id = '%s'`, h.leftKey)), "40001", 'E')
		wireRequireOK(t, a.query(t, `ROLLBACK`), 'I')
	})
	t.Run("ScanRefusedAndBlockFailed", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		a := openSQLDiagnosticWireSession(t, h.server)
		for _, statement := range []string{
			`SELECT id, n FROM messages ORDER BY id`,
			`SELECT id FROM messages WHERE n > 1`,
			`UPDATE messages SET n = 1 WHERE n = 2`,
			`DELETE FROM messages`,
		} {
			wireRequireOK(t, a.query(t, `BEGIN ISOLATION LEVEL SERIALIZABLE`), 'T')
			wireRequireError(t, a.query(t, statement), "0A000", 'E')
			wireRequireError(t, a.query(t, `SELECT 1`), "25P02", 'E')
			wireRequireOK(t, a.query(t, `ROLLBACK`), 'I')
		}
	})
	t.Run("SavepointRollbackKeepsReadTokens", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		a := openSQLDiagnosticWireSession(t, h.server)
		b := openSQLDiagnosticWireSession(t, h.server)
		wireRequireOK(t, a.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1), ('%s', 1)`, h.leftKey, h.rightKey)), 'I')

		// A read taken after a savepoint and rolled back past was still seen
		// by the client, so it stays validated: a reads left, rolls back, and
		// writes right from it; b read right and wrote left first. Committing
		// both would be write skew.
		wireRequireOK(t, a.query(t, `BEGIN ISOLATION LEVEL SERIALIZABLE`), 'T')
		wireRequireOK(t, b.query(t, `BEGIN ISOLATION LEVEL SERIALIZABLE`), 'T')
		wireRequireOK(t, a.query(t, `SAVEPOINT s`), 'T')
		_ = wireValue(t, a, h.leftKey)
		wireRequireOK(t, a.query(t, `ROLLBACK TO SAVEPOINT s`), 'T')
		_ = wireValue(t, b, h.rightKey)
		wireRequireOK(t, b.query(t, fmt.Sprintf(`UPDATE messages SET n = 7 WHERE id = '%s'`, h.leftKey)), 'T')
		wireRequireOK(t, a.query(t, fmt.Sprintf(`UPDATE messages SET n = 8 WHERE id = '%s'`, h.rightKey)), 'T')
		wireRequireOK(t, b.query(t, `COMMIT`), 'I')
		wireRequireError(t, a.query(t, `COMMIT`), "40001", 'I')
		if wireValue(t, b, h.leftKey) != "7" || wireValue(t, b, h.rightKey) != "1" {
			t.Fatal("a's write committed after b changed the row a read")
		}

		wireRequireOK(t, a.query(t, `BEGIN ISOLATION LEVEL SERIALIZABLE`), 'T')
		_ = wireValue(t, a, h.leftKey)
		wireRequireOK(t, a.query(t, `SAVEPOINT s`), 'T')
		_ = wireValue(t, a, h.rightKey)
		wireRequireOK(t, a.query(t, `ROLLBACK TO SAVEPOINT s`), 'T')
		// left's read predates the savepoint and is still validated.
		wireRequireOK(t, b.query(t, fmt.Sprintf(`UPDATE messages SET n = 3 WHERE id = '%s'`, h.leftKey)), 'I')
		wireRequireError(t, a.query(t, `COMMIT`), "40001", 'I')
	})
}

func TestDistributedPGWireRepeatableReadRefused(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)

	wireRequireError(t, client.query(t, `BEGIN ISOLATION LEVEL REPEATABLE READ`), "0A000", 'I')

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireError(t, client.query(t, `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`), "0A000", 'E')
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')

	wireRequireOK(t, client.query(t, `SET default_transaction_isolation = 'repeatable read'`), 'I')
	wireRequireError(t, client.query(t, `BEGIN`), "0A000", 'I')
	wireRequireOK(t, client.query(t, `SET default_transaction_isolation = 'read committed'`), 'I')

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	if rows := wireRows(t, client.query(t, `SHOW transaction_isolation`)); len(rows) != 1 || rows[0][0] != "read committed" {
		t.Fatalf("SHOW transaction_isolation = %v, want read committed", rows)
	}
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
}

func TestDistributedPGWireInTransactionErrorsFailTheBlock(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)

	var failRight atomic.Bool
	right := h.rightKey
	h.store.readErr = func(string) error {
		if failRight.Load() {
			return distributedtxn.ErrWriteConflict
		}
		return nil
	}

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'T')
	wireRequireOK(t, client.query(t, `SAVEPOINT s1`), 'T')
	failRight.Store(true)
	wireRequireError(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 20)`, right)), "40001", 'E')
	wireRequireError(t, client.query(t, `SELECT 1`), "25P02", 'E')
	failRight.Store(false)
	wireRequireOK(t, client.query(t, `ROLLBACK TO s1`), 'T')
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
	if rows := wireRows(t, client.query(t, `SELECT id FROM messages ORDER BY id`)); len(rows) != 0 {
		t.Fatalf("rows after failed-tx ROLLBACK = %v, want empty", rows)
	}
}

func TestDistributedPGWireCommitFailureAppliesNothing(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)
	h.store.applyErr = func([]ReplicatedTransactionTarget) error {
		return errors.Join(driver.ErrTransactionConflict, distributedtxn.ErrWriteConflict, ErrDurableSQLAborted)
	}
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 100)`, h.leftKey)), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 200)`, h.rightKey)), 'T')
	wireRequireError(t, client.query(t, `COMMIT`), "40001", 'I')
	h.store.applyErr = nil
	if h.store.rowCount() != 0 {
		t.Fatal("an aborted COMMIT left rows")
	}
}

// TestDistributedPGWireConcurrentTransfersAndValidatedReaders runs
// concurrent transfers between two shards. A SERIALIZABLE read-only reader
// that commits must have observed the conserved sum; one whose COMMIT fails
// may not have (validation at commit is not a snapshot).
func TestDistributedPGWireConcurrentTransfersAndValidatedReaders(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	seeder := openSQLDiagnosticWireSession(t, h.server)
	wireRequireOK(t, seeder.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 500)`, h.leftKey)), 'I')
	wireRequireOK(t, seeder.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 500)`, h.rightKey)), 'I')

	const (
		writers = 4
		readers = 3
		iters   = 10
	)
	var (
		wg               sync.WaitGroup
		committed        atomic.Int64
		validatedReaders atomic.Int64
	)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sess := openSQLDiagnosticWireSession(t, h.server)
			for i := 0; i < iters; i++ {
				delta := 10
				if (id+i)%2 == 1 {
					delta = -10
				}
				if msg := sess.query(t, `BEGIN`); len(msg['E']) != 0 {
					t.Errorf("writer %d BEGIN failed: %q", id, msg['E'])
					return
				}
				u1 := sess.query(t, fmt.Sprintf(`UPDATE messages SET n = n + (%d) WHERE id = '%s'`, delta, h.leftKey))
				u2 := sess.query(t, fmt.Sprintf(`UPDATE messages SET n = n - (%d) WHERE id = '%s'`, delta, h.rightKey))
				if len(u1['E']) != 0 || len(u2['E']) != 0 {
					_ = sess.query(t, `ROLLBACK`)
					continue
				}
				cm := sess.query(t, `COMMIT`)
				if len(cm['E']) != 0 {
					if state := wireErrorSQLState(t, cm); state != "40001" {
						t.Errorf("writer %d unexpected COMMIT SQLSTATE %s", id, state)
					}
					continue
				}
				committed.Add(1)
			}
		}(w)
	}
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sess := openSQLDiagnosticWireSession(t, h.server)
			for i := 0; i < iters*2; i++ {
				if msg := sess.query(t, `BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY`); len(msg['E']) != 0 {
					t.Errorf("reader %d BEGIN failed: %q", id, msg['E'])
					return
				}
				left := sess.query(t, fmt.Sprintf(`SELECT n FROM messages WHERE id = '%s'`, h.leftKey))
				right := sess.query(t, fmt.Sprintf(`SELECT n FROM messages WHERE id = '%s'`, h.rightKey))
				if len(left['E']) != 0 || len(right['E']) != 0 {
					_ = sess.query(t, `ROLLBACK`)
					continue
				}
				l, _ := strconv.Atoi(wireRows(t, left)[0][0])
				r, _ := strconv.Atoi(wireRows(t, right)[0][0])
				if cm := sess.query(t, `COMMIT`); len(cm['E']) != 0 {
					continue
				}
				validatedReaders.Add(1)
				if l+r != 1000 {
					t.Errorf("reader %d committed after observing %d + %d = %d, want 1000", id, l, r, l+r)
				}
			}
		}(r)
	}
	wg.Wait()
	if committed.Load() == 0 || validatedReaders.Load() == 0 {
		t.Fatalf("committed transfers=%d validated readers=%d, want both > 0", committed.Load(), validatedReaders.Load())
	}
	l, _ := strconv.Atoi(wireValue(t, seeder, h.leftKey))
	r, _ := strconv.Atoi(wireValue(t, seeder, h.rightKey))
	if l+r != 1000 {
		t.Fatalf("final sum = %d + %d, want 1000", l, r)
	}
}

func (session sqlDiagnosticWireSession) extendedQuery(
	t *testing.T,
	sqlText string,
	params ...string,
) map[byte][][]byte {
	t.Helper()
	parseBody := typedProtocolCString(nil, "")
	parseBody = typedProtocolCString(parseBody, sqlText)
	parseBody = binary.BigEndian.AppendUint16(parseBody, 0)

	bindBody := typedProtocolCString(nil, "")
	bindBody = typedProtocolCString(bindBody, "")
	bindBody = binary.BigEndian.AppendUint16(bindBody, 0)
	bindBody = binary.BigEndian.AppendUint16(bindBody, uint16(len(params)))
	for _, p := range params {
		bindBody = binary.BigEndian.AppendUint32(bindBody, uint32(len(p)))
		bindBody = append(bindBody, p...)
	}
	bindBody = binary.BigEndian.AppendUint16(bindBody, 0)

	execBody := typedProtocolCString(nil, "")
	execBody = binary.BigEndian.AppendUint32(execBody, 0)

	typedProtocolPipeline(
		session.conn,
		typedProtocolFrame('P', parseBody),
		typedProtocolFrame('B', bindBody),
		typedProtocolFrame('E', execBody),
		typedProtocolFrame('S', nil),
	)
	return sqlDiagnosticProtocolMessages(t, session.conn, session.reader)
}

func TestDistributedPGWireExtendedQueryAndReturning(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	insLeft := client.extendedQuery(t, `INSERT INTO messages (id, n) VALUES ($1, $2) RETURNING id, n`, h.leftKey, "10")
	wireRequireOK(t, insLeft, 'T')
	if rows := wireRows(t, insLeft); len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) || rows[0][1] != "10" {
		t.Fatalf("INSERT RETURNING left = %v", rows)
	}
	insRight := client.extendedQuery(t, `INSERT INTO messages (id, n) VALUES ($1, $2) RETURNING id, n`, h.rightKey, "20")
	wireRequireOK(t, insRight, 'T')
	updLeft := client.extendedQuery(t, `UPDATE messages SET n = n + $1 WHERE id = $2 RETURNING id, n`, "5", h.leftKey)
	wireRequireOK(t, updLeft, 'T')
	if rows := wireRows(t, updLeft); len(rows) != 1 || rows[0][1] != "15" {
		t.Fatalf("UPDATE RETURNING left = %v", rows)
	}
	selLeft := client.extendedQuery(t, `SELECT id, n FROM messages WHERE id = $1`, h.leftKey)
	wireRequireOK(t, selLeft, 'T')
	if rows := wireRows(t, selLeft); len(rows) != 1 || rows[0][1] != "15" {
		t.Fatalf("SELECT param left = %v", rows)
	}
	delRight := client.extendedQuery(t, `DELETE FROM messages WHERE id = $1 RETURNING id, n`, h.rightKey)
	wireRequireOK(t, delRight, 'T')
	if rows := wireRows(t, delRight); len(rows) != 1 || rows[0][1] != "20" {
		t.Fatalf("DELETE RETURNING right = %v", rows)
	}
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	finalRows := wireRows(t, client.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(finalRows) != 1 || finalRows[0][0] != strconv.Quote(h.leftKey) || finalRows[0][1] != "15" {
		t.Fatalf("final rows = %v, want [[%q 15]]", finalRows, h.leftKey)
	}
}

func TestDistributedPGWireEdgeCases(t *testing.T) {
	t.Run("OnConflictDoUpdateRejectedCleanly", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		client := openSQLDiagnosticWireSession(t, h.server)
		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		msg := client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10) ON CONFLICT (id) DO UPDATE SET n = 20`, h.leftKey))
		wireRequireError(t, msg, "0A000", 'E')
		wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
	})

	t.Run("StatementAtomicityOnMultiRowInsertFailure", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		ctx := context.Background()
		dtx, err := h.executor.BeginDistributedTx(ctx, h.committer, driver.TxOptions{})
		if err != nil {
			t.Fatalf("BeginDistributedTx: %v", err)
		}
		defer func() { _ = dtx.Rollback(ctx) }()
		if _, err := dtx.ExecSQL(ctx, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey), nil); err != nil {
			t.Fatalf("seed leftKey: %v", err)
		}
		_, err = dtx.ExecSQL(ctx, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 2), ('%s', 3)`, h.rightKey, h.leftKey), nil)
		if !errors.Is(err, driver.ErrDuplicatePrimaryKey) {
			t.Fatalf("multi-row duplicate insert err = %v, want ErrDuplicatePrimaryKey", err)
		}
		entries, err := dtx.txn.Entries()
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 1 {
			t.Fatalf("failed multi-row INSERT left %d staged keys, want 1", len(entries))
		}
	})

	t.Run("ReadOnlyTxRejectsWritesAndCommitInFailedStateRollsBack", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		client := openSQLDiagnosticWireSession(t, h.server)
		wireRequireOK(t, client.query(t, `BEGIN READ ONLY`), 'T')
		wireRequireError(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey)), "25006", 'E')
		commitMsg := client.query(t, `COMMIT`)
		wireRequireOK(t, commitMsg, 'I')
		if len(commitMsg['C']) == 0 || string(bytes.TrimRight(commitMsg['C'][0], "\x00")) != "ROLLBACK" {
			t.Fatalf("COMMIT in failed tx tag = %q, want ROLLBACK", commitMsg['C'])
		}
	})

	t.Run("ShadowedSavepointsAndDeleteResurrection", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		client := openSQLDiagnosticWireSession(t, h.server)
		wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 100)`, h.leftKey)), 'I')

		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		wireRequireOK(t, client.query(t, `SAVEPOINT s1`), 'T')
		wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 200)`, h.rightKey)), 'T')
		wireRequireOK(t, client.query(t, `SAVEPOINT s1`), 'T')
		wireRequireOK(t, client.query(t, fmt.Sprintf(`DELETE FROM messages WHERE id = '%s'`, h.leftKey)), 'T')
		if got := wireValue(t, client, h.leftKey); got != "<absent>" {
			t.Fatalf("deleted row still visible: %s", got)
		}
		wireRequireOK(t, client.query(t, `ROLLBACK TO s1`), 'T')
		if rows := wireRows(t, client.query(t, `SELECT id, n FROM messages ORDER BY id`)); len(rows) != 2 {
			t.Fatalf("after inner ROLLBACK TO s1 = %v, want 2 rows", rows)
		}
		wireRequireOK(t, client.query(t, `RELEASE SAVEPOINT s1`), 'T')
		wireRequireOK(t, client.query(t, `ROLLBACK TO s1`), 'T')
		rows := wireRows(t, client.query(t, `SELECT id, n FROM messages ORDER BY id`))
		if len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) || rows[0][1] != "100" {
			t.Fatalf("after outer ROLLBACK TO s1 = %v, want [[%q 100]]", rows, h.leftKey)
		}
		wireRequireOK(t, client.query(t, `COMMIT`), 'I')
	})

	t.Run("MultiShardUpdateAndDeleteWithoutPrimaryKey", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		client := openSQLDiagnosticWireSession(t, h.server)
		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10), ('%s', 20)`, h.leftKey, h.rightKey)), 'T')
		wireRequireOK(t, client.query(t, `UPDATE messages SET n = n + 1`), 'T')
		wireRequireOK(t, client.query(t, `COMMIT`), 'I')
		if wireValue(t, client, h.leftKey) != "11" || wireValue(t, client, h.rightKey) != "21" {
			t.Fatal("multi-shard UPDATE without a key predicate did not update both rows")
		}
		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		wireRequireOK(t, client.query(t, `DELETE FROM messages WHERE n > 15`), 'T')
		wireRequireOK(t, client.query(t, `COMMIT`), 'I')
		if wireValue(t, client, h.leftKey) != "11" || wireValue(t, client, h.rightKey) != "<absent>" {
			t.Fatal("multi-shard predicate DELETE removed the wrong rows")
		}
	})

	t.Run("PointPredicateWithSubqueryReadsAllRowsNeededBySubquery", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		client := openSQLDiagnosticWireSession(t, h.server)
		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10), ('%s', 20)`, h.leftKey, h.rightKey)), 'T')
		rows := wireRows(t, client.query(t, fmt.Sprintf(
			`SELECT id, n FROM messages WHERE id = '%s' AND EXISTS (SELECT 1 FROM messages WHERE n = 20)`, h.leftKey,
		)))
		if len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) || rows[0][1] != "10" {
			t.Fatalf("point predicate + EXISTS subquery = %v, want [[%q 10]]", rows, h.leftKey)
		}
		wireRequireOK(t, client.query(t, `COMMIT`), 'I')
	})
}

// TestDistributedPGWireStatementSizeLimits pins the per-statement bound: a
// statement that would put a 65th distinct key of one relation in one group
// fails with SQLSTATE 54000, leaves the block failed, and nothing commits.
func TestDistributedPGWireStatementSizeLimits(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)
	snapshot := h.executor.catalog.Current()
	left := shardKeys(t, snapshot, "messages", "left", "cap", replicatedstate.MaxDistinctMutations+1)
	insert := func(keys []string) string {
		var sb strings.Builder
		sb.WriteString("INSERT INTO messages (id, n) VALUES ")
		for i, key := range keys {
			if i > 0 {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "('%s',%d)", key, i)
		}
		return sb.String()
	}

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, insert(left[:replicatedstate.MaxDistinctMutations])), 'T')
	wireRequireError(t, client.query(t, insert(left[replicatedstate.MaxDistinctMutations:])), "54000", 'E')
	wireRequireError(t, client.query(t, `SELECT 1`), "25P02", 'E')
	commit := client.query(t, `COMMIT`)
	wireRequireOK(t, commit, 'I')
	if string(bytes.TrimRight(commit['C'][0], "\x00")) != "ROLLBACK" {
		t.Fatalf("COMMIT of a failed block = %q, want ROLLBACK", commit['C'])
	}
	if h.store.rowCount() != 0 {
		t.Fatal("a failed block committed rows")
	}

	// Exactly the bound commits in one request.
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, insert(left[:replicatedstate.MaxDistinctMutations])), 'T')
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')
	if h.store.rowCount() != replicatedstate.MaxDistinctMutations {
		t.Fatalf("rows = %d, want %d", h.store.rowCount(), replicatedstate.MaxDistinctMutations)
	}

	// The wave byte bound: 300 KiB rows on one group fill a single 16 MiB
	// command before the group reaches 64 keys.
	big := strings.Repeat("x", 300<<10)
	bigKeys := shardKeys(t, snapshot, "messages", "left", "big", replicatedstate.MaxDistinctMutations)
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	var failed map[byte][][]byte
	for i, key := range bigKeys {
		msg := client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n, pad) VALUES ('%s', %d, '%s')`, key, i, big))
		if len(msg['E']) != 0 {
			failed = msg
			break
		}
	}
	if failed == nil {
		t.Fatal("64 one-MiB rows fit one durable request; the byte bound was not enforced")
	}
	wireRequireError(t, failed, "54000", 'E')
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
	if h.store.rowCount() != replicatedstate.MaxDistinctMutations {
		t.Fatal("the over-bound block committed rows")
	}
}

func wireParseFrame(name, query string) []byte {
	var body []byte
	body = typedProtocolCString(body, name)
	body = typedProtocolCString(body, query)
	body = binary.BigEndian.AppendUint16(body, 0)
	return typedProtocolFrame('P', body)
}

func wireBindFrame(portal, stmt string) []byte {
	var body []byte
	body = typedProtocolCString(body, portal)
	body = typedProtocolCString(body, stmt)
	body = binary.BigEndian.AppendUint16(body, 0) // param formats
	body = binary.BigEndian.AppendUint16(body, 0) // param values
	body = binary.BigEndian.AppendUint16(body, 0) // result formats
	return typedProtocolFrame('B', body)
}

func wireDescribePortalFrame(portal string) []byte {
	body := append([]byte{'P'}, typedProtocolCString(nil, portal)...)
	return typedProtocolFrame('D', body)
}

func wireDescribeStatementFrame(stmt string) []byte {
	body := append([]byte{'S'}, typedProtocolCString(nil, stmt)...)
	return typedProtocolFrame('D', body)
}

func wireCloseStatementFrame(stmt string) []byte {
	body := append([]byte{'S'}, typedProtocolCString(nil, stmt)...)
	return typedProtocolFrame('C', body)
}

func wireExecuteFrame(portal string, maxRows uint32) []byte {
	body := typedProtocolCString(nil, portal)
	body = binary.BigEndian.AppendUint32(body, maxRows)
	return typedProtocolFrame('E', body)
}

func wireSyncFrame() []byte {
	return typedProtocolFrame('S', nil)
}

func TestDistributedPGWireAutocommitPipelinedInsertAndPointSelectBypassDistributedTxn(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	committer, store := newMemoryInteractiveCommitter(t, executor)

	var directWrites atomic.Int64
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	server, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor: executor,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return authority, nil
			},
			Write: func(_ context.Context, _ serviceauthz.Authority, q Query) (*Result, error) {
				directWrites.Add(1)
				rows := int64(strings.Count(q.SQL, "),(") + 1)
				return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: rows}, nil
			},
			DistributedTxn: committer,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })
	client := openSQLDiagnosticWireSession(t, server)

	// 1. Pipelined autocommit INSERT batches take the autocommit Write path.
	const (
		pipelineBatches = 16
		rowsPerBatch    = 64
	)
	var frames [][]byte
	for batch := 0; batch < pipelineBatches; batch++ {
		var sb strings.Builder
		sb.WriteString("INSERT INTO messages (id, n) VALUES ")
		for r := 0; r < rowsPerBatch; r++ {
			if r > 0 {
				sb.WriteByte(',')
			}
			idx := batch*rowsPerBatch + r
			fmt.Fprintf(&sb, "('pipe-%06d',%d)", idx, idx)
		}
		frames = append(frames,
			wireParseFrame("", sb.String()), wireBindFrame("", ""),
			wireDescribePortalFrame(""), wireExecuteFrame("", 0), wireSyncFrame(),
		)
	}
	typedProtocolPipeline(client.conn, frames...)
	for batch := 0; batch < pipelineBatches; batch++ {
		msgs := sqlDiagnosticProtocolMessages(t, client.conn, client.reader)
		wireRequireOK(t, msgs, 'I')
		if len(msgs['C']) != 1 || string(bytes.TrimSuffix(msgs['C'][0], []byte{0})) != "INSERT 0 64" {
			t.Fatalf("batch %d CommandComplete = %q, want INSERT 0 64", batch, msgs['C'])
		}
	}
	if got := directWrites.Load(); got != pipelineBatches {
		t.Fatalf("direct Write calls = %d, want %d", got, pipelineBatches)
	}
	if store.reads.Load() != 0 || store.commits.Load() != 0 {
		t.Fatalf("pipelined autocommit INSERTs touched the interactive path: reads=%d commits=%d",
			store.reads.Load(), store.commits.Load())
	}

	// 2. A named statement parsed while idle and executed inside BEGIN..COMMIT
	// runs in the interactive transaction; back in idle it takes Write again.
	typedProtocolPipeline(client.conn,
		wireParseFrame("ins_one", `INSERT INTO messages (id, n) VALUES ('tx-named-1', 7)`),
		wireSyncFrame(),
	)
	wireRequireOK(t, sqlDiagnosticProtocolMessages(t, client.conn, client.reader), 'I')
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	writesBeforeTx := directWrites.Load()
	typedProtocolPipeline(client.conn, wireBindFrame("", "ins_one"), wireExecuteFrame("", 0), wireSyncFrame())
	wireRequireOK(t, sqlDiagnosticProtocolMessages(t, client.conn, client.reader), 'T')
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')
	if directWrites.Load() != writesBeforeTx {
		t.Fatal("explicit tx write bypassed the interactive transaction onto the Write path")
	}
	if store.commits.Load() != 1 {
		t.Fatalf("explicit BEGIN..COMMIT committed %d requests, want 1", store.commits.Load())
	}
	typedProtocolPipeline(client.conn, wireBindFrame("", "ins_one"), wireExecuteFrame("", 0), wireSyncFrame())
	wireRequireOK(t, sqlDiagnosticProtocolMessages(t, client.conn, client.reader), 'I')
	if directWrites.Load() != writesBeforeTx+1 || store.commits.Load() != 1 {
		t.Fatal("idle named statement after COMMIT did not use the Write path")
	}

	// 3. Pipelined INSERT+Sync followed by Describe/Close keeps wire ordering.
	typedProtocolPipeline(client.conn,
		wireParseFrame("sel_one", `SELECT id, n FROM messages WHERE id = 'pipe-000001'`),
		wireSyncFrame(),
	)
	wireRequireOK(t, sqlDiagnosticProtocolMessages(t, client.conn, client.reader), 'I')
	typedProtocolPipeline(client.conn,
		wireBindFrame("", "ins_one"), wireExecuteFrame("", 0), wireSyncFrame(),
		wireDescribeStatementFrame("sel_one"), wireCloseStatementFrame("ins_one"), wireSyncFrame(),
	)
	firstBatch := sqlDiagnosticProtocolMessages(t, client.conn, client.reader)
	wireRequireOK(t, firstBatch, 'I')
	if len(firstBatch['C']) != 1 || len(firstBatch['t']) != 0 || len(firstBatch['3']) != 0 {
		t.Fatalf("pipelined INSERT batch received out-of-order frames: C=%d t=%d 3=%d",
			len(firstBatch['C']), len(firstBatch['t']), len(firstBatch['3']))
	}
	secondBatch := sqlDiagnosticProtocolMessages(t, client.conn, client.reader)
	wireRequireOK(t, secondBatch, 'I')
	if len(secondBatch['t']) != 1 || len(secondBatch['T']) != 1 || len(secondBatch['3']) != 1 {
		t.Fatalf("pipelined Describe+Close batch missing frames: t=%d T=%d 3=%d",
			len(secondBatch['t']), len(secondBatch['T']), len(secondBatch['3']))
	}

	// 4. A single-Sync extended BEGIN + INSERT + COMMIT runs interactively.
	writesBeforeBatchTx := directWrites.Load()
	typedProtocolPipeline(client.conn,
		wireParseFrame("", `BEGIN`), wireBindFrame("", ""), wireExecuteFrame("", 0),
		wireParseFrame("", `INSERT INTO messages (id, n) VALUES ('tx-ext-batch-1', 11)`),
		wireBindFrame("", ""), wireExecuteFrame("", 0),
		wireParseFrame("", `COMMIT`), wireBindFrame("", ""), wireExecuteFrame("", 0),
		wireSyncFrame(),
	)
	wireRequireOK(t, sqlDiagnosticProtocolMessages(t, client.conn, client.reader), 'I')
	if directWrites.Load() != writesBeforeBatchTx || store.commits.Load() != 2 {
		t.Fatalf("extended BEGIN..INSERT..COMMIT batch: direct writes=%d commits=%d",
			directWrites.Load()-writesBeforeBatchTx, store.commits.Load())
	}
}
