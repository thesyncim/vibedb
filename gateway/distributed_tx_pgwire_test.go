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

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

type distributedPGWireTestHarness struct {
	executor     *Executor
	clock        *hlc.Clock
	decisions    *distributedtxn.MemoryDecisionStore
	participants *distributedtxn.MemoryParticipantStore
	adapter      *ShardParticipantAdapter
	coord        *distributedtxn.InteractiveCoordinator
	server       *pgwire.Server

	leftKey     string
	rightKey    string
	leftGroup   uint64
	rightGroup  uint64
	leftKey2    string
	rightKey2   string
	stageCalls  atomic.Int64
	resolveHits atomic.Int64
	singleHits  atomic.Int64
}

func newDistributedPGWireTestHarness(t *testing.T) *distributedPGWireTestHarness {
	t.Helper()
	executor, _ := newSQLRF3TestExecutor(t)
	clock := hlc.NewClock(nil, 0)
	decisions := distributedtxn.NewMemoryDecisionStore()
	participants := distributedtxn.NewMemoryParticipantStore()
	adapter := NewShardParticipantAdapter(participants)

	h := &distributedPGWireTestHarness{
		executor:     executor,
		clock:        clock,
		decisions:    decisions,
		participants: participants,
		adapter:      adapter,
	}
	adapter.OnStageIntents = func(context.Context, uint64, uint64, hlc.Timestamp, hlc.Timestamp, []distributedtxn.WriteIntent) error {
		h.stageCalls.Add(1)
		return nil
	}
	adapter.OnResolveIntent = func(context.Context, uint64, uint64, hlc.Timestamp, bool) error {
		h.resolveHits.Add(1)
		return nil
	}
	adapter.OnCommitSingleGroup = func(context.Context, uint64, uint64, hlc.Timestamp, hlc.Timestamp, [][]byte, []distributedtxn.WriteIntent) error {
		h.singleHits.Add(1)
		return nil
	}

	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        clock,
		Decisions:    decisions,
		Participants: adapter,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	h.coord = coord

	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	server, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor: executor,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return authority, nil
			},
			DistributedTxn: coord,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })
	h.server = server

	// Discover keys that deterministically route to the "left" and "right" shards.
	dtx, err := executor.BeginDistributedTxInto(context.Background(), coord, driver.TxOptions{ReadOnly: true}, new(DistributedTxWorkspace))
	if err != nil {
		t.Fatalf("BeginDistributedTx: %v", err)
	}
	snap := executor.catalog.Current()
	var leftKeys, rightKeys []string
	for i := 0; i < 200 && (len(leftKeys) < 2 || len(rightKeys) < 2); i++ {
		k := fmt.Sprintf("k%03d", i)
		gid, shard, routeErr := dtx.routeTableScalar(snap, "messages", distribution.NewString(k))
		if routeErr != nil {
			t.Fatalf("routeTableScalar(%s): %v", k, routeErr)
		}
		if shard == "left" && len(leftKeys) < 2 {
			leftKeys = append(leftKeys, k)
			h.leftGroup = gid
		} else if shard == "right" && len(rightKeys) < 2 {
			rightKeys = append(rightKeys, k)
			h.rightGroup = gid
		}
	}
	_ = dtx.Rollback(context.Background())
	if len(leftKeys) < 2 || len(rightKeys) < 2 || h.leftGroup == h.rightGroup {
		t.Fatalf("failed to find distinct left/right shard keys: left=%v(%d) right=%v(%d)",
			leftKeys, h.leftGroup, rightKeys, h.rightGroup)
	}
	h.leftKey, h.leftKey2 = leftKeys[0], leftKeys[1]
	h.rightKey, h.rightKey2 = rightKeys[0], rightKeys[1]
	return h
}

func (h *distributedPGWireTestHarness) resetCounters() {
	h.stageCalls.Store(0)
	h.resolveHits.Store(0)
	h.singleHits.Store(0)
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

func TestDistributedPGWireAtomicMultiShardCommitAndConcurrentReadCut(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	writer := openSQLDiagnosticWireSession(t, h.server)
	reader1 := openSQLDiagnosticWireSession(t, h.server)
	reader2 := openSQLDiagnosticWireSession(t, h.server)

	// Seed one initial row on shard "left" via autocommit.
	wireRequireOK(t, writer.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'I')
	h.resetCounters()

	// Start concurrent reader1 BEFORE writer commits (pins an older HLC ReadCut).
	wireRequireOK(t, reader1.query(t, `BEGIN ISOLATION LEVEL REPEATABLE READ`), 'T')

	// Writer starts interactive multi-shard transaction: UPDATE shardA + INSERT shardB.
	wireRequireOK(t, writer.query(t, `BEGIN`), 'T')
	wireRequireOK(t, writer.query(t, fmt.Sprintf(`UPDATE messages SET n = n + 5 WHERE id = '%s'`, h.leftKey)), 'T')
	wireRequireOK(t, writer.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 200)`, h.rightKey)), 'T')

	// Writer observes read-your-own-writes across both shards before COMMIT.
	ownRows := wireRows(t, writer.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(ownRows) != 2 {
		t.Fatalf("writer read-your-own-writes = %v, want 2 rows", ownRows)
	}

	// Concurrent reader1 sees only the pre-commit snapshot (neither update nor insert).
	beforeRows := wireRows(t, reader1.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(beforeRows) != 1 || beforeRows[0][0] != strconv.Quote(h.leftKey) || beforeRows[0][1] != "10" {
		t.Fatalf("reader1 before commit = %v, want [[%q 10]]", beforeRows, h.leftKey)
	}

	// Writer commits atomically via 2PC across both shards.
	wireRequireOK(t, writer.query(t, `COMMIT`), 'I')
	if h.singleHits.Load() != 0 {
		t.Fatalf("multi-shard commit took 1PC fast path: singleHits=%d", h.singleHits.Load())
	}
	if h.stageCalls.Load() < 2 || h.resolveHits.Load() < 2 {
		t.Fatalf("expected 2PC across 2 shards: stageCalls=%d resolveHits=%d", h.stageCalls.Load(), h.resolveHits.Load())
	}
	if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatalf("leaked intents after commit: left=%d right=%d",
			h.participants.PendingIntentCount(h.leftGroup), h.participants.PendingIntentCount(h.rightGroup))
	}

	// Reader1 (pinned at its pre-commit ReadCut) STILL sees the consistent pre-commit snapshot.
	afterRowsR1 := wireRows(t, reader1.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(afterRowsR1) != 1 || afterRowsR1[0][0] != strconv.Quote(h.leftKey) || afterRowsR1[0][1] != "10" {
		t.Fatalf("reader1 after commit = %v, want [[%q 10]]", afterRowsR1, h.leftKey)
	}
	wireRequireOK(t, reader1.query(t, `COMMIT`), 'I')

	// New reader2 sees BOTH shardA update and shardB insert atomically.
	afterRowsR2 := wireRows(t, reader2.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(afterRowsR2) != 2 {
		t.Fatalf("reader2 after commit = %v, want 2 rows", afterRowsR2)
	}
	gotByID := map[string]string{
		afterRowsR2[0][0]: afterRowsR2[0][1],
		afterRowsR2[1][0]: afterRowsR2[1][1],
	}
	if gotByID[strconv.Quote(h.leftKey)] != "15" || gotByID[strconv.Quote(h.rightKey)] != "200" {
		t.Fatalf("reader2 values = %v, want {%q:15, %q:200}", gotByID, h.leftKey, h.rightKey)
	}
}

func TestDistributedPGWireSingleShard1PCFastPath(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)
	h.resetCounters()

	wireRequireOK(t, client.query(t, `START TRANSACTION`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey)), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`UPDATE messages SET n = 42 WHERE id = '%s'`, h.leftKey)), 'T')
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	if h.singleHits.Load() != 1 || h.stageCalls.Load() != 0 {
		t.Fatalf("expected 1PC fast path: singleHits=%d stageCalls=%d", h.singleHits.Load(), h.stageCalls.Load())
	}
	rows := wireRows(t, client.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey)))
	if len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) || rows[0][1] != "42" {
		t.Fatalf("persisted row = %v, want [[%q 42]]", rows, h.leftKey)
	}
}

func TestDistributedPGWireSavepointRollbackToAndRelease(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'T')
	wireRequireOK(t, client.query(t, `SAVEPOINT s1`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 20)`, h.rightKey)), 'T')

	// Both rows visible before ROLLBACK TO s1.
	if rows := wireRows(t, client.query(t, `SELECT id FROM messages ORDER BY id`)); len(rows) != 2 {
		t.Fatalf("rows before ROLLBACK TO = %v, want 2", rows)
	}

	// ROLLBACK TO s1 discards shardB insert while preserving shardA insert.
	wireRequireOK(t, client.query(t, `ROLLBACK TO SAVEPOINT s1`), 'T')
	if rows := wireRows(t, client.query(t, `SELECT id FROM messages ORDER BY id`)); len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) {
		t.Fatalf("rows after ROLLBACK TO = %v, want [[%q]]", rows, h.leftKey)
	}

	// Nested savepoint + RELEASE keeps the write.
	wireRequireOK(t, client.query(t, `SAVEPOINT s2`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 30)`, h.leftKey2)), 'T')
	wireRequireOK(t, client.query(t, `RELEASE SAVEPOINT s2`), 'T')
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	// Verify final committed state: leftKey + leftKey2 persisted, rightKey discarded.
	finalRows := wireRows(t, client.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(finalRows) != 2 {
		t.Fatalf("final rows = %v, want 2 (leftKey and leftKey2 only)", finalRows)
	}
	got := map[string]string{finalRows[0][0]: finalRows[0][1], finalRows[1][0]: finalRows[1][1]}
	if got[strconv.Quote(h.leftKey)] != "10" || got[strconv.Quote(h.leftKey2)] != "30" {
		t.Fatalf("final rows = %v, want %q=10 and %q=30", got, h.leftKey, h.leftKey2)
	}
	if _, leaked := got[strconv.Quote(h.rightKey)]; leaked {
		t.Fatalf("rolled-back savepoint write %s leaked into committed state", h.rightKey)
	}
}

func TestDistributedPGWireRollbackLeavesAllShardsClean(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 11)`, h.leftKey)), 'T')
	wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 22)`, h.rightKey)), 'T')
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')

	rows := wireRows(t, client.query(t, `SELECT id FROM messages ORDER BY id`))
	if len(rows) != 0 {
		t.Fatalf("rows after ROLLBACK = %v, want empty", rows)
	}
	if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatalf("leaked intents after ROLLBACK")
	}
}

func TestDistributedPGWireConflictAndParticipantFailureSQLSTATE(t *testing.T) {
	t.Run("SerializableWriteSkewConflictReturns40001", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		t1 := openSQLDiagnosticWireSession(t, h.server)
		t2 := openSQLDiagnosticWireSession(t, h.server)
		verifier := openSQLDiagnosticWireSession(t, h.server)

		wireRequireOK(t, verifier.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey)), 'I')
		wireRequireOK(t, verifier.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.rightKey)), 'I')

		wireRequireOK(t, t1.query(t, `BEGIN ISOLATION LEVEL SERIALIZABLE`), 'T')
		wireRequireOK(t, t2.query(t, `BEGIN ISOLATION LEVEL SERIALIZABLE`), 'T')

		// Classic cross-shard write-skew: T1 reads left & writes right; T2 reads right & writes left.
		_ = wireRows(t, t1.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey)))
		_ = wireRows(t, t2.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.rightKey)))
		wireRequireOK(t, t1.query(t, fmt.Sprintf(`UPDATE messages SET n = 99 WHERE id = '%s'`, h.rightKey)), 'T')
		wireRequireOK(t, t2.query(t, fmt.Sprintf(`UPDATE messages SET n = 88 WHERE id = '%s'`, h.leftKey)), 'T')

		// T1 commits first.
		wireRequireOK(t, t1.query(t, `COMMIT`), 'I')

		// T2 must fail with SQLSTATE 40001 (serialization_failure) and leave zero leaked intents.
		conflictMsg := t2.query(t, `COMMIT`)
		if state := wireErrorSQLState(t, conflictMsg); state != "40001" {
			t.Fatalf("T2 COMMIT SQLSTATE = %q, want 40001", state)
		}
		if got := wireReadyStatus(t, conflictMsg); got != 'I' {
			t.Fatalf("T2 ReadyForQuery after aborted COMMIT = %q, want 'I'", got)
		}
		if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
			t.Fatalf("leaked intents after 40001 abort")
		}

		// Verify T1 persisted and T2 was completely aborted.
		rows := wireRows(t, verifier.query(t, `SELECT id, n FROM messages ORDER BY id`))
		got := map[string]string{rows[0][0]: rows[0][1], rows[1][0]: rows[1][1]}
		if got[strconv.Quote(h.leftKey)] != "1" || got[strconv.Quote(h.rightKey)] != "99" {
			t.Fatalf("post-conflict state = %v, want {%q:1, %q:99}", got, h.leftKey, h.rightKey)
		}
	})

	t.Run("InTransactionConflictEntersFailedStateUntilRollbackOrRollbackTo", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		client := openSQLDiagnosticWireSession(t, h.server)

		var failRight atomic.Bool
		h.adapter.OnReadMVCC = func(_ context.Context, groupID uint64, _ []byte, _ hlc.ReadCut, _ uint64) error {
			if failRight.Load() && groupID == h.rightGroup {
				return distributedtxn.ErrWriteConflict
			}
			return nil
		}

		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'T')
		wireRequireOK(t, client.query(t, `SAVEPOINT s1`), 'T')

		// Trigger write conflict on shard "right" inside the transaction.
		failRight.Store(true)
		errMsg := client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 20)`, h.rightKey))
		if state := wireErrorSQLState(t, errMsg); state != "40001" {
			t.Fatalf("conflict SQLSTATE = %q, want 40001", state)
		}
		if got := wireReadyStatus(t, errMsg); got != 'E' {
			t.Fatalf("ReadyForQuery after in-tx conflict = %q, want 'E'", got)
		}

		// Any command while in failed transaction state returns 25P02 and stays 'E'.
		inFailed := client.query(t, `SELECT 1`)
		if state := wireErrorSQLState(t, inFailed); state != "25P02" {
			t.Fatalf("in-failed SQLSTATE = %q, want 25P02", state)
		}
		if got := wireReadyStatus(t, inFailed); got != 'E' {
			t.Fatalf("ReadyForQuery while failed = %q, want 'E'", got)
		}

		// ROLLBACK TO s1 recovers 'E' -> 'T'.
		wireRequireOK(t, client.query(t, `ROLLBACK TO s1`), 'T')

		// Trigger conflict again -> 'E', then ROLLBACK -> 'I', leaving both shards clean.
		errMsg2 := client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 20)`, h.rightKey))
		if state := wireErrorSQLState(t, errMsg2); state != "40001" {
			t.Fatalf("second conflict SQLSTATE = %q, want 40001", state)
		}
		if got := wireReadyStatus(t, errMsg2); got != 'E' {
			t.Fatalf("ReadyForQuery after second conflict = %q, want 'E'", got)
		}
		wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')

		failRight.Store(false)
		if rows := wireRows(t, client.query(t, `SELECT id FROM messages ORDER BY id`)); len(rows) != 0 {
			t.Fatalf("rows after failed-tx ROLLBACK = %v, want empty", rows)
		}
	})

	t.Run("RouteDrainDuringPrepare", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		client := openSQLDiagnosticWireSession(t, h.server)
		drain := &ReplicatedRefusalError{Code: shardservice.ReplicatedRefusalRouteGateDraining}
		h.adapter.OnStageIntents = func(_ context.Context, groupID uint64, _ uint64, _, _ hlc.Timestamp, _ []distributedtxn.WriteIntent) error {
			if groupID == h.rightGroup {
				return drain
			}
			return nil
		}
		wireRequireOK(t, client.query(t, "BEGIN"), 'T')
		for _, k := range []string{h.leftKey, h.rightKey} {
			wireRequireOK(t, client.query(t, fmt.Sprintf("INSERT INTO messages (id, n) VALUES ('%s', 1)", k)), 'T')
		}
		if state := wireErrorSQLState(t, client.query(t, "COMMIT")); state != "40001" {
			t.Fatalf("drained COMMIT SQLSTATE = %q, want 40001", state)
		}
		if rows := wireRows(t, client.query(t, "SELECT id FROM messages ORDER BY id")); len(rows) != 0 {
			t.Fatalf("drain leaked writes: %v", rows)
		}
		unknown := wrapDistributedTxError(errors.Join(distributedtxn.ErrCommitOutcomeUnknown, drain))
		if errors.Is(unknown, driver.ErrTransactionConflict) || !errors.Is(unknown, distributedtxn.ErrCommitOutcomeUnknown) {
			t.Fatalf("ambiguous outcome became retryable: %v", unknown)
		}
	})

	t.Run("ParticipantFailureDuring2PCStageAbortsAllShardsAtomically", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		client := openSQLDiagnosticWireSession(t, h.server)

		errInjected := errors.New("shard right unavailable")
		h.adapter.OnStageIntents = func(_ context.Context, groupID uint64, _ uint64, _, _ hlc.Timestamp, _ []distributedtxn.WriteIntent) error {
			if groupID == h.rightGroup {
				return errInjected
			}
			return nil
		}

		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 100)`, h.leftKey)), 'T')
		wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 200)`, h.rightKey)), 'T')

		commitMsg := client.query(t, `COMMIT`)
		if len(commitMsg['E']) == 0 {
			t.Fatal("expected COMMIT error on participant failure")
		}
		if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
			t.Fatalf("leaked intents after 2PC participant failure: left=%d right=%d",
				h.participants.PendingIntentCount(h.leftGroup), h.participants.PendingIntentCount(h.rightGroup))
		}
		if rows := wireRows(t, client.query(t, `SELECT id FROM messages ORDER BY id`)); len(rows) != 0 {
			t.Fatalf("partial commit leaked rows = %v, want empty", rows)
		}
	})
}

func TestDistributedPGWireConcurrentMultiShardStress(t *testing.T) {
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
		wg        sync.WaitGroup
		committed atomic.Int64
		conflicts atomic.Int64
	)

	// Writers transfer 10 between leftKey (shardA) and rightKey (shardB) atomically.
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sess := openSQLDiagnosticWireSession(t, h.server)
			for i := 0; i < iters; i++ {
				if msg := sess.query(t, `BEGIN ISOLATION LEVEL SERIALIZABLE`); len(msg['E']) != 0 {
					t.Errorf("writer %d BEGIN failed: %q", id, msg['E'])
					return
				}
				delta := 10
				if (id+i)%2 == 1 {
					delta = -10
				}
				u1 := sess.query(t, fmt.Sprintf(`UPDATE messages SET n = n + (%d) WHERE id = '%s'`, delta, h.leftKey))
				if len(u1['E']) != 0 {
					_ = sess.query(t, `ROLLBACK`)
					conflicts.Add(1)
					continue
				}
				u2 := sess.query(t, fmt.Sprintf(`UPDATE messages SET n = n - (%d) WHERE id = '%s'`, delta, h.rightKey))
				if len(u2['E']) != 0 {
					_ = sess.query(t, `ROLLBACK`)
					conflicts.Add(1)
					continue
				}
				cm := sess.query(t, `COMMIT`)
				if len(cm['E']) != 0 {
					if state := wireErrorSQLState(t, cm); state != "40001" {
						t.Errorf("writer %d unexpected COMMIT SQLSTATE %s", id, state)
					}
					conflicts.Add(1)
					continue
				}
				committed.Add(1)
			}
		}(w)
	}

	// Concurrent readers must ALWAYS observe left.n + right.n == 1000 at their ReadCut!
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sess := openSQLDiagnosticWireSession(t, h.server)
			for i := 0; i < iters*2; i++ {
				if msg := sess.query(t, `BEGIN ISOLATION LEVEL REPEATABLE READ`); len(msg['E']) != 0 {
					t.Errorf("reader %d BEGIN failed: %q", id, msg['E'])
					return
				}
				q := sess.query(t, `SELECT id, n FROM messages ORDER BY id`)
				if len(q['E']) != 0 {
					_ = sess.query(t, `ROLLBACK`)
					continue
				}
				rows := wireRows(t, q)
				if len(rows) != 2 {
					t.Errorf("reader %d observed %d rows, want 2: %v", id, len(rows), rows)
					_ = sess.query(t, `ROLLBACK`)
					return
				}
				v0, _ := strconv.Atoi(rows[0][1])
				v1, _ := strconv.Atoi(rows[1][1])
				if v0+v1 != 1000 {
					t.Errorf("reader %d observed broken cross-shard sum invariant: %d + %d = %d (want 1000)",
						id, v0, v1, v0+v1)
				}
				_ = sess.query(t, `COMMIT`)
			}
		}(r)
	}

	wg.Wait()
	if committed.Load() == 0 {
		t.Fatalf("expected at least 1 committed transfer, got 0 (conflicts=%d)", conflicts.Load())
	}
	if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatalf("leaked intents after concurrent stress")
	}

	finalRows := wireRows(t, seeder.query(t, `SELECT id, n FROM messages ORDER BY id`))
	v0, _ := strconv.Atoi(finalRows[0][1])
	v1, _ := strconv.Atoi(finalRows[1][1])
	if v0+v1 != 1000 {
		t.Fatalf("final cross-shard sum = %d + %d = %d, want 1000", v0, v1, v0+v1)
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
		t.Fatalf("INSERT RETURNING left = %v, want [[%q 10]]", rows, h.leftKey)
	}

	insRight := client.extendedQuery(t, `INSERT INTO messages (id, n) VALUES ($1, $2) RETURNING id, n`, h.rightKey, "20")
	wireRequireOK(t, insRight, 'T')
	if rows := wireRows(t, insRight); len(rows) != 1 || rows[0][0] != strconv.Quote(h.rightKey) || rows[0][1] != "20" {
		t.Fatalf("INSERT RETURNING right = %v, want [[%q 20]]", rows, h.rightKey)
	}

	updLeft := client.extendedQuery(t, `UPDATE messages SET n = n + $1 WHERE id = $2 RETURNING id, n`, "5", h.leftKey)
	wireRequireOK(t, updLeft, 'T')
	if rows := wireRows(t, updLeft); len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) || rows[0][1] != "15" {
		t.Fatalf("UPDATE RETURNING left = %v, want [[%q 15]]", rows, h.leftKey)
	}

	selLeft := client.extendedQuery(t, `SELECT id, n FROM messages WHERE id = $1`, h.leftKey)
	wireRequireOK(t, selLeft, 'T')
	if rows := wireRows(t, selLeft); len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) || rows[0][1] != "15" {
		t.Fatalf("SELECT param left = %v, want [[%q 15]]", rows, h.leftKey)
	}

	delRight := client.extendedQuery(t, `DELETE FROM messages WHERE id = $1 RETURNING id, n`, h.rightKey)
	wireRequireOK(t, delRight, 'T')
	if rows := wireRows(t, delRight); len(rows) != 1 || rows[0][0] != strconv.Quote(h.rightKey) || rows[0][1] != "20" {
		t.Fatalf("DELETE RETURNING right = %v, want [[%q 20]]", rows, h.rightKey)
	}

	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	finalRows := wireRows(t, client.query(t, `SELECT id, n FROM messages ORDER BY id`))
	if len(finalRows) != 1 || finalRows[0][0] != strconv.Quote(h.leftKey) || finalRows[0][1] != "15" {
		t.Fatalf("final rows after extended query tx = %v, want [[%q 15]]", finalRows, h.leftKey)
	}
}

func TestDistributedPGWireEdgeCases(t *testing.T) {
	t.Run("OnConflictDoUpdateStagedCleanly", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		client := openSQLDiagnosticWireSession(t, h.server)

		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10) ON CONFLICT (id) DO UPDATE SET n = 20`, h.leftKey)), 'T')
		wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10) ON CONFLICT (id) DO UPDATE SET n = 20`, h.leftKey)), 'T')
		rows := wireRows(t, client.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey)))
		if len(rows) != 1 || rows[0][1] != "20" {
			t.Fatalf("ON CONFLICT DO UPDATE RYOW rows = %v, want [[%q 20]]", rows, h.leftKey)
		}
		wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
		after := wireRows(t, client.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey)))
		if len(after) != 0 {
			t.Fatalf("rolled back ON CONFLICT DO UPDATE leaked rows: %v", after)
		}
	})

	t.Run("StatementAtomicityOnMultiRowInsertFailure", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		ctx := context.Background()
		dtx, err := h.executor.BeginDistributedTx(ctx, h.coord, driver.TxOptions{})
		if err != nil {
			t.Fatalf("BeginDistributedTx: %v", err)
		}
		defer func() { _ = dtx.Rollback(ctx) }()

		// Seed leftKey first.
		if _, err := dtx.ExecSQL(ctx, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey), nil); err != nil {
			t.Fatalf("seed leftKey: %v", err)
		}
		// Multi-row insert: rightKey succeeds, leftKey fails duplicate PK.
		_, err = dtx.ExecSQL(ctx, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 2), ('%s', 3)`, h.rightKey, h.leftKey), nil)
		if !errors.Is(err, driver.ErrDuplicatePrimaryKey) {
			t.Fatalf("multi-row duplicate insert err = %v, want ErrDuplicatePrimaryKey", err)
		}
		// rightKey must NOT have been leaked into the staged transaction!
		_, found, readErr := dtx.Txn().Read(ctx, h.rightGroup, EncodeDistributedKey("messages", h.rightKey))
		if readErr != nil {
			t.Fatalf("Read rightKey: %v", readErr)
		}
		if found {
			t.Fatalf("failed multi-row INSERT leaked rightKey into staged transaction")
		}
	})

	t.Run("ReadOnlyTxRejectsWritesAndCommitInFailedStateRollsBack", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		client := openSQLDiagnosticWireSession(t, h.server)

		wireRequireOK(t, client.query(t, `BEGIN READ ONLY`), 'T')
		errMsg := client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey))
		if state := wireErrorSQLState(t, errMsg); state != "25006" {
			t.Fatalf("READ ONLY write SQLSTATE = %q, want 25006", state)
		}
		if got := wireReadyStatus(t, errMsg); got != 'E' {
			t.Fatalf("ReadyForQuery = %q, want 'E'", got)
		}
		// PostgreSQL treats COMMIT in aborted tx as ROLLBACK returning 'I'.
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
		wireRequireOK(t, client.query(t, `SAVEPOINT s1`), 'T') // shadows outer s1
		wireRequireOK(t, client.query(t, fmt.Sprintf(`DELETE FROM messages WHERE id = '%s'`, h.leftKey)), 'T')

		// leftKey is deleted in current txn view.
		if rows := wireRows(t, client.query(t, fmt.Sprintf(`SELECT id FROM messages WHERE id = '%s'`, h.leftKey))); len(rows) != 0 {
			t.Fatalf("deleted row still visible: %v", rows)
		}

		// ROLLBACK TO s1 rolls back only to inner s1: leftKey resurrected, rightKey preserved.
		wireRequireOK(t, client.query(t, `ROLLBACK TO s1`), 'T')
		rows := wireRows(t, client.query(t, `SELECT id, n FROM messages ORDER BY id`))
		if len(rows) != 2 {
			t.Fatalf("after inner ROLLBACK TO s1 = %v, want 2 rows", rows)
		}

		// RELEASE s1 destroys inner s1, exposing outer s1.
		wireRequireOK(t, client.query(t, `RELEASE SAVEPOINT s1`), 'T')
		// ROLLBACK TO s1 now rolls back to outer s1, discarding rightKey!
		wireRequireOK(t, client.query(t, `ROLLBACK TO s1`), 'T')
		rows = wireRows(t, client.query(t, `SELECT id, n FROM messages ORDER BY id`))
		if len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) || rows[0][1] != "100" {
			t.Fatalf("after outer ROLLBACK TO s1 = %v, want [[%q 100]]", rows, h.leftKey)
		}
		wireRequireOK(t, client.query(t, `COMMIT`), 'I')
	})

	t.Run("MultiShardUpdateAndDeleteWithoutWhere", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		client := openSQLDiagnosticWireSession(t, h.server)

		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10), ('%s', 20)`, h.leftKey, h.rightKey)), 'T')
		wireRequireOK(t, client.query(t, `UPDATE messages SET n = n + 1`), 'T')
		wireRequireOK(t, client.query(t, `COMMIT`), 'I')

		rows := wireRows(t, client.query(t, `SELECT id, n FROM messages ORDER BY id`))
		if len(rows) != 2 {
			t.Fatalf("after multi-shard UPDATE = %v, want 2 rows", rows)
		}
		got := map[string]string{rows[0][0]: rows[0][1], rows[1][0]: rows[1][1]}
		if got[strconv.Quote(h.leftKey)] != "11" || got[strconv.Quote(h.rightKey)] != "21" {
			t.Fatalf("after multi-shard UPDATE = %v, want 11 and 21", got)
		}

		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		wireRequireOK(t, client.query(t, `DELETE FROM messages WHERE n > 15`), 'T')
		wireRequireOK(t, client.query(t, `COMMIT`), 'I')

		rows = wireRows(t, client.query(t, `SELECT id, n FROM messages ORDER BY id`))
		if len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) || rows[0][1] != "11" {
			t.Fatalf("after multi-shard DELETE = %v, want [[%q 11]]", rows, h.leftKey)
		}
	})

	t.Run("PointPredicateWithSubqueryReadsAllRowsNeededBySubquery", func(t *testing.T) {
		h := newDistributedPGWireTestHarness(t)
		client := openSQLDiagnosticWireSession(t, h.server)

		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		wireRequireOK(t, client.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10), ('%s', 20)`, h.leftKey, h.rightKey)), 'T')

		// Point predicate on leftKey combined with EXISTS referencing rightKey (n = 20).
		// Must NOT bypass scanTable for the subquery!
		rows := wireRows(t, client.query(t, fmt.Sprintf(
			`SELECT id, n FROM messages WHERE id = '%s' AND EXISTS (SELECT 1 FROM messages WHERE n = 20)`,
			h.leftKey,
		)))
		if len(rows) != 1 || rows[0][0] != strconv.Quote(h.leftKey) || rows[0][1] != "10" {
			t.Fatalf("point predicate + EXISTS subquery = %v, want [[%q 10]]", rows, h.leftKey)
		}
		wireRequireOK(t, client.query(t, `COMMIT`), 'I')
	})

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
	clock := hlc.NewClock(nil, 0)
	decisions := distributedtxn.NewMemoryDecisionStore()
	participants := distributedtxn.NewMemoryParticipantStore()
	adapter := NewShardParticipantAdapter(participants)

	var (
		directWrites atomic.Int64
		readMVCCHits atomic.Int64
		stageCalls   atomic.Int64
		singleHits   atomic.Int64
	)
	adapter.OnReadMVCC = func(context.Context, uint64, []byte, hlc.ReadCut, uint64) error {
		readMVCCHits.Add(1)
		return nil
	}
	adapter.OnStageIntents = func(context.Context, uint64, uint64, hlc.Timestamp, hlc.Timestamp, []distributedtxn.WriteIntent) error {
		stageCalls.Add(1)
		return nil
	}
	adapter.OnCommitSingleGroup = func(context.Context, uint64, uint64, hlc.Timestamp, hlc.Timestamp, [][]byte, []distributedtxn.WriteIntent) error {
		singleHits.Add(1)
		return nil
	}

	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        clock,
		Decisions:    decisions,
		Participants: adapter,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}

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
				// Count rows in VALUES (...) to mirror direct RF3 batch write completion.
				rows := int64(strings.Count(q.SQL, "),(") + 1)
				return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: rows}, nil
			},
			DistributedTxn: coord,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })

	client := openSQLDiagnosticWireSession(t, server)
	begunBefore := coord.BegunTxnCount()

	// 1. Pipeline 16 extended-protocol autocommit INSERT batches of 64 rows each,
	// each with its own Sync, matching rf3-sqlbench seedPipelined.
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
			wireParseFrame("", sb.String()),
			wireBindFrame("", ""),
			wireDescribePortalFrame(""),
			wireExecuteFrame("", 0),
			wireSyncFrame(),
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
	if got := coord.BegunTxnCount() - begunBefore; got != 0 {
		t.Fatalf("pipelined autocommit INSERTs opened %d distributed txns, want 0", got)
	}
	if readMVCCHits.Load() != 0 || stageCalls.Load() != 0 || singleHits.Load() != 0 {
		t.Fatalf("pipelined autocommit INSERTs touched distributed participants: read=%d stage=%d single=%d",
			readMVCCHits.Load(), stageCalls.Load(), singleHits.Load())
	}

	// 2. Idle autocommit point SELECT (simple + extended) must NOT open a distributed txn.
	wireRequireOK(t, client.query(t, `SELECT id, n FROM messages WHERE id = 'pipe-000001'`), 'I')
	typedProtocolPipeline(client.conn,
		wireParseFrame("", `SELECT id, n FROM messages WHERE id = 'pipe-000002'`),
		wireBindFrame("", ""),
		wireDescribePortalFrame(""),
		wireExecuteFrame("", 0),
		wireSyncFrame(),
	)
	wireRequireOK(t, sqlDiagnosticProtocolMessages(t, client.conn, client.reader), 'I')

	if got := coord.BegunTxnCount() - begunBefore; got != 0 {
		t.Fatalf("idle autocommit point SELECTs opened %d distributed txns, want 0", got)
	}
	if readMVCCHits.Load() != 0 {
		t.Fatalf("idle autocommit point SELECTs called ReadMVCC %d times, want 0", readMVCCHits.Load())
	}

	// 3. Named statement parsed while idle, then executed inside an explicit BEGIN..COMMIT
	// MUST execute inside the distributed transaction (not the direct pipeline), and once
	// COMMIT returns to idle, executing the same named statement uses the direct path again.
	typedProtocolPipeline(client.conn,
		wireParseFrame("ins_one", `INSERT INTO messages (id, n) VALUES ('tx-named-1', 7)`),
		wireSyncFrame(),
	)
	wireRequireOK(t, sqlDiagnosticProtocolMessages(t, client.conn, client.reader), 'I')

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	writesBeforeTx := directWrites.Load()
	typedProtocolPipeline(client.conn,
		wireBindFrame("", "ins_one"),
		wireExecuteFrame("", 0),
		wireSyncFrame(),
	)
	wireRequireOK(t, sqlDiagnosticProtocolMessages(t, client.conn, client.reader), 'T')
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	if got := coord.BegunTxnCount() - begunBefore; got != 1 {
		t.Fatalf("explicit BEGIN..COMMIT opened %d distributed txns, want 1", got)
	}
	if directWrites.Load() != writesBeforeTx {
		t.Fatalf("explicit tx write bypassed distributed txn onto direct Write path")
	}
	if singleHits.Load() != 1 {
		t.Fatalf("explicit single-shard tx singleHits = %d, want 1", singleHits.Load())
	}

	// Executing the same named statement back in idle mode returns to the direct path.
	begunAfterTx := coord.BegunTxnCount()
	typedProtocolPipeline(client.conn,
		wireBindFrame("", "ins_one"),
		wireExecuteFrame("", 0),
		wireSyncFrame(),
	)
	wireRequireOK(t, sqlDiagnosticProtocolMessages(t, client.conn, client.reader), 'I')
	if directWrites.Load() != writesBeforeTx+1 {
		t.Fatalf("idle named statement after COMMIT did not use direct Write path")
	}
	if coord.BegunTxnCount() != begunAfterTx {
		t.Fatalf("idle named statement after COMMIT opened a distributed txn")
	}

	// 4. Pipelined autocommit INSERT+Sync immediately followed by Describe(Statement)
	// on a previously prepared SELECT and Close(Statement) must preserve strict
	// wire-message ordering (no CloseComplete or ParameterDescription ahead of
	// the earlier pipelined INSERT's ReadyForQuery).
	typedProtocolPipeline(client.conn,
		wireParseFrame("sel_one", `SELECT id, n FROM messages WHERE id = 'pipe-000001'`),
		wireSyncFrame(),
	)
	wireRequireOK(t, sqlDiagnosticProtocolMessages(t, client.conn, client.reader), 'I')

	typedProtocolPipeline(client.conn,
		wireBindFrame("", "ins_one"),
		wireExecuteFrame("", 0),
		wireSyncFrame(),
		wireDescribeStatementFrame("sel_one"),
		wireCloseStatementFrame("ins_one"),
		wireSyncFrame(),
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

	// 5. Single-Sync extended-protocol batch: BEGIN + INSERT + COMMIT must execute
	// inside the distributed transaction and not on the direct Write path.
	writesBeforeBatchTx := directWrites.Load()
	begunBeforeBatchTx := coord.BegunTxnCount()
	singleBeforeBatchTx := singleHits.Load()
	typedProtocolPipeline(client.conn,
		wireParseFrame("", `BEGIN`),
		wireBindFrame("", ""),
		wireExecuteFrame("", 0),
		wireParseFrame("", `INSERT INTO messages (id, n) VALUES ('tx-ext-batch-1', 11)`),
		wireBindFrame("", ""),
		wireExecuteFrame("", 0),
		wireParseFrame("", `COMMIT`),
		wireBindFrame("", ""),
		wireExecuteFrame("", 0),
		wireSyncFrame(),
	)
	batchTxMsgs := sqlDiagnosticProtocolMessages(t, client.conn, client.reader)
	wireRequireOK(t, batchTxMsgs, 'I')
	if directWrites.Load() != writesBeforeBatchTx {
		t.Fatalf("extended BEGIN..INSERT..COMMIT batch bypassed distributed txn onto direct Write path")
	}
	if coord.BegunTxnCount() != begunBeforeBatchTx+1 {
		t.Fatalf("extended BEGIN..INSERT..COMMIT batch BegunTxnCount delta = %d, want 1",
			coord.BegunTxnCount()-begunBeforeBatchTx)
	}
	if singleHits.Load() != singleBeforeBatchTx+1 {
		t.Fatalf("extended BEGIN..INSERT..COMMIT batch singleHits delta = %d, want 1",
			singleHits.Load()-singleBeforeBatchTx)
	}
}

func TestDistributedPGWireExplicitTxInsert1024RowsAcrossShards(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)
	h.resetCounters()

	const totalRows = 1024
	var sb strings.Builder
	sb.WriteString("INSERT INTO messages (id, n) VALUES ")
	for i := 0; i < totalRows; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "('bulk-%05d',%d)", i, i)
	}

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	msgs := client.query(t, sb.String())
	wireRequireOK(t, msgs, 'T')
	if len(msgs['C']) != 1 || string(bytes.TrimSuffix(msgs['C'][0], []byte{0})) != "INSERT 0 1024" {
		t.Fatalf("CommandComplete = %q, want INSERT 0 1024", msgs['C'])
	}
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	if h.stageCalls.Load() < 2 || h.resolveHits.Load() < 2 {
		t.Fatalf("expected 2PC across both shards for 1024 rows: stageCalls=%d resolveHits=%d",
			h.stageCalls.Load(), h.resolveHits.Load())
	}
	if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatalf("leaked intents after 1024-row commit: left=%d right=%d",
			h.participants.PendingIntentCount(h.leftGroup), h.participants.PendingIntentCount(h.rightGroup))
	}

	// Verify explicit transactional COUNT(*) over all 1024 rows also succeeds within defaults.
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	countRows := wireRows(t, client.query(t, `SELECT COUNT(*) FROM messages`))
	if len(countRows) != 1 || len(countRows[0]) != 1 || countRows[0][0] != "1024" {
		t.Fatalf("SELECT COUNT(*) = %v, want [[1024]]", countRows)
	}
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')
}
