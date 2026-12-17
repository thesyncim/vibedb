package gateway

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

func newDistributedPGWireTimeoutHarness(
	t *testing.T,
	idleTimeout time.Duration,
	maxLifetime time.Duration,
	reapInterval time.Duration,
	pgOpts pgwire.Options,
) *distributedPGWireTestHarness {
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
		IdleTimeout:  idleTimeout,
		MaxLifetime:  maxLifetime,
		ReapInterval: reapInterval,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	reaperCtx, reaperCancel := context.WithCancel(context.Background())
	coord.StartReaper(reaperCtx)
	t.Cleanup(func() {
		reaperCancel()
		_ = coord.Close()
	})
	h.coord = coord

	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	if pgOpts.Auth == nil {
		pgOpts.Auth = pgwire.Trust()
	}
	if pgOpts.Database == "" {
		pgOpts.Database = "app"
	}
	server, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor: executor,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return authority, nil
			},
			DistributedTxn: coord,
		},
		pgOpts,
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })
	h.server = server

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
		t.Fatalf("failed to find distinct left/right shard keys")
	}
	h.leftKey, h.leftKey2 = leftKeys[0], leftKeys[1]
	h.rightKey, h.rightKey2 = rightKeys[0], rightKeys[1]
	return h
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, desc)
}

func TestDistributedPGWireCoordinatorIdleTimeoutReapsAndReturns25P03(t *testing.T) {
	cases := []struct {
		name           string
		followupSQL    string
		wantReadyAfter byte
		needsRollback  bool
	}{
		{"select_table", `SELECT id, n FROM messages`, 'E', true},
		{"select_local", `SELECT 1`, 'E', true},
		{"insert", `INSERT INTO messages (id, n) VALUES ('z999', 2)`, 'E', true},
		{"savepoint", `SAVEPOINT sp1`, 'E', true},
		{"commit", `COMMIT`, 'I', false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newDistributedPGWireTimeoutHarness(t, 60*time.Millisecond, 0, 10*time.Millisecond, pgwire.Options{})
			sessA := openSQLDiagnosticWireSession(t, h.server)
			sessB := openSQLDiagnosticWireSession(t, h.server)

			wireRequireOK(t, sessA.query(t, `SET application_name = 'outer_app'`), 'I')
			wireRequireOK(t, sessA.query(t, `BEGIN`), 'T')
			wireRequireOK(t, sessA.query(t, `SET LOCAL application_name = 'inner_app'`), 'T')
			wireRequireOK(t, sessA.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'T')

			if h.coord.ActiveTxnCount() != 1 {
				t.Fatalf("ActiveTxnCount = %d, want 1", h.coord.ActiveTxnCount())
			}
			// Simulate a staged intent on the participant for sessA's active txn so
			// we verify reap clears participant intents and unblocks concurrent writers.
			activeTxnID := h.coord.BegunTxnCount()
			stageTS := h.clock.Now()
			if err := h.participants.StageIntents(
				context.Background(), h.leftGroup, activeTxnID, stageTS, stageTS.Next(),
				[]distributedtxn.WriteIntent{{
					Op:    distributedtxn.WriteOpPut,
					Key:   EncodeDistributedKey("messages", h.leftKey),
					Value: []byte(fmt.Sprintf(`{"id":%q,"n":10}`, h.leftKey)),
				}},
			); err != nil {
				t.Fatalf("StageIntents: %v", err)
			}
			if h.participants.PendingIntentCount(h.leftGroup) != 1 {
				t.Fatalf("PendingIntentCount before reap = %d, want 1", h.participants.PendingIntentCount(h.leftGroup))
			}

			waitForCondition(t, 2*time.Second, "reaper to abort idle transaction and release intents", func() bool {
				return h.coord.ReapedCount() == 1 &&
					h.coord.ActiveTxnCount() == 0 &&
					h.participants.PendingIntentCount(h.leftGroup) == 0
			})

			// Concurrent writer immediately succeeds on the same key now that the intent is gone.
			wireRequireOK(t, sessB.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 77)`, h.leftKey)), 'I')

			// Next statement on sessA receives SQLSTATE 25P03 (idle_in_transaction_session_timeout).
			msgs := sessA.query(t, tc.followupSQL)
			fields := sqlDiagnosticErrorFields(t, msgs)
			if fields['C'] != "25P03" {
				t.Fatalf("%s SQLSTATE = %q (msg=%q), want 25P03", tc.followupSQL, fields['C'], fields['M'])
			}
			if gotReady := wireReadyStatus(t, msgs); gotReady != tc.wantReadyAfter {
				t.Fatalf("%s ReadyForQuery = %q, want %q", tc.followupSQL, gotReady, tc.wantReadyAfter)
			}
			if tc.needsRollback {
				wireRequireOK(t, sessA.query(t, `ROLLBACK`), 'I')
			}

			// Transaction-local SET must never leak after expiration/failure.
			appName := sqlDiagnosticSingleRow(t, sessA.query(t, `SHOW application_name`))
			if appName != "outer_app" {
				t.Fatalf("SHOW application_name after expiry = %q, want outer_app", appName)
			}

			// Session A remains usable and sees Session B's committed write.
			rows := wireRows(t, sessA.query(t, fmt.Sprintf(`SELECT n FROM messages WHERE id = '%s'`, h.leftKey)))
			if len(rows) != 1 || rows[0][0] != "77" {
				t.Fatalf("post-recovery SELECT = %v, want [[77]]", rows)
			}
		})
	}
}

func TestDistributedPGWireActiveTxnResetsIdleTimerUntilMaxLifetime(t *testing.T) {
	h := newDistributedPGWireTimeoutHarness(t, 80*time.Millisecond, 260*time.Millisecond, 10*time.Millisecond, pgwire.Options{})
	sess := openSQLDiagnosticWireSession(t, h.server)

	// Active transaction making progress every 25ms stays alive past IdleTimeout (80ms)
	// and commits cleanly before MaxLifetime (260ms).
	wireRequireOK(t, sess.query(t, `BEGIN`), 'T')
	wireRequireOK(t, sess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey)), 'T')
	for step := 0; step < 5; step++ {
		time.Sleep(25 * time.Millisecond)
		wireRequireOK(t, sess.query(t, fmt.Sprintf(`UPDATE messages SET n = %d WHERE id = '%s'`, step+2, h.leftKey)), 'T')
	}
	wireRequireOK(t, sess.query(t, `COMMIT`), 'I')
	if h.coord.ReapedCount() != 0 {
		t.Fatalf("active txn was spuriously reaped: ReapedCount = %d", h.coord.ReapedCount())
	}

	// Second transaction keeps making progress past MaxLifetime (260ms) -> MUST be reaped.
	wireRequireOK(t, sess.query(t, `BEGIN`), 'T')
	wireRequireOK(t, sess.query(t, fmt.Sprintf(`UPDATE messages SET n = 100 WHERE id = '%s'`, h.leftKey)), 'T')
	deadline := time.Now().Add(2 * time.Second)
	expiredSeen := false
	for time.Now().Before(deadline) {
		time.Sleep(30 * time.Millisecond)
		msgs := sess.query(t, fmt.Sprintf(`UPDATE messages SET n = 101 WHERE id = '%s'`, h.leftKey))
		if len(msgs['E']) > 0 {
			fields := sqlDiagnosticErrorFields(t, msgs)
			if fields['C'] != "25P03" {
				t.Fatalf("MaxLifetime error SQLSTATE = %q, want 25P03", fields['C'])
			}
			expiredSeen = true
			break
		}
	}
	if !expiredSeen {
		t.Fatal("active transaction was not reaped after exceeding MaxLifetime")
	}
	wireRequireOK(t, sess.query(t, `ROLLBACK`), 'I')
	if h.coord.ActiveTxnCount() != 0 || h.coord.ReapedCount() < 1 {
		t.Fatalf("post-MaxLifetime active=%d reaped=%d", h.coord.ActiveTxnCount(), h.coord.ReapedCount())
	}
}

func TestDistributedPGWireSessionIdleInTxTimeoutAbortsImmediately(t *testing.T) {
	// Coordinator reaper disabled so ONLY per-session idle_in_transaction_session_timeout acts.
	h := newDistributedPGWireTimeoutHarness(t, 0, 0, 0, pgwire.Options{})
	sess := openSQLDiagnosticWireSession(t, h.server)

	wireRequireOK(t, sess.query(t, `SET idle_in_transaction_session_timeout = '40ms'`), 'I')
	wireRequireOK(t, sess.query(t, `BEGIN`), 'T')
	wireRequireOK(t, sess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 55)`, h.leftKey)), 'T')
	if h.coord.ActiveTxnCount() != 1 {
		t.Fatalf("ActiveTxnCount = %d, want 1", h.coord.ActiveTxnCount())
	}

	// Do NOT read from the net.Pipe yet! Verify the open distributed transaction
	// is rolled back IMMEDIATELY upon timeout even while the client is stalled and
	// has not consumed the FATAL ErrorResponse.
	waitForCondition(t, 2*time.Second, "idle_in_transaction_session_timeout to release active txn", func() bool {
		return h.coord.ActiveTxnCount() == 0
	})

	// Now read the FATAL 25P03 ErrorResponse followed by EOF.
	_ = sess.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var head [5]byte
	if _, err := io.ReadFull(sess.reader, head[:]); err != nil {
		t.Fatalf("read FATAL header: %v", err)
	}
	if head[0] != 'E' {
		t.Fatalf("expected ErrorResponse 'E', got %q", head[0])
	}
	length := int(binary.BigEndian.Uint32(head[1:])) - 4
	body := make([]byte, length)
	if _, err := io.ReadFull(sess.reader, body); err != nil {
		t.Fatalf("read FATAL body: %v", err)
	}
	bodyStr := string(body)
	if !strings.Contains(bodyStr, "SFATAL") || !strings.Contains(bodyStr, "C25P03") {
		t.Fatalf("ErrorResponse = %q, want FATAL 25P03", bodyStr)
	}
	if _, err := sess.reader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("post-FATAL read = %v, want EOF", err)
	}
}

func TestDistributedPGWireStatementTimeoutCancelsReadWriteAndCommit(t *testing.T) {
	h := newDistributedPGWireTimeoutHarness(t, 0, 0, 0, pgwire.Options{})

	var blockRead atomic.Bool
	var blockStage atomic.Bool
	h.adapter.OnReadMVCC = func(ctx context.Context, _ uint64, _ []byte, _ hlc.ReadCut, _ uint64) error {
		if !blockRead.Load() {
			return nil
		}
		<-ctx.Done()
		return ctx.Err()
	}
	h.adapter.OnStageIntents = func(ctx context.Context, _ uint64, _ uint64, _, _ hlc.Timestamp, _ []distributedtxn.WriteIntent) error {
		h.stageCalls.Add(1)
		if !blockStage.Load() {
			return nil
		}
		<-ctx.Done()
		return ctx.Err()
	}

	sess := openSQLDiagnosticWireSession(t, h.server)
	wireRequireOK(t, sess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey)), 'I')
	wireRequireOK(t, sess.query(t, `SET statement_timeout = '40ms'`), 'I')

	// 1. Blocked distributed SELECT cancels with SQLSTATE 57014 and statement timeout message.
	blockRead.Store(true)
	start := time.Now()
	msgs := sess.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey))
	elapsed := time.Since(start)
	blockRead.Store(false)
	fields := sqlDiagnosticErrorFields(t, msgs)
	if fields['C'] != "57014" || !strings.Contains(fields['M'], "statement timeout") {
		t.Fatalf("SELECT timeout = (code=%q msg=%q), want 57014 statement timeout", fields['C'], fields['M'])
	}
	if elapsed > 2*time.Second {
		t.Fatalf("SELECT statement_timeout took %v, expected prompt cancellation", elapsed)
	}

	// 2. Blocked multi-shard 2PC COMMIT cancels with SQLSTATE 57014 and leaves zero active txns or leaked intents.
	wireRequireOK(t, sess.query(t, `BEGIN`), 'T')
	wireRequireOK(t, sess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 2)`, h.leftKey2)), 'T')
	wireRequireOK(t, sess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 3)`, h.rightKey)), 'T')

	blockStage.Store(true)
	start = time.Now()
	commitMsgs := sess.query(t, `COMMIT`)
	elapsed = time.Since(start)
	blockStage.Store(false)
	commitFields := sqlDiagnosticErrorFields(t, commitMsgs)
	if commitFields['C'] != "57014" || !strings.Contains(commitFields['M'], "statement timeout") {
		t.Fatalf("COMMIT timeout = (code=%q msg=%q), want 57014 statement timeout", commitFields['C'], commitFields['M'])
	}
	if wireReadyStatus(t, commitMsgs) != 'I' {
		t.Fatalf("ReadyForQuery after timed-out COMMIT = %q, want 'I'", wireReadyStatus(t, commitMsgs))
	}
	if elapsed > 2*time.Second {
		t.Fatalf("COMMIT statement_timeout took %v, expected prompt cancellation", elapsed)
	}
	if h.coord.ActiveTxnCount() != 0 {
		t.Fatalf("ActiveTxnCount after timed-out COMMIT = %d, want 0", h.coord.ActiveTxnCount())
	}
	if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
		t.Fatalf("leaked intents after timed-out COMMIT: left=%d right=%d",
			h.participants.PendingIntentCount(h.leftGroup), h.participants.PendingIntentCount(h.rightGroup))
	}

	// 3. Disabling statement_timeout restores normal execution on the same session.
	wireRequireOK(t, sess.query(t, `SET statement_timeout = 0`), 'I')
	wireRequireOK(t, sess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 99)`, h.rightKey)), 'I')
	rows := wireRows(t, sess.query(t, fmt.Sprintf(`SELECT n FROM messages WHERE id = '%s'`, h.rightKey)))
	if len(rows) != 1 || rows[0][0] != "99" {
		t.Fatalf("post-timeout SELECT = %v, want [[99]]", rows)
	}
}
