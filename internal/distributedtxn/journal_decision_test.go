package distributedtxn

import (
	"bytes"
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func TestJournalDecisionStorePersistenceAndReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "decisions.journal")

	j, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}

	ts1 := hlc.Timestamp{WallTime: 1000, Logical: 1}
	ts2 := hlc.Timestamp{WallTime: 2000, Logical: 2}
	ts3 := hlc.Timestamp{WallTime: 3000, Logical: 3}

	// Txn 1: PENDING -> COMMITTED -> Resolved
	if err := j.PutDecision(ctx, DecisionRecord{TxnID: 1, Status: TxnDecisionPending, CommitTS: ts1, Participants: []uint64{1, 2}}); err != nil {
		t.Fatalf("PutDecision 1 PENDING: %v", err)
	}
	// Idempotent retry on PENDING.
	if err := j.PutDecision(ctx, DecisionRecord{TxnID: 1, Status: TxnDecisionPending, CommitTS: ts1, Participants: []uint64{1, 2}}); err != nil {
		t.Fatalf("PutDecision 1 PENDING retry: %v", err)
	}
	// Cannot mark PENDING as resolved.
	if err := j.MarkDecisionResolved(ctx, 1); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("MarkDecisionResolved on PENDING = %v, want ErrInvalidState", err)
	}
	if err := j.PutDecision(ctx, DecisionRecord{TxnID: 1, Status: TxnDecisionCommitted, CommitTS: ts1, Participants: []uint64{1, 2}}); err != nil {
		t.Fatalf("PutDecision 1 COMMITTED: %v", err)
	}
	// Conflicting terminal transition must fail.
	if err := j.PutDecision(ctx, DecisionRecord{TxnID: 1, Status: TxnDecisionAborted, CommitTS: ts1, Participants: []uint64{1, 2}}); !errors.Is(err, ErrDecisionConflict) {
		t.Fatalf("PutDecision 1 ABORTED after COMMITTED = %v, want ErrDecisionConflict", err)
	}
	if err := j.MarkDecisionResolved(ctx, 1); err != nil {
		t.Fatalf("MarkDecisionResolved 1: %v", err)
	}
	// Idempotent mark resolved.
	if err := j.MarkDecisionResolved(ctx, 1); err != nil {
		t.Fatalf("MarkDecisionResolved 1 retry: %v", err)
	}

	// Txn 2: PENDING -> COMMITTED (unresolved)
	if err := j.PutDecision(ctx, DecisionRecord{TxnID: 2, Status: TxnDecisionPending, CommitTS: ts2, Participants: []uint64{1, 3}}); err != nil {
		t.Fatalf("PutDecision 2 PENDING: %v", err)
	}
	if err := j.PutDecision(ctx, DecisionRecord{TxnID: 2, Status: TxnDecisionCommitted, CommitTS: ts2, Participants: []uint64{1, 3}}); err != nil {
		t.Fatalf("PutDecision 2 COMMITTED: %v", err)
	}

	// Txn 3: PENDING (in-doubt)
	if err := j.PutDecision(ctx, DecisionRecord{TxnID: 3, Status: TxnDecisionPending, CommitTS: ts3, Participants: []uint64{2, 3}}); err != nil {
		t.Fatalf("PutDecision 3 PENDING: %v", err)
	}

	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify all decisions survived.
	j2, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("ReopenJournal: %v", err)
	}
	defer func() { _ = j2.Close() }()

	if got := j2.MaxDecisionTxnID(); got != 3 {
		t.Fatalf("MaxDecisionTxnID = %d, want 3", got)
	}

	all, err := j2.ListDecisions(ctx)
	if err != nil {
		t.Fatalf("ListDecisions: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("ListDecisions len = %d, want 3", len(all))
	}

	unresolved, err := j2.ListUnresolvedDecisions(ctx)
	if err != nil {
		t.Fatalf("ListUnresolvedDecisions: %v", err)
	}
	if len(unresolved) != 2 || unresolved[0].TxnID != 2 || unresolved[1].TxnID != 3 {
		t.Fatalf("ListUnresolvedDecisions = %+v, want txnIDs [2, 3]", unresolved)
	}

	// Conflicting transition on reopened journal must still fail.
	if err := j2.PutDecision(ctx, DecisionRecord{TxnID: 1, Status: TxnDecisionAborted, CommitTS: ts1, Participants: []uint64{1, 2}}); !errors.Is(err, ErrDecisionConflict) {
		t.Fatalf("reopened PutDecision 1 ABORTED = %v, want ErrDecisionConflict", err)
	}

	rec2, found, err := j2.GetDecision(ctx, 2)
	if err != nil || !found {
		t.Fatalf("GetDecision 2: found=%v err=%v", found, err)
	}
	if rec2.Status != TxnDecisionCommitted || !rec2.CommitTS.Equal(ts2) || len(rec2.Participants) != 2 {
		t.Fatalf("GetDecision 2 = %+v", rec2)
	}
}

func TestJournalDecisionStoreCompaction(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "compact-decisions.journal")

	j, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}

	for id := uint64(1); id <= 10; id++ {
		ts := hlc.Timestamp{WallTime: int64(id * 100), Logical: 1}
		if err := j.PutDecision(ctx, DecisionRecord{TxnID: id, Status: TxnDecisionPending, CommitTS: ts, Participants: []uint64{1, 2}}); err != nil {
			t.Fatalf("PutDecision %d PENDING: %v", id, err)
		}
		if id <= 6 {
			status := TxnDecisionCommitted
			if id%2 == 0 {
				status = TxnDecisionAborted
			}
			if err := j.PutDecision(ctx, DecisionRecord{TxnID: id, Status: status, CommitTS: ts, Participants: []uint64{1, 2}}); err != nil {
				t.Fatalf("PutDecision %d terminal: %v", id, err)
			}
		}
		if id <= 4 {
			if err := j.MarkDecisionResolved(ctx, id); err != nil {
				t.Fatalf("MarkDecisionResolved %d: %v", id, err)
			}
		}
	}

	if err := j.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	j2, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("ReopenJournal after Compact: %v", err)
	}
	defer func() { _ = j2.Close() }()

	all, err := j2.ListDecisions(ctx)
	if err != nil {
		t.Fatalf("ListDecisions: %v", err)
	}
	if len(all) != 10 {
		t.Fatalf("ListDecisions len = %d, want 10", len(all))
	}
	unresolved, err := j2.ListUnresolvedDecisions(ctx)
	if err != nil {
		t.Fatalf("ListUnresolvedDecisions: %v", err)
	}
	if len(unresolved) != 6 {
		t.Fatalf("ListUnresolvedDecisions len = %d, want 6", len(unresolved))
	}
	if unresolved[0].TxnID != 5 || unresolved[5].TxnID != 10 {
		t.Fatalf("unexpected unresolved range: first=%d last=%d", unresolved[0].TxnID, unresolved[5].TxnID)
	}
}

func TestJournalDecisionStoreConcurrentGroupCommit(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "concurrent-decisions.journal")

	j, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}

	const workers = 32
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := 1; i <= workers; i++ {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			ts := hlc.Timestamp{WallTime: int64(id * 1000), Logical: 1}
			if err := j.PutDecision(ctx, DecisionRecord{TxnID: id, Status: TxnDecisionPending, CommitTS: ts, Participants: []uint64{1, 2}}); err != nil {
				errCh <- err
				return
			}
			if err := j.PutDecision(ctx, DecisionRecord{TxnID: id, Status: TxnDecisionCommitted, CommitTS: ts, Participants: []uint64{1, 2}}); err != nil {
				errCh <- err
				return
			}
			if err := j.MarkDecisionResolved(ctx, id); err != nil {
				errCh <- err
				return
			}
		}(uint64(i))
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent decision write failed: %v", err)
	}

	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	j2, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("ReopenJournal: %v", err)
	}
	defer func() { _ = j2.Close() }()

	if got := j2.MaxDecisionTxnID(); got != workers {
		t.Fatalf("MaxDecisionTxnID = %d, want %d", got, workers)
	}
	unresolved, err := j2.ListUnresolvedDecisions(ctx)
	if err != nil {
		t.Fatalf("ListUnresolvedDecisions: %v", err)
	}
	if len(unresolved) != 0 {
		t.Fatalf("ListUnresolvedDecisions = %d, want 0", len(unresolved))
	}
}

func TestJournalDecisionStoreTornEOFTailRecovery(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "torn-tail-decisions.journal")

	j, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	ts := hlc.Timestamp{WallTime: 5000, Logical: 1}
	if err := j.PutDecision(ctx, DecisionRecord{TxnID: 7, Status: TxnDecisionCommitted, CommitTS: ts, Participants: []uint64{1, 2}}); err != nil {
		t.Fatalf("PutDecision: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate crash mid-write by appending partial garbage bytes at EOF.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := f.Write([]byte("VTJ1\x0cpartial-torn-write")); err != nil {
		_ = f.Close()
		t.Fatalf("Write torn tail: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close torn file: %v", err)
	}

	j2, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("ReopenJournal after torn tail: %v", err)
	}
	defer func() { _ = j2.Close() }()

	rec, found, err := j2.GetDecision(ctx, 7)
	if err != nil || !found || rec.Status != TxnDecisionCommitted {
		t.Fatalf("GetDecision 7 after torn tail = (%+v, %v, %v)", rec, found, err)
	}
}

func TestInteractiveCoordinatorRecoverAndNextTxnIDSeeding(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "coord-recover.journal")

	jA, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("OpenJournal A: %v", err)
	}
	participants := NewMemoryParticipantStore()
	now := time.Unix(1_700_000_000, 0).UnixNano()
	clock := hlc.NewClock(func() int64 { return now }, 50*time.Millisecond)

	// Txn 10: staged on groups 1 & 2, durably COMMITTED in journal, crashed before ResolveIntent.
	ts10 := hlc.Timestamp{WallTime: now + 100, Logical: 1}
	if err := participants.StageIntents(ctx, 1, 10, hlc.Timestamp{WallTime: now}, ts10, []WriteIntent{{Op: WriteOpPut, Key: []byte("k1"), Value: []byte("committed-1")}}); err != nil {
		t.Fatalf("StageIntents 10 g1: %v", err)
	}
	if err := participants.StageIntents(ctx, 2, 10, hlc.Timestamp{WallTime: now}, ts10, []WriteIntent{{Op: WriteOpPut, Key: []byte("k2"), Value: []byte("committed-2")}}); err != nil {
		t.Fatalf("StageIntents 10 g2: %v", err)
	}
	if err := jA.PutDecision(ctx, DecisionRecord{TxnID: 10, Status: TxnDecisionPending, CommitTS: ts10, Participants: []uint64{1, 2}}); err != nil {
		t.Fatalf("PutDecision 10 PENDING: %v", err)
	}
	if err := jA.PutDecision(ctx, DecisionRecord{TxnID: 10, Status: TxnDecisionCommitted, CommitTS: ts10, Participants: []uint64{1, 2}}); err != nil {
		t.Fatalf("PutDecision 10 COMMITTED: %v", err)
	}

	// Txn 11: staged on groups 1 & 2, only PENDING in journal (in-doubt), crashed before commit.
	ts11 := hlc.Timestamp{WallTime: now + 200, Logical: 1}
	if err := participants.StageIntents(ctx, 1, 11, hlc.Timestamp{WallTime: now}, ts11, []WriteIntent{{Op: WriteOpPut, Key: []byte("k3"), Value: []byte("aborted-3")}}); err != nil {
		t.Fatalf("StageIntents 11 g1: %v", err)
	}
	if err := participants.StageIntents(ctx, 2, 11, hlc.Timestamp{WallTime: now}, ts11, []WriteIntent{{Op: WriteOpPut, Key: []byte("k4"), Value: []byte("aborted-4")}}); err != nil {
		t.Fatalf("StageIntents 11 g2: %v", err)
	}
	if err := jA.PutDecision(ctx, DecisionRecord{TxnID: 11, Status: TxnDecisionPending, CommitTS: ts11, Participants: []uint64{1, 2}}); err != nil {
		t.Fatalf("PutDecision 11 PENDING: %v", err)
	}

	// Simulate Gateway A crash by closing journal without resolving intents.
	if err := jA.Close(); err != nil {
		t.Fatalf("Close A: %v", err)
	}

	// Gateway B restarts on the same journal.
	jB, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("OpenJournal B: %v", err)
	}
	defer func() { _ = jB.Close() }()

	coordB, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        clock,
		Decisions:    jB,
		Participants: participants,
		Isolation:    IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator B: %v", err)
	}

	if err := coordB.Recover(ctx); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	// All decisions must now be marked resolved in the journal.
	unresolved, err := jB.ListUnresolvedDecisions(ctx)
	if err != nil {
		t.Fatalf("ListUnresolvedDecisions: %v", err)
	}
	if len(unresolved) != 0 {
		t.Fatalf("ListUnresolvedDecisions = %d, want 0", len(unresolved))
	}

	// Txn 11 must have transitioned to ABORTED durably.
	rec11, found, err := jB.GetDecision(ctx, 11)
	if err != nil || !found || rec11.Status != TxnDecisionAborted {
		t.Fatalf("GetDecision 11 = (%+v, %v, %v), want ABORTED", rec11, found, err)
	}

	// Verify committed keys exist and aborted keys do not.
	now += int64(200 * time.Millisecond)
	rtx, err := coordB.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin post-recovery: %v", err)
	}
	if rtx.ID() <= 11 {
		t.Fatalf("post-recovery TxnID = %d, want > 11", rtx.ID())
	}
	v1, ok1, err := rtx.Read(ctx, 1, []byte("k1"))
	if err != nil || !ok1 || !bytes.Equal(v1, []byte("committed-1")) {
		t.Fatalf("Read k1 = (%q, %v, %v), want committed-1", v1, ok1, err)
	}
	v2, ok2, err := rtx.Read(ctx, 2, []byte("k2"))
	if err != nil || !ok2 || !bytes.Equal(v2, []byte("committed-2")) {
		t.Fatalf("Read k2 = (%q, %v, %v), want committed-2", v2, ok2, err)
	}
	if _, ok3, err := rtx.Read(ctx, 1, []byte("k3")); err != nil || ok3 {
		t.Fatalf("Read k3 = (%v, %v), want absent", ok3, err)
	}
	if _, ok4, err := rtx.Read(ctx, 2, []byte("k4")); err != nil || ok4 {
		t.Fatalf("Read k4 = (%v, %v), want absent", ok4, err)
	}
	if _, err := rtx.Commit(ctx); err != nil {
		t.Fatalf("Commit read-only: %v", err)
	}

	// Post-recovery 2PC write transaction must succeed cleanly.
	wtx, err := coordB.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin post-recovery write: %v", err)
	}
	if err := wtx.Put(ctx, 1, []byte("k3"), []byte("new-3")); err != nil {
		t.Fatalf("Put k3: %v", err)
	}
	if err := wtx.Put(ctx, 2, []byte("k4"), []byte("new-4")); err != nil {
		t.Fatalf("Put k4: %v", err)
	}
	if _, err := wtx.Commit(ctx); err != nil {
		t.Fatalf("Commit post-recovery 2PC: %v", err)
	}
}

func TestInteractiveCoordinatorSafeGCTimestampClamping(t *testing.T) {
	ctx := context.Background()
	now := int64(10 * time.Second)
	maxOffset := 50 * time.Millisecond
	clock := hlc.NewClock(func() int64 { return now }, maxOffset)
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        clock,
		Decisions:    NewMemoryDecisionStore(),
		Participants: NewMemoryParticipantStore(),
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}

	// No active txns -> safeTS == now - maxOffset.
	safe := coord.SafeGCTimestamp(context.Background(), 0)
	wantWall := now - int64(maxOffset)
	if safe.WallTime != wantWall {
		t.Fatalf("SafeGCTimestamp(context.Background(), 0) wall = %d, want %d", safe.WallTime, wantWall)
	}

	// Open an active snapshot reader at `now`.
	tx1, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx1: %v", err)
	}
	if coord.ActiveTxnCount() != 1 {
		t.Fatalf("ActiveTxnCount = %d, want 1", coord.ActiveTxnCount())
	}

	// Advance clock far ahead; SafeGCTimestamp must stay clamped at tx1.ReadCut().ReadTS.
	now += int64(5 * time.Second)
	safeClamped := coord.SafeGCTimestamp(context.Background(), 0)
	if tx1.ReadCut().ReadTS.Less(safeClamped) {
		t.Fatalf("SafeGCTimestamp %v exceeded active txn ReadTS %v", safeClamped, tx1.ReadCut().ReadTS)
	}

	// Close tx1 -> SafeGCTimestamp must now advance to new closed timestamp.
	if err := tx1.Rollback(ctx); err != nil {
		t.Fatalf("Rollback tx1: %v", err)
	}
	if coord.ActiveTxnCount() != 0 {
		t.Fatalf("ActiveTxnCount after Rollback = %d, want 0", coord.ActiveTxnCount())
	}
	safeAdvanced := coord.SafeGCTimestamp(context.Background(), 0)
	if safeAdvanced.WallTime != now-int64(maxOffset) {
		t.Fatalf("SafeGCTimestamp after Rollback wall = %d, want %d", safeAdvanced.WallTime, now-int64(maxOffset))
	}

	// Huge retention window must not overflow int64.
	if safeOverflow := coord.SafeGCTimestamp(context.Background(), time.Duration(math.MaxInt64)); !safeOverflow.IsEmpty() {
		t.Fatalf("SafeGCTimestamp(context.Background(), MaxInt64) = %v, want empty", safeOverflow)
	}
}

func TestJournalDecisionLargerTransitionAdmissionAndAbortedRecovery(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "larger-transition.journal")

	j, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	defer func() { _ = j.Close() }()

	ts := hlc.Timestamp{WallTime: 5000, Logical: 1}
	// Persist PENDING with 1 participant.
	if err := j.PutDecision(ctx, DecisionRecord{
		TxnID:        1,
		Status:       TxnDecisionPending,
		CommitTS:     ts,
		Participants: []uint64{1},
	}); err != nil {
		t.Fatalf("PutDecision PENDING: %v", err)
	}

	// Simulate journal at exact capacity so an enlarged transition must be rejected with ErrTooLarge.
	j.mu.Lock()
	savedRetained := j.retainedBytes
	j.retainedBytes = MaxRetainedJournalBytes - j.controlReserve
	j.mu.Unlock()

	if err := j.PutDecision(ctx, DecisionRecord{
		TxnID:        1,
		Status:       TxnDecisionCommitted,
		CommitTS:     ts,
		Participants: []uint64{1, 2, 3, 4, 5, 6, 7, 8},
	}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("PutDecision enlarged transition at capacity = %v, want ErrTooLarge", err)
	}

	// Restore retainedBytes and verify enlarged transition succeeds and reopens cleanly.
	j.mu.Lock()
	j.retainedBytes = savedRetained
	j.mu.Unlock()

	if err := j.PutDecision(ctx, DecisionRecord{
		TxnID:        1,
		Status:       TxnDecisionAborted,
		CommitTS:     ts,
		Participants: []uint64{1, 2, 3, 4},
	}); err != nil {
		t.Fatalf("PutDecision enlarged ABORTED: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	j2, err := OpenJournal(path)
	if err != nil {
		t.Fatalf("ReopenJournal: %v", err)
	}
	defer func() { _ = j2.Close() }()

	parts := NewMemoryParticipantStore()
	if err := parts.StageIntents(ctx, 1, 1, ts, ts.Next(), []WriteIntent{{Op: WriteOpPut, Key: []byte("k1"), Value: []byte("v1")}}); err != nil {
		t.Fatalf("StageIntents: %v", err)
	}
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    j2,
		Participants: parts,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	if err := coord.Recover(ctx); err != nil {
		t.Fatalf("Recover unresolved ABORTED: %v", err)
	}
	if got := parts.PendingIntentCount(1); got != 0 {
		t.Fatalf("PendingIntentCount after recovering ABORTED = %d, want 0", got)
	}
	unresolved, err := j2.ListUnresolvedDecisions(ctx)
	if err != nil || len(unresolved) != 0 {
		t.Fatalf("ListUnresolvedDecisions = (%d, %v), want 0", len(unresolved), err)
	}
}
