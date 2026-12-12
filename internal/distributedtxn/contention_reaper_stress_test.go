package distributedtxn

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func TestInteractiveHotKey64GoroutinesForwardProgressAndLivenessRace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Part 1: 64 goroutines contending on the EXACT SAME single-shard hot counter key.
	t.Run("SingleShard64GoroutinesHotKeyCounter", func(t *testing.T) {
		coord, _, participants, _ := newTestCoordinator(t, nil, 15*time.Millisecond, IsolationSerializable)
		hotKey := []byte("hot-counter")

		var zero [8]byte
		if _, err := coord.RunWithRetry(ctx, 10, func(tx *InteractiveTxn) error {
			return tx.Put(ctx, 1, hotKey, zero[:])
		}); err != nil {
			t.Fatalf("seed hot counter: %v", err)
		}

		const (
			workers          = 64
			incrementsPerWkr = 10
			wantTotal        = int64(workers * incrementsPerWkr)
		)

		var committed atomic.Int64
		var wg sync.WaitGroup
		start := make(chan struct{})

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				var buf [8]byte
				for i := 0; i < incrementsPerWkr; i++ {
					_, err := coord.RunWithRetry(ctx, 400, func(tx *InteractiveTxn) error {
						raw, found, err := tx.Read(ctx, 1, hotKey)
						if err != nil {
							return err
						}
						if !found || len(raw) != 8 {
							return errors.New("missing hot counter")
						}
						v := int64(binary.LittleEndian.Uint64(raw))
						binary.LittleEndian.PutUint64(buf[:], uint64(v+1))
						return tx.Put(ctx, 1, hotKey, buf[:])
					})
					if err != nil {
						t.Errorf("worker %d iter %d failed to make progress: %v", id, i, err)
						return
					}
					committed.Add(1)
				}
			}(w)
		}
		close(start)
		wg.Wait()

		if committed.Load() != wantTotal {
			t.Fatalf("committed = %d, want %d", committed.Load(), wantTotal)
		}
		if active := coord.ActiveTxnCount(); active != 0 {
			t.Fatalf("leaked active txns = %d, want 0", active)
		}
		if intents := participants.PendingIntentCount(1); intents != 0 {
			t.Fatalf("leaked pending intents = %d, want 0", intents)
		}
		checkTx, _ := coord.Begin(ctx)
		raw, found, err := checkTx.Read(ctx, 1, hotKey)
		_ = checkTx.Rollback(ctx)
		if err != nil || !found || int64(binary.LittleEndian.Uint64(raw)) != wantTotal {
			t.Fatalf("final hot counter = (%v, %v, %v), want %d", raw, found, err, wantTotal)
		}
	})

	// Part 2: 32 goroutines executing multi-shard 2PC transfers across the SAME
	// 4 hot keys on 4 shards simultaneously (targets symmetric multi-shard livelock;
	// Wait-Die + jittered backoff must guarantee forward progress and exact conservation).
	t.Run("MultiShard32GoroutinesHotKey2PCLiveness", func(t *testing.T) {
		clock := hlc.NewClock(nil, 10*time.Millisecond)
		decisions := NewMemoryDecisionStore()
		participants := NewMemoryParticipantStore()
		coord, err := NewInteractiveCoordinator(InteractiveConfig{
			Clock:                 clock,
			Decisions:             decisions,
			Participants:          participants,
			Isolation:             IsolationSerializable,
			ContentionWaitTimeout: 10 * time.Millisecond,
			ContentionBackoffBase: 100 * time.Microsecond,
			ContentionBackoffMax:  4 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewInteractiveCoordinator: %v", err)
		}

		const (
			numShards      = 4
			initialBalance = int64(10_000)
			expectedTotal  = int64(numShards) * initialBalance
			workers        = 32
			opsPerWorker   = 8
		)
		hotKey := []byte("acct")

		if _, err := coord.RunWithRetry(ctx, 10, func(tx *InteractiveTxn) error {
			var buf [8]byte
			binary.LittleEndian.PutUint64(buf[:], uint64(initialBalance))
			for gid := uint64(1); gid <= numShards; gid++ {
				if err := tx.Put(ctx, gid, hotKey, buf[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("seed 4-shard balances: %v", err)
		}

		var committed atomic.Int64
		var wg sync.WaitGroup
		start := make(chan struct{})

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				var bufFrom, bufTo [8]byte
				for i := 0; i < opsPerWorker; i++ {
					fromShard := uint64((id+i)%numShards) + 1
					toShard := uint64((id+i+1)%numShards) + 1
					_, err := coord.RunWithRetry(ctx, 500, func(tx *InteractiveTxn) error {
						fb, fok, err := tx.Read(ctx, fromShard, hotKey)
						if err != nil {
							return err
						}
						tb, tok, err := tx.Read(ctx, toShard, hotKey)
						if err != nil {
							return err
						}
						if !fok || !tok {
							return errors.New("missing shard account")
						}
						fromBal := int64(binary.LittleEndian.Uint64(fb))
						toBal := int64(binary.LittleEndian.Uint64(tb))
						binary.LittleEndian.PutUint64(bufFrom[:], uint64(fromBal-1))
						binary.LittleEndian.PutUint64(bufTo[:], uint64(toBal+1))
						if err := tx.Put(ctx, fromShard, hotKey, bufFrom[:]); err != nil {
							return err
						}
						return tx.Put(ctx, toShard, hotKey, bufTo[:])
					})
					if err != nil {
						t.Errorf("multi-shard worker %d iter %d livelocked/failed: %v", id, i, err)
						return
					}
					committed.Add(1)
				}
			}(w)
		}
		close(start)
		wg.Wait()

		if want := int64(workers * opsPerWorker); committed.Load() != want {
			t.Fatalf("multi-shard committed = %d, want %d", committed.Load(), want)
		}
		if active := coord.ActiveTxnCount(); active != 0 {
			t.Fatalf("leaked active txns = %d", active)
		}
		var sum int64
		auditTx, _ := coord.Begin(ctx)
		for gid := uint64(1); gid <= numShards; gid++ {
			if n := participants.PendingIntentCount(gid); n != 0 {
				t.Fatalf("shard %d leaked %d intents", gid, n)
			}
			raw, ok, err := auditTx.Read(ctx, gid, hotKey)
			if err != nil || !ok {
				t.Fatalf("audit shard %d: ok=%v err=%v", gid, ok, err)
			}
			sum += int64(binary.LittleEndian.Uint64(raw))
		}
		_ = auditTx.Rollback(ctx)
		if sum != expectedTotal {
			t.Fatalf("4-shard conservation violated: got %d want %d", sum, expectedTotal)
		}
	})
}

func TestWaitDieOlderTxnWinsOverYoungerInPhase1Contention(t *testing.T) {
	ctx := context.Background()
	clock := hlc.NewClock(nil, 0)
	decisions := NewMemoryDecisionStore()
	basePart := NewMemoryParticipantStore()

	// Synchronize Phase 1a so older tx1 stages shard 1 and younger tx2 stages shard 2
	// simultaneously BEFORE either attempts the opposite shard: Wait-Die MUST let tx1
	// commit while tx2 dies cleanly (zero mutual livelock).
	bothStagedFirst := make(chan struct{})
	var stagedCount atomic.Int32

	hookPart := &stageHookParticipantStore{
		MemoryParticipantStore: basePart,
		onBeforeStage: func(ctx context.Context, groupID uint64, txnID uint64) {
			if (txnID == 1 && groupID == 2) || (txnID == 2 && groupID == 1) {
				select {
				case <-bothStagedFirst:
				case <-ctx.Done():
				case <-time.After(2 * time.Second):
				}
			}
		},
		onAfterStage: func(groupID uint64, txnID uint64) {
			if (txnID == 1 && groupID == 1) || (txnID == 2 && groupID == 2) {
				if stagedCount.Add(1) == 2 {
					close(bothStagedFirst)
				}
			}
		},
	}

	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:                 clock,
		Decisions:             decisions,
		Participants:          hookPart,
		Isolation:             IsolationSerializable,
		ContentionWaitTimeout: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}

	tx1, _ := coord.Begin(ctx) // id = 1 (older, higher priority)
	tx2, _ := coord.Begin(ctx) // id = 2 (younger, dies on conflict with id=1)

	_ = tx1.Put(ctx, 1, []byte("k"), []byte("tx1"))
	_ = tx1.Put(ctx, 2, []byte("k"), []byte("tx1"))
	_ = tx2.Put(ctx, 1, []byte("k"), []byte("tx2"))
	_ = tx2.Put(ctx, 2, []byte("k"), []byte("tx2"))

	var (
		wg   sync.WaitGroup
		err1 error
		err2 error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, err1 = tx1.Commit(ctx)
	}()
	go func() {
		defer wg.Done()
		_, err2 = tx2.Commit(ctx)
	}()
	wg.Wait()

	if stagedCount.Load() != 2 {
		t.Fatalf("expected symmetric deadlock barrier to trigger (stagedCount=%d, want 2)", stagedCount.Load())
	}
	if err1 != nil {
		t.Fatalf("older tx1 should win via Wait-Die, got err=%v (tx2 err=%v)", err1, err2)
	}
	if !errors.Is(err2, ErrWriteConflict) {
		t.Fatalf("younger tx2 should abort with ErrWriteConflict, got %v", err2)
	}
	for _, gid := range []uint64{1, 2} {
		if n := basePart.PendingIntentCount(gid); n != 0 {
			t.Fatalf("shard %d leaked %d intents", gid, n)
		}
		checkTx, _ := coord.Begin(ctx)
		v, ok, err := checkTx.Read(ctx, gid, []byte("k"))
		_ = checkTx.Rollback(ctx)
		if err != nil || !ok || string(v) != "tx1" {
			t.Fatalf("shard %d = (%q, %v, %v), want tx1", gid, v, ok, err)
		}
	}
}

type stageHookParticipantStore struct {
	*MemoryParticipantStore
	onBeforeStage func(ctx context.Context, groupID uint64, txnID uint64)
	onAfterStage  func(groupID uint64, txnID uint64)
}

func (h *stageHookParticipantStore) StageIntents(ctx context.Context, groupID uint64, txnID uint64, readTS, commitTS hlc.Timestamp, intents []WriteIntent) error {
	if h.onBeforeStage != nil {
		h.onBeforeStage(ctx, groupID, txnID)
	}
	if err := h.MemoryParticipantStore.StageIntents(ctx, groupID, txnID, readTS, commitTS, intents); err != nil {
		return err
	}
	if h.onAfterStage != nil {
		h.onAfterStage(groupID, txnID)
	}
	return nil
}

func TestCoordinatorCrashPendingExpiryPushTxnAndBackgroundReaperRace(t *testing.T) {
	ctx := context.Background()

	// Part 1: Deterministic PENDING TTL push-abort by competing readers AND writers
	// (both 1PC and 2PC) + writer-driven roll-forward of crashed COMMITTED txns.
	t.Run("PushExpiredPendingAndRollForwardCommittedByReadersAndWriters", func(t *testing.T) {
		var nowNS atomic.Int64
		nowNS.Store(int64(100 * time.Second))

		clock := hlc.NewClock(nowNS.Load, 0)
		decisions := NewMemoryDecisionStore()
		participants := NewMemoryParticipantStore()
		coord, err := NewInteractiveCoordinator(InteractiveConfig{
			Clock:         clock,
			Decisions:     decisions,
			Participants:  participants,
			Isolation:     IsolationSerializable,
			PendingTxnTTL: 500 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewInteractiveCoordinator: %v", err)
		}

		// Seed crashed PENDING txn 5001 across shards 1..4.
		pendingTS := clock.Now()
		groups := []uint64{1, 2, 3, 4}
		if err := decisions.PutDecision(ctx, DecisionRecord{
			TxnID:        5001,
			Status:       TxnDecisionPending,
			CommitTS:     pendingTS,
			Participants: groups,
		}); err != nil {
			t.Fatalf("PutDecision PENDING 5001: %v", err)
		}
		for _, gid := range groups {
			if err := participants.StageIntents(ctx, gid, 5001, pendingTS.Prev(), pendingTS, []WriteIntent{
				{Op: WriteOpPut, Key: []byte("orphan"), Value: []byte("abandoned")},
			}); err != nil {
				t.Fatalf("StageIntents 5001 g=%d: %v", gid, err)
			}
		}

		// Before TTL expires (200ms < 500ms), reader sees ErrWriteConflict.
		nowNS.Add(int64(200 * time.Millisecond))
		rtx1, _ := coord.Begin(ctx)
		if _, _, err := rtx1.Read(ctx, 1, []byte("orphan")); !errors.Is(err, ErrWriteConflict) {
			t.Fatalf("before PendingTxnTTL expected ErrWriteConflict, got %v", err)
		}
		_ = rtx1.Rollback(ctx)

		// Advance clock past PendingTxnTTL (total 600ms >= 500ms):
		// Competing 1PC writer MUST deterministically push-abort 5001, clean all 4 shards, and commit!
		nowNS.Add(int64(400 * time.Millisecond))
		wtx, _ := coord.Begin(ctx)
		if err := wtx.Put(ctx, 1, []byte("orphan"), []byte("writer-won")); err != nil {
			t.Fatalf("Put orphan: %v", err)
		}
		if _, err := wtx.Commit(ctx); err != nil {
			t.Fatalf("writer hitting expired PENDING should push-abort and commit, got err=%v", err)
		}
		for _, gid := range groups {
			if n := participants.PendingIntentCount(gid); n != 0 {
				t.Fatalf("shard %d still has %d intents after expired PENDING push", gid, n)
			}
		}
		// Zombie coordinator commit for 5001 must fail with ErrDecisionConflict.
		if err := decisions.PutDecision(ctx, DecisionRecord{
			TxnID:        5001,
			Status:       TxnDecisionCommitted,
			CommitTS:     pendingTS,
			Participants: groups,
		}); !errors.Is(err, ErrDecisionConflict) {
			t.Fatalf("zombie commit err = %v, want ErrDecisionConflict", err)
		}

		// Crash AFTER COMMITTED decision (txn 5002): competing 2PC writer MUST
		// resolve stranded committed intent on shard 2 instead of permanently blocking.
		committedTS := clock.Now()
		if err := decisions.PutDecision(ctx, DecisionRecord{
			TxnID:        5002,
			Status:       TxnDecisionPending,
			CommitTS:     committedTS,
			Participants: []uint64{2, 3},
		}); err != nil {
			t.Fatalf("PutDecision PENDING 5002: %v", err)
		}
		for _, gid := range []uint64{2, 3} {
			if err := participants.StageIntents(ctx, gid, 5002, committedTS.Prev(), committedTS, []WriteIntent{
				{Op: WriteOpPut, Key: []byte("stranded-committed"), Value: []byte("committed-v1")},
			}); err != nil {
				t.Fatalf("StageIntents 5002 g=%d: %v", gid, err)
			}
		}
		if err := decisions.PutDecision(ctx, DecisionRecord{
			TxnID:        5002,
			Status:       TxnDecisionCommitted,
			CommitTS:     committedTS,
			Participants: []uint64{2, 3},
		}); err != nil {
			t.Fatalf("PutDecision COMMITTED 5002: %v", err)
		}

		// New writer starts strictly AFTER committedTS and overwrites key on shard 2 & 3.
		nowNS.Add(int64(10 * time.Millisecond))
		wtx2, _ := coord.Begin(ctx)
		_ = wtx2.Put(ctx, 2, []byte("stranded-committed"), []byte("committed-v2"))
		_ = wtx2.Put(ctx, 3, []byte("stranded-committed"), []byte("committed-v2"))
		if _, err := wtx2.Commit(ctx); err != nil {
			t.Fatalf("2PC writer hitting already-COMMITTED intent at older TS should roll forward & succeed, got %v", err)
		}
		for _, gid := range []uint64{2, 3} {
			if n := participants.PendingIntentCount(gid); n != 0 {
				t.Fatalf("shard %d leaked %d intents", gid, n)
			}
			checkTx, _ := coord.Begin(ctx)
			v, ok, err := checkTx.Read(ctx, gid, []byte("stranded-committed"))
			_ = checkTx.Rollback(ctx)
			if err != nil || !ok || string(v) != "committed-v2" {
				t.Fatalf("shard %d = (%q, %v, %v), want committed-v2", gid, v, ok, err)
			}
		}
	})

	// Part 2: Background StartReaper with durable Journal + zero goroutine leak verification.
	t.Run("BackgroundReaperDurableJournalAndZeroGoroutineLeak", func(t *testing.T) {
		var nowNS atomic.Int64
		nowNS.Store(int64(200 * time.Second))
		clock := hlc.NewClock(nowNS.Load, 0)

		jPath := filepath.Join(t.TempDir(), "reaper.journal")
		journal, err := OpenJournal(jPath)
		if err != nil {
			t.Fatalf("OpenJournal: %v", err)
		}
		defer func() { _ = journal.Close() }()

		participants := NewMemoryParticipantStore()
		coord, err := NewInteractiveCoordinator(InteractiveConfig{
			Clock:         clock,
			Decisions:     journal,
			Participants:  participants,
			PendingTxnTTL: 100 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewInteractiveCoordinator: %v", err)
		}

		// Txn 1: expired PENDING (should be aborted & cleaned by reaper).
		oldTS := clock.Now()
		_ = journal.PutDecision(ctx, DecisionRecord{TxnID: 1, Status: TxnDecisionPending, CommitTS: oldTS, Participants: []uint64{1, 2}})
		_ = participants.StageIntents(ctx, 1, 1, oldTS.Prev(), oldTS, []WriteIntent{{Op: WriteOpPut, Key: []byte("k1"), Value: []byte("v1")}})
		_ = participants.StageIntents(ctx, 2, 1, oldTS.Prev(), oldTS, []WriteIntent{{Op: WriteOpPut, Key: []byte("k1"), Value: []byte("v1")}})

		// Txn 2: crashed COMMITTED (should be rolled forward & marked resolved by reaper).
		_ = journal.PutDecision(ctx, DecisionRecord{TxnID: 2, Status: TxnDecisionPending, CommitTS: oldTS.Next(), Participants: []uint64{1, 2}})
		_ = participants.StageIntents(ctx, 1, 2, oldTS, oldTS.Next(), []WriteIntent{{Op: WriteOpPut, Key: []byte("k2"), Value: []byte("v2")}})
		_ = participants.StageIntents(ctx, 2, 2, oldTS, oldTS.Next(), []WriteIntent{{Op: WriteOpPut, Key: []byte("k2"), Value: []byte("v2")}})
		_ = journal.PutDecision(ctx, DecisionRecord{TxnID: 2, Status: TxnDecisionCommitted, CommitTS: oldTS.Next(), Participants: []uint64{1, 2}})

		// Advance wall clock 200ms (> 100ms PendingTxnTTL) so Txn 1 is expired,
		// and insert fresh Txn 3 PENDING (must NOT be aborted by reaper).
		nowNS.Add(int64(200 * time.Millisecond))
		freshTS := clock.Now()
		_ = journal.PutDecision(ctx, DecisionRecord{TxnID: 3, Status: TxnDecisionPending, CommitTS: freshTS, Participants: []uint64{3}})
		_ = participants.StageIntents(ctx, 3, 3, freshTS.Prev(), freshTS, []WriteIntent{{Op: WriteOpPut, Key: []byte("k3"), Value: []byte("v3")}})

		goroutinesBefore := runtime.NumGoroutine()
		stopReaper := coord.StartDecisionReaper(ctx, 5*time.Millisecond)

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			unresolved, err := journal.ListUnresolvedDecisions(ctx)
			if err == nil && len(unresolved) == 1 && unresolved[0].TxnID == 3 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}

		// Stop reaper (twice to confirm idempotency) and check zero goroutine leaks.
		stopReaper()
		stopReaper()

		unresolved, err := journal.ListUnresolvedDecisions(ctx)
		if err != nil || len(unresolved) != 1 || unresolved[0].TxnID != 3 {
			t.Fatalf("unresolved after reaper = (%+v, %v), want only [TxnID=3]", unresolved, err)
		}
		if participants.PendingIntentCount(1) != 0 || participants.PendingIntentCount(2) != 0 {
			t.Fatalf("shards 1/2 still have pending intents: g1=%d g2=%d", participants.PendingIntentCount(1), participants.PendingIntentCount(2))
		}
		if participants.PendingIntentCount(3) != 1 {
			t.Fatalf("live fresh PENDING txn 3 intent should remain untouched, got %d", participants.PendingIntentCount(3))
		}

		// Verify Txn 1 aborted and Txn 2 rolled forward.
		checkTx, _ := coord.Begin(ctx)
		if _, found, err := checkTx.Read(ctx, 1, []byte("k1")); err != nil || found {
			t.Fatalf("k1 after reaper abort = (found=%v, err=%v), want absent", found, err)
		}
		if v, found, err := checkTx.Read(ctx, 1, []byte("k2")); err != nil || !found || string(v) != "v2" {
			t.Fatalf("k2 after reaper roll-forward = (%q, %v, %v), want v2", v, found, err)
		}
		_ = checkTx.Rollback(ctx)

		// Give runtime scheduler a brief settle and verify no goroutines leaked.
		runtime.Gosched()
		if after := runtime.NumGoroutine(); after > goroutinesBefore+2 {
			t.Fatalf("possible goroutine leak after stopReaper: before=%d after=%d", goroutinesBefore, after)
		}
	})

	// Part 3: Memory bounds for MemoryDecisionStore and MemoryParticipantStore.GC.
	t.Run("StrictMemoryBoundsOnDecisionsAndTombstoneGC", func(t *testing.T) {
		clock := hlc.NewClock(nil, 0)
		decisions := NewMemoryDecisionStore()
		decisions.SetMaxResolved(64)
		participants := NewMemoryParticipantStore()
		coord, err := NewInteractiveCoordinator(InteractiveConfig{
			Clock:        clock,
			Decisions:    decisions,
			Participants: participants,
		})
		if err != nil {
			t.Fatalf("NewInteractiveCoordinator: %v", err)
		}

		// Pin 1 unresolved decision; it must NEVER be evicted while 500 resolved txns churn.
		pinnedTS := clock.Now()
		_ = decisions.PutDecision(ctx, DecisionRecord{TxnID: 1, Status: TxnDecisionPending, CommitTS: pinnedTS, Participants: []uint64{9}})
		coord.advanceNextTxnID(1)

		var lastTS hlc.Timestamp
		for i := 0; i < 300; i++ {
			k := []byte{byte('e'), byte(i >> 8), byte(i)}
			tx, _ := coord.Begin(ctx)
			_ = tx.Put(ctx, 1, k, []byte("ephemeral"))
			_ = tx.Put(ctx, 2, k, []byte("ephemeral"))
			if _, err := tx.Commit(ctx); err != nil {
				t.Fatalf("put commit %d: %v", i, err)
			}
			txDel, _ := coord.Begin(ctx)
			_ = txDel.Delete(ctx, 1, k)
			_ = txDel.Delete(ctx, 2, k)
			lastTS, err = txDel.Commit(ctx)
			if err != nil {
				t.Fatalf("delete commit %d: %v", i, err)
			}
		}

		// MemoryDecisionStore must stay strictly bounded (<= 64 resolved + 1 unresolved = 65).
		if got := decisions.Len(); got > 65 {
			t.Fatalf("MemoryDecisionStore.Len() = %d, want <= 65", got)
		}
		if _, found, err := decisions.GetDecision(ctx, 1); err != nil || !found {
			t.Fatalf("unresolved pinned decision 1 was evicted: found=%v err=%v", found, err)
		}
		if gotMax := decisions.MaxDecisionTxnID(); gotMax < 600 {
			t.Fatalf("MaxDecisionTxnID regressed/dropped: %d", gotMax)
		}

		// Participant GC must reclaim deleted key-state entries (zero key-map leak!).
		participants.GC(1, lastTS)
		participants.GC(2, lastTS)
		if kc1, kc2 := participants.KeyCount(1), participants.KeyCount(2); kc1 != 0 || kc2 != 0 {
			t.Fatalf("MemoryParticipantStore leaked deleted key states after GC: g1=%d g2=%d", kc1, kc2)
		}
	})
}

func TestInteractiveSSICommitTSBumpingReadBatchAndCausalLinearizability(t *testing.T) {
	ctx := context.Background()

	// 1. Pure timestamp-cache conflict (ReadTimestampOnly) bumps commitTS instead of aborting,
	// while true write-write conflict still fails closed with ErrWriteConflict.
	t.Run("TimestampCacheCommitTSBumpPreservesSSIAndFCW", func(t *testing.T) {
		var nowNS atomic.Int64
		nowNS.Store(int64(10 * time.Second))
		clock := hlc.NewClock(nowNS.Load, 0)
		decisions := NewMemoryDecisionStore()
		participants := NewMemoryParticipantStore()
		coord, err := NewInteractiveCoordinator(InteractiveConfig{
			Clock:        clock,
			Decisions:    decisions,
			Participants: participants,
			Isolation:    IsolationSerializable,
		})
		if err != nil {
			t.Fatalf("NewInteractiveCoordinator: %v", err)
		}

		// Writer starts at t=10s.
		w1, _ := coord.Begin(ctx)
		_ = w1.Put(ctx, 1, []byte("ts-cache-1pc"), []byte("ok-1pc"))

		// Concurrent reader reads the key at an explicit future ReadCut t=12s,
		// advancing absentReadTS / lastReadTS to 12s while Clock is still at 10s!
		futureCut := hlc.NewClosedReadCut(hlc.Timestamp{WallTime: int64(12 * time.Second)})
		r1, _ := coord.BeginWithOptions(ctx, BeginOptions{ReadCut: &futureCut})
		_, _, err = r1.Read(ctx, 1, []byte("ts-cache-1pc"))
		if err != nil {
			t.Fatalf("r1 Read: %v", err)
		}
		_ = r1.Rollback(ctx)

		// 1PC Commit must bump commitTS past 12s and SUCCEED instead of spuriously aborting!
		commitTS1, err := w1.Commit(ctx)
		if err != nil {
			t.Fatalf("1PC Commit should bump commitTS past timestamp-cache, got %v", err)
		}
		if !futureCut.ReadTS.Less(commitTS1) {
			t.Fatalf("commitTS1=%v must be > reader ReadTS=%v", commitTS1, futureCut.ReadTS)
		}

		// Causal linearizability: immediate Begin() MUST observe commitTS1 even
		// though physical clock is still at 10s!
		after1, _ := coord.Begin(ctx)
		v, ok, err := after1.Read(ctx, 1, []byte("ts-cache-1pc"))
		_ = after1.Rollback(ctx)
		if err != nil || !ok || string(v) != "ok-1pc" {
			t.Fatalf("causal read after bumped 1PC commit = (%q, %v, %v), want ok-1pc", v, ok, err)
		}

		// Repeat for 2PC multi-shard timestamp-cache push.
		w2, _ := coord.Begin(ctx)
		_ = w2.Put(ctx, 1, []byte("ts-cache-2pc"), []byte("ok-2pc"))
		_ = w2.Put(ctx, 2, []byte("ts-cache-2pc"), []byte("ok-2pc"))

		futureCut2 := hlc.NewClosedReadCut(hlc.Timestamp{WallTime: int64(15 * time.Second)})
		r2, _ := coord.BeginWithOptions(ctx, BeginOptions{ReadCut: &futureCut2})
		_, _, _ = r2.Read(ctx, 2, []byte("ts-cache-2pc"))
		_ = r2.Rollback(ctx)

		commitTS2, err := w2.Commit(ctx)
		if err != nil {
			t.Fatalf("2PC Commit should bump commitTS past timestamp-cache, got %v", err)
		}
		if !futureCut2.ReadTS.Less(commitTS2) {
			t.Fatalf("commitTS2=%v must be > reader ReadTS=%v", commitTS2, futureCut2.ReadTS)
		}
		after2, _ := coord.Begin(ctx)
		v2, ok2, err2 := after2.Read(ctx, 2, []byte("ts-cache-2pc"))
		_ = after2.Rollback(ctx)
		if err2 != nil || !ok2 || string(v2) != "ok-2pc" {
			t.Fatalf("causal read after bumped 2PC commit = (%q, %v, %v), want ok-2pc", v2, ok2, err2)
		}
	})

	// 2. ReadBatch clean-batch uncertainty restart returns a consistent snapshot
	// across all keys in the batch without fractured reads or spurious ErrTxnRestartRequired.
	t.Run("ReadBatchCleanUncertaintyRestartAtomicSnapshot", func(t *testing.T) {
		var nowNS atomic.Int64
		nowNS.Store(int64(10 * time.Second))
		coord, _, participants, _ := newTestCoordinator(t, nowNS.Load, 100*time.Millisecond, IsolationSerializable)

		baseTS := hlc.Timestamp{WallTime: int64(9 * time.Second)}
		participants.DirectPut(1, []byte("k0"), []byte("old"), baseTS)
		participants.DirectPut(1, []byte("k1"), []byte("old"), baseTS)
		participants.DirectPut(1, []byte("k2"), []byte("old"), baseTS)

		tx, _ := coord.Begin(ctx)
		defer func() { _ = tx.Rollback(ctx) }()

		// Land an atomic newer pair inside tx's uncertainty window [10s, 10.1s]:
		// k0 and k2 updated together at 10.02s!
		uncertainTS := tx.ReadCut().ReadTS.Add(int64(20*time.Millisecond), 0)
		participants.DirectPut(1, []byte("k0"), []byte("new"), uncertainTS)
		participants.DirectPut(1, []byte("k2"), []byte("new"), uncertainTS)

		// Even though k1 is ReadVisible at 10s and k0/k2 are uncertain at 10.02s,
		// ReadBatch MUST restart the whole batch to 10.02s cleanly and return
		// consistent ("new", "old", "new") with ZERO fractured mix!
		vals, founds, err := tx.ReadBatch(ctx, 1, [][]byte{[]byte("k1"), []byte("k0"), []byte("k2")})
		if err != nil {
			t.Fatalf("ReadBatch clean uncertainty restart failed: %v", err)
		}
		if !founds[0] || !founds[1] || !founds[2] {
			t.Fatalf("founds = %v, want all true", founds)
		}
		if string(vals[0]) != "old" || string(vals[1]) != "new" || string(vals[2]) != "new" {
			t.Fatalf("ReadBatch vals = [%q, %q, %q], want [old, new, new]", vals[0], vals[1], vals[2])
		}
		if !tx.ReadCut().ReadTS.Equal(uncertainTS) {
			t.Fatalf("ReadCut.ReadTS = %v, want %v", tx.ReadCut().ReadTS, uncertainTS)
		}
	})
}

func BenchmarkInteractiveTxnStateTransitions(b *testing.B) {
	ctx := context.Background()

	b.Run("ContendedHotKey1PCParallel", func(b *testing.B) {
		clock := hlc.NewClock(nil, 0)
		coord, err := NewInteractiveCoordinator(InteractiveConfig{
			Clock:                 clock,
			Decisions:             NewMemoryDecisionStore(),
			Participants:          NewMemoryParticipantStore(),
			Isolation:             IsolationSerializable,
			ContentionBackoffBase: 20 * time.Microsecond,
			ContentionBackoffMax:  500 * time.Microsecond,
		})
		if err != nil {
			b.Fatal(err)
		}
		var keys [16][]byte
		for i := range keys {
			keys[i] = []byte{byte('k'), byte(i)}
		}
		val := []byte("value-payload")

		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			idx := 0
			for pb.Next() {
				k := keys[idx&15]
				idx++
				_, err := coord.RunWithRetry(ctx, 100, func(tx *InteractiveTxn) error {
					return tx.Put(ctx, 1, k, val)
				})
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	})

	b.Run("MultiShard2PCParallel", func(b *testing.B) {
		clock := hlc.NewClock(nil, 0)
		coord, err := NewInteractiveCoordinator(InteractiveConfig{
			Clock:                 clock,
			Decisions:             NewMemoryDecisionStore(),
			Participants:          NewMemoryParticipantStore(),
			Isolation:             IsolationSerializable,
			ContentionWaitTimeout: 5 * time.Millisecond,
			ContentionBackoffBase: 20 * time.Microsecond,
			ContentionBackoffMax:  500 * time.Microsecond,
		})
		if err != nil {
			b.Fatal(err)
		}
		var seq atomic.Uint64
		val := []byte("value-payload")

		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var key [8]byte
			for pb.Next() {
				binary.LittleEndian.PutUint64(key[:], seq.Add(1))
				tx, err := coord.Begin(ctx)
				if err != nil {
					b.Fatal(err)
				}
				_ = tx.Put(ctx, 1, key[:], val)
				_ = tx.Put(ctx, 2, key[:], val)
				if _, err := tx.Commit(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	})

	b.Run("JournalListUnresolvedO1WhenClean", func(b *testing.B) {
		j, err := OpenJournal(filepath.Join(b.TempDir(), "bench.journal"))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = j.Close() }()
		ts := hlc.Timestamp{WallTime: 1000, Logical: 1}
		for id := uint64(1); id <= 256; id++ {
			if err := j.PutDecision(ctx, DecisionRecord{TxnID: id, Status: TxnDecisionCommitted, CommitTS: ts, Participants: []uint64{1, 2}}); err != nil {
				b.Fatal(err)
			}
			if err := j.MarkDecisionResolved(ctx, id); err != nil {
				b.Fatal(err)
			}
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			unresolved, err := j.ListUnresolvedDecisions(ctx)
			if err != nil || len(unresolved) != 0 {
				b.Fatalf("unexpected unresolved: %v %v", unresolved, err)
			}
		}
	})
}

func TestReadBatchAndScanPrefixWithMemoryBatchReader(t *testing.T) {
	ctx := context.Background()
	coord, _, participants, clock := newTestCoordinator(t, nil, 0, IsolationSerializable)
	ts := clock.Now()
	participants.DirectPut(1, []byte("p:1"), []byte("one"), ts)
	participants.DirectPut(1, []byte("p:2"), []byte("two"), ts)
	participants.DirectPut(1, []byte("p:3"), []byte("three"), ts)

	tx, _ := coord.Begin(ctx)
	defer func() { _ = tx.Rollback(ctx) }()
	_ = tx.Put(ctx, 1, []byte("p:2"), []byte("two-staged"))
	_ = tx.Delete(ctx, 1, []byte("p:3"))
	_ = tx.Put(ctx, 1, []byte("p:4"), []byte("four-staged"))

	vals, founds, err := tx.ReadBatch(ctx, 1, [][]byte{[]byte("p:1"), []byte("p:2"), []byte("p:3"), []byte("p:4"), []byte("p:missing")})
	if err != nil {
		t.Fatalf("ReadBatch: %v", err)
	}
	wantVals := []string{"one", "two-staged", "", "four-staged", ""}
	wantFound := []bool{true, true, false, true, false}
	for i := range wantVals {
		if founds[i] != wantFound[i] || !bytes.Equal(vals[i], []byte(wantVals[i])) {
			t.Fatalf("idx %d: got (%q, %v), want (%q, %v)", i, vals[i], founds[i], wantVals[i], wantFound[i])
		}
	}
}
