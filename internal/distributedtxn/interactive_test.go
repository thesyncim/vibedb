package distributedtxn

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func newTestCoordinator(t *testing.T, physical hlc.PhysicalClock, maxOffset time.Duration, iso IsolationLevel) (*InteractiveCoordinator, *MemoryDecisionStore, *MemoryParticipantStore, *hlc.Clock) {
	t.Helper()
	clock := hlc.NewClock(physical, maxOffset)
	decisions := NewMemoryDecisionStore()
	participants := NewMemoryParticipantStore()
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        clock,
		Decisions:    decisions,
		Participants: participants,
		Isolation:    iso,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	return coord, decisions, participants, clock
}

func TestInteractiveConfigValidation(t *testing.T) {
	clock := hlc.NewClock(nil, hlc.DefaultMaxOffset)
	dec := NewMemoryDecisionStore()
	part := NewMemoryParticipantStore()

	if _, err := NewInteractiveCoordinator(InteractiveConfig{Decisions: dec, Participants: part}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for nil clock, got %v", err)
	}
	if _, err := NewInteractiveCoordinator(InteractiveConfig{Clock: clock, Participants: part}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for nil decisions, got %v", err)
	}
	if _, err := NewInteractiveCoordinator(InteractiveConfig{Clock: clock, Decisions: dec}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for nil participants, got %v", err)
	}
}

func TestInteractiveMultiShardCRUDCommitAndRollback(t *testing.T) {
	ctx := context.Background()
	coord, _, participants, _ := newTestCoordinator(t, nil, 50*time.Millisecond, IsolationSerializable)

	// 1. Multi-shard BEGIN -> PUT -> READ (read-your-writes) -> DELETE -> COMMIT across 5 shards.
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	for gid := uint64(1); gid <= 5; gid++ {
		key := []byte("k")
		val := []byte{byte('a' + gid)}
		if err := tx.Put(ctx, gid, key, val); err != nil {
			t.Fatalf("Put(g=%d): %v", gid, err)
		}
		got, found, err := tx.Read(ctx, gid, key)
		if err != nil || !found || !bytes.Equal(got, val) {
			t.Fatalf("read-your-writes g=%d: got=%q found=%v err=%v", gid, got, found, err)
		}
	}
	// Stage a key and then delete it within the same transaction (read-your-deletes).
	if err := tx.Put(ctx, 3, []byte("ephemeral"), []byte("temp")); err != nil {
		t.Fatalf("Put ephemeral: %v", err)
	}
	if err := tx.Delete(ctx, 3, []byte("ephemeral")); err != nil {
		t.Fatalf("Delete ephemeral: %v", err)
	}
	if got, found, err := tx.Read(ctx, 3, []byte("ephemeral")); err != nil || found || got != nil {
		t.Fatalf("read-your-delete failed: got=%q found=%v err=%v", got, found, err)
	}

	commitTS, err := tx.Commit(ctx)
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if commitTS.IsEmpty() {
		t.Fatal("expected non-empty commitTS")
	}

	// Post-commit operations must fail with ErrTxnClosed.
	if _, _, err := tx.Read(ctx, 1, []byte("k")); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("expected ErrTxnClosed on Read after Commit, got %v", err)
	}
	if err := tx.Put(ctx, 1, []byte("k"), []byte("z")); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("expected ErrTxnClosed on Put after Commit, got %v", err)
	}
	if _, err := tx.Commit(ctx); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("expected ErrTxnClosed on second Commit, got %v", err)
	}
	if err := tx.Rollback(ctx); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("expected ErrTxnClosed on Rollback after Commit, got %v", err)
	}

	// Verify all 5 shards committed cleanly with zero lingering intents.
	for gid := uint64(1); gid <= 5; gid++ {
		if n := participants.PendingIntentCount(gid); n != 0 {
			t.Fatalf("shard %d has %d lingering intents", gid, n)
		}
	}

	// 2. New transaction reads committed values, stages mutations across 4 shards, then ROLLBACK.
	tx2, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx2: %v", err)
	}
	for gid := uint64(1); gid <= 5; gid++ {
		got, found, err := tx2.Read(ctx, gid, []byte("k"))
		want := []byte{byte('a' + gid)}
		if err != nil || !found || !bytes.Equal(got, want) {
			t.Fatalf("tx2 Read(g=%d): got=%q found=%v err=%v want=%q", gid, got, found, err, want)
		}
	}
	for gid := uint64(1); gid <= 4; gid++ {
		if err := tx2.Put(ctx, gid, []byte("k"), []byte("rolled-back")); err != nil {
			t.Fatalf("tx2 Put(g=%d): %v", gid, err)
		}
	}
	if err := tx2.Rollback(ctx); err != nil {
		t.Fatalf("tx2 Rollback: %v", err)
	}
	// Second Rollback is idempotent.
	if err := tx2.Rollback(ctx); err != nil {
		t.Fatalf("tx2 second Rollback should be idempotent, got %v", err)
	}

	// Verify original values remain untouched.
	tx3, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx3: %v", err)
	}
	for gid := uint64(1); gid <= 5; gid++ {
		got, found, err := tx3.Read(ctx, gid, []byte("k"))
		want := []byte{byte('a' + gid)}
		if err != nil || !found || !bytes.Equal(got, want) {
			t.Fatalf("tx3 Read(g=%d): got=%q found=%v err=%v want=%q", gid, got, found, err, want)
		}
	}
	if _, err := tx3.Commit(ctx); err != nil {
		t.Fatalf("tx3 read-only Commit: %v", err)
	}
}

func TestInteractiveSavepointsMultiShard(t *testing.T) {
	ctx := context.Background()
	coord, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)

	// Seed shard 1 key "x" = "v0".
	seedTx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin seed: %v", err)
	}
	if err := seedTx.Put(ctx, 1, []byte("x"), []byte("v0")); err != nil {
		t.Fatalf("seed Put: %v", err)
	}
	if _, err := seedTx.Commit(ctx); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := tx.Savepoint(context.Background(), ""); !errors.Is(err, ErrInvalidSavepoint) {
		t.Fatalf("expected ErrInvalidSavepoint, got %v", err)
	}
	if err := tx.RollbackTo(context.Background(), "missing"); !errors.Is(err, ErrSavepointNotFound) {
		t.Fatalf("expected ErrSavepointNotFound, got %v", err)
	}

	if err := tx.Put(ctx, 1, []byte("x"), []byte("v1")); err != nil {
		t.Fatalf("Put v1: %v", err)
	}
	if err := tx.Savepoint(context.Background(), "sp1"); err != nil {
		t.Fatalf("Savepoint sp1: %v", err)
	}
	if err := tx.Put(ctx, 1, []byte("x"), []byte("v2")); err != nil {
		t.Fatalf("Put v2: %v", err)
	}
	if err := tx.Put(ctx, 2, []byte("y"), []byte("y1")); err != nil {
		t.Fatalf("Put y1: %v", err)
	}
	if err := tx.Savepoint(context.Background(), "sp2"); err != nil {
		t.Fatalf("Savepoint sp2: %v", err)
	}
	if err := tx.Delete(ctx, 1, []byte("x")); err != nil {
		t.Fatalf("Delete x: %v", err)
	}
	if err := tx.Put(ctx, 3, []byte("z"), []byte("z1")); err != nil {
		t.Fatalf("Put z1: %v", err)
	}

	// Roll back to sp2: z disappears, x returns to v2, y remains y1.
	if err := tx.RollbackTo(context.Background(), "sp2"); err != nil {
		t.Fatalf("RollbackTo sp2: %v", err)
	}
	if got, found, err := tx.Read(ctx, 1, []byte("x")); err != nil || !found || string(got) != "v2" {
		t.Fatalf("after RollbackTo sp2 x=%q found=%v err=%v", got, found, err)
	}
	if got, found, err := tx.Read(ctx, 2, []byte("y")); err != nil || !found || string(got) != "y1" {
		t.Fatalf("after RollbackTo sp2 y=%q found=%v err=%v", got, found, err)
	}
	if _, found, err := tx.Read(ctx, 3, []byte("z")); err != nil || found {
		t.Fatalf("after RollbackTo sp2 z should not exist, found=%v err=%v", found, err)
	}

	// Roll back to sp1: y disappears, x returns to v1, sp2 is discarded.
	if err := tx.RollbackTo(context.Background(), "sp1"); err != nil {
		t.Fatalf("RollbackTo sp1: %v", err)
	}
	if err := tx.RollbackTo(context.Background(), "sp2"); !errors.Is(err, ErrSavepointNotFound) {
		t.Fatalf("expected sp2 to be discarded after RollbackTo sp1, got %v", err)
	}
	if got, found, err := tx.Read(ctx, 1, []byte("x")); err != nil || !found || string(got) != "v1" {
		t.Fatalf("after RollbackTo sp1 x=%q found=%v err=%v", got, found, err)
	}
	if _, found, err := tx.Read(ctx, 2, []byte("y")); err != nil || found {
		t.Fatalf("after RollbackTo sp1 y should not exist, found=%v err=%v", found, err)
	}

	// sp1 remains active and can be rolled back to again, then released.
	if err := tx.Put(ctx, 4, []byte("w"), []byte("w1")); err != nil {
		t.Fatalf("Put w1: %v", err)
	}
	if err := tx.RollbackTo(context.Background(), "sp1"); err != nil {
		t.Fatalf("second RollbackTo sp1: %v", err)
	}
	if _, found, err := tx.Read(ctx, 4, []byte("w")); err != nil || found {
		t.Fatalf("after second RollbackTo sp1 w should not exist, found=%v err=%v", found, err)
	}
	if err := tx.ReleaseSavepoint(context.Background(), "sp1"); err != nil {
		t.Fatalf("ReleaseSavepoint sp1: %v", err)
	}
	if err := tx.RollbackTo(context.Background(), "sp1"); !errors.Is(err, ErrSavepointNotFound) {
		t.Fatalf("expected ErrSavepointNotFound after ReleaseSavepoint, got %v", err)
	}

	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Verify final committed state across all 4 shards.
	checkTx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin checkTx: %v", err)
	}
	if got, found, err := checkTx.Read(ctx, 1, []byte("x")); err != nil || !found || string(got) != "v1" {
		t.Fatalf("final x=%q found=%v err=%v", got, found, err)
	}
	for _, tc := range []struct {
		g uint64
		k string
	}{{2, "y"}, {3, "z"}, {4, "w"}} {
		if _, found, err := checkTx.Read(ctx, tc.g, []byte(tc.k)); err != nil || found {
			t.Fatalf("final shard %d key %q should not exist", tc.g, tc.k)
		}
	}
	_ = checkTx.Rollback(ctx)
}

func TestInteractiveGlobalMVCCNoFracturedReads(t *testing.T) {
	ctx := context.Background()
	coord, _, _, _ := newTestCoordinator(t, nil, 25*time.Millisecond, IsolationSerializable)

	// Seed Shard 1 and Shard 2 with paired value 0.
	seed, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin seed: %v", err)
	}
	var zero [8]byte
	if err := seed.Put(ctx, 1, []byte("pair"), zero[:]); err != nil {
		t.Fatalf("seed Put 1: %v", err)
	}
	if err := seed.Put(ctx, 2, []byte("pair"), zero[:]); err != nil {
		t.Fatalf("seed Put 2: %v", err)
	}
	if _, err := seed.Commit(ctx); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	const writerIterations = 250
	var verifiedSnapshots atomic.Int64
	var done atomic.Bool
	var wg sync.WaitGroup

	// Concurrent writer atomically updates Shard 1 and Shard 2 to identical values (i, i).
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer done.Store(true)
		var buf [8]byte
		// Keep writing until a reader has checked a snapshot.
		for i := uint64(1); i <= writerIterations || verifiedSnapshots.Load() == 0 && !t.Failed(); i++ {
			binary.LittleEndian.PutUint64(buf[:], i)
			for {
				wtx, err := coord.Begin(ctx)
				if err != nil {
					t.Errorf("writer Begin: %v", err)
					return
				}
				if err := wtx.Put(ctx, 1, []byte("pair"), buf[:]); err != nil {
					_ = wtx.Rollback(ctx)
					t.Errorf("writer Put 1: %v", err)
					return
				}
				if err := wtx.Put(ctx, 2, []byte("pair"), buf[:]); err != nil {
					_ = wtx.Rollback(ctx)
					t.Errorf("writer Put 2: %v", err)
					return
				}
				if _, err := wtx.Commit(ctx); err != nil {
					if errors.Is(err, ErrWriteConflict) || errors.Is(err, ErrSerializationFailure) {
						continue
					}
					t.Errorf("writer Commit: %v", err)
					return
				}
				break
			}
		}
	}()

	// 4 concurrent interactive readers continuously read Shard 1 then Shard 2 and
	// assert they NEVER observe a fractured read (val1 != val2).
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !done.Load() {
				rtx, err := coord.Begin(ctx)
				if err != nil {
					t.Errorf("reader Begin: %v", err)
					return
				}
				v1, f1, err := rtx.Read(ctx, 1, []byte("pair"))
				if err != nil {
					_ = rtx.Rollback(ctx)
					if errors.Is(err, ErrTxnRestartRequired) || errors.Is(err, ErrWriteConflict) {
						continue
					}
					t.Errorf("reader Read 1: %v", err)
					return
				}
				v2, f2, err := rtx.Read(ctx, 2, []byte("pair"))
				if err != nil {
					_ = rtx.Rollback(ctx)
					if errors.Is(err, ErrTxnRestartRequired) || errors.Is(err, ErrWriteConflict) {
						continue
					}
					t.Errorf("reader Read 2: %v", err)
					return
				}
				_, _ = rtx.Commit(ctx)
				if !f1 || !f2 {
					t.Errorf("expected both keys found: f1=%v f2=%v", f1, f2)
					return
				}
				n1 := binary.LittleEndian.Uint64(v1)
				n2 := binary.LittleEndian.Uint64(v2)
				if n1 != n2 {
					t.Errorf("FRACTURED READ DETECTED: shard1=%d shard2=%d", n1, n2)
					return
				}
				verifiedSnapshots.Add(1)
			}
		}()
	}

	wg.Wait()
	if verifiedSnapshots.Load() == 0 {
		t.Fatal("expected at least one verified snapshot read")
	}
}

func TestInteractiveReadUncertaintyRestart(t *testing.T) {
	ctx := context.Background()
	var nowNS atomic.Int64
	nowNS.Store(1_000_000_000) // 1s

	coord, _, participants, _ := newTestCoordinator(t, func() int64 { return nowNS.Load() }, 100*time.Millisecond, IsolationSerializable)

	baseTS := hlc.Timestamp{WallTime: 900_000_000, Logical: 0}
	participants.DirectPut(1, []byte("a"), []byte("a0"), baseTS)
	participants.DirectPut(2, []byte("b"), []byte("b0"), baseTS)

	// Case 1: Safe in-place ReadTS bump when no prior reads or writes exist.
	tx1, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx1: %v", err)
	}
	origCut := tx1.ReadCut()
	uncertainTS := origCut.ReadTS.Add(int64(20*time.Millisecond), 0)
	participants.DirectPut(1, []byte("a"), []byte("a_uncertain"), uncertainTS)

	val, found, err := tx1.Read(ctx, 1, []byte("a"))
	if err != nil || !found || string(val) != "a_uncertain" {
		t.Fatalf("expected safe in-place restart to read a_uncertain, got val=%q found=%v err=%v", val, found, err)
	}
	if !tx1.ReadCut().ReadTS.Equal(uncertainTS) {
		t.Fatalf("expected ReadCut.ReadTS to advance to %v, got %v", uncertainTS, tx1.ReadCut().ReadTS)
	}
	if !tx1.ReadCut().MaxTS.Equal(origCut.MaxTS) {
		t.Fatalf("expected ReadCut.MaxTS to stay fixed at %v, got %v", origCut.MaxTS, tx1.ReadCut().MaxTS)
	}
	_ = tx1.Rollback(ctx)

	// Case 2: Prior read already occurred -> ReadUncertainRestart on another shard MUST return ErrTxnRestartRequired.
	nowNS.Store(2_000_000_000)
	tx2, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx2: %v", err)
	}
	if val, found, err := tx2.Read(ctx, 1, []byte("a")); err != nil || !found || string(val) != "a_uncertain" {
		t.Fatalf("tx2 initial read: val=%q found=%v err=%v", val, found, err)
	}
	// Concurrent write lands on shard 2 inside tx2's uncertainty window.
	uncertainTS2 := tx2.ReadCut().ReadTS.Add(int64(30*time.Millisecond), 0)
	participants.DirectPut(2, []byte("b"), []byte("b_uncertain"), uncertainTS2)

	_, _, err = tx2.Read(ctx, 2, []byte("b"))
	if !errors.Is(err, ErrTxnRestartRequired) {
		t.Fatalf("expected ErrTxnRestartRequired after prior read, got %v", err)
	}
	var rre *RestartRequiredError
	if !errors.As(err, &rre) || !rre.ObservedTS.Equal(uncertainTS2) {
		t.Fatalf("expected RestartRequiredError with ObservedTS=%v, got %#v", uncertainTS2, rre)
	}
	_ = tx2.Rollback(ctx)

	// Case 3: Write strictly beyond MaxTS is ReadInvisible; reader observes older committed version.
	nowNS.Store(3_000_000_000)
	tx3, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx3: %v", err)
	}
	futureTS := tx3.ReadCut().MaxTS.Add(int64(50*time.Millisecond), 0)
	participants.DirectPut(2, []byte("b"), []byte("b_future"), futureTS)

	val, found, err = tx3.Read(ctx, 2, []byte("b"))
	if err != nil || !found || string(val) != "b_uncertain" {
		t.Fatalf("expected ReadInvisible to skip future write and return b_uncertain, got val=%q found=%v err=%v", val, found, err)
	}
	_ = tx3.Rollback(ctx)
}

func TestInteractiveWriteConflictAndWriteSkewPrevention(t *testing.T) {
	ctx := context.Background()

	// Part A: Write-write conflict detection.
	t.Run("WriteWriteConflict", func(t *testing.T) {
		coord, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
		tx1, _ := coord.Begin(ctx)
		tx2, _ := coord.Begin(ctx)

		_ = tx1.Put(ctx, 1, []byte("k"), []byte("v1"))
		_ = tx1.Put(ctx, 2, []byte("k2"), []byte("v1"))
		if _, err := tx1.Commit(ctx); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}

		_ = tx2.Put(ctx, 1, []byte("k"), []byte("v2"))
		_ = tx2.Put(ctx, 2, []byte("k2"), []byte("v2"))
		if _, err := tx2.Commit(ctx); !errors.Is(err, ErrWriteConflict) {
			t.Fatalf("expected ErrWriteConflict for tx2, got %v", err)
		}
	})

	// Part B: Write-skew prevented under IsolationSerializable.
	t.Run("WriteSkewPreventedSerializable", func(t *testing.T) {
		coord, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
		seed, _ := coord.Begin(ctx)
		_ = seed.Put(ctx, 1, []byte("a"), []byte("1"))
		_ = seed.Put(ctx, 2, []byte("b"), []byte("1"))
		if _, err := seed.Commit(ctx); err != nil {
			t.Fatalf("seed Commit: %v", err)
		}

		tx1, _ := coord.Begin(ctx)
		tx2, _ := coord.Begin(ctx)

		// Both read a=1 and b=1.
		_, _, _ = tx1.Read(ctx, 1, []byte("a"))
		_, _, _ = tx1.Read(ctx, 2, []byte("b"))
		_, _, _ = tx2.Read(ctx, 1, []byte("a"))
		_, _, _ = tx2.Read(ctx, 2, []byte("b"))

		// tx1 writes a=0 on shard 1; tx2 writes b=0 on shard 2.
		_ = tx1.Put(ctx, 1, []byte("a"), []byte("0"))
		_ = tx2.Put(ctx, 2, []byte("b"), []byte("0"))

		if _, err := tx1.Commit(ctx); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}
		if _, err := tx2.Commit(ctx); !errors.Is(err, ErrSerializationFailure) {
			t.Fatalf("expected ErrSerializationFailure on write-skew, got %v", err)
		}
	})

	// Part C: Snapshot Isolation permits write-skew when explicitly selected.
	t.Run("WriteSkewAllowedUnderSnapshotIsolation", func(t *testing.T) {
		coord, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSnapshot)
		seed, _ := coord.Begin(ctx)
		_ = seed.Put(ctx, 1, []byte("a"), []byte("1"))
		_ = seed.Put(ctx, 2, []byte("b"), []byte("1"))
		if _, err := seed.Commit(ctx); err != nil {
			t.Fatalf("seed Commit: %v", err)
		}

		tx1, _ := coord.Begin(ctx)
		tx2, _ := coord.Begin(ctx)
		_, _, _ = tx1.Read(ctx, 1, []byte("a"))
		_, _, _ = tx1.Read(ctx, 2, []byte("b"))
		_, _, _ = tx2.Read(ctx, 1, []byte("a"))
		_, _, _ = tx2.Read(ctx, 2, []byte("b"))

		_ = tx1.Put(ctx, 1, []byte("a"), []byte("0"))
		_ = tx2.Put(ctx, 2, []byte("b"), []byte("0"))

		if _, err := tx1.Commit(ctx); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}
		if _, err := tx2.Commit(ctx); err != nil {
			t.Fatalf("tx2 Commit under Snapshot Isolation should succeed, got %v", err)
		}
	})
}

func TestInteractiveCoordinatorCrashRecovery(t *testing.T) {
	ctx := context.Background()
	coord, decisions, participants, clock := newTestCoordinator(t, nil, 0, IsolationSerializable)

	// Scenario 1: Coordinator crashes while decision is PENDING and intents are staged across 4 shards.
	pendingTxnID := uint64(9001)
	pendingCommitTS := clock.Now()
	groups := []uint64{1, 2, 3, 4}
	if err := decisions.PutDecision(ctx, DecisionRecord{
		TxnID:        pendingTxnID,
		Status:       TxnDecisionPending,
		CommitTS:     pendingCommitTS,
		Participants: groups,
	}); err != nil {
		t.Fatalf("PutDecision PENDING: %v", err)
	}
	for _, gid := range groups {
		if err := participants.StageIntents(ctx, gid, pendingTxnID, pendingCommitTS.Prev(), pendingCommitTS, []WriteIntent{
			{Op: WriteOpPut, Key: []byte("crash-pending"), Value: []byte("never-visible")},
		}); err != nil {
			t.Fatalf("StageIntents g=%d: %v", gid, err)
		}
	}

	// Reader hitting a PENDING intent must get ErrWriteConflict.
	rtx, _ := coord.Begin(ctx)
	if _, _, err := rtx.Read(ctx, 1, []byte("crash-pending")); !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("expected ErrWriteConflict on PENDING intent, got %v", err)
	}
	_ = rtx.Rollback(ctx)

	// Dead-coordinator recovery transitions PENDING -> ABORTED and cleans up all 4 shards.
	status, err := coord.RecoverTransaction(ctx, pendingTxnID)
	if err != nil || status != TxnDecisionAborted {
		t.Fatalf("RecoverTransaction pending: status=%v err=%v", status, err)
	}
	for _, gid := range groups {
		if n := participants.PendingIntentCount(gid); n != 0 {
			t.Fatalf("shard %d still has %d pending intents after abort recovery", gid, n)
		}
	}
	// Late zombie coordinator trying to commit must be rejected with ErrDecisionConflict.
	if err := decisions.PutDecision(ctx, DecisionRecord{
		TxnID:        pendingTxnID,
		Status:       TxnDecisionCommitted,
		CommitTS:     pendingCommitTS,
		Participants: groups,
	}); !errors.Is(err, ErrDecisionConflict) {
		t.Fatalf("expected ErrDecisionConflict for zombie commit, got %v", err)
	}

	// Scenario 2: Coordinator crashes AFTER durable COMMITTED decision, leaving intents unresolved.
	committedTxnID := uint64(9002)
	committedTS := clock.Now()
	if err := decisions.PutDecision(ctx, DecisionRecord{
		TxnID:        committedTxnID,
		Status:       TxnDecisionPending,
		CommitTS:     committedTS,
		Participants: groups,
	}); err != nil {
		t.Fatalf("PutDecision PENDING 9002: %v", err)
	}
	for _, gid := range groups {
		if err := participants.StageIntents(ctx, gid, committedTxnID, committedTS.Prev(), committedTS, []WriteIntent{
			{Op: WriteOpPut, Key: []byte("crash-committed"), Value: []byte("must-roll-forward")},
		}); err != nil {
			t.Fatalf("StageIntents 9002 g=%d: %v", gid, err)
		}
	}
	if err := decisions.PutDecision(ctx, DecisionRecord{
		TxnID:        committedTxnID,
		Status:       TxnDecisionCommitted,
		CommitTS:     committedTS,
		Participants: groups,
	}); err != nil {
		t.Fatalf("PutDecision COMMITTED 9002: %v", err)
	}

	// First test reader-driven intent resolution on shard 1 before recovery runs.
	rtx2, _ := coord.Begin(ctx)
	val, found, err := rtx2.Read(ctx, 1, []byte("crash-committed"))
	if err != nil || !found || string(val) != "must-roll-forward" {
		t.Fatalf("expected reader-driven roll-forward on shard 1, got val=%q found=%v err=%v", val, found, err)
	}
	_ = rtx2.Rollback(ctx)

	// Now run RecoverTransaction to roll forward remaining shards 2..4.
	status, err = coord.RecoverTransaction(ctx, committedTxnID)
	if err != nil || status != TxnDecisionCommitted {
		t.Fatalf("RecoverTransaction committed: status=%v err=%v", status, err)
	}
	for _, gid := range groups {
		if n := participants.PendingIntentCount(gid); n != 0 {
			t.Fatalf("shard %d still has %d pending intents after commit recovery", gid, n)
		}
		checkTx, _ := coord.Begin(ctx)
		v, ok, rerr := checkTx.Read(ctx, gid, []byte("crash-committed"))
		_ = checkTx.Rollback(ctx)
		if rerr != nil || !ok || string(v) != "must-roll-forward" {
			t.Fatalf("shard %d after commit recovery: val=%q ok=%v err=%v", gid, v, ok, rerr)
		}
	}
}

func TestInteractiveBoundedLimits(t *testing.T) {
	ctx := context.Background()
	clock := hlc.NewClock(nil, 0)
	decisions := NewMemoryDecisionStore()
	participants := NewMemoryParticipantStore()

	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        clock,
		Decisions:    decisions,
		Participants: participants,
		MaxGroups:    2,
		MaxKeys:      3,
		MaxBytes:     16,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}

	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := tx.Put(ctx, 1, []byte("k1"), []byte("1234")); err != nil {
		t.Fatalf("Put k1: %v", err)
	}
	if err := tx.Put(ctx, 2, []byte("k2"), []byte("1234")); err != nil {
		t.Fatalf("Put k2: %v", err)
	}
	// Third group exceeds MaxGroups=2.
	if err := tx.Put(ctx, 3, []byte("k3"), []byte("1")); !errors.Is(err, ErrTxnLimitExceeded) {
		t.Fatalf("expected ErrTxnLimitExceeded on MaxGroups, got %v", err)
	}
	// Exceeding MaxBytes=16 (currently 12 bytes).
	if err := tx.Put(ctx, 1, []byte("k3"), []byte("123456")); !errors.Is(err, ErrTxnLimitExceeded) {
		t.Fatalf("expected ErrTxnLimitExceeded on MaxBytes, got %v", err)
	}
	// Savepoint + add 3rd key -> hits MaxKeys=3 on 4th key -> RollbackTo frees quota.
	if err := tx.Savepoint(context.Background(), "sp"); err != nil {
		t.Fatalf("Savepoint: %v", err)
	}
	if err := tx.Put(ctx, 1, []byte("k3"), []byte("ab")); err != nil {
		t.Fatalf("Put k3: %v", err)
	}
	if err := tx.Put(ctx, 1, []byte("k4"), []byte("c")); !errors.Is(err, ErrTxnLimitExceeded) {
		t.Fatalf("expected ErrTxnLimitExceeded on MaxKeys, got %v", err)
	}
	if err := tx.RollbackTo(context.Background(), "sp"); err != nil {
		t.Fatalf("RollbackTo: %v", err)
	}
	// Quota reclaimed; k4 now succeeds.
	if err := tx.Put(ctx, 1, []byte("k4"), []byte("cd")); err != nil {
		t.Fatalf("Put k4 after RollbackTo should succeed, got %v", err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

func TestInteractiveBinaryCodecs(t *testing.T) {
	rec := DecisionRecord{
		TxnID:        42,
		Status:       TxnDecisionCommitted,
		CommitTS:     hlc.Timestamp{WallTime: 1700000000000, Logical: 7},
		Participants: []uint64{1, 4, 9, 16},
	}
	encoded, err := AppendDecisionRecord(nil, rec)
	if err != nil {
		t.Fatalf("AppendDecisionRecord: %v", err)
	}
	decoded, err := DecodeDecisionRecord(encoded)
	if err != nil {
		t.Fatalf("DecodeDecisionRecord: %v", err)
	}
	if decoded.TxnID != rec.TxnID || decoded.Status != rec.Status || !decoded.CommitTS.Equal(rec.CommitTS) || len(decoded.Participants) != len(rec.Participants) {
		t.Fatalf("decoded mismatch: got %+v want %+v", decoded, rec)
	}
	for i := range rec.Participants {
		if decoded.Participants[i] != rec.Participants[i] {
			t.Fatalf("participant[%d] mismatch: got %d want %d", i, decoded.Participants[i], rec.Participants[i])
		}
	}

	// Corrupt CRC must fail.
	corrupt := bytes.Clone(encoded)
	corrupt[len(corrupt)-1] ^= 0xff
	if _, err := DecodeDecisionRecord(corrupt); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt on bad CRC, got %v", err)
	}

	// Unsorted participants must fail encoding.
	badRec := rec
	badRec.Participants = []uint64{5, 2}
	if _, err := AppendDecisionRecord(nil, badRec); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt on unsorted participants, got %v", err)
	}

	// IntentRecord round-trip & aliasing.
	irec := IntentRecord{
		TxnID:    77,
		GroupID:  3,
		CommitTS: hlc.Timestamp{WallTime: 1700000000123, Logical: 2},
		Op:       WriteOpPut,
		Key:      []byte("acct:100"),
		Value:    []byte("balance:500"),
	}
	ienc, err := AppendIntentRecord(nil, irec)
	if err != nil {
		t.Fatalf("AppendIntentRecord: %v", err)
	}
	idec, err := DecodeIntentRecord(ienc)
	if err != nil {
		t.Fatalf("DecodeIntentRecord: %v", err)
	}
	if idec.TxnID != irec.TxnID || idec.GroupID != irec.GroupID || idec.Op != irec.Op || !idec.CommitTS.Equal(irec.CommitTS) || !bytes.Equal(idec.Key, irec.Key) || !bytes.Equal(idec.Value, irec.Value) {
		t.Fatalf("intent decoded mismatch: got %+v want %+v", idec, irec)
	}

	// Delete intent with non-empty value must fail.
	badIntent := irec
	badIntent.Op = WriteOpDelete
	if _, err := AppendIntentRecord(nil, badIntent); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt on delete with value, got %v", err)
	}
}

func TestDecisionRecordDeltaVarintEncoding(t *testing.T) {
	// Verify 50-85%+ participant list size reduction vs fixed 8B/participant.
	participants16 := make([]uint64, 16)
	for i := range participants16 {
		participants16[i] = uint64(i + 1)
	}
	rec16 := DecisionRecord{
		TxnID:        99,
		Status:       TxnDecisionCommitted,
		CommitTS:     hlc.Timestamp{WallTime: 1700000000000, Logical: 5},
		Participants: participants16,
	}
	enc16, err := AppendDecisionRecord(nil, rec16)
	if err != nil {
		t.Fatalf("AppendDecisionRecord(16): %v", err)
	}
	participantPayloadBytes := len(enc16) - decisionHeaderBytes - decisionTrailerSize
	fixedBytes := len(participants16) * 8
	if participantPayloadBytes != 16 {
		t.Fatalf("16 consecutive participants encoded to %d bytes, want 16 (vs %d fixed)", participantPayloadBytes, fixedBytes)
	}
	// Verify zero-alloc decode with DecodeDecisionRecordInto.
	var scratch [32]uint64
	allocs := testing.AllocsPerRun(100, func() {
		dec, decErr := DecodeDecisionRecordInto(enc16, scratch[:0])
		if decErr != nil || len(dec.Participants) != 16 || dec.Participants[15] != 16 {
			t.Fatalf("DecodeDecisionRecordInto failed: %+v, %v", dec, decErr)
		}
	})
	if allocs != 0 {
		t.Fatalf("DecodeDecisionRecordInto allocs = %v, want 0", allocs)
	}

	// Boundary participant lists: empty, zero, MaxUint64, max delta.
	cases := [][]uint64{
		nil,
		{0},
		{^uint64(0)},
		{0, ^uint64(0)},
		{^uint64(0) - 1, ^uint64(0)},
		{1, 128, 16385, 1 << 30, 1 << 62},
	}
	for _, plist := range cases {
		rec := DecisionRecord{
			TxnID:        101,
			Status:       TxnDecisionPending,
			CommitTS:     hlc.Timestamp{WallTime: 1700000000001, Logical: 1},
			Participants: plist,
		}
		raw, err := AppendDecisionRecord(nil, rec)
		if err != nil {
			t.Fatalf("AppendDecisionRecord(%v): %v", plist, err)
		}
		dec, err := DecodeDecisionRecord(raw)
		if err != nil {
			t.Fatalf("DecodeDecisionRecord(%v): %v", plist, err)
		}
		if len(dec.Participants) != len(plist) {
			t.Fatalf("len mismatch for %v: got %v", plist, dec.Participants)
		}
		for i := range plist {
			if dec.Participants[i] != plist[i] {
				t.Fatalf("mismatch at %d for %v: got %d", i, plist, dec.Participants[i])
			}
		}
	}

	// Craft valid-CRC corrupt delta-uvarint payloads to verify fail-closed checks.
	buildWithBody := func(count uint32, body []byte) []byte {
		buf := make([]byte, decisionHeaderBytes+len(body)+decisionTrailerSize)
		copy(buf[0:4], decisionMagic[:])
		buf[4] = decisionFormatVersion
		buf[5] = byte(TxnDecisionCommitted)
		binary.LittleEndian.PutUint64(buf[8:16], 42)
		_ = (hlc.Timestamp{WallTime: 100, Logical: 1}).AppendBinary(buf[16:16])
		binary.LittleEndian.PutUint32(buf[28:32], count)
		copy(buf[decisionHeaderBytes:], body)
		bodyEnd := decisionHeaderBytes + len(body)
		binary.LittleEndian.PutUint32(buf[bodyEnd:], crc32.Checksum(buf[:bodyEnd], castagnoli))
		return buf
	}

	corruptCases := []struct {
		name  string
		count uint32
		body  []byte
	}{
		{"overlong_varint", 1, []byte{0x81, 0x00}},
		{"duplicate_zero_delta", 2, []byte{0x05, 0x00}},
		{"uint64_delta_overflow", 2, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 0x01}},
		{"trailing_extra_byte", 1, []byte{0x01, 0x02}},
		{"truncated_varint", 1, []byte{0x80}},
		{"zero_count_with_body", 0, []byte{0x01}},
	}
	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			raw := buildWithBody(tc.count, tc.body)
			if _, err := DecodeDecisionRecord(raw); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("%s: got err=%v, want ErrCorrupt", tc.name, err)
			}
		})
	}
}

func TestDecisionRecordMaxParticipantsAndBounds(t *testing.T) {
	// MaxDecisionParticipants (4096) with mixed small & large deltas, zero-alloc decode.
	plist := make([]uint64, MaxDecisionParticipants)
	for i := range plist {
		plist[i] = uint64(i)*3 + 1
	}
	rec := DecisionRecord{
		TxnID:        7777,
		Status:       TxnDecisionCommitted,
		CommitTS:     hlc.Timestamp{WallTime: 1700000000123, Logical: 9},
		Participants: plist,
	}
	raw, err := AppendDecisionRecord(nil, rec)
	if err != nil {
		t.Fatalf("AppendDecisionRecord(max): %v", err)
	}
	payloadLen := len(raw) - decisionHeaderBytes - decisionTrailerSize
	if payloadLen != MaxDecisionParticipants {
		t.Fatalf("4096 small-delta participants encoded to %d bytes, want %d (vs %d fixed)",
			payloadLen, MaxDecisionParticipants, MaxDecisionParticipants*8)
	}

	scratch := make([]uint64, 0, MaxDecisionParticipants)
	allocs := testing.AllocsPerRun(50, func() {
		dec, decErr := DecodeDecisionRecordInto(raw, scratch)
		if decErr != nil || len(dec.Participants) != MaxDecisionParticipants ||
			dec.Participants[0] != plist[0] || dec.Participants[MaxDecisionParticipants-1] != plist[MaxDecisionParticipants-1] {
			t.Fatalf("DecodeDecisionRecordInto(max) failed: len=%d err=%v", len(dec.Participants), decErr)
		}
	})
	if allocs != 0 {
		t.Fatalf("DecodeDecisionRecordInto(max) allocs = %v, want 0", allocs)
	}

	// Crafted max-width 4096 * 10-byte uvarint payload with valid CRC must fail closed with ErrCorrupt.
	maxBody := make([]byte, MaxDecisionParticipants*binary.MaxVarintLen64)
	for i := range MaxDecisionParticipants {
		off := i * binary.MaxVarintLen64
		// Encode MaxUint64 (10 bytes) repeatedly -> overflows uint64 on participant 1.
		for b := range 9 {
			maxBody[off+b] = 0xff
		}
		maxBody[off+9] = 0x01
	}
	corrupt := make([]byte, decisionHeaderBytes+len(maxBody)+decisionTrailerSize)
	copy(corrupt[0:4], decisionMagic[:])
	corrupt[4] = decisionFormatVersion
	corrupt[5] = byte(TxnDecisionCommitted)
	binary.LittleEndian.PutUint64(corrupt[8:16], 8888)
	_ = (hlc.Timestamp{WallTime: 100, Logical: 1}).AppendBinary(corrupt[16:16])
	binary.LittleEndian.PutUint32(corrupt[28:32], MaxDecisionParticipants)
	copy(corrupt[decisionHeaderBytes:], maxBody)
	bodyEnd := decisionHeaderBytes + len(maxBody)
	binary.LittleEndian.PutUint32(corrupt[bodyEnd:], crc32.Checksum(corrupt[:bodyEnd], castagnoli))

	if _, err := DecodeDecisionRecordInto(corrupt, scratch); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("crafted 4096*10B overflow payload: got err=%v, want ErrCorrupt", err)
	}
}

func FuzzInteractiveBinaryCodecs(f *testing.F) {
	rec := DecisionRecord{
		TxnID:        1,
		Status:       TxnDecisionPending,
		CommitTS:     hlc.Timestamp{WallTime: 123456, Logical: 1},
		Participants: []uint64{1, 2, 3},
	}
	if b, err := AppendDecisionRecord(nil, rec); err == nil {
		f.Add(b)
	}
	irec := IntentRecord{
		TxnID:    2,
		GroupID:  1,
		CommitTS: hlc.Timestamp{WallTime: 123456, Logical: 2},
		Op:       WriteOpPut,
		Key:      []byte("k"),
		Value:    []byte("v"),
	}
	if b, err := AppendIntentRecord(nil, irec); err == nil {
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var scratch [8]uint64
		if dec, err := DecodeDecisionRecordInto(data, scratch[:0]); err == nil {
			reenc, err := AppendDecisionRecord(nil, dec)
			if err != nil {
				t.Fatalf("re-encode valid DecisionRecord failed: %v", err)
			}
			if !bytes.Equal(data, reenc) {
				t.Fatalf("DecisionRecord canonical round-trip mismatch")
			}
		}
		if idec, err := DecodeIntentRecord(data); err == nil {
			reenc, err := AppendIntentRecord(nil, idec)
			if err != nil {
				t.Fatalf("re-encode valid IntentRecord failed: %v", err)
			}
			if !bytes.Equal(data, reenc) {
				t.Fatalf("IntentRecord canonical round-trip mismatch")
			}
		}
	})
}

func TestInteractiveConcurrentTransfersConservationRace(t *testing.T) {
	ctx := context.Background()
	coord, _, participants, _ := newTestCoordinator(t, nil, 20*time.Millisecond, IsolationSerializable)

	const (
		numShards         = 8
		numAccounts       = 16
		initialBalance    = int64(1000)
		expectedTotal     = int64(numAccounts) * initialBalance
		numWorkers        = 8
		transfersPerGroup = 40
	)

	accountShard := func(acct int) uint64 { return uint64(acct%numShards) + 1 }
	accountKey := func(acct int) []byte { return []byte{byte('A'), byte(acct)} }
	encodeBal := func(v int64) []byte {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(v))
		return b[:]
	}
	decodeBal := func(b []byte) int64 {
		return int64(binary.LittleEndian.Uint64(b))
	}

	// Seed initial balances across all 8 shards.
	seed, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin seed: %v", err)
	}
	for a := 0; a < numAccounts; a++ {
		if err := seed.Put(ctx, accountShard(a), accountKey(a), encodeBal(initialBalance)); err != nil {
			t.Fatalf("seed Put acct %d: %v", a, err)
		}
	}
	if _, err := seed.Commit(ctx); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	var done atomic.Bool
	var committedTransfers atomic.Int64
	var auditSnapshots atomic.Int64
	var wg sync.WaitGroup

	// Concurrent transfer workers across N shards.
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(workerID+1), 0x5eed))
			for i := 0; i < transfersPerGroup; i++ {
				from := rng.IntN(numAccounts)
				to := rng.IntN(numAccounts - 1)
				if to >= from {
					to++
				}
				amount := int64(rng.IntN(50) + 1)

				for attempt := 0; attempt < 200; attempt++ {
					tx, err := coord.Begin(ctx)
					if err != nil {
						t.Errorf("worker %d Begin: %v", workerID, err)
						return
					}
					fb, fok, err := tx.Read(ctx, accountShard(from), accountKey(from))
					if err != nil {
						_ = tx.Rollback(ctx)
						if isRetryableTxnErr(err) {
							continue
						}
						t.Errorf("worker %d Read from: %v", workerID, err)
						return
					}
					tb, tok, err := tx.Read(ctx, accountShard(to), accountKey(to))
					if err != nil {
						_ = tx.Rollback(ctx)
						if isRetryableTxnErr(err) {
							continue
						}
						t.Errorf("worker %d Read to: %v", workerID, err)
						return
					}
					if !fok || !tok {
						_ = tx.Rollback(ctx)
						t.Errorf("worker %d missing account from=%v to=%v", workerID, fok, tok)
						return
					}
					fromBal := decodeBal(fb)
					toBal := decodeBal(tb)
					if fromBal < amount {
						_ = tx.Rollback(ctx)
						break
					}
					if err := tx.Put(ctx, accountShard(from), accountKey(from), encodeBal(fromBal-amount)); err != nil {
						_ = tx.Rollback(ctx)
						t.Errorf("worker %d Put from: %v", workerID, err)
						return
					}
					if err := tx.Put(ctx, accountShard(to), accountKey(to), encodeBal(toBal+amount)); err != nil {
						_ = tx.Rollback(ctx)
						t.Errorf("worker %d Put to: %v", workerID, err)
						return
					}
					if _, err := tx.Commit(ctx); err != nil {
						if isRetryableTxnErr(err) {
							continue
						}
						t.Errorf("worker %d Commit: %v", workerID, err)
						return
					}
					committedTransfers.Add(1)
					break
				}
			}
		}(w)
	}

	// Concurrent auditor verifying global balance conservation across all 8 shards.
	var auditWG sync.WaitGroup
	auditWG.Add(1)
	go func() {
		defer auditWG.Done()
		for !done.Load() {
			tx, err := coord.Begin(ctx)
			if err != nil {
				t.Errorf("auditor Begin: %v", err)
				return
			}
			var sum int64
			retry := false
			for a := 0; a < numAccounts; a++ {
				b, ok, rerr := tx.Read(ctx, accountShard(a), accountKey(a))
				if rerr != nil {
					if isRetryableTxnErr(rerr) {
						retry = true
						break
					}
					t.Errorf("auditor Read acct %d: %v", a, rerr)
					_ = tx.Rollback(ctx)
					return
				}
				if !ok {
					t.Errorf("auditor missing acct %d", a)
					_ = tx.Rollback(ctx)
					return
				}
				sum += decodeBal(b)
			}
			_ = tx.Rollback(ctx)
			if retry {
				continue
			}
			if sum != expectedTotal {
				t.Errorf("CONSERVATION VIOLATED during live audit: sum=%d want=%d", sum, expectedTotal)
				return
			}
			auditSnapshots.Add(1)
		}
	}()

	wg.Wait()
	done.Store(true)
	auditWG.Wait()

	if committedTransfers.Load() == 0 {
		t.Fatal("expected committed transfers > 0")
	}

	// Final quiescent conservation & zero leaked intents check.
	finalTx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin finalTx: %v", err)
	}
	var finalSum int64
	for a := 0; a < numAccounts; a++ {
		b, ok, rerr := finalTx.Read(ctx, accountShard(a), accountKey(a))
		if rerr != nil || !ok {
			t.Fatalf("final Read acct %d: ok=%v err=%v", a, ok, rerr)
		}
		finalSum += decodeBal(b)
	}
	_ = finalTx.Rollback(ctx)

	if finalSum != expectedTotal {
		t.Fatalf("FINAL CONSERVATION VIOLATED: sum=%d want=%d", finalSum, expectedTotal)
	}
	for gid := uint64(1); gid <= numShards; gid++ {
		if n := participants.PendingIntentCount(gid); n != 0 {
			t.Fatalf("shard %d leaked %d intents", gid, n)
		}
	}
}

func isRetryableTxnErr(err error) bool {
	return errors.Is(err, ErrWriteConflict) ||
		errors.Is(err, ErrSerializationFailure) ||
		errors.Is(err, ErrTxnRestartRequired)
}

type faultDecisionStore struct {
	base  DecisionStore
	mu    sync.Mutex
	onPut func(ctx context.Context, rec DecisionRecord, base DecisionStore) error
	onGet func(ctx context.Context, txnID uint64, base DecisionStore) (DecisionRecord, bool, error)
}

func (f *faultDecisionStore) PutDecision(ctx context.Context, rec DecisionRecord) error {
	f.mu.Lock()
	hook := f.onPut
	f.mu.Unlock()
	if hook != nil {
		return hook(ctx, rec, f.base)
	}
	return f.base.PutDecision(ctx, rec)
}

func (f *faultDecisionStore) GetDecision(ctx context.Context, txnID uint64) (DecisionRecord, bool, error) {
	f.mu.Lock()
	hook := f.onGet
	f.mu.Unlock()
	if hook != nil {
		return hook(ctx, txnID, f.base)
	}
	return f.base.GetDecision(ctx, txnID)
}

func TestInteractivePhase2FaultInjectionAndRecoveryRace(t *testing.T) {
	ctx := context.Background()
	errTransientIO := errors.New("transient decision store timeout")

	// Subtest A: Phase 2 PutDecision(COMMITTED) persists durably, then returns a
	// transient timeout error. Commit MUST detect the durable COMMITTED record,
	// roll forward all shards, and return (commitTS, nil) — NEVER abort intents!
	t.Run("CommitPersistedBeforeTransientError", func(t *testing.T) {
		clock := hlc.NewClock(nil, 0)
		baseDec := NewMemoryDecisionStore()
		participants := NewMemoryParticipantStore()
		faultDec := &faultDecisionStore{
			base: baseDec,
			onPut: func(ctx context.Context, rec DecisionRecord, base DecisionStore) error {
				if rec.Status == TxnDecisionCommitted {
					if err := base.PutDecision(ctx, rec); err != nil {
						return err
					}
					return errTransientIO
				}
				return base.PutDecision(ctx, rec)
			},
		}
		coord, err := NewInteractiveCoordinator(InteractiveConfig{
			Clock:        clock,
			Decisions:    faultDec,
			Participants: participants,
			Isolation:    IsolationSerializable,
		})
		if err != nil {
			t.Fatalf("NewInteractiveCoordinator: %v", err)
		}

		tx, err := coord.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		for gid := uint64(1); gid <= 3; gid++ {
			if err := tx.Put(ctx, gid, []byte("k"), []byte("committed-val")); err != nil {
				t.Fatalf("Put g=%d: %v", gid, err)
			}
		}
		commitTS, err := tx.Commit(ctx)
		if err != nil {
			t.Fatalf("expected Commit to recover durable COMMITTED decision, got err=%v", err)
		}
		if commitTS.IsEmpty() {
			t.Fatal("expected non-empty commitTS")
		}

		for gid := uint64(1); gid <= 3; gid++ {
			if n := participants.PendingIntentCount(gid); n != 0 {
				t.Fatalf("shard %d has %d leaked intents", gid, n)
			}
			checkTx, _ := coord.Begin(ctx)
			val, ok, rerr := checkTx.Read(ctx, gid, []byte("k"))
			_ = checkTx.Rollback(ctx)
			if rerr != nil || !ok || string(val) != "committed-val" {
				t.Fatalf("shard %d expected committed-val, got val=%q ok=%v err=%v", gid, val, ok, rerr)
			}
		}
	})

	// Subtest B: DecisionStore becomes completely unreachable during Phase 2.
	// Commit MUST return the error and leave intents intact for RecoverTransaction
	// rather than blindly aborting potentially-committed intents.
	t.Run("DecisionStoreDownLeavesIntentsForRecovery", func(t *testing.T) {
		clock := hlc.NewClock(nil, 0)
		baseDec := NewMemoryDecisionStore()
		participants := NewMemoryParticipantStore()
		var storeDown atomic.Bool
		faultDec := &faultDecisionStore{
			base: baseDec,
			onPut: func(ctx context.Context, rec DecisionRecord, base DecisionStore) error {
				if rec.Status == TxnDecisionCommitted {
					storeDown.Store(true)
				}
				if storeDown.Load() {
					return errTransientIO
				}
				return base.PutDecision(ctx, rec)
			},
			onGet: func(ctx context.Context, txnID uint64, base DecisionStore) (DecisionRecord, bool, error) {
				if storeDown.Load() {
					return DecisionRecord{}, false, errTransientIO
				}
				return base.GetDecision(ctx, txnID)
			},
		}
		coord, err := NewInteractiveCoordinator(InteractiveConfig{
			Clock:        clock,
			Decisions:    faultDec,
			Participants: participants,
			Isolation:    IsolationSerializable,
		})
		if err != nil {
			t.Fatalf("NewInteractiveCoordinator: %v", err)
		}

		tx, _ := coord.Begin(ctx)
		txnID := tx.ID()
		for gid := uint64(1); gid <= 3; gid++ {
			_ = tx.Put(ctx, gid, []byte("k"), []byte("unknown-outcome"))
		}
		if _, err := tx.Commit(ctx); !errors.Is(err, errTransientIO) {
			t.Fatalf("expected errTransientIO, got %v", err)
		}
		// Intents must still be staged while DecisionStore is down.
		for gid := uint64(1); gid <= 3; gid++ {
			if n := participants.PendingIntentCount(gid); n != 1 {
				t.Fatalf("shard %d expected 1 preserved intent while decision unknown, got %d", gid, n)
			}
		}

		// DecisionStore recovers; RecoverTransaction deterministically aborts PENDING.
		storeDown.Store(false)
		status, err := coord.RecoverTransaction(ctx, txnID)
		if err != nil || status != TxnDecisionAborted {
			t.Fatalf("RecoverTransaction: status=%v err=%v", status, err)
		}
		for gid := uint64(1); gid <= 3; gid++ {
			if n := participants.PendingIntentCount(gid); n != 0 {
				t.Fatalf("shard %d still has %d intents after recovery", gid, n)
			}
		}
	})

	// Subtest C: Synchronized mid-Phase-2 barrier where RecoverTransaction wins
	// PENDING -> ABORTED right before Commit writes COMMITTED.
	t.Run("MidPhase2RaceRecoveryWins", func(t *testing.T) {
		clock := hlc.NewClock(nil, 0)
		baseDec := NewMemoryDecisionStore()
		participants := NewMemoryParticipantStore()
		enteredPhase2 := make(chan struct{})
		releasePhase2 := make(chan struct{})
		faultDec := &faultDecisionStore{
			base: baseDec,
			onPut: func(ctx context.Context, rec DecisionRecord, base DecisionStore) error {
				if rec.Status == TxnDecisionCommitted {
					close(enteredPhase2)
					<-releasePhase2
				}
				return base.PutDecision(ctx, rec)
			},
		}
		coord, err := NewInteractiveCoordinator(InteractiveConfig{
			Clock:        clock,
			Decisions:    faultDec,
			Participants: participants,
			Isolation:    IsolationSerializable,
		})
		if err != nil {
			t.Fatalf("NewInteractiveCoordinator: %v", err)
		}

		tx, _ := coord.Begin(ctx)
		txnID := tx.ID()
		for gid := uint64(1); gid <= 4; gid++ {
			_ = tx.Put(ctx, gid, []byte("race"), []byte("aborted-by-recovery"))
		}

		commitErrCh := make(chan error, 1)
		go func() {
			_, cerr := tx.Commit(ctx)
			commitErrCh <- cerr
		}()

		<-enteredPhase2
		status, rerr := coord.RecoverTransaction(ctx, txnID)
		if rerr != nil || status != TxnDecisionAborted {
			t.Fatalf("RecoverTransaction: status=%v err=%v", status, rerr)
		}
		close(releasePhase2)

		if cerr := <-commitErrCh; !errors.Is(cerr, ErrDecisionConflict) {
			t.Fatalf("expected ErrDecisionConflict when recovery won, got %v", cerr)
		}
		for gid := uint64(1); gid <= 4; gid++ {
			if n := participants.PendingIntentCount(gid); n != 0 {
				t.Fatalf("shard %d leaked %d intents", gid, n)
			}
			checkTx, _ := coord.Begin(ctx)
			_, ok, err := checkTx.Read(ctx, gid, []byte("race"))
			_ = checkTx.Rollback(ctx)
			if err != nil || ok {
				t.Fatalf("shard %d expected key absent after abort, ok=%v err=%v", gid, ok, err)
			}
		}
	})

	// Subtest D: Concurrent race between Commit Phase 2 and RecoverTransaction.
	// Regardless of who wins, all shards must end in identical atomic state with zero leaked intents.
	t.Run("MidPhase2RaceConcurrentAtomic", func(t *testing.T) {
		clock := hlc.NewClock(nil, 0)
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

		for iter := 0; iter < 30; iter++ {
			key := []byte{byte('R'), byte(iter)}
			tx, _ := coord.Begin(ctx)
			txnID := tx.ID()
			for gid := uint64(1); gid <= 4; gid++ {
				_ = tx.Put(ctx, gid, key, []byte("v"))
			}

			var wg sync.WaitGroup
			wg.Add(2)
			var commitErr error
			go func() {
				defer wg.Done()
				_, commitErr = tx.Commit(ctx)
			}()
			go func() {
				defer wg.Done()
				_, _ = coord.RecoverTransaction(ctx, txnID)
			}()
			wg.Wait()

			// Check all 4 shards agree atomically and have zero leaked intents.
			var firstFound bool
			for gid := uint64(1); gid <= 4; gid++ {
				if n := participants.PendingIntentCount(gid); n != 0 {
					t.Fatalf("iter %d shard %d leaked %d intents", iter, gid, n)
				}
				checkTx, _ := coord.Begin(ctx)
				_, found, rerr := checkTx.Read(ctx, gid, key)
				_ = checkTx.Rollback(ctx)
				if rerr != nil {
					t.Fatalf("iter %d shard %d read err: %v", iter, gid, rerr)
				}
				if gid == 1 {
					firstFound = found
				} else if found != firstFound {
					t.Fatalf("iter %d ATOMICITY VIOLATION: shard 1 found=%v vs shard %d found=%v (commitErr=%v)", iter, firstFound, gid, found, commitErr)
				}
			}
		}
	})
}

func TestInteractiveExplicitFutureReadCutNoSelfConflict(t *testing.T) {
	ctx := context.Background()
	var nowNS atomic.Int64
	nowNS.Store(1_000_000_000)
	coord, _, participants, _ := newTestCoordinator(t, func() int64 { return nowNS.Load() }, 0, IsolationSerializable)

	baseTS := hlc.Timestamp{WallTime: 500_000_000, Logical: 0}
	participants.DirectPut(1, []byte("k1"), []byte("v0"), baseTS)
	participants.DirectPut(2, []byte("k2"), []byte("v0"), baseTS)

	// Explicit ReadCut ahead of Clock.Now().
	futureCut := hlc.NewClosedReadCut(hlc.Timestamp{WallTime: 2_000_000_000, Logical: 0})

	// Single-shard 1PC read-modify-write must NOT self-conflict with its own lastReadTS.
	tx1, err := coord.BeginWithOptions(ctx, BeginOptions{ReadCut: &futureCut})
	if err != nil {
		t.Fatalf("BeginWithOptions tx1: %v", err)
	}
	if val, ok, err := tx1.Read(ctx, 1, []byte("k1")); err != nil || !ok || string(val) != "v0" {
		t.Fatalf("tx1 Read: val=%q ok=%v err=%v", val, ok, err)
	}
	if err := tx1.Put(ctx, 1, []byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("tx1 Put: %v", err)
	}
	commitTS1, err := tx1.Commit(ctx)
	if err != nil {
		t.Fatalf("tx1 Commit should not self-conflict: %v", err)
	}
	if !futureCut.ReadTS.Less(commitTS1) {
		t.Fatalf("expected commitTS1 (%v) > futureCut.ReadTS (%v)", commitTS1, futureCut.ReadTS)
	}

	// Multi-shard 2PC read-modify-write with explicit future ReadCut.
	futureCut2 := hlc.NewClosedReadCut(hlc.Timestamp{WallTime: 3_000_000_000, Logical: 0})
	tx2, err := coord.BeginWithOptions(ctx, BeginOptions{ReadCut: &futureCut2})
	if err != nil {
		t.Fatalf("BeginWithOptions tx2: %v", err)
	}
	if _, _, err := tx2.Read(ctx, 1, []byte("k1")); err != nil {
		t.Fatalf("tx2 Read k1: %v", err)
	}
	if _, _, err := tx2.Read(ctx, 2, []byte("k2")); err != nil {
		t.Fatalf("tx2 Read k2: %v", err)
	}
	_ = tx2.Put(ctx, 1, []byte("k1"), []byte("v2"))
	_ = tx2.Put(ctx, 2, []byte("k2"), []byte("v2"))
	commitTS2, err := tx2.Commit(ctx)
	if err != nil {
		t.Fatalf("tx2 Commit should not self-conflict: %v", err)
	}
	if !futureCut2.ReadTS.Less(commitTS2) {
		t.Fatalf("expected commitTS2 (%v) > futureCut2.ReadTS (%v)", commitTS2, futureCut2.ReadTS)
	}
}

func TestInteractiveParticipantAtomicityAndIdempotentRetry(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryParticipantStore()
	readTS := hlc.Timestamp{WallTime: 100, Logical: 0}
	commitTS := hlc.Timestamp{WallTime: 200, Logical: 0}

	// StageIntents with invalid Op on second item must NOT leak intent on first item.
	err := store.StageIntents(ctx, 1, 10, readTS, commitTS, []WriteIntent{
		{Op: WriteOpPut, Key: []byte("good"), Value: []byte("val")},
		{Op: WriteOpInvalid, Key: []byte("bad"), Value: []byte("val")},
	})
	if !errors.Is(err, ErrInvalidState) {
		t.Fatalf("expected ErrInvalidState from StageIntents, got %v", err)
	}
	if n := store.PendingIntentCount(1); n != 0 {
		t.Fatalf("expected 0 pending intents after rejected StageIntents, got %d", n)
	}
	res, rerr := store.ReadMVCC(ctx, 1, []byte("good"), hlc.NewClosedReadCut(commitTS), 99)
	if rerr != nil || res.IntentConflict || res.Found {
		t.Fatalf("expected clean state for 'good' key, got %+v err=%v", res, rerr)
	}

	// CommitSingleGroup with invalid Op on second item must NOT partially commit first item.
	err = store.CommitSingleGroup(ctx, 2, 11, readTS, commitTS, nil, []WriteIntent{
		{Op: WriteOpPut, Key: []byte("good"), Value: []byte("val")},
		{Op: WriteOpInvalid, Key: []byte("bad"), Value: []byte("val")},
	})
	if !errors.Is(err, ErrInvalidState) {
		t.Fatalf("expected ErrInvalidState from CommitSingleGroup, got %v", err)
	}
	res, rerr = store.ReadMVCC(ctx, 2, []byte("good"), hlc.NewClosedReadCut(commitTS), 99)
	if rerr != nil || res.Found {
		t.Fatalf("expected no partial commit on 'good' key, got %+v err=%v", res, rerr)
	}

	// Idempotent StageIntents retry for the same txnID must not duplicate intent refs.
	batch := []WriteIntent{{Op: WriteOpPut, Key: []byte("idem"), Value: []byte("v1")}}
	if err := store.StageIntents(ctx, 3, 12, readTS, commitTS, batch); err != nil {
		t.Fatalf("first StageIntents: %v", err)
	}
	if err := store.StageIntents(ctx, 3, 12, readTS, commitTS, batch); err != nil {
		t.Fatalf("retry StageIntents: %v", err)
	}
	if n := store.PendingIntentCount(3); n != 1 {
		t.Fatalf("expected 1 intent after idempotent retry, got %d", n)
	}
	if err := store.ResolveIntent(ctx, 3, 12, commitTS, true); err != nil {
		t.Fatalf("ResolveIntent: %v", err)
	}
	if n := store.PendingIntentCount(3); n != 0 {
		t.Fatalf("expected 0 intents after ResolveIntent, got %d", n)
	}
}

func TestInteractiveDuplicateSavepointNamesAndReadRollback(t *testing.T) {
	ctx := context.Background()
	clock := hlc.NewClock(nil, 0)
	decisions := NewMemoryDecisionStore()
	participants := NewMemoryParticipantStore()
	participants.DirectPut(1, []byte("k"), []byte("base"), hlc.Timestamp{WallTime: 10, Logical: 0})

	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        clock,
		Decisions:    decisions,
		Participants: participants,
		MaxGroups:    2,
		MaxKeys:      3,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}

	tx, _ := coord.Begin(ctx)
	// Outer savepoint "sp".
	if err := tx.Savepoint(context.Background(), "sp"); err != nil {
		t.Fatalf("outer Savepoint: %v", err)
	}
	if val, ok, err := tx.Read(ctx, 1, []byte("k")); err != nil || !ok || string(val) != "base" {
		t.Fatalf("Read base: val=%q ok=%v err=%v", val, ok, err)
	}
	if err := tx.Put(ctx, 1, []byte("k"), []byte("v1")); err != nil {
		t.Fatalf("Put v1: %v", err)
	}

	// Inner savepoint with duplicate name "sp" shadows outer "sp".
	if err := tx.Savepoint(context.Background(), "sp"); err != nil {
		t.Fatalf("inner Savepoint: %v", err)
	}
	if err := tx.Delete(ctx, 1, []byte("k")); err != nil {
		t.Fatalf("Delete k: %v", err)
	}
	if _, ok, err := tx.Read(ctx, 2, []byte("other")); err != nil || ok {
		t.Fatalf("Read g2 other: ok=%v err=%v", ok, err)
	}
	// MaxKeys=3 is now full (read g1:k + write g1:k + read g2:other).
	if err := tx.Put(ctx, 2, []byte("overflow"), []byte("x")); !errors.Is(err, ErrTxnLimitExceeded) {
		t.Fatalf("expected ErrTxnLimitExceeded at MaxKeys=3, got %v", err)
	}

	// RollbackTo inner "sp": restores g1:k to v1 and reclaims g2:other read quota + group 2.
	if err := tx.RollbackTo(context.Background(), "sp"); err != nil {
		t.Fatalf("RollbackTo inner sp: %v", err)
	}
	if val, ok, err := tx.Read(ctx, 1, []byte("k")); err != nil || !ok || string(val) != "v1" {
		t.Fatalf("after inner RollbackTo: val=%q ok=%v err=%v", val, ok, err)
	}
	// Group 3 now allowed because group 2 was reclaimed!
	if err := tx.Put(ctx, 3, []byte("g3k"), []byte("ok")); err != nil {
		t.Fatalf("Put g3k after reclaiming group 2: %v", err)
	}

	// Release inner "sp" exposes outer "sp".
	if err := tx.ReleaseSavepoint(context.Background(), "sp"); err != nil {
		t.Fatalf("ReleaseSavepoint inner sp: %v", err)
	}
	// RollbackTo outer "sp" undoes everything back to empty staged state.
	if err := tx.RollbackTo(context.Background(), "sp"); err != nil {
		t.Fatalf("RollbackTo outer sp: %v", err)
	}
	if val, ok, err := tx.Read(ctx, 1, []byte("k")); err != nil || !ok || string(val) != "base" {
		t.Fatalf("after outer RollbackTo: val=%q ok=%v err=%v", val, ok, err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

func TestInteractiveConcurrentGCUnderRace(t *testing.T) {
	ctx := context.Background()
	coord, _, participants, clock := newTestCoordinator(t, nil, 10*time.Millisecond, IsolationSerializable)

	seed, _ := coord.Begin(ctx)
	var zero [8]byte
	_ = seed.Put(ctx, 1, []byte("gc-key"), zero[:])
	_ = seed.Put(ctx, 2, []byte("gc-key"), zero[:])
	if _, err := seed.Commit(ctx); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	var done atomic.Bool
	var wg sync.WaitGroup

	// Writer continuously updates both shards atomically.
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer done.Store(true)
		var buf [8]byte
		for i := uint64(1); i <= 150; i++ {
			binary.LittleEndian.PutUint64(buf[:], i)
			for {
				tx, _ := coord.Begin(ctx)
				_ = tx.Put(ctx, 1, []byte("gc-key"), buf[:])
				_ = tx.Put(ctx, 2, []byte("gc-key"), buf[:])
				if _, err := tx.Commit(ctx); err != nil {
					if isRetryableTxnErr(err) {
						continue
					}
					t.Errorf("writer Commit: %v", err)
					return
				}
				break
			}
		}
	}()

	// Background GC prunes versions older than (now - 50ms) across both shards.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !done.Load() {
			safeTS := clock.Now().Add(-int64(50*time.Millisecond), 0)
			participants.GC(1, safeTS)
			participants.GC(2, safeTS)
		}
	}()

	// Concurrent readers verify consistent snapshots while GC runs.
	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !done.Load() {
				tx, _ := coord.Begin(ctx)
				v1, f1, err1 := tx.Read(ctx, 1, []byte("gc-key"))
				if err1 != nil {
					_ = tx.Rollback(ctx)
					if isRetryableTxnErr(err1) {
						continue
					}
					t.Errorf("reader Read 1: %v", err1)
					return
				}
				v2, f2, err2 := tx.Read(ctx, 2, []byte("gc-key"))
				_ = tx.Rollback(ctx)
				if err2 != nil {
					if isRetryableTxnErr(err2) {
						continue
					}
					t.Errorf("reader Read 2: %v", err2)
					return
				}
				if !f1 || !f2 || !bytes.Equal(v1, v2) {
					t.Errorf("fractured read under GC: f1=%v v1=%x f2=%v v2=%x", f1, v1, f2, v2)
					return
				}
			}
		}()
	}

	wg.Wait()
}

func BenchmarkInteractiveDistTxnCommit(b *testing.B) {
	ctx := context.Background()

	b.Run("SingleShard1PC", func(b *testing.B) {
		clock := hlc.NewClock(nil, 0)
		decisions := NewMemoryDecisionStore()
		participants := NewMemoryParticipantStore()
		coord, err := NewInteractiveCoordinator(InteractiveConfig{
			Clock:        clock,
			Decisions:    decisions,
			Participants: participants,
			Isolation:    IsolationSerializable,
		})
		if err != nil {
			b.Fatal(err)
		}
		key := []byte("bench-key")
		val := []byte("bench-value-payload")

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx, err := coord.Begin(ctx)
			if err != nil {
				b.Fatal(err)
			}
			if err := tx.Put(ctx, 1, key, val); err != nil {
				b.Fatal(err)
			}
			commitTS, err := tx.Commit(ctx)
			if err != nil {
				b.Fatal(err)
			}
			if i&63 == 63 {
				participants.GC(1, commitTS)
			}
		}
	})

	b.Run("MultiShard4Groups2PC", func(b *testing.B) {
		clock := hlc.NewClock(nil, 0)
		decisions := NewMemoryDecisionStore()
		participants := NewMemoryParticipantStore()
		coord, err := NewInteractiveCoordinator(InteractiveConfig{
			Clock:        clock,
			Decisions:    decisions,
			Participants: participants,
			Isolation:    IsolationSerializable,
		})
		if err != nil {
			b.Fatal(err)
		}
		key := []byte("bench-key")
		val := []byte("bench-value-payload")

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx, err := coord.Begin(ctx)
			if err != nil {
				b.Fatal(err)
			}
			for gid := uint64(1); gid <= 4; gid++ {
				if err := tx.Put(ctx, gid, key, val); err != nil {
					b.Fatal(err)
				}
			}
			commitTS, err := tx.Commit(ctx)
			if err != nil {
				b.Fatal(err)
			}
			if i&63 == 63 {
				for gid := uint64(1); gid <= 4; gid++ {
					participants.GC(gid, commitTS)
				}
			}
		}
	})

	b.Run("DecisionRecordCodecZeroAlloc", func(b *testing.B) {
		rec := DecisionRecord{
			TxnID:        12345,
			Status:       TxnDecisionCommitted,
			CommitTS:     hlc.Timestamp{WallTime: 1700000000000, Logical: 3},
			Participants: []uint64{1, 2, 3, 4},
		}
		var encBuf [128]byte
		var partBuf [8]uint64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			raw, err := AppendDecisionRecord(encBuf[:0], rec)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := DecodeDecisionRecordInto(raw, partBuf[:0]); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestInteractiveTxnScanPrefixReadYourWritesAndSavepoints(t *testing.T) {
	clock := hlc.NewClock(nil, 0)
	decisions := NewMemoryDecisionStore()
	participants := NewMemoryParticipantStore()
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        clock,
		Decisions:    decisions,
		Participants: participants,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}

	ctx := context.Background()
	seedTS := clock.Now()
	participants.DirectPut(1, []byte("t\x00a"), []byte("v1"), seedTS)
	participants.DirectPut(1, []byte("t\x00b"), []byte("v2"), seedTS)
	participants.DirectPut(1, []byte("other\x00x"), []byte("vx"), seedTS)

	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := tx.Put(ctx, 1, []byte("t\x00c"), []byte("v3")); err != nil {
		t.Fatalf("Put c: %v", err)
	}
	if err := tx.Delete(ctx, 1, []byte("t\x00b")); err != nil {
		t.Fatalf("Delete b: %v", err)
	}
	if err := tx.Savepoint(context.Background(), "s1"); err != nil {
		t.Fatalf("Savepoint: %v", err)
	}
	if err := tx.Put(ctx, 1, []byte("t\x00d"), []byte("v4")); err != nil {
		t.Fatalf("Put d: %v", err)
	}

	got, err := scanAll(ctx, tx, 1, []byte("t\x00"))
	if err != nil {
		t.Fatalf("ScanPrefix before rollback-to: %v", err)
	}
	if len(got) != 3 || string(got[0].Key) != "t\x00a" || string(got[1].Key) != "t\x00c" || string(got[2].Key) != "t\x00d" {
		t.Fatalf("ScanPrefix before rollback-to = %+v, want [a, c, d]", got)
	}

	if err := tx.RollbackTo(context.Background(), "s1"); err != nil {
		t.Fatalf("RollbackTo: %v", err)
	}
	got, err = scanAll(ctx, tx, 1, []byte("t\x00"))
	if err != nil {
		t.Fatalf("ScanPrefix after rollback-to: %v", err)
	}
	if len(got) != 2 || string(got[0].Key) != "t\x00a" || string(got[1].Key) != "t\x00c" {
		t.Fatalf("ScanPrefix after rollback-to = %+v, want [a, c]", got)
	}

	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	reader, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin reader: %v", err)
	}
	defer func() { _ = reader.Rollback(ctx) }()
	got, err = scanAll(ctx, reader, 1, []byte("t\x00"))
	if err != nil {
		t.Fatalf("reader ScanPrefix: %v", err)
	}
	if len(got) != 2 || string(got[0].Key) != "t\x00a" || string(got[1].Key) != "t\x00c" {
		t.Fatalf("reader ScanPrefix = %+v, want [a, c]", got)
	}
}

// TestInteractiveWorkspaceSpillsPastItsHeap writes and reads more keys and
// bytes than the workspace keeps on the heap, overwrites some, rolls part
// back to a savepoint, and checks every value and the commit.
func TestInteractiveWorkspaceSpillsPastItsHeap(t *testing.T) {
	ctx := context.Background()
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    NewMemoryDecisionStore(),
		Participants: NewMemoryParticipantStore(),
		Isolation:    IsolationSerializable,
		ScratchDir:   t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	n := 2*wsSpillEntries + 100
	val := bytes.Repeat([]byte("v"), 600)
	value := func(i, round int) []byte { return append(fmt.Appendf(nil, "%d/%d/", i, round), val...) }
	for i := 0; i < n; i++ {
		if err := tx.Put(ctx, uint64(1+i%2), fmt.Appendf(nil, "key-%08d", i), value(i, 0)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	if tx.ws.sp == nil || len(tx.ws.arena) > wsSpillArenaBytes {
		t.Fatalf("workspace did not spill: arena %d bytes, spill %v", len(tx.ws.arena), tx.ws.sp != nil)
	}
	if err := tx.Savepoint(context.Background(), "sp"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i += 7 {
		if err := tx.Put(ctx, uint64(1+i%2), fmt.Appendf(nil, "key-%08d", i), value(i, 1)); err != nil {
			t.Fatalf("overwrite %d: %v", i, err)
		}
	}
	if err := tx.Put(ctx, 1, []byte("after-savepoint"), []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := tx.RollbackTo(context.Background(), "sp"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i += 13 {
		got, ok, err := tx.Read(ctx, uint64(1+i%2), fmt.Appendf(nil, "key-%08d", i))
		if err != nil || !ok || !bytes.Equal(got, value(i, 0)) {
			t.Fatalf("get %d after rollback = %q, %v, %v", i, got, ok, err)
		}
	}
	if _, ok, _ := tx.Read(ctx, 1, []byte("after-savepoint")); ok {
		t.Fatal("rolled-back write still visible")
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	// The committed values do not depend on the released scratch file.
	check, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = check.Rollback(ctx) }()
	for i := 0; i < n; i += 11 {
		got, ok, err := check.Read(ctx, uint64(1+i%2), fmt.Appendf(nil, "key-%08d", i))
		if err != nil || !ok || !bytes.Equal(got, value(i, 0)) {
			t.Fatalf("read %d after commit = %q, %v, %v", i, got, ok, err)
		}
	}
}

type clockVoteStore struct {
	*MemoryParticipantStore
	floor     hlc.Timestamp
	missing   bool
	validated hlc.Timestamp
}

func (s *clockVoteStore) PreparedTimestamp(group, txn uint64) (hlc.Timestamp, error) {
	if s.missing {
		return hlc.Timestamp{}, errors.New("missing vote")
	}
	if group == 1 {
		return s.floor, nil
	}
	return hlc.Timestamp{WallTime: 1}, nil
}

func (s *clockVoteStore) ValidateReads(ctx context.Context, group, id uint64, read, commit hlc.Timestamp, keys [][]byte) error {
	s.validated = commit
	return s.MemoryParticipantStore.ValidateReads(ctx, group, id, read, commit, keys)
}

func TestInteractivePrepareClockAndAbortRecovery(t *testing.T) {
	ctx := context.Background()
	for _, fail := range []bool{false, true} {
		coord, decisions, store, clock := newTestCoordinator(t, nil, 0, IsolationSerializable)
		votes := &clockVoteStore{MemoryParticipantStore: store, floor: hlc.Timestamp{WallTime: time.Now().Add(time.Hour).UnixNano()}, missing: fail}
		coord.cfg.Participants = votes
		if fail {
			coord.cfg.Decisions = &faultDecisionStore{base: decisions, onPut: func(ctx context.Context, rec DecisionRecord, base DecisionStore) error {
				if rec.Status == TxnDecisionAborted {
					return context.DeadlineExceeded
				}
				return base.PutDecision(ctx, rec)
			}}
		}
		tx, err := coord.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx.Read(ctx, 3, []byte("seen")); err != nil {
			t.Fatal(err)
		}
		for _, gid := range []uint64{1, 2} {
			if err := tx.Put(ctx, gid, []byte("k"), []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		id := tx.ID()
		ts, err := tx.Commit(ctx)
		rec, found, getErr := decisions.GetDecision(ctx, id)
		if getErr != nil || !found {
			t.Fatalf("decision found=%t err=%v", found, getErr)
		}
		if fail {
			if !errors.Is(err, ErrCommitOutcomeUnknown) || rec.Status != TxnDecisionPending || store.PendingIntentCount(1) != 1 || store.PendingIntentCount(2) != 1 {
				t.Fatalf("unconfirmed abort released intents: status=%v err=%v", rec.Status, err)
			}
			coord.cfg.Decisions = decisions
			if status, err := coord.RecoverTransaction(ctx, id); err != nil || status != TxnDecisionAborted {
				t.Fatalf("recover=%v err=%v", status, err)
			}
		} else if err != nil || ts.Less(votes.floor) || ts != votes.validated || ts != rec.CommitTS || !rec.SharedClock || rec.Status != TxnDecisionCommitted || !ts.Less(clock.Now()) {
			t.Fatalf("vote=%v validated=%v commit=%v decision=%v err=%v", votes.floor, votes.validated, ts, rec, err)
		}
		if store.PendingIntentCount(1)+store.PendingIntentCount(2) != 0 {
			t.Fatal("unresolved intents")
		}
	}
}

func TestInteractiveReleaseTimestampJournalVersions(t *testing.T) {
	coord, _, store, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
	coord.cfg.Participants = &clockVoteStore{MemoryParticipantStore: store}
	for _, shared := range []bool{false, true} {
		rec := DecisionRecord{TxnID: 1, Status: TxnDecisionCommitted, SharedClock: shared, CommitTS: hlc.Timestamp{WallTime: 42}, Participants: []uint64{1, 2}}
		raw, err := AppendDecisionRecord(nil, rec)
		if err != nil {
			t.Fatal(err)
		}
		if string(raw[:4]) != "VTX1" {
			t.Fatalf("shared=%t decision magic = %q", shared, raw[:4])
		}
		got, err := DecodeDecisionRecord(raw)
		if err != nil {
			t.Fatal(err)
		}
		// A valid checksum cannot turn a different record type into a decision.
		copy(raw, "VTD1")
		end := len(raw) - decisionTrailerSize
		binary.LittleEndian.PutUint32(raw[end:], crc32.Checksum(raw[:end], castagnoli))
		if _, err := DecodeDecisionRecord(raw); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("shared=%t accepted foreign magic: %v", shared, err)
		}
		want := hlc.Timestamp{}
		if shared {
			want = rec.CommitTS
		}
		if ts := coord.releaseTimestamp(got); ts != want {
			t.Fatalf("shared=%t release=%v want=%v", shared, ts, want)
		}
	}
}

func TestTxnWorkspaceResetDropsBorrowedState(t *testing.T) {
	keys := [][]byte{[]byte("visible"), []byte("rolled back")}
	checks := []CommitCheck{func(context.Context, uint64, func(uint64, []byte) bool) error { return nil }}
	ws := txnWorkspace{
		checks: checks[:0], readKeysBuf: keys[:1], scratchDir: "temporary",
		arena: make([]byte, 0, 256<<10+1), lockLog: make([]lockLogEntry, 0, 257),
	}
	ws.reset()
	if checks[0] != nil || keys[0] != nil || keys[1] != nil || ws.scratchDir != "" {
		t.Fatal("workspace retained caller state after rollback")
	}
	if ws.arena != nil || ws.lockLog != nil || cap(ws.readKeysBuf) != 2 {
		t.Fatal("workspace retained the wrong buffer capacities")
	}
}
