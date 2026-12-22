package distributedtxn

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

type countingValidateStore struct {
	*MemoryParticipantStore
	stages    atomic.Int64
	validates atomic.Int64
	valKeys   atomic.Int64
	resolves  atomic.Int64
}

func (s *countingValidateStore) resetCounts() {
	s.stages.Store(0)
	s.validates.Store(0)
	s.valKeys.Store(0)
	s.resolves.Store(0)
}

func (s *countingValidateStore) StageIntents(ctx context.Context, groupID, txnID uint64, readTS, commitTS hlc.Timestamp, intents []WriteIntent) error {
	s.stages.Add(1)
	return s.MemoryParticipantStore.StageIntents(ctx, groupID, txnID, readTS, commitTS, intents)
}

func (s *countingValidateStore) ValidateReads(ctx context.Context, groupID, txnID uint64, readTS, commitTS hlc.Timestamp, readKeys [][]byte) error {
	s.validates.Add(1)
	s.valKeys.Add(int64(len(readKeys)))
	return s.MemoryParticipantStore.ValidateReads(ctx, groupID, txnID, readTS, commitTS, readKeys)
}

func (s *countingValidateStore) ResolveIntent(ctx context.Context, groupID, txnID uint64, commitTS hlc.Timestamp, commit bool) error {
	s.resolves.Add(1)
	return s.MemoryParticipantStore.ResolveIntent(ctx, groupID, txnID, commitTS, commit)
}

func newCountingValidateCoord(t testing.TB) (*InteractiveCoordinator, *countingValidateStore) {
	t.Helper()
	store := &countingValidateStore{MemoryParticipantStore: NewMemoryParticipantStore()}
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    NewMemoryDecisionStore(),
		Participants: store,
		Isolation:    IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	return coord, store
}

func TestCoveredReadsSkipValidateReads(t *testing.T) {
	ctx := context.Background()
	coord, store := newCountingValidateCoord(t)

	// 1. Both groups read and write the exact same keys: ValidateReads skipped.
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range []uint64{1, 2} {
		if _, _, err := tx.Read(ctx, g, []byte("k")); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ctx, g, []byte("k"), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	store.resetCounts()
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if store.stages.Load() != 2 || store.validates.Load() != 0 || store.resolves.Load() != 2 {
		t.Fatalf("covered 2-shard commit: stages=%d validates=%d resolves=%d, want 2/0/2",
			store.stages.Load(), store.validates.Load(), store.resolves.Load())
	}

	// 2. Group 1 has 1 written + 1 read-only key; Group 2 has all reads written.
	// Only Group 1 calls ValidateReads, with only the 1 uncovered key.
	tx, err = coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.Read(ctx, 1, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.Read(ctx, 1, []byte("ro")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(ctx, 1, []byte("k"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.Read(ctx, 2, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(ctx, 2, []byte("k"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	store.resetCounts()
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if store.stages.Load() != 2 || store.validates.Load() != 1 || store.valKeys.Load() != 1 || store.resolves.Load() != 2 {
		t.Fatalf("partial 2-shard commit: stages=%d validates=%d valKeys=%d resolves=%d, want 2/1/1/2",
			store.stages.Load(), store.validates.Load(), store.valKeys.Load(), store.resolves.Load())
	}

	// 3. Cross-shard write skew still validates uncovered reads and fails one txn.
	t1, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t2, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := t1.Read(ctx, 1, []byte("x")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := t2.Read(ctx, 2, []byte("y")); err != nil {
		t.Fatal(err)
	}
	if err := t1.Put(ctx, 2, []byte("y"), []byte("from-t1")); err != nil {
		t.Fatal(err)
	}
	if err := t2.Put(ctx, 1, []byte("x"), []byte("from-t2")); err != nil {
		t.Fatal(err)
	}
	if _, err := t1.Commit(ctx); err != nil {
		t.Fatalf("t1 commit: %v", err)
	}
	if _, err := t2.Commit(ctx); !errors.Is(err, ErrSerializationFailure) && !errors.Is(err, ErrWriteConflict) {
		t.Fatalf("t2 commit err = %v, want serialization failure or write conflict", err)
	}
}

func TestHasUncoveredReadsZeroAlloc(t *testing.T) {
	ctx := context.Background()
	coord, _ := newCountingValidateCoord(t)
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, g := range []uint64{1, 2} {
		for _, k := range [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d")} {
			if _, _, err := tx.Read(ctx, g, k); err != nil {
				t.Fatal(err)
			}
			if err := tx.Put(ctx, g, k, []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
	}
	allocs := testing.AllocsPerRun(100, func() {
		for i := range tx.ws.groups {
			if tx.ws.hasUncoveredReads(&tx.ws.groups[i]) {
				t.Fatal("expected all reads covered")
			}
		}
	})
	if allocs != 0 {
		t.Fatalf("hasUncoveredReads allocated %v times per run, want 0", allocs)
	}
}

func BenchmarkPhase1CoveredReads(b *testing.B) {
	ctx := context.Background()
	coord, _ := newCountingValidateCoord(b)
	keys := make([][]byte, 16)
	for i := range keys {
		keys[i] = []byte{'k', byte('a' + i)}
	}
	run := func() {
		tx, err := coord.Begin(ctx)
		if err != nil {
			b.Fatal(err)
		}
		for _, g := range []uint64{1, 2} {
			for _, k := range keys {
				if err := tx.recordReadLocked(g, k); err != nil {
					b.Fatal(err)
				}
				if err := tx.Put(ctx, g, k, []byte("v")); err != nil {
					b.Fatal(err)
				}
			}
		}
		if _, err := tx.Commit(ctx); err != nil {
			b.Fatal(err)
		}
	}
	run()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		run()
	}
}
