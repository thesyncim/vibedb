package distributedtxn

import (
	"context"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func TestMemRowLockBytemapSlabAndSkipLocked(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryParticipantStore()
	k1 := []byte("row:alpha")
	k2 := []byte("row:bravo")
	kLong := make([]byte, 96)
	for i := range kLong {
		kLong[i] = byte('a' + (i % 26))
	}
	ts := hlc.Timestamp{WallTime: 100, Logical: 1}

	res, err := store.AcquireRowLocks(ctx, 1, 10, ts, RowLockAcquireRequest{
		Keys:     [][]byte{k1, k2, kLong, k1},
		Strength: RowLockStrengthUpdate,
		WaitMode: RowLockWaitSkipLocked,
		LeaseTTL: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireRowLocks: %v", err)
	}
	if res.AcquiredCount != 4 {
		t.Fatalf("AcquiredCount = %d, want 4", res.AcquiredCount)
	}

	// Verify Renew handles inline (<=64B) and long (>64B) keys safely.
	active, err := store.RenewRowLocks(ctx, 1, 10, 5*time.Second)
	if err != nil || !active {
		t.Fatalf("RenewRowLocks = (%v, %v), want (true, nil)", active, err)
	}

	// Partial release removes middle/first key via slab swap cleanly.
	if err := store.ReleaseRowLocks(ctx, 1, 10, [][]byte{k2}); err != nil {
		t.Fatalf("ReleaseRowLocks(k2): %v", err)
	}
	v, err := store.VerifyRowLocks(ctx, 1, 10, [][]byte{k1, k2, kLong})
	if err != nil {
		t.Fatalf("VerifyRowLocks: %v", err)
	}
	if !v.Acquired(0) || v.Acquired(1) || !v.Acquired(2) {
		t.Fatalf("unexpected verify mask: %v %v %v", v.Acquired(0), v.Acquired(1), v.Acquired(2))
	}

	// Release remaining locks.
	if err := store.ReleaseRowLocks(ctx, 1, 10, nil); err != nil {
		t.Fatalf("ReleaseRowLocks(all): %v", err)
	}
	if g := store.getGroup(1); g != nil {
		if lt := store.getLockTable(g); lt != nil && lt.active.Load() != 0 {
			t.Fatalf("leaked active lock slots: %d", lt.active.Load())
		}
	}
}

func TestMemRowLockBytemapLookupAndGrantWarmZeroAllocs(t *testing.T) {
	lt := newMemRowLockTable()
	key := []byte("tbl/1/pk/42")
	sh := &lt.shards[hashLockKeyBytes(key)]
	ts := hlc.Timestamp{WallTime: 100, Logical: 1}
	exp := time.Now().Add(time.Minute)

	// Warm table & slab pool once so steady-state acquire/release performs 0 allocs.
	lt.grantKeyLocked(sh, key, 1, ts, RowLockStrengthUpdate, exp)
	lt.releaseShardKeyLocked(sh, 1, key)

	if allocs := testing.AllocsPerRun(200, func() {
		lt.grantKeyLocked(sh, key, 1, ts, RowLockStrengthUpdate, exp)
		lt.releaseShardKeyLocked(sh, 1, key)
	}); allocs != 0 {
		t.Fatalf("grantKeyLocked+releaseShardKeyLocked warm allocs = %.2f, want 0", allocs)
	}

	lt.grantKeyLocked(sh, key, 1, ts, RowLockStrengthUpdate, exp)
	var sink bool
	if allocs := testing.AllocsPerRun(200, func() {
		slot, ok := sh.slots.Get(key)
		sink = (ok && slot != nil) || sink
	}); allocs != 0 {
		t.Fatalf("slots.Get warm allocs = %.2f, want 0", allocs)
	}
	lt.releaseShardKeyLocked(sh, 1, key)
	if !sink {
		t.Fatal("expected hit")
	}
}
