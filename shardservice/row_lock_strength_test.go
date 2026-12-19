package shardservice

import (
	"context"
	"errors"
	"testing"
)

// TestRowLockManagerStrengthConflictMatrix pins PostgreSQL's "Conflicting
// Row-Level Locks" table on the RF3 shard-leader lock manager: owner 1
// holds each strength, owner 2 requests each strength with NOWAIT.
func TestRowLockManagerStrengthConflictMatrix(t *testing.T) {
	strengths := []RowLockStrength{RowLockStrengthKeyShare, RowLockStrengthShare, RowLockStrengthNoKeyUpdate, RowLockStrengthUpdate}
	conflicts := [4][4]bool{
		{false, false, false, true},
		{false, false, true, true},
		{false, true, true, true},
		{true, true, true, true},
	}
	ctx := context.Background()
	group := testRowLockGroup(9)
	const term = 3
	key := ReplicatedRowLockKey{Relation: 1, Key: []byte("k")}
	for hi, held := range strengths {
		for ri, requested := range strengths {
			mgr := NewRowLockManager()
			holder, requester := testRowLockOwner(1), testRowLockOwner(2)
			if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
				Action: RowLockActionAcquire, OwnerID: holder, OwnerTS: 100,
				Strength: held, WaitMode: RowLockWaitNoWait, Keys: []ReplicatedRowLockKey{key},
			}); err != nil {
				t.Fatalf("hold %d: %v", held, err)
			}
			res, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
				Action: RowLockActionAcquire, OwnerID: requester, OwnerTS: 200,
				Strength: requested, WaitMode: RowLockWaitNoWait, Keys: []ReplicatedRowLockKey{key},
			})
			if conflicts[hi][ri] {
				if !errors.Is(err, ErrRowLocked) {
					t.Errorf("held %d, requested %d: err = %v, want ErrRowLocked", held, requested, err)
				}
				continue
			}
			if err != nil || res.AcquiredCount != 1 {
				t.Errorf("held %d, requested %d: %+v, %v; want granted", held, requested, res, err)
				continue
			}
			// Both compatible holders keep their locks until released.
			for _, owner := range []RowLockOwnerID{holder, requester} {
				ver, err := mgr.Verify(group, term, owner, []ReplicatedRowLockKey{key})
				if err != nil || ver.AcquiredCount != 1 {
					t.Errorf("held %d, requested %d: verify %v = %+v, %v", held, requested, owner, ver, err)
				}
				if _, err := mgr.Release(group, term, owner, nil); err != nil {
					t.Fatal(err)
				}
			}
			if got := mgr.ActiveCount(); got != 0 {
				t.Errorf("held %d, requested %d: ActiveCount after release = %d", held, requested, got)
			}
		}
	}
}
