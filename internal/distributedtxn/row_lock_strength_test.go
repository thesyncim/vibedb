package distributedtxn

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func TestRowLockStrengthConflictsWith(t *testing.T) {
	ctx := context.Background()
	keys := [][]byte{[]byte("row")}
	for held := RowLockStrengthKeyShare; held <= RowLockStrengthUpdate; held++ {
		for requested := RowLockStrengthKeyShare; requested <= RowLockStrengthUpdate; requested++ {
			store := NewMemoryParticipantStore()
			req := RowLockAcquireRequest{Keys: keys, Strength: held, WaitMode: RowLockWaitNoWait}
			if _, err := store.AcquireRowLocks(ctx, 1, 1, hlc.Timestamp{}, req); err != nil {
				t.Fatal(err)
			}
			req.Strength = requested
			res, err := store.AcquireRowLocks(ctx, 1, 2, hlc.Timestamp{}, req)
			if held.ConflictsWith(requested) {
				if !errors.Is(err, ErrRowLocked) {
					t.Errorf("held %d, requested %d: error = %v, want ErrRowLocked", held, requested, err)
				}
			} else if err != nil || !res.Acquired(0) {
				t.Errorf("held %d, requested %d: %+v, %v, want granted", held, requested, res, err)
			}
		}
	}
}
