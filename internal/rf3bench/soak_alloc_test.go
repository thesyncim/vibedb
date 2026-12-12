package rf3bench

import (
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/resourceguard"
)

func TestSoakHarnessHotPathBoundedAllocs(t *testing.T) {
	var hist boundedLatencyHistogram
	if allocs := testing.AllocsPerRun(200, func() {
		hist.observe(2500 * time.Microsecond)
	}); allocs != 0 {
		t.Fatalf("boundedLatencyHistogram.observe allocs = %.1f, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(200, func() {
		if key := scopedSoakErrorKey(errScopeBatchUpdate, resourceguard.ErrDiskHardReserve); key != "batch_update_disk_full_53100" {
			t.Fatalf("unexpected error key %q", key)
		}
	}); allocs != 0 {
		t.Fatalf("scopedSoakErrorKey(ErrDiskHardReserve) allocs = %.1f, want 0", allocs)
	}

	snap := ConsistencySnapshot{
		ActiveRanges: 16,
		Accounts: []AccountRecord{
			{ID: "acct-00000", CustomerID: "cust-00000", Balance: 9900, Version: 2},
			{ID: "acct-00001", CustomerID: "cust-00001", Balance: 10100, Version: 2},
		},
		LedgerEntries: []LedgerRecord{
			{ID: "tx-w00-000000001", FromAccount: "acct-00000", ToAccount: "acct-00001", Amount: 100, Seq: 1},
		},
	}
	committed := []string{"tx-w00-000000001"}
	aborted := []string{"tx-w00-000000002"}
	scratch := newInvariantCheckScratch(len(snap.Accounts))
	// Warm map capacity once; subsequent periodic invariant checks reuse map buckets.
	res, _ := evaluateConsistencySnapshotWithScratch("warm", 1, snap, 2, 10_000, committed, aborted, &scratch)
	if !res.Passed {
		t.Fatalf("warmup invariant check failed: %+v", res)
	}
	// Only the summary string formatting allocates; zero map/slice re-allocations.
	allocs := testing.AllocsPerRun(100, func() {
		r, logical := evaluateConsistencySnapshotWithScratch("periodic", 10, snap, 2, 10_000, committed, aborted, &scratch)
		if !r.Passed || logical == 0 {
			t.Fatalf("invariant check failed: %+v logical=%d", r, logical)
		}
	})
	if allocs > 8 {
		t.Fatalf("evaluateConsistencySnapshotWithScratch allocs = %.1f, want <= 8 (scratch map reuse broken)", allocs)
	}
}
