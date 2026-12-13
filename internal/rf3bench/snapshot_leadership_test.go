package rf3bench_test

import (
	"context"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rf3bench/rf3cluster"
)

// TestSnapshotTotalsObservesAcrossLeaderTransfers pins that a consistency
// snapshot taken while range leadership moves is re-addressed to the successor
// leadership instead of surfacing the refused ReadIndex as a failed
// observation. Each transfer isolates the old leader until CheckQuorum steps
// it down, which refuses any snapshot barrier issued on it meanwhile.
func TestSnapshotTotalsObservesAcrossLeaderTransfers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	const initialRanges = 4
	cluster, err := rf3cluster.New(ctx, rf3cluster.Config{
		InitialRanges: initialRanges,
		MaxRanges:     initialRanges,
		LanesPerNode:  2,
		TickInterval:  15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("start real RF3 multi-range cluster: %v", err)
	}
	defer func() {
		if closeErr := cluster.Close(); closeErr != nil {
			t.Errorf("close cluster: %v", closeErr)
		}
	}()

	const transfers = 2 * initialRanges
	transferErr := make(chan error, 1)
	go func() {
		defer close(transferErr)
		for i := range transfers {
			if _, err := cluster.TransferLeader(ctx, i); err != nil {
				transferErr <- err
				return
			}
		}
	}()

	snapshots := 0
	for done := false; !done; {
		select {
		case err, ok := <-transferErr:
			if ok {
				t.Fatalf("transfer leader: %v", err)
			}
			done = true
		default:
		}
		snapCtx, snapCancel := context.WithTimeout(ctx, 15*time.Second)
		snap, err := cluster.SnapshotTotals(snapCtx)
		snapCancel()
		if err != nil {
			t.Fatalf("snapshot %d during leader transfers: %v", snapshots, err)
		}
		if snap.ActiveRanges != initialRanges {
			t.Fatalf("snapshot %d active ranges = %d, want %d", snapshots, snap.ActiveRanges, initialRanges)
		}
		snapshots++
	}
	t.Logf("%d snapshots observed across %d leader transfers", snapshots, transfers)
}
