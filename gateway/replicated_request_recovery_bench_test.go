package gateway

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/internal/requestledger"
)

// Isolate the driver's two-read observation pass from the scanner and Raft.
// All plans still have valid leases, so no recovery command should run.
type recoveryBenchPage []requestledger.OpenRequest

func (p recoveryBenchPage) ScanOpenRequests(context.Context, ReplicatedRoute, ReplicatedOpenRequestScan) (ReplicatedOpenRequestScanResult, error) {
	return ReplicatedOpenRequestScanResult{Applied: 1, Requests: p}, nil
}

func BenchmarkDurableRequestRecoveryLivePage(b *testing.B) {
	key, _ := durableLogicalStreamFixture(b, 2, 1)
	page := make(recoveryBenchPage, DefaultDurableRequestRecoveryPageSize)
	for i := range page {
		k := key.RequestKey
		k.Request[0] = byte(i + 1)
		page[i] = requestledger.OpenRequest{Key: k, RequestDigest: requestledger.Digest(key.Digest), Revision: 1, Phase: requestledger.PhasePlanning, PlanningLeaseExpiryIndex: 5}
	}
	recovery, err := NewDurableRequestRecovery(DurableRequestRecoveryOptions{Topology: &DurableRequestLedgerTopologyHolder{}, Requests: &staticRecoveryRequests{}, Scanner: page})
	if err != nil {
		b.Fatal(err)
	}
	var ledger DurableRequestLedgerRange
	var state durableRequestRecoveryRange
	run := func() {
		if err := recovery.passClaimedRange(b.Context(), DurableRequestRecoveryBackground, &ledger, &state); err != nil {
			b.Fatal(err)
		}
	}
	run()
	run()
	b.ReportAllocs()
	for b.Loop() {
		run()
		run()
	}
	if recovery.Snapshot().Attempts[DurableRequestRecoveryBackground] != 0 {
		b.Fatal("attempted live lease")
	}
}
