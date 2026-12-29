package repldriver

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestSnapshotLedgerOptionsPreserveExactContract(t *testing.T) {
	contract := SnapshotLedgerContract{
		CapacityBytes:       64 << 20,
		CleanupReserveBytes: 8 << 20,
		RangeStart:          [32]byte{1},
		RangeEnd:            [32]byte{2},
		RangeIdentity:       [32]byte{3},
	}
	base := replicatedstate.Options{
		TxnLimits:   durable.TxnLimits{MaxTables: 16, MaxDocuments: 1024, MaxBytes: 384 << 20},
		MaxSessions: 32,
		RetryWindow: 8,
	}
	got := ApplySnapshotLedgerOptions(contract, base)
	if got.RequestLedgerCapacityBytes != contract.CapacityBytes ||
		got.RequestLedgerCleanupReserveBytes != contract.CleanupReserveBytes ||
		[32]byte(got.RequestLedgerRange.Start) != contract.RangeStart ||
		[32]byte(got.RequestLedgerRange.End) != contract.RangeEnd ||
		[32]byte(got.RequestLedgerRange.Identity) != contract.RangeIdentity ||
		got.TxnLimits != base.TxnLimits ||
		got.MaxSessions != base.MaxSessions ||
		got.RetryWindow != base.RetryWindow {
		t.Fatalf("contract changed: %+v", got)
	}
	zero := ApplySnapshotLedgerOptions(SnapshotLedgerContract{}, got)
	if zero.RequestLedgerCapacityBytes != 0 ||
		zero.RequestLedgerCleanupReserveBytes != 0 ||
		zero.RequestLedgerRange != (replicatedstate.RequestLedgerRange{}) {
		t.Fatal("disabled identity retained stale ledger contract")
	}
}
