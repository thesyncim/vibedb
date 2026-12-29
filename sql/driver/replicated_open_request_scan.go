//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// ScanOpenRequestHeads exposes one bounded page of the ledger's open-request
// index under the same apply and activation fences as RequestLedgerReadInto.
func (a *ReplicatedApply) ScanOpenRequestHeads(
	rangeIdentity requestledger.Digest,
	after requestledger.RequestKey,
	limit int,
	minimumApplied uint64,
) (replicatedstate.OpenRequestScanResult, error) {
	return replicatedApplyRead(a, false, func() (replicatedstate.OpenRequestScanResult, error) {
		return replstore.ScanOpenRequestHeads(a.machine, rangeIdentity, after, limit, minimumApplied)
	})
}
