//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
)

// ScanOpenRequestHeads exposes one bounded page of the ledger's open-request
// index under the same apply and activation fences as RequestLedgerReadInto.
func (a *ReplicatedApply) ScanOpenRequestHeads(
	rangeIdentity replstore.RequestLedgerDigest,
	after replstore.RequestKey,
	limit int,
	minimumApplied uint64,
) (replstore.OpenRequestScanResult, error) {
	return replicatedApplyRead(a, false, func() (replstore.OpenRequestScanResult, error) {
		return replstore.ScanOpenRequestHeads(a.machine, rangeIdentity, after, limit, minimumApplied)
	})
}
