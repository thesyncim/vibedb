//go:build !norepl

package driver

import (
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
	if a == nil || a.database == nil {
		return replicatedstate.OpenRequestScanResult{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedstate.OpenRequestScanResult{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return replicatedstate.OpenRequestScanResult{}, err
	}
	return a.machine.ScanOpenRequestHeads(rangeIdentity, after, limit, minimumApplied)
}
