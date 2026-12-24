//go:build !norepl

package driver

import "github.com/thesyncim/vibedb/internal/replicatedstate"

// SplitReceiptCut pins only positive direct-write evidence for a co-located
// child. Applied entries already have a durable quorum; the witness file is
// separately synced and does not require checkpointing the user tables.
func (a *ReplicatedApply) SplitReceiptCut() (*replicatedstate.SplitReceiptCut, error) {
	if a == nil || a.database == nil {
		return nil, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return nil, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return nil, err
	}
	return a.machine.SplitReceiptCut()
}
