//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// SplitReceiptCut pins only positive direct-write evidence for a co-located
// child. Applied entries already have a durable quorum; the witness file is
// separately synced and does not require checkpointing the user tables.
func (a *ReplicatedApply) SplitReceiptCut() (*replicatedstate.SplitReceiptCut, error) {
	return replapply.SplitReceiptCut(a.replApplyHost())
}
