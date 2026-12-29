//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/repldriver"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
)

func snapshotLedgerContract(identity ReplicatedApplyIdentity) repldriver.SnapshotLedgerContract {
	return repldriver.SnapshotLedgerContract{
		CapacityBytes:       identity.RequestLedgerCapacityBytes,
		CleanupReserveBytes: identity.RequestLedgerCleanupReserveBytes,
		RangeStart:          identity.RequestLedgerRangeStart,
		RangeEnd:            identity.RequestLedgerRangeEnd,
		RangeIdentity:       identity.RequestLedgerRangeIdentity,
	}
}

type replSplitCaptureHost struct {
	apply *ReplicatedApply
	base  ReplicatedShardStoreIdentity
}

func (h replSplitCaptureHost) CheckpointGroup() *durable.CheckpointGroup {
	return h.apply.database.checkpointGroup
}

func (h replSplitCaptureHost) CaptureTable() *durable.Table {
	return h.apply.database.getReplicatedCaptureTable()
}

func (h replSplitCaptureHost) ValidateSplitRelations(partitioner *rangesplit.Partitioner, proofErr error) error {
	return validateReplicatedSplitRelations(h.apply.database.replicatedBundleIdentityLocked(h.base), partitioner, proofErr)
}

func (h replSplitCaptureHost) EnsureCaptureTable() (*durable.Table, error) {
	return h.apply.database.ensureReplicatedCaptureStorageLocked()
}

func (h replSplitCaptureHost) RelationStorage() replicatedstate.RelationStorage {
	return h.apply
}

// servingMachineOptions is the configuration every serving state machine of
// this claim shares, however the claim was minted: opened from disk, activated
// from a split child, installed from a snapshot, or restored.
func (a *ReplicatedApply) servingMachineOptions(base ReplicatedShardStoreIdentity) replicatedstate.Options {
	identity := a.identity
	return repldriver.BuildServingMachineOptions(
		replSplitCaptureHost{apply: a, base: base.Clone()},
		repldriver.ServingMachineSpec{
			TxnLimits:   identity.TxnLimits,
			MaxSessions: identity.MaxSessions,
			RetryWindow: identity.RetryWindow,
			Ledger:      snapshotLedgerContract(identity),
		},
	)
}
