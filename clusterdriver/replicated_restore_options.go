package clusterdriver

import (
	"github.com/thesyncim/vibedb/internal/repldriver"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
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
	return h.apply.database.CheckpointGroup()
}

func (h replSplitCaptureHost) CaptureTable() *durable.Table {
	return h.apply.database.ReplicatedCaptureTable()
}

func (h replSplitCaptureHost) ValidateSplitRelations(partitioner *repldriver.Partitioner, proofErr error) error {
	base := h.base
	if relations, _ := h.apply.database.GetClusterSlot(sqldriver.ClusterSlotReplicatedRelations).([]replicatedOpenRelation); len(relations) > 0 {
		base = base.Clone()
		for i := range relations {
			relation := relations[i].entry.identity()
			relation.Relation = uint16(len(base.Relations) + 1)
			base.Relations = append(base.Relations, relation)
		}
		base.RelationCount = uint16(len(base.Relations))
	}
	return validateReplicatedSplitRelations(base, partitioner, proofErr)
}

func (h replSplitCaptureHost) EnsureCaptureTable() (*durable.Table, error) {
	return ensureReplicatedCaptureStorageLocked(h.apply.database)
}

func (h replSplitCaptureHost) RelationStorage() repldriver.RelationStorage {
	return h.apply
}

// servingMachineOptions is the configuration every serving state machine of
// this claim shares, however the claim was minted: opened from disk, activated
// from a split child, installed from a snapshot, or restored.
func (a *ReplicatedApply) servingMachineOptions(base ReplicatedShardStoreIdentity) repldriver.Options {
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
