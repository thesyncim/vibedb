//go:build !norepl

package driver

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

func (a *ReplicatedApply) observeMutationAttempt(
	keys replicatedstate.AttemptedMutationKeys,
	updateErr error,
) {
	if a == nil || a.table == nil || keys.Len() == 0 {
		return
	}
	if a.attemptState == replicatedAttemptIdle ||
		(a.table.collection.Generation() == a.attemptGeneration &&
			a.table.collection.PersistenceError() == nil &&
			!errors.Is(updateErr, durable.ErrCommitOutcomeUnknown) &&
			!(a.attemptState == replicatedAttemptBatch && updateErr == nil)) {
		return
	}
	if a.table.conflicts.recordWriteIfNoActive() {
		return
	}
	a.attemptKeys.keys = keys
	a.table.conflicts.recordBinary(&a.attemptKeys)
	a.attemptKeys.keys = replicatedstate.AttemptedMutationKeys{}
}

// ApplyNormal implements raftmodel.StateMachine under the SQL publication lock.
func (a *ReplicatedApply) ApplyNormal(meta raftmodel.ApplyMeta, data []byte) (raftmodel.Publication, error) {
	publication, _, err := replapply.ApplyNormal(a.replApplyHost(), meta, data, false)
	return publication, err
}

// ApplyNormalWithCompletion carries the original durable result to the Raft settlement lane.
func (a *ReplicatedApply) ApplyNormalWithCompletion(meta raftmodel.ApplyMeta, data []byte) (raftmodel.Publication, []byte, error) {
	return replapply.ApplyNormal(a.replApplyHost(), meta, data, true)
}

// ApplyNormalBatch implements raftmodel.NormalBatchStateMachine under one SQL publication lock.
func (a *ReplicatedApply) ApplyNormalBatch(
	entries []raftmodel.NormalApply,
	dataChainWitnesses [][32]byte,
) (int, raftmodel.Publication, error) {
	return replapply.ApplyNormalBatch(a.replApplyHost(), entries, dataChainWitnesses, nil)
}

// ApplyNormalBatchWithCompletions is ApplyNormalBatch with bounded original result capture.
func (a *ReplicatedApply) ApplyNormalBatchWithCompletions(
	entries []raftmodel.NormalApply,
	dataChainWitnesses [][32]byte,
	completions *raftmodel.NormalApplyBatchCompletions,
) (int, raftmodel.Publication, error) {
	if completions != nil {
		completions.Reset()
	}
	return replapply.ApplyNormalBatch(a.replApplyHost(), entries, dataChainWitnesses, completions)
}

// BatchCompletionStats returns a detached fast-settlement counter cut.
func (a *ReplicatedApply) BatchCompletionStats() ReplicatedApplyBatchCompletionStats {
	v, _ := replapply.ApplyRead(a.replApplyHost(), false, func() (ReplicatedApplyBatchCompletionStats, error) {
		return ReplicatedApplyBatchCompletionStats{
			Batches: a.batchCompletionBatches, Entries: a.batchCompletionEntries,
			CompleteBatches: a.batchCompletionComplete,
		}, nil
	})
	return v
}

// ApplyConfiguration implements raftmodel.StateMachine under the SQL publication lock.
func (a *ReplicatedApply) ApplyConfiguration(meta raftmodel.ApplyMeta, conf *pb.ConfState) (raftmodel.Publication, error) {
	return replapply.ApplyConfiguration(a.replApplyHost(), meta, conf)
}

// InstallSnapshot implements raftmodel.StateMachine.
func (a *ReplicatedApply) InstallSnapshot(snapshot *pb.Snapshot) (raftmodel.Publication, error) {
	return replapply.InstallSnapshot(a.replApplyHost(), snapshot)
}

// AdmitCommand delegates the bounded, non-reserving pre-proposal check.
func (a *ReplicatedApply) AdmitCommand(data []byte) error {
	return replapply.AdmitCommandAt(a.replApplyHost(), data, hlc.Timestamp{})
}

// AdmitCommandAt is AdmitCommand with the proposing leader's commit clock estimate.
func (a *ReplicatedApply) AdmitCommandAt(data []byte, leaderClock hlc.Timestamp) error {
	return replapply.AdmitCommandAt(a.replApplyHost(), data, leaderClock)
}

// LookupCompletion returns an owned exact completion envelope.
func (a *ReplicatedApply) LookupCompletion(data []byte) (replicatedstate.CompletionLookup, error) {
	return replicatedApplyRead(a, false, func() (replicatedstate.CompletionLookup, error) {
		return a.machine.LookupCompletion(data)
	})
}

// LookupCompletionInto returns an exact completion in caller-owned storage.
func (a *ReplicatedApply) LookupCompletionInto(data []byte, dst []byte) (replicatedstate.CompletionLookup, error) {
	return replicatedApplyRead(a, false, func() (replicatedstate.CompletionLookup, error) {
		return a.machine.LookupCompletionInto(data, dst)
	})
}

// BeginCompletionLookupBatch captures one exact completion snapshot under the SQL read fence.
func (a *ReplicatedApply) BeginCompletionLookupBatch(
	workspace *CompletionLookupWorkspace,
	expected raftmodel.Publication,
) error {
	if a == nil || a.database == nil {
		return ErrReplicatedApplyClosed
	}
	if workspace == nil || workspace.owner != nil {
		return replicatedstate.ErrCompletionWorkspaceBusy
	}
	a.database.mu.RLock()
	if err := a.checkLocked(); err != nil {
		a.database.mu.RUnlock()
		return err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		a.database.mu.RUnlock()
		return err
	}
	if err := a.machine.BeginCompletionLookupBatch(&workspace.machine, expected); err != nil {
		a.database.mu.RUnlock()
		return err
	}
	workspace.owner = a
	return nil
}

// LookupCompletionIntoWorkspace resolves one command through the held batch cut.
func (a *ReplicatedApply) LookupCompletionIntoWorkspace(
	workspace *CompletionLookupWorkspace,
	data []byte,
	dst []byte,
) (replicatedstate.CompletionLookup, error) {
	if workspace == nil || workspace.owner != a {
		return replicatedstate.CompletionLookup{}, replicatedstate.ErrCompletionWorkspaceBusy
	}
	return a.machine.LookupCompletionIntoWorkspace(&workspace.machine, data, dst)
}

// EndCompletionLookupBatch releases the exact completion snapshot and SQL read fence.
func (a *ReplicatedApply) EndCompletionLookupBatch(workspace *CompletionLookupWorkspace) error {
	if a == nil || a.database == nil || workspace == nil || workspace.owner != a {
		return replicatedstate.ErrCompletionWorkspaceBusy
	}
	workspace.owner = nil
	err := a.machine.EndCompletionLookupBatch(&workspace.machine)
	a.database.mu.RUnlock()
	return err
}

// Release drops every inactive reusable snapshot buffer retained by workspace.
func (workspace *CompletionLookupWorkspace) Release() error {
	if workspace == nil {
		return nil
	}
	if workspace.owner != nil {
		return replicatedstate.ErrCompletionWorkspaceBusy
	}
	return workspace.machine.Release()
}

// DirectCommitReceipt only exposes a positive, exact applied witness while live.
func (a *ReplicatedApply) DirectCommitReceipt(command replication.CommandView, manifest [32]byte) (int64, bool) {
	return replapply.DirectCommitReceipt(a.replApplyHost(), command, manifest)
}
