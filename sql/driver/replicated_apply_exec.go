//go:build !norepl

package driver

import (
	"crypto/sha256"
	"errors"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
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
	// The core invokes this only while the wrapper still holds database.mu.
	// A generation move proves publication; a sticky persistence failure makes
	// the in-process outcome uncertain. A checkpoint-group decision failure can
	// report the same uncertainty without changing either table signal, so
	// its explicit outcome-unknown classification also advances conservatively.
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

// ApplyNormal implements raftmodel.StateMachine under the SQL publication
// lock, pairing durable user/system mutation with conflict-clock publication.
func (a *ReplicatedApply) ApplyNormal(
	meta raftmodel.ApplyMeta,
	data []byte,
) (raftmodel.Publication, error) {
	publication, _, err := a.applyNormal(meta, data, false)
	return publication, err
}

// ApplyNormalWithCompletion carries the original durable result to the Raft
// settlement lane without changing explicit post-apply lookup semantics.
func (a *ReplicatedApply) ApplyNormalWithCompletion(
	meta raftmodel.ApplyMeta, data []byte,
) (raftmodel.Publication, []byte, error) {
	return a.applyNormal(meta, data, true)
}

func (a *ReplicatedApply) applyNormal(
	meta raftmodel.ApplyMeta, data []byte, captureCompletion bool,
) (raftmodel.Publication, []byte, error) {
	if a == nil || a.database == nil {
		return raftmodel.Publication{}, nil, ErrReplicatedApplyClosed
	}
	a.database.mu.Lock()
	defer a.database.mu.Unlock()
	if err := a.checkLocked(); err != nil {
		return raftmodel.Publication{}, nil, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return raftmodel.Publication{}, nil, err
	}
	a.attemptGeneration = a.table.collection.Generation()
	a.attemptState = replicatedAttemptSingle
	var publication raftmodel.Publication
	var completion []byte
	var err error
	if captureCompletion {
		publication, completion, err = a.machine.ApplyNormalWithCompletion(meta, data)
	} else {
		publication, err = a.machine.ApplyNormal(meta, data)
	}
	a.attemptState = replicatedAttemptIdle
	a.attemptGeneration = 0
	return publication, completion, err
}

// ApplyNormalBatch implements raftmodel.NormalBatchStateMachine under one SQL
// publication lock. The underlying Machine publishes an exact prefix through
// one checkpoint-group transaction and reports the union of its logically
// attempted user keys to the conflict clock.
func (a *ReplicatedApply) ApplyNormalBatch(
	entries []raftmodel.NormalApply,
	dataChainWitnesses [][32]byte,
) (int, raftmodel.Publication, error) {
	clear(dataChainWitnesses[:min(len(entries), len(dataChainWitnesses))])
	if a == nil || a.database == nil {
		return 0, raftmodel.Publication{}, ErrReplicatedApplyClosed
	}
	a.database.mu.Lock()
	defer a.database.mu.Unlock()
	if err := a.checkLocked(); err != nil {
		return 0, raftmodel.Publication{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return 0, raftmodel.Publication{}, err
	}
	a.attemptGeneration = a.table.collection.Generation()
	a.attemptState = replicatedAttemptBatch
	applied, publication, err := a.machine.ApplyNormalBatch(entries, dataChainWitnesses)
	a.attemptState = replicatedAttemptIdle
	a.attemptGeneration = 0
	return applied, publication, err
}

// ApplyNormalBatchWithCompletions is ApplyNormalBatch with bounded original
// result capture for the direct settlement lane.
func (a *ReplicatedApply) ApplyNormalBatchWithCompletions(
	entries []raftmodel.NormalApply,
	dataChainWitnesses [][32]byte,
	completions *raftmodel.NormalApplyBatchCompletions,
) (int, raftmodel.Publication, error) {
	if completions == nil {
		return a.ApplyNormalBatch(entries, dataChainWitnesses)
	}
	completions.Reset()
	clear(dataChainWitnesses[:min(len(entries), len(dataChainWitnesses))])
	if a == nil || a.database == nil {
		return 0, raftmodel.Publication{}, ErrReplicatedApplyClosed
	}
	a.database.mu.Lock()
	defer a.database.mu.Unlock()
	if err := a.checkLocked(); err != nil {
		return 0, raftmodel.Publication{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return 0, raftmodel.Publication{}, err
	}
	a.attemptGeneration = a.table.collection.Generation()
	a.attemptState = replicatedAttemptBatch
	applied, publication, err := a.machine.ApplyNormalBatchWithCompletions(
		entries, dataChainWitnesses, completions,
	)
	if err == nil && applied > 0 {
		a.batchCompletionBatches++
		captured := 0
		complete := true
		for index := 0; index < applied; index++ {
			if len(entries[index].Data) == 0 {
				continue
			}
			if _, ok := completions.Completion(index); ok {
				captured++
			} else {
				complete = false
			}
		}
		a.batchCompletionEntries += uint64(captured)
		if complete {
			a.batchCompletionComplete++
		}
	}
	a.attemptState = replicatedAttemptIdle
	a.attemptGeneration = 0
	return applied, publication, err
}

// BatchCompletionStats returns a detached fast-settlement counter cut.
func (a *ReplicatedApply) BatchCompletionStats() ReplicatedApplyBatchCompletionStats {
	if a == nil || a.database == nil {
		return ReplicatedApplyBatchCompletionStats{}
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if a.checkLocked() != nil {
		return ReplicatedApplyBatchCompletionStats{}
	}
	return ReplicatedApplyBatchCompletionStats{
		Batches: a.batchCompletionBatches, Entries: a.batchCompletionEntries,
		CompleteBatches: a.batchCompletionComplete,
	}
}

// ApplyConfiguration implements raftmodel.StateMachine under the SQL
// publication lock.
func (a *ReplicatedApply) ApplyConfiguration(
	meta raftmodel.ApplyMeta,
	conf *pb.ConfState,
) (raftmodel.Publication, error) {
	if a == nil || a.database == nil {
		return raftmodel.Publication{}, ErrReplicatedApplyClosed
	}
	a.database.mu.Lock()
	defer a.database.mu.Unlock()
	if err := a.checkLocked(); err != nil {
		return raftmodel.Publication{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return raftmodel.Publication{}, err
	}
	return a.machine.ApplyConfiguration(meta, conf)
}

// InstallSnapshot implements raftmodel.StateMachine. The underlying machine
// initializes from its exact static bootstrap or binds an already-staged exact
// candidate to a certified immutable Raft base.
func (a *ReplicatedApply) InstallSnapshot(
	snapshot *pb.Snapshot,
) (raftmodel.Publication, error) {
	if a == nil || a.database == nil {
		return raftmodel.Publication{}, ErrReplicatedApplyClosed
	}
	a.database.mu.Lock()
	defer a.database.mu.Unlock()
	if err := a.checkLocked(); err != nil {
		return raftmodel.Publication{}, err
	}
	if a.walBaseState >= walBaseSelectActive {
		return raftmodel.Publication{}, ErrReplicatedApplyBusy
	}
	pending := a.activationBasePending
	if pending != ([sha256.Size]byte{}) {
		certificate, err := replicatedstate.OpenSnapshotBase(snapshot)
		if err != nil || certificate.Digest != pending {
			return raftmodel.Publication{}, errors.Join(
				ErrReplicatedApplyBasePending, err,
			)
		}
	}
	publication, err := a.machine.InstallSnapshot(snapshot)
	if err == nil && pending != ([sha256.Size]byte{}) {
		if a.database.checkpointGroup == nil {
			return publication, ErrReplicatedApplyMismatch
		}
		if err = a.database.checkpointGroup.Checkpoint(); err != nil {
			return publication, err
		}
		a.activationBasePending = [sha256.Size]byte{}
		a.database.replicatedSeedPending = false
	}
	return publication, err
}

// AdmitCommand delegates the bounded, non-reserving pre-proposal check. A nil
// result does not grant serving or reserve session capacity.
func (a *ReplicatedApply) AdmitCommand(data []byte) error {
	return a.AdmitCommandAt(data, hlc.Timestamp{})
}

// AdmitCommandAt is AdmitCommand with the proposing leader's estimate of the
// commit clock its entry will apply at (replicatedstate.Machine.AdmitCommandAt).
func (a *ReplicatedApply) AdmitCommandAt(data []byte, leaderClock hlc.Timestamp) error {
	if a == nil || a.database == nil {
		return ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkActiveLocked(); err != nil {
		return err
	}
	err := a.machine.AdmitCommandAt(data, leaderClock)
	if err == nil {
		return nil
	}
	// Machine admission returns the exact first causal error even when that
	// error poisons the durable apply boundary. Attach the constant-size health
	// result so a Runtime can terminally classify the first failure rather than
	// discovering ErrApplyPoisoned only on a later proposal.
	if _, healthErr := a.machine.SessionCapacityState(); healthErr != nil {
		return errors.Join(err, healthErr)
	}
	return err
}

// LookupCompletion returns an owned exact completion envelope.
func (a *ReplicatedApply) LookupCompletion(
	data []byte,
) (replicatedstate.CompletionLookup, error) {
	if a == nil || a.database == nil {
		return replicatedstate.CompletionLookup{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedstate.CompletionLookup{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return replicatedstate.CompletionLookup{}, err
	}
	return a.machine.LookupCompletion(data)
}

// LookupCompletionInto returns an exact completion in caller-owned storage.
// The destination contract is defined by
// [replicatedstate.Machine.LookupCompletionInto].
func (a *ReplicatedApply) LookupCompletionInto(
	data []byte,
	dst []byte,
) (replicatedstate.CompletionLookup, error) {
	if a == nil || a.database == nil {
		return replicatedstate.CompletionLookup{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedstate.CompletionLookup{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return replicatedstate.CompletionLookup{}, err
	}
	return a.machine.LookupCompletionInto(data, dst)
}

// BeginCompletionLookupBatch captures one exact completion snapshot and holds
// the SQL publication fence until EndCompletionLookupBatch. Every lookup in
// the batch observes the same activated ReplicatedApply owner and durable cut.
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

// LookupCompletionIntoWorkspace resolves one command through the exact cut
// held by BeginCompletionLookupBatch into caller-owned result storage.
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

// EndCompletionLookupBatch releases the exact completion snapshot and SQL
// publication fence. The workspace remains warm for a later batch.
func (a *ReplicatedApply) EndCompletionLookupBatch(
	workspace *CompletionLookupWorkspace,
) error {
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

// DirectCommitReceipt only exposes a positive, exact applied witness while
// this SQL incarnation is still live.
func (a *ReplicatedApply) DirectCommitReceipt(command replication.CommandView, manifest [32]byte) (int64, bool) {
	if a == nil || a.database == nil {
		return 0, false
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if a.checkLocked() != nil || a.checkActivationBaseLocked() != nil {
		return 0, false
	}
	return a.machine.DirectCommitReceipt(command, manifest)
}
