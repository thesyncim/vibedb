package raftmember

import (
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// AdoptRuntime constructs the sole synchronous owner of wal, database, and
// apply. Read-only qualification failures leave ownership with the caller. Once
// BeginIncarnation is attempted, ownership transfers to the returned Runtime;
// if setup then fails, AdoptRuntime closes all three handles. A nonnil Runtime
// is returned with the joined error only when that cleanup needs a retry.
//
// The caller must already exclusively own the three handles and must not use
// them concurrently with this call or after a successful ownership transfer.
func AdoptRuntime(
	wal *raftstore.Store,
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
) (*Runtime, error) {
	return adoptRuntime(wal, database, apply, 0, false)
}

// AdoptPipelinedRuntime constructs the production commit path backed by
// upstream Raft's ordered asynchronous append/apply protocol. The Runtime
// remains single-owner; only WAL I/O executes on its dedicated append lane.
func AdoptPipelinedRuntime(
	wal *raftstore.Store,
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
) (*Runtime, error) {
	return adoptRuntime(wal, database, apply, 0, true)
}

// AdoptStagedRuntime adopts one preplanned learner incarnation. The first
// attempt mints expected; an exact retry may reclaim it only through the WAL's
// pristine-incarnation proof. It never silently advances to expected+1.
func AdoptStagedRuntime(
	wal *raftstore.Store,
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
	expected uint64,
) (*Runtime, error) {
	if expected == 0 {
		return nil, ErrRuntimeOwnership
	}
	return adoptRuntime(wal, database, apply, expected, false)
}

// AdoptPipelinedStagedRuntime is the asynchronous-storage counterpart of
// AdoptStagedRuntime for a preplanned learner incarnation.
func AdoptPipelinedStagedRuntime(
	wal *raftstore.Store,
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
	expected uint64,
) (*Runtime, error) {
	if expected == 0 {
		return nil, ErrRuntimeOwnership
	}
	return adoptRuntime(wal, database, apply, expected, true)
}

// AdoptNodeRuntime constructs one pipelined member on the node-wide log. The
// caller must durably allocate the group's node incarnation and bind
// persistence before adoption. The Runtime owns database and apply after the
// SQL ownership claim, but the node store and its device sequencer remain
// node-level resources owned by the caller.
func AdoptNodeRuntime(
	persistence *NodeRuntimePersistence,
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
) (*Runtime, error) {
	if persistence == nil || persistence.stable == nil || persistence.sequencer == nil ||
		database == nil || apply == nil || persistence.incarnation == 0 {
		return nil, ErrRuntimeOwnership
	}
	group := persistence.stable
	if err := ValidateNodeApplyCapacity(group, apply); err != nil {
		return nil, err
	}
	profile, err := apply.CapacityQualificationProfile()
	if err != nil {
		return nil, err
	}
	identity, err := runtimeIdentityFromNodeGroup(group, profile)
	if err != nil {
		return nil, err
	}
	descriptor, err := group.Descriptor()
	if err != nil || descriptor.LogKey != persistence.group || descriptor.MemberID != identity.MemberID {
		return nil, ErrNodePersistenceBinding
	}
	incarnation, err := group.NodeIncarnation()
	if err != nil || incarnation != persistence.incarnation {
		return nil, ErrNodePersistenceBinding
	}
	if err = apply.ClaimRuntimeOwnership(database); err != nil {
		return nil, fmt.Errorf("%w: claim SQL apply ownership: %w", ErrRuntimeOwnership, err)
	}
	runtime := &Runtime{
		stable: group, database: database, apply: apply, nodePersistence: persistence,
		identity: identity,
	}
	runtime.node, err = raftmodel.NewPipelinedNodeWithOptions(
		identity.MemberID, incarnation, group, apply,
		raftmodel.NodeOptions{ElectionGate: runtime.authorityElectionGate},
	)
	if err != nil {
		return runtime.abortAdoption(fmt.Errorf("raftmember: construct node: %w", err))
	}
	if err = runtime.node.BindMembershipTransitionContext(); err != nil {
		return runtime.abortAdoption(fmt.Errorf("raftmember: bind membership transition context: %w", err))
	}
	runtime.pipelined, err = newPipelinedRuntime(runtime)
	if err != nil {
		return runtime.abortAdoption(fmt.Errorf("raftmember: construct node append lane: %w", err))
	}
	runtime.reportRaftMemory()
	return runtime, nil
}

// reportRaftMemory reserves this group's baseline raftmodel.GroupBaseBytes
// from the installed node ledger until Close completes. ReserveAtLeast ensures
// opening committed groups on restart never fails, while recording oversubscription
// and enforcing dynamic inflight proposal reservations against ShareRaft.
func (runtime *Runtime) reportRaftMemory() {
	if ledger := nodemem.Installed(); ledger != nil {
		grant, err := ledger.Raft.ReserveAtLeast(raftmodel.GroupBaseBytes, raftmodel.GroupBaseBytes)
		if err == nil {
			runtime.memory = ledger
			runtime.memoryBaseGrant = grant
		}
	}
}

func (runtime *Runtime) reserveProposalMemory(n int64) error {
	if runtime.memory == nil || n <= 0 {
		return nil
	}
	if !runtime.memory.Raft.TryReserve(n) {
		return nodemem.ErrRaftMemory
	}
	runtime.proposalMemoryReserved += n
	return nil
}

func (runtime *Runtime) releaseProposalMemory() {
	if runtime.memory != nil && runtime.proposalMemoryReserved > 0 {
		runtime.memory.Raft.Release(runtime.proposalMemoryReserved)
		runtime.proposalMemoryReserved = 0
	}
}

// RuntimeIdentityFromNodeGroup returns the exact portable member identity that
// a bound apply claim may adopt from the node-wide log.
func RuntimeIdentityFromNodeGroup(
	group *raftstore.GroupView,
	apply *sqldriver.ReplicatedApply,
) (RuntimeIdentity, error) {
	if apply == nil {
		return RuntimeIdentity{}, sqldriver.ErrReplicatedApplyClosed
	}
	profile, err := apply.CapacityQualificationProfile()
	if err != nil {
		return RuntimeIdentity{}, err
	}
	return runtimeIdentityFromNodeGroup(group, profile)
}

func runtimeIdentityFromNodeGroup(
	group *raftstore.GroupView,
	profile sqldriver.ReplicatedApplyCapacityProfile,
) (RuntimeIdentity, error) {
	binding, err := BindingFromNodeGroup(group, profile.Binding.Authority)
	if err != nil {
		return RuntimeIdentity{}, err
	}
	if binding != profile.Binding {
		return RuntimeIdentity{}, ErrBindingMismatch
	}
	incarnation, err := group.NodeIncarnation()
	if err != nil || incarnation == 0 {
		return RuntimeIdentity{}, errors.Join(ErrRuntimeOwnership, err)
	}
	return RuntimeIdentity{
		Group: GroupKey{
			ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
			TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
			ShardIncarnation:      binding.ShardIncarnation, GroupID: binding.GroupID,
		},
		Distribution: strings.Clone(binding.Distribution), Shard: strings.Clone(binding.Shard),
		AllocationGeneration: binding.AllocationGeneration, MemberID: binding.MemberID,
		StoreID: binding.StoreID, NodeIncarnation: incarnation,
		RelationManifestDigest: profile.RelationManifestDigest,
	}, nil
}

func adoptRuntime(
	wal *raftstore.Store,
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
	expected uint64,
	pipelined bool,
) (*Runtime, error) {
	if wal == nil || database == nil || apply == nil {
		return nil, ErrRuntimeOwnership
	}
	if err := ValidateImmutableBaseApplyCapacity(wal, apply); err != nil {
		return nil, err
	}
	profile, err := apply.CapacityQualificationProfile()
	if err != nil {
		return nil, err
	}
	liveBinding, err := BindingFromWAL(wal, profile.Binding.Authority)
	if err != nil {
		return nil, err
	}
	if liveBinding != profile.Binding {
		return nil, ErrBindingMismatch
	}
	current := wal.CurrentIncarnation()
	resume := expected != 0 && current == expected
	if expected != 0 && !resume && (current == ^uint64(0) || current+1 != expected) {
		return nil, ErrRuntimeOwnership
	}
	// This is the ownership transfer point. It atomically retires the public SQL
	// connector so no session can race incarnation minting or Node construction.
	if err := apply.ClaimRuntimeOwnership(database); err != nil {
		return nil, fmt.Errorf("%w: claim SQL apply ownership: %w", ErrRuntimeOwnership, err)
	}

	sealed := wal.Identity()
	runtime := &Runtime{
		wal: wal, stable: wal, database: database, apply: apply,
		identity: RuntimeIdentity{
			Group: GroupKey{
				ClusterID: sealed.ClusterID, ClusterIncarnation: sealed.ClusterIncarnation,
				TopologyRecoveryEpoch: wal.TopologyRecoveryEpoch(),
				ShardIncarnation:      sealed.ShardIncarnation,
				GroupID:               sealed.GroupID,
			},
			Distribution: strings.Clone(sealed.Distribution),
			Shard:        strings.Clone(sealed.Shard), AllocationGeneration: sealed.AllocationGeneration,
			MemberID: sealed.MemberID, StoreID: sealed.StoreID,
			RelationManifestDigest: profile.RelationManifestDigest,
		},
	}
	var incarnation uint64
	if resume {
		err = wal.ResumePristineIncarnation(expected)
		incarnation = expected
	} else {
		incarnation, err = wal.BeginIncarnation()
		if err == nil && expected != 0 && incarnation != expected {
			err = ErrRuntimeOwnership
		}
	}
	if err != nil {
		return runtime.abortAdoption(fmt.Errorf("raftmember: begin incarnation: %w", err))
	}
	runtime.identity.NodeIncarnation = incarnation
	if pipelined {
		runtime.node, err = raftmodel.NewPipelinedNodeWithOptions(
			sealed.MemberID, incarnation, wal, apply,
			raftmodel.NodeOptions{ElectionGate: runtime.authorityElectionGate},
		)
	} else {
		runtime.node, err = raftmodel.NewNodeWithOptions(
			sealed.MemberID, incarnation, wal, apply,
			raftmodel.NodeOptions{ElectionGate: runtime.authorityElectionGate},
		)
	}
	if err != nil {
		return runtime.abortAdoption(fmt.Errorf("raftmember: construct node: %w", err))
	}
	if err = runtime.node.BindMembershipTransitionContext(); err != nil {
		return runtime.abortAdoption(fmt.Errorf("raftmember: bind membership transition context: %w", err))
	}
	if pipelined {
		runtime.pipelined, err = newPipelinedRuntime(runtime)
		if err != nil {
			return runtime.abortAdoption(fmt.Errorf("raftmember: construct append lane: %w", err))
		}
	}
	runtime.reportRaftMemory()
	return runtime, nil
}

func (runtime *Runtime) abortAdoption(setupErr error) (*Runtime, error) {
	closeErr := runtime.Close()
	if closeErr == nil {
		return nil, setupErr
	}
	return runtime, errors.Join(setupErr, closeErr)
}
