package multiraft

import (
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	pb "go.etcd.io/raft/v3/raftpb"
)

// ProposeControl synchronously admits one bounded, caller-authorized control
// command to the local core. Unlike EnqueueProposal, success means admission
// has occurred, so a caller can suppress in-flight retries without retaining
// commands the core actually refused. Success still does not imply commit.
func (host *Host) ProposeControl(key raftmember.GroupKey, data []byte) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.schemaTransitionFenced || group.schemaQuiescing || group.schemaQuiesced {
		return ErrGroupBusy
	}
	if len(data) > raftmodel.MaxProposalCommandBytes {
		return fmt.Errorf("%w: proposal exceeds bound", raftmodel.ErrAdmissionBound)
	}
	host.recordActivity(group)
	err = group.runtime.Propose(data)
	host.finishDirectControl(group, err)
	return err
}

// ProposeClockTick appends one clock tick to the group and returns its stamp.
// A tick carries no command; applying it only raises the commit clock, which
// lets an idle group close a timestamp a stale read is waiting for.
func (host *Host) ProposeClockTick(key raftmember.GroupKey) (hlc.Timestamp, error) {
	group, err := host.lookup(key)
	if err != nil {
		return hlc.Timestamp{}, err
	}
	if group.schemaTransitionFenced || group.schemaQuiescing || group.schemaQuiesced {
		return hlc.Timestamp{}, ErrGroupBusy
	}
	host.recordActivity(group)
	stamp, err := group.runtime.ProposeClockTick()
	host.finishDirectControl(group, err)
	return stamp, err
}

// ProposeConfChange synchronously admits one caller-authorized membership
// operation. Control input is intentionally not queued: the caller must drive
// and retry after ErrReadyPending, preventing stale topology intent from
// lingering behind unrelated work.
func (host *Host) ProposeConfChange(key raftmember.GroupKey, change pb.ConfChangeI) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	host.recordActivity(group)
	err = group.runtime.ProposeConfChange(change)
	host.finishDirectControl(group, err)
	return err
}

// ReadIndex synchronously starts one bounded quorum-confirmed read barrier.
// The exact terminal outcome is returned by a later RunOne Progress value.
func (host *Host) ReadIndex(key raftmember.GroupKey, context []byte) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	host.recordActivity(group)
	err = group.runtime.ReadIndex(context)
	if err == nil {
		group.idleReadIndexPending++
		if status, statusErr := group.runtime.Status(); statusErr == nil {
			group.idleReadIndexTerm = status.Term
			group.idleReadIndexLeader = status.LeaderID
		}
	}
	host.finishDirectControl(group, err)
	return err
}

// Publication returns the group's detached atomically published apply cut.
func (host *Host) Publication(key raftmember.GroupKey) (raftmodel.Publication, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftmodel.Publication{}, err
	}
	return group.runtime.Publication()
}

// ConfigurationReplay obtains the group's durable configuration replay
// capability while the caller owns the Host. The capability may subsequently
// verify entries independently of the Runtime's serialized execution.
func (host *Host) ConfigurationReplay(key raftmember.GroupKey) (raftmember.CommittedConfigurationReplay, error) {
	group, err := host.lookup(key)
	if err != nil {
		return nil, err
	}
	source, ok := group.runtime.(configurationReplayRuntime)
	if !ok {
		return nil, nil
	}
	return source.ConfigurationReplay()
}

// DurablePromotion returns the exact bounded durable-log witness for an
// unapplied target promotion.
func (host *Host) DurablePromotion(
	key raftmember.GroupKey,
	target uint64,
) (raftmember.DurablePromotionProof, bool, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftmember.DurablePromotionProof{}, false, err
	}
	return group.runtime.DurablePromotion(target)
}

// SnapshotState returns one group's coherent durable state for control-plane
// verification of an installed certified learner base.
func (host *Host) SnapshotState(key raftmember.GroupKey) (replicatedstate.State, error) {
	group, err := host.lookup(key)
	if err != nil {
		return replicatedstate.State{}, err
	}
	return group.runtime.SnapshotState()
}

// SnapshotAuthorizationFence returns one group's fixed-width durable serving
// metadata without acquiring or scanning a full state snapshot.
func (host *Host) SnapshotAuthorizationFence(
	key raftmember.GroupKey,
) (replicatedstate.SnapshotFence, error) {
	group, err := host.lookup(key)
	if err != nil {
		return replicatedstate.SnapshotFence{}, err
	}
	return group.runtime.SnapshotAuthorizationFence()
}

// PublishedLogicalEpochs returns the applied command epochs for one group.
// A runtime that does not publish them reports ok false so admission keeps
// its existing fence check.
func (host *Host) PublishedLogicalEpochs(
	key raftmember.GroupKey,
) (policy, protection, ownership, schema, routing, generation uint64, ok bool) {
	group, err := host.lookup(key)
	if err != nil {
		return 0, 0, 0, 0, 0, 0, false
	}
	source, implemented := group.runtime.(logicalEpochRuntime)
	if !implemented {
		return 0, 0, 0, 0, 0, 0, false
	}
	return source.PublishedLogicalEpochs()
}

// SnapshotBaseCertificate returns the exact immutable certificate retained by
// one member's current WAL generation.
func (host *Host) SnapshotBaseCertificate(
	key raftmember.GroupKey,
) (replicatedstate.SnapshotBaseCertificate, error) {
	group, err := host.lookup(key)
	if err != nil {
		return replicatedstate.SnapshotBaseCertificate{}, err
	}
	source, ok := group.runtime.(snapshotBaseRuntime)
	if !ok {
		return replicatedstate.SnapshotBaseCertificate{}, nil
	}
	return source.SnapshotBaseCertificate()
}

// Status returns one group's detached local Raft status.
func (host *Host) Status(key raftmember.GroupKey) (raftmember.RuntimeStatus, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftmember.RuntimeStatus{}, err
	}
	return group.runtime.Status()
}

// Progress returns one member's allocation-free replication progress from the
// local leader.
func (host *Host) Progress(
	key raftmember.GroupKey,
	memberID uint64,
) (raftmodel.MemberProgress, bool, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftmodel.MemberProgress{}, false, err
	}
	return group.runtime.Progress(memberID)
}

// PrepareLeaderTransfer reserves an authorized leadership handoff without
// entering RawNode. The returned guard is the only capability accepted by the
// readiness, admission, and cancellation methods below.
func (host *Host) PrepareLeaderTransfer(
	key raftmember.GroupKey, transferee uint64,
) (raftmember.LeaderTransferGuard, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftmember.LeaderTransferGuard{}, err
	}
	if group.schemaQuiescing || group.schemaQuiesced {
		// Do not let a retained transfer prepare after schema quiescence has
		// fenced scheduling.  Preparation revokes authority and would leave an
		// admitted handoff unable to observe the protocol edges needed to settle.
		return raftmember.LeaderTransferGuard{}, ErrGroupBusy
	}
	guard, err := group.runtime.PrepareLeaderTransfer(transferee)
	host.finishDirectControl(group, err)
	if err == nil {
		host.recordActivity(group)
		host.wake(group)
	}
	return guard, err
}

// CheckLeaderTransferReady performs the final admission check for a retained
// handoff guard. It does not reserve a protocol input or call RawNode input.
func (host *Host) CheckLeaderTransferReady(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.schemaQuiescing || group.schemaQuiesced {
		// Schema quiescence owns the group's scheduling fence. Do not probe the
		// Runtime with a stale guard after SQL handles have been removed.
		return ErrGroupBusy
	}
	err = group.runtime.CheckLeaderTransferReady(guard)
	host.finishDirectControl(group, err)
	return err
}

// TransferLeader synchronously consumes a prepared guard at the RawNode
// admission boundary. A nil result means only that the local core accepted
// the request; LeaderTransferOutcome reports how it settles.
func (host *Host) TransferLeader(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.schemaQuiescing || group.schemaQuiesced {
		// Keep a retained pre-admission guard from crossing into RawNode while
		// schema replacement has fenced the group. Cancellation remains allowed
		// through its separate narrow lifecycle path.
		return ErrGroupBusy
	}
	host.recordActivity(group)
	err = group.runtime.TransferLeader(guard)
	host.finishDirectControl(group, err)
	if err == nil {
		host.observeTrackedLeadership(group)
	}
	return err
}

// LeaderTransferOutcome reports how the transfer that TransferLeader admitted
// under guard settled. settled is false while RawNode still holds it; the
// Runtime settles it within raftmember.LeaderTransferAbortTicks leader ticks.
// A Runtime without a RawNode handoff window settles at admission.
func (host *Host) LeaderTransferOutcome(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) (raftmember.LeaderTransferOutcome, bool, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftmember.LeaderTransferOutcome{}, false, err
	}
	runtime, ok := group.runtime.(leaderTransferOutcomeRuntime)
	if !ok {
		return raftmember.LeaderTransferOutcome{Result: raftmember.LeaderTransferCompleted}, true, nil
	}
	outcome, settled, err := runtime.LeaderTransferOutcomeFor(guard)
	if err != nil {
		// Purges a failed Runtime. A plain poll does not wake the group: the
		// owner polls on its own turns.
		host.finishDirectControl(group, err)
		return raftmember.LeaderTransferOutcome{}, false, err
	}
	if settled && outcome.Result == raftmember.LeaderTransferNotEffective {
		// The abort reopened proposal admission; held proposals may run.
		host.wake(group)
	}
	return outcome, settled, nil
}

// CancelLeaderTransfer releases one matching pre-admission guard. It does not
// cross the Ready boundary and can therefore settle a queued request while
// ordinary protocol work remains pending.
func (host *Host) CancelLeaderTransfer(
	key raftmember.GroupKey, guard raftmember.LeaderTransferGuard,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	host.recordActivity(group)
	err = group.runtime.CancelLeaderTransfer(guard)
	host.finishDirectControl(group, err)
	return err
}

func (host *Host) finishDirectControl(group *groupState, controlErr error) {
	if group == nil || group.runtime == nil {
		return
	}
	failure := group.runtime.Failure()
	if failure != nil || errors.Is(controlErr, raftmember.ErrRuntimeFailed) ||
		errors.Is(controlErr, raftmember.ErrRuntimeClosed) {
		if failure != nil {
			group.failure = failure
		} else {
			group.failure = controlErr
		}
		host.purgeGroup(group)
		return
	}
	if controlErr == nil || errors.Is(controlErr, raftmodel.ErrReadyPending) {
		// A direct control refused at the Ready boundary is still authoritative
		// runnable evidence. Wake the group so its owner can drain that Ready and
		// retry the retained control without waiting for an unrelated input edge.
		host.wake(group)
	}
}

// RequestTick retains one exact logical tick. Tick debt is bounded, counted as
// queue items, and serviced one tick per scheduling turn. An idle-quiescent
// group skips ticking without error until substantive activity or WakeGroup
// resumes it.
func (host *Host) RequestTick(key raftmember.GroupKey) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.schemaQuiescing {
		return ErrGroupBusy
	}
	if group.idleQuiescent {
		return nil
	}
	if group.ticks >= host.limits.MaxPendingTicks {
		return ErrQueueFull
	}
	if err := host.admitInput(group, 0); err != nil {
		return err
	}
	group.ticks++
	host.chargeInput(group, 0)
	host.wake(group)
	return nil
}

func (host *Host) FenceCommittedSchemaGeneration(key raftmember.GroupKey) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.schemaQuiesced || group.retiring {
		return ErrGroupBusy
	}
	group.schemaTransitionFenced = true
	return nil
}

// QuiesceSQLGeneration removes one idle group from scheduling while retaining
// its WAL, RawNode, member incarnation, and replication progress.
func (host *Host) QuiesceSQLGeneration(key raftmember.GroupKey) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	runtime, ok := group.runtime.(schemaGenerationRuntime)
	if !ok || group.schemaQuiesced || group.retiring {
		return ErrGroupBusy
	}
	if transferRuntime, ok := group.runtime.(interface{ LeaderTransferPending() bool }); ok &&
		transferRuntime.LeaderTransferPending() {
		// A schema-generation swap cannot strand either phase of the transfer
		// guard. The owner must cancel a pre-admission request first; an admitted
		// RawNode handoff remains protocol-owned until its status edge settles.
		return ErrGroupBusy
	}
	// Latch the intent before checking idleness. Owner-level generation
	// fencing has already stopped user work; this scheduler fence prevents the
	// periodic pulse and peer traffic from replenishing scheduler debt while
	// previously admitted work drains. The serialized Owner deliberately drops
	// ordinary peer packets during this bounded window; Raft repairs that loss
	// after the exact target generation is installed.
	group.schemaQuiescing = true
	if group.items != 0 ||
		group.messages.len() != 0 || group.proposals.len() != 0 || group.ticks != 0 ||
		group.campaigns != 0 || group.runtime.HasPendingResultSettlement() {
		return ErrGroupBusy
	}
	if err = runtime.QuiesceSQLGeneration(); err != nil {
		// Runtime is the final authority for RawNode Ready/read state that is
		// intentionally not duplicated in Host counters. Keep the group runnable
		// so an ErrReadyPending-style refusal drains that exact lifecycle before
		// the caller retries the quiescence fence.
		host.wake(group)
		return errors.Join(ErrGroupBusy, err)
	}
	group.schemaQuiesced = true
	group.runnable = false
	host.removeFromActive(group)
	if group.idleQuiescent {
		clearQuiescenceAgreement(group)
		group.idleQuiescent = false
		if host.quiescentGroups > 0 {
			host.quiescentGroups--
		}
	}
	host.snapshotRev++
	return nil
}

func (host *Host) ObserveSchemaTransition(
	key raftmember.GroupKey, command []byte,
) (uint64, bool, error) {
	group, err := host.lookup(key)
	if err != nil {
		return 0, false, err
	}
	observer, ok := group.runtime.(schemaTransitionObserver)
	if !ok || group.schemaQuiesced {
		return 0, false, ErrGroupBusy
	}
	return observer.ObserveSchemaTransition(command)
}

// InstallSQLGeneration publishes the exact target SQL handles into a quiesced
// group and resumes its existing Raft runtime without reconstructing RawNode.
func (host *Host) InstallSQLGeneration(
	key raftmember.GroupKey,
	database *sqldriver.Database,
	apply *sqldriver.ReplicatedApply,
	expectedSQL sqldriver.ReplicatedShardStoreIdentity,
	expectedApply sqldriver.ReplicatedApplyIdentity,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	runtime, ok := group.runtime.(schemaGenerationRuntime)
	if !ok || !group.schemaQuiesced || database == nil || apply == nil {
		return ErrGroupBusy
	}
	if err = runtime.InstallSQLGeneration(database, apply, expectedSQL, expectedApply); err != nil {
		return err
	}
	// Runtime.InstallSQLGeneration refreshes the manifest digest as part of the
	// same serialized lane turn. Keep the detached admission identity aligned
	// before making the resumed group runnable.
	group.identity = group.runtime.Identity()
	group.schemaQuiesced = false
	group.schemaQuiescing = false
	group.schemaTransitionFenced = false
	host.addToActive(group)
	host.recordActivity(group)
	host.snapshotRev++
	host.wake(group)
	return nil
}

// RequestCampaign retains one exact campaign request. Requests are not
// coalesced because doing so would change protocol input semantics.
func (host *Host) RequestCampaign(key raftmember.GroupKey) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.schemaQuiescing || group.schemaTransitionFenced {
		return ErrGroupBusy
	}
	if err := host.admitInput(group, 0); err != nil {
		return err
	}
	group.campaigns++
	host.chargeInput(group, 0)
	host.recordActivity(group)
	host.wake(group)
	return nil
}
