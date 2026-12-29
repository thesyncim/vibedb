package raftservice

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// ReplicaRetirementRequest is the exact final local-source fence for one
// replicated replica move. Operation and Step bind the call to its durable
// controller journal. The Owner validates either its exact local final state
// or an independently observed committed removal bound to the retained grant,
// then closes only the exact installed source identity. No caller receives raw
// Host access.
type ReplicaRetirementRequest struct {
	Operation    [32]byte
	Step         [32]byte
	Fence        ServingFence
	SourceMember uint64
	TargetMember uint64
	Proof        *ReplicaRetirementProof
	// Authorized is set only by the local source service after its exact
	// proof-validated retirement fence has been durably journaled. It is not
	// accepted from the network request.
	Authorized bool
}

func (owner *Owner) handleInstallExecutionGroup(
	change func(func(func()) error) error,
	install ExecutionGroup,
	pointReadSlot *pointReadViewSlot,
) error {
	return change(func(publish func()) error {
		return owner.installExecutionGroupNow(install, pointReadSlot, publish)
	})
}

func (owner *Owner) handleRemoveExecutionGroup(
	change func(func(func()) error) error,
	group raftmember.GroupKey,
	identity raftmember.RuntimeIdentity,
) error {
	return change(func(withdraw func()) error {
		return owner.removeExecutionGroupNow(group, identity, withdraw)
	})
}

func bindingMatchesGroup(b replicatedstate.Binding, group raftmember.GroupKey, alloc uint64) bool {
	return b.ClusterID == group.ClusterID &&
		b.ClusterIncarnation == group.ClusterIncarnation &&
		b.TopologyRecoveryEpoch == group.TopologyRecoveryEpoch &&
		b.ShardIncarnation == group.ShardIncarnation &&
		b.GroupID == group.GroupID &&
		b.AllocationGeneration == alloc
}

func bindingMatchesCommand(b replicatedstate.Binding, cmd CommandFence) bool {
	return b.ActivePolicyGeneration == cmd.ActivePolicyGeneration &&
		b.ProtectionEpoch == cmd.ProtectionEpoch &&
		b.OwnershipEpoch == cmd.OwnershipEpoch &&
		b.RoutingVersion == cmd.RoutingVersion &&
		b.RouteGeneration == cmd.RouteGeneration
}

func bindingPositiveEpochs(b replicatedstate.Binding) bool {
	return b.ActivePolicyGeneration != 0 && b.ProtectionEpoch != 0 &&
		b.OwnershipEpoch != 0 && b.SchemaGeneration != 0 &&
		b.RoutingVersion != 0 && b.RouteGeneration != 0
}

func (owner *Owner) deleteGroupKey(group raftmember.GroupKey) {
	for index, key := range owner.groups {
		if key != group {
			continue
		}
		copy(owner.groups[index:], owner.groups[index+1:])
		owner.groups[len(owner.groups)-1] = raftmember.GroupKey{}
		owner.groups = owner.groups[:len(owner.groups)-1]
		break
	}
}

func (owner *Owner) quiesceSchemaGeneration(request ownerRequest) error {
	member, found := owner.members.get(request.group)
	committedAuthority := request.fence == (ServingFence{})
	if !found || (!committedAuthority && !servingFenceMatchesIdentity(request.fence, member)) ||
		member.generation == nil {
		return ErrServingFence
	}
	transition, openErr := replicatedstate.OpenSchemaTransition(request.data)
	from := transition.From
	committedIdentity := member.identity.Group == request.group &&
		bindingMatchesGroup(from, request.group, member.identity.AllocationGeneration) &&
		bindingMatchesCommand(from, member.command) &&
		from.SchemaGeneration == member.command.SchemaGeneration &&
		transition.FromManifest == member.command.RelationManifestDigest
	applied, committed, err := owner.host.ObserveSchemaTransition(request.group, request.data)
	if openErr != nil || err != nil || !committed || applied == 0 ||
		(committedAuthority && !committedIdentity) ||
		transition.From.SchemaGeneration != member.command.SchemaGeneration ||
		transition.ToSchemaGeneration != member.command.SchemaGeneration+1 {
		return errors.Join(openErr, err, ErrServingFence)
	}
	// Revoke before crossing (or retrying) the generation's quiescing edge. A
	// failed quiesce may resume the in-memory generation, but it must not revive
	// a permit which was observed before this transition began.
	owner.revokeServingFencePermit(request.group)
	if !member.generation.isQuiescing() {
		if !member.generation.quiesce() {
			return ErrServingFence
		}
	} else if member.generation.pinCount() != 0 {
		return ErrServingFence
	}
	if err := owner.host.QuiesceSQLGeneration(request.group); err != nil {
		// A committed transition is already a permanent source fence. Keep
		// admissions latched while queued ticks/read barriers drain, then let
		// the exact retry finish the in-process generation swap.
		if !committedAuthority {
			member.generation.resume()
		}
		return err
	}
	owner.storeOwnerMember(request.group, member)
	return nil
}

func (owner *Owner) fenceCommittedSchemaGeneration(request ownerRequest) error {
	member, found := owner.members.get(request.group)
	if !found || member.generation == nil {
		return ErrServingFence
	}
	transition, openErr := replicatedstate.OpenSchemaTransition(request.data)
	// Process recovery can install the authenticated target before the gateway
	// replays its Commit control phase. Settle that exact replay as success: the
	// new generation needs no source fence, and requiring To == Current+1 would
	// otherwise leave the durable coordinator retrying a completed transition.
	if openErr == nil && member.identity.Group == request.group &&
		bindingMatchesGroup(transition.From, request.group, member.identity.AllocationGeneration) &&
		transition.ExpectedReplicaSetVersion == member.command.ReplicaSetVersion &&
		bindingMatchesCommand(transition.From, member.command) &&
		transition.ToSchemaGeneration == member.command.SchemaGeneration &&
		transition.ToManifest == member.command.RelationManifestDigest {
		return nil
	}
	applied, committed, err := owner.host.ObserveSchemaTransition(request.group, request.data)
	if openErr != nil || err != nil || !committed || applied == 0 ||
		transition.ToSchemaGeneration != member.command.SchemaGeneration+1 {
		return errors.Join(openErr, err, ErrServingFence)
	}
	// The committed schema fence changes serving eligibility even if the Host
	// rejects the corresponding direct control; the old permit stays revoked.
	owner.revokeServingFencePermit(request.group)
	member.generation.fence()
	owner.resetClosedTimestamp(request.group, &member)
	owner.storeOwnerMember(request.group, member)
	if err = owner.host.FenceCommittedSchemaGeneration(request.group); err != nil {
		return err
	}
	return nil
}

func (owner *Owner) installSchemaGeneration(request ownerRequest) error {
	member, found := owner.members.get(request.group)
	if !found || request.database == nil || request.apply == nil ||
		!member.generation.isQuiescing() || member.generation.pinCount() != 0 {
		return ErrServingFence
	}
	binding := request.schemaSQL.Binding
	manifest, manifestErr := request.apply.RangeSplitRelationManifestDigest()
	if binding.ClusterID != request.group.ClusterID ||
		binding.ClusterIncarnation != request.group.ClusterIncarnation ||
		binding.TopologyRecoveryEpoch != request.group.TopologyRecoveryEpoch ||
		binding.ShardIncarnation != request.group.ShardIncarnation ||
		binding.GroupID != request.group.GroupID ||
		binding.AllocationGeneration != member.identity.AllocationGeneration ||
		binding.MemberID != member.identity.MemberID || binding.StoreID != member.identity.StoreID ||
		binding.Authority.SchemaGeneration != member.command.SchemaGeneration+1 ||
		manifestErr != nil || manifest == ([32]byte{}) {
		return errors.Join(manifestErr, ErrServingFence)
	}
	// Generation replacement is a one-way serving boundary. Revoke before the
	// Host closes the old SQL handles so a concurrent cut cannot pass the old
	// permit while installation is in progress or fails.
	owner.revokeServingFencePermit(request.group)
	owner.resetClosedTimestamp(request.group, &member)
	owner.storeOwnerMember(request.group, member)
	if err := owner.host.InstallSQLGeneration(
		request.group, request.database, request.apply, request.schemaSQL, request.schemaApply,
	); err != nil {
		return err
	}
	member.read = request.apply
	member.recovery = request.apply
	member.identity.RelationManifestDigest = manifest
	member.command.SchemaGeneration = binding.Authority.SchemaGeneration
	member.command.RelationManifestDigest = manifest
	member.generation = &ownerGeneration{}
	owner.storeOwnerMember(request.group, member)
	return nil
}

func validExecutionGroup(group ExecutionGroup) bool {
	identity := group.Identity
	return group.Runtime != nil && identity == group.Runtime.Identity() &&
		identity.Group != (raftmember.GroupKey{}) && identity.AllocationGeneration != 0 &&
		identity.MemberID != 0 && identity.StoreID != ([16]byte{}) &&
		identity.NodeIncarnation != 0 && identity.RelationManifestDigest != ([32]byte{}) &&
		group.Command.Valid() &&
		group.Command.RelationManifestDigest == identity.RelationManifestDigest
}

// installExecutionGroup is a definite-outcome cold control operation. Once
// enqueued it waits for the serialized owner even if a caller would otherwise
// abandon its context; returning outcome-unknown here could leak an adopted
// Runtime whose ownership the caller still believes it retains.
func (owner *Owner) installExecutionGroup(group ExecutionGroup, pointReadSlot *pointReadViewSlot, change func(func(func()) error) error) error {
	if owner == nil || change == nil || !validExecutionGroup(group) || pointReadSlot == nil {
		return ErrInvalidOwner
	}
	return owner.enqueueDefinite(context.Background(), ownerRequest{
		kind: requestInstallExecutionGroup, group: group.Identity.Group,
		install: group, pointReadSlot: pointReadSlot, registryChange: change,
	})
}

func (owner *Owner) installExecutionGroupNow(group ExecutionGroup, pointReadSlot *pointReadViewSlot, publish func()) error {
	if !validExecutionGroup(group) || pointReadSlot == nil || publish == nil || len(owner.groups) >= multiraft.AbsoluteMaxGroups {
		return ErrInvalidOwner
	}
	key := group.Identity.Group
	if owner.members.has(key) {
		return multiraft.ErrGroupExists
	}
	if err := owner.host.Add(group.Runtime); err != nil {
		return err
	}
	// All following operations are in-memory no-fail publications. Publish the
	// owner metadata before transport enrollment so an authenticated frame can
	// never resolve a group without a serving owner.
	owner.storeOwnerMember(key, ownerMember{identity: group.Identity, command: group.Command,
		read: group.Read, recovery: group.Recovery, generation: &ownerGeneration{}, pointReadSlot: pointReadSlot})
	owner.groups = append(owner.groups, key)
	publish()
	return nil
}

func (owner *Owner) removeExecutionGroup(identity raftmember.RuntimeIdentity, change func(func(func()) error) error) error {
	group := identity.Group
	if owner == nil || group == (raftmember.GroupKey{}) || change == nil {
		return ErrInvalidOwner
	}
	return owner.enqueueDefinite(context.Background(), ownerRequest{
		kind: requestRemoveExecutionGroup, group: group,
		install: ExecutionGroup{Identity: identity}, registryChange: change,
	})
}

func (owner *Owner) removeExecutionGroupNow(
	group raftmember.GroupKey, expected raftmember.RuntimeIdentity, withdraw func(),
) error {
	if withdraw == nil {
		return ErrInvalidOwner
	}
	member, exists := owner.members.get(group)
	if !exists {
		return multiraft.ErrGroupNotFound
	}
	if member.identity != expected {
		return ErrServingFence
	}
	if pending := owner.getPendingTransfer(group); pending != nil {
		return multiraft.ErrGroupBusy
	}
	owner.revokeServingFencePermit(group)
	if err := owner.host.Remove(group); err != nil {
		return err
	}
	// Host has closed the Runtime and released its applied-source ownership.
	// Withdraw transport admission before deleting serving metadata.
	withdraw()
	owner.resetClosedTimestamp(group, &member)
	owner.members.delete(group)
	owner.deleteGroupKey(group)
	return nil
}

func (owner *Owner) syncCommandFenceFromBinding(
	group raftmember.GroupKey,
	publication raftmodel.Publication,
	replicaSetVersion uint64,
	binding replicatedstate.Binding,
	manifest [32]byte,
	checkManifest bool,
) error {
	member, found := owner.members.get(group)
	if !found {
		return multiraft.ErrGroupNotFound
	}
	if !bindingMatchesGroup(binding, group, member.identity.AllocationGeneration) ||
		publication.ReplicaSetVersion == 0 ||
		replicaSetVersion != publication.ReplicaSetVersion ||
		(checkManifest && (manifest == ([32]byte{}) ||
			manifest != member.identity.RelationManifestDigest ||
			manifest != member.command.RelationManifestDigest)) ||
		!bindingPositiveEpochs(binding) {
		return ErrServingFence
	}
	nextCommand := member.command
	nextCommand.ReplicaSetVersion = publication.ReplicaSetVersion
	nextCommand.ActivePolicyGeneration = binding.ActivePolicyGeneration
	nextCommand.ProtectionEpoch = binding.ProtectionEpoch
	nextCommand.OwnershipEpoch = binding.OwnershipEpoch
	nextCommand.SchemaGeneration = binding.SchemaGeneration
	nextCommand.RoutingVersion = binding.RoutingVersion
	nextCommand.RouteGeneration = binding.RouteGeneration
	logicalMoved := nextCommand.OwnershipEpoch != member.command.OwnershipEpoch ||
		nextCommand.RoutingVersion != member.command.RoutingVersion ||
		nextCommand.RouteGeneration != member.command.RouteGeneration
	if nextCommand != member.command {
		owner.revokeServingFencePermit(group)
	}
	if member.state == memberProposalQuiesced && logicalMoved {
		member.state = memberServing
	}
	member.command = nextCommand
	owner.storeOwnerMember(group, member)
	return nil
}

func (owner *Owner) syncCommandFenceFromState(
	group raftmember.GroupKey,
	observation ReplicaObservation,
) error {
	return owner.syncCommandFenceFromBinding(
		group, observation.Publication, observation.State.ReplicaSetVersion,
		observation.State.Binding, [32]byte{}, false,
	)
}

func (owner *Owner) syncCommandFenceFromSnapshot(
	group raftmember.GroupKey,
	publication raftmodel.Publication,
	fence replicatedstate.SnapshotFence,
) error {
	return owner.syncCommandFenceFromBinding(
		group, publication, fence.ReplicaSetVersion,
		fence.Binding, fence.RelationManifestDigest, true,
	)
}

// sharedReadBarrierFor returns the group's pending barrier context when a new
// read may join it: pre-issue admission, same generation/term, and still pending. A
// completed or superseded barrier is dropped lazily so a later read issues a
// fresh round instead of joining a dead one.

func (owner *Owner) applySchemaTransition(fence ServingFence, command []byte) error {
	transition, err := replicatedstate.OpenSchemaTransition(command)
	if err != nil || !schemaTransitionMatchesFence(transition, fence) {
		return errors.Join(err, ErrServingFence)
	}
	if _, _, _, err := owner.verifyTransitionLeader(fence, transition.ExpectedReplicaSetVersion); err != nil {
		return err
	}
	return owner.host.EnqueueProposal(fence.Group, command)
}

func schemaTransitionMatchesFence(
	transition replicatedstate.SchemaTransitionView,
	fence ServingFence,
) bool {
	from := transition.From
	return bindingMatchesGroup(from, fence.Group, fence.AllocationGeneration) &&
		transition.ExpectedReplicaSetVersion == fence.Command.ReplicaSetVersion &&
		bindingMatchesCommand(from, fence.Command) &&
		from.SchemaGeneration == fence.Command.SchemaGeneration &&
		transition.FromManifest == fence.Command.RelationManifestDigest
}

func (owner *Owner) validateReplicaRetirement(request ownerRequest) error {
	member, found := owner.members.get(request.group)
	if !found {
		return multiraft.ErrGroupNotFound
	}
	if request.retirementProof != nil || request.retirementAuthorized {
		return owner.validateProvenReplicaRetirement(request, member)
	}
	// Applied ownership/membership changes can precede the next observation
	// RPC. Refresh from the same serialized durable cut used below; requiring
	// a controller probe to refresh this cache can strand a removed source.
	publication, err := owner.host.Publication(request.group)
	if err != nil || publication.ReplicaSetVersion != request.fence.Command.ReplicaSetVersion {
		return errors.Join(err, ErrServingFence)
	}
	state, err := owner.host.SnapshotState(request.group)
	if err != nil || !retirementStateMatches(state, request.fence, request.sourceMember,
		request.targetMember) {
		return errors.Join(err, ErrServingFence)
	}
	if err = owner.syncCommandFenceFromState(request.group, ReplicaObservation{
		Publication: publication, State: state,
	}); err != nil {
		return err
	}
	member, _ = owner.members.get(request.group)
	// A retry after ErrGroupBusy remains authorized by the exact latched member
	// identity, while memberRetiring permanently fences data serving.
	validFence := servingFenceMatchesMemberIdentity(request.fence, member)
	if !validFence || request.operation == ([32]byte{}) || request.step == ([32]byte{}) ||
		request.sourceMember != member.identity.MemberID || request.targetMember == 0 ||
		request.targetMember == request.sourceMember {
		return ErrServingFence
	}
	status, err := owner.host.Status(request.group)
	if err != nil {
		return err
	}
	if status.LeaderID == request.sourceMember || status.Term != request.fence.Term {
		return &NotLeaderError{Status: status}
	}
	if pending := owner.getPendingTransfer(request.group); pending != nil {
		return multiraft.ErrGroupBusy
	}
	return nil
}

func (owner *Owner) retireReplica(request ownerRequest) error {
	if err := owner.validateReplicaRetirement(request); err != nil {
		return err
	}
	member, _ := owner.members.get(request.group)
	owner.revokeServingFencePermit(request.group)
	member.state = memberRetiring
	owner.storeOwnerMember(request.group, member)
	if err := owner.host.Remove(request.group); err != nil {
		return err
	}
	owner.resetClosedTimestamp(request.group, &member)
	owner.members.delete(request.group)
	owner.deleteGroupKey(request.group)
	return nil
}

func retirementStateMatches(
	state replicatedstate.State,
	fence ServingFence,
	sourceMember, targetMember uint64,
) bool {
	binding := state.Binding
	if !bindingMatchesGroup(binding, fence.Group, fence.AllocationGeneration) ||
		!bindingMatchesCommand(binding, fence.Command) ||
		binding.SchemaGeneration != fence.Command.SchemaGeneration ||
		state.ReplicaSetVersion != fence.Command.ReplicaSetVersion ||
		len(state.ConfState.GetVotersOutgoing()) != 0 ||
		len(state.ConfState.GetLearnersNext()) != 0 || state.ConfState.GetAutoLeave() {
		return false
	}
	voters := state.ConfState.GetVoters()
	return !containsSorted(voters, sourceMember) && containsSorted(voters, targetMember)
}

type publishedLogicalEpochs interface {
	PublishedLogicalEpochs(raftmember.GroupKey) (policy, protection, ownership, schema, routing, generation uint64, ok bool)
}

func (owner *Owner) appliedEpochsMatch(group raftmember.GroupKey, cmd CommandFence) (matched, published bool) {
	source, ok := owner.host.(publishedLogicalEpochs)
	if !ok {
		return true, false
	}
	policy, protection, ownership, schema, routing, generation, ok := source.PublishedLogicalEpochs(group)
	if !ok {
		return true, false
	}
	return cmd.ActivePolicyGeneration == policy &&
		cmd.ProtectionEpoch == protection &&
		cmd.OwnershipEpoch == ownership &&
		cmd.SchemaGeneration == schema &&
		cmd.RoutingVersion == routing &&
		cmd.RouteGeneration == generation, true
}

func (owner *Owner) dataEpochsMatchApplied(group raftmember.GroupKey, command replication.CommandView) bool {
	matched, _ := owner.appliedEpochsMatch(group, CommandFence{
		ActivePolicyGeneration: command.ActivePolicyGeneration,
		ProtectionEpoch:        command.ProtectionEpoch,
		OwnershipEpoch:         command.OwnershipEpoch,
		SchemaGeneration:       command.SchemaGeneration,
		RoutingVersion:         command.RoutingVersion,
		RouteGeneration:        command.RouteGeneration,
	})
	return matched
}

func (owner *Owner) memberEpochsLagApplied(group raftmember.GroupKey, command CommandFence) bool {
	matched, published := owner.appliedEpochsMatch(group, command)
	return published && !matched
}

func commandMatchesFence(command replication.CommandView, fence ServingFence) bool {
	return command.ClusterID == fence.Group.ClusterID &&
		command.ClusterIncarnation == fence.Group.ClusterIncarnation &&
		command.TopologyRecoveryEpoch == fence.Group.TopologyRecoveryEpoch &&
		command.ShardIncarnation == fence.Group.ShardIncarnation &&
		command.GroupID == fence.Group.GroupID &&
		command.AllocationGeneration == fence.AllocationGeneration &&
		replication.CommandMembershipMatches(command.AuthorityClass, command.ReplicaSetVersion, fence.Command.ReplicaSetVersion) &&
		command.ActivePolicyGeneration == fence.Command.ActivePolicyGeneration &&
		command.ProtectionEpoch == fence.Command.ProtectionEpoch &&
		command.OwnershipEpoch == fence.Command.OwnershipEpoch &&
		command.SchemaGeneration == fence.Command.SchemaGeneration &&
		command.RoutingVersion == fence.Command.RoutingVersion &&
		command.RouteGeneration == fence.Command.RouteGeneration
}

func (owner *Owner) enqueueSchemaCommand(
	ctx context.Context,
	kind requestKind,
	group raftmember.GroupKey,
	fence ServingFence,
	command []byte,
	definite bool,
) (ownerReply, error) {
	if owner == nil || ctx == nil || len(command) == 0 ||
		len(command) > replicatedstate.MaxSchemaTransitionBytes ||
		(fence == (ServingFence{}) && group == (raftmember.GroupKey{})) {
		return ownerReply{}, ErrInvalidOwner
	}
	owned := make([]byte, len(command))
	copy(owned, command)
	req := ownerRequest{
		kind: kind, group: group, fence: fence,
		data: owned, bytes: int64(len(owned)),
	}
	if definite {
		return ownerReply{}, owner.enqueueDefinite(ctx, req)
	}
	return owner.enqueue(ctx, req)
}

// ObserveSchemaTransition settles the exact replicated schema command without
// changing admissions or SQL handles. Callers use this boundary before the
// catalog CAS; the later quiesce repeats the observation defensively.
func (owner *Owner) ObserveSchemaTransition(
	ctx context.Context,
	group raftmember.GroupKey,
	command []byte,
) (bool, error) {
	reply, err := owner.enqueueSchemaCommand(ctx, requestObserveSchemaTransition, group, ServingFence{}, command, false)
	return reply.committed, err
}

// QuiesceSchemaGeneration fences new reads and proposals after the ordered
// schema transition has settled, drains every escaped read pin, and releases
// only this group's SQL generation while retaining its live Raft member.
// Once admitted, it waits for the owner to finish even if ctx is canceled.
func (owner *Owner) QuiesceSchemaGeneration(
	ctx context.Context,
	fence ServingFence,
	command []byte,
) error {
	_, err := owner.enqueueSchemaCommand(ctx, requestQuiesceSchemaGeneration, fence.Group, fence, command, true)
	return err
}

// QuiesceCommittedSchemaGeneration uses the exact applied schema envelope as
// local generation authority. Unlike a serving Probe, it never asks the
// intentionally fenced source state machine for a post-transition snapshot.
// Once admitted, it waits for the owner to finish even if ctx is canceled.
func (owner *Owner) QuiesceCommittedSchemaGeneration(
	ctx context.Context, group raftmember.GroupKey, command []byte,
) error {
	_, err := owner.enqueueSchemaCommand(ctx, requestQuiesceSchemaGeneration, group, ServingFence{}, command, true)
	return err
}

func (owner *Owner) FenceCommittedSchemaGeneration(
	ctx context.Context, group raftmember.GroupKey, command []byte,
) error {
	_, err := owner.enqueueSchemaCommand(ctx, requestFenceCommittedSchemaGeneration, group, ServingFence{}, command, false)
	return err
}

// InstallSchemaGeneration publishes target SQL handles into one already
// quiesced group. Success resumes the same Raft member with a new serving
// generation; failure transfers no ownership and leaves the group fenced.
// Cancellation is honored before admission. Once admitted, this waits for the
// owner's definite result so the caller cannot close handles adopted later.
func (owner *Owner) InstallSchemaGeneration(
	ctx context.Context,
	group raftmember.GroupKey,
	database *sqldriver.Database,
	apply *clusterdriver.ReplicatedApply,
	expectedSQL clusterdriver.ReplicatedShardStoreIdentity,
	expectedApply clusterdriver.ReplicatedApplyIdentity,
) error {
	if owner == nil || ctx == nil || group == (raftmember.GroupKey{}) ||
		database == nil || apply == nil {
		return ErrInvalidOwner
	}
	return owner.enqueueDefinite(ctx, ownerRequest{
		kind: requestInstallSchemaGeneration, group: group,
		database: database, apply: apply, schemaSQL: expectedSQL, schemaApply: expectedApply,
	})
}

// RetireReplicaSource permanently fences the local member before removing its
// quiescent Runtime through the sole Host owner. ErrGroupBusy is retryable; the
// serving fence remains latched while the lane drains. ErrGroupNotFound is
// settled only by a caller that durably journaled verified authorization for
// this exact request before closing the source.
func (owner *Owner) RetireReplicaSource(
	ctx context.Context,
	request ReplicaRetirementRequest,
) error {
	if owner == nil || ctx == nil || request.Operation == ([32]byte{}) ||
		request.Step == ([32]byte{}) || request.SourceMember == 0 ||
		request.TargetMember == 0 || request.SourceMember == request.TargetMember {
		return ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	var proof *ReplicaRetirementProof
	if request.Proof != nil {
		copied := *request.Proof
		proof = &copied
	}
	_, err := owner.enqueue(ctx, ownerRequest{
		kind: requestReplicaRetirement, group: request.Fence.Group, fence: request.Fence,
		operation: request.Operation, step: request.Step, sourceMember: request.SourceMember,
		targetMember: request.TargetMember, retirementProof: proof, retirementAuthorized: request.Authorized,
	})
	if err != nil && context.Cause(ctx) != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	return err
}
