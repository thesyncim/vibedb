package raftservice

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// transferDelivery is the owner/request side of one retained leader
// transfer. Pending may be canceled before final admission; Dispatching is a
// one-way handoff immediately before the synchronous Host call and therefore
// never returns to Pending.
type transferDelivery struct {
	state atomic.Uint32
}

// wakeRefusingFollower wakes group when this replica refuses a client request
// or read for it as a follower while holding it quiesced. A ping proves only
// that the leader's node is alive, not that the group's lane on it makes
// progress; a woken follower probes its agreed leader and, if that lane never
// answers, campaigns after the normal election bound. The wake fires only on
// a quiesced group, so it happens at most once per quiescence entry.
func (owner *Owner) wakeRefusingFollower(group raftmember.GroupKey, status raftmember.RuntimeStatus) {
	if status.LeaderID == status.MemberID {
		return
	}
	if host, ok := owner.host.(wakeQuiescentHost); ok {
		_, _ = host.WakeIfQuiescent(group)
	}
}

// notLeader refuses a client request or read with NotLeaderError, waking the
// group first when this replica is a follower holding it quiesced.
func (owner *Owner) notLeader(group raftmember.GroupKey, status raftmember.RuntimeStatus) error {
	owner.wakeRefusingFollower(group, status)
	return &NotLeaderError{Status: status}
}

type MembershipAuthority interface {
	CurrentTransitionGrant(raftmember.GroupKey) (membershipgrant.Grant, bool, error)
	PublishCommittedAuthority(raftmember.GroupKey, uint64, *pb.ConfState) error
	PublishDurablePromotion(raftmember.GroupKey, raftmember.DurablePromotionProof) error
	ClearDurablePromotion(raftmember.GroupKey) error
}

// Configuration replay is optional for hosts and authority implementations
// that retain the original membership-publication contract.
type configurationReplayHost interface {
	ConfigurationReplay(raftmember.GroupKey) (raftmember.CommittedConfigurationReplay, error)
}

type configurationReplayAuthority interface {
	PublishCommittedAuthorityWithReplay(
		raftmember.GroupKey, uint64, *pb.ConfState, raftmember.CommittedConfigurationReplay,
	) error
}

type ownerMemberState uint8

const (
	memberServing ownerMemberState = iota
	memberProposalQuiesced
	memberRetiring
)

type ownerMember struct {
	identity          raftmember.RuntimeIdentity
	command           CommandFence
	read              ReadSource
	recovery          TransactionRecoverySource
	state             ownerMemberState
	generation        *ownerGeneration
	permit            *servingFencePermit
	pointReadSlot     *pointReadViewSlot
	ownershipProposal *ownershipProposal
	// quiescedTerm is the leadership term in which memberProposalQuiesced was
	// latched. A latch from an older term belongs to a superseded transition.
	quiescedTerm uint64
	// closedTick is the leader's clock tick in flight for a stale-read
	// demand, cleared by resetClosedTimestamp.
	closedTick closedTimestampTick
}

type pendingLeaderTransfer struct {
	request  ownerRequest
	guard    raftmember.LeaderTransferGuard
	prepared bool
	// admitted: RawNode accepted the transfer. The request is answered only
	// once the Runtime settles it (raftmember.LeaderTransferAbortTicks bounds
	// that), so a nil reply means this leader left the guard's term.
	admitted bool
	// received and admittedAt time the transfer for LeaderTransferReport.
	received, admittedAt time.Time
}

// One accepted ownership proposal per command fence and leadership term is
// enough: control callers may retry while its first copy is still awaiting
// apply. Retaining only this bounded control state keeps retries out of Raft's
// log without changing replicated transition validation.
type ownershipProposal struct {
	command CommandFence
	term    uint64
	digest  [32]byte
	// applied is the published apply index observed before proposing. The
	// accepted copy can only apply above it, so a durable refusal of the same
	// bytes above it settles this proposal as refused.
	applied uint64
	data    []byte
	// probed is the highest published apply index whose durable refusal
	// record the data path already checked. A refusal can only appear when
	// the applied index advances, so a latched member re-reads state at most
	// once per applied index rather than once per refused data proposal.
	probed uint64
}

type MembershipKind uint8

const (
	MembershipAddLearner MembershipKind = iota + 1
	MembershipPromoteVoter
	MembershipRemoveVoter
	MembershipTransferLeader
)

// MembershipRequest carries no variable-sized data and is retained by value.
type MembershipRequest struct {
	Fence                     ServingFence
	Kind                      MembershipKind
	TransitionID              [16]byte
	MetadataEpoch             uint64
	CatalogGeneration         uint64
	ExpectedReplicaSetVersion uint64
	SourceMember              uint64
	TargetMember              uint64
}

// ValidateMembershipFields rejects every malformed fixed-width control
// envelope independently of metadata authorization or live Raft state. It is
// shared by the gateway admission edge and serialized owner so malformed
// requests cannot consume discovery/network work and cannot bypass the owner
// when submitted through an in-process path.
func ValidateMembershipFields(
	kind MembershipKind,
	transitionID [16]byte,
	metadataEpoch, catalogGeneration, expectedReplicaSetVersion uint64,
	sourceMember, targetMember uint64,
) error {
	if kind < MembershipAddLearner || kind > MembershipTransferLeader ||
		transitionID == ([16]byte{}) || metadataEpoch == 0 || catalogGeneration == 0 ||
		expectedReplicaSetVersion == 0 || sourceMember == 0 || targetMember == 0 ||
		sourceMember == targetMember {
		return ErrMembershipMalformed
	}
	return nil
}

func servingFenceMatchesMemberIdentity(
	fence ServingFence,
	member ownerMember,
) bool {
	identity := member.identity
	return fence.Group == identity.Group &&
		fence.AllocationGeneration == identity.AllocationGeneration &&
		fence.Command == member.command &&
		fence.MemberID == identity.MemberID && fence.StoreID == identity.StoreID &&
		fence.NodeIncarnation == identity.NodeIncarnation && fence.Term != 0
}

func servingFenceMatchesIdentity(
	fence ServingFence,
	member ownerMember,
) bool {
	return member.state != memberRetiring && servingFenceMatchesMemberIdentity(fence, member)
}

func (owner *Owner) applyOwnershipTransition(fence ServingFence, command []byte, drainExpired bool) error {
	member, found := owner.members[fence.Group]
	if !found || !servingFenceMatchesIdentity(fence, member) {
		return ErrServingFence
	}
	transition, err := replicatedstate.OpenOwnershipTransition(command)
	if err != nil || !ownershipTransitionMatchesFence(transition, fence) {
		return errors.Join(err, ErrServingFence)
	}
	publication, err := owner.host.Publication(fence.Group)
	if err != nil || publication.ReplicaSetVersion != transition.ExpectedReplicaSetVersion {
		return errors.Join(err, ErrServingFence)
	}
	status, err := owner.host.Status(fence.Group)
	if err != nil {
		return err
	}
	if status.MemberID != member.identity.MemberID || status.LeaderID != member.identity.MemberID ||
		status.Term != fence.Term {
		return &NotLeaderError{Status: status}
	}
	digest := sha256.Sum256(command)
	member.state = memberProposalQuiesced
	member.quiescedTerm = status.Term
	owner.storeOwnerMember(fence.Group, member)
	if pending := member.ownershipProposal; pending != nil &&
		pending.term == status.Term && pending.command == fence.Command {
		if pending.digest != digest {
			member.state = memberServing
			owner.storeOwnerMember(fence.Group, member)
			return ErrServingFence
		}
		if !owner.ownershipProposalRefused(fence.Group, pending) {
			return nil
		}
		// The accepted copy applied as a recorded refusal. Forget it so this
		// retry is admitted against the current state and proposed afresh.
		member.ownershipProposal = nil
		owner.storeOwnerMember(fence.Group, member)
	}
	// New user data is already refused. Wait briefly so admitted data can finish,
	// then propose even if a topology command is still registered. Leaving the
	// refusal latched until that count hits zero wedges catalog publication.
	if !drainExpired && owner.registry != nil && owner.registry.GroupHasPendingProposals(fence.Group) {
		return errProposalQuiesce
	}
	if err := owner.host.ProposeControl(fence.Group, command); err != nil {
		member.state = memberServing
		owner.storeOwnerMember(fence.Group, member)
		return err
	}
	member.ownershipProposal = &ownershipProposal{
		command: fence.Command, term: status.Term, digest: digest,
		applied: publication.Applied, data: command,
	}
	owner.storeOwnerMember(fence.Group, member)
	return nil
}

// ownershipProposalRefused reports whether the group durably refused the
// exact pending proposal at apply. A refusal is a no-op on every replica, so
// settling it here only lets the retry re-propose; it can never hide an
// applied transition.
func (owner *Owner) ownershipProposalRefused(group raftmember.GroupKey, pending *ownershipProposal) bool {
	state, err := owner.host.SnapshotState(group)
	return err == nil && state.TransitionRefusal.RefusedAfter(pending.data, pending.applied)
}

// releaseOwnershipQuiesce drops a user-data latch that no admitted proposal
// backs: its transition was cancelled while still waiting for admitted data
// to drain. A latch backing an accepted proposal stays until that proposal
// settles.
func (owner *Owner) releaseOwnershipQuiesce(fence ServingFence) {
	member, found := owner.members[fence.Group]
	if !found || member.state != memberProposalQuiesced || !servingFenceMatchesIdentity(fence, member) {
		return
	}
	if pending := member.ownershipProposal; pending != nil && pending.term == member.quiescedTerm &&
		!owner.ownershipProposalRefused(fence.Group, pending) {
		return
	}
	member.state = memberServing
	member.ownershipProposal = nil
	owner.storeOwnerMember(fence.Group, member)
}

// submitOwnershipQuiesceRelease sends the release through the serialized
// lane after any earlier request from the same caller. It outlives the
// caller's context because the latch it clears outlives that context.
func (owner *Owner) submitOwnershipQuiesceRelease(ctx context.Context, fence ServingFence) {
	_, _ = owner.enqueue(context.WithoutCancel(ctx), ownerRequest{
		kind: requestOwnershipTransition, group: fence.Group, fence: fence,
		ownershipRelease: true,
	})
}

// ownershipQuiesceSuperseded reports whether a user-data latch outlived the
// transition that set it: leadership moved to another term, or its accepted
// proposal was durably refused and nothing re-proposed it.
func (owner *Owner) ownershipQuiesceSuperseded(group raftmember.GroupKey, member *ownerMember) bool {
	status, err := owner.host.Status(group)
	if err != nil {
		return false
	}
	if status.Term != member.quiescedTerm {
		return true
	}
	pending := member.ownershipProposal
	if pending == nil || pending.term != status.Term {
		return false
	}
	applied := max(status.Applied, pending.applied)
	if applied <= pending.probed {
		return false
	}
	pending.probed = applied
	if owner.ownershipProposalRefused(group, pending) {
		member.ownershipProposal = nil
		return true
	}
	return false
}

func ownershipTransitionMatchesFence(
	transition replicatedstate.OwnershipTransitionView,
	fence ServingFence,
) bool {
	return transition.ClusterID == fence.Group.ClusterID &&
		transition.ClusterIncarnation == fence.Group.ClusterIncarnation &&
		transition.TopologyRecoveryEpoch == fence.Group.TopologyRecoveryEpoch &&
		transition.ShardIncarnation == fence.Group.ShardIncarnation &&
		transition.GroupID == fence.Group.GroupID &&
		transition.AllocationGeneration == fence.AllocationGeneration &&
		transition.ExpectedReplicaSetVersion == fence.Command.ReplicaSetVersion &&
		transition.ActivePolicyGeneration == fence.Command.ActivePolicyGeneration &&
		transition.ProtectionEpoch == fence.Command.ProtectionEpoch &&
		transition.OwnershipEpoch == fence.Command.OwnershipEpoch &&
		transition.SchemaGeneration == fence.Command.SchemaGeneration &&
		transition.RoutingVersion == fence.Command.RoutingVersion &&
		transition.RouteGeneration == fence.Command.RouteGeneration
}

type membershipAdmission struct {
	member    ownerMember
	authority membershipgrant.Grant
}

// validateMembershipAdmission rereads the exact authorization, publication,
// local leader status, and target progress cut used by a membership control.
// It performs no Raft input. Transfer retries call it for the final metadata
// admission after the local guard/readiness check, so a retained request cannot
// outlive its serving or topology fence.
func (owner *Owner) validateMembershipAdmission(
	request MembershipRequest,
) (membershipAdmission, error) {
	member, found := owner.members[request.Fence.Group]
	if !found || owner.authority == nil {
		return membershipAdmission{}, ErrMembershipUnauthorized
	}
	authority, authorityFound, err := owner.authority.CurrentTransitionGrant(request.Fence.Group)
	if err != nil || !authorityFound {
		return membershipAdmission{}, errors.Join(err, ErrMembershipUnauthorized)
	}
	if err := validateMembershipIdentity(request, authority); err != nil {
		return membershipAdmission{}, err
	}
	publication, err := owner.host.Publication(request.Fence.Group)
	if err != nil {
		return membershipAdmission{}, err
	}
	member.command.ReplicaSetVersion = publication.ReplicaSetVersion
	if !servingFenceMatchesIdentity(request.Fence, member) ||
		request.ExpectedReplicaSetVersion != publication.ReplicaSetVersion {
		return membershipAdmission{}, ErrMembershipStale
	}
	status, err := owner.host.Status(request.Fence.Group)
	if err != nil {
		return membershipAdmission{}, err
	}
	if status.MemberID != member.identity.MemberID || status.LeaderID != member.identity.MemberID ||
		status.Term != request.Fence.Term {
		return membershipAdmission{}, &NotLeaderError{Status: status}
	}
	var progress raftmodel.MemberProgress
	var progressFound bool
	if request.Kind == MembershipPromoteVoter || request.Kind == MembershipTransferLeader ||
		request.Kind == MembershipRemoveVoter {
		progress, progressFound, err = owner.host.Progress(request.Fence.Group, request.TargetMember)
		if err != nil {
			return membershipAdmission{}, err
		}
	}
	if err := validateMembershipTransition(request, authority, publication, status,
		progress, progressFound); err != nil {
		return membershipAdmission{}, err
	}
	return membershipAdmission{member: member, authority: authority}, nil
}

func (owner *Owner) prepareMembershipLeaderTransfer(
	request MembershipRequest,
) (raftmember.LeaderTransferGuard, error) {
	if request.Kind != MembershipTransferLeader {
		return raftmember.LeaderTransferGuard{}, ErrMembershipMalformed
	}
	admission, err := owner.validateMembershipAdmission(request)
	if err != nil {
		return raftmember.LeaderTransferGuard{}, err
	}
	transferee, err := owner.membershipTransferee(request, admission.authority)
	if err != nil {
		return raftmember.LeaderTransferGuard{}, err
	}
	return owner.host.PrepareLeaderTransfer(request.Fence.Group, transferee)
}

// membershipTransferee chooses where the retiring source hands leadership.
// Clients reach a group only through its published route, and a move's source
// route lacks the enrolled target while its destination route lacks the
// source. Only the grant's continuing voters are in every route of the move,
// so the most caught-up of them is preferred; transferring to the target
// would leave the group leaderless to routed clients until the catalog
// publishes. Admission has already proven the target caught up, so it remains
// the fallback when no continuing voter is ready. The choice is recomputed on
// each preparation attempt: before the guard is prepared no Runtime authority
// has been revoked, so following the freshest progress is safe.
func (owner *Owner) membershipTransferee(
	request MembershipRequest, authority membershipgrant.Grant,
) (uint64, error) {
	publication, err := owner.host.Publication(request.Fence.Group)
	if err != nil {
		return 0, err
	}
	status, err := owner.host.Status(request.Fence.Group)
	if err != nil {
		return 0, err
	}
	voters := publication.ConfState.GetVoters()
	best, bestMatch := uint64(0), uint64(0)
	for _, member := range authority.InitialVoters {
		if member == 0 || member == request.SourceMember || member == request.TargetMember ||
			!containsSorted(voters, member) {
			continue
		}
		progress, found, err := owner.host.Progress(request.Fence.Group, member)
		if err != nil {
			return 0, err
		}
		if !caughtUp(progress, found, status.Commit, false) {
			continue
		}
		if best == 0 || progress.Match > bestMatch || progress.Match == bestMatch && member < best {
			best, bestMatch = member, progress.Match
		}
	}
	if best == 0 {
		return request.TargetMember, nil
	}
	return best, nil
}

func (owner *Owner) applyMembership(request MembershipRequest) error {
	admission, err := owner.validateMembershipAdmission(request)
	if err != nil {
		return err
	}
	if request.Kind == MembershipTransferLeader {
		// Leader transfers are retained by handle in the bounded lifecycle
		// table. An unowned direct invocation must never recreate the old
		// prepare/check/admit shortcut or mutate the owner membership cache.
		return ErrInvalidOwner
	}
	// Publication metadata is the next serving fence after a successful
	// serialized control read. Publish it through the serving-permit boundary;
	// a changed replica-set fence revokes the old epoch before publication.
	owner.storeOwnerMember(request.Fence.Group, admission.member)
	authority := admission.authority
	authorizationDigest := authority.Digest()
	context := append([]byte(nil), authorizationDigest[:]...)
	switch request.Kind {
	case MembershipAddLearner:
		return owner.host.ProposeConfChange(request.Fence.Group, &pb.ConfChange{
			Type: pb.ConfChangeAddLearnerNode.Enum(), NodeId: &request.TargetMember, Context: context,
		})
	case MembershipPromoteVoter:
		return owner.host.ProposeConfChange(request.Fence.Group, &pb.ConfChange{
			Type: pb.ConfChangeAddNode.Enum(), NodeId: &request.TargetMember, Context: context,
		})
	case MembershipRemoveVoter:
		// The serialized owner is necessarily the live leader. Validation proves
		// it is not the retiring source and that the replacement is a caught-up
		// voter, without needlessly forcing leadership onto that replacement.
		return owner.host.ProposeConfChange(request.Fence.Group, &pb.ConfChange{
			Type: pb.ConfChangeRemoveNode.Enum(), NodeId: &request.SourceMember, Context: context,
		})
	default:
		return ErrMembershipMalformed
	}
}

// beginLeaderTransfer gives every owner transfer source the same bounded
// lifecycle. Authorization and target selection happen before Host preparation;
// a transient settlement/Ready refusal retains the exact request without
// mutating Runtime authority. A zero guard means preparation has not yet
// crossed that Runtime fence and is retried by advancePendingLeaderTransfers.
func (owner *Owner) beginLeaderTransfer(request ownerRequest) error {
	if request.transferDelivery == nil {
		return ErrInvalidOwner
	}
	if request.transferDelivery.state.Load() != transferDeliveryPending {
		// The caller won the pre-admission cancellation CAS while this request
		// was still in ingress. No Runtime mutation is allowed.
		request.reply.send(ownerReply{err: errors.Join(errOwnerTransferCanceled, context.Canceled)})
		return nil
	}
	if owner.pendingTransfers == nil {
		owner.pendingTransfers = make(map[raftmember.GroupKey]*pendingLeaderTransfer)
	}
	if pending, exists := owner.pendingTransfers[request.group]; exists {
		if delivery := pending.request.transferDelivery; delivery == nil ||
			delivery.state.Load() != transferDeliveryCanceled {
			return raftmember.ErrLeaderTransferAlreadyPrepared
		}
		// A canceled caller may retry immediately after its CAS returns, before
		// the Owner's coalesced wake gets a turn. Reap only that canceled entry
		// here, preserving the exact successor guard and never releasing a
		// successor's lifecycle state.
		if pending.prepared {
			cancelErr := owner.host.CancelLeaderTransfer(request.group, pending.guard)
			if cancelErr != nil && !errors.Is(cancelErr, raftmember.ErrLeaderTransferGuard) {
				owner.settlePendingLeaderTransfer(request.group, pending, cancelErr)
				return cancelErr
			}
		}
		owner.settlePendingLeaderTransfer(request.group, pending, context.Canceled)
	}
	if request.transferDelivery.state.Load() != transferDeliveryPending {
		// Cancellation can race the cleanup above. Recheck before the first
		// operation that may revoke Runtime authority for this request.
		request.reply.send(ownerReply{err: errors.Join(errOwnerTransferCanceled, context.Canceled)})
		return nil
	}
	preparedRequest, guard, prepareErr := owner.prepareLeaderTransferRequest(request)
	if prepareErr != nil {
		if !leaderTransferRetryable(prepareErr) {
			return prepareErr
		}
		// Keep any target selected by the initial serialized authorization cut
		// with the retained request. In particular, schema leadership must not
		// silently retarget on every transient readiness/settlement retry.
		owner.retainPendingLeaderTransfer(request.group, &pendingLeaderTransfer{request: preparedRequest})
		return errOwnerTransferDeferred
	}
	owner.retainPendingLeaderTransfer(request.group, &pendingLeaderTransfer{
		request: preparedRequest, guard: guard, prepared: true,
	})
	return errOwnerTransferDeferred
}

func (owner *Owner) retainPendingLeaderTransfer(
	key raftmember.GroupKey, pending *pendingLeaderTransfer,
) {
	pending.received = time.Now()
	owner.pendingTransfers[key] = pending
	owner.pendingTransferOrder = append(owner.pendingTransferOrder, key)
	if owner.pendingTransferSweep > 0 {
		// The active cancellation sweep must also visit a request appended
		// after its snapshot. One additional visit keeps the budget bounded by
		// the live table and preserves a full pass from the current cursor.
		owner.pendingTransferSweep++
	} else {
		// A newly retained request starts a bounded pass from the current cursor
		// even when the prior pass has completed. A one-visit budget could leave
		// an older entry ahead of a newly appended request unvisited after a
		// burst; the full live length preserves round-robin eventual service.
		owner.pendingTransferSweep = len(owner.pendingTransferOrder)
	}
}

func (owner *Owner) untrackPendingLeaderTransfer(key raftmember.GroupKey) {
	for index, candidate := range owner.pendingTransferOrder {
		if candidate != key {
			continue
		}
		copy(owner.pendingTransferOrder[index:], owner.pendingTransferOrder[index+1:])
		owner.pendingTransferOrder = owner.pendingTransferOrder[:len(owner.pendingTransferOrder)-1]
		if index < owner.pendingTransferCursor {
			owner.pendingTransferCursor--
		}
		if owner.pendingTransferCursor >= len(owner.pendingTransferOrder) {
			owner.pendingTransferCursor = 0
		}
		if owner.pendingTransferSweep > len(owner.pendingTransferOrder) {
			// A canceled predecessor can be reaped by beginLeaderTransfer,
			// outside the normal sweep.  Clamp the remaining dirty pass to the
			// live table so removal plus a successor cannot accumulate
			// duplicate work.
			owner.pendingTransferSweep = len(owner.pendingTransferOrder)
		}
		return
	}
}

func (owner *Owner) prepareLeaderTransferRequest(
	request ownerRequest,
) (ownerRequest, raftmember.LeaderTransferGuard, error) {
	var (
		guard raftmember.LeaderTransferGuard
		err   error
	)
	switch request.kind {
	case requestMembership:
		guard, err = owner.prepareMembershipLeaderTransfer(request.membership)
	case requestSplitSourceLeadership:
		guard, err = owner.prepareLeaderTransferAdmission(request.fence, request.targetMember)
	case requestSchemaLeadershipTransfer:
		if request.targetMember == 0 {
			request.targetMember, err = owner.schemaLeadershipTarget(request.fence)
		}
		if err == nil {
			guard, err = owner.prepareLeaderTransferAdmission(request.fence, request.targetMember)
		}
	default:
		err = ErrInvalidOwner
	}
	return request, guard, err
}

func leaderTransferRetryable(err error) bool {
	return errors.Is(err, raftmodel.ErrReadyPending) ||
		errors.Is(err, raftmember.ErrAuthorityElectionBlocked) ||
		errors.Is(err, raftmember.ErrLeaderTransferTargetUnproven) ||
		errors.Is(err, ErrMembershipNotCaughtUp) ||
		errors.Is(err, raftmember.ErrResultSettlementPending)
}

func (owner *Owner) settlePendingLeaderTransfer(
	key raftmember.GroupKey, pending *pendingLeaderTransfer, err error,
) {
	if pending == nil {
		return
	}
	if delivery := pending.request.transferDelivery; delivery != nil &&
		delivery.state.Load() == transferDeliveryCanceled &&
		!errors.Is(err, errOwnerTransferCanceled) {
		err = errors.Join(errOwnerTransferCanceled, err)
	}
	if pending.request.transferDelivery != nil {
		pending.request.transferDelivery.state.Store(transferDeliveryCompleted)
	}
	if current, exists := owner.pendingTransfers[key]; exists && current == pending {
		delete(owner.pendingTransfers, key)
		owner.untrackPendingLeaderTransfer(key)
	}
	pending.request.reply.send(ownerReply{err: err})
	owner.release(pending.request.bytes)
}

// advancePendingLeaderTransfers services the separate bounded transfer
// table. It runs on every owner turn, so a multi-second authority or
// Ready wait never occupies ingressBarrier and never prevents ticks, peer
// traffic, or ReadIndex work. Only the final Pending->Dispatching CAS permits
// the synchronous Host admission.
func (owner *Owner) advancePendingLeaderTransfers() error {
	if owner.transferCancelWake.Swap(0) != 0 {
		// A dirty wake requests a complete pass over the table as it
		// exists now. Reset the remaining budget from the current cursor so a
		// cancellation of an entry visited earlier in an older pass is revisited
		// without accumulating unbounded work during a cancellation burst.
		owner.pendingTransferSweep = len(owner.pendingTransferOrder)
	}
	if len(owner.pendingTransferOrder) == 0 {
		owner.pendingTransferSweep = 0
		return nil
	}
	for visits := 0; visits < pendingTransferVisitQuantum &&
		len(owner.pendingTransferOrder) != 0; visits++ {
		if owner.pendingTransferSweep > 0 {
			owner.pendingTransferSweep--
		}
		if owner.pendingTransferCursor >= len(owner.pendingTransferOrder) {
			owner.pendingTransferCursor = 0
		}
		key := owner.pendingTransferOrder[owner.pendingTransferCursor]
		owner.pendingTransferCursor++
		pending := owner.pendingTransfers[key]
		if pending == nil {
			delete(owner.pendingTransfers, key)
			owner.untrackPendingLeaderTransfer(key)
			continue
		}
		if pending.admitted {
			owner.settleAdmittedLeaderTransfer(key, pending)
			continue
		}
		delivery := pending.request.transferDelivery
		if delivery != nil && delivery.state.Load() == transferDeliveryCanceled {
			if pending.prepared {
				cancelErr := owner.host.CancelLeaderTransfer(key, pending.guard)
				if cancelErr != nil && !errors.Is(cancelErr, raftmember.ErrLeaderTransferGuard) {
					// A consumed guard cannot be canceled, but it should never be
					// present in this branch because Dispatching is one-way. Preserve
					// the exact cleanup error without touching a successor guard.
					owner.settlePendingLeaderTransfer(key, pending, cancelErr)
					continue
				}
			}
			owner.settlePendingLeaderTransfer(key, pending, context.Canceled)
			continue
		}
		if delivery != nil && delivery.state.Load() != transferDeliveryPending {
			continue
		}
		if !pending.prepared {
			preparedRequest, guard, prepareErr := owner.prepareLeaderTransferRequest(pending.request)
			if prepareErr != nil {
				if leaderTransferRetryable(prepareErr) {
					continue
				}
				owner.settlePendingLeaderTransfer(key, pending, prepareErr)
				continue
			}
			pending.request, pending.guard, pending.prepared = preparedRequest, guard, true
		}
		// Readiness is the cheap local gate and usually remains blocked while a
		// Ready boundary or election promise drains. Avoid rereading durable
		// authorization metadata on every blocked retry; once it succeeds, the
		// metadata validation below is the final check immediately before CAS.
		if err := owner.host.CheckLeaderTransferReady(key, pending.guard); err != nil {
			if leaderTransferRetryable(err) {
				continue
			}
			if pending.prepared {
				_ = owner.host.CancelLeaderTransfer(key, pending.guard)
			}
			owner.settlePendingLeaderTransfer(key, pending, err)
			continue
		}
		var validationErr error
		switch pending.request.kind {
		case requestMembership:
			_, validationErr = owner.validateMembershipAdmission(pending.request.membership)
		case requestSplitSourceLeadership:
			validationErr = owner.validateLeaderTransferAdmission(
				pending.request.fence, pending.request.targetMember,
			)
		case requestSchemaLeadershipTransfer:
			validationErr = owner.validateLeaderTransferAdmission(
				pending.request.fence, pending.request.targetMember,
			)
		default:
			validationErr = ErrInvalidOwner
		}
		if validationErr != nil {
			if leaderTransferRetryable(validationErr) {
				continue
			}
			if pending.prepared {
				_ = owner.host.CancelLeaderTransfer(key, pending.guard)
			}
			owner.settlePendingLeaderTransfer(key, pending, validationErr)
			continue
		}
		if delivery != nil && !delivery.state.CompareAndSwap(
			transferDeliveryPending, transferDeliveryDispatching,
		) {
			continue
		}
		err := owner.host.TransferLeader(key, pending.guard)
		if err == nil {
			// Answer once the Runtime settles the admitted transfer. The
			// owner turns that run its ticks and peer messages poll it.
			pending.admitted, pending.admittedAt = true, time.Now()
			owner.settleAdmittedLeaderTransfer(key, pending)
			continue
		}
		_ = owner.host.CancelLeaderTransfer(key, pending.guard)
		if delivery != nil {
			delivery.state.Store(transferDeliveryCompleted)
		}
		owner.settlePendingLeaderTransfer(key, pending, err)
	}
	if owner.pendingTransferSweep > 0 || owner.transferCancelWake.Load() != 0 {
		// Continue the finite admission or cancellation pass without making
		// ordinary promise-blocked retries spin. A newly retained request and a
		// caller that sets the dirty flag both carry only bounded work across
		// Owner turns.
		owner.notifyTransfer()
	}
	return nil
}

// settleAdmittedLeaderTransfer answers an admitted transfer once its Runtime
// settled it: nil when this leader left the guard's term, and
// raftmember.ErrLeaderTransferNotEffective when the transfer was aborted with
// this leader still in place. Dispatching is one-way, so a caller that
// canceled after admission also waits for this bounded outcome.
func (owner *Owner) settleAdmittedLeaderTransfer(key raftmember.GroupKey, pending *pendingLeaderTransfer) {
	outcome, settled, err := owner.host.LeaderTransferOutcome(key, pending.guard)
	if err != nil {
		owner.settlePendingLeaderTransfer(key, pending, err)
		return
	}
	if !settled {
		return
	}
	owner.metrics.observeLeaderTransfer(LeaderTransferReport{
		Group: key, From: pending.guard.Member(), To: pending.guard.Target(), Term: pending.guard.Term(),
		Result: outcome.Result, PendingTicks: outcome.Ticks,
		Admission:  pending.admittedAt.Sub(pending.received),
		Settlement: time.Since(pending.admittedAt),
	})
	if outcome.Result == raftmember.LeaderTransferCompleted {
		owner.settlePendingLeaderTransfer(key, pending, nil)
		return
	}
	owner.settlePendingLeaderTransfer(key, pending, raftmember.ErrLeaderTransferNotEffective)
}

func (owner *Owner) finishPendingLeaderTransfers(cause error) {
	for key, pending := range owner.pendingTransfers {
		if pending == nil {
			delete(owner.pendingTransfers, key)
			owner.untrackPendingLeaderTransfer(key)
			continue
		}
		wasCanceled := false
		if delivery := pending.request.transferDelivery; delivery != nil {
			state := delivery.state.Load()
			wasCanceled = state == transferDeliveryCanceled
			if pending.prepared && (state == transferDeliveryPending || state == transferDeliveryCanceled) && owner.host != nil {
				_ = owner.host.CancelLeaderTransfer(key, pending.guard)
			}
			delivery.state.Store(transferDeliveryCompleted)
		}
		if current, exists := owner.pendingTransfers[key]; exists && current == pending {
			delete(owner.pendingTransfers, key)
			owner.untrackPendingLeaderTransfer(key)
		}
		if pending.request.reply != nil {
			replyErr := cause
			if wasCanceled {
				replyErr = errors.Join(errOwnerTransferCanceled, cause)
			}
			pending.request.reply.send(ownerReply{err: replyErr})
		}
		owner.release(pending.request.bytes)
	}
}

func validateMembershipTransition(
	request MembershipRequest,
	authority membershipgrant.Grant,
	publication raftmodel.Publication,
	status raftmember.RuntimeStatus,
	progress raftmodel.MemberProgress,
	progressFound bool,
) error {
	if err := validateMembershipIdentity(request, authority); err != nil {
		return err
	}
	if publication.ConfState == nil || request.ExpectedReplicaSetVersion != publication.ReplicaSetVersion ||
		!containsSorted(publication.ConfState.GetVoters(), request.SourceMember) {
		return ErrMembershipStale
	}
	voters := publication.ConfState.GetVoters()
	learners := publication.ConfState.GetLearners()
	switch request.Kind {
	case MembershipAddLearner:
		if containsSorted(voters, request.TargetMember) || containsSorted(learners, request.TargetMember) {
			return ErrMembershipStale
		}
	case MembershipPromoteVoter:
		if !containsSorted(learners, request.TargetMember) || containsSorted(voters, request.TargetMember) {
			return ErrMembershipStale
		}
		if !caughtUp(progress, progressFound, status.Commit, true) {
			return ErrMembershipNotCaughtUp
		}
	case MembershipTransferLeader:
		if status.LeaderID != request.SourceMember || !containsSorted(voters, request.TargetMember) {
			return ErrMembershipStale
		}
		if !caughtUp(progress, progressFound, status.Commit, false) {
			return ErrMembershipNotCaughtUp
		}
	case MembershipRemoveVoter:
		// Admission already binds this request to the current leader's serving
		// fence. A prior transfer term cannot constrain a resumed removal after
		// another election; the exact live roster and caught-up target do.
		if status.LeaderID == request.SourceMember ||
			len(voters) != len(authority.InitialVoters)+1 || len(learners) != 0 ||
			len(publication.ConfState.GetVotersOutgoing()) != 0 ||
			len(publication.ConfState.GetLearnersNext()) != 0 ||
			publication.ConfState.GetAutoLeave() ||
			!containsSorted(voters, request.TargetMember) ||
			!caughtUp(progress, progressFound, status.Commit, false) {
			return ErrMembershipStale
		}
	}
	return nil
}

func validateMembershipIdentity(
	request MembershipRequest,
	authority membershipgrant.Grant,
) error {
	if err := ValidateMembershipFields(
		request.Kind, request.TransitionID, request.MetadataEpoch, request.CatalogGeneration,
		request.ExpectedReplicaSetVersion, request.SourceMember, request.TargetMember,
	); err != nil {
		return err
	}
	if request.Fence.Group != authority.Group ||
		request.TransitionID != authority.TransitionID ||
		request.MetadataEpoch != authority.MetadataEpoch ||
		request.CatalogGeneration != authority.CatalogGeneration ||
		request.SourceMember != authority.SourceMember ||
		request.TargetMember != authority.TargetMember {
		return ErrMembershipUnauthorized
	}
	return nil
}

func caughtUp(progress raftmodel.MemberProgress, found bool, commit uint64, learner bool) bool {
	return found && progress.Learner == learner && progress.RecentActive &&
		progress.PendingSnapshot == 0 && progress.Match >= commit
}

func containsSorted(values []uint64, member uint64) bool {
	low, high := 0, len(values)
	for low < high {
		middle := int(uint(low+high) >> 1)
		if values[middle] < member {
			low = middle + 1
		} else {
			high = middle
		}
	}
	return low < len(values) && values[low] == member
}

// ApplyMembership serializes one fixed-size metadata-authorized control
// request with proposals, Ready handling, and peer ingress. A nil error means
// Raft accepted the control input; the caller must observe its exact applied
// ReplicaSetVersion before issuing the next transition.
func (owner *Owner) ApplyMembership(ctx context.Context, request MembershipRequest) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	var delivery *transferDelivery
	if request.Kind == MembershipTransferLeader {
		delivery = &transferDelivery{}
	}
	_, err := owner.enqueue(ctx, ownerRequest{
		kind: requestMembership, group: request.Fence.Group,
		membership: request, transferDelivery: delivery,
	})
	if err != nil && context.Cause(ctx) != nil && !errors.Is(err, errOwnerTransferCanceled) {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	if errors.Is(err, errOwnerTransferCanceled) {
		return context.Cause(ctx)
	}
	return err
}

// Status reads detached Raft status through the serialized lane.
func (owner *Owner) Probe(ctx context.Context, group raftmember.GroupKey) (ServingState, error) {
	reply, err := owner.enqueue(ctx, ownerRequest{
		kind: requestStatus, group: group,
	})
	return reply.state, err
}

// ObserveReplica collects the applied membership, local durable state, leader
// status, transfer fields, and target replication progress in one serialized
// Host turn. A follower returns ProgressFound=false because it has no
// authoritative leader progress tracker.
func (owner *Owner) ObserveReplica(
	ctx context.Context,
	group raftmember.GroupKey,
	targetMember uint64,
) (ReplicaObservation, error) {
	if ctx == nil || targetMember == 0 {
		return ReplicaObservation{}, ErrInvalidOwner
	}
	reply, err := owner.enqueue(ctx, ownerRequest{
		kind: requestReplicaObservation, group: group, targetMember: targetMember,
	})
	return reply.observation, err
}

// ObserveReplicaHealth collects the detached Raft liveness fields and durable
// publication fence in one serialized Host turn. It never acquires a full
// state or snapshot artifact cut.
func (owner *Owner) ObserveReplicaHealth(
	ctx context.Context,
	group raftmember.GroupKey,
	targetMember uint64,
) (ReplicaHealthObservation, error) {
	if ctx == nil || group == (raftmember.GroupKey{}) || targetMember == 0 {
		return ReplicaHealthObservation{}, ErrInvalidOwner
	}
	reply, err := owner.enqueue(ctx, ownerRequest{
		kind: requestReplicaHealthObservation, group: group, targetMember: targetMember,
	})
	return reply.health, err
}

func validReplicaHealthObservation(
	group raftmember.GroupKey,
	identity raftmember.RuntimeIdentity,
	status raftmember.RuntimeStatus,
	publication raftmodel.Publication,
	fence replicatedstate.SnapshotFence,
) bool {
	return identity.Group == group && identity.MemberID != 0 &&
		status.MemberID == identity.MemberID && status.MemberID != 0 &&
		status.LeaderID != 0 && status.Term != 0 && status.Commit != 0 &&
		status.Applied != 0 && status.Applied <= status.Commit &&
		status.RaftState <= raft.StatePreCandidate &&
		publication.Applied != 0 && publication.ConfState != nil &&
		publication.Applied == status.Applied &&
		publication.Applied == fence.Applied &&
		publication.ReplicaSetVersion != 0 &&
		publication.ReplicaSetVersion == fence.ReplicaSetVersion &&
		publication.DataChainDigest == fence.DataChainDigest
}

func stateMatchesReplicaGroup(state replicatedstate.State, group raftmember.GroupKey) bool {
	return [16]byte(state.Binding.ClusterID) == group.ClusterID &&
		[16]byte(state.Binding.ClusterIncarnation) == group.ClusterIncarnation &&
		state.Binding.TopologyRecoveryEpoch == group.TopologyRecoveryEpoch &&
		[16]byte(state.Binding.ShardIncarnation) == group.ShardIncarnation &&
		[16]byte(state.Binding.GroupID) == group.GroupID
}
