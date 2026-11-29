package raftservice

import (
	"context"
	"encoding/binary"
	"errors"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"go.etcd.io/raft/v3"
)

// ErrReadCutNotClosed reports a closed-timestamp follower read whose requested
// cut exceeds the replica's locally applied closed timestamp, or before any
// closed timestamp has been established for the group.
var ErrReadCutNotClosed = errors.New("raftservice: read cut not closed")

// ClosedTimestampGroupID derives the deterministic, zero-allocation uint64
// tracker key for a Raft group in an hlc.ClosedTimestampTracker. It matches
// shardservice.ClosedTimestampGroupID identically.
func ClosedTimestampGroupID(group raftmember.GroupKey) uint64 {
	const (
		offset64 = uint64(14695981039346656037)
		prime64  = uint64(1099511628211)
	)
	h := offset64
	mix := func(b []byte) {
		for _, c := range b {
			h ^= uint64(c)
			h *= prime64
		}
	}
	mix(group.ClusterID[:])
	mix(group.ClusterIncarnation[:])
	var epoch [8]byte
	binary.BigEndian.PutUint64(epoch[:], group.TopologyRecoveryEpoch)
	mix(epoch[:])
	mix(group.ShardIncarnation[:])
	mix(group.GroupID[:])
	return h
}

// FollowerDataReadRequest selects a locally acquired follower (or leader)
// data snapshot cut without a Raft ReadIndex round-trip. Callers must supply
// CapabilityDataRead. In the default closed-timestamp mode
// ReadFollowerDataInto fails closed unless a closed timestamp covering ReadCut
// has been durably applied on this replica; in AppliedFloor mode the
// caller's leader-barrier floor is the sole admission bound.
type FollowerDataReadRequest struct {
	Fence      ServingFence
	Capability serviceauthz.Capability
	Relations  []replication.RelationID
	// ReadCut is an optional requested closed-timestamp cut. When empty, the
	// group's current closed timestamp is used (still requiring one to be
	// established). When non-empty, it must satisfy ReadCut <= closedTimestamp.
	ReadCut hlc.Timestamp
	// MinimumApplied optionally enforces an additional applied-index floor
	// beyond the group's closed-timestamp applied watermark.
	MinimumApplied uint64
	// AppliedFloor selects the clock-free linearizable follower read: the
	// closed timestamp is not consulted, MinimumApplied must be the nonzero
	// index returned by ReadLinearizableBarrier for this very read (never one
	// cached from a barrier issued before the read was invoked), and ReadCut
	// must be empty. A replica still behind the floor parks the read in the
	// owner until it applies it; ctx must carry a deadline, which is the only
	// bound on that wait.
	AppliedFloor bool
	// Authorize runs on the serialized owner cut immediately before the read
	// is admitted.
	Authorize ProposalAuthorization
}

// BindClosedTimestampTracker binds an hlc.ClosedTimestampTracker to this Owner
// so AdvanceClosedTimestamp mirrors safe per-group watermarks into the shared
// tracker (and group removal/shutdown removes stale entries).
func (owner *Owner) BindClosedTimestampTracker(tracker *hlc.ClosedTimestampTracker) {
	if owner == nil {
		return
	}
	owner.closedTimestamps.Store(tracker)
}

// ClosedTimestampTracker returns the currently bound closed-timestamp tracker.
func (owner *Owner) ClosedTimestampTracker() *hlc.ClosedTimestampTracker {
	if owner == nil {
		return nil
	}
	return owner.closedTimestamps.Load()
}

func (owner *Owner) removeClosedTimestamp(group raftmember.GroupKey) {
	if owner == nil {
		return
	}
	if tracker := owner.closedTimestamps.Load(); tracker != nil {
		tracker.Remove(ClosedTimestampGroupID(group))
	}
}

func (owner *Owner) clearAllClosedTimestamps() {
	if owner == nil {
		return
	}
	tracker := owner.closedTimestamps.Load()
	if tracker == nil {
		return
	}
	for _, group := range owner.groups {
		tracker.Remove(ClosedTimestampGroupID(group))
	}
}

// AdvanceClosedTimestamp monotonically advances this replica's safe closed
// timestamp for group to closedTS once the local Raft state machine has
// durably applied at least minimumApplied. It fails closed with
// replicatedstate.ErrReadBehind if the replica is lagging behind minimumApplied,
// or ErrServingFence / ErrOwnerClosed if the group is absent, quiescing, or
// stopped.
func (owner *Owner) AdvanceClosedTimestamp(
	ctx context.Context,
	group raftmember.GroupKey,
	closedTS hlc.Timestamp,
	minimumApplied uint64,
) (bool, error) {
	if owner == nil || ctx == nil || closedTS.IsEmpty() || minimumApplied == 0 {
		return false, ErrInvalidOwner
	}
	reply, err := owner.enqueue(ctx, ownerRequest{
		kind:            requestAdvanceClosedTimestamp,
		group:           group,
		closedTimestamp: closedTS,
		closedApplied:   minimumApplied,
	})
	if err != nil {
		return false, err
	}
	return reply.committed, nil
}

// ReadFollowerDataInto acquires a local follower (or leader) data snapshot cut
// into caller-owned dst without issuing a Raft ReadIndex round-trip or
// contacting the leader. It fails closed with ErrReadCutNotClosed if no closed
// timestamp is established or if request.ReadCut exceeds the replica's closed
// timestamp, with replicatedstate.ErrReadBehind if the replica has not yet
// applied up to the required cut, with NotLeaderError if the replica's term
// does not match request.Fence.Term, or with ErrServingFence / ErrOwnerClosed
// if the replica is quiescing, removed, or stopped. In AppliedFloor mode a
// lagging replica waits (bounded by ctx) instead of returning ErrReadBehind,
// and the same typed errors end a wait whose term or epoch changes.
func (owner *Owner) ReadFollowerDataInto(
	ctx context.Context,
	request FollowerDataReadRequest,
	dst *LinearizableDataReadCut,
) error {
	if owner == nil || ctx == nil || dst == nil ||
		request.Capability != serviceauthz.CapabilityDataRead ||
		(request.Relations != nil && len(request.Relations) == 0) ||
		len(request.Relations) > replication.MaxRelationsPerBundle {
		return ErrInvalidOwner
	}
	if request.AppliedFloor {
		// A zero floor would admit any local state as "linearizable"; a cut
		// would silently mix the closed-timestamp contract back in. A wait
		// with no deadline has no bound at all.
		if request.MinimumApplied == 0 || !request.ReadCut.IsEmpty() {
			return ErrInvalidOwner
		}
		if _, ok := ctx.Deadline(); !ok {
			return ErrInvalidOwner
		}
	}
	if dst.owner != nil {
		return replicatedstate.ErrDataReadOpen
	}
	if err := owner.reservePendingRead(1); err != nil {
		return err
	}
	admitted := false
	defer func() {
		if !admitted {
			owner.releasePendingRead(1)
		}
	}()
	delivery := owner.acquireReadDelivery()
	reply, err := owner.enqueueRead(ctx, ownerRequest{
		kind:  requestReadFollower,
		group: request.Fence.Group,
		reply: delivery.reply,
		read: readRequest{
			fence:                request.Fence,
			minimumApplied:       request.MinimumApplied,
			delivery:             delivery,
			authorize:            request.Authorize,
			checkClosedTimestamp: !request.AppliedFloor,
			waitApplied:          request.AppliedFloor,
			readCut:              request.ReadCut,
		},
	}, delivery)
	if err != nil {
		return err
	}
	source, ok := reply.read.source.(DataReadSource)
	if !ok {
		reply.read.generation.release()
		return ErrServingFence
	}
	if err := context.Cause(ctx); err != nil {
		reply.read.generation.release()
		return err
	}
	if err := source.DataReadCutInto(request.Relations, reply.read.minimumApplied, &dst.data); err != nil {
		reply.read.generation.release()
		return err
	}
	if err := context.Cause(ctx); err != nil {
		reply.read.generation.release()
		return errors.Join(err, dst.data.Close())
	}
	fence := dst.data.Fence()
	if !pointReadFenceMatches(fence, request.Fence) || fence.Applied < reply.read.minimumApplied {
		closeErr := dst.data.Close()
		reply.read.generation.release()
		return errors.Join(ErrServingFence, closeErr)
	}
	dst.generation, dst.owner = reply.read.generation, owner
	dst.source = source
	dst.state = reply.read.state
	admitted = true
	return nil
}

// ClosedTimestampUpdate is a leader-emitted closed-timestamp watermark for one
// Raft group. Followers apply it via Owner.ApplyClosedTimestampUpdate (or
// AdvanceClosedTimestamp), which enforces monotonicity, term matching,
// status.Applied >= MinimumApplied, and fail-closed serving-fence checks.
type ClosedTimestampUpdate struct {
	Group          raftmember.GroupKey
	Term           uint64
	ClosedTS       hlc.Timestamp
	MinimumApplied uint64
}

// ClosedTimestampPublisher receives leader-emitted closed-timestamp updates
// for propagation to followers. Implementations run on the serialized Owner
// loop and must be non-blocking or strictly bounded so they never stall Raft
// progress.
type ClosedTimestampPublisher func(ClosedTimestampUpdate)

// ClosedTimestampPropagationConfig configures automatic leader-driven
// closed-timestamp advancement on an Owner.
type ClosedTimestampPropagationConfig struct {
	// Clock supplies the leader's Hybrid Logical Clock. Setting Clock to nil
	// disables automatic closed-timestamp propagation.
	Clock *hlc.Clock
	// TargetDuration is the safety lag subtracted from the leader's HLC when
	// computing a closed timestamp (closedTS <= leaderHLC - TargetDuration).
	// Must be > 0 when Clock is non-nil. In production RF3 clusters,
	// TargetDuration should exceed the Raft leader lease / election-timeout
	// step-down bound so a partitioned leader steps down before its closed
	// timestamp can overtake a new leader's writes.
	TargetDuration time.Duration
	// EmitInterval is the minimum HLC wall-time interval between emissions for
	// the same group in the same term. If 0, defaults to max(TargetDuration/2, 1ms).
	EmitInterval time.Duration
	// Publish delivers leader-computed closed-timestamp updates to followers.
	// Optional: when nil, the leader still advances its own local watermark and
	// bound ClosedTimestampTracker.
	Publish ClosedTimestampPublisher
	// MinPendingWriteTS optionally reports the earliest uncommitted write
	// timestamp tracked outside the Owner's Raft proposal registry (for example,
	// open MVCC transaction intents). When non-empty, closedTS is clamped
	// strictly below the returned timestamp.
	MinPendingWriteTS func(raftmember.GroupKey) hlc.Timestamp
}

type closedTimestampPropagator struct {
	clock             *hlc.Clock
	targetDuration    time.Duration
	emitInterval      time.Duration
	publish           ClosedTimestampPublisher
	minPendingWriteTS func(raftmember.GroupKey) hlc.Timestamp
}

func newClosedTimestampPropagator(cfg ClosedTimestampPropagationConfig) (*closedTimestampPropagator, error) {
	if cfg.Clock == nil {
		return nil, nil
	}
	if cfg.TargetDuration <= 0 || cfg.EmitInterval < 0 {
		return nil, ErrInvalidOwner
	}
	emitInterval := cfg.EmitInterval
	if emitInterval == 0 {
		emitInterval = cfg.TargetDuration / 2
		if emitInterval < time.Millisecond {
			emitInterval = time.Millisecond
		}
	}
	return &closedTimestampPropagator{
		clock:             cfg.Clock,
		targetDuration:    cfg.TargetDuration,
		emitInterval:      emitInterval,
		publish:           cfg.Publish,
		minPendingWriteTS: cfg.MinPendingWriteTS,
	}, nil
}

// BindClosedTimestampPropagation configures (or disables, when cfg.Clock == nil)
// automatic leader-driven closed-timestamp advancement on this Owner. It is
// safe to call before or after Run starts.
func (owner *Owner) BindClosedTimestampPropagation(cfg ClosedTimestampPropagationConfig) error {
	if owner == nil {
		return ErrInvalidOwner
	}
	prop, err := newClosedTimestampPropagator(cfg)
	if err != nil {
		return err
	}
	owner.closedTSPropagator.Store(prop)
	return nil
}

// ApplyClosedTimestampUpdate applies a leader-emitted ClosedTimestampUpdate on
// this replica. In addition to AdvanceClosedTimestamp's monotonicity,
// status.Applied >= MinimumApplied, and fail-closed serving-fence checks, it
// requires the local replica's current Raft term to equal update.Term (failing
// closed with *NotLeaderError on stale or mismatched terms).
func (owner *Owner) ApplyClosedTimestampUpdate(
	ctx context.Context,
	update ClosedTimestampUpdate,
) (bool, error) {
	if owner == nil || ctx == nil || update.Term == 0 || update.ClosedTS.IsEmpty() || update.MinimumApplied == 0 {
		return false, ErrInvalidOwner
	}
	reply, err := owner.enqueue(ctx, ownerRequest{
		kind:            requestAdvanceClosedTimestamp,
		group:           update.Group,
		closedTimestamp: update.ClosedTS,
		closedApplied:   update.MinimumApplied,
		closedTerm:      update.Term,
	})
	if err != nil {
		return false, err
	}
	return reply.committed, nil
}

// maybeEmitClosedTimestamp computes and emits a safe closed-timestamp update
// for one active leader group without waking quiescent groups or allocating on
// the steady-state hot path.
func (owner *Owner) maybeEmitClosedTimestamp(group raftmember.GroupKey) {
	prop := owner.closedTSPropagator.Load()
	if prop == nil {
		return
	}
	member, found := owner.members[group]
	if !found || member.state != memberServing || member.generation == nil || !member.generation.active() {
		return
	}
	status, err := owner.host.Status(group)
	if err != nil {
		return
	}
	if status.MemberID != member.identity.MemberID ||
		status.LeaderID != member.identity.MemberID ||
		status.RaftState != raft.StateLeader ||
		status.LeadTransferee != 0 ||
		status.Term == 0 ||
		status.Commit == 0 ||
		status.Applied < status.Commit {
		if member.pendingWriteTerm != 0 && member.pendingWriteTerm != status.Term {
			member.pendingWriteTS = hlc.Timestamp{}
			member.pendingWriteTerm = 0
			owner.storeOwnerMember(group, member)
		}
		return
	}
	if member.lastClosedEmitTerm != status.Term {
		member.lastClosedEmitTerm = status.Term
		member.lastClosedEmitWall = 0
		if member.pendingWriteTerm != status.Term {
			member.pendingWriteTS = hlc.Timestamp{}
			member.pendingWriteTerm = 0
		}
		owner.storeOwnerMember(group, member)
	}
	now := prop.clock.Now()
	if member.lastClosedEmitWall != 0 && now.WallTime-member.lastClosedEmitWall < int64(prop.emitInterval) {
		return
	}
	if now.WallTime <= int64(prop.targetDuration) {
		return
	}
	closedTS := hlc.Timestamp{
		WallTime: now.WallTime - int64(prop.targetDuration),
		Logical:  0,
	}
	hasPending := owner.registry != nil && owner.registry.GroupHasPendingProposals(group)
	if !hasPending {
		if !member.pendingWriteTS.IsEmpty() || member.pendingWriteTerm != 0 {
			member.pendingWriteTS = hlc.Timestamp{}
			member.pendingWriteTerm = 0
			owner.storeOwnerMember(group, member)
		}
	} else {
		if member.pendingWriteTS.IsEmpty() || member.pendingWriteTerm != status.Term {
			return
		}
		capTS := member.pendingWriteTS.Prev()
		if capTS.IsEmpty() {
			return
		}
		if !closedTS.LessEq(capTS) {
			closedTS = capTS
		}
	}
	if prop.minPendingWriteTS != nil {
		if extTS := prop.minPendingWriteTS(group); !extTS.IsEmpty() {
			capTS := extTS.Prev()
			if capTS.IsEmpty() {
				return
			}
			if !closedTS.LessEq(capTS) {
				closedTS = capTS
			}
		}
	}
	if closedTS.IsEmpty() || closedTS.LessEq(member.closedTimestamp) || closedTS.LessEq(member.lastClosedEmitTS) {
		return
	}
	member.closedTimestamp = closedTS
	if status.Commit > member.closedApplied {
		member.closedApplied = status.Commit
	}
	member.lastClosedEmitTS = closedTS
	member.lastClosedEmitWall = now.WallTime
	member.lastClosedEmitTerm = status.Term
	owner.storeOwnerMember(group, member)
	if tracker := owner.closedTimestamps.Load(); tracker != nil {
		tracker.Advance(ClosedTimestampGroupID(group), closedTS)
	}
	if prop.publish != nil {
		prop.publish(ClosedTimestampUpdate{
			Group:          group,
			Term:           status.Term,
			ClosedTS:       closedTS,
			MinimumApplied: status.Commit,
		})
	}
}

// maybeEmitActiveClosedTimestamps evaluates closed-timestamp emission only for
// non-quiescent groups so idle quiescent ranges incur zero wakeups or churn.
func (owner *Owner) maybeEmitActiveClosedTimestamps() {
	if owner.closedTSPropagator.Load() == nil {
		return
	}
	qHost, hasQuiescence := owner.host.(idleQuiescenceHost)
	for _, group := range owner.groups {
		if hasQuiescence {
			quiescent, err := qHost.IsIdleQuiescent(group)
			if err != nil || quiescent {
				continue
			}
		}
		owner.maybeEmitClosedTimestamp(group)
	}
}

// BindClosedTimestampTracker binds tracker to every execution lane owner.
func (owners *ExecutionOwners) BindClosedTimestampTracker(tracker *hlc.ClosedTimestampTracker) {
	if owners == nil {
		return
	}
	for _, owner := range owners.owners {
		owner.BindClosedTimestampTracker(tracker)
	}
}

// BindClosedTimestampPropagation configures automatic closed-timestamp
// propagation on every execution lane owner.
func (owners *ExecutionOwners) BindClosedTimestampPropagation(cfg ClosedTimestampPropagationConfig) error {
	if owners == nil {
		return ErrInvalidOwner
	}
	prop, err := newClosedTimestampPropagator(cfg)
	if err != nil {
		return err
	}
	for _, owner := range owners.owners {
		owner.closedTSPropagator.Store(prop)
	}
	return nil
}

// ApplyClosedTimestampUpdate forwards to the owning lane for update.Group.
func (owners *ExecutionOwners) ApplyClosedTimestampUpdate(
	ctx context.Context,
	update ClosedTimestampUpdate,
) (bool, error) {
	route, err := owners.ownerRoute(update.Group)
	if err != nil {
		return false, err
	}
	return route.owner.ApplyClosedTimestampUpdate(ctx, update)
}

// AdvanceClosedTimestamp forwards to the owning lane for group.
func (owners *ExecutionOwners) AdvanceClosedTimestamp(
	ctx context.Context,
	group raftmember.GroupKey,
	closedTS hlc.Timestamp,
	minimumApplied uint64,
) (bool, error) {
	route, err := owners.ownerRoute(group)
	if err != nil {
		return false, err
	}
	return route.owner.AdvanceClosedTimestamp(ctx, group, closedTS, minimumApplied)
}

// ReadFollowerDataInto forwards to the owning lane for request.Fence.Group.
func (owners *ExecutionOwners) ReadFollowerDataInto(
	ctx context.Context,
	request FollowerDataReadRequest,
	dst *LinearizableDataReadCut,
) error {
	route, err := owners.ownerRoute(request.Fence.Group)
	if err != nil {
		return err
	}
	return route.owner.ReadFollowerDataInto(ctx, request, dst)
}
