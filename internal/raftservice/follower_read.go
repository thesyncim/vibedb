package raftservice

import (
	"context"
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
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
