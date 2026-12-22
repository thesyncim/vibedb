package raftservice

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// ErrReadCutNotClosed reports a closed-timestamp follower read whose requested
// cut exceeds the closed timestamp of the replica's applied state.
var ErrReadCutNotClosed = errors.New("raftservice: read cut not closed")

// FollowerDataReadRequest selects a locally acquired follower (or leader)
// data snapshot cut without a Raft ReadIndex round-trip. Callers must supply
// CapabilityDataRead. In the default closed-timestamp mode
// ReadFollowerDataInto fails closed unless the closed timestamp of this
// replica's applied state covers ReadCut; in AppliedFloor mode the caller's
// leader-barrier floor is the sole admission bound.
type FollowerDataReadRequest struct {
	Fence      ServingFence
	Capability serviceauthz.Capability
	Relations  []replication.RelationID
	// ReadCut is an optional requested closed-timestamp cut. When empty, the
	// replica's current closed timestamp is used. When non-empty, it must be
	// at or below the closed timestamp the replica published at its applied
	// index, and the read is served at or after that index.
	ReadCut hlc.Timestamp
	// MinimumApplied optionally enforces an additional applied-index floor
	// beyond the index whose closed timestamp admitted the read.
	MinimumApplied uint64
	// AppliedFloor selects the clock-free linearizable follower read: the
	// closed timestamp is not consulted, MinimumApplied must be the nonzero
	// index returned by ReadLinearizableBarrier for this very read (never one
	// cached from a barrier issued before the read was invoked), and ReadCut
	// must be empty. A replica still behind the floor parks the read in the
	// owner until it applies it; ctx must carry a deadline, which is the only
	// bound on that wait.
	AppliedFloor bool
	// AsOf requires an exact historical snapshot at ReadCut backed by the
	// replica's before-image window. Requires non-empty ReadCut and
	// AppliedFloor == false. Fails closed with *replicatedstate.AsOfHistoryUnavailableError
	// or replicatedstate.ErrAsOfNotClosed if exact history at ReadCut is unavailable.
	AsOf bool
	// Authorize runs on the serialized owner cut immediately before the read
	// is admitted.
	Authorize ProposalAuthorization
	// ChecksIntents has the meaning it has in LinearizableDataReadRequest.
	ChecksIntents bool
}

// ReadFollowerDataInto acquires a local follower (or leader) data snapshot cut
// into caller-owned dst without issuing a Raft ReadIndex round-trip or
// contacting the leader. It fails closed with ErrReadCutNotClosed if
// request.ReadCut exceeds the replica's closed timestamp, with replicatedstate.ErrReadBehind if the replica has not yet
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
		if request.MinimumApplied == 0 || !request.ReadCut.IsEmpty() || request.AsOf {
			return ErrInvalidOwner
		}
		if _, ok := ctx.Deadline(); !ok {
			return ErrInvalidOwner
		}
	}
	if request.AsOf && request.ReadCut.IsEmpty() {
		return ErrInvalidOwner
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
	useAsOf := false
	if request.AsOf {
		asOfSource, ok := source.(AsOfDataReadSource)
		if !ok {
			reply.read.generation.release()
			return ErrServingFence
		}
		if err := asOfSource.DataReadCutAsOfInto(request.Relations, request.ReadCut, reply.read.minimumApplied, &dst.asOf); err != nil {
			reply.read.generation.release()
			return err
		}
		useAsOf = true
	} else if !request.AppliedFloor && !request.ReadCut.IsEmpty() {
		// When the replica's before-image window is armed and covers ReadCut,
		// transparently serve an exact historical snapshot at ReadCut. If a
		// concurrent eviction advances the floor before pinning, fall back to
		// the latest applied cut as permitted by non-strict ReadStale.
		if asOfSource, ok := source.(AsOfDataReadSource); ok {
			if floor, armed := asOfSource.AsOfFloor(); armed && !request.ReadCut.Less(floor) {
				err := asOfSource.DataReadCutAsOfInto(request.Relations, request.ReadCut, reply.read.minimumApplied, &dst.asOf)
				if err == nil {
					useAsOf = true
				} else {
					var unavail *replicatedstate.AsOfHistoryUnavailableError
					if !errors.As(err, &unavail) {
						reply.read.generation.release()
						return err
					}
				}
			}
		}
	}
	if !useAsOf {
		if err := captureDataRead(source, request.Relations, reply.read.minimumApplied, request.ChecksIntents, &dst.data); err != nil {
			reply.read.generation.release()
			return err
		}
	}
	if err := context.Cause(ctx); err != nil {
		reply.read.generation.release()
		if useAsOf {
			return errors.Join(err, dst.asOf.Close())
		}
		return errors.Join(err, dst.data.Close())
	}
	var fence replicatedstate.SnapshotFence
	if useAsOf {
		fence = dst.asOf.Fence()
	} else {
		fence = dst.data.Fence()
	}
	if !pointReadFenceMatches(fence, request.Fence) || fence.Applied < reply.read.minimumApplied {
		var closeErr error
		if useAsOf {
			closeErr = dst.asOf.Close()
		} else {
			closeErr = dst.data.Close()
		}
		reply.read.generation.release()
		return errors.Join(ErrServingFence, closeErr)
	}
	dst.isAsOf = useAsOf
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
