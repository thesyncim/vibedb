package raftservice

import (
	"context"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// LinearizableBarrierRequest asks the leader for the serialized read cut of
// one linearizable read without reading any data.
type LinearizableBarrierRequest struct {
	Fence      ServingFence
	Capability serviceauthz.Capability
	// Authorize runs on the serialized owner cut immediately before the
	// barrier is admitted, exactly as for a leader data read.
	Authorize ProposalAuthorization
	// StaleReadDemand reports that this barrier serves a ReadStale read whose
	// cut the group's closed timestamp had not reached. The leader appends
	// one clock tick for the group, so once replicas apply it the next stale
	// read can be served without leader contact; an idle group without such
	// demand appends nothing. It does not change the returned floor.
	StaleReadDemand bool
}

// LinearizableBarrierResult is the leader's serialized read cut.
// MinimumApplied is at least the group's commit index at the moment the
// barrier was invoked: the ReadIndex barrier index, or the commit index under
// a validated read authority. State is the leader serving state that admitted
// it.
type LinearizableBarrierResult struct {
	MinimumApplied uint64
	State          ServingState
}

// ReadLinearizableBarrier runs the leader's linearizable read admission
// (sharing in-flight ReadIndex rounds, or using a currently valid read
// authority with its serialized post-capture validation) and returns only the
// applied floor of that cut. It pins nothing after return.
//
// Any replica of the same group whose applied index reaches MinimumApplied
// holds every write acknowledged before this call began: a committed index
// names one entry of one log, independent of term or leader. The floor is
// valid for exactly the read that requested it. A caller must never reuse it
// for a read invoked after the barrier was issued, since writes acknowledged
// in between may lie above it.
func (owner *Owner) ReadLinearizableBarrier(
	ctx context.Context, request LinearizableBarrierRequest,
) (LinearizableBarrierResult, error) {
	if owner == nil || ctx == nil || request.Capability != serviceauthz.CapabilityDataRead {
		return LinearizableBarrierResult{}, ErrInvalidOwner
	}
	if err := owner.reservePendingRead(1); err != nil {
		return LinearizableBarrierResult{}, err
	}
	defer owner.releasePendingRead(1)
	for attempt := 0; attempt < 2; attempt++ {
		force := attempt > 0
		delivery := owner.acquireReadDelivery()
		reply, err := owner.enqueueRead(ctx, ownerRequest{
			kind: requestReadLinear, group: request.Fence.Group, reply: delivery.reply,
			read: readRequest{
				fence: request.Fence, delivery: delivery, authorize: request.Authorize,
				authorityEligible: !force, forceReadIndex: force, authorityFallback: force,
				staleReadDemand: request.StaleReadDemand,
			},
		}, delivery)
		if err != nil {
			return LinearizableBarrierResult{}, err
		}
		if reply.read.minimumApplied == 0 {
			reply.read.generation.release()
			return LinearizableBarrierResult{}, ErrServingFence
		}
		if reply.read.authorityFast {
			// The token's commit floor is linearizable only once the token is
			// proven still current after capture, as for a data read.
			if validationErr := owner.validateReadAuthority(
				ctx, request.Fence, reply.read.generation, reply.read.authorityPermit, reply.read.authorityToken,
			); validationErr != nil {
				retry := attempt == 0 && readAuthorityFallback(validationErr)
				owner.recordAuthorityValidation(request.Fence.Group, validationErr, retry)
				reply.read.generation.release()
				if retry {
					continue
				}
				return LinearizableBarrierResult{}, validationErr
			}
			owner.recordAuthorityHit(request.Fence.Group)
		}
		reply.read.generation.release()
		if err := context.Cause(ctx); err != nil {
			return LinearizableBarrierResult{}, err
		}
		return LinearizableBarrierResult{
			MinimumApplied: reply.read.minimumApplied, State: reply.read.state,
		}, nil
	}
	return LinearizableBarrierResult{}, ErrServingFence
}

// ReadLinearizableBarrier forwards to the owning lane for request.Fence.Group.
func (owners *ExecutionOwners) ReadLinearizableBarrier(
	ctx context.Context, request LinearizableBarrierRequest,
) (LinearizableBarrierResult, error) {
	route, err := owners.ownerRoute(request.Fence.Group)
	if err != nil {
		return LinearizableBarrierResult{}, err
	}
	return route.owner.ReadLinearizableBarrier(ctx, request)
}
