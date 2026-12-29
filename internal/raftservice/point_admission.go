package raftservice

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// pointReadView is one immutable serialized-owner publication. The pointer is
// replaced only when the serving permit or source generation changes; readers
// never inspect Owner.members or construct a serving map/status cut.
type pointReadView struct {
	owner      *Owner
	group      raftmember.GroupKey
	identity   raftmember.RuntimeIdentity
	command    CommandFence
	source     ReadSource
	generation *ownerGeneration
	permit     *servingFencePermit
}

// pointReadViewSlot is stable for the lifetime of one execution route. Its
// atomic pointer is the only Owner metadata read by the concurrent admission
// attempt.
type pointReadViewSlot struct {
	value atomic.Pointer[pointReadView]
}

type pointReadAdmissionHost interface {
	TryReadPointAdmission(
		raftmember.GroupKey, raftmember.RuntimeIdentity, uint64,
		func(raftmember.RuntimeIdentity, raftmember.RuntimeStatus, raftauthority.AuthorityToken) bool,
	) (attempted, admitted, authorized bool, result multiraft.PointReadAdmission, err error)
}

func makePointReadAuthorizeFn(
	authorize ConcurrentReadAuthorization,
	command CommandFence,
) func(raftmember.RuntimeIdentity, raftmember.RuntimeStatus, raftauthority.AuthorityToken) bool {
	return func(identity raftmember.RuntimeIdentity, status raftmember.RuntimeStatus, _ raftauthority.AuthorityToken) bool {
		return authorize(ServingState{
			Identity: identity, Command: command, Status: status,
		})
	}
}

func normalizeReadAuth(
	auth ProposalAuthorization,
	concurrent ConcurrentReadAuthorization,
) (ProposalAuthorization, error) {
	if auth != nil && concurrent != nil {
		return nil, ErrInvalidOwner
	}
	if concurrent != nil {
		return func(state ServingState) bool {
			return concurrent(state)
		}, nil
	}
	return auth, nil
}

func normalizeDataReadRequest(
	request LinearizableDataReadRequest,
) (LinearizableDataReadRequest, error) {
	auth, err := normalizeReadAuth(request.Authorize, request.ConcurrentAuthorize)
	if err != nil {
		return LinearizableDataReadRequest{}, err
	}
	request.Authorize, request.ConcurrentAuthorize = auth, nil
	return request, nil
}

type warmReadAdmission struct {
	view      *pointReadView
	admission multiraft.PointReadAdmission
}

// acquireWarmReadView validates, reserves 1 pending read, pins view.generation,
// and performs the bounded direct admission attempt. When ok is true, the
// caller owns both the pending-read reservation and the generation pin.
func (owner *Owner) acquireWarmReadView(
	ctx context.Context,
	fence ServingFence,
	authorize ProposalAuthorization,
	concurrent ConcurrentReadAuthorization,
	slot *pointReadViewSlot,
	requireDataSource bool,
) (warm warmReadAdmission, handled bool, err error) {
	if authorize != nil && concurrent != nil {
		return warm, true, ErrInvalidOwner
	}
	if (authorize != nil && concurrent == nil) || slot == nil {
		return warm, false, nil
	}
	view := slot.value.Load()
	if view == nil || view.owner != owner || view.group != fence.Group ||
		view.source == nil || view.generation == nil || view.permit == nil ||
		!view.permit.valid(fence, view.generation) {
		return warm, false, nil
	}
	if requireDataSource {
		if _, ok := view.source.(DataReadSource); !ok {
			return warm, false, nil
		}
	}
	if err := context.Cause(ctx); err != nil {
		return warm, true, err
	}
	if err := owner.reservePendingRead(1); err != nil {
		return warm, true, err
	}
	release := true
	defer func() {
		if release {
			owner.releasePendingRead(1)
		}
	}()
	if !view.generation.acquire() {
		return warm, false, nil
	}
	if !view.permit.valid(fence, view.generation) {
		view.generation.release()
		return warm, false, nil
	}
	pinned := true
	defer func() {
		if pinned {
			view.generation.release()
		}
	}()
	if err := context.Cause(ctx); err != nil {
		return warm, true, err
	}
	direct, ok := owner.host.(pointReadAdmissionHost)
	if !ok {
		return warm, false, nil
	}
	var authorizeFn func(raftmember.RuntimeIdentity, raftmember.RuntimeStatus, raftauthority.AuthorityToken) bool
	if concurrent != nil {
		authorizeFn = makePointReadAuthorizeFn(concurrent, view.command)
	}
	attempted, admitted, authorized, admission, err := direct.TryReadPointAdmission(
		fence.Group, view.identity, fence.Term, authorizeFn,
	)
	if err != nil {
		return warm, true, err
	}
	if !attempted {
		return warm, false, nil
	}
	if admission.AuthorityRoundAttempt {
		owner.metrics.observeAuthorityRoundAttempt(fence.Group)
	}
	if err := context.Cause(ctx); err != nil {
		return warm, true, err
	}
	if !admitted {
		return warm, false, nil
	}
	if !authorized {
		return warm, true, ErrServingAuthorization
	}
	if !view.permit.valid(fence, view.generation) || admission.Status.Commit == 0 {
		return warm, true, ErrServingFence
	}
	pinned = false
	release = false
	return warmReadAdmission{view: view, admission: admission}, true, nil
}

// tryReadLinearizableDataInto attempts the warm direct read-authority path for
// one ExecutionOwners data cut (range scans, aggregations, general SQL reads).
func (owner *Owner) tryReadLinearizableDataInto(
	ctx context.Context,
	request LinearizableDataReadRequest,
	dst *LinearizableDataReadCut,
	slot *pointReadViewSlot,
) (bool, error) {
	if owner == nil || ctx == nil || dst == nil ||
		request.Capability != serviceauthz.CapabilityDataRead ||
		request.Relations != nil && len(request.Relations) == 0 ||
		len(request.Relations) > replication.MaxRelationsPerBundle {
		return true, ErrInvalidOwner
	}
	if dst.owner != nil {
		return true, replicatedstate.ErrDataReadOpen
	}
	warm, handled, err := owner.acquireWarmReadView(
		ctx, request.Fence, request.Authorize, request.ConcurrentAuthorize, slot, true,
	)
	if !handled || err != nil {
		return handled, err
	}
	view, admission := warm.view, warm.admission
	source := view.source.(DataReadSource)
	minimumApplied := admission.Status.Commit
	retained := false
	defer func() {
		if !retained {
			view.generation.release()
			owner.releasePendingRead(1)
		}
	}()
	fallback := func() (bool, error) {
		view.generation.release()
		owner.releasePendingRead(1)
		retained = true
		return true, owner.readLinearizableDataInto(ctx, request, dst, true)
	}
	if err := request.capture(source, minimumApplied, &dst.data); err != nil {
		if readAuthoritySourceFallback(err, false) {
			return fallback()
		}
		return true, err
	}
	if err := context.Cause(ctx); err != nil {
		return true, errors.Join(err, dst.data.Close())
	}
	fence := dst.data.Fence()
	if !pointReadFenceMatches(fence, request.Fence) || fence.Applied < minimumApplied {
		closeErr := dst.data.Close()
		if closeErr == nil && readAuthoritySourceFallback(nil, false) {
			return fallback()
		}
		return true, errors.Join(ErrServingFence, closeErr)
	}
	if retry, validationErr := owner.confirmReadAuthority(
		ctx, request.Fence, view.generation, view.permit, admission.Token, true,
	); validationErr != nil {
		closeErr := dst.data.Close()
		if retry && closeErr == nil {
			return fallback()
		}
		return true, errors.Join(validationErr, closeErr)
	}
	dst.generation, dst.owner = view.generation, owner
	dst.source = source
	dst.state = ServingState{Identity: admission.Identity, Command: view.command, Status: admission.Status}
	retained = true
	return true, nil
}

func normalizePointReadRequest(
	request LinearizablePointReadRequest,
) (LinearizablePointReadRequest, error) {
	auth, err := normalizeReadAuth(request.Authorize, request.ConcurrentAuthorize)
	if err != nil {
		return LinearizablePointReadRequest{}, err
	}
	request.Authorize, request.ConcurrentAuthorize = auth, nil
	return request, nil
}

// tryReadLinearizablePointInto attempts the bounded direct admission for one
// ExecutionOwners route. It returns admitted=false when the immutable view is
// cold, revoked, unsupported, or the lane is busy; those cases deliberately
// use the existing Owner queue.
func (owner *Owner) tryReadLinearizablePointInto(
	ctx context.Context,
	request LinearizablePointReadRequest,
	dst *LinearizablePointReadCut,
	slot *pointReadViewSlot,
) (bool, error) {
	if owner == nil || ctx == nil || dst == nil ||
		request.Capability != serviceauthz.CapabilityDataRead {
		return true, ErrInvalidOwner
	}
	if dst.owner != nil {
		return true, replicatedstate.ErrDataReadOpen
	}
	warm, handled, err := owner.acquireWarmReadView(
		ctx, request.Fence, request.Authorize, request.ConcurrentAuthorize, slot, false,
	)
	if !handled || err != nil {
		return handled, err
	}
	view, admission := warm.view, warm.admission
	dst.source = view.source
	dst.fence = request.Fence
	dst.minimumApplied = admission.Status.Commit
	dst.state = ServingState{Identity: admission.Identity, Command: view.command, Status: admission.Status}
	dst.generation = view.generation
	dst.owner = owner
	dst.request = request
	dst.authorityToken = admission.Token
	dst.authorityFast = true
	dst.authorityPermit = view.permit
	dst.released.Store(false)
	return true, nil
}
