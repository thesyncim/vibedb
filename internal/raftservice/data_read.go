package raftservice

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

const (
	defaultAuthorityReadScratchBytes = 512
	maxAuthorityReadScratchBytes     = 64 << 10
)

var authorityReadScratchPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, defaultAuthorityReadScratchBytes)
		return &buf
	},
}

func acquireAuthorityReadScratch(hintCap int) *[]byte {
	buf := authorityReadScratchPool.Get().(*[]byte)
	need := hintCap
	if need < defaultAuthorityReadScratchBytes {
		need = defaultAuthorityReadScratchBytes
	}
	if need > maxAuthorityReadScratchBytes {
		need = maxAuthorityReadScratchBytes
	}
	if cap(*buf) < need {
		*buf = make([]byte, 0, need)
	} else {
		*buf = (*buf)[:0]
	}
	return buf
}

func releaseAuthorityReadScratch(buf *[]byte) {
	if buf == nil {
		return
	}
	if cap(*buf) > maxAuthorityReadScratchBytes {
		*buf = nil
	} else {
		*buf = (*buf)[:0]
	}
	authorityReadScratchPool.Put(buf)
}

// DataReadSource is separate from the privileged backup snapshot source.
// Implementations check live intents and capture an immutable publication at
// the supplied quorum floor into reusable caller-owned storage.
type DataReadSource interface {
	DataReadCutInto([]replication.RelationID, uint64, *replicatedstate.DataReadCut) error
}

// CommittedDataReadSource is an optional extension of DataReadSource that reads
// committed rows although transactions hold intents.
type CommittedDataReadSource interface {
	CommittedReadCutInto(replicatedstate.CommittedRead, uint64, *replicatedstate.DataReadCut) error
}

// capture pins source's cut at minimumApplied under the request's intent rule.
func (request *LinearizableDataReadRequest) capture(source DataReadSource, minimumApplied uint64, dst *replicatedstate.DataReadCut) error {
	if request.Committed == nil {
		return captureDataRead(source, request.Relations, minimumApplied, request.ChecksIntents, dst)
	}
	committed, ok := source.(CommittedDataReadSource)
	if !ok || request.Relations != nil {
		return ErrInvalidOwner
	}
	return committed.CommittedReadCutInto(*request.Committed, minimumApplied, dst)
}

// UncheckedDataReadSource is an optional extension of DataReadSource that can
// pin a cut with unresolved intents for a reader that checks its own ranges.
type UncheckedDataReadSource interface {
	UncheckedDataReadCutInto([]replication.RelationID, uint64, *replicatedstate.DataReadCut) error
}

func captureDataRead(
	source DataReadSource, relations []replication.RelationID, minimumApplied uint64,
	checksIntents bool, dst *replicatedstate.DataReadCut,
) error {
	if checksIntents {
		if unchecked, ok := source.(UncheckedDataReadSource); ok {
			return unchecked.UncheckedDataReadCutInto(relations, minimumApplied, dst)
		}
	}
	return source.DataReadCutInto(relations, minimumApplied, dst)
}

// AsOfDataReadSource is an optional extension of DataReadSource that can pin
// a timestamped historical cut using the replica's before-image window.
type AsOfDataReadSource interface {
	DataReadSource
	AsOfFloor() (hlc.Timestamp, bool)
	DataReadCutAsOfInto([]replication.RelationID, hlc.Timestamp, uint64, *replicatedstate.AsOfReadCut) error
}

// ConcurrentReadAuthorization is the narrow authorization contract used by
// the warm ExecutionOwners point-read admission. Implementations must be
// immutable or internally atomic, pure, and nonblocking: the callback runs
// while the owning execution lane holds its lock. Legacy ProposalAuthorization
// remains serialized and is used whenever this contract is unavailable.
type ConcurrentReadAuthorization func(ServingState) bool

type LinearizableDataReadRequest struct {
	Fence      ServingFence
	Capability serviceauthz.Capability
	Relations  []replication.RelationID
	// Committed selects CommittedRead's intent rule. Nil refuses the read while
	// any intent is active. It requires nil Relations.
	Committed *replicatedstate.CommittedRead
	// Authorize runs on the serialized owner cut immediately before the read
	// is admitted, matching point reads and proposal admission.
	Authorize ProposalAuthorization
	// ConcurrentAuthorize is an optional pure, nonblocking authorization check
	// for the ExecutionOwners warm direct-admission path, matching
	// LinearizablePointReadRequest.
	ConcurrentAuthorize ConcurrentReadAuthorization
	// ChecksIntents promises that the caller passes every key range it reads
	// to the cut's CheckIntents. Without it, any unresolved intent of the
	// group refuses the read.
	ChecksIntents bool
}

// LinearizableDataReadCut pins both the storage cut and the serving generation.
// It is single-consumer, must not be copied, and can be reused after Close.
type LinearizableDataReadCut struct {
	source     DataReadSource
	data       replicatedstate.DataReadCut
	asOf       replicatedstate.AsOfReadCut
	isAsOf     bool
	state      ServingState
	generation *ownerGeneration
	owner      *Owner
	// parked reports that Park returned the cut's read admission slot.
	parked bool
}

// Park returns the cut's pending-read admission slot while keeping its
// snapshot and serving generation pinned. A cut held across requests, such
// as a paged cursor's, would otherwise occupy read admission and keep the
// owner batching reads as though they were concurrent. Close still releases
// everything else. Park is idempotent.
func (cut *LinearizableDataReadCut) Park() {
	if cut == nil || cut.owner == nil || cut.parked {
		return
	}
	cut.parked = true
	cut.owner.releasePendingRead(1)
}

// LinearizablePointReadRequest selects the narrow live point-read lane. It
// carries the same data-read capability and serving authorization as a data
// cut, but deliberately does not materialize any durable snapshots. The
// caller must still supply the exact relation/key to PointReadInto after the
// owner has installed the cut.
type LinearizablePointReadRequest struct {
	Fence      ServingFence
	Capability serviceauthz.Capability
	// Authorize runs on the serialized owner cut immediately before the read
	// is admitted, exactly as it does for LinearizableDataReadRequest.
	Authorize ProposalAuthorization
	// ConcurrentAuthorize is an optional pure, nonblocking authorization check
	// for the ExecutionOwners point-admission path. It is evaluated while the
	// owning execution lane holds its one lock, against the same detached
	// identity/status cut and authority token that will back this read. A
	// caller that cannot provide that concurrency contract must leave this nil;
	// Authorize then retains the serialized Owner path.
	ConcurrentAuthorize ConcurrentReadAuthorization
}

// LinearizablePointReadCut pins the authorized owner generation and live read
// source after either one leader ReadIndex or one currently valid read
// authority. It owns no durable snapshot. The cut is single-consumer and must
// be closed after the point result has been copied into the SQL source.
type LinearizablePointReadCut struct {
	source          ReadSource
	fence           ServingFence
	minimumApplied  uint64
	state           ServingState
	generation      *ownerGeneration
	owner           *Owner
	request         LinearizablePointReadRequest
	authorityToken  raftauthority.AuthorityToken
	authorityFast   bool
	authorityPermit *servingFencePermit
	released        atomic.Bool
}

// Source exposes the authenticated point source only while the cut is open.
// SQL uses the source identity to construct its catalog-bound detached point
// session; callers still obtain row bytes only through PointReadInto.
func (cut *LinearizablePointReadCut) Source() ReadSource {
	if cut == nil || cut.owner == nil || cut.released.Load() {
		return nil
	}
	return cut.source
}

// State returns the serialized serving state that admitted this cut. It is
// valid only while the cut is open. Point SQL uses this identity after the
// read admission to bind Distribution and Shard names to the actual owner;
// those names cannot be inferred from the caller's requested fence.
func (cut *LinearizablePointReadCut) State() ServingState {
	if cut == nil || cut.owner == nil || cut.released.Load() {
		return ServingState{}
	}
	return cut.state
}

// PointReadInto reads one exact point against the cut's quorum-applied floor.
// The source performs its live intent, ownership, and publication checks; the
// cut verifies the returned fence against the serving identity that authorized
// the request. Authority-backed cuts perform a serialized final authority
// validation before returning bytes. A failed validation discards the cut and
// retries once through the original ReadIndex path.
func (cut *LinearizablePointReadCut) PointReadInto(
	ctx context.Context,
	relation replication.RelationID,
	key []byte,
	maxValueBytes int,
	dst []byte,
) (replicatedstate.PointReadResult, error) {
	return cut.PointReadAdmittedInto(ctx, relation, key, maxValueBytes, dst, nil)
}

// PointReadAdmittedInto is PointReadInto with the source's exact value
// admission: the located value's length is offered to admission before it is
// copied, on every attempt. A refusal returns
// replicatedstate.ErrPointReadNotAdmitted with nothing copied.
func (cut *LinearizablePointReadCut) PointReadAdmittedInto(
	ctx context.Context,
	relation replication.RelationID,
	key []byte,
	maxValueBytes int,
	dst []byte,
	admission replicatedstate.PointReadAdmission,
) (replicatedstate.PointReadResult, error) {
	if cut == nil || cut.owner == nil || cut.source == nil || cut.released.Load() || ctx == nil ||
		relation == 0 || len(key) == 0 || len(key) > replication.MaxMutationKeyBytes ||
		maxValueBytes <= 0 || maxValueBytes > replication.MaxMutationValueBytes ||
		cut.minimumApplied == 0 {
		return replicatedstate.PointReadResult{}, ErrServingFence
	}
	if err := context.Cause(ctx); err != nil {
		return replicatedstate.PointReadResult{}, err
	}
	var scratchPtr *[]byte
	defer func() {
		if scratchPtr != nil {
			releaseAuthorityReadScratch(scratchPtr)
		}
	}()
	for attempt := 0; attempt < 2; attempt++ {
		if scratchPtr != nil {
			releaseAuthorityReadScratch(scratchPtr)
			scratchPtr = nil
		}
		readDst := dst
		if cut.authorityFast {
			// Do not let a source write caller-owned bytes before the final
			// serialized authority check. When the caller supplied dst, stage
			// the read into a bounded pooled scratch buffer so the hot path
			// avoids per-read heap allocations while keeping dst untouched if
			// authority validation fails.
			if dst != nil {
				scratchPtr = acquireAuthorityReadScratch(cap(dst))
				readDst = (*scratchPtr)[:0]
			} else {
				readDst = nil
			}
		}
		value, err := cut.source.PointReadAdmittedInto(
			relation, key, cut.minimumApplied, maxValueBytes, readDst, admission,
		)
		if err != nil {
			if attempt == 0 && cut.authorityFast && readAuthoritySourceFallback(err, false) {
				if retryErr := cut.retryReadIndex(ctx); retryErr != nil {
					return replicatedstate.PointReadResult{}, retryErr
				}
				continue
			}
			return replicatedstate.PointReadResult{}, err
		}
		if err := context.Cause(ctx); err != nil {
			return replicatedstate.PointReadResult{}, err
		}
		fenceOK := pointReadFenceMatches(value.Fence, cut.fence) &&
			value.Fence.Applied >= cut.minimumApplied && len(value.Value) <= maxValueBytes
		if !fenceOK {
			if attempt == 0 && cut.authorityFast && readAuthoritySourceFallback(nil, false) {
				if retryErr := cut.retryReadIndex(ctx); retryErr != nil {
					return replicatedstate.PointReadResult{}, retryErr
				}
				continue
			}
			return replicatedstate.PointReadResult{}, ErrServingFence
		}
		if cut.authorityFast {
			if validationErr := cut.owner.validateReadAuthority(
				ctx, cut.request.Fence, cut.generation, cut.authorityPermit, cut.authorityToken,
			); validationErr != nil {
				retry := attempt == 0 && readAuthorityFallback(validationErr)
				cut.owner.recordAuthorityValidation(cut.request.Fence.Group, validationErr, retry)
				if retry {
					if retryErr := cut.retryReadIndex(ctx); retryErr != nil {
						return replicatedstate.PointReadResult{}, retryErr
					}
					continue
				}
				return replicatedstate.PointReadResult{}, validationErr
			}
			cut.owner.recordAuthorityHit(cut.request.Fence.Group)
			if dst != nil {
				value.Value = append(dst[:0], value.Value...)
			}
		}
		return value, nil
	}
	return replicatedstate.PointReadResult{}, ErrServingFence
}

func (cut *LinearizablePointReadCut) retryReadIndex(ctx context.Context) error {
	if cut == nil || cut.owner == nil {
		return ErrInvalidOwner
	}
	owner, request := cut.owner, cut.request
	if err := cut.Close(); err != nil {
		return err
	}
	return owner.readLinearizablePointInto(ctx, request, cut, true)
}

// Close releases the serving-generation and pending-read leases. It is safe
// to call more than once after the first close.
func (cut *LinearizablePointReadCut) Close() error {
	if cut == nil || !cut.released.CompareAndSwap(false, true) {
		return nil
	}
	generation, owner := cut.generation, cut.owner
	cut.generation, cut.owner = nil, nil
	cut.source = nil
	cut.fence = ServingFence{}
	cut.minimumApplied = 0
	cut.state = ServingState{}
	cut.request = LinearizablePointReadRequest{}
	cut.authorityToken = raftauthority.AuthorityToken{}
	cut.authorityFast = false
	cut.authorityPermit = nil
	if generation != nil {
		generation.release()
	}
	if owner != nil {
		owner.releasePendingRead(1)
	}
	return nil
}

// Source borrows the exact generation's data source for shard-local SQL
// execution. It is valid only while this cut retains its generation lease.
func (cut *LinearizableDataReadCut) Source() DataReadSource {
	if cut == nil || cut.owner == nil {
		return nil
	}
	return cut.source
}

// Data borrows the admitted cut. Its physical rows still require the ownership
// filtering documented by DataReadCut; this is not a backup/export capability.
func (cut *LinearizableDataReadCut) Data() *replicatedstate.DataReadCut {
	if cut == nil || cut.owner == nil || cut.isAsOf {
		return nil
	}
	return &cut.data
}

// IsAsOf reports whether this cut holds a timestamped historical snapshot.
func (cut *LinearizableDataReadCut) IsAsOf() bool {
	return cut != nil && cut.owner != nil && cut.isAsOf
}

// AsOf borrows the admitted timestamped historical cut when IsAsOf() is true.
func (cut *LinearizableDataReadCut) AsOf() *replicatedstate.AsOfReadCut {
	if cut == nil || cut.owner == nil || !cut.isAsOf {
		return nil
	}
	return &cut.asOf
}

// State returns the serving state that admitted this cut. It is valid only
// while the cut is open, matching LinearizablePointReadCut.State.
func (cut *LinearizableDataReadCut) State() ServingState {
	if cut == nil || cut.owner == nil {
		return ServingState{}
	}
	return cut.state
}

func (cut *LinearizableDataReadCut) Close() error {
	if cut == nil || cut.owner == nil {
		return nil
	}
	var err error
	if cut.isAsOf {
		err = cut.asOf.Close()
		cut.isAsOf = false
	} else {
		err = cut.data.Close()
	}
	cut.generation.release()
	if !cut.parked {
		cut.owner.releasePendingRead(1)
	}
	cut.generation, cut.owner, cut.parked = nil, nil, false
	cut.source = nil
	cut.state = ServingState{}
	return err
}

// ReadLinearizableDataInto acquires a leader read cut (using a currently valid
// read authority with post-snapshot validation, or falling back to a leader
// ReadIndex), waits for apply, and pins the exact serving generation until the
// caller closes dst. Network boundaries must authenticate and authorize the
// request before calling this method; only the dedicated data-read capability
// is accepted here.
func (owner *Owner) ReadLinearizableDataInto(
	ctx context.Context, request LinearizableDataReadRequest, dst *LinearizableDataReadCut,
) error {
	return owner.readLinearizableDataInto(ctx, request, dst, false)
}

func (owner *Owner) readLinearizableDataInto(
	ctx context.Context,
	request LinearizableDataReadRequest,
	dst *LinearizableDataReadCut,
	forceReadIndex bool,
) error {
	var err error
	request, err = normalizeDataReadRequest(request)
	if err != nil {
		return err
	}
	if owner == nil || ctx == nil || dst == nil || request.Capability != serviceauthz.CapabilityDataRead ||
		request.Relations != nil && len(request.Relations) == 0 || len(request.Relations) > replication.MaxRelationsPerBundle {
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
	for attempt := 0; attempt < 2; attempt++ {
		force := forceReadIndex || attempt > 0
		delivery := owner.acquireReadDelivery()
		reply, err := owner.enqueueRead(ctx, ownerRequest{
			kind: requestReadLinear, group: request.Fence.Group, reply: delivery.reply,
			read: readRequest{
				fence: request.Fence, delivery: delivery, authorize: request.Authorize,
				authorityEligible: !force, forceReadIndex: force, authorityFallback: force,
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
		if err := request.capture(source, reply.read.minimumApplied, &dst.data); err != nil {
			reply.read.generation.release()
			if attempt == 0 && reply.read.authorityFast && readAuthoritySourceFallback(err, false) {
				continue
			}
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
			if closeErr == nil && attempt == 0 && reply.read.authorityFast && readAuthoritySourceFallback(nil, false) {
				continue
			}
			return errors.Join(ErrServingFence, closeErr)
		}
		if reply.read.authorityFast {
			if validationErr := owner.validateReadAuthority(
				ctx, request.Fence, reply.read.generation, reply.read.authorityPermit, reply.read.authorityToken,
			); validationErr != nil {
				retry := attempt == 0 && readAuthorityFallback(validationErr)
				owner.recordAuthorityValidation(request.Fence.Group, validationErr, retry)
				closeErr := dst.data.Close()
				reply.read.generation.release()
				if retry && closeErr == nil {
					continue
				}
				return errors.Join(validationErr, closeErr)
			}
			owner.recordAuthorityHit(request.Fence.Group)
		}
		dst.generation, dst.owner = reply.read.generation, owner
		dst.source = source
		dst.state = reply.read.state
		admitted = true
		return nil
	}
	return ErrServingFence
}

// ReadLinearizablePointInto acquires the same serving authorization, applied
// floor, and generation lease as ReadLinearizableDataInto while leaving the
// point result materialization to the caller. When a current read authority is
// available, PointReadInto performs the serialized final validation and can
// retry this cut through ReadIndex if the authority expires.
func (owner *Owner) ReadLinearizablePointInto(
	ctx context.Context,
	request LinearizablePointReadRequest,
	dst *LinearizablePointReadCut,
) error {
	return owner.readLinearizablePointInto(ctx, request, dst, false)
}

func (owner *Owner) readLinearizablePointInto(
	ctx context.Context,
	request LinearizablePointReadRequest,
	dst *LinearizablePointReadCut,
	forceReadIndex bool,
) error {
	var err error
	request, err = normalizePointReadRequest(request)
	if err != nil {
		return err
	}
	if owner == nil || ctx == nil || dst == nil ||
		request.Capability != serviceauthz.CapabilityDataRead {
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
		kind: requestReadLinear, group: request.Fence.Group, reply: delivery.reply,
		read: readRequest{
			fence: request.Fence, delivery: delivery, authorize: request.Authorize,
			authorityEligible: !forceReadIndex, forceReadIndex: forceReadIndex,
			authorityFallback: forceReadIndex,
		},
	}, delivery)
	if err != nil {
		return err
	}
	defer func() {
		if !admitted {
			reply.read.generation.release()
		}
	}()
	source := reply.read.source
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if reply.read.minimumApplied == 0 {
		return ErrServingFence
	}
	dst.source = source
	dst.fence = request.Fence
	dst.minimumApplied = reply.read.minimumApplied
	dst.state = reply.read.state
	dst.generation, dst.owner = reply.read.generation, owner
	dst.request = request
	dst.authorityToken = reply.read.authorityToken
	dst.authorityFast = reply.read.authorityFast
	dst.authorityPermit = reply.read.authorityPermit
	dst.released.Store(false)
	admitted = true
	return nil
}

func (owners *ExecutionOwners) ReadLinearizableDataInto(
	ctx context.Context, request LinearizableDataReadRequest, dst *LinearizableDataReadCut,
) error {
	if request.Authorize != nil && request.ConcurrentAuthorize != nil {
		return ErrInvalidOwner
	}
	route, err := owners.ownerRoute(request.Fence.Group)
	if err != nil {
		return err
	}
	if route.point != nil {
		if attempted, directErr := route.owner.tryReadLinearizableDataInto(
			ctx, request, dst, route.point,
		); attempted {
			return directErr
		}
	}
	return route.owner.ReadLinearizableDataInto(ctx, request, dst)
}

func (owners *ExecutionOwners) ReadLinearizablePointInto(
	ctx context.Context, request LinearizablePointReadRequest, dst *LinearizablePointReadCut,
) error {
	if request.Authorize != nil && request.ConcurrentAuthorize != nil {
		return ErrInvalidOwner
	}
	route, err := owners.ownerRoute(request.Fence.Group)
	if err != nil {
		return err
	}
	if route.point != nil {
		if attempted, directErr := route.owner.tryReadLinearizablePointInto(
			ctx, request, dst, route.point,
		); attempted {
			return directErr
		}
	}
	return route.owner.ReadLinearizablePointInto(ctx, request, dst)
}
