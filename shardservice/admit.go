package shardservice

import (
	"encoding/binary"
	"errors"
	"strconv"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/hlc"
)

// ErrUnsupportedReadPolicy reports a consistency policy the shard cannot honor
// (for example an unknown ReadPolicy enum value or a stale write).
var ErrUnsupportedReadPolicy = errors.New("shardservice: unsupported read policy")

// ErrReadCutNotClosed reports a ReadStale (closed-timestamp follower read)
// whose requested HLC ReadCut exceeds this replica's closed-timestamp watermark,
// or for which no closed timestamp has been established yet.
var ErrReadCutNotClosed = errors.New("shardservice: read cut exceeds closed timestamp")

var errReadCutNotClosedAdmission = &AdmissionError{
	Kind:     ErrorReadCutNotClosed,
	Message:  ErrReadCutNotClosed.Error(),
	sentinel: ErrReadCutNotClosed,
}

var errUnsupportedReadPolicyAdmission = &AdmissionError{
	Kind:     ErrorUnsupportedReadPolicy,
	Message:  ErrUnsupportedReadPolicy.Error(),
	sentinel: ErrUnsupportedReadPolicy,
}

// Position admission sentinels. These failures are deliberately distinct from
// routing-version and ownership-epoch refusals: a gateway must not refresh or
// retry them as stale topology.
var (
	// ErrPositionUnsupported reports that no replicated apply log exists from
	// which the shard can prove a requested minimum.
	ErrPositionUnsupported = errors.New("shardservice: logical positions are not supported")
	// ErrPositionIdentity reports a minimum naming a different distribution or
	// shard. Its index is not comparable with this shard's log.
	ErrPositionIdentity = errors.New("shardservice: logical position identity mismatch")
	// ErrPositionNotReached reports a matching position above the serving
	// replica's applied index. The current non-replicated service never emits it.
	ErrPositionNotReached = errors.New("shardservice: logical position has not been reached")
)

// Static ownership admission: the pure gate a shard applies to every request
// before it parses or executes anything.
//
// The current service configures ownership statically. A shard owns exactly one
// (distribution, shard) identity at one ownership epoch and one routing version.
// Admit compares an incoming request's coordinates against that configuration
// and returns a typed refusal, or nil to admit. It performs no I/O and executes
// no SQL.

// Ownership is a shard's statically configured startup identity. No online
// movement path advances it.
type Ownership struct {
	Distribution         distribution.DistributionName
	Shard                distribution.ShardID
	AllocationGeneration distribution.ShardAllocationGeneration
	Epoch                distribution.OwnershipEpoch
	RoutingVersion       distribution.RoutingVersion
}

// AdmissionError is the typed refusal Admit returns. Kind selects the wire
// error frame the shard sends back, and Unwrap exposes the distribution
// sentinel so callers can match with errors.Is.
type AdmissionError struct {
	Kind     ErrorKind
	Message  string
	sentinel error
}

func (e *AdmissionError) Error() string { return e.Message }

func (e *AdmissionError) Unwrap() error { return e.sentinel }

// Response builds the typed error ShardResponse for this refusal.
func (e *AdmissionError) Response() *ShardResponse {
	return NewErrorResponse(e.Kind, e.Message)
}

// Admit checks req against the configured ownership and returns a typed
// AdmissionError, or nil if the request may be served.
//
// The checks run outermost identity first: this process must own the named
// (distribution, shard) at all, then both sides must agree on the manifest
// generation, then the caller's fencing epoch must match the current writer
// authority. That ordering yields the most actionable error first — refresh the
// catalog before reconciling the finer fencing epoch.
//
//   - wrong distribution or shard  -> ErrorNotOwner       (ErrNotShardOwner)
//   - stale shard allocation       -> ErrorShardAllocation (ErrShardAllocation)
//   - stale routing version        -> ErrorRoutingVersion (ErrRoutingVersion)
//   - mismatched ownership epoch    -> ErrorOwnershipEpoch (ErrOwnershipEpoch)
//   - malformed minimum position    -> ErrorMalformedRequest
//   - mismatched position identity  -> ErrorPositionIdentity
//   - any matching minimum position -> ErrorPositionUnsupported
//   - session read without minimum  -> ErrorPositionUnsupported
//   - unsupported stale read        -> ErrorUnsupportedReadPolicy
func (o Ownership) Admit(req *ShardRequest) error {
	if req == nil {
		return &AdmissionError{
			Kind:     ErrorMalformedRequest,
			Message:  "shardservice: nil request",
			sentinel: nil,
		}
	}
	if o.Distribution == "" || o.Shard == "" || o.AllocationGeneration == 0 {
		return &AdmissionError{
			Kind:     ErrorNotOwner,
			Message:  "shardservice: ownership is not configured",
			sentinel: distribution.ErrNotShardOwner,
		}
	}
	if req.Distribution != o.Distribution {
		return &AdmissionError{
			Kind: ErrorNotOwner,
			Message: "shardservice: not owner: request distribution " + strconv.Quote(string(req.Distribution)) +
				", this shard serves " + strconv.Quote(string(o.Distribution)),
			sentinel: distribution.ErrNotShardOwner,
		}
	}
	if req.Shard != o.Shard {
		return &AdmissionError{
			Kind: ErrorNotOwner,
			Message: "shardservice: not owner: request shard " + strconv.Quote(string(req.Shard)) +
				", this shard serves " + strconv.Quote(string(o.Shard)),
			sentinel: distribution.ErrNotShardOwner,
		}
	}
	if req.AllocationGeneration != o.AllocationGeneration {
		return &AdmissionError{
			Kind: ErrorShardAllocation,
			Message: "shardservice: shard allocation generation mismatch: request " +
				strconv.FormatUint(uint64(req.AllocationGeneration), 10) +
				", configured " + strconv.FormatUint(uint64(o.AllocationGeneration), 10),
			sentinel: distribution.ErrShardAllocation,
		}
	}
	if req.RoutingVersion != o.RoutingVersion {
		return &AdmissionError{
			Kind: ErrorRoutingVersion,
			Message: "shardservice: routing version mismatch: request " +
				strconv.FormatUint(uint64(req.RoutingVersion), 10) +
				", configured " + strconv.FormatUint(uint64(o.RoutingVersion), 10),
			sentinel: distribution.ErrRoutingVersion,
		}
	}
	if req.OwnershipEpoch != o.Epoch {
		return &AdmissionError{
			Kind: ErrorOwnershipEpoch,
			Message: "shardservice: ownership epoch mismatch: request " +
				strconv.FormatUint(uint64(req.OwnershipEpoch), 10) +
				", configured " + strconv.FormatUint(uint64(o.Epoch), 10),
			sentinel: distribution.ErrOwnershipEpoch,
		}
	}
	if !req.HasMinPosition && !req.MinPosition.IsZero() {
		return &AdmissionError{
			Kind:     ErrorMalformedRequest,
			Message:  errNonCanonicalPosition.Error(),
			sentinel: errNonCanonicalPosition,
		}
	}
	if req.HasMinPosition {
		if err := req.MinPosition.Validate(); err != nil {
			return &AdmissionError{
				Kind:     ErrorMalformedRequest,
				Message:  err.Error(),
				sentinel: err,
			}
		}
		if req.MinPosition.Distribution != o.Distribution || req.MinPosition.Shard != o.Shard {
			return &AdmissionError{
				Kind: ErrorPositionIdentity,
				Message: "shardservice: logical position identity mismatch: request position names (" +
					strconv.Quote(string(req.MinPosition.Distribution)) + ", " +
					strconv.Quote(string(req.MinPosition.Shard)) + "), this shard serves (" +
					strconv.Quote(string(o.Distribution)) + ", " +
					strconv.Quote(string(o.Shard)) + ")",
				sentinel: ErrPositionIdentity,
			}
		}
		return &AdmissionError{
			Kind:     ErrorPositionUnsupported,
			Message:  "shardservice: minimum position cannot be proved without a replicated apply log",
			sentinel: ErrPositionUnsupported,
		}
	}
	if !req.ReadPolicy.valid() {
		return &AdmissionError{
			Kind:     ErrorUnsupportedReadPolicy,
			Message:  "shardservice: read policy " + req.ReadPolicy.String() + " is not supported",
			sentinel: ErrUnsupportedReadPolicy,
		}
	}
	if req.ReadPolicy == ReadStale && req.ExecutionMode == ExecutionReadWrite {
		return &AdmissionError{
			Kind:     ErrorUnsupportedReadPolicy,
			Message:  "shardservice: ReadStale is only valid for read-only requests",
			sentinel: ErrUnsupportedReadPolicy,
		}
	}
	if req.ReadPolicy == ReadFollower && req.ExecutionMode == ExecutionReadWrite {
		return &AdmissionError{
			Kind:     ErrorUnsupportedReadPolicy,
			Message:  "shardservice: ReadFollower is only valid for read-only requests",
			sentinel: ErrUnsupportedReadPolicy,
		}
	}
	return nil
}

// ClosedTimestampGroupID derives a deterministic, zero-allocation uint64
// key for a single-shard Server's Ownership coordinates in a shared
// hlc.ClosedTimestampTracker so distinct shards never collide on the same
// AllocationGeneration.
func (cfg Ownership) ClosedTimestampGroupID() uint64 {
	const (
		offset64 = uint64(14695981039346656037)
		prime64  = uint64(1099511628211)
	)
	h := offset64
	mixStr := func(s string) {
		for i := 0; i < len(s); i++ {
			h ^= uint64(s[i])
			h *= prime64
		}
		h ^= 0xff
		h *= prime64
	}
	mixStr(string(cfg.Distribution))
	mixStr(string(cfg.Shard))
	var gen [8]byte
	binary.BigEndian.PutUint64(gen[:], uint64(cfg.AllocationGeneration))
	for _, c := range gen {
		h ^= uint64(c)
		h *= prime64
	}
	if h == 0 {
		h = 1
	}
	return h
}

// admitFollowerReadCut validates a ReadStale request against tracker for
// groupID. On success it returns a zero-uncertainty ClosedReadCut
// (MaxTS == ReadTS) with zero heap allocations. If no closed timestamp is
// established or requested exceeds the closed timestamp, it fails closed with
// ErrorReadCutNotClosed (ErrReadCutNotClosed).
func admitFollowerReadCut(
	tracker *hlc.ClosedTimestampTracker,
	groupID uint64,
	requested hlc.Timestamp,
) (hlc.ReadCut, error) {
	if tracker == nil {
		return hlc.ReadCut{}, errReadCutNotClosedAdmission
	}
	closedTS := tracker.SafeFollowerReadTS(groupID)
	if closedTS.IsEmpty() {
		return hlc.ReadCut{}, errReadCutNotClosedAdmission
	}
	if requested.IsEmpty() {
		return hlc.NewClosedReadCut(closedTS), nil
	}
	if !requested.LessEq(closedTS) {
		return hlc.ReadCut{}, errReadCutNotClosedAdmission
	}
	return hlc.NewClosedReadCut(requested), nil
}

// admitSessionReadCut advances clock causally with requested (if non-empty) or
// mints a fresh local timestamp (if empty), guaranteeing the returned observed
// timestamp is >= requested and strictly monotonic.
func admitSessionReadCut(clock *hlc.Clock, requested hlc.Timestamp) (hlc.Timestamp, error) {
	if clock == nil {
		return hlc.Timestamp{}, errUnsupportedReadPolicyAdmission
	}
	if requested.IsEmpty() {
		return clock.Now(), nil
	}
	obs, err := clock.Update(requested)
	if err != nil {
		return hlc.Timestamp{}, &AdmissionError{
			Kind:     ErrorReadCutNotClosed,
			Message:  "shardservice: session read cut rejected: " + err.Error(),
			sentinel: err,
		}
	}
	return obs, nil
}
