package gateway

import (
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// Each refusal below stops a durable request drive without a terminal
// outcome. They are distinct from ErrDurableRequestConflict, which is kept for a
// retained identity, revision, or byte-CAS conflict, so a stalled request is
// named by its cause. The drive loop re-reads the request head after every one
// of them exactly as it does after an identity conflict.
var (
	// ErrDurableRequestLedgerNotFound is ledger result 15: a non-creation CAS
	// named a request row the ledger group does not hold.
	ErrDurableRequestLedgerNotFound = errors.New("gateway: durable request ledger row not found")
	// ErrDurableRequestDescriptorMismatch is a coordinator manifest whose
	// targets, resolved again, no longer seal to the recorded descriptor.
	ErrDurableRequestDescriptorMismatch = errors.New("gateway: durable request coordinator manifest descriptor mismatch")
	// ErrDurableRequestPayloadMismatch is a wave whose retained staged payload
	// differs from the command rebuilt for that ordinal.
	ErrDurableRequestPayloadMismatch = errors.New("gateway: durable request staged payload mismatch")
	// ErrDurableRequestRouteMismatch is a logical target that no longer
	// resolves to the route its recorded command names.
	ErrDurableRequestRouteMismatch = errors.New("gateway: durable request target route mismatch")
	// ErrDurableRequestParticipantRefused is a transaction command a
	// coordinator or target settled with a refusal (for example wrong shard).
	ErrDurableRequestParticipantRefused = errors.New("gateway: durable request participant refused the transaction command")
	// ErrDurableRequestPinSession is a failure to open the execution-pin
	// proposal session for the request's ledger home.
	ErrDurableRequestPinSession = errors.New("gateway: durable request execution-pin session unavailable")
	// ErrDurableRequestPinHeld is a live execution-pin lease owned by another
	// controller that is not yet recoverable.
	ErrDurableRequestPinHeld = errors.New("gateway: durable request execution pin held by another controller")
	// ErrDurableRequestPayloadOverReservation is a wave command larger than
	// the MaxActivePayloadBytes its request sealed at Begin. The bound is
	// derived from the same program that encodes the command, so this names
	// a builder/encoder divergence; the ledger would refuse the build anyway.
	ErrDurableRequestPayloadOverReservation = errors.New("gateway: durable request wave payload exceeds its sealed reservation")
)

// DurableRequestStallReason is the closed set of causes for which a durable
// request call returned without a terminal outcome. It is the reason label of
// vibedb_durable_request_stalls_total.
type DurableRequestStallReason uint8

const (
	DurableRequestStallNone DurableRequestStallReason = iota
	DurableRequestStallIdentityConflict
	DurableRequestStallLedgerCapacity
	DurableRequestStallLedgerNotFound
	DurableRequestStallLedgerWrongRange
	DurableRequestStallDescriptorMismatch
	DurableRequestStallPayloadMismatch
	DurableRequestStallRouteMismatch
	DurableRequestStallParticipantRefused
	DurableRequestStallPinSession
	DurableRequestStallPinHeld
	DurableRequestStallPayloadOverReservation
	DurableRequestStallReasonCount
)

var durableRequestStallLabels = [DurableRequestStallReasonCount]string{
	DurableRequestStallNone:                   "none",
	DurableRequestStallIdentityConflict:       "identity_conflict",
	DurableRequestStallLedgerCapacity:         "ledger_capacity",
	DurableRequestStallLedgerNotFound:         "ledger_not_found",
	DurableRequestStallLedgerWrongRange:       "ledger_wrong_range",
	DurableRequestStallDescriptorMismatch:     "descriptor_mismatch",
	DurableRequestStallPayloadMismatch:        "payload_mismatch",
	DurableRequestStallRouteMismatch:          "route_mismatch",
	DurableRequestStallParticipantRefused:     "participant_refused",
	DurableRequestStallPinSession:             "pin_session_unavailable",
	DurableRequestStallPinHeld:                "pin_held",
	DurableRequestStallPayloadOverReservation: "payload_over_reservation",
}

// durableRequestStallSentinels maps each reason to its sentinel. Codes 14 and
// 16 reuse the existing capacity and stale-home sentinels.
var durableRequestStallSentinels = [DurableRequestStallReasonCount]error{
	DurableRequestStallIdentityConflict:       ErrDurableRequestConflict,
	DurableRequestStallLedgerCapacity:         ErrDurableRequestCapacity,
	DurableRequestStallLedgerNotFound:         ErrDurableRequestLedgerNotFound,
	DurableRequestStallLedgerWrongRange:       ErrDurableRequestStaleHome,
	DurableRequestStallDescriptorMismatch:     ErrDurableRequestDescriptorMismatch,
	DurableRequestStallPayloadMismatch:        ErrDurableRequestPayloadMismatch,
	DurableRequestStallRouteMismatch:          ErrDurableRequestRouteMismatch,
	DurableRequestStallParticipantRefused:     ErrDurableRequestParticipantRefused,
	DurableRequestStallPinSession:             ErrDurableRequestPinSession,
	DurableRequestStallPinHeld:                ErrDurableRequestPinHeld,
	DurableRequestStallPayloadOverReservation: ErrDurableRequestPayloadOverReservation,
}

func (reason DurableRequestStallReason) String() string {
	if reason >= DurableRequestStallReasonCount {
		return "invalid"
	}
	return durableRequestStallLabels[reason]
}

// Sentinel returns the error a stall of this reason wraps, or nil for none.
func (reason DurableRequestStallReason) Sentinel() error {
	if reason >= DurableRequestStallReasonCount {
		return nil
	}
	return durableRequestStallSentinels[reason]
}

// DeterministicPreCommit reports whether reason is a deterministic pre-commit
// stall that cannot progress by retrying the same sealed program and is
// eligible for abort-release and ledger reclamation once the coordinator is
// verified not to have committed.
func (reason DurableRequestStallReason) DeterministicPreCommit() bool {
	switch reason {
	case DurableRequestStallRouteMismatch,
		DurableRequestStallDescriptorMismatch,
		DurableRequestStallPayloadMismatch,
		DurableRequestStallParticipantRefused:
		return true
	default:
		return false
	}
}

// ClassifyDurableRequestStall names the stall reason an error carries. A
// specific refusal takes precedence over an identity conflict joined beside
// it; an error that carries none is DurableRequestStallNone.
func ClassifyDurableRequestStall(err error) DurableRequestStallReason {
	if err == nil {
		return DurableRequestStallNone
	}
	for reason := DurableRequestStallIdentityConflict + 1; reason < DurableRequestStallReasonCount; reason++ {
		if errors.Is(err, durableRequestStallSentinels[reason]) {
			return reason
		}
	}
	if errors.Is(err, ErrDurableRequestConflict) {
		return DurableRequestStallIdentityConflict
	}
	return DurableRequestStallNone
}

// durableRequestStalled reports whether the drive loop must re-read the
// request head after err: an identity conflict or any classified stall.
func durableRequestStalled(err error) bool {
	return ClassifyDurableRequestStall(err) != DurableRequestStallNone
}

// durableRequestLedgerRefusal turns one non-applied request-ledger result code
// into its class. Code 13 and any code outside the ledger grammar remain an
// identity conflict.
func durableRequestLedgerRefusal(code uint32) error {
	switch code {
	case replicatedstate.ResultRequestLedgerCapacity:
		return ErrDurableRequestCapacity
	case replicatedstate.ResultRequestLedgerNotFound:
		return ErrDurableRequestLedgerNotFound
	case replicatedstate.ResultRequestLedgerWrongRange:
		return ErrDurableRequestStaleHome
	default:
		return ErrDurableRequestConflict
	}
}

// durableRequestParticipantRefusal is the default branch of a transaction
// command settlement. It keeps ErrReplicatedTransaction in the chain.
func durableRequestParticipantRefusal(code uint32) error {
	return fmt.Errorf("%w: %w: settlement code %d",
		ErrReplicatedTransaction, ErrDurableRequestParticipantRefused, code)
}

// DurableRequestStallSnapshot is a copy of the stall counters indexed by
// DurableRequestStallReason. Index DurableRequestStallNone is always zero.
type DurableRequestStallSnapshot [DurableRequestStallReasonCount]uint64

type durableRequestStallCounters [DurableRequestStallReasonCount]atomic.Uint64

// observe counts one stalled call. It only runs on an error return.
func (counters *durableRequestStallCounters) observe(err error) {
	if reason := ClassifyDurableRequestStall(err); reason != DurableRequestStallNone {
		counters[reason].Add(1)
	}
}

func (counters *durableRequestStallCounters) snapshot() DurableRequestStallSnapshot {
	var snapshot DurableRequestStallSnapshot
	for reason := range snapshot {
		snapshot[reason] = counters[reason].Load()
	}
	return snapshot
}
