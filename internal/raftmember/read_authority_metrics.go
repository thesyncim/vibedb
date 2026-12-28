package raftmember

import (
	"errors"
	"time"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmodel"
)

// ReadAuthorityRoundMetrics is a detached protocol counter cut. Started is
// incremented only after a new holder request has been admitted, so it measures
// actual quorum rounds rather than per-read Ensure calls. RequestsCreated is
// incremented when each remote request is appended to the bounded outbound
// queue; it does not claim that transport sent the request. GrantsAccepted
// includes the local self-grant and each distinct accepted remote grant; replayed
// or duplicate grants are excluded.
type ReadAuthorityRoundMetrics struct {
	RoundsStarted   uint64
	RequestsCreated uint64
	GrantsAccepted  uint64
}

// ReadAuthorityGateInputCount and the input indexes below are the fixed
// serialized election edges instrumented by the authority gate. Keeping the
// indexes explicit makes the diagnostic shape stable across process boots and
// avoids maps or labels on the election hot path.
const (
	ReadAuthorityGateMessage = iota
	ReadAuthorityGateTick
	ReadAuthorityGateCampaign
	ReadAuthorityGateTransfer
)

const ReadAuthorityGateInputCount = ReadAuthorityGateTransfer + 1

// ReadAuthorityGateReason indexes ReadAuthorityGateMetrics.BlockedByReason.
const (
	ReadAuthorityGateQuarantine = iota
	ReadAuthorityGateLivePromise
	ReadAuthorityGateClockFault
)

const ReadAuthorityGateReasonCount = ReadAuthorityGateClockFault + 1

// ReadAuthorityGateBlockTime retains timestamps only for blocked edges whose
// gate invocation obtained a current, accepted elapsed-clock sample. A clock
// fault is still counted, but it cannot borrow the last good sample as its
// event time.
type ReadAuthorityGateBlockTime struct {
	First     time.Duration
	Last      time.Duration
	Available bool
}

// ReadAuthorityGateMetrics is a bounded detached cut of actual election-gate
// edges. BlockedByReason is indexed by fixed input and reason; BlockedTime has
// matching indexes and is populated only when that edge obtained a fresh
// accepted sample. Allowed is kept separate because a leader tick may be
// allowed while a live promise still protects the group. All local timestamps
// use the checked elapsed clock of this Runtime's boot incarnation.
type ReadAuthorityGateMetrics struct {
	BlockedByReason            [ReadAuthorityGateInputCount][ReadAuthorityGateReasonCount]uint64
	BlockedTime                [ReadAuthorityGateInputCount][ReadAuthorityGateReasonCount]ReadAuthorityGateBlockTime
	Allowed                    [ReadAuthorityGateInputCount]uint64
	AllowedWhileLivePromise    [ReadAuthorityGateInputCount]uint64
	FirstQuarantineExpiredAt   time.Duration
	QuarantineExpiredAvailable bool
}

// ReadAuthorityEvidenceStatus identifies whether a per-group evidence cut is
// usable. Disabled and unavailable are explicit states so a missing record is
// never interpreted as proof that no authority existed.
type ReadAuthorityEvidenceStatus uint8

const (
	ReadAuthorityEvidenceUnavailable ReadAuthorityEvidenceStatus = iota
	ReadAuthorityEvidenceDisabled
	ReadAuthorityEvidenceConfigured
)

// ReadAuthorityEvidenceError is a bounded reason for an unavailable current
// observation. It deliberately avoids retaining arbitrary resolver or clock
// error text in the diagnostic record.
type ReadAuthorityEvidenceError uint8

const (
	ReadAuthorityEvidenceErrorNone ReadAuthorityEvidenceError = iota
	ReadAuthorityEvidenceErrorUnavailable
	ReadAuthorityEvidenceErrorLeaderIncarnation
	ReadAuthorityEvidenceErrorConfiguration
	ReadAuthorityEvidenceErrorClockFault
)

// ReadAuthorityHolderEvidence describes the one valid serving token, if the
// current checked-clock sample and exact observation validate one. Request and
// accepted voters are copied from the bounded round, so this record remains
// detached from owner state.
type ReadAuthorityHolderEvidence struct {
	Available      bool
	Request        raftauthority.AuthorityRequest
	ExpiresAt      time.Duration
	AcceptedVoters []uint64
}

// ReadAuthorityEvidence is one detached per-group authority proof. It is read
// only through Runtime owner serialization and then copied by Host and
// ExecutionLanes. No field is populated by starting, renewing, invalidating,
// or otherwise changing an authority round or PromiseBook.
type ReadAuthorityEvidence struct {
	Identity             RuntimeIdentity
	Status               ReadAuthorityEvidenceStatus
	PolicyVersion        uint32
	PolicyDigest         [32]byte
	Clock                raftauthority.CheckedClockEvidence
	Observation          raftauthority.AuthorityObservation
	ObservationAvailable bool
	ObservationError     ReadAuthorityEvidenceError
	Promise              raftauthority.PromiseBookEvidence
	PromiseKnown         bool
	PromiseActive        bool
	QuarantineKnown      bool
	QuarantineActive     bool
	Holder               ReadAuthorityHolderEvidence
	Gate                 ReadAuthorityGateMetrics
}

// ReadAuthorityRoundMetrics returns the actual protocol-round counters for
// this Runtime. It has no side effects and never enters the Owner or transport.
func (runtime *Runtime) ReadAuthorityRoundMetrics() ReadAuthorityRoundMetrics {
	if runtime == nil || runtime.authority == nil {
		return ReadAuthorityRoundMetrics{}
	}
	state := runtime.authority
	return ReadAuthorityRoundMetrics{
		RoundsStarted:   state.roundsStarted.Load(),
		RequestsCreated: state.requestsCreated.Load(),
		GrantsAccepted:  state.grantsAccepted.Load(),
	}
}

func authorityGateInputIndex(input raftmodel.ElectionInput) (int, bool) {
	index := int(input) - 1
	return index, index >= 0 && index < ReadAuthorityGateInputCount
}

func authorityGateErrorIsClockFault(err error) bool {
	return errors.Is(err, raftauthority.ErrClockUnavailable) ||
		errors.Is(err, raftauthority.ErrClockFault) ||
		errors.Is(err, raftauthority.ErrClockRollback)
}

func (state *runtimeAuthority) recordGateBlocked(
	input raftmodel.ElectionInput,
	reason int,
	sample time.Duration,
	timestampAvailable bool,
) {
	if state == nil || reason < 0 || reason >= ReadAuthorityGateReasonCount {
		return
	}
	index, ok := authorityGateInputIndex(input)
	if !ok {
		return
	}
	state.gate.BlockedByReason[index][reason]++
	if !timestampAvailable || sample < 0 {
		return
	}
	blocked := &state.gate.BlockedTime[index][reason]
	if !blocked.Available {
		blocked.First = sample
		blocked.Available = true
	}
	blocked.Last = sample
}

func (state *runtimeAuthority) recordGateAllowed(input raftmodel.ElectionInput, livePromise bool) {
	if state == nil {
		return
	}
	index, ok := authorityGateInputIndex(input)
	if !ok {
		return
	}
	state.gate.Allowed[index]++
	if livePromise {
		state.gate.AllowedWhileLivePromise[index]++
	}
}

func (state *runtimeAuthority) observeQuarantineExpired() {
	if state == nil || state.promise == nil || state.gate.QuarantineExpiredAvailable {
		return
	}
	if !state.promise.Evidence().QuarantineConfigured {
		return
	}
	clock := state.clock.Evidence()
	if !clock.Initialized || clock.Faulted {
		return
	}
	state.gate.FirstQuarantineExpiredAt = clock.Sample
	state.gate.QuarantineExpiredAvailable = true
}

// ReadAuthorityEvidence returns the detached per-group authority proof used by
// diagnostics. It takes one fresh checked-clock sample to classify the current
// holder and promise state, but never enters a round, clears an expired round,
// renews a promise, or invalidates any state. Callers outside Runtime's
// serialized owner must use Host/ExecutionLanes, which take the lane lock
// before invoking it.
func (runtime *Runtime) ReadAuthorityEvidence() ReadAuthorityEvidence {
	result := ReadAuthorityEvidence{}
	if runtime == nil {
		return result
	}
	result.Identity = runtime.Identity()
	state := runtime.authority
	if state == nil {
		if runtime.state.isStoppingOrClosed() || runtime.node == nil || runtime.stableStore() == nil ||
			runtime.apply == nil || runtime.database == nil || runtime.failure != nil ||
			runtime.node.Phase() == raftmodel.PhaseFailed {
			result.Status = ReadAuthorityEvidenceUnavailable
			return result
		}
		result.Status = ReadAuthorityEvidenceDisabled
		return result
	}
	if state.disabled {
		result.Status = ReadAuthorityEvidenceDisabled
	} else {
		result.Status = ReadAuthorityEvidenceConfigured
	}
	result.PolicyVersion = state.policy.PolicyVersion
	result.PolicyDigest = state.policy.PolicyDigest()
	if state.promise != nil {
		result.Promise = state.promise.Evidence()
	}
	var now time.Duration
	var clockErr error
	if state.clock != nil {
		now, clockErr = state.clock.Now()
		result.Clock = state.clock.Evidence()
	} else {
		clockErr = raftauthority.ErrClockUnavailable
		result.Clock.Faulted = true
	}
	clockUsable := clockErr == nil && now >= 0
	if clockUsable {
		result.PromiseKnown = result.Promise.HasRecord
		if result.PromiseKnown {
			result.PromiseActive = now < result.Promise.PromiseUntil
		}
		result.QuarantineKnown = result.Promise.QuarantineConfigured
		if result.QuarantineKnown {
			result.QuarantineActive = result.Promise.QuarantineError ||
				(result.Promise.QuarantineUntil != 0 && now < result.Promise.QuarantineUntil)
		}
	}
	servingUsable := !runtime.state.isStoppingOrClosed() && runtime.node != nil &&
		runtime.stableStore() != nil && runtime.apply != nil && runtime.database != nil &&
		runtime.failure == nil && runtime.node.Phase() != raftmodel.PhaseFailed
	var observation raftauthority.AuthorityObservation
	if servingUsable {
		var observationErr error
		observation, observationErr = runtime.readAuthorityObservation(false)
		result.Observation = observation
		if observationErr == nil {
			result.ObservationAvailable = true
		} else {
			result.ObservationError = readAuthorityEvidenceError(observationErr)
		}
	} else {
		result.ObservationError = ReadAuthorityEvidenceErrorUnavailable
	}
	result.Gate = state.gate
	// A disabled state may retain a live promise for fencing, but it must never
	// expose a serving holder. A failed or faulted clock likewise cannot support
	// a current capability classification.
	if state.disabled || !servingUsable || !result.ObservationAvailable || !clockUsable {
		return result
	}
	for _, round := range [2]*raftauthority.AuthorityRound{state.renewal, state.round} {
		if round == nil {
			continue
		}
		roundEvidence := round.Evidence()
		if !roundEvidence.ValidAt(now, observation) {
			continue
		}
		result.Holder = ReadAuthorityHolderEvidence{
			Available:      true,
			Request:        roundEvidence.Request,
			ExpiresAt:      roundEvidence.ExpiresAt,
			AcceptedVoters: roundEvidence.AcceptedVoters,
		}
		break
	}
	return result
}

func readAuthorityEvidenceError(err error) ReadAuthorityEvidenceError {
	if err == nil {
		return ReadAuthorityEvidenceErrorNone
	}
	if errors.Is(err, ErrAuthorityLeaderIncarnationUnavailable) {
		return ReadAuthorityEvidenceErrorLeaderIncarnation
	}
	if errors.Is(err, ErrAuthorityConfigurationMismatch) {
		return ReadAuthorityEvidenceErrorConfiguration
	}
	if authorityGateErrorIsClockFault(err) {
		return ReadAuthorityEvidenceErrorClockFault
	}
	return ReadAuthorityEvidenceErrorUnavailable
}

// ReadAuthoritySnapshot is an immutable value cut of a warm leader's read
// authority state captured under the owning lane's exclusive lock. Concurrent
// readers may load a published snapshot atomically without acquiring the lane
// lock; any lane mutation invalidates the published pointer before touching
// Runtime state.
type ReadAuthoritySnapshot struct {
	Status         RuntimeStatus
	Clock          *raftauthority.CheckedClock
	Token          raftauthority.AuthorityToken
	HasSecondToken bool
	SecondToken    raftauthority.AuthorityToken
	RenewAt        time.Duration
	Admissible     bool
	Validatable    bool
}

// ReadAuthoritySnapshot captures an immutable warm read-authority cut when this
// Runtime currently holds at least one valid, non-expired authority token with
// no pending leader transfer. Callers must invoke this only while holding the
// owning execution lane lock.
func (runtime *Runtime) ReadAuthoritySnapshot() (ReadAuthoritySnapshot, bool) {
	if err := runtime.checkUsable(); err != nil {
		return ReadAuthoritySnapshot{}, false
	}
	state := runtime.authority
	if state == nil || state.disabled || state.clock == nil || runtime.transferPending() {
		return ReadAuthoritySnapshot{}, false
	}
	status, statusOK, err := runtime.StatusReadOnly()
	if err != nil || !statusOK {
		return ReadAuthoritySnapshot{}, false
	}
	observation, err := runtime.readAuthorityObservation(true)
	if err != nil {
		return ReadAuthoritySnapshot{}, false
	}
	now, nowErr := state.clock.Now()
	if nowErr != nil {
		return ReadAuthoritySnapshot{}, false
	}
	var primary, second raftauthority.AuthorityToken
	var hasPrimary, hasSecond bool
	renewalExpired := false
	if state.renewal != nil {
		if state.renewal.ExpiredAt(now) {
			renewalExpired = true
		} else if state.renewal.HasQuorum() {
			if candidate, tokenErr := state.renewal.TokenAt(now, observation); tokenErr == nil {
				primary = candidate
				hasPrimary = true
			}
		}
	}
	if state.round != nil && !state.round.ExpiredAt(now) {
		if candidate, tokenErr := state.round.TokenAt(now, observation); tokenErr == nil {
			if !hasPrimary {
				primary = candidate
				hasPrimary = true
			} else if candidate != primary {
				second = candidate
				hasSecond = true
			}
		}
	}
	if !hasPrimary {
		return ReadAuthoritySnapshot{}, false
	}
	var renewAt time.Duration
	admissible := false
	if len(state.outbound) == 0 && !renewalExpired {
		if usable, usableErr := state.policy.UsableDuration(); usableErr == nil {
			lead := usable / 4
			if lead < state.policy.RoundingMargin {
				lead = state.policy.RoundingMargin
			}
			if primary.ExpiresAt > lead {
				renewAt = primary.ExpiresAt - lead
				admissible = now < renewAt
			}
		}
	}
	return ReadAuthoritySnapshot{
		Status:         status,
		Clock:          state.clock,
		Token:          primary,
		HasSecondToken: hasSecond,
		SecondToken:    second,
		RenewAt:        renewAt,
		Admissible:     admissible,
		Validatable:    true,
	}, true
}
