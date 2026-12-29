package raftmember

import (
	"errors"
	"math"
	"time"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
)

func (runtime *Runtime) checkAuthorityRoundAdmission() error {
	if runtime == nil {
		return ErrRuntimeClosed
	}
	state := runtime.authority
	if state == nil || state.disabled {
		// Preserve the disabled-policy ordering: ordinary callers still observe
		// the existing Ready/settlement error before the opt-in feature reports
		// that it is disabled.
		if err := runtime.requireEmptyInputWindow(); err != nil {
			return err
		}
		return raftauthority.ErrPolicyDisabled
	}
	if err := runtime.checkUsable(); err != nil {
		return err
	}
	if runtime.transferPending() || runtime.transferRoundsHeld() {
		return ErrAuthorityTransferPending
	}
	return runtime.requireEmptyInputWindow()
}

// StartReadAuthorityRound begins one explicit holder round. It is called by
// the serialized owner at the authority-request send boundary; each remote
// request is retained in a bounded Runtime outbound list until Host transfers
// ownership to the authenticated transport.
func (runtime *Runtime) StartReadAuthorityRound() error {
	if err := runtime.checkAuthorityRoundAdmission(); err != nil {
		return err
	}
	state := runtime.authority
	status := runtime.node.Status()
	if status.RaftState != raft.StateLeader || status.Lead != runtime.identity.MemberID {
		return raftmodel.ErrNotLeader
	}
	observation, err := runtime.ReadAuthorityObservation()
	if err != nil {
		return err
	}
	if observation.Leader != runtime.identity.MemberID || !observation.CurrentTermCommitted || !observation.Stable {
		return raftauthority.ErrObservationStale
	}
	if state.round != nil {
		expired, expiredErr := state.round.Expired()
		if expiredErr != nil {
			return expiredErr
		}
		if expired {
			state.round = nil
			if state.renewal == nil {
				state.clearOutbound()
			}
		}
	}
	if state.renewal != nil {
		expired, expiredErr := state.renewal.Expired()
		if expiredErr != nil {
			return expiredErr
		}
		if expired {
			state.renewal = nil
			state.clearOutbound()
		}
	}
	if state.renewal != nil && state.renewal.HasQuorum() {
		// Promote a completed candidate before deciding whether another round
		// may start. The old token remains valid until its own deadline, and the
		// next call can acquire a further renewal without ever retaining more
		// than two rounds.
		state.round = state.renewal
		state.renewal = nil
		state.clearOutbound()
		return nil
	}
	if state.renewal != nil {
		// An unfinished renewal is the one bounded acquisition for this holder.
		// Do not replace it with a stream of never-completing rounds after the
		// old token expires.
		return ErrAuthorityRoundActive
	}
	if state.round != nil && !state.round.HasQuorum() {
		// Keep one unfinished acquisition intact until its deadline. A grant
		// may still arrive through the ordinary bounded input queue.
		return ErrAuthorityRoundActive
	}
	if state.nonce == math.MaxUint64 {
		return raftauthority.ErrInvalidRequest
	}
	state.nonce++
	// There is no outstanding candidate here. Reuse only the spare
	// round, never the active capability, even if the acquisition fails.
	idx := 0
	if state.round != nil && state.round == state.storage[0] {
		idx = 1
	}
	if state.storage[idx] == nil {
		state.storage[idx] = new(raftauthority.AuthorityRound)
	}
	round, request, err := state.storage[idx].Start(
		state.clock, authorityGroupKey(runtime.identity.Group), runtime.identity.MemberID,
		runtime.identity.NodeIncarnation, status.GetTerm(), observation.Config,
		observation, state.policy, state.nonce,
	)
	if err != nil {
		return err
	}
	selfGrant, err := state.promise.Grant(request, observation)
	if err != nil {
		return err
	}
	if err := round.AddGrant(selfGrant); err != nil {
		return err
	}
	state.grantsAccepted.Add(1)
	if state.round == nil {
		state.round = round
	} else {
		state.renewal = round
	}
	state.clearOutbound()
	for _, voter := range state.policy.Voters {
		if voter == runtime.identity.MemberID {
			continue
		}
		slot := raftauthority.TakeMessage(raftauthority.Message{Kind: raftauthority.MessageRequest, Request: request})
		state.outbound = append(state.outbound, OutboundMessage{
			Group: runtime.identity.Group, From: runtime.identity.MemberID, To: voter,
			Authority: &slot.Message, AuthoritySlot: slot,
		})
	}
	state.roundsStarted.Add(1)
	state.requestsCreated.Add(uint64(len(state.outbound)))
	return nil
}

// EnsureReadAuthorityRound offers one bounded renewal/acquisition opportunity
// for a read owner. A usable token is reused until its conservative renewal
// lead window; repeated reads outside that window do not emit quorum traffic.
// Once due, StartReadAuthorityRound retains the existing token and permits at
// most one newer candidate, so a slow or partitioned quorum cannot create an
// unbounded stream of rounds.
func (runtime *Runtime) EnsureReadAuthorityRound() error {
	if err := runtime.checkAuthorityRoundAdmission(); err != nil {
		return err
	}
	state := runtime.authority
	token, err := runtime.ReadAuthorityToken()
	if err == nil {
		now, nowErr := state.clock.Now()
		if nowErr != nil {
			return nowErr
		}
		usable, usableErr := state.policy.UsableDuration()
		if usableErr != nil {
			return usableErr
		}
		if !authorityRenewalDue(token.ExpiresAt, now, usable, state.policy.RoundingMargin) {
			return nil
		}
	} else if errors.Is(err, raftauthority.ErrClockFault) ||
		errors.Is(err, raftauthority.ErrClockUnavailable) ||
		errors.Is(err, raftauthority.ErrClockRollback) ||
		errors.Is(err, raftauthority.ErrDeadlineOverflow) {
		// A clock fault is permanent for this owner. Do not turn it into an
		// apparently successful fallback or keep retrying rounds.
		return err
	}
	return runtime.StartReadAuthorityRound()
}

func (state *runtimeAuthority) clearOutbound() {
	for i := range state.outbound {
		if slot := state.outbound[i].AuthoritySlot; slot != nil {
			slot.Release()
		}
	}
	clear(state.outbound)
	state.outbound = state.queue[:0]
}

// DrainAuthorityOutbound transfers one detached request to the Host. The
// caller owns the returned value only until it passes it to the transport or
// makes its own value copy.
func (runtime *Runtime) DrainAuthorityOutbound() (OutboundMessage, bool) {
	if runtime == nil || runtime.authority == nil || len(runtime.authority.outbound) == 0 {
		return OutboundMessage{}, false
	}
	message := runtime.authority.outbound[0]
	runtime.authority.outbound[0] = OutboundMessage{}
	runtime.authority.outbound = runtime.authority.outbound[1:]
	runtime.observeTransferAuthorityRequest(message)
	return message, true
}

// AuthorityOutboundPending is a non-destructive scheduler preflight. Host uses
// it before applying outbox capacity backpressure so a configured runtime with
// no authority traffic never stalls ordinary Raft work.
func (runtime *Runtime) AuthorityOutboundPending() bool {
	return runtime != nil && runtime.authority != nil && len(runtime.authority.outbound) != 0
}

func (runtime *Runtime) requireActiveAuthority() (*runtimeAuthority, error) {
	if err := runtime.checkUsable(); err != nil {
		return nil, err
	}
	state := runtime.authority
	if state == nil || state.disabled {
		return nil, raftauthority.ErrPolicyDisabled
	}
	if runtime.transferPending() {
		return nil, ErrAuthorityTransferPending
	}
	return state, nil
}

// ReadAuthorityToken returns the current holder capability after a fresh
// observation. The caller must perform ValidateReadAuthorityToken in the
// serialized owner immediately before exposing a new data cut.
func (runtime *Runtime) ReadAuthorityToken() (raftauthority.AuthorityToken, error) {
	state, err := runtime.requireActiveAuthority()
	if err != nil {
		return raftauthority.AuthorityToken{}, err
	}
	observation, err := runtime.ReadAuthorityObservation()
	if err != nil {
		return raftauthority.AuthorityToken{}, err
	}
	// A completed renewal is the freshest bounded authority. Keep the old
	// round usable while it remains valid so a renewal cannot introduce a read
	// gap, but prefer the newer token whenever its observation is still exact.
	if state.renewal != nil {
		expired, expiredErr := state.renewal.Expired()
		if expiredErr != nil {
			return raftauthority.AuthorityToken{}, expiredErr
		}
		if expired {
			state.renewal = nil
		} else if state.renewal.HasQuorum() {
			if token, tokenErr := state.renewal.Token(observation); tokenErr == nil {
				return token, nil
			}
		}
	}
	if state.round == nil {
		return raftauthority.AuthorityToken{}, raftauthority.ErrNotQuorum
	}
	expired, expiredErr := state.round.Expired()
	if expiredErr != nil {
		return raftauthority.AuthorityToken{}, expiredErr
	}
	if expired {
		state.round = nil
		return raftauthority.AuthorityToken{}, raftauthority.ErrRoundExpired
	}
	return state.round.Token(observation)
}

// ValidateReadAuthorityToken performs the final owner-side check against the
// exact current term/incarnation/configuration before a fresh read cut is
// exposed. An already pinned immutable cut may outlive this token.
func (runtime *Runtime) ValidateReadAuthorityToken(token raftauthority.AuthorityToken) error {
	return runtime.validateReadAuthorityToken(&token, false)
}

// ValidateReadAuthorityTokenReadOnly performs the exact same final check as
// ValidateReadAuthorityToken without mutating Runtime or Node fields, so
// concurrent readers holding a shared lane read lock remain race-free.
func (runtime *Runtime) ValidateReadAuthorityTokenReadOnly(token raftauthority.AuthorityToken) error {
	return runtime.validateReadAuthorityToken(&token, true)
}

func (runtime *Runtime) validateReadAuthorityToken(token *raftauthority.AuthorityToken, readOnly bool) error {
	state, err := runtime.requireActiveAuthority()
	if err != nil {
		return err
	}
	observation, err := runtime.readAuthorityObservation(readOnly)
	if err != nil {
		return err
	}
	// Select by the immutable nonce before validating. This keeps one old
	// token and one pending/new token bounded without accepting a token from an
	// unrelated round that happens to share the current term and config.
	if state.renewal != nil && token.Nonce == state.renewal.Request().Nonce {
		return state.renewal.ValidateToken(*token, observation)
	}
	if state.round != nil && token.Nonce == state.round.Request().Nonce {
		return state.round.ValidateToken(*token, observation)
	}
	return raftauthority.ErrObservationStale
}

// selectTokenAt returns the freshest valid authority token across renewal and
// round at now without mutating Runtime state.
func (state *runtimeAuthority) selectTokenAt(
	now time.Duration, observation raftauthority.AuthorityObservation,
) (primary, second raftauthority.AuthorityToken, hasPrimary, hasSecond, renewalExpired bool) {
	if state.renewal != nil {
		if state.renewal.ExpiredAt(now) {
			renewalExpired = true
		} else if state.renewal.HasQuorum() {
			if candidate, err := state.renewal.TokenAt(now, observation); err == nil {
				primary, hasPrimary = candidate, true
			}
		}
	}
	if state.round != nil && !state.round.ExpiredAt(now) {
		if candidate, err := state.round.TokenAt(now, observation); err == nil {
			if !hasPrimary {
				primary, hasPrimary = candidate, true
			} else if candidate != primary {
				second, hasSecond = candidate, true
			}
		}
	}
	return primary, second, hasPrimary, hasSecond, renewalExpired
}

// ReadPointAuthorityTokenReadOnly returns a currently valid authority token
// without mutating Runtime or Node state. needsExclusive is true whenever a
// round has expired, is missing, is within the renewal lead window, or has
// pending outbound authority traffic, signaling the caller to take the
// exclusive lane lock to run the ordinary mutation/renewal edge.
func (runtime *Runtime) ReadPointAuthorityTokenReadOnly() (token raftauthority.AuthorityToken, needsExclusive bool, err error) {
	state, err := runtime.requireActiveAuthority()
	if err != nil {
		return raftauthority.AuthorityToken{}, false, err
	}
	observation, err := runtime.readAuthorityObservation(true)
	if err != nil {
		return raftauthority.AuthorityToken{}, false, err
	}
	if len(state.outbound) != 0 {
		return raftauthority.AuthorityToken{}, true, nil
	}
	now, nowErr := state.clock.Now()
	if nowErr != nil {
		return raftauthority.AuthorityToken{}, false, nowErr
	}
	token, _, found, _, renewalExpired := state.selectTokenAt(now, observation)
	if renewalExpired || !found {
		return raftauthority.AuthorityToken{}, true, nil
	}
	usable, usableErr := state.policy.UsableDuration()
	if usableErr != nil || authorityRenewalDue(token.ExpiresAt, now, usable, state.policy.RoundingMargin) {
		return raftauthority.AuthorityToken{}, true, nil
	}
	return token, false, nil
}

// Start renewal with a quarter of the serving window left, allowing at
// least the configured rounding margin for very short policies.
func authorityRenewalDue(expires, now, usable, margin time.Duration) bool {
	return expires <= now || expires-now <= max(usable/4, margin)
}

// StepAuthorityMessage handles one authenticated control record in the same
// uncaptured-Ready window as ordinary Raft input. Requests are granted only
// from the exact current observation; grants are accepted only by the exact
// live round. Invalid/stale/replayed records are benign drops, while clock or
// ownership faults remain visible to the owner.
func (runtime *Runtime) StepAuthorityMessage(
	message *raftauthority.Message,
) (OutboundMessage, bool, error) {
	return runtime.StepAuthorityMessageFrom(0, message)
}

// StepAuthorityMessageFrom is the authenticated transport entry point. The
// source member is checked against the protocol union before any promise
// state can change.
func (runtime *Runtime) StepAuthorityMessageFrom(
	source uint64,
	message *raftauthority.Message,
) (OutboundMessage, bool, error) {
	if err := runtime.requireEmptyInputWindow(); err != nil {
		return OutboundMessage{}, false, err
	}
	state := runtime.authority
	if state != nil && message != nil && message.Kind == raftauthority.MessageGrant &&
		message.Request.Group == authorityGroupKey(runtime.identity.Group) {
		// A grant is transfer evidence even when the policy has since been
		// disabled or no round accepts it any more: the voter holds the
		// promise either way.
		runtime.observeTransferAuthorityGrant(source, message)
	}
	if state == nil || state.disabled {
		return OutboundMessage{}, false, raftauthority.ErrPolicyDisabled
	}
	if message == nil {
		return OutboundMessage{}, false, raftauthority.ErrInvalidWire
	}
	if message.Request.Group != authorityGroupKey(runtime.identity.Group) {
		return OutboundMessage{}, false, raftauthority.ErrInvalidRequest
	}
	switch message.Kind {
	case raftauthority.MessageRequest:
		if source == 0 || source != message.Request.Holder {
			return OutboundMessage{}, false, raftauthority.ErrInvalidRequest
		}
	case raftauthority.MessageGrant:
		if source == 0 || source != message.Grant.Voter {
			return OutboundMessage{}, false, raftauthority.ErrInvalidGrant
		}
	default:
		return OutboundMessage{}, false, raftauthority.ErrInvalidWire
	}
	observation, err := runtime.ReadAuthorityObservation()
	if err != nil {
		// A topology cache miss or a just-published voter-set change only
		// invalidates this authority record.  Treat it as a protocol drop so a
		// stale authority request cannot stall the Host's ordinary Raft lane;
		// the caller will keep using the quorum-backed ReadIndex path.  Clock
		// faults and ownership failures remain visible and fail closed.
		if errors.Is(err, ErrAuthorityLeaderIncarnationUnavailable) ||
			errors.Is(err, ErrAuthorityConfigurationMismatch) {
			return OutboundMessage{}, false, nil
		}
		return OutboundMessage{}, false, err
	}
	switch message.Kind {
	case raftauthority.MessageRequest:
		if message.Request.Holder == runtime.identity.MemberID {
			return OutboundMessage{}, false, nil
		}
		if observation.Leader != message.Request.Holder ||
			observation.LeaderIncarnation != message.Request.HolderIncarnation {
			return OutboundMessage{}, false, nil
		}
		grant, grantErr := state.promise.Grant(message.Request, observation)
		if grantErr != nil {
			if authorityMessageDrop(grantErr) {
				return OutboundMessage{}, false, nil
			}
			return OutboundMessage{}, false, grantErr
		}
		slot := raftauthority.TakeMessage(raftauthority.Message{Kind: raftauthority.MessageGrant, Request: grant.Request, Grant: grant})
		return OutboundMessage{
			Group: runtime.identity.Group, From: runtime.identity.MemberID, To: grant.Request.Holder,
			Authority: &slot.Message, AuthoritySlot: slot,
		}, true, nil
	case raftauthority.MessageGrant:
		if message.Request.Holder != runtime.identity.MemberID {
			return OutboundMessage{}, false, nil
		}
		if message.Grant.Request != message.Request {
			return OutboundMessage{}, false, nil
		}
		var round *raftauthority.AuthorityRound
		if state.round != nil && state.round.Request() == message.Request {
			round = state.round
		} else if state.renewal != nil && state.renewal.Request() == message.Request {
			round = state.renewal
		}
		if round == nil {
			return OutboundMessage{}, false, nil
		}
		if err := round.AddGrant(message.Grant); err != nil {
			if authorityMessageDrop(err) {
				return OutboundMessage{}, false, nil
			}
			return OutboundMessage{}, false, err
		}
		state.grantsAccepted.Add(1)
		return OutboundMessage{}, false, nil
	default:
		return OutboundMessage{}, false, nil
	}
}

func authorityMessageDrop(err error) bool {
	return errors.Is(err, raftauthority.ErrInvalidRequest) ||
		errors.Is(err, raftauthority.ErrInvalidGrant) ||
		errors.Is(err, raftauthority.ErrPromiseHeld) ||
		errors.Is(err, raftauthority.ErrStaleRequest) ||
		errors.Is(err, raftauthority.ErrObservationStale) ||
		errors.Is(err, raftauthority.ErrNotVoter) ||
		errors.Is(err, raftauthority.ErrRoundExpired) ||
		errors.Is(err, raftauthority.ErrRoundComplete) ||
		errors.Is(err, raftauthority.ErrRoundInvalidated)
}
