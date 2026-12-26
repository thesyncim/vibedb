package multiraft

import (
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// EnqueueMessage validates and clones one bounded ordinary peer message.
func (host *Host) EnqueueMessage(key raftmember.GroupKey, message *pb.Message) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	size, err := host.measureInbound(group, message)
	if err != nil {
		return err
	}
	if err := host.admitInput(group, int64(size)); err != nil {
		return err
	}
	owned := raftmodel.CloneMessage(message)
	host.enqueueOwnedMessage(group, owned, size, raftmember.QuiescenceMarker{}, nil)
	return nil
}

// AdoptMessage validates and takes ownership of one already detached ordinary
// peer message. Ownership transfers only when nil is returned. This avoids a
// second maximum-size clone between a hostile-wire decoder and the serialized
// Host ingress owner. The caller must not retain or mutate message after a
// successful call.
func (host *Host) AdoptMessage(key raftmember.GroupKey, message *pb.Message) error {
	return host.AdoptMarkedMessage(key, message, raftmember.QuiescenceMarker{})
}

// AdoptMarkedMessage is AdoptMessage for a message the transport delivered
// with a quiescence marker beside it; the zero marker means none. A present
// marker must be valid and may accompany only an empty-context heartbeat or
// heartbeat response.
func (host *Host) AdoptMarkedMessage(
	key raftmember.GroupKey,
	message *pb.Message,
	marker raftmember.QuiescenceMarker,
) error {
	return host.AdoptRecyclableHeartbeat(key, message, marker, nil)
}

// AdoptRecyclableHeartbeat transfers release on successful admission. Only
// empty heartbeats and eight-byte ReadIndex exchanges can be recycled
// after Step. Longer contexts may still be borrowed by queued replies.
func (host *Host) AdoptRecyclableHeartbeat(key raftmember.GroupKey, message *pb.Message, marker raftmember.QuiescenceMarker, release func()) error {
	if release != nil && !raftmember.CarriesQuiescence(message) && !((message.GetType() == pb.MsgHeartbeat || message.GetType() == pb.MsgHeartbeatResp) && len(message.GetContext()) == 8) {
		return errors.New("multiraft: non-heartbeat release")
	}
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	size, err := host.measureInbound(group, message)
	if err != nil {
		return err
	}
	if marker.Present() && (!marker.Valid() || !raftmember.CarriesQuiescence(message)) {
		return errors.New("multiraft: quiescence marker on a message that cannot carry one")
	}
	if err := host.admitInput(group, int64(size)); err != nil {
		return err
	}
	host.enqueueOwnedMessage(group, message, size, marker, release)
	return nil
}

func (host *Host) measureInbound(group *groupState, message *pb.Message) (int, error) {
	if message == nil || message.GetTo() != group.memberID || message.GetFrom() == 0 ||
		message.GetFrom() == group.memberID || raft.IsLocalMsgTarget(message.GetFrom()) {
		return 0, errors.New("multiraft: message has invalid group route")
	}
	return raftmember.MeasureOrdinaryMessage(message)
}

func (host *Host) enqueueOwnedMessage(
	group *groupState,
	message *pb.Message,
	size int,
	marker raftmember.QuiescenceMarker, release func(),
) {
	if !host.quiescenceKeepalive(group, message, marker) {
		host.recordActivity(group)
	}
	if message.GetType() == pb.MsgHeartbeat {
		// Queue order: the marker belongs to the latest heartbeat queued.
		group.agreement.offered = marker
	}
	group.messages.push(queuedMessage{message: message, size: int64(size), release: release, quiescence: marker})
	host.chargeInput(group, int64(size))
	host.wake(group)
}

// EnqueueProposal clones one bounded encoded command for later Runtime
// admission. Queueing does not imply leadership or core admission.
func (host *Host) EnqueueProposal(key raftmember.GroupKey, data []byte) error {
	return host.enqueueProposal(key, data, ProposalToken{}, false)
}

// EnqueueTrackedProposal clones one command and atomically queues its fixed
// lifecycle token. Success transfers ownership of both command and token.
func (host *Host) EnqueueTrackedProposal(
	key raftmember.GroupKey,
	data []byte,
	token ProposalToken,
) error {
	if token == (ProposalToken{}) {
		return ErrProposalToken
	}
	if host == nil || host.serving.Proposals == nil ||
		host.serving.ProposalGroups == nil || host.serving.ProposalPending == nil ||
		host.serving.ClaimSource == nil || host.serving.ReleaseSource == nil {
		return ErrProposalSinkRequired
	}
	return host.enqueueProposal(key, data, token, true)
}

func (host *Host) enqueueProposal(
	key raftmember.GroupKey,
	data []byte,
	token ProposalToken,
	tracked bool,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.schemaTransitionFenced {
		return ErrGroupBusy
	}
	if len(data) > raftmodel.MaxProposalCommandBytes {
		return fmt.Errorf("%w: proposal exceeds bound", raftmodel.ErrAdmissionBound)
	}
	if err := host.admitInput(group, int64(len(data))); err != nil {
		return err
	}
	group.proposals.push(queuedProposal{
		data: append([]byte(nil), data...), token: token, tracked: tracked,
	})
	host.chargeInput(group, int64(len(data)))
	host.recordActivity(group)
	host.wake(group)
	return nil
}

// AdoptAuthorityMessage validates and takes ownership of one detached read
// authority control record. Authority traffic shares the ordinary message
// input queue so it cannot bypass Ready ordering or the Host's bounded input
// accounting. A runtime must opt in by implementing authorityRuntime.
func (host *Host) AdoptAuthorityMessage(
	key raftmember.GroupKey,
	message *raftauthority.Message,
) error {
	return host.adoptAuthorityMessage(key, 0, message)
}

// AdoptAuthenticatedAuthorityMessage additionally carries the transport's
// authenticated source member. Runtime uses it to resolve the leader's
// incarnation through an explicit configured source; it never substitutes a
// follower's local boot counter.
func (host *Host) AdoptAuthenticatedAuthorityMessage(
	key raftmember.GroupKey,
	source uint64,
	message *raftauthority.Message,
) error {
	return host.adoptAuthorityMessage(key, source, message)
}

func (host *Host) adoptAuthorityMessage(
	key raftmember.GroupKey,
	source uint64,
	message *raftauthority.Message,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if message == nil {
		return errors.New("multiraft: nil authority message")
	}
	if _, ok := group.runtime.(authorityRuntime); !ok {
		return raftauthority.ErrPolicyDisabled
	}
	if source != 0 {
		switch message.Kind {
		case raftauthority.MessageRequest:
			if message.Request.Holder != source {
				return raftauthority.ErrInvalidRequest
			}
		case raftauthority.MessageGrant:
			if message.Grant.Voter != source {
				return raftauthority.ErrInvalidGrant
			}
		default:
			return raftauthority.ErrInvalidWire
		}
	}
	size := raftauthority.CanonicalMessageBytes
	if err := host.admitInput(group, int64(size)); err != nil {
		return err
	}
	slot := raftauthority.TakeMessage(*message)
	group.messages.push(queuedMessage{authority: &slot.Message, release: slot.Release, authoritySource: source, size: int64(size)})
	host.chargeInput(group, int64(size))
	host.recordActivity(group)
	host.wake(group)
	return nil
}

// StartReadAuthorityRound starts the explicitly configured holder protocol
// for one group. Requests are emitted by subsequent bounded RunOne turns so
// the Host's ordinary outbox limits still apply.
func (host *Host) StartReadAuthorityRound(key raftmember.GroupKey) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	runtime, ok := group.runtime.(authorityRoundRuntime)
	if !ok {
		return raftauthority.ErrPolicyDisabled
	}
	if err := runtime.StartReadAuthorityRound(); err != nil {
		return err
	}
	host.recordActivity(group)
	host.wake(group)
	return nil
}

// EnsureReadAuthorityRound offers the owner a due-threshold renewal or
// acquisition opportunity. The Runtime decides whether a current token is
// still outside its bounded renewal lead window, so repeated reads do not
// create quorum traffic on every call.
func (host *Host) EnsureReadAuthorityRound(key raftmember.GroupKey) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	runtime, ok := group.runtime.(authorityEnsureRuntime)
	if !ok {
		return raftauthority.ErrPolicyDisabled
	}
	if err := runtime.EnsureReadAuthorityRound(); err != nil {
		return err
	}
	if pending, ok := runtime.(authorityOutboundPendingRuntime); !ok || pending.AuthorityOutboundPending() {
		host.recordActivity(group)
		host.wake(group)
	}
	return nil
}

// ReadAuthorityRoundMetrics returns the detached actual protocol counters for
// one group. Diagnostics may call the aggregate Host form below concurrently;
// no Runtime state is mutated.
func (host *Host) ReadAuthorityRoundMetricsFor(key raftmember.GroupKey) (raftmember.ReadAuthorityRoundMetrics, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftmember.ReadAuthorityRoundMetrics{}, err
	}
	runtime, ok := group.runtime.(authorityRoundMetricsRuntime)
	if !ok {
		return raftmember.ReadAuthorityRoundMetrics{}, raftauthority.ErrPolicyDisabled
	}
	return runtime.ReadAuthorityRoundMetrics(), nil
}

// ReadAuthorityRoundMetrics returns the detached counters for every group on
// this Host. The caller must already hold the lane owner when invoking the
// method; ExecutionLanes provides that serialization for production callers.
func (host *Host) ReadAuthorityRoundMetrics() raftmember.ReadAuthorityRoundMetrics {
	if host == nil {
		return raftmember.ReadAuthorityRoundMetrics{}
	}
	var total raftmember.ReadAuthorityRoundMetrics
	for _, group := range host.groups {
		if runtime, ok := group.runtime.(authorityRoundMetricsRuntime); ok {
			metrics := runtime.ReadAuthorityRoundMetrics()
			total.RoundsStarted += metrics.RoundsStarted
			total.RequestsCreated += metrics.RequestsCreated
			total.GrantsAccepted += metrics.GrantsAccepted
		}
	}
	return total
}

// ReadAuthorityEvidence returns one detached per-group authority record in
// this Host's deterministic insertion order. The caller must already hold the
// lane owner; ExecutionLanes provides that serialization for concurrent
// diagnostic snapshots.
func (host *Host) ReadAuthorityEvidence() []raftmember.ReadAuthorityEvidence {
	if host == nil || len(host.order) == 0 {
		return nil
	}
	result := make([]raftmember.ReadAuthorityEvidence, 0, len(host.order))
	for _, group := range host.order {
		if group == nil || group.runtime == nil {
			continue
		}
		if runtime, ok := group.runtime.(authorityEvidenceRuntime); ok {
			result = append(result, runtime.ReadAuthorityEvidence())
		}
	}
	return result
}

// ReadAuthorityToken returns the current holder capability from the exact
// serialized Runtime owner. A missing or disabled runtime is a normal signal
// for the ReadIndex fallback.
func (host *Host) ReadAuthorityToken(
	key raftmember.GroupKey,
) (raftauthority.AuthorityToken, error) {
	group, err := host.lookup(key)
	if err != nil {
		return raftauthority.AuthorityToken{}, err
	}
	provider, ok := group.runtime.(interface {
		ReadAuthorityToken() (raftauthority.AuthorityToken, error)
	})
	if !ok {
		return raftauthority.AuthorityToken{}, raftauthority.ErrPolicyDisabled
	}
	return provider.ReadAuthorityToken()
}

// ValidateReadAuthorityToken performs the serialized final revalidation used
// after a source has captured an immutable data cut. It never extends a token
// or changes the quorum protocol.
func (host *Host) ValidateReadAuthorityToken(
	key raftmember.GroupKey, token raftauthority.AuthorityToken,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	provider, ok := group.runtime.(interface {
		ValidateReadAuthorityToken(raftauthority.AuthorityToken) error
	})
	if !ok {
		return raftauthority.ErrPolicyDisabled
	}
	return provider.ValidateReadAuthorityToken(token)
}

// tryValidateReadAuthorityToken is called only while an ExecutionLane owns
// its Host lock. Host itself deliberately does not expose this concurrent
// capability: plain Host callers retain the ordinary queued Owner path.
// Validate the local serving identity and leader term under the same lock as
// the Runtime token check so a read cannot cross a role or incarnation edge.
func (host *Host) tryValidateReadAuthorityToken(
	key raftmember.GroupKey,
	memberID, nodeIncarnation, term uint64,
	token raftauthority.AuthorityToken,
) error {
	group, err := host.lookup(key)
	if err != nil {
		return err
	}
	if group.memberID != memberID || group.runtime == nil {
		return raftmodel.ErrNotLeader
	}
	identity := group.sourceOwner
	if identity.Group != key || identity.MemberID != memberID ||
		identity.NodeIncarnation != nodeIncarnation {
		return raftmodel.ErrNotLeader
	}
	status, err := group.runtime.Status()
	if err != nil {
		return err
	}
	if status.MemberID != memberID || status.LeaderID != memberID || status.Term != term {
		return raftmodel.ErrNotLeader
	}
	if token.Group != raftauthorityGroup(key) || token.Term != term ||
		token.Holder != memberID || token.HolderIncarnation != nodeIncarnation {
		return raftauthority.ErrObservationStale
	}
	provider, ok := group.runtime.(interface {
		ValidateReadAuthorityToken(raftauthority.AuthorityToken) error
	})
	if !ok {
		return raftauthority.ErrPolicyDisabled
	}
	return provider.ValidateReadAuthorityToken(token)
}

type readOnlyStatusRuntime interface {
	StatusReadOnly() (raftmember.RuntimeStatus, bool, error)
}

type readOnlyValidateAuthorityRuntime interface {
	ValidateReadAuthorityTokenReadOnly(raftauthority.AuthorityToken) error
}

type readOnlyPointAuthorityRuntime interface {
	ReadPointAuthorityTokenReadOnly() (raftauthority.AuthorityToken, bool, error)
}

// tryValidateReadAuthorityTokenReadOnly validates token while ExecutionLane
// holds a shared read lock (TryRLock). handled is false when the underlying
// runtime does not support the concurrent read-only edge or has a pending
// leader-transfer refresh that requires the exclusive lane lock.
func (host *Host) tryValidateReadAuthorityTokenReadOnly(
	key raftmember.GroupKey,
	memberID, nodeIncarnation, term uint64,
	token raftauthority.AuthorityToken,
) (handled bool, err error) {
	group, err := host.lookup(key)
	if err != nil {
		return true, err
	}
	if group.memberID != memberID || group.runtime == nil {
		return true, raftmodel.ErrNotLeader
	}
	identity := group.sourceOwner
	if identity.Group != key || identity.MemberID != memberID ||
		identity.NodeIncarnation != nodeIncarnation {
		return true, raftmodel.ErrNotLeader
	}
	statusReader, ok := group.runtime.(readOnlyStatusRuntime)
	if !ok {
		return false, nil
	}
	validator, ok := group.runtime.(readOnlyValidateAuthorityRuntime)
	if !ok {
		return false, nil
	}
	status, statusOK, err := statusReader.StatusReadOnly()
	if err != nil {
		return true, err
	}
	if !statusOK {
		return false, nil
	}
	if status.MemberID != memberID || status.LeaderID != memberID || status.Term != term {
		return true, raftmodel.ErrNotLeader
	}
	if token.Group != raftauthorityGroup(key) || token.Term != term ||
		token.Holder != memberID || token.HolderIncarnation != nodeIncarnation {
		return true, raftauthority.ErrObservationStale
	}
	return true, validator.ValidateReadAuthorityTokenReadOnly(token)
}

// PointReadAdmission is the detached result of one warm point-read attempt.
// Identity and Status come from the same Runtime turn that supplied Token;
// callers must keep using the serving permit and final token validation before
// exposing source bytes.
type PointReadAdmission struct {
	Identity              raftmember.RuntimeIdentity
	Status                raftmember.RuntimeStatus
	Token                 raftauthority.AuthorityToken
	AuthorityRoundAttempt bool
}

// pointReadAdmissionCheck is invoked while the owning execution lane holds
// its lock. It must be pure, nonblocking, and safe for concurrent callers.
type pointReadAdmissionCheck func(
	raftmember.RuntimeIdentity, raftmember.RuntimeStatus, raftauthority.AuthorityToken,
) bool

// tryReadPointAdmission obtains one fresh Runtime status and authority token
// under the lane lock, then invokes the caller's typed concurrent authorization
// predicate before releasing that lock. A missing/expired/unsupported token is
// an ordinary fallback result; no caller is allowed to infer authority from
// this detached status alone.
func (host *Host) tryReadPointAdmission(
	key raftmember.GroupKey,
	expected raftmember.RuntimeIdentity,
	term uint64,
	authorize pointReadAdmissionCheck,
) (admitted, authorized bool, result PointReadAdmission, err error) {
	group, err := host.lookup(key)
	if err != nil {
		return false, false, PointReadAdmission{}, err
	}
	if group.runtime == nil || group.identity != expected || group.memberID != expected.MemberID {
		return false, false, PointReadAdmission{}, raftmodel.ErrNotLeader
	}
	status, err := group.runtime.Status()
	if err != nil {
		return false, false, PointReadAdmission{}, err
	}
	if status.MemberID != expected.MemberID || status.LeaderID != expected.MemberID ||
		status.Term != term {
		return false, false, PointReadAdmission{Identity: group.identity, Status: status}, raftmodel.ErrNotLeader
	}
	provider, ok := group.runtime.(interface {
		ReadAuthorityToken() (raftauthority.AuthorityToken, error)
	})
	if !ok {
		return false, false, PointReadAdmission{}, nil
	}
	token, tokenErr := provider.ReadAuthorityToken()
	if tokenErr != nil || token.Group != raftauthorityGroup(key) ||
		token.Term != status.Term || token.Holder != expected.MemberID ||
		token.HolderIncarnation != expected.NodeIncarnation {
		// The serialized Owner performs the legacy authorization before offering
		// its bounded acquisition/renewal. Let that path handle a token miss so a
		// concurrent caller cannot start protocol work before its serving gate.
		return false, false, PointReadAdmission{}, nil
	}
	result = PointReadAdmission{Identity: group.identity, Status: status, Token: token}
	if authorize == nil {
		result.AuthorityRoundAttempt = host.offerPointReadAuthority(group)
		return true, true, result, nil
	}
	if !authorize(group.identity, status, token) {
		return true, false, result, nil
	}
	result.AuthorityRoundAttempt = host.offerPointReadAuthority(group)
	return true, true, result, nil
}

// tryReadPointAdmissionReadOnly performs steady-state warm point-read
// admission while ExecutionLane holds a shared read lock (TryRLock). handled is
// false whenever the runtime needs an exclusive mutation edge (token renewal
// lead window, expired/missing token, pending outbound authority, pending
// leader transfer, or a test stub without read-only support).
func (host *Host) tryReadPointAdmissionReadOnly(
	key raftmember.GroupKey,
	expected raftmember.RuntimeIdentity,
	term uint64,
	authorize pointReadAdmissionCheck,
) (handled, admitted, authorized bool, result PointReadAdmission, err error) {
	group, err := host.lookup(key)
	if err != nil {
		return true, false, false, PointReadAdmission{}, err
	}
	if group.runtime == nil || group.identity != expected || group.memberID != expected.MemberID {
		return true, false, false, PointReadAdmission{}, raftmodel.ErrNotLeader
	}
	statusReader, ok := group.runtime.(readOnlyStatusRuntime)
	if !ok {
		return false, false, false, PointReadAdmission{}, nil
	}
	tokenReader, ok := group.runtime.(readOnlyPointAuthorityRuntime)
	if !ok {
		return false, false, false, PointReadAdmission{}, nil
	}
	status, statusOK, err := statusReader.StatusReadOnly()
	if err != nil {
		return true, false, false, PointReadAdmission{}, err
	}
	if !statusOK {
		return false, false, false, PointReadAdmission{}, nil
	}
	if status.MemberID != expected.MemberID || status.LeaderID != expected.MemberID ||
		status.Term != term {
		return true, false, false, PointReadAdmission{Identity: group.identity, Status: status}, raftmodel.ErrNotLeader
	}
	token, needsExclusive, tokenErr := tokenReader.ReadPointAuthorityTokenReadOnly()
	if needsExclusive {
		return false, false, false, PointReadAdmission{}, nil
	}
	if tokenErr != nil || token.Group != raftauthorityGroup(key) ||
		token.Term != status.Term || token.Holder != expected.MemberID ||
		token.HolderIncarnation != expected.NodeIncarnation {
		return true, false, false, PointReadAdmission{}, nil
	}
	result = PointReadAdmission{Identity: group.identity, Status: status, Token: token}
	if authorize != nil && !authorize(group.identity, status, token) {
		return true, true, false, result, nil
	}
	return true, true, true, result, nil
}

// offerPointReadAuthority gives a warm read the same bounded renewal
// opportunity as the serialized Owner path. A pending authority packet is
// signaled through the existing coalesced async edge so an idle Owner wakes
// immediately; no per-read notification is emitted when there is no packet.
func (host *Host) offerPointReadAuthority(group *groupState) bool {
	if host == nil || group == nil {
		return false
	}
	ensure, ok := group.runtime.(authorityEnsureRuntime)
	if !ok {
		return false
	}
	if err := ensure.EnsureReadAuthorityRound(); err != nil {
		// Renewal is advisory for a read that already holds a valid token. Do
		// not wake the serialized owner for an Ensure failure; the unchanged
		// token still goes through the cut's final validation before use.
		return true
	}
	pending, pendingOK := group.runtime.(authorityOutboundPendingRuntime)
	if !pendingOK {
		// Preserve the established optional-interface behavior. Without a
		// non-destructive pending probe the serialized Owner must receive a
		// conservative wake after a successful Ensure. Signal the coalesced
		// async edge as well so a sleeping scheduler observes that wake.
		host.recordActivity(group)
		host.wake(group)
		host.signalAsync(group)
		return true
	}
	if pending.AuthorityOutboundPending() {
		host.recordActivity(group)
		host.wake(group)
		host.signalAsync(group)
	}
	return true
}
