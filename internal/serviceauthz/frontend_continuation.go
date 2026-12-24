//go:build !norepl

package serviceauthz

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

// ContinuationGrantState is the committed lifecycle of a frontend drain
// proof. Prepared permits installation while the gateway is still Active;
// Enforcing is the only state that admits a wrapped request after the
// directory enters Draining; Retired is a durable tombstone.
type ContinuationGrantState uint8

const (
	ContinuationGrantPrepared ContinuationGrantState = iota + 1
	ContinuationGrantEnforcing
	ContinuationGrantRetired
)

func (state ContinuationGrantState) Valid() bool {
	return state >= ContinuationGrantPrepared && state <= ContinuationGrantRetired
}

func (state ContinuationGrantState) Allows(next ContinuationGrantState) bool {
	if !state.Valid() || !next.Valid() {
		return false
	}
	if state == next {
		return true
	}
	switch state {
	case ContinuationGrantPrepared:
		return next == ContinuationGrantEnforcing || next == ContinuationGrantRetired
	case ContinuationGrantEnforcing:
		return next == ContinuationGrantRetired
	default:
		return false
	}
}

// FrontendContinuationAction is the bounded action grammar for a wrapped
// request. ForwardedData is checked by the existing user/operator Gate after
// this proof; the service actions are checked against their typed operation
// and committed resource tuple.
type FrontendContinuationAction uint8

const (
	FrontendActionForwardedData FrontendContinuationAction = iota + 1
	FrontendActionGatewayCatalog
	FrontendActionGatewayRequestLedger
	FrontendActionGatewayExecutionPin
	FrontendActionGatewayTransactionRecovery
	FrontendActionControllerMembership
)

func (action FrontendContinuationAction) Valid() bool {
	return action >= FrontendActionForwardedData && action <= FrontendActionControllerMembership
}

// FrontendContinuationScopeRecord is the exact scope committed for a
// connection token. Relation is deliberately retained even for group-level
// service actions so a copied grant cannot be replayed against another
// catalog relation.
type FrontendContinuationScopeRecord struct {
	Protocol    FrontendContinuationScope
	Action      FrontendContinuationAction
	Capability  Capability
	Operation   ServiceOperation
	Group       raftmember.GroupKey
	Relation    [16]byte
	IntentID    [32]byte
	FenceDigest [32]byte
}

func (scope FrontendContinuationScopeRecord) Valid() bool {
	if !scope.Protocol.Valid() || !scope.Action.Valid() || !scope.Capability.Valid() ||
		scope.Group == (raftmember.GroupKey{}) {
		return false
	}
	switch scope.Action {
	case FrontendActionForwardedData:
		return (scope.Operation == ServiceOperationForwardedRead && scope.Capability == CapabilityDataRead ||
			scope.Operation == ServiceOperationForwardedWrite && scope.Capability == CapabilityDataWrite) &&
			// Query and mutation forwarding can cover the exact routed group
			// without naming a single relation. Point reads still carry their
			// relation in this field; an internal action may never omit it.
			scope.IntentID == ([32]byte{}) && scope.FenceDigest == ([32]byte{})
	case FrontendActionGatewayCatalog:
		return scope.Capability == CapabilityTopology &&
			(scope.Operation == ServiceOperationCatalogRead || scope.Operation == ServiceOperationCatalogWrite) &&
			scope.Relation != ([16]byte{}) && scope.IntentID != ([32]byte{}) && scope.FenceDigest != ([32]byte{})
	case FrontendActionGatewayRequestLedger:
		return scope.Operation == ServiceOperationRequestLedger && scope.Capability == CapabilityRequestLedger &&
			scope.Relation != ([16]byte{}) && scope.IntentID != ([32]byte{}) && scope.FenceDigest != ([32]byte{})
	case FrontendActionGatewayExecutionPin:
		return scope.Operation == ServiceOperationExecutionPin && scope.Capability == CapabilityExecutionPin &&
			scope.Relation != ([16]byte{}) && scope.IntentID != ([32]byte{}) && scope.FenceDigest != ([32]byte{})
	case FrontendActionGatewayTransactionRecovery:
		return scope.Operation == ServiceOperationTransactionRecovery && scope.Capability == CapabilityTransactionRecovery &&
			scope.Relation != ([16]byte{}) && scope.IntentID != ([32]byte{}) && scope.FenceDigest != ([32]byte{})
	case FrontendActionControllerMembership:
		return scope.Operation == ServiceOperationMembership && scope.Capability == CapabilityMembership &&
			scope.Relation != ([16]byte{}) && scope.IntentID != ([32]byte{}) && scope.FenceDigest != ([32]byte{})
	default:
		return false
	}
}

func compareContinuationScopes(left, right FrontendContinuationScopeRecord) int {
	if left.Protocol != right.Protocol {
		if left.Protocol < right.Protocol {
			return -1
		}
		return 1
	}
	if left.Action != right.Action {
		if left.Action < right.Action {
			return -1
		}
		return 1
	}
	if left.Capability != right.Capability {
		if left.Capability < right.Capability {
			return -1
		}
		return 1
	}
	if left.Operation != right.Operation {
		if left.Operation < right.Operation {
			return -1
		}
		return 1
	}
	if result := compareContinuationGroups(left.Group, right.Group); result != 0 {
		return result
	}
	if result := bytes.Compare(left.Relation[:], right.Relation[:]); result != 0 {
		return result
	}
	if result := bytes.Compare(left.IntentID[:], right.IntentID[:]); result != 0 {
		return result
	}
	return bytes.Compare(left.FenceDigest[:], right.FenceDigest[:])
}

// CompareContinuationScopes orders the canonical scope set used by a
// persisted frontend continuation grant.  The runtime needs the same order
// when it captures a live connection cut; exposing the comparator avoids a
// second, subtly different ordering implementation at that boundary.
func CompareContinuationScopes(left, right FrontendContinuationScopeRecord) int {
	return compareContinuationScopes(left, right)
}

// compareContinuationScopeCoordinates orders the immutable resource identity
// of a scope. IntentID and FenceDigest are the catalog proof attached to that
// resource and must not change for an existing coordinate during a
// catalog-only cut advance.
func compareContinuationScopeCoordinates(left, right FrontendContinuationScopeRecord) int {
	if left.Protocol != right.Protocol {
		if left.Protocol < right.Protocol {
			return -1
		}
		return 1
	}
	if left.Action != right.Action {
		if left.Action < right.Action {
			return -1
		}
		return 1
	}
	if left.Capability != right.Capability {
		if left.Capability < right.Capability {
			return -1
		}
		return 1
	}
	if left.Operation != right.Operation {
		if left.Operation < right.Operation {
			return -1
		}
		return 1
	}
	if result := compareContinuationGroups(left.Group, right.Group); result != 0 {
		return result
	}
	return bytes.Compare(left.Relation[:], right.Relation[:])
}

func sameContinuationScopeCoordinates(left, right FrontendContinuationScopeRecord) bool {
	return compareContinuationScopeCoordinates(left, right) == 0
}

func sameContinuationScope(left, right FrontendContinuationScopeRecord) bool {
	return compareContinuationScopes(left, right) == 0
}

func compareContinuationGroups(left, right raftmember.GroupKey) int {
	if result := bytes.Compare(left.ClusterID[:], right.ClusterID[:]); result != 0 {
		return result
	}
	if result := bytes.Compare(left.ClusterIncarnation[:], right.ClusterIncarnation[:]); result != 0 {
		return result
	}
	if left.TopologyRecoveryEpoch != right.TopologyRecoveryEpoch {
		if left.TopologyRecoveryEpoch < right.TopologyRecoveryEpoch {
			return -1
		}
		return 1
	}
	if result := bytes.Compare(left.ShardIncarnation[:], right.ShardIncarnation[:]); result != 0 {
		return result
	}
	return bytes.Compare(left.GroupID[:], right.GroupID[:])
}

// FrontendContinuationEnvelope is supplied by a connection owner and carries
// no identity authority. The receiver compares every field with its
// committed grant and then decodes the actual request into the same scope
// record before admitting it.
type FrontendContinuationEnvelope struct {
	GrantDigest [32]byte
	ConnToken   FrontendConnToken
	Scope       FrontendContinuationScopeRecord
}

func (envelope FrontendContinuationEnvelope) Valid() bool {
	return envelope.GrantDigest != ([32]byte{}) && envelope.ConnToken != (FrontendConnToken{}) && envelope.Scope.Valid()
}

// CommittedFrontendContinuationGrant is the immutable accepted-connection
// proof for one catalog drain. Forwarded resource scopes live on the enclosing
// ServiceDirectoryCut because the catalog may add an exact resource while the
// accepted connection token remains unchanged.
type CommittedFrontendContinuationGrant struct {
	GrantDigest              [32]byte
	TrustDomain              rafttransport.TrustDomain
	PhysicalNode             rafttransport.NodeID
	PhysicalIncarnation      uint64
	PeerKeyDigest            [32]byte
	GatewayServiceID         rafttransport.NodeID
	GatewaySessionID         [16]byte
	GatewaySessionRevision   uint64
	DrainID                  [32]byte
	AdmissionEpoch           uint64
	AcceptedConnectionTokens []FrontendConnToken
	// AcceptedConnectionProtocols binds each token to the frontend origin
	// that admitted it. Parallel slices are kept fixed-width so the token
	// itself remains unmodified and protocol cross-replay is impossible.
	AcceptedConnectionProtocols []FrontendContinuationScope
	AdmissionClosedProofDigest  [32]byte
	Revision                    uint64
	State                       ContinuationGrantState
}

var ErrInvalidContinuationGrant = errors.New("serviceauthz: invalid committed continuation grant")

const (
	AbsoluteMaxContinuationTokens = 65536
	AbsoluteMaxContinuationScopes = 65536
)

func (grant CommittedFrontendContinuationGrant) Valid() bool {
	if grant.GrantDigest == ([32]byte{}) || grant.TrustDomain.ClusterID == ([16]byte{}) ||
		grant.TrustDomain.ClusterIncarnation == ([16]byte{}) || grant.PhysicalNode == (rafttransport.NodeID{}) ||
		grant.PhysicalIncarnation == 0 || grant.PeerKeyDigest == ([32]byte{}) ||
		grant.GatewayServiceID == (rafttransport.NodeID{}) || grant.GatewaySessionID == ([16]byte{}) ||
		grant.GatewaySessionRevision == 0 || grant.DrainID == ([32]byte{}) || grant.AdmissionEpoch == 0 ||
		grant.AdmissionClosedProofDigest == ([32]byte{}) || grant.Revision == 0 || !grant.State.Valid() ||
		len(grant.AcceptedConnectionTokens) == 0 || len(grant.AcceptedConnectionTokens) > AbsoluteMaxContinuationTokens ||
		len(grant.AcceptedConnectionProtocols) != len(grant.AcceptedConnectionTokens) {
		return false
	}
	for index, token := range grant.AcceptedConnectionTokens {
		if token == (FrontendConnToken{}) || index > 0 && bytes.Compare(grant.AcceptedConnectionTokens[index-1][:], token[:]) >= 0 {
			return false
		}
		if !grant.AcceptedConnectionProtocols[index].Valid() {
			return false
		}
	}
	return grant.GrantDigest == grant.Digest()
}

type continuationDigestWorkspace struct {
	h   hash.Hash
	sum [sha256.Size]byte
	buf [1024]byte
}

var continuationDigestPool = sync.Pool{
	New: func() any {
		return &continuationDigestWorkspace{h: sha256.New()}
	},
}

const continuationDigestDomain = "vibedb/serviceauthz/frontend-continuation/v1\x00"

// Digest computes the canonical committed grant identity. GrantDigest itself
// is excluded so NewCommittedFrontendContinuationGrant can fill it once.
func (grant CommittedFrontendContinuationGrant) Digest() [32]byte {
	const fixedHeaderBytes = len(continuationDigestDomain) + 16 + 16 + 16 + 8 + 32 + 16 + 16 + 8 + 32 + 8 + 32 + 8 + 8
	nTokens := len(grant.AcceptedConnectionTokens)
	nProtos := len(grant.AcceptedConnectionProtocols)
	// Fast stack path for typical grants (<= 8 tokens) avoids pool & heap entirely.
	if nTokens <= 8 && nProtos <= 8 {
		var stack [fixedHeaderBytes + 8*33]byte
		pos := copy(stack[:], continuationDigestDomain)
		pos += copy(stack[pos:], grant.TrustDomain.ClusterID[:])
		pos += copy(stack[pos:], grant.TrustDomain.ClusterIncarnation[:])
		pos += copy(stack[pos:], grant.PhysicalNode[:])
		binary.BigEndian.PutUint64(stack[pos:pos+8], grant.PhysicalIncarnation)
		pos += 8
		pos += copy(stack[pos:], grant.PeerKeyDigest[:])
		pos += copy(stack[pos:], grant.GatewayServiceID[:])
		pos += copy(stack[pos:], grant.GatewaySessionID[:])
		binary.BigEndian.PutUint64(stack[pos:pos+8], grant.GatewaySessionRevision)
		pos += 8
		pos += copy(stack[pos:], grant.DrainID[:])
		binary.BigEndian.PutUint64(stack[pos:pos+8], grant.AdmissionEpoch)
		pos += 8
		pos += copy(stack[pos:], grant.AdmissionClosedProofDigest[:])
		binary.BigEndian.PutUint64(stack[pos:pos+8], grant.Revision)
		pos += 8
		binary.BigEndian.PutUint64(stack[pos:pos+8], uint64(nTokens))
		pos += 8
		for _, token := range grant.AcceptedConnectionTokens {
			pos += copy(stack[pos:], token[:])
		}
		for _, protocol := range grant.AcceptedConnectionProtocols {
			stack[pos] = byte(protocol)
			pos++
		}
		return sha256.Sum256(stack[:pos])
	}

	ws := continuationDigestPool.Get().(*continuationDigestWorkspace)
	ws.h.Reset()
	pos := copy(ws.buf[:], continuationDigestDomain)
	pos += copy(ws.buf[pos:], grant.TrustDomain.ClusterID[:])
	pos += copy(ws.buf[pos:], grant.TrustDomain.ClusterIncarnation[:])
	pos += copy(ws.buf[pos:], grant.PhysicalNode[:])
	binary.BigEndian.PutUint64(ws.buf[pos:pos+8], grant.PhysicalIncarnation)
	pos += 8
	pos += copy(ws.buf[pos:], grant.PeerKeyDigest[:])
	pos += copy(ws.buf[pos:], grant.GatewayServiceID[:])
	pos += copy(ws.buf[pos:], grant.GatewaySessionID[:])
	binary.BigEndian.PutUint64(ws.buf[pos:pos+8], grant.GatewaySessionRevision)
	pos += 8
	pos += copy(ws.buf[pos:], grant.DrainID[:])
	binary.BigEndian.PutUint64(ws.buf[pos:pos+8], grant.AdmissionEpoch)
	pos += 8
	pos += copy(ws.buf[pos:], grant.AdmissionClosedProofDigest[:])
	binary.BigEndian.PutUint64(ws.buf[pos:pos+8], grant.Revision)
	pos += 8
	binary.BigEndian.PutUint64(ws.buf[pos:pos+8], uint64(nTokens))
	pos += 8
	// Batch tokens and protocol bytes through the pooled heap buffer so zero
	// slices escape across the hash.Hash interface.
	for _, token := range grant.AcceptedConnectionTokens {
		if pos+len(token) > len(ws.buf) {
			_, _ = ws.h.Write(ws.buf[:pos])
			pos = 0
		}
		pos += copy(ws.buf[pos:], token[:])
	}
	for i := 0; i < nProtos; {
		if pos == len(ws.buf) {
			_, _ = ws.h.Write(ws.buf[:pos])
			pos = 0
		}
		take := min(len(ws.buf)-pos, nProtos-i)
		for j := range take {
			ws.buf[pos+j] = byte(grant.AcceptedConnectionProtocols[i+j])
		}
		pos += take
		i += take
	}
	if pos > 0 {
		_, _ = ws.h.Write(ws.buf[:pos])
	}
	ws.h.Sum(ws.sum[:0])
	digest := ws.sum
	continuationDigestPool.Put(ws)
	return digest
}

func NewCommittedFrontendContinuationGrant(grant CommittedFrontendContinuationGrant) (CommittedFrontendContinuationGrant, error) {
	grant.GrantDigest = grant.Digest()
	if !grant.Valid() {
		return CommittedFrontendContinuationGrant{}, ErrInvalidContinuationGrant
	}
	return grant, nil
}

func writeU64(hash interface{ Write([]byte) (int, error) }, value uint64) {
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], value)
	_, _ = hash.Write(raw[:])
}

func cloneContinuationGrant(grant CommittedFrontendContinuationGrant) CommittedFrontendContinuationGrant {
	grant.AcceptedConnectionTokens = slices.Clone(grant.AcceptedConnectionTokens)
	grant.AcceptedConnectionProtocols = slices.Clone(grant.AcceptedConnectionProtocols)
	return grant
}

func sameContinuationGrant(left, right CommittedFrontendContinuationGrant) bool {
	return left.GrantDigest == right.GrantDigest && left.TrustDomain == right.TrustDomain &&
		left.PhysicalNode == right.PhysicalNode && left.PhysicalIncarnation == right.PhysicalIncarnation &&
		left.PeerKeyDigest == right.PeerKeyDigest && left.GatewayServiceID == right.GatewayServiceID &&
		left.GatewaySessionID == right.GatewaySessionID && left.GatewaySessionRevision == right.GatewaySessionRevision &&
		left.DrainID == right.DrainID && left.AdmissionEpoch == right.AdmissionEpoch &&
		left.AdmissionClosedProofDigest == right.AdmissionClosedProofDigest && left.Revision == right.Revision &&
		left.State == right.State && slices.Equal(left.AcceptedConnectionTokens, right.AcceptedConnectionTokens) &&
		slices.Equal(left.AcceptedConnectionProtocols, right.AcceptedConnectionProtocols)
}

func continuationTokenIndex(tokens []FrontendConnToken, want FrontendConnToken) (int, bool) {
	index, found := slices.BinarySearchFunc(tokens, want, func(left FrontendConnToken, right FrontendConnToken) int {
		return bytes.Compare(left[:], right[:])
	})
	return index, found && index >= 0
}

func containsContinuationScope(scopes []FrontendContinuationScopeRecord, want FrontendContinuationScopeRecord) bool {
	index, found := slices.BinarySearchFunc(scopes, want, func(left, right FrontendContinuationScopeRecord) int {
		return compareContinuationScopes(left, right)
	})
	return found && index >= 0 && sameContinuationScope(scopes[index], want)
}

// grantMatchesBinding ties a continuation grant to the exact directory
// binding that owns the accepted frontend connections.  The grant is never a
// bearer token: every identity and lifecycle coordinate is checked against
// the current committed binding before a request can use it.
func grantMatchesBinding(grant CommittedFrontendContinuationGrant, binding ServiceBinding) bool {
	if !grant.Valid() || !binding.Valid() {
		return false
	}
	return grantMatchesBindingFields(grant, binding)
}

func grantMatchesBindingFields(grant CommittedFrontendContinuationGrant, binding ServiceBinding) bool {
	if !binding.Valid() ||
		grant.GatewayServiceID != binding.Principal ||
		grant.PhysicalNode != binding.PhysicalNode ||
		grant.PhysicalIncarnation != binding.PhysicalIncarnation ||
		grant.PeerKeyDigest != binding.KeyDigest ||
		grant.GatewaySessionID != binding.SessionID ||
		grant.GatewaySessionRevision != binding.SessionRevision ||
		binding.Roles&ServiceRoleGateway == 0 {
		return false
	}
	switch grant.State {
	case ContinuationGrantPrepared:
		return binding.Lifecycle == ServiceActive
	case ContinuationGrantEnforcing:
		return binding.Lifecycle == ServiceDraining
	case ContinuationGrantRetired:
		return binding.Lifecycle == ServiceDraining || binding.Lifecycle == ServiceDecommissioned
	default:
		return false
	}
}

func validContinuationTransition(prior, next CommittedFrontendContinuationGrant) bool {
	if !prior.Valid() || !next.Valid() || prior.GrantDigest != next.GrantDigest ||
		prior.TrustDomain != next.TrustDomain || prior.PhysicalNode != next.PhysicalNode ||
		prior.PhysicalIncarnation != next.PhysicalIncarnation || prior.PeerKeyDigest != next.PeerKeyDigest ||
		prior.GatewayServiceID != next.GatewayServiceID || prior.GatewaySessionID != next.GatewaySessionID ||
		prior.GatewaySessionRevision != next.GatewaySessionRevision || prior.DrainID != next.DrainID ||
		prior.AdmissionEpoch != next.AdmissionEpoch ||
		prior.AdmissionClosedProofDigest != next.AdmissionClosedProofDigest || prior.Revision != next.Revision ||
		!slices.Equal(prior.AcceptedConnectionTokens, next.AcceptedConnectionTokens) ||
		!slices.Equal(prior.AcceptedConnectionProtocols, next.AcceptedConnectionProtocols) {
		return false
	}
	return prior.State.Allows(next.State)
}

// CheckFrontendContinuation validates a wrapped request against the current
// committed grant.  ForwardedData only proves the service-to-service drain
// boundary; the caller must still run the existing user/operator Gate for the
// forwarded authority.  Service actions remain constrained by their exact
// committed scope tuple.
func (gate *ServiceDirectoryGate) CheckFrontendContinuation(
	peer AuthenticatedPeer, policyGeneration uint64, envelope FrontendContinuationEnvelope,
	actual FrontendContinuationScopeRecord,
) DecisionCode {
	if gate == nil || !envelope.Valid() || !actual.Valid() ||
		!sameContinuationScope(envelope.Scope, actual) {
		return DecisionDenyCapability
	}
	state, binding, ok := gate.lookup(peer)
	if !ok {
		return DecisionDenyNoPrincipal
	}
	return state.checkFrontendContinuation(binding, peer, policyGeneration, envelope, actual)
}

// All parts of a request decision must use this same immutable publication.
// Reloading the gate between checking a grant and its Active service fences
// can combine two individually denying cuts into an allowed request.
func (state *directoryState) checkFrontendContinuation(
	binding *ServiceBinding, peer AuthenticatedPeer, policyGeneration uint64,
	envelope FrontendContinuationEnvelope, actual FrontendContinuationScopeRecord,
) DecisionCode {
	if !envelope.Valid() || !actual.Valid() || !sameContinuationScope(envelope.Scope, actual) {
		return DecisionDenyCapability
	}
	if policyGeneration == 0 || policyGeneration != state.cut.PolicyGeneration ||
		binding.Roles&ServiceRoleGateway == 0 {
		return DecisionDenyNoPrincipal
	}
	grant, found := state.lookupContinuationPtr(envelope.GrantDigest)
	if !found || grant.State == ContinuationGrantRetired ||
		grant.TrustDomain != peer.Identity.TrustDomain ||
		grant.GatewayServiceID != peer.Identity.Node || grant.PeerKeyDigest != peer.KeyDigest ||
		grant.GatewaySessionID != binding.SessionID || grant.GatewaySessionRevision != binding.SessionRevision {
		return DecisionDenyCapability
	}
	tokenIndex, tokenFound := continuationTokenIndex(grant.AcceptedConnectionTokens, envelope.ConnToken)
	// The owned grant was validated before this cut was published. Rehashing
	// every token and scope per request would make admission linear in the
	// entire drain roster rather than the two binary searches below.
	if !tokenFound || tokenIndex >= len(grant.AcceptedConnectionProtocols) ||
		grant.AcceptedConnectionProtocols[tokenIndex] != envelope.Scope.Protocol ||
		(actual.Action == FrontendActionForwardedData && !containsContinuationScope(state.cut.ForwardedScopes, actual)) {
		return DecisionDenyCapability
	}
	if !grantMatchesBindingFields(*grant, *binding) {
		return DecisionDenyCapability
	}
	return DecisionAllow
}

// IsActiveGateway reports the lifecycle state already checked by the
// directory. It lets adapters require the narrower InternalFences for a
// Prepared grant while leaving an Enforcing Draining grant to its exact
// committed continuation scope.
func (gate *ServiceDirectoryGate) IsActiveGateway(peer AuthenticatedPeer, policyGeneration uint64) bool {
	state, binding, ok := gate.lookup(peer)
	return ok && policyGeneration != 0 && policyGeneration == state.cut.PolicyGeneration &&
		binding.Roles&ServiceRoleGateway != 0 && binding.Lifecycle == ServiceActive
}

// CheckInternalFrontendContinuation applies the complete internal-service
// boundary for one wrapped request. The immutable accepted proof is followed
// by the binding's exact current InternalFence in every lifecycle state;
// ForwardedScopes is reserved for end-user data resources.
func (gate *ServiceDirectoryGate) CheckInternalFrontendContinuation(
	peer AuthenticatedPeer, authority Authority, envelope FrontendContinuationEnvelope,
	actual FrontendContinuationScopeRecord,
) DecisionCode {
	if actual.Action == FrontendActionForwardedData || authority.Node != peer.Identity.Node {
		return DecisionDenyCapability
	}
	state, binding, ok := gate.lookup(peer)
	if !ok {
		return DecisionDenyNoPrincipal
	}
	if decision := state.checkFrontendContinuation(binding, peer, authority.Generation, envelope, actual); decision != DecisionAllow {
		return decision
	}
	if state.checkInternalScope(binding, peer, authority, actual) != DecisionAllow {
		return DecisionDenyCapability
	}
	return DecisionAllow
}

// CheckInternalScope adapts a trusted decoded continuation scope to the
// closed ServiceRequest grammar. It fills the current gateway session from
// the committed binding instead of accepting session fields from the wire.
// ForwardedData is intentionally rejected here; its user authority remains
// the existing Gate check after CheckFrontendContinuation succeeds.
func (gate *ServiceDirectoryGate) CheckInternalScope(
	peer AuthenticatedPeer, authority Authority, scope FrontendContinuationScopeRecord,
) DecisionCode {
	if gate == nil || !scope.Valid() || scope.Action == FrontendActionForwardedData {
		return DecisionDenyCapability
	}
	state, binding, ok := gate.lookup(peer)
	if !ok {
		return DecisionDenyNoPrincipal
	}
	return state.checkInternalScope(binding, peer, authority, scope)
}

// ServiceCutRefreshNeeded reports whether a denied request has a valid
// service identity and immutable continuation proof but is missing only the
// exact resource fence from the receiver's current cut. It deliberately does
// not classify unknown principals, keys, grant digests, tokens, protocols, or
// mutated continuation envelopes as refreshable: those requests remain hard
// denies and must never cause a source read.
//
// A nil envelope describes a gateway-owned internal request. The scope is
// still derived from the closed native request by the caller, so this method
// only decides whether the current binding lacks that exact internal fence.
func (gate *ServiceDirectoryGate) ServiceCutRefreshNeeded(
	peer AuthenticatedPeer, authority Authority,
	envelope *FrontendContinuationEnvelope, actual FrontendContinuationScopeRecord,
) bool {
	if gate == nil || !actual.Valid() {
		return false
	}
	state, binding, ok := gate.lookup(peer)
	if !ok || !authority.Valid() ||
		authority.Generation != state.cut.PolicyGeneration {
		return false
	}
	if envelope != nil {
		if !envelope.Valid() || !sameContinuationScope(envelope.Scope, actual) {
			return false
		}
		grant, found := state.lookupContinuationPtr(envelope.GrantDigest)
		if !found || grant.State == ContinuationGrantRetired ||
			grant.TrustDomain != peer.Identity.TrustDomain ||
			grant.GatewayServiceID != peer.Identity.Node || grant.PeerKeyDigest != peer.KeyDigest ||
			grant.GatewaySessionID != binding.SessionID || grant.GatewaySessionRevision != binding.SessionRevision {
			return false
		}
		tokenIndex, tokenFound := continuationTokenIndex(grant.AcceptedConnectionTokens, envelope.ConnToken)
		if !tokenFound || tokenIndex >= len(grant.AcceptedConnectionProtocols) ||
			grant.AcceptedConnectionProtocols[tokenIndex] != envelope.Scope.Protocol ||
			!grantMatchesBindingFields(*grant, *binding) {
			return false
		}
		if actual.Action == FrontendActionForwardedData {
			return !containsContinuationScope(state.cut.ForwardedScopes, actual)
		}
		if authority.Node != peer.Identity.Node {
			return false
		}
		return state.serviceCutRefreshNeededInternal(binding, peer, authority, actual)
	}
	if actual.Action == FrontendActionForwardedData {
		return false
	}
	if authority.Node != peer.Identity.Node {
		return false
	}
	return state.serviceCutRefreshNeededInternal(binding, peer, authority, actual)
}

// serviceCutRefreshNeededInternal narrows the refreshable miss to a current
// Active/Draining service binding with a closed internal action grammar. Once
// those immutable identity and lifecycle checks pass, the only remaining
// denial this helper recognizes is absence of the exact committed fence.
func (state *directoryState) serviceCutRefreshNeededInternal(
	binding *ServiceBinding, peer AuthenticatedPeer, authority Authority,
	scope FrontendContinuationScopeRecord,
) bool {
	if authority.Node != peer.Identity.Node || authority.Generation != state.cut.PolicyGeneration ||
		!scope.Valid() || scope.Action == FrontendActionForwardedData {
		return false
	}
	action, operation, ok := internalScopeAction(scope)
	if !ok || !roleAllowsAction(*binding, action) {
		return false
	}
	switch action {
	case ServiceActionControllerMembership:
		if binding.Roles&ServiceRoleController == 0 || binding.Lifecycle != ServiceActive {
			return false
		}
	case ServiceActionGatewayCatalogRead, ServiceActionGatewayCatalogWrite,
		ServiceActionGatewayRequestLedger, ServiceActionGatewayExecutionPin,
		ServiceActionGatewayTransactionRecovery:
		if binding.Roles&ServiceRoleGateway == 0 ||
			(binding.Lifecycle != ServiceActive && binding.Lifecycle != ServiceDraining) {
			return false
		}
	default:
		return false
	}
	request := ServiceRequest{Action: action, Capability: scope.Capability, Operation: operation,
		Group: scope.Group, Relation: scope.Relation, IntentID: scope.IntentID, FenceDigest: scope.FenceDigest}
	if binding.Roles&ServiceRoleGateway != 0 {
		request.SessionID, request.SessionRevision = binding.SessionID, binding.SessionRevision
	}
	return !binding.allowsInternalFence(request.fence())
}

func (state *directoryState) checkInternalScope(
	binding *ServiceBinding, peer AuthenticatedPeer, authority Authority, scope FrontendContinuationScopeRecord,
) DecisionCode {
	if authority.Generation != state.cut.PolicyGeneration || authority.Node != peer.Identity.Node {
		return DecisionDenyNoPrincipal
	}
	action, operation, ok := internalScopeAction(scope)
	if !ok {
		return DecisionDenyCapability
	}
	request := ServiceRequest{Action: action, Capability: scope.Capability, Operation: operation,
		Group: scope.Group, Relation: scope.Relation, IntentID: scope.IntentID, FenceDigest: scope.FenceDigest}
	if binding.Roles&ServiceRoleGateway != 0 {
		request.SessionID, request.SessionRevision = binding.SessionID, binding.SessionRevision
	}
	return state.checkInternal(binding, peer, authority, request)
}

func internalScopeAction(scope FrontendContinuationScopeRecord) (ServiceAction, ServiceOperation, bool) {
	switch scope.Action {
	case FrontendActionGatewayCatalog:
		if scope.Operation == ServiceOperationCatalogRead {
			return ServiceActionGatewayCatalogRead, ServiceOperationCatalogRead, true
		}
		if scope.Operation == ServiceOperationCatalogWrite {
			return ServiceActionGatewayCatalogWrite, ServiceOperationCatalogWrite, true
		}
	case FrontendActionGatewayRequestLedger:
		return ServiceActionGatewayRequestLedger, ServiceOperationRequestLedger, true
	case FrontendActionGatewayExecutionPin:
		return ServiceActionGatewayExecutionPin, ServiceOperationExecutionPin, true
	case FrontendActionGatewayTransactionRecovery:
		return ServiceActionGatewayTransactionRecovery, ServiceOperationTransactionRecovery, true
	case FrontendActionControllerMembership:
		return ServiceActionControllerMembership, ServiceOperationMembership, true
	}
	return 0, 0, false
}
