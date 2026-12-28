//go:build !norepl

package serviceauthz

import (
	"bytes"
	"encoding/binary"
	"slices"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

type directoryState struct {
	cut               ServiceDirectoryCut
	bindingSlots      []int32 // 1-based index into cut.Bindings (0 = empty)
	continuationSlots []int32 // 1-based index into cut.ContinuationGrants (0 = empty)
}

func hashNodeID(node rafttransport.NodeID) uint64 {
	h := binary.LittleEndian.Uint64(node[:8]) ^ binary.LittleEndian.Uint64(node[8:])
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return h
}

func buildSlots[T any](items []T, hash func(*T) uint64) []int32 {
	if len(items) <= 4 {
		return nil
	}
	size := 16
	for size < len(items)*2 {
		size <<= 1
	}
	slots := make([]int32, size)
	mask := uint64(size - 1)
	for i := range items {
		pos := hash(&items[i]) & mask
		for slots[pos] != 0 {
			pos = (pos + 1) & mask
		}
		slots[pos] = int32(i + 1)
	}
	return slots
}

func hashBindingPrincipal(b *ServiceBinding) uint64 { return hashNodeID(b.Principal) }

// GrantDigest is SHA-256, so the low word is already uniformly distributed.
func hashGrantDigest(g *CommittedFrontendContinuationGrant) uint64 {
	return binary.LittleEndian.Uint64(g.GrantDigest[:8])
}

func (state *directoryState) lookupBindingPtr(node rafttransport.NodeID) (*ServiceBinding, bool) {
	bindings := state.cut.Bindings
	if len(state.bindingSlots) == 0 {
		for i := range bindings {
			if bindings[i].Principal == node {
				return &bindings[i], true
			}
		}
		return nil, false
	}
	slots := state.bindingSlots
	mask := uint64(len(slots) - 1)
	for pos := hashNodeID(node) & mask; ; pos = (pos + 1) & mask {
		ref := slots[pos]
		if ref == 0 {
			return nil, false
		}
		b := &bindings[ref-1]
		if b.Principal == node {
			return b, true
		}
	}
}

func (state *directoryState) lookupContinuationPtr(digest [32]byte) (*CommittedFrontendContinuationGrant, bool) {
	grants := state.cut.ContinuationGrants
	if len(state.continuationSlots) == 0 {
		for i := range grants {
			if grants[i].GrantDigest == digest {
				return &grants[i], true
			}
		}
		return nil, false
	}
	slots := state.continuationSlots
	mask := uint64(len(slots) - 1)
	for pos := binary.LittleEndian.Uint64(digest[:8]) & mask; ; pos = (pos + 1) & mask {
		ref := slots[pos]
		if ref == 0 {
			return nil, false
		}
		g := &grants[ref-1]
		if g.GrantDigest == digest {
			return g, true
		}
	}
}

// ServiceDirectoryGate atomically publishes complete committed cuts. It does
// not replace Gate and never mutates the operator/user Policy.
type ServiceDirectoryGate struct {
	current atomic.Pointer[directoryState]
}

func NewServiceDirectoryGate(cut ServiceDirectoryCut) (*ServiceDirectoryGate, error) {
	state, err := newDirectoryState(cut)
	if err != nil {
		return nil, err
	}
	gate := new(ServiceDirectoryGate)
	gate.current.Store(state)
	return gate, nil
}

func newDirectoryState(cut ServiceDirectoryCut) (*directoryState, error) {
	owned := slices.Clone(cut.Bindings)
	// Cuts are canonicalized here so readers never observe caller-owned slices.
	for index := range owned {
		owned[index] = cloneServiceBinding(owned[index])
	}
	slices.SortFunc(owned, func(left, right ServiceBinding) int {
		return bytes.Compare(left.Principal[:], right.Principal[:])
	})
	cut.Bindings = owned
	scopes := slices.Clone(cut.ForwardedScopes)
	slices.SortFunc(scopes, CompareContinuationScopes)
	cut.ForwardedScopes = scopes
	replacements := slices.Clone(cut.Replacements)
	slices.SortFunc(replacements, compareServiceBindingReplacements)
	cut.Replacements = replacements
	grants := slices.Clone(cut.ContinuationGrants)
	for index := range grants {
		grants[index] = cloneContinuationGrant(grants[index])
	}
	slices.SortFunc(grants, func(left, right CommittedFrontendContinuationGrant) int {
		return bytes.Compare(left.GrantDigest[:], right.GrantDigest[:])
	})
	cut.ContinuationGrants = grants
	if !cut.Valid() {
		return nil, ErrInvalidServiceDirectory
	}
	state := &directoryState{
		cut:               cut,
		bindingSlots:      buildSlots(owned, hashBindingPrincipal),
		continuationSlots: buildSlots(grants, hashGrantDigest),
	}
	if len(cut.Replacements) > 0 {
		seenReplacementPrior := make(map[ServiceBindingIdentity]struct{}, len(cut.Replacements))
		for _, replacement := range cut.Replacements {
			nextBinding, found := state.lookupBindingPtr(replacement.Next.Principal)
			if !found || nextBinding.Identity() != replacement.Next {
				return nil, ErrInvalidServiceDirectory
			}
			if _, duplicate := seenReplacementPrior[replacement.Prior]; duplicate {
				return nil, ErrInvalidServiceDirectory
			}
			seenReplacementPrior[replacement.Prior] = struct{}{}
		}
	}
	for _, grant := range cut.ContinuationGrants {
		binding, found := state.lookupBindingPtr(grant.GatewayServiceID)
		if !found || grant.TrustDomain != cut.TrustDomain || !grantMatchesBindingFields(grant, *binding) {
			return nil, ErrInvalidServiceDirectory
		}
	}
	return state, nil
}

func (gate *ServiceDirectoryGate) Revision() uint64 {
	if gate == nil {
		return 0
	}
	state := gate.current.Load()
	if state == nil {
		return 0
	}
	return state.cut.Revision
}

func (gate *ServiceDirectoryGate) PolicyGeneration() uint64 {
	if gate == nil {
		return 0
	}
	state := gate.current.Load()
	if state == nil {
		return 0
	}
	return state.cut.PolicyGeneration
}

// ManagedPrincipal reports whether a NodeID is present in the committed
// directory, including a Decommissioned tombstone. Callers use this to stop
// the legacy Policy from resurrecting a retired service principal when it is
// named as a forwarded authority.
func (gate *ServiceDirectoryGate) ManagedPrincipal(node rafttransport.NodeID) bool {
	if gate == nil || node == (rafttransport.NodeID{}) {
		return false
	}
	state := gate.current.Load()
	if state == nil {
		return false
	}
	_, found := state.lookupBindingPtr(node)
	return found
}

func (gate *ServiceDirectoryGate) Cut() (ServiceDirectoryCut, bool) {
	if gate == nil {
		return ServiceDirectoryCut{}, false
	}
	state := gate.current.Load()
	if state == nil {
		return ServiceDirectoryCut{}, false
	}
	cut := state.cut
	cut.Bindings = slices.Clone(cut.Bindings)
	for index := range cut.Bindings {
		cut.Bindings[index] = cloneServiceBinding(cut.Bindings[index])
	}
	cut.ContinuationGrants = slices.Clone(cut.ContinuationGrants)
	for index := range cut.ContinuationGrants {
		cut.ContinuationGrants[index] = cloneContinuationGrant(cut.ContinuationGrants[index])
	}
	cut.ForwardedScopes = slices.Clone(cut.ForwardedScopes)
	cut.Replacements = slices.Clone(cut.Replacements)
	return cut, true
}

// ApplyCommittedCut publishes one complete, newer cut. A same-revision
// replay is accepted only when every byte of the immutable cut matches. A
// prior managed principal may not disappear from a later cut; callers must
// publish its Decommissioned tombstone instead.
func (gate *ServiceDirectoryGate) ApplyCommittedCut(cut ServiceDirectoryCut) error {
	if gate == nil {
		return ErrInvalidServiceDirectory
	}
	next, err := newDirectoryState(cut)
	if err != nil {
		return err
	}
	for {
		prior := gate.current.Load()
		if prior == nil {
			if gate.current.CompareAndSwap(nil, next) {
				return nil
			}
			continue
		}
		if next.cut.TrustDomain != prior.cut.TrustDomain ||
			next.cut.PolicyGeneration != prior.cut.PolicyGeneration ||
			next.cut.Revision < prior.cut.Revision || next.cut.CatalogGeneration < prior.cut.CatalogGeneration {
			return ErrServiceDirectoryStale
		}
		if next.cut.Revision == prior.cut.Revision && next.cut.CatalogGeneration == prior.cut.CatalogGeneration {
			if sameDirectoryCut(prior.cut, next.cut) {
				return nil
			}
			return ErrServiceDirectoryStale
		}
		if next.cut.Revision == prior.cut.Revision {
			// A catalog-only advance may change internal resource grants, but
			// cannot change principals, sessions, lifecycle, or drain grants. An
			// existing forwarded resource coordinate remains bound to its original
			// catalog proof; only exact resources may be added or retired.
			priorDirectory, nextDirectory := prior.cut, next.cut
			if len(priorDirectory.Bindings) != len(nextDirectory.Bindings) {
				return ErrInvalidServiceDirectory
			}
			priorDirectory.CatalogGeneration = nextDirectory.CatalogGeneration
			priorDirectory.Bindings = slices.Clone(prior.cut.Bindings)
			for index := range priorDirectory.Bindings {
				priorDirectory.Bindings[index].InternalFences = nextDirectory.Bindings[index].InternalFences
			}
			priorDirectory.Replacements = slices.Clone(prior.cut.Replacements)
			priorDirectory.ForwardedScopes = slices.Clone(nextDirectory.ForwardedScopes)
			if !forwardedScopeProofsStable(prior.cut.ForwardedScopes, nextDirectory.ForwardedScopes) {
				return ErrInvalidServiceDirectory
			}
			if !sameDirectoryCut(priorDirectory, nextDirectory) {
				return ErrInvalidServiceDirectory
			}
		}
		for _, priorBinding := range prior.cut.Bindings {
			nextBinding, found := next.lookupBindingPtr(priorBinding.Principal)
			if !found {
				if !replacementMatchesPrior(next.cut.Replacements, priorBinding) {
					return ErrInvalidServiceDirectory
				}
				continue
			}
			if !validBindingTransition(priorBinding, *nextBinding) &&
				!replacementMatchesBindings(next.cut.Replacements, priorBinding, *nextBinding) {
				return ErrInvalidServiceDirectory
			}
		}
		for _, replacement := range next.cut.Replacements {
			priorBinding, found := prior.lookupBindingPtr(replacement.Prior.Principal)
			if !found || priorBinding.Identity() != replacement.Prior {
				return ErrInvalidServiceDirectory
			}
		}
		for _, priorGrant := range prior.cut.ContinuationGrants {
			nextGrant, found := next.lookupContinuationPtr(priorGrant.GrantDigest)
			// Terminal proof compaction removes only a Retired child. A receiver
			// that already saw it keeps its deny-only state; a fresh/restarted
			// receiver has no matching grant and also denies the token. No live
			// continuation authority can disappear through this exception.
			if !found && priorGrant.State == ContinuationGrantRetired {
				continue
			}
			// A receiver may have installed Enforcing and then missed the
			// Retired cut while the terminal child was compacted.  Accept that
			// one transition only when the newer authoritative cut still carries
			// the exact same physical/principal/session identity as a
			// Decommissioned tombstone.  The grant is deliberately dropped, so
			// the saved envelope becomes a deny on the very next lookup.
			if !found && priorGrant.State == ContinuationGrantEnforcing {
				if nextBinding, bindingFound := next.lookupBindingPtr(priorGrant.GatewayServiceID); bindingFound &&
					terminalCompactionMatchesEnforcingGrant(priorGrant, *nextBinding, next.cut.TrustDomain) {
					continue
				}
			}
			if !found || !validContinuationTransition(priorGrant, *nextGrant) {
				return ErrInvalidServiceDirectory
			}
		}
		if gate.current.CompareAndSwap(prior, next) {
			return nil
		}
	}
}

// forwardedScopeProofsStable validates the catalog-only advance rule. The
// resource inventory may add or remove exact coordinates, but a coordinate
// already present in the prior cut cannot be relabeled with a new intent or
// fence digest under the same service revision. Both slices are strictly
// sorted by coordinate (enforced by newDirectoryState / cut.Valid).
func forwardedScopeProofsStable(prior, next []FrontendContinuationScopeRecord) bool {
	i, j := 0, 0
	for i < len(prior) && j < len(next) {
		switch c := compareContinuationScopeCoordinates(prior[i], next[j]); {
		case c < 0:
			i++
		case c > 0:
			j++
		default:
			if prior[i].IntentID != next[j].IntentID || prior[i].FenceDigest != next[j].FenceDigest {
				return false
			}
			i++
			j++
		}
	}
	return true
}

func validBindingTransition(prior, next ServiceBinding) bool {
	if prior.Principal != next.Principal || prior.PhysicalNode != next.PhysicalNode ||
		prior.PhysicalIncarnation != next.PhysicalIncarnation || prior.KeyDigest != next.KeyDigest ||
		prior.Roles != next.Roles || prior.GatewayIncarnation != next.GatewayIncarnation {
		return false
	}
	if !prior.Lifecycle.Allows(next.Lifecycle) {
		return false
	}
	if prior.Roles&ServiceRoleGateway != 0 {
		if prior.SessionID == next.SessionID {
			if prior.SessionRevision != next.SessionRevision || prior.ParticipantDigest != next.ParticipantDigest {
				return false
			}
		} else if next.SessionRevision <= prior.SessionRevision {
			return false
		}
	}
	return true
}

func replacementMatchesBindings(
	replacements []ServiceBindingReplacement, prior, next ServiceBinding,
) bool {
	priorIdentity, nextIdentity := prior.Identity(), next.Identity()
	for _, replacement := range replacements {
		if replacement.Prior == priorIdentity && replacement.Next == nextIdentity && replacement.Valid() {
			return true
		}
	}
	return false
}

func replacementMatchesPrior(
	replacements []ServiceBindingReplacement, prior ServiceBinding,
) bool {
	priorIdentity := prior.Identity()
	for _, replacement := range replacements {
		if replacement.Prior == priorIdentity && replacement.Valid() {
			return true
		}
	}
	return false
}

func terminalCompactionMatchesEnforcingGrant(
	grant CommittedFrontendContinuationGrant, binding ServiceBinding, trustDomain rafttransport.TrustDomain,
) bool {
	return grant.Valid() && binding.Valid() && grant.State == ContinuationGrantEnforcing &&
		binding.Lifecycle == ServiceDecommissioned && binding.Roles&ServiceRoleGateway != 0 &&
		grant.TrustDomain == trustDomain &&
		grant.PhysicalNode == binding.PhysicalNode &&
		grant.PhysicalIncarnation == binding.PhysicalIncarnation &&
		grant.PeerKeyDigest == binding.KeyDigest && grant.GatewayServiceID == binding.Principal &&
		grant.GatewaySessionID == binding.SessionID && grant.GatewaySessionRevision == binding.SessionRevision
}

func (gate *ServiceDirectoryGate) lookup(peer AuthenticatedPeer) (*directoryState, *ServiceBinding, bool) {
	if gate == nil || !peer.Valid() {
		return nil, nil, false
	}
	state := gate.current.Load()
	if state == nil || state.cut.TrustDomain != peer.Identity.TrustDomain {
		return nil, nil, false
	}
	binding, found := state.lookupBindingPtr(peer.Identity.Node)
	if !found || binding.KeyDigest != peer.KeyDigest {
		return nil, nil, false
	}
	return state, binding, true
}

// CheckDelegate admits a TLS service principal to the forwarding boundary.
// Storage and controller principals never acquire delegation implicitly.
func (gate *ServiceDirectoryGate) CheckDelegate(
	peer AuthenticatedPeer, policyGeneration uint64, continuation ServiceFence,
) DecisionCode {
	state, binding, ok := gate.lookup(peer)
	if !ok || policyGeneration == 0 || policyGeneration != state.cut.PolicyGeneration {
		return DecisionDenyNoPrincipal
	}
	if binding.Roles&ServiceRoleGateway == 0 {
		return DecisionDenyCapability
	}
	switch binding.Lifecycle {
	case ServiceActive:
		return DecisionAllow
	case ServiceDraining:
		if continuation.validShape() && continuation.SessionID == binding.SessionID &&
			continuation.SessionRevision == binding.SessionRevision &&
			sameServiceFence(continuation, binding.DrainFence) {
			return DecisionAllow
		}
		return DecisionDenyCapability
	default:
		return DecisionDenyCapability
	}
}

// CheckGatewayPeer admits an authenticated gateway-control stream against the
// current committed service identity. It deliberately does not grant data or
// forwarding authority: request handlers still validate their closed request
// grammar and exact drain fence. A Draining gateway may keep an already
// captured control stream alive so the immutable drain protocol can settle,
// while new data delegation remains denied by CheckDelegate.
func (gate *ServiceDirectoryGate) CheckGatewayPeer(peer AuthenticatedPeer) DecisionCode {
	_, binding, ok := gate.lookup(peer)
	if !ok || binding.Roles&ServiceRoleGateway == 0 {
		return DecisionDenyNoPrincipal
	}
	switch binding.Lifecycle {
	case ServiceActive, ServiceDraining:
		return DecisionAllow
	default:
		return DecisionDenyCapability
	}
}

// CheckBootstrapPeer admits only the target physical storage identity during
// the empty-node enrollment read. It is intentionally narrower than
// CheckGatewayPeer and never accepts a gateway, controller, or decommissioned
// binding on this listener. Activation precedes replica preparation; draining
// nodes may still need to resolve an already committed enrollment on restart.
// The protocol rechecks the exact requested target and rejects cancelled intents.
func (gate *ServiceDirectoryGate) CheckBootstrapPeer(peer AuthenticatedPeer) DecisionCode {
	_, binding, ok := gate.lookup(peer)
	if !ok || binding.Roles&ServiceRoleStorage == 0 || binding.PhysicalNode != peer.Identity.Node {
		return DecisionDenyNoPrincipal
	}
	if binding.Lifecycle != ServiceJoining && binding.Lifecycle != ServiceActive && binding.Lifecycle != ServiceDraining {
		return DecisionDenyCapability
	}
	return DecisionAllow
}

// CheckInternal admits one closed internal service action. It requires a
// self-authority: forwarded end-user principals must continue through Gate.
func (gate *ServiceDirectoryGate) CheckInternal(
	peer AuthenticatedPeer, authority Authority, request ServiceRequest,
) DecisionCode {
	state, binding, ok := gate.lookup(peer)
	if !ok {
		return DecisionDenyNoPrincipal
	}
	return state.checkInternal(binding, peer, authority, request)
}

func (state *directoryState) checkInternal(
	binding *ServiceBinding, peer AuthenticatedPeer, authority Authority, request ServiceRequest,
) DecisionCode {
	if !authority.Valid() || authority.Node != peer.Identity.Node ||
		authority.Generation != state.cut.PolicyGeneration {
		return DecisionDenyNoPrincipal
	}
	if binding.Lifecycle == ServiceDecommissioned || binding.Lifecycle == ServiceJoining &&
		request.Action != ServiceActionStorageBootstrapRead {
		return DecisionDenyCapability
	}
	if !validInternalRequest(request) || !roleAllowsAction(*binding, request.Action) {
		return DecisionDenyCapability
	}
	if !binding.allowsInternalFence(request.fence()) {
		return DecisionDenyCapability
	}
	switch request.Action {
	case ServiceActionStorageBootstrapRead:
		if binding.PhysicalNode != peer.Identity.Node ||
			binding.Lifecycle != ServiceJoining && binding.Lifecycle != ServiceActive {
			return DecisionDenyCapability
		}
	case ServiceActionControllerMembership:
		if binding.Lifecycle != ServiceActive {
			return DecisionDenyCapability
		}
	default:
		if binding.Lifecycle != ServiceActive && binding.Lifecycle != ServiceDraining ||
			request.SessionID != binding.SessionID || request.SessionRevision != binding.SessionRevision {
			return DecisionDenyCapability
		}
		// Draining keeps the service's exact committed internal resource fences
		// available for cleanup and recovery. DrainFence remains a separate
		// frontend-admission fence; requiring every catalog/ledger/pin request
		// to equal it would reduce owner work to one synthetic resource and
		// strand the gateway before it can complete retirement.
	}
	return DecisionAllow
}

func (binding ServiceBinding) allowsInternalFence(request ServiceFence) bool {
	fences := binding.InternalFences
	if len(fences) <= 8 {
		for _, fence := range fences {
			if sameServiceFence(fence, request) {
				return true
			}
		}
		return false
	}
	_, found := slices.BinarySearchFunc(fences, request, compareServiceFences)
	return found
}

func roleAllowsAction(binding ServiceBinding, action ServiceAction) bool {
	switch action {
	case ServiceActionStorageBootstrapRead:
		return binding.Roles&ServiceRoleStorage != 0
	case ServiceActionControllerMembership:
		return binding.Roles&ServiceRoleController != 0
	case ServiceActionGatewayCatalogRead, ServiceActionGatewayCatalogWrite,
		ServiceActionGatewayRequestLedger, ServiceActionGatewayExecutionPin,
		ServiceActionGatewayTransactionRecovery:
		return binding.Roles&ServiceRoleGateway != 0
	default:
		return false
	}
}

func validInternalRequest(request ServiceRequest) bool {
	if !request.Action.Valid() || !request.Operation.Valid() || request.Group == (raftmember.GroupKey{}) ||
		request.IntentID == ([32]byte{}) || request.FenceDigest == ([32]byte{}) {
		return false
	}
	var wantOperation ServiceOperation
	var wantCapability Capability
	switch request.Action {
	case ServiceActionStorageBootstrapRead:
		wantOperation, wantCapability = ServiceOperationBootstrapMetadata, CapabilityDataRead
	case ServiceActionGatewayCatalogRead:
		wantOperation, wantCapability = ServiceOperationCatalogRead, CapabilityTopology
	case ServiceActionGatewayCatalogWrite:
		wantOperation, wantCapability = ServiceOperationCatalogWrite, CapabilityTopology
	case ServiceActionGatewayRequestLedger:
		wantOperation, wantCapability = ServiceOperationRequestLedger, CapabilityRequestLedger
	case ServiceActionGatewayExecutionPin:
		wantOperation, wantCapability = ServiceOperationExecutionPin, CapabilityExecutionPin
	case ServiceActionGatewayTransactionRecovery:
		wantOperation, wantCapability = ServiceOperationTransactionRecovery, CapabilityTransactionRecovery
	case ServiceActionControllerMembership:
		wantOperation, wantCapability = ServiceOperationMembership, CapabilityMembership
	default:
		return false
	}
	if request.Operation != wantOperation || request.Capability != wantCapability {
		return false
	}
	if request.Action == ServiceActionStorageBootstrapRead || request.Action == ServiceActionControllerMembership {
		return request.SessionID == ([16]byte{}) && request.SessionRevision == 0
	}
	return request.SessionID != ([16]byte{}) && request.SessionRevision != 0
}

// CompareServiceFences returns the canonical ordering used by directory cuts.
func CompareServiceFences(left, right ServiceFence) int {
	return compareServiceFences(left, right)
}
