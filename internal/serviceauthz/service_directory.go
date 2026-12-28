//go:build !norepl

package serviceauthz

// This file contains the committed service-identity directory.  It is kept
// separate from Policy/Gate on purpose: Policy remains the operator/user
// authority and this directory is the catalog-derived lifecycle and key
// fence for physical services.  A certificate that is valid for the cluster
// is therefore not, by itself, a service capability.

import (
	"bytes"
	"cmp"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

var (
	ErrInvalidServiceDirectory = errors.New("serviceauthz: invalid service directory cut")
	ErrServiceDirectoryBound   = errors.New("serviceauthz: service directory bound exceeded")
	ErrServiceDirectoryStale   = errors.New("serviceauthz: stale service directory cut")
	ErrServiceDirectoryDenied  = errors.New("serviceauthz: service directory denied")
)

const (
	AbsoluteMaxServiceBindings = 4096
	// Internal fences are resource coordinates, not action kinds. A catalog
	// with multiple placed groups legitimately contributes catalog, ledger,
	// pin, and recovery fences per group, so the directory must scale to the
	// same bounded resource inventory as the catalog rather than an arbitrary
	// small action count.
	AbsoluteMaxServiceActions = AbsoluteMaxServiceBindings
)

// ServiceRoleMask is a physical service role.  Roles are deliberately not
// aliases for the user/operator Capability set; a storage process never gains
// delegation or topology authority merely because it is enrolled.
type ServiceRoleMask uint8

const (
	ServiceRoleStorage ServiceRoleMask = 1 << iota
	ServiceRoleGateway
	ServiceRoleController
)

const serviceRoles = ServiceRoleStorage | ServiceRoleGateway | ServiceRoleController

func (roles ServiceRoleMask) Valid() bool {
	return roles != 0 && roles&^serviceRoles == 0
}

// ServiceLifecycle is the catalog-derived physical/service lifecycle.  The
// values intentionally mirror the durable node lifecycle without importing
// gateway metadata into this low-level package.
type ServiceLifecycle uint8

const (
	ServiceJoining ServiceLifecycle = iota + 1
	ServiceActive
	ServiceDraining
	ServiceDecommissioned
)

func (lifecycle ServiceLifecycle) Valid() bool {
	return lifecycle >= ServiceJoining && lifecycle <= ServiceDecommissioned
}

func (lifecycle ServiceLifecycle) Allows(next ServiceLifecycle) bool {
	if !lifecycle.Valid() || !next.Valid() {
		return false
	}
	if lifecycle == next {
		return true
	}
	switch lifecycle {
	case ServiceJoining:
		return next == ServiceActive
	case ServiceActive:
		return next == ServiceDraining
	case ServiceDraining:
		return next == ServiceDecommissioned
	default:
		return false
	}
}

// ServiceBinding is one exact authenticated principal in a complete
// directory cut. Principal is the TLS identity; PhysicalNode identifies the
// node record it belongs to and may differ for a gateway process. A
// Decommissioned binding is a durable tombstone and must remain present in
// subsequent complete cuts until the catalog's durable history can retire it.
type ServiceBinding struct {
	Principal           rafttransport.NodeID
	PhysicalNode        rafttransport.NodeID
	PhysicalIncarnation uint64
	KeyDigest           [32]byte
	Roles               ServiceRoleMask
	Lifecycle           ServiceLifecycle
	GatewayIncarnation  uint64
	SessionID           [16]byte
	SessionRevision     uint64
	ParticipantDigest   [32]byte
	// DrainFenceDigest is the exact committed continuation fence for an
	// admitted gateway session.  It is required for Draining bindings and is
	// compared byte-for-byte by CheckDelegate/CheckInternal.
	DrainFenceDigest [32]byte
	// InternalFences is the bounded set of exact catalog-authorized internal
	// actions/resources this principal may perform. A caller cannot turn a
	// nonzero relation or digest into authority without a matching cut entry.
	InternalFences []ServiceFence
	// DrainFence carries the full tuple behind DrainFenceDigest. The digest
	// alone is insufficient because it cannot prove the request's scope.
	DrainFence ServiceFence
}

// ServiceBindingIdentity contains the fields that identify an authenticated
// service independently of its current lifecycle fences.  It is used by the
// bounded replacement proof below when a retained gate must advance from a
// retired physical process to a new process using the same NodeID.
type ServiceBindingIdentity struct {
	Principal           rafttransport.NodeID
	PhysicalNode        rafttransport.NodeID
	PhysicalIncarnation uint64
	KeyDigest           [32]byte
	Roles               ServiceRoleMask
	Lifecycle           ServiceLifecycle
	GatewayIncarnation  uint64
	SessionID           [16]byte
	SessionRevision     uint64
	ParticipantDigest   [32]byte
}

func (identity ServiceBindingIdentity) Valid() bool {
	if identity.Principal == (rafttransport.NodeID{}) || identity.PhysicalNode == (rafttransport.NodeID{}) ||
		identity.PhysicalIncarnation == 0 || identity.KeyDigest == ([32]byte{}) ||
		!identity.Roles.Valid() || !identity.Lifecycle.Valid() {
		return false
	}
	if identity.Roles&ServiceRoleGateway != 0 {
		return identity.GatewayIncarnation != 0 && identity.SessionID != ([16]byte{}) &&
			identity.SessionRevision != 0 && identity.ParticipantDigest != ([32]byte{})
	}
	return identity.GatewayIncarnation == 0 && identity.SessionID == ([16]byte{}) &&
		identity.SessionRevision == 0 && identity.ParticipantDigest == ([32]byte{})
}

// Identity returns the exact lifecycle/key identity represented by binding.
func (binding ServiceBinding) Identity() ServiceBindingIdentity {
	return ServiceBindingIdentity{
		Principal: binding.Principal, PhysicalNode: binding.PhysicalNode,
		PhysicalIncarnation: binding.PhysicalIncarnation, KeyDigest: binding.KeyDigest,
		Roles: binding.Roles, Lifecycle: binding.Lifecycle,
		GatewayIncarnation: binding.GatewayIncarnation, SessionID: binding.SessionID,
		SessionRevision: binding.SessionRevision, ParticipantDigest: binding.ParticipantDigest,
	}
}

// ServiceBindingReplacement is the one certified lifecycle edge that permits
// a retained gate to accept a reused physical NodeID.  The predecessor must
// be a Decommissioned tombstone, the successor must use a higher incarnation
// and a new key, and the proof remains bounded to this exact binding pair.
type ServiceBindingReplacement struct {
	Prior       ServiceBindingIdentity
	Next        ServiceBindingIdentity
	IntentID    [32]byte
	ProofDigest [32]byte
}

func (replacement ServiceBindingReplacement) Valid() bool {
	return replacement.Prior.Valid() && replacement.Next.Valid() &&
		replacement.Prior.Lifecycle == ServiceDecommissioned &&
		replacement.Prior.PhysicalNode == replacement.Next.PhysicalNode &&
		replacement.Next.PhysicalIncarnation > replacement.Prior.PhysicalIncarnation &&
		replacement.Prior.KeyDigest != replacement.Next.KeyDigest &&
		replacement.Prior.Roles == replacement.Next.Roles &&
		replacement.IntentID != ([32]byte{}) && replacement.ProofDigest != ([32]byte{})
}

// NewServiceBindingReplacement constructs one canonical replacement edge from
// the writer's certified predecessor marker.  It deliberately does not infer
// any identity or proof bytes from a caller's TLS peer.
func NewServiceBindingReplacement(
	prior, next ServiceBindingIdentity, intentID, proofDigest [32]byte,
) (ServiceBindingReplacement, error) {
	replacement := ServiceBindingReplacement{Prior: prior, Next: next, IntentID: intentID, ProofDigest: proofDigest}
	if !replacement.Valid() {
		return ServiceBindingReplacement{}, ErrInvalidServiceDirectory
	}
	return replacement, nil
}

func (binding ServiceBinding) Valid() bool {
	if !binding.Identity().Valid() {
		return false
	}
	if binding.Roles&ServiceRoleGateway == 0 && binding.DrainFenceDigest != ([32]byte{}) {
		return false
	}
	if binding.Lifecycle == ServiceDraining {
		if binding.Roles&ServiceRoleGateway != 0 && binding.DrainFenceDigest == ([32]byte{}) {
			return false
		}
		if binding.Roles&ServiceRoleGateway != 0 &&
			(!binding.DrainFence.validShape() || binding.DrainFence.FenceDigest != binding.DrainFenceDigest) {
			return false
		}
	} else if binding.DrainFenceDigest != ([32]byte{}) {
		return false
	}
	if len(binding.InternalFences) > AbsoluteMaxServiceActions {
		return false
	}
	for index, fence := range binding.InternalFences {
		if !validInternalFenceShape(fence) || index > 0 && compareServiceFences(binding.InternalFences[index-1], fence) >= 0 {
			return false
		}
	}
	return true
}

// ServiceDirectoryCut is one catalog-authorized immutable participant cut.
// PolicyGeneration is copied from the existing operator policy and never
// rotated by this gate.
type ServiceDirectoryCut struct {
	// CatalogGeneration fences grants derived from the committed catalog.
	CatalogGeneration uint64
	Revision          uint64
	TrustDomain       rafttransport.TrustDomain
	PolicyGeneration  uint64
	Bindings          []ServiceBinding
	// ForwardedScopes is the exact catalog-derived resource inventory shared by
	// all immutable continuation grants in this cut. Keeping it outside a grant
	// lets a newer catalog generation add a resource without reminting accepted
	// connection tokens or changing the grant digest.
	ForwardedScopes []FrontendContinuationScopeRecord
	// Replacements is the bounded certified predecessor -> successor set.  It
	// is part of the same complete cut as Bindings so a receiver cannot allow an
	// identity change based on a local or caller-supplied incarnation.
	Replacements       []ServiceBindingReplacement
	ContinuationGrants []CommittedFrontendContinuationGrant
}

func (cut ServiceDirectoryCut) Valid() bool {
	if cut.Revision == 0 || cut.PolicyGeneration == 0 ||
		cut.TrustDomain.ClusterID == ([16]byte{}) ||
		cut.TrustDomain.ClusterIncarnation == ([16]byte{}) ||
		len(cut.Bindings) == 0 || len(cut.Bindings) > AbsoluteMaxServiceBindings {
		return false
	}
	for index, binding := range cut.Bindings {
		if !binding.Valid() || index > 0 && bytes.Compare(cut.Bindings[index-1].Principal[:], binding.Principal[:]) >= 0 {
			return false
		}
	}
	if len(cut.ForwardedScopes) > AbsoluteMaxContinuationScopes {
		return false
	}
	for index, scope := range cut.ForwardedScopes {
		if !scope.Valid() || index > 0 && compareContinuationScopes(cut.ForwardedScopes[index-1], scope) >= 0 {
			return false
		}
		if index > 0 && sameContinuationScopeCoordinates(cut.ForwardedScopes[index-1], scope) {
			return false
		}
	}
	if len(cut.Replacements) > AbsoluteMaxServiceBindings {
		return false
	}
	for index, replacement := range cut.Replacements {
		if !replacement.Valid() || index > 0 && compareServiceBindingReplacements(cut.Replacements[index-1], replacement) >= 0 {
			return false
		}
	}
	for index, grant := range cut.ContinuationGrants {
		if !grant.Valid() || index > 0 && bytes.Compare(cut.ContinuationGrants[index-1].GrantDigest[:], grant.GrantDigest[:]) >= 0 {
			return false
		}
	}
	return true
}

// AuthenticatedPeer is constructed only after TLS has verified the leaf and
// its key binding. KeyDigest is never accepted from a request payload.
type AuthenticatedPeer struct {
	Identity  rafttransport.PeerIdentity
	KeyDigest [32]byte
}

func (peer AuthenticatedPeer) Valid() bool {
	return peer.Identity.TrustDomain.ClusterID != ([16]byte{}) &&
		peer.Identity.TrustDomain.ClusterIncarnation != ([16]byte{}) &&
		peer.Identity.Node != (rafttransport.NodeID{}) && peer.KeyDigest != ([32]byte{})
}

// ServiceAction is a closed internal action grammar.  User data/schema
// requests continue through Gate and are intentionally absent here.
type ServiceAction uint8

const (
	ServiceActionStorageBootstrapRead ServiceAction = iota + 1
	ServiceActionGatewayCatalogRead
	ServiceActionGatewayCatalogWrite
	ServiceActionGatewayRequestLedger
	ServiceActionGatewayExecutionPin
	ServiceActionGatewayTransactionRecovery
	ServiceActionControllerMembership
)

func (action ServiceAction) Valid() bool {
	return action >= ServiceActionStorageBootstrapRead && action <= ServiceActionControllerMembership
}

// ServiceOperation identifies the typed operation inside an internal action.
// It is not a wire operation number from another package; adapters map their
// own closed operation enums to these values before calling CheckInternal.
type ServiceOperation uint8

const (
	ServiceOperationBootstrapMetadata ServiceOperation = iota + 1
	ServiceOperationCatalogRead
	ServiceOperationCatalogWrite
	ServiceOperationRequestLedger
	ServiceOperationExecutionPin
	ServiceOperationTransactionRecovery
	ServiceOperationMembership
	// Forwarded operations describe the authenticated gateway boundary around
	// an end-user request. They do not grant data access; the existing Gate
	// still checks the forwarded authority and capability.
	ServiceOperationForwardedRead
	ServiceOperationForwardedWrite
)

func (operation ServiceOperation) Valid() bool {
	return operation >= ServiceOperationBootstrapMetadata && operation <= ServiceOperationMembership
}

// ServiceFence carries the exact continuation coordinates for a request that
// was admitted before a gateway entered Draining. The digest is a committed
// fence, not a caller-selected capability.
type ServiceFence struct {
	Action          ServiceAction
	Operation       ServiceOperation
	Group           raftmember.GroupKey
	Relation        [16]byte
	SessionID       [16]byte
	SessionRevision uint64
	IntentID        [32]byte
	FenceDigest     [32]byte
}

func (fence ServiceFence) validShape() bool {
	return fence.validScopeShape() && fence.SessionID != ([16]byte{}) && fence.SessionRevision != 0
}

// Valid reports whether this fence carries one complete session-bound service
// tuple. It is used by runtime projections when they copy the durable catalog
// drain fence into the synthetic admission marker.
func (fence ServiceFence) Valid() bool {
	return fence.validShape()
}

// validScopeShape is shared by all internal fences. Storage bootstrap and
// controller membership are self-scoped actions and consequently do not have
// a gateway session; gateway and drain continuations use validShape below.
func (fence ServiceFence) validScopeShape() bool {
	return fence.Action.Valid() && fence.Operation.Valid() &&
		fence.Group != (raftmember.GroupKey{}) && fence.IntentID != ([32]byte{}) &&
		fence.FenceDigest != ([32]byte{})
}

func validInternalFenceShape(fence ServiceFence) bool {
	if !fence.validScopeShape() {
		return false
	}
	switch fence.Action {
	case ServiceActionStorageBootstrapRead, ServiceActionControllerMembership:
		return fence.SessionID == ([16]byte{}) && fence.SessionRevision == 0
	default:
		return fence.SessionID != ([16]byte{}) && fence.SessionRevision != 0
	}
}

func compareServiceFences(left, right ServiceFence) int {
	return cmp.Or(
		cmp.Compare(left.Action, right.Action),
		cmp.Compare(left.Operation, right.Operation),
		compareGroupKeys(left.Group, right.Group),
		bytes.Compare(left.Relation[:], right.Relation[:]),
		bytes.Compare(left.SessionID[:], right.SessionID[:]),
		cmp.Compare(left.SessionRevision, right.SessionRevision),
		bytes.Compare(left.IntentID[:], right.IntentID[:]),
		bytes.Compare(left.FenceDigest[:], right.FenceDigest[:]),
	)
}

func compareGroupKeys(left, right raftmember.GroupKey) int {
	return cmp.Or(
		bytes.Compare(left.ClusterID[:], right.ClusterID[:]),
		bytes.Compare(left.ClusterIncarnation[:], right.ClusterIncarnation[:]),
		cmp.Compare(left.TopologyRecoveryEpoch, right.TopologyRecoveryEpoch),
		bytes.Compare(left.ShardIncarnation[:], right.ShardIncarnation[:]),
		bytes.Compare(left.GroupID[:], right.GroupID[:]),
	)
}

func sameServiceFence(left, right ServiceFence) bool {
	return left.Action == right.Action && left.Operation == right.Operation &&
		left.Group == right.Group && left.Relation == right.Relation &&
		left.SessionID == right.SessionID && left.SessionRevision == right.SessionRevision &&
		left.IntentID == right.IntentID && left.FenceDigest == right.FenceDigest
}

func sameServiceBinding(left, right ServiceBinding) bool {
	return left.Principal == right.Principal && left.PhysicalNode == right.PhysicalNode &&
		left.PhysicalIncarnation == right.PhysicalIncarnation && left.KeyDigest == right.KeyDigest &&
		left.Roles == right.Roles && left.Lifecycle == right.Lifecycle &&
		left.GatewayIncarnation == right.GatewayIncarnation && left.SessionID == right.SessionID &&
		left.SessionRevision == right.SessionRevision && left.ParticipantDigest == right.ParticipantDigest &&
		left.DrainFenceDigest == right.DrainFenceDigest && sameServiceFence(left.DrainFence, right.DrainFence) &&
		slices.Equal(left.InternalFences, right.InternalFences)
}

func compareServiceBindingReplacements(left, right ServiceBindingReplacement) int {
	return cmp.Or(
		bytes.Compare(left.Next.Principal[:], right.Next.Principal[:]),
		bytes.Compare(left.Next.PhysicalNode[:], right.Next.PhysicalNode[:]),
		cmp.Compare(left.Next.PhysicalIncarnation, right.Next.PhysicalIncarnation),
		bytes.Compare(left.Prior.Principal[:], right.Prior.Principal[:]),
		bytes.Compare(left.ProofDigest[:], right.ProofDigest[:]),
	)
}

func sameServiceBindingReplacement(left, right ServiceBindingReplacement) bool {
	return left.Prior == right.Prior && left.Next == right.Next &&
		left.IntentID == right.IntentID && left.ProofDigest == right.ProofDigest
}

func sameDirectoryCut(left, right ServiceDirectoryCut) bool {
	if left.CatalogGeneration != right.CatalogGeneration || left.Revision != right.Revision || left.TrustDomain != right.TrustDomain ||
		left.PolicyGeneration != right.PolicyGeneration || len(left.Bindings) != len(right.Bindings) ||
		len(left.ForwardedScopes) != len(right.ForwardedScopes) || len(left.Replacements) != len(right.Replacements) {
		return false
	}
	for index := range left.Bindings {
		if !sameServiceBinding(left.Bindings[index], right.Bindings[index]) {
			return false
		}
	}
	for index := range left.ForwardedScopes {
		if !sameContinuationScope(left.ForwardedScopes[index], right.ForwardedScopes[index]) {
			return false
		}
	}
	for index := range left.Replacements {
		if !sameServiceBindingReplacement(left.Replacements[index], right.Replacements[index]) {
			return false
		}
	}
	if len(left.ContinuationGrants) != len(right.ContinuationGrants) {
		return false
	}
	for index := range left.ContinuationGrants {
		if !sameContinuationGrant(left.ContinuationGrants[index], right.ContinuationGrants[index]) {
			return false
		}
	}
	return true
}

func cloneServiceBinding(binding ServiceBinding) ServiceBinding {
	binding.InternalFences = slices.Clone(binding.InternalFences)
	return binding
}

// ServiceRequest is the closed, typed request passed to CheckInternal.  The
// adapter must fill every coordinate required by the selected action; unknown
// action/capability combinations are denied even if Policy would allow them.
type ServiceRequest struct {
	Action          ServiceAction
	Capability      Capability
	Operation       ServiceOperation
	Group           raftmember.GroupKey
	Relation        [16]byte
	SessionID       [16]byte
	SessionRevision uint64
	IntentID        [32]byte
	FenceDigest     [32]byte
}

func (request ServiceRequest) fence() ServiceFence {
	return ServiceFence{Action: request.Action, Operation: request.Operation, Group: request.Group,
		Relation: request.Relation, SessionID: request.SessionID, SessionRevision: request.SessionRevision,
		IntentID: request.IntentID, FenceDigest: request.FenceDigest}
}
