package gateway

// This file contains the durable scaling control-plane contract.  The
// contract deliberately lives beside the catalog because node lifecycle and
// group enrollment are catalog-authorized facts; process-local schedulers and
// provisioning code consume these types but do not define another metadata
// authority.

import (
	"bytes"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
)

const (
	// These bounds apply before a value is encoded into the replicated
	// catalog.  A bounded directory is part of the safety property: a
	// controller must be able to scan it completely before claiming that a
	// node is safe to stop.
	MaxScalingNodes            = 4096
	MaxScalingIntents          = 256
	MaxEnrollmentIntents       = 4096
	MaxScalingTargetsPerIntent = 256
	MaxScalingMovesPerIntent   = 4096
	MaxScalingBlockers         = 256
	MaxScalingUnplaced         = 8
	MaxScalingStringBytes      = 4096
)

var (
	ErrInvalidScalingMetadata = errors.New("gateway: invalid scaling metadata")
	ErrScalingMetadataBound   = errors.New("gateway: scaling metadata bound exceeded")
	ErrScalingRevision        = errors.New("gateway: scaling metadata revision conflict")
	ErrScalingState           = errors.New("gateway: invalid scaling state transition")
	ErrScalingIdentity        = errors.New("gateway: scaling identity mismatch")
	// ErrControlPeerUnreachable reports a node that did not answer a control
	// request. It says nothing about the metadata the request carried.
	ErrControlPeerUnreachable  error = controlPeerUnreachableError{}
	ErrConcurrentFrontendDrain       = errors.New("gateway: concurrent frontend drains are unsupported")
)

type controlPeerUnreachableError struct{}

func (controlPeerUnreachableError) Error() string { return "gateway: control peer unreachable" }

// SQLState is cannot_connect_now: the statement may be retried.
func (controlPeerUnreachableError) SQLState() string { return "57P03" }

// NodeLifecycle is the physical-node state machine.  Enrollment and
// preparation are group-scoped and therefore are intentionally absent here.
// A draining node remains ineligible for all new placement even when a
// controller records a blocker for it.
type NodeLifecycle uint8

const (
	NodeJoining NodeLifecycle = iota + 1
	NodeActive
	NodeDraining
	NodeDecommissioned
)

func (state NodeLifecycle) Valid() bool {
	return state >= NodeJoining && state <= NodeDecommissioned
}

func (state NodeLifecycle) Allows(next NodeLifecycle) bool {
	if !state.Valid() || !next.Valid() {
		return false
	}
	if state == next {
		return true
	}
	switch state {
	case NodeJoining:
		return next == NodeActive
	case NodeActive:
		return next == NodeDraining
	case NodeDraining:
		return next == NodeDecommissioned
	default:
		return false
	}
}

// NodeRole is a physical capability.  It is never interpreted as Raft
// membership or as authority to publish a catalog.
type NodeRole uint8

const (
	NodeRoleStorage NodeRole = 1 << iota
	NodeRoleCatalog
	NodeRoleGateway
	NodeRoleControl
)

const validNodeRoles = NodeRoleStorage | NodeRoleCatalog | NodeRoleGateway | NodeRoleControl

// GatewayIdentity keeps the gateway participant and its session incarnation
// separate from the physical store identity carried by group replicas.
type GatewayIdentity struct {
	NodeID            rafttransport.NodeID
	Incarnation       uint64
	ServiceKeyDigest  replication.Digest
	ServiceID         [16]byte
	SessionID         [16]byte
	SessionRevision   uint64
	ParticipantDigest replication.Digest
}

// Valid reports whether a gateway identity has the complete immutable
// coordinates required to bind a gateway principal to a physical node.  A
// zero value is reserved for storage-only nodes.
func (identity GatewayIdentity) Valid() bool {
	return identity.NodeID != (rafttransport.NodeID{}) && identity.Incarnation != 0 &&
		identity.ServiceKeyDigest != (replication.Digest{}) && identity.ServiceID != ([16]byte{}) &&
		identity.SessionID != ([16]byte{}) && identity.SessionRevision != 0 &&
		identity.ParticipantDigest != (replication.Digest{})
}

// NodeReplacementProof certifies one physical lifecycle replacement.  It is
// carried by the successor row because the predecessor row is removed in the
// same catalog mutation.  The proof is intentionally bounded: one successor
// retains only the exact predecessor identity, completed intent, and
// certificate digest needed by a receiver gate to reject the old process.
type NodeReplacementProof struct {
	PredecessorIncarnation      uint64
	PredecessorServiceKeyDigest replication.Digest
	PredecessorGateway          GatewayIdentity
	IntentID                    [32]byte
	ProofDigest                 replication.Digest
}

func (proof NodeReplacementProof) ValidFor(record NodeRecord) bool {
	if record.NodeID == (rafttransport.NodeID{}) || record.Incarnation == 0 ||
		proof.PredecessorIncarnation == 0 || proof.PredecessorIncarnation >= record.Incarnation ||
		proof.PredecessorServiceKeyDigest == (replication.Digest{}) ||
		proof.PredecessorServiceKeyDigest == record.ServiceKeyDigest || proof.IntentID == ([32]byte{}) ||
		proof.ProofDigest == (replication.Digest{}) {
		return false
	}
	if record.Roles&NodeRoleGateway != 0 {
		if !proof.PredecessorGateway.Valid() ||
			proof.PredecessorGateway.ServiceKeyDigest == record.Gateway.ServiceKeyDigest ||
			!record.Gateway.Valid() {
			return false
		}
	} else if proof.PredecessorGateway != (GatewayIdentity{}) {
		return false
	}
	return true
}

// NodeRecord is one replicated physical-node lifecycle record.  Endpoint IDs
// are catalog handles; their addresses are included in the same record so a
// directory read is a complete, revision-fenced participant cut.
type NodeRecord struct {
	NodeID           rafttransport.NodeID
	Incarnation      uint64
	ServiceKeyDigest replication.Digest
	DataEndpoint     distribution.EndpointID
	NativeEndpoint   distribution.EndpointID
	ControlEndpoint  distribution.EndpointID
	GatewayEndpoint  distribution.EndpointID
	DataAddress      string
	NativeAddress    string
	// SnapshotAddress is the authenticated physical snapshot listener learned
	// from NodeInfo when a joining node is promoted. It is optional for the
	// original static directory, whose manifest supplies the bootstrap seed;
	// dynamically enrolled voters must retain it here so a later enrollment can
	// use their snapshot service after a gateway restart.
	SnapshotAddress   string `json:"snapshot_address,omitempty"`
	ControlAddress    string
	GatewayAddress    string
	FailureDomain     string
	Roles             NodeRole
	Capacity          autosplit.CapacityVector
	Used              autosplit.CapacityVector
	MigrationCapacity uint64
	MigrationUsed     uint64
	MaxReceives       uint32
	ActiveReceives    uint32
	Lifecycle         NodeLifecycle
	Revision          uint64
	CatalogGeneration uint64
	Gateway           GatewayIdentity
	// Replacement is present only on a physical successor whose predecessor
	// reached a certified terminal lifecycle.  It remains on the successor
	// through Joining -> Active -> Draining so a receiver that missed the
	// initial replacement cut can still validate the identity change.
	Replacement                     *NodeReplacementProof `json:"replacement,omitempty"`
	RetirementScanDigest            replication.Digest
	RetirementScanDirectoryRevision uint64
	RetirementScanCutRevision       uint64
}

func (record NodeRecord) Valid() bool {
	if record.NodeID == (rafttransport.NodeID{}) || record.Incarnation == 0 ||
		record.ServiceKeyDigest == (replication.Digest{}) ||
		record.Lifecycle == 0 || !record.Lifecycle.Valid() || record.Roles == 0 || record.Roles&^validNodeRoles != 0 ||
		record.Revision == 0 || record.CatalogGeneration == 0 ||
		len(record.FailureDomain) == 0 || len(record.FailureDomain) > MaxScalingStringBytes {
		return false
	}
	for _, value := range []string{
		string(record.DataEndpoint), string(record.NativeEndpoint), string(record.ControlEndpoint),
		string(record.GatewayEndpoint), record.DataAddress, record.NativeAddress,
		record.SnapshotAddress,
		record.ControlAddress, record.GatewayAddress,
	} {
		if len(value) > MaxScalingStringBytes {
			return false
		}
	}
	if record.SnapshotAddress != "" && bytes.IndexByte([]byte(record.SnapshotAddress), 0) >= 0 {
		return false
	}
	if record.DataEndpoint == "" || record.NativeEndpoint == "" || record.ControlEndpoint == "" ||
		record.DataAddress == "" || record.NativeAddress == "" || record.ControlAddress == "" ||
		record.DataEndpoint == record.NativeEndpoint || record.DataEndpoint == record.ControlEndpoint ||
		record.NativeEndpoint == record.ControlEndpoint || record.DataAddress == record.NativeAddress ||
		record.DataAddress == record.ControlAddress || record.NativeAddress == record.ControlAddress {
		return false
	}
	if record.Roles&NodeRoleGateway != 0 {
		if record.GatewayEndpoint == "" || record.GatewayAddress == "" ||
			record.GatewayEndpoint == record.DataEndpoint || record.GatewayEndpoint == record.NativeEndpoint ||
			record.GatewayEndpoint == record.ControlEndpoint || record.GatewayAddress == record.DataAddress ||
			record.GatewayAddress == record.NativeAddress || record.GatewayAddress == record.ControlAddress ||
			!record.Gateway.Valid() {
			return false
		}
	} else if record.GatewayEndpoint != "" || record.GatewayAddress != "" ||
		record.Gateway != (GatewayIdentity{}) {
		return false
	}
	if record.Lifecycle == NodeDecommissioned {
		if record.RetirementScanDigest == (replication.Digest{}) || record.RetirementScanDirectoryRevision == 0 || record.RetirementScanCutRevision == 0 {
			return false
		}
	} else if record.RetirementScanDigest != (replication.Digest{}) || record.RetirementScanDirectoryRevision != 0 || record.RetirementScanCutRevision != 0 {
		return false
	}
	if record.Replacement != nil && !record.Replacement.ValidFor(record) {
		return false
	}
	return true
}

// UsedExceedsCapacity is kept separate so admission code can return a useful
// blocker while the record validator remains a simple fail-closed predicate.
func (record NodeRecord) UsedExceedsCapacity() bool {
	for resource := range autosplit.ResourceCount {
		if record.Used[resource] > record.Capacity[resource] {
			return true
		}
	}
	return false
}

func (record NodeRecord) PlacementEligible() bool {
	return record.Valid() && record.Lifecycle == NodeActive && record.Roles&NodeRoleStorage != 0 &&
		!record.UsedExceedsCapacity() && record.ActiveReceives <= record.MaxReceives &&
		record.MigrationUsed <= record.MigrationCapacity
}

func (record NodeRecord) CanReceive() bool {
	return record.PlacementEligible() && record.ActiveReceives < record.MaxReceives
}

// NodeReferenceEvidence is the complete reference scan used by safe-to-stop.
// Counts are authoritative only when the scan generation and directory
// revision still match the subsequent retirement CAS.
type NodeReferenceEvidence struct {
	NodeID                    rafttransport.NodeID
	Incarnation               uint64
	CatalogGeneration         uint64
	DirectoryRevision         uint64
	DirectoryCutRevision      uint64
	DirectoryCutDigest        replication.Digest
	CatalogHeadDigest         replication.Digest
	ScalingDirectoryDigest    replication.Digest
	EnrollmentDirectoryDigest replication.Digest
	OperationDirectoryDigest  replication.Digest
	GatewayDirectoryRevision  uint64
	GatewayDirectoryDigest    replication.Digest
	ServingReplicas           uint32
	LearnerReplicas           uint32
	EnrolledTargets           uint32
	OutstandingMoves          uint32
	CatalogVoterReferences    uint32
	ControlVoterReferences    uint32
	GatewayParticipantRefs    uint32
	RetirementDrainGeneration uint64
	Digest                    replication.Digest
}

// HasRetirementProof reports whether a terminal node record carries the CAS
// witness written by RetireNode. The per-node revision stored in the witness
// is the predecessor revision; the terminal record is its single successor.
func (record NodeRecord) HasRetirementProof() bool {
	return record.Lifecycle == NodeDecommissioned &&
		record.RetirementScanDigest != (replication.Digest{}) &&
		record.RetirementScanDirectoryRevision != 0 &&
		record.RetirementScanCutRevision != 0 &&
		record.Revision == record.RetirementScanDirectoryRevision+1
}

// MatchesRetirementEvidence binds the full pre-transition evidence retained by
// a scaling intent to the terminal node record. RetiredAcknowledged is left to
// the terminal lifecycle transition, so a witness captured immediately before
// RetireNode may still have that flag clear.
func (record NodeRecord) MatchesRetirementEvidence(evidence SafeToStopEvidence) bool {
	return record.HasRetirementProof() && evidence.NodeID == record.NodeID &&
		evidence.NodeIncarnation == record.Incarnation &&
		evidence.ScanCatalogGeneration == record.CatalogGeneration &&
		evidence.ScanDirectoryRevision == record.RetirementScanCutRevision &&
		evidence.Digest == record.RetirementScanDigest &&
		evidence.SafeForDataEvacuation() && evidence.CatalogVoters == 0 &&
		evidence.ControlVoters == 0 && evidence.GatewayParticipants == 0 &&
		evidence.CatalogControlMigrated
}

// MatchesSafeToStopEvidence binds a completed intent to the fresh scan made
// after the terminal node CAS.  That scan intentionally advances beyond the
// pre-retirement witness stored on the node row, so it cannot be compared with
// MatchesRetirementEvidence.  Completion validation already checks every
// digest in this evidence against the current authority cut; this helper adds
// the terminal row identity and revision needed by history retention and
// physical replacement.
func (record NodeRecord) MatchesSafeToStopEvidence(evidence SafeToStopEvidence) bool {
	return record.HasRetirementProof() && evidence.NodeID == record.NodeID &&
		evidence.NodeIncarnation == record.Incarnation &&
		evidence.ScanCatalogGeneration == record.CatalogGeneration &&
		evidence.ScanDirectoryRevision == record.Revision && evidence.SafeToStop()
}

// GatewayParticipantEvidence is supplied by the live gateway participant
// directory. A physical NodeRecord's Gateway role is a capability, not proof
// that a frontend session is still serving; the scanner must report the
// current session identity and its own revision before retirement can pass.
type GatewayParticipantEvidence struct {
	// NodeID, Incarnation, and ServiceKeyDigest identify the physical node
	// whose references are being scanned. Gateway* identifies the separately
	// authenticated frontend principal that supplied this live observation.
	NodeID                  rafttransport.NodeID
	Incarnation             uint64
	ServiceKeyDigest        replication.Digest
	NodeRevision            uint64
	CatalogGeneration       uint64
	GatewayNodeID           rafttransport.NodeID
	GatewayIncarnation      uint64
	GatewayServiceKeyDigest replication.Digest
	ServiceID               [16]byte
	SessionID               [16]byte
	SessionRevision         uint64
	ParticipantDigest       replication.Digest
	DirectoryRevision       uint64
	Active                  bool
	Digest                  replication.Digest
}

func (evidence GatewayParticipantEvidence) ValidFor(record NodeRecord) bool {
	if record.NodeID != evidence.NodeID || record.Incarnation != evidence.Incarnation ||
		record.ServiceKeyDigest != evidence.ServiceKeyDigest ||
		record.Revision != evidence.NodeRevision || record.CatalogGeneration != evidence.CatalogGeneration ||
		evidence.NodeRevision == 0 || evidence.CatalogGeneration == 0 ||
		record.Roles&NodeRoleGateway == 0 || record.Gateway.NodeID != evidence.GatewayNodeID ||
		record.Gateway.Incarnation != evidence.GatewayIncarnation ||
		record.Gateway.ServiceKeyDigest != evidence.GatewayServiceKeyDigest ||
		record.Gateway.ServiceID != evidence.ServiceID || record.Gateway.SessionID != evidence.SessionID ||
		record.Gateway.SessionRevision != evidence.SessionRevision || record.Gateway.ParticipantDigest != evidence.ParticipantDigest ||
		evidence.GatewayNodeID == (rafttransport.NodeID{}) || evidence.GatewayIncarnation == 0 ||
		evidence.GatewayServiceKeyDigest == (replication.Digest{}) || evidence.ParticipantDigest == (replication.Digest{}) || evidence.DirectoryRevision == 0 ||
		evidence.Digest == (replication.Digest{}) {
		return false
	}
	return true
}

// NodeDirectoryCut is the complete physical-node directory plus the global
// CAS revision for that directory. The revision is distinct from any one
// NodeRecord revision and therefore remains a valid fence when an older node
// has a larger per-record revision than a newly joined node.
type NodeDirectoryCut struct {
	Revision          uint64
	Digest            replication.Digest
	CatalogGeneration uint64
	Nodes             []NodeRecord
}

func (cut NodeDirectoryCut) Valid() bool {
	if cut.Revision == 0 || cut.Digest == (replication.Digest{}) ||
		cut.CatalogGeneration == 0 || len(cut.Nodes) == 0 || len(cut.Nodes) > MaxScalingNodes {
		return false
	}
	for index, node := range cut.Nodes {
		if !node.Valid() || node.CatalogGeneration > cut.CatalogGeneration ||
			index > 0 && bytesCompareNodeIdentity(cut.Nodes[index-1], node) >= 0 {
			return false
		}
	}
	return true
}

func bytesCompareNodeID(left, right rafttransport.NodeID) int {
	for index := range left {
		if left[index] < right[index] {
			return -1
		}
		if left[index] > right[index] {
			return 1
		}
	}
	return 0
}

func bytesCompareNodeIdentity(left, right NodeRecord) int {
	if compared := bytesCompareNodeID(left.NodeID, right.NodeID); compared != 0 {
		return compared
	}
	if left.Incarnation < right.Incarnation {
		return -1
	}
	if left.Incarnation > right.Incarnation {
		return 1
	}
	return 0
}

// CurrentNodes projects a complete cut onto the newest incarnation of each
// physical NodeID. Historical decommissioned incarnations remain in Nodes for
// retirement scans, while runtime participant directories use this projection.
func (cut NodeDirectoryCut) CurrentNodes() []NodeRecord {
	if len(cut.Nodes) == 0 {
		return nil
	}
	latest := make(map[rafttransport.NodeID]NodeRecord, len(cut.Nodes))
	for _, node := range cut.Nodes {
		prior, found := latest[node.NodeID]
		if !found || node.Incarnation > prior.Incarnation {
			latest[node.NodeID] = node
		}
	}
	result := make([]NodeRecord, 0, len(latest))
	for _, node := range latest {
		// A decommissioned incarnation remains in the durable cut for
		// reference scans and historical drain addresses, but it must not
		// re-enter the live participant directory after retirement.
		if node.Lifecycle == NodeDecommissioned {
			continue
		}
		result = append(result, node)
	}
	slices.SortFunc(result, func(left, right NodeRecord) int {
		return bytesCompareNodeID(left.NodeID, right.NodeID)
	})
	return result
}

func (e NodeReferenceEvidence) ZeroDataReferences() bool {
	return e.ServingReplicas == 0 && e.LearnerReplicas == 0 && e.EnrolledTargets == 0 &&
		e.OutstandingMoves == 0
}

func (e NodeReferenceEvidence) ZeroAllReferences() bool {
	return e.ZeroDataReferences() && e.CatalogVoterReferences == 0 &&
		e.ControlVoterReferences == 0 && e.GatewayParticipantRefs == 0
}

func validateNodeTransition(previous, next NodeRecord) error {
	if !previous.Valid() || !next.Valid() || previous.NodeID != next.NodeID ||
		previous.Incarnation != next.Incarnation || next.Revision != previous.Revision+1 ||
		!previous.Lifecycle.Allows(next.Lifecycle) {
		return ErrScalingState
	}
	if !sameNodeIdentity(previous, next) &&
		!(previous.Lifecycle == NodeJoining && next.Lifecycle == NodeActive &&
			previous.SnapshotAddress == "" && next.SnapshotAddress != "" &&
			sameNodeIdentityExceptSnapshot(previous, next)) {
		return ErrScalingIdentity
	}
	return nil
}

func sameNodeIdentity(left, right NodeRecord) bool {
	return sameNodeIdentityExceptSnapshot(left, right) && left.SnapshotAddress == right.SnapshotAddress
}

func sameNodeIdentityExceptSnapshot(left, right NodeRecord) bool {
	return left.NodeID == right.NodeID && left.Incarnation == right.Incarnation &&
		left.ServiceKeyDigest == right.ServiceKeyDigest &&
		left.DataEndpoint == right.DataEndpoint && left.NativeEndpoint == right.NativeEndpoint &&
		left.ControlEndpoint == right.ControlEndpoint && left.GatewayEndpoint == right.GatewayEndpoint &&
		left.DataAddress == right.DataAddress && left.NativeAddress == right.NativeAddress &&
		left.ControlAddress == right.ControlAddress && left.GatewayAddress == right.GatewayAddress &&
		left.FailureDomain == right.FailureDomain && left.Roles == right.Roles && left.Gateway == right.Gateway &&
		left.Replacement.equal(right.Replacement)
}

func (left *NodeReplacementProof) equal(right *NodeReplacementProof) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}
