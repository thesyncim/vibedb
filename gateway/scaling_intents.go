package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/binary"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
)

// ScalingKind identifies one operator intent.  ScaleIn and Decommission are
// separate so a data evacuation can finish without claiming physical-node
// retirement.
type ScalingKind uint8

const (
	ScalingScaleIn ScalingKind = iota + 1
	ScalingScaleOut
	ScalingRebalance
	ScalingDecommission
)

func (kind ScalingKind) Valid() bool { return kind >= ScalingScaleIn && kind <= ScalingDecommission }

type NodeReference struct {
	NodeID      rafttransport.NodeID
	Incarnation uint64
}

func (reference NodeReference) Valid() bool {
	return reference.NodeID != (rafttransport.NodeID{}) && reference.Incarnation != 0
}

// ScalingIntentRequest is the immutable operator input from which a stable
// intent ID is derived.  RequestID is supplied by the authenticated caller;
// it is never generated from wall-clock time by the server.
type ScalingIntentRequest struct {
	Kind              ScalingKind
	RequestID         [32]byte
	Drain             NodeReference
	Targets           []NodeReference
	DesiredNodeCount  uint16
	MaxMoves          uint16
	MaxMigrationBytes uint64
	HysteresisPPM     uint64
}

func (request ScalingIntentRequest) Valid() bool {
	if !request.Kind.Valid() || request.RequestID == ([32]byte{}) ||
		(request.Kind == ScalingScaleIn || request.Kind == ScalingDecommission) && !request.Drain.Valid() ||
		len(request.Targets) > MaxScalingTargetsPerIntent || request.MaxMoves == 0 ||
		request.HysteresisPPM > 1_000_000 {
		return false
	}
	if request.Kind == ScalingScaleOut && request.DesiredNodeCount == 0 && len(request.Targets) == 0 {
		return false
	}
	for index, target := range request.Targets {
		if !target.Valid() || (request.Drain.Valid() && target.NodeID == request.Drain.NodeID &&
			target.Incarnation == request.Drain.Incarnation) || index > 0 &&
			bytesCompareNode(target.NodeID, request.Targets[index-1].NodeID) <= 0 {
			return false
		}
	}
	return true
}

func (request ScalingIntentRequest) ID() [32]byte {
	var digest [32]byte
	if !request.Valid() {
		return digest
	}
	hash := sha256.New()
	hash.Write([]byte("vibedb/scaling-intent/v1\x00"))
	hash.Write(request.RequestID[:])
	hash.Write([]byte{byte(request.Kind)})
	appendNodeReference(hash, request.Drain)
	var scalar [16]byte
	binary.LittleEndian.PutUint16(scalar[:2], request.DesiredNodeCount)
	binary.LittleEndian.PutUint16(scalar[2:4], request.MaxMoves)
	binary.LittleEndian.PutUint64(scalar[4:], request.MaxMigrationBytes)
	hash.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:8], request.HysteresisPPM)
	hash.Write(scalar[:8])
	for _, target := range request.Targets {
		appendNodeReference(hash, target)
	}
	copy(digest[:], hash.Sum(nil))
	return digest
}

func appendNodeReference(hash interface{ Write([]byte) (int, error) }, reference NodeReference) {
	hash.Write(reference.NodeID[:])
	var scalar [8]byte
	binary.LittleEndian.PutUint64(scalar[:], reference.Incarnation)
	hash.Write(scalar[:])
}

func bytesCompareNode(left, right rafttransport.NodeID) int {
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

// ScalingIntent is the durable bounded controller state.  Blockers and the
// evidence are retained alongside progress, so a status read never has to
// infer safety from a missing process-local queue.
type ScalingIntent struct {
	ID                     [32]byte
	Request                ScalingIntentRequest
	CatalogGeneration      uint64
	Revision               uint64
	DirectoryRevision      uint64
	State                  ScalingIntentState
	AdmittedMigrationBytes uint64
	PlannedReplicas        uint32
	CompletedReplicas      uint32
	// Subset of CompletedReplicas, committed atomically with child completion.
	// Application completion is the difference; no history rows are required.
	CompletedInternalReplicas uint32
	OutstandingMoves          [][32]byte
	Blockers                  []ScalingBlocker
	// Unplaced is the terminal advisory outcome of a scale-out or rebalance:
	// replicas, per placement-constraint code, that stayed where they are
	// because every target that could receive them would violate that
	// constraint. It never holds the operation open and is written only with
	// the Complete transition.
	Unplaced []ScalingUnplaced
	Evidence SafeToStopEvidence
}

// ScalingUnplaced counts replicas a completed scale-out or rebalance left in
// place for one placement-constraint code (for example failure-domain).
type ScalingUnplaced struct {
	Code     string
	Replicas uint32
}

func (unplaced ScalingUnplaced) Valid() bool {
	return len(unplaced.Code) > 0 && len(unplaced.Code) <= 128 && unplaced.Replicas != 0
}

type ScalingIntentState uint8

const (
	ScalingReserved ScalingIntentState = iota + 1
	ScalingRunning
	ScalingComplete
	ScalingCancelled
)

func (state ScalingIntentState) Valid() bool {
	return state >= ScalingReserved && state <= ScalingCancelled
}

func (state ScalingIntentState) Allows(next ScalingIntentState) bool {
	if !state.Valid() || !next.Valid() {
		return false
	}
	if state == next {
		return true
	}
	switch state {
	case ScalingReserved:
		return next == ScalingRunning || next == ScalingCancelled
	case ScalingRunning:
		return next == ScalingComplete || next == ScalingCancelled
	default:
		return false
	}
}

type ScalingBlocker struct {
	Code           string
	Detail         string
	Group          raftmember.GroupKey
	Shard          distribution.ShardID
	ReplicaOrdinal uint8
	Node           rafttransport.NodeID
	Revision       uint64
}

func (blocker ScalingBlocker) Valid() bool {
	return len(blocker.Code) > 0 && len(blocker.Code) <= 128 && len(blocker.Detail) <= MaxScalingStringBytes &&
		(blocker.Node == (rafttransport.NodeID{}) || blocker.Revision != 0)
}

// SafeToStopEvidence is a proof summary, not an operator assertion.  The
// controller sets it only after a complete catalog/control directory scan and
// a drain acknowledgement at the same or newer generation.
type SafeToStopEvidence struct {
	NodeID                    rafttransport.NodeID
	NodeIncarnation           uint64
	ScanCatalogGeneration     uint64
	ScanDirectoryRevision     uint64
	ScanDirectoryDigest       replication.Digest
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
	CatalogVoters             uint32
	ControlVoters             uint32
	GatewayParticipants       uint32
	DrainAcknowledged         bool
	RetiredAcknowledged       bool
	CatalogControlMigrated    bool
	Digest                    replication.Digest
}

func (evidence SafeToStopEvidence) SafeForDataEvacuation() bool {
	return evidence.NodeID != (rafttransport.NodeID{}) && evidence.NodeIncarnation != 0 &&
		evidence.ScanCatalogGeneration != 0 && evidence.ScanDirectoryRevision != 0 &&
		evidence.ScanDirectoryDigest != (replication.Digest{}) && evidence.CatalogHeadDigest != (replication.Digest{}) &&
		evidence.ServingReplicas == 0 && evidence.LearnerReplicas == 0 &&
		evidence.EnrolledTargets == 0 && evidence.OutstandingMoves == 0 && evidence.DrainAcknowledged &&
		evidence.Digest != (replication.Digest{})
}

func (evidence SafeToStopEvidence) SafeToStop() bool {
	return evidence.SafeForDataEvacuation() && evidence.CatalogVoters == 0 &&
		evidence.ControlVoters == 0 && evidence.GatewayParticipants == 0 &&
		evidence.RetiredAcknowledged && evidence.CatalogControlMigrated
}

// MatchesReference binds an operator-visible completion claim to the exact
// authoritative scan performed by the replicated authority. A nonzero digest
// alone is never sufficient evidence.
func (evidence SafeToStopEvidence) MatchesReference(reference NodeReferenceEvidence) bool {
	return evidence.NodeID == reference.NodeID && evidence.NodeIncarnation == reference.Incarnation &&
		evidence.ScanCatalogGeneration == reference.CatalogGeneration &&
		evidence.ScanDirectoryRevision == reference.DirectoryCutRevision &&
		evidence.ScanDirectoryDigest == reference.DirectoryCutDigest &&
		evidence.CatalogHeadDigest == reference.CatalogHeadDigest &&
		evidence.ScalingDirectoryDigest == reference.ScalingDirectoryDigest &&
		evidence.EnrollmentDirectoryDigest == reference.EnrollmentDirectoryDigest &&
		evidence.OperationDirectoryDigest == reference.OperationDirectoryDigest &&
		evidence.GatewayDirectoryRevision == reference.GatewayDirectoryRevision &&
		evidence.GatewayDirectoryDigest == reference.GatewayDirectoryDigest &&
		evidence.ServingReplicas == reference.ServingReplicas &&
		evidence.LearnerReplicas == reference.LearnerReplicas &&
		evidence.EnrolledTargets == reference.EnrolledTargets &&
		evidence.OutstandingMoves == reference.OutstandingMoves &&
		evidence.CatalogVoters == reference.CatalogVoterReferences &&
		evidence.ControlVoters == reference.ControlVoterReferences &&
		evidence.GatewayParticipants == reference.GatewayParticipantRefs &&
		evidence.Digest == reference.Digest
}

// SafeToStopEvidenceFromReference copies an authority scan into the durable
// operator status shape. The caller must still set DrainAcknowledged and the
// retirement flags from their corresponding authenticated lifecycle steps.
func SafeToStopEvidenceFromReference(reference NodeReferenceEvidence) SafeToStopEvidence {
	return SafeToStopEvidence{
		NodeID: reference.NodeID, NodeIncarnation: reference.Incarnation,
		ScanCatalogGeneration: reference.CatalogGeneration, ScanDirectoryRevision: reference.DirectoryCutRevision,
		ScanDirectoryDigest: reference.DirectoryCutDigest, CatalogHeadDigest: reference.CatalogHeadDigest,
		ScalingDirectoryDigest: reference.ScalingDirectoryDigest, EnrollmentDirectoryDigest: reference.EnrollmentDirectoryDigest,
		OperationDirectoryDigest: reference.OperationDirectoryDigest, GatewayDirectoryRevision: reference.GatewayDirectoryRevision,
		GatewayDirectoryDigest: reference.GatewayDirectoryDigest, ServingReplicas: reference.ServingReplicas,
		LearnerReplicas: reference.LearnerReplicas, EnrolledTargets: reference.EnrolledTargets,
		OutstandingMoves: reference.OutstandingMoves, CatalogVoters: reference.CatalogVoterReferences,
		ControlVoters: reference.ControlVoterReferences, GatewayParticipants: reference.GatewayParticipantRefs,
		Digest: reference.Digest,
	}
}

func (intent ScalingIntent) Valid() bool {
	if intent.ID == ([32]byte{}) || !intent.Request.Valid() || intent.ID != intent.Request.ID() ||
		intent.CatalogGeneration == 0 || intent.Revision == 0 || intent.DirectoryRevision == 0 ||
		intent.DirectoryRevision != intent.Revision || !intent.State.Valid() ||
		len(intent.OutstandingMoves) > MaxScalingMovesPerIntent || len(intent.Blockers) > MaxScalingBlockers ||
		intent.CompletedReplicas > intent.PlannedReplicas || intent.CompletedInternalReplicas > intent.CompletedReplicas {
		return false
	}
	for _, move := range intent.OutstandingMoves {
		if move == ([32]byte{}) {
			return false
		}
	}
	for _, blocker := range intent.Blockers {
		if !blocker.Valid() {
			return false
		}
	}
	if len(intent.Unplaced) != 0 {
		if len(intent.Unplaced) > MaxScalingUnplaced || intent.State != ScalingComplete ||
			intent.Request.Kind != ScalingScaleOut && intent.Request.Kind != ScalingRebalance {
			return false
		}
		for index, unplaced := range intent.Unplaced {
			if !unplaced.Valid() || index > 0 && intent.Unplaced[index-1].Code >= unplaced.Code {
				return false
			}
		}
	}
	return true
}

// DirectoryReader is the only read authority consumed by scaling.  Concrete
// catalog implementations must return a complete bounded cut for each call.
type DirectoryReader interface {
	ListNodes(context.Context) ([]NodeRecord, error)
	ReadNode(context.Context, rafttransport.NodeID, uint64) (NodeRecord, error)
	ListScalingIntents(context.Context) ([]ScalingIntent, error)
	ListScalingTerminalIntents(context.Context) ([]ScalingIntent, error)
	ReadScalingIntent(context.Context, [32]byte) (ScalingIntent, error)
	ReadScalingIntentAt(context.Context, [32]byte, uint64, replication.Digest) (ScalingIntent, error)
	ListEnrollmentIntents(context.Context, raftmember.GroupKey) ([]GroupEnrollmentIntent, error)
	ReadEnrollmentIntent(context.Context, [32]byte) (GroupEnrollmentIntent, error)
	ReadEnrollmentIntentAt(context.Context, [32]byte, uint64, replication.Digest) (GroupEnrollmentIntent, error)
	ScanNodeReferences(context.Context, rafttransport.NodeID, uint64) (NodeReferenceEvidence, error)
}

// NodeDirectoryCutReader is implemented by the replicated authority when a
// consumer needs the global directory CAS revision rather than the maximum
// per-record revision. It is optional so existing read-only adapters can
// continue serving group placement while the physical directory is upgraded.
type NodeDirectoryCutReader interface {
	ReadNodeDirectoryCut(context.Context) (NodeDirectoryCut, error)
}

// GatewayParticipantScanner is an optional authoritative live-session reader.
// A nil scanner deliberately leaves gateway nodes blocked from retirement;
// callers may never infer that the gateway has drained from capacity or role
// bits alone.
type GatewayParticipantScanner interface {
	ScanGatewayParticipant(context.Context, NodeRecord) (GatewayParticipantEvidence, error)
}

// TerminalNodeReferenceScanner reads a fresh catalog/reference cut for a
// decommissioned node. Its gateway admission proof is the committed
// pre-transition retirement witness, so the retired process need not still be
// running to answer a live participant scan.
type TerminalNodeReferenceScanner interface {
	ScanDecommissionedNodeReferences(context.Context, rafttransport.NodeID, uint64) (NodeReferenceEvidence, error)
}

// DirectoryWriter performs all transitions through replicated CAS.  An
// expected revision of zero means create-only; nonzero means replace exactly
// that prior record.  Implementations must reject a target that changed from
// Active at the same transaction as enrollment reservation.
type DirectoryWriter interface {
	PutNode(context.Context, NodeRecord, uint64) error
	PutScalingIntent(context.Context, ScalingIntent, uint64) error
	PutEnrollmentIntent(context.Context, GroupEnrollmentIntent, uint64) error
}

// EnrollmentPreparationClaimer is the side-effect admission fence used by
// restartable controllers.  Implementations atomically mark a Reserved row
// before any node-control request is sent; cancellation cannot race that mark.
type EnrollmentPreparationClaimer interface {
	ClaimEnrollmentPreparation(context.Context, [32]byte, uint64) (GroupEnrollmentIntent, error)
}

// EnrollmentReceiptPublisher is the catalog side of the Reserved -> Prepared
// -> Enrolled boundary.  Implementations must publish the target descriptor
// and return the same intent with one immutable CertifiedEnrollmentReceipt;
// the receipt binds the base catalog cut to the enrolled G+1 cut.  A caller
// must never synthesize an Enrolled row when this interface is unavailable.
type EnrollmentReceiptPublisher interface {
	PublishEnrollmentReceipt(context.Context, GroupEnrollmentIntent) (GroupEnrollmentIntent, error)
}

// EnrollmentMoveAdmitter atomically links a prepared move to its enrolled
// parent before the move becomes discoverable by an executor.
type EnrollmentMoveAdmitter interface {
	AdmitEnrollmentMove(context.Context, GroupEnrollmentIntent, uint64, ReplicatedOperationRecord, [][32]byte) error
}

// NodeProvisioner is implemented by nodecontrol.  It receives only the
// catalog-derived intent and must return a proof with matching identities and
// digests; caller-provided endpoint descriptors are never authority.
type NodeProvisioner interface {
	PrepareReplica(context.Context, GroupEnrollmentIntent) (PreparedReplicaProof, error)
	EnrollReplica(context.Context, GroupEnrollmentIntent, PreparedReplicaProof) error
	AbortPreparedReplica(context.Context, GroupEnrollmentIntent) error
	VerifyReplica(context.Context, GroupEnrollmentIntent) (PreparedReplicaProof, error)
}
