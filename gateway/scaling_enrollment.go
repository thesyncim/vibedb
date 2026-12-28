package gateway

import (
	"crypto/sha256"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	vibejson "github.com/thesyncim/vibejson"
)

// ReplicaIdentity is the exact per-group endpoint identity.  StoreID here is
// the raftstore/group identity; it is never a substitute for NodeRecord's
// physical node identity.
type ReplicaIdentity struct {
	Member          uint64
	Node            rafttransport.NodeID
	NodeIncarnation uint64
	StoreID         [16]byte
	Endpoint        distribution.EndpointID
	NativeEndpoint  distribution.EndpointID
	ControlEndpoint distribution.EndpointID
}

func (identity ReplicaIdentity) Valid() bool {
	for _, endpoint := range []string{string(identity.Endpoint), string(identity.NativeEndpoint), string(identity.ControlEndpoint)} {
		if len(endpoint) == 0 || len(endpoint) > MaxScalingStringBytes {
			return false
		}
	}
	return identity.Member != 0 && identity.Node != (rafttransport.NodeID{}) &&
		identity.NodeIncarnation != 0 && identity.StoreID != ([16]byte{}) &&
		identity.Endpoint != identity.NativeEndpoint && identity.Endpoint != identity.ControlEndpoint &&
		identity.NativeEndpoint != identity.ControlEndpoint
}

// EnrollmentState is group-scoped.  Reserved is durable admission before a
// provisioner performs side effects; Prepared certifies a target artifact;
// Enrolled certifies the membership grant; Moving means the Raft saga is
// journaled; Complete means the source and all transient references are gone.
type EnrollmentState uint8

const (
	EnrollmentReserved EnrollmentState = iota + 1
	EnrollmentPrepared
	EnrollmentEnrolled
	EnrollmentMoving
	EnrollmentComplete
	// EnrollmentCancelled is a terminal tombstone for a reservation that
	// never crossed the Prepared side-effect boundary. It is deliberately not
	// a generic abort for an enrolled or moving replica.
	EnrollmentCancelled
)

func (state EnrollmentState) Valid() bool {
	return state >= EnrollmentReserved && state <= EnrollmentCancelled
}

func (state EnrollmentState) Allows(next EnrollmentState) bool {
	if !state.Valid() || !next.Valid() {
		return false
	}
	if state == next {
		return true
	}
	if next == EnrollmentCancelled {
		// Cancellation is safe only while the row is still a pure reservation;
		// Prepared may already have created an authenticated local artifact.
		return state == EnrollmentReserved
	}
	return next == state+1
}

// PreparedReplicaProof is produced by an authenticated nodecontrol
// provisioner. It binds the target member/store and the exact command
// contract used by the eventual membership grant. Preparation happens before
// the target is a Raft learner, so AppliedIndex and ReplicaSetVersion may
// both be zero for the pre-membership phase. Once either is populated, the
// installed-proof fence below remains mandatory.
type PreparedReplicaProof struct {
	IntentID                   [32]byte
	Group                      raftmember.GroupKey
	Distribution               distribution.DistributionName
	Shard                      distribution.ShardID
	ReplicaOrdinal             uint8
	TargetMember               uint64
	TargetNode                 rafttransport.NodeID
	TargetNodeIncarnation      uint64
	TargetStoreID              [16]byte
	TargetEndpoint             distribution.EndpointID
	TargetNativeEndpoint       distribution.EndpointID
	TargetControlEndpoint      distribution.EndpointID
	ExpectedRosterDigest       replication.Digest
	ExpectedDescriptorDigest   replication.Digest
	ExpectedManifestDigest     replication.Digest
	RelationManifestDigest     replication.Digest
	DescriptorDigest           replication.Digest
	ManifestDigest             replication.Digest
	EnrollmentDigest           replication.Digest
	Command                    raftservice.CommandFence
	AllocationGeneration       distribution.ShardAllocationGeneration
	CatalogGeneration          uint64
	AppliedIndex               uint64
	ReplicaSetVersion          uint64
	CertifiedDirectoryRevision uint64
}

func (proof PreparedReplicaProof) Valid() bool {
	return proof.IntentID != ([32]byte{}) && !invalidGroupKey(proof.Group) &&
		proof.Distribution != "" && proof.Shard != "" && proof.TargetMember != 0 &&
		proof.TargetNode != (rafttransport.NodeID{}) && proof.TargetNodeIncarnation != 0 &&
		proof.TargetStoreID != ([16]byte{}) && proof.TargetEndpoint != "" &&
		proof.TargetNativeEndpoint != "" && proof.TargetControlEndpoint != "" &&
		proof.TargetEndpoint != proof.TargetNativeEndpoint &&
		proof.TargetEndpoint != proof.TargetControlEndpoint &&
		proof.TargetNativeEndpoint != proof.TargetControlEndpoint &&
		proof.ExpectedRosterDigest != (replication.Digest{}) &&
		proof.ExpectedDescriptorDigest != (replication.Digest{}) &&
		proof.ExpectedManifestDigest != (replication.Digest{}) &&
		proof.RelationManifestDigest != (replication.Digest{}) &&
		proof.DescriptorDigest != (replication.Digest{}) && proof.ManifestDigest != (replication.Digest{}) &&
		proof.EnrollmentDigest != (replication.Digest{}) && proof.Command.Valid() &&
		proof.AllocationGeneration != 0 && proof.CatalogGeneration != 0 &&
		((proof.AppliedIndex == 0 && proof.ReplicaSetVersion == 0) ||
			(proof.AppliedIndex != 0 && proof.ReplicaSetVersion != 0 &&
				proof.ReplicaSetVersion == proof.Command.ReplicaSetVersion)) &&
		proof.ExpectedDescriptorDigest == proof.DescriptorDigest &&
		proof.ExpectedManifestDigest == proof.ManifestDigest &&
		proof.CertifiedDirectoryRevision != 0 && proof.EnrollmentDigest == proof.ComputedEnrollmentDigest()
}

// InstallationFenceValid distinguishes pre-membership preparation from the
// later learner-installation observation. A prepared target has no applied
// index yet; once either observation field is present, both fields and the
// exact command replica-set version are required.
func (proof PreparedReplicaProof) InstallationFenceValid() bool {
	return (proof.AppliedIndex == 0 && proof.ReplicaSetVersion == 0) ||
		(proof.AppliedIndex != 0 && proof.ReplicaSetVersion != 0 &&
			proof.ReplicaSetVersion == proof.Command.ReplicaSetVersion)
}

// CertifiedEnrollmentReceipt records the catalog publication that made a
// prepared target an enrolled member. It is intentionally separate from the
// immutable Reserved intent: publishing the target advances the catalog
// generation, so later grant and move commands must use the enrolled cut.
type CertifiedEnrollmentReceipt struct {
	IntentID                         [32]byte
	IntentDigest                     replication.Digest
	BaseCatalogGeneration            uint64
	BaseCatalogHeadDigest            replication.Digest
	BaseDescriptorDigest             replication.Digest
	PublicationPredecessorGeneration uint64
	PublicationPredecessorHeadDigest replication.Digest
	EnrolledCatalogGeneration        uint64
	EnrolledCatalogHeadDigest        replication.Digest
	EnrolledDescriptorDigest         replication.Digest
	Target                           ReplicaIdentity
	InitialReplicaSetVersion         uint64
	GrantDigest                      replication.Digest
	TransitionID                     [32]byte
}

func (receipt CertifiedEnrollmentReceipt) Valid() bool {
	return receipt.IntentID != ([32]byte{}) &&
		receipt.IntentDigest != (replication.Digest{}) &&
		receipt.BaseCatalogGeneration != 0 &&
		receipt.BaseCatalogHeadDigest != (replication.Digest{}) &&
		receipt.BaseDescriptorDigest != (replication.Digest{}) &&
		receipt.PublicationPredecessorGeneration != 0 &&
		receipt.PublicationPredecessorGeneration >= receipt.BaseCatalogGeneration &&
		receipt.PublicationPredecessorHeadDigest != (replication.Digest{}) &&
		receipt.EnrolledCatalogGeneration > receipt.BaseCatalogGeneration &&
		receipt.EnrolledCatalogGeneration == receipt.PublicationPredecessorGeneration+1 &&
		receipt.EnrolledCatalogHeadDigest != (replication.Digest{}) &&
		receipt.EnrolledDescriptorDigest != (replication.Digest{}) &&
		receipt.Target.Valid() && receipt.InitialReplicaSetVersion != 0 &&
		receipt.GrantDigest != (replication.Digest{}) && receipt.TransitionID != ([32]byte{})
}

// ComputedEnrollmentDigest is the immutable proof digest consumed by the
// membership grant boundary.  It is calculated over the complete proof with
// the digest field cleared, so an arbitrary nonzero witness cannot pass.
func (proof PreparedReplicaProof) ComputedEnrollmentDigest() replication.Digest {
	copyOfProof := proof
	copyOfProof.EnrollmentDigest = replication.Digest{}
	raw, err := vibejson.Marshal(&copyOfProof)
	if err != nil {
		return replication.Digest{}
	}
	return sha256.Sum256(raw)
}

// GroupEnrollmentIntent is the single active transition for one group.  It
// carries both source and target identities so restarts cannot rediscover a
// different process behind a reused endpoint or member ID.
type GroupEnrollmentIntent struct {
	IntentID [32]byte
	// ParentScalingIntentID binds controller-created enrollments to their
	// durable operator intent. Zero is reserved for standalone enrollments.
	ParentScalingIntentID     [32]byte
	ReservedMigrationBytes    uint64
	Group                     raftmember.GroupKey
	Distribution              distribution.DistributionName
	Shard                     distribution.ShardID
	AllocationGeneration      distribution.ShardAllocationGeneration
	CatalogGeneration         uint64
	ExpectedCatalogHeadDigest replication.Digest
	ReplicaOrdinal            uint8
	Source                    ReplicaIdentity
	SnapshotSourceMember      uint64
	Target                    ReplicaIdentity
	ExpectedRosterDigest      replication.Digest
	ExpectedDescriptorDigest  replication.Digest
	ExpectedManifestDigest    replication.Digest
	ExpectedCommand           raftservice.CommandFence
	TargetNodeRevision        uint64
	// PreparationClaim is a durable side-effect fence.  A controller must
	// claim the Reserved row before invoking node-control PrepareReplica;
	// cancellation is rejected while this claim is present.
	PreparationClaim [32]byte
	State            EnrollmentState
	Revision         uint64
	Proof            *PreparedReplicaProof
	Receipt          *CertifiedEnrollmentReceipt
	MoveOperationID  [32]byte
}

func (intent GroupEnrollmentIntent) Valid() bool {
	if intent.IntentID == ([32]byte{}) || invalidGroupKey(intent.Group) || intent.Distribution == "" ||
		intent.Shard == "" || intent.AllocationGeneration == 0 || intent.CatalogGeneration == 0 ||
		intent.Source.Member == 0 || !intent.Source.Valid() || intent.SnapshotSourceMember == 0 ||
		intent.Target.Member == 0 || !intent.Target.Valid() || intent.Source.Member == intent.Target.Member ||
		intent.Source.Node == intent.Target.Node || intent.ReplicaOrdinal >= ServingReplicaCount ||
		intent.ExpectedRosterDigest == (replication.Digest{}) ||
		intent.ExpectedDescriptorDigest == (replication.Digest{}) ||
		intent.ExpectedManifestDigest == (replication.Digest{}) || !intent.ExpectedCommand.Valid() ||
		intent.TargetNodeRevision == 0 || !intent.State.Valid() || intent.Revision == 0 {
		return false
	}
	if intent.PreparationClaim != ([32]byte{}) &&
		(intent.State != EnrollmentReserved || intent.PreparationClaim != EnrollmentPreparationClaim(intent)) {
		return false
	}
	if intent.Proof != nil && (!intent.Proof.Valid() || intent.Proof.IntentID != intent.IntentID ||
		intent.Proof.Group != intent.Group || intent.Proof.Distribution != intent.Distribution ||
		intent.Proof.Shard != intent.Shard || intent.Proof.ReplicaOrdinal != intent.ReplicaOrdinal ||
		intent.Proof.AllocationGeneration != intent.AllocationGeneration ||
		intent.Proof.CatalogGeneration != intent.CatalogGeneration ||
		intent.Proof.TargetMember != intent.Target.Member ||
		intent.Proof.TargetNode != intent.Target.Node ||
		intent.Proof.TargetNodeIncarnation != intent.Target.NodeIncarnation ||
		intent.Proof.TargetStoreID != intent.Target.StoreID ||
		intent.Proof.TargetEndpoint != intent.Target.Endpoint ||
		intent.Proof.TargetNativeEndpoint != intent.Target.NativeEndpoint ||
		intent.Proof.TargetControlEndpoint != intent.Target.ControlEndpoint ||
		intent.Proof.ExpectedRosterDigest != intent.ExpectedRosterDigest ||
		intent.Proof.ExpectedDescriptorDigest != intent.ExpectedDescriptorDigest ||
		intent.Proof.ExpectedManifestDigest != intent.ExpectedManifestDigest ||
		intent.Proof.DescriptorDigest != intent.ExpectedDescriptorDigest ||
		intent.Proof.ManifestDigest != intent.ExpectedManifestDigest ||
		intent.Proof.RelationManifestDigest != intent.ExpectedCommand.RelationManifestDigest ||
		intent.Proof.Command != intent.ExpectedCommand ||
		intent.Proof.CertifiedDirectoryRevision != intent.TargetNodeRevision) {
		return false
	}
	if (intent.State >= EnrollmentPrepared && intent.State <= EnrollmentComplete) && intent.Proof == nil {
		return false
	}
	if intent.Receipt != nil && (!intent.Receipt.Valid() ||
		intent.Receipt.IntentID != intent.IntentID ||
		intent.Receipt.IntentDigest != intent.Digest() ||
		intent.Receipt.Target != intent.Target ||
		intent.Receipt.BaseCatalogGeneration != intent.CatalogGeneration ||
		intent.ExpectedCatalogHeadDigest == (replication.Digest{}) ||
		intent.Receipt.BaseCatalogHeadDigest != intent.ExpectedCatalogHeadDigest ||
		intent.CatalogGeneration == ^uint64(0) ||
		intent.Receipt.EnrolledCatalogGeneration <= intent.CatalogGeneration ||
		intent.Receipt.BaseDescriptorDigest != intent.ExpectedDescriptorDigest ||
		intent.Receipt.InitialReplicaSetVersion != intent.ExpectedCommand.ReplicaSetVersion ||
		intent.Receipt.TransitionID != EnrollmentTransitionDigest(intent)) {
		return false
	}
	if intent.State < EnrollmentEnrolled && intent.Receipt != nil {
		return false
	}
	if intent.State == EnrollmentCancelled && (intent.Proof != nil || intent.Receipt != nil || intent.MoveOperationID != ([32]byte{})) {
		return false
	}
	if intent.State >= EnrollmentEnrolled && intent.State <= EnrollmentComplete && intent.Receipt == nil {
		return false
	}
	if intent.State >= EnrollmentMoving && intent.State <= EnrollmentComplete && intent.MoveOperationID == ([32]byte{}) {
		return false
	}
	return true
}

// Digest returns the immutable enrollment tuple digest.  State, record
// revision, proof, and move operation are deliberately excluded because they
// advance during the one durable transition.  Every other field is frozen
// across CAS, including both source and target identities and every catalog
// fence.
func (intent GroupEnrollmentIntent) Digest() replication.Digest {
	copyOfIntent := intent
	copyOfIntent.State = EnrollmentReserved
	copyOfIntent.Revision = 0
	copyOfIntent.Proof = nil
	copyOfIntent.Receipt = nil
	copyOfIntent.MoveOperationID = [32]byte{}
	copyOfIntent.PreparationClaim = [32]byte{}
	raw, err := vibejson.Marshal(&copyOfIntent)
	if err != nil {
		return replication.Digest{}
	}
	return sha256.Sum256(raw)
}

// EnrollmentPreparationClaim is deterministic for the immutable intent and
// therefore survives controller restart.  The row CAS, rather than this
// digest, chooses the sole claimant.
func EnrollmentPreparationClaim(intent GroupEnrollmentIntent) [32]byte {
	var claim [32]byte
	if intent.IntentID == ([32]byte{}) {
		return claim
	}
	raw := append([]byte("vibedb/enrollment-preparation/1\x00"), intent.IntentID[:]...)
	return sha256.Sum256(raw)
}

// ValidateEnrollmentReceipt binds the two head digests observed by the
// catalog publisher to the immutable intent tuple. The intent intentionally
// stores the base descriptor and generation; the publisher supplies the
// linearizable head bytes it actually read so an arbitrary nonzero receipt
// digest cannot authorize a target publication.
func ValidateEnrollmentReceipt(intent GroupEnrollmentIntent, receipt CertifiedEnrollmentReceipt, baseHeadDigest, enrolledHeadDigest replication.Digest) bool {
	if !intent.Valid() || intent.State > EnrollmentPrepared ||
		baseHeadDigest == (replication.Digest{}) || enrolledHeadDigest == (replication.Digest{}) ||
		intent.ExpectedCatalogHeadDigest == (replication.Digest{}) ||
		receipt.BaseCatalogHeadDigest != intent.ExpectedCatalogHeadDigest ||
		receipt.PublicationPredecessorHeadDigest != baseHeadDigest ||
		receipt.EnrolledCatalogHeadDigest != enrolledHeadDigest {
		return false
	}
	copyOfIntent := intent
	copyOfIntent.State = EnrollmentEnrolled
	copyOfIntent.Revision++
	copyOfIntent.Receipt = &receipt
	return copyOfIntent.Valid()
}

func invalidGroupKey(group raftmember.GroupKey) bool {
	return group.ClusterID == ([16]byte{}) || group.ClusterIncarnation == ([16]byte{}) ||
		group.TopologyRecoveryEpoch == 0 || group.ShardIncarnation == ([16]byte{}) ||
		group.GroupID == ([16]byte{})
}
