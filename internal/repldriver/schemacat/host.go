package schemacat

import (
	"crypto/sha256"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	// TargetsDirectory stores private, unpublished schema target relation files.
	TargetsDirectory = ".schema-targets"
	// SourcesDirectory archives draining source relation files after activation.
	SourcesDirectory = ".schema-sources"
	// StageMarkerName is the durable membership-stage witness file.
	StageMarkerName = ".schema-membership-stage"
	// StageMarkerTemp is the temporary file used for atomic stage-marker writes.
	StageMarkerTemp = ".schema-membership-stage.tmp"
	// TargetCatalogName retains the exact canonical target catalog bytes.
	TargetCatalogName = ".schema-target-catalog"
	// TargetCatalogTemp is the temporary file used for atomic target-catalog writes.
	TargetCatalogTemp = ".schema-target-catalog.tmp"
	// StageHeaderBytes is the fixed header size of encoded stage markers.
	StageHeaderBytes = 304
	// StageChecksumBytes is the trailing checksum size of encoded stage markers.
	StageChecksumBytes = sha256.Size
	// OriginName holds the immutable origin catalog image for lineage tracking.
	OriginName = ".schema-origin"
	// LineageName holds the bounded selected, drained schema lineage slot.
	LineageName = ".schema-lineage"
	// ActivationName is the durable activation record file.
	ActivationName = ".schema-activation"
	// ActivationTemp is the temporary file used for atomic activation writes.
	ActivationTemp = ".schema-activation.tmp"
	// ActivationHeaderBytes is the fixed header size of encoded activation records.
	ActivationHeaderBytes = 56
	// DiscardName is the durable fence marker for discarding an online shadow.
	DiscardName = ".schema-ddl-discard"
	// JournalName is the shard-local durable journal file for finalized builds.
	JournalName = ".schema-ddl-build"
	// JournalMaxBytes bounds canonical encoded schema DDL journal files.
	JournalMaxBytes = 32 << 20
	// ShadowName is the shard-local durable journal file for online shadow builds.
	ShadowName = ".schema-ddl-shadow"
)

// Errors carries exact sentinel error values from the host driver so errors.Is
// and pointer equality are preserved across the package boundary.
type Errors struct {
	Closed          error
	CatalogImage    error
	DDLConflict     error
	TxConflict      error
	CatalogTooLarge error
}

// CatalogImage is the bounded public witness returned for an opaque rollout
// bundle. Field names and order match sql/driver.ReplicatedSchemaCatalogImage.
type CatalogImage struct {
	Bytes                       uint64
	Digest                      [sha256.Size]byte
	SchemaGeneration            uint64
	RelationManifestDigest      [sha256.Size]byte
	LocalRelationManifestDigest [sha256.Size]byte
	ApplyProfileDigest          [sha256.Size]byte
}

// MatchesRolloutTarget compares the fields a shard installer receives outside
// the opaque catalog bytes.
func (image CatalogImage) MatchesRolloutTarget(
	bytes uint64,
	digest [sha256.Size]byte,
	schemaGeneration uint64,
	relationManifest [sha256.Size]byte,
) bool {
	return image.Bytes != 0 && image.Bytes == bytes &&
		image.Digest != ([sha256.Size]byte{}) && image.Digest == digest &&
		image.SchemaGeneration != 0 && image.SchemaGeneration == schemaGeneration &&
		image.RelationManifestDigest != ([sha256.Size]byte{}) &&
		image.RelationManifestDigest == relationManifest
}

// TargetProof binds the canonical catalog image to the exact immutable relation
// images and deterministic apply contract prepared for it. Field names and
// order match sql/driver.ReplicatedSchemaTargetProof.
type TargetProof struct {
	Catalog       CatalogImage
	Relations     replicatedstate.RelationImageCertificate
	SourceApplied uint64
	Membership    durable.CheckpointMembershipWitness
	ApplyContract [sha256.Size]byte
	Witness       [sha256.Size]byte
}

// DDLTarget is an unpublished, certified schema successor. Field names and
// order match sql/driver.ReplicatedSchemaDDLTarget.
type DDLTarget struct {
	Catalog []byte
	Proof   TargetProof
	NoOp    bool
}

// DDLBuildRecord is the persisted canonical build journal record. Field names
// and order match sql/driver.schemaDDLBuildRecord for byte-exact vibejson
// encoding compatibility.
type DDLBuildRecord struct {
	Version          uint32
	Operation        [32]byte
	Applied          uint64
	SourceGeneration uint64
	SourceDigest     [32]byte
	SQL              string
	Ready            bool
	Target           DDLTarget
}

// RetainedBuildRecord is the detached, authenticated recovery view of the one
// retained build slot. Field names and order match
// sql/driver.ReplicatedSchemaDDLBuildRecord.
type RetainedBuildRecord struct {
	Operation                    [32]byte
	SourceApplied                uint64
	SourceSchemaGeneration       uint64
	SourceRelationManifestDigest [32]byte
	SQL                          string
	Target                       DDLTarget
}

// TransitionAuthority carries the three independently authenticated
// control-plane witnesses for the ordered Raft schema-transition entry.
// Field names and order match sql/driver.ReplicatedSchemaTransitionAuthority.
type TransitionAuthority struct {
	RequestDigest        [sha256.Size]byte
	AuthorizationDigest  [sha256.Size]byte
	CatalogCASDigest     [sha256.Size]byte
	CoordinationSequence uint64
	CoordinationSource   [sha256.Size]byte
	CoordinationTarget   [sha256.Size]byte
}

// StageMarker represents the persisted membership-stage marker record.
type StageMarker struct {
	SchemaGeneration uint64
	SourceApplied    uint64
	Membership       durable.CheckpointMembershipWitness
	CatalogDigest    [sha256.Size]byte
	RelationWitness  [sha256.Size]byte
	PlacementDigest  [sha256.Size]byte
	ApplyContract    [sha256.Size]byte
	Authorization    [sha256.Size]byte
	TargetWitness    [sha256.Size]byte
	Storages         [][32]byte
	SourceStorages   [][32]byte
}

// Activation represents the persisted schema activation record.
type Activation struct {
	TargetDigest     [sha256.Size]byte
	CommittedApplied uint64
	Command          []byte
}

// Lineage represents the bounded selected, drained schema lineage record.
type Lineage struct {
	Origin     [32]byte
	Catalog    []byte
	Marker     StageMarker
	Activation Activation
}

// DiscardRecord represents the durable shadow-discard marker.
type DiscardRecord struct {
	Operation  [32]byte
	Header     [32]byte
	Generation uint64
}
