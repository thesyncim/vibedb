package clusterdriver

import (
	"crypto/sha256"
	"errors"

	"github.com/thesyncim/vibedb/internal/repldriver/schemacat"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

const replicatedSchemaActivationName = schemacat.ActivationName

func replicatedSchemaCatalogCASDigest(
	currentDigest, targetDigest, requestDigest, authorizationDigest [sha256.Size]byte,
) [sha256.Size]byte {
	return schemacat.CatalogCASDigest(currentDigest, targetDigest, requestDigest, authorizationDigest)
}

type replicatedSchemaActivation struct {
	targetDigest     [sha256.Size]byte
	committedApplied uint64
	command          []byte
}

func replicatedSchemaActivationMatchesCatalog(catalogPath string) (bool, error) {
	return schemacat.ActivationMatchesCatalog(catalogPath, schemaCatActivationDeps())
}

// PublishedReplicatedSchemaActivationIdentity returns the exact SQL and apply
// identities authenticated by a catalog whose digest matches the durable
// activation record. It is the crash-atomic restart authority; external
// identity files may still describe the drained source generation.
func PublishedReplicatedSchemaActivationIdentity(
	path string,
) (ReplicatedShardStoreIdentity, ReplicatedApplyIdentity, bool, error) {
	absolute, err := driver.CanonicalCatalogPath(path)
	if err != nil {
		return ReplicatedShardStoreIdentity{}, ReplicatedApplyIdentity{}, false, err
	}
	raw, found, err := driver.ReadCatalogFile(absolute)
	if err != nil || !found {
		return ReplicatedShardStoreIdentity{}, ReplicatedApplyIdentity{}, false, err
	}
	record, activationFound, err := readReplicatedSchemaActivation(absolute + ".tables")
	if err != nil || !activationFound {
		return ReplicatedShardStoreIdentity{}, ReplicatedApplyIdentity{}, false, err
	}
	catalog, image, err := openReplicatedSchemaCatalogImage(raw)
	if err != nil || record.targetDigest != image.Digest {
		return ReplicatedShardStoreIdentity{}, ReplicatedApplyIdentity{}, false, err
	}
	transition, err := schemacat.OpenSchemaTransition(record.command)
	// TODO(seam): export CatalogFile.GetReplicatedShardStore() / GetReplicatedApply() in sql/driver/cluster_seam_schema.go
	rs := catalog.getReplicatedShardStore()
	applyMeta := catalog.getReplicatedApply()
	if err != nil || transition.ToSchemaGeneration != image.SchemaGeneration ||
		transition.ToManifest != image.RelationManifestDigest ||
		rs == nil || applyMeta == nil {
		return ReplicatedShardStoreIdentity{}, ReplicatedApplyIdentity{}, false,
			errors.Join(err, ErrReplicatedSchemaCatalogImage)
	}
	if err := fencePublishedReplicatedSchemaCatalog(absolute); err != nil {
		return ReplicatedShardStoreIdentity{}, ReplicatedApplyIdentity{}, false, err
	}
	return rs.Clone(), applyMeta.identity(), true, nil
}

func encodeReplicatedSchemaActivation(record replicatedSchemaActivation) ([]byte, error) {
	return schemacat.EncodeActivation(activationToSchemacat(record), ErrReplicatedSchemaCatalogImage)
}

func decodeReplicatedSchemaActivation(raw []byte) (replicatedSchemaActivation, error) {
	r, err := schemacat.DecodeActivation(raw, ErrReplicatedSchemaCatalogImage)
	if err != nil {
		return replicatedSchemaActivation{}, err
	}
	return activationFromSchemacat(r), nil
}

func readReplicatedSchemaActivation(dataDir string) (replicatedSchemaActivation, bool, error) {
	r, found, err := schemacat.ReadActivation(dataDir, ErrReplicatedSchemaCatalogImage)
	if err != nil || !found {
		return replicatedSchemaActivation{}, found, err
	}
	return activationFromSchemacat(r), true, nil
}

func writeReplicatedSchemaActivation(dataDir string, record replicatedSchemaActivation) error {
	return schemacat.WriteActivation(dataDir, activationToSchemacat(record), schemaCatActivationDeps())
}

// ReplicatedSchemaCatalogCASDigest authenticates one exact canonical current
// catalog, prepared target, rollout request, and final authorization. It reads
// only the bounded catalog file and never scans relation data.
func (a *ReplicatedApply) ReplicatedSchemaCatalogCASDigest(
	proof ReplicatedSchemaTargetProof,
	requestDigest, authorizationDigest [sha256.Size]byte,
) ([sha256.Size]byte, error) {
	if a == nil || a.database == nil || requestDigest == ([sha256.Size]byte{}) ||
		authorizationDigest == ([sha256.Size]byte{}) {
		return [sha256.Size]byte{}, ErrReplicatedSchemaCatalogImage
	}
	a.database.RLock()
	if err := a.checkLocked(); err != nil {
		a.database.RUnlock()
		return [sha256.Size]byte{}, err
	}
	path := a.database.Path()
	a.database.RUnlock()
	return schemacat.ComputeCatalogCASDigest(path, proof, requestDigest, authorizationDigest, schemaCatActivationDeps())
}

// ObservePublishedReplicatedSchemaTransition returns the exact authenticated
// command only when its target catalog is the currently durable catalog.
func ObservePublishedReplicatedSchemaTransition(
	path string,
) (schemacat.SchemaTransitionView, bool, error) {
	return schemacat.ObservePublishedTransition(path, schemaCatActivationDeps())
}

// ObservePersistedReplicatedSchemaTransition returns the exact prepared
// command, including at the crash cut after its Raft commit but before catalog
// publication.
func ObservePersistedReplicatedSchemaTransition(
	path string,
) (schemacat.SchemaTransitionView, bool, error) {
	return schemacat.ObservePersistedTransition(path, schemaCatActivationDeps())
}

// ObservePersistedReplicatedSchemaCut returns the source cut the activation
// was staged at and the Raft index its command committed at, which is zero
// until the target catalog is published.
func ObservePersistedReplicatedSchemaCut(
	path string, command []byte,
) (sourceApplied, committedApplied uint64, err error) {
	return schemacat.ObservePersistedCut(path, command, schemaCatActivationDeps())
}

// ObserveDrainedReplicatedSchemaSource reports whether every source relation
// protected by the exact activation certificate has been reclaimed.
func ObserveDrainedReplicatedSchemaSource(path string, command []byte) (bool, error) {
	return schemacat.DrainPublishedSource(path, command, false, schemaCatActivationDeps())
}

// DrainPublishedReplicatedSchemaSource reclaims only old relation files after
// the caller has validated the catalog DrainProof and quiesced every old
// execution pin.
func DrainPublishedReplicatedSchemaSource(path string, command []byte) (bool, error) {
	return schemacat.DrainPublishedSource(path, command, true, schemaCatActivationDeps())
}

// PublishReplicatedSchemaCatalog performs the exact old->new catalog CAS only
// after the persisted machine proves the authorized schema command is its
// final durable Raft entry.
func (a *ReplicatedApply) PublishReplicatedSchemaCatalog() (bool, error) {
	return schemacat.PublishCatalog(schemaCatPublishHost{a: a}, schemaCatActivationDeps())
}

func validateReplicatedOpenRequest(
	path string,
	expected ReplicatedShardStoreIdentity,
	expectedApply ReplicatedApplyIdentity,
	opening []ReplicatedOpenOptions,
) (string, ReplicatedOpenOptions, error) {
	openOptions, err := replicatedOpeningOptions(opening)
	if err != nil {
		return "", ReplicatedOpenOptions{}, err
	}
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return "", ReplicatedOpenOptions{}, err
	}
	if err := validateReplicatedApplyIdentity(expectedApply, expected); err != nil {
		return "", ReplicatedOpenOptions{}, err
	}
	absolute, err := driver.CanonicalCatalogPath(path)
	if err != nil {
		return "", ReplicatedOpenOptions{}, err
	}
	return absolute, openOptions, nil
}

func resolveCommittedSchemaTransition(
	transition schemacat.SchemaTransitionView,
	rawCommand []byte,
	committedRaw string,
) ([]byte, schemacat.SchemaTransitionView, error) {
	return schemacat.ResolveCommittedTransition(transition, rawCommand, committedRaw, ErrReplicatedSchemaCatalogImage)
}

func verifyReplicatedSchemaCatalogIdentity(
	raw []byte,
	expected ReplicatedShardStoreIdentity,
	expectedApply ReplicatedApplyIdentity,
) error {
	selected, _, err := openReplicatedSchemaCatalogImage(raw)
	// TODO(seam): export CatalogFile.GetReplicatedShardStore() / GetReplicatedApply() in sql/driver/cluster_seam_schema.go
	selectedRS := selected.getReplicatedShardStore()
	selectedApply := selected.getReplicatedApply()
	if err != nil || selectedRS == nil || selectedApply == nil ||
		!selectedRS.Equal(expected) || !selectedApply.identity().Equal(expectedApply) {
		return errors.Join(err, ErrReplicatedSchemaCatalogImage)
	}
	return nil
}

// OpenReplicatedShardStoreWithSchemaTransition is the sole target-generation
// opener after catalog publication.
func OpenReplicatedShardStoreWithSchemaTransition(
	path string,
	expected ReplicatedShardStoreIdentity,
	expectedApply ReplicatedApplyIdentity,
	opening ...ReplicatedOpenOptions,
) (*Database, error) {
	absolute, openOptions, err := validateReplicatedOpenRequest(path, expected, expectedApply, opening)
	if err != nil {
		return nil, err
	}
	raw, found, err := driver.ReadCatalogFile(absolute)
	if err != nil || !found {
		return nil, errors.Join(err, ErrReplicatedSchemaCatalogImage)
	}
	image, err := ValidateReplicatedSchemaCatalogImage(raw)
	if err != nil || image.SchemaGeneration != expected.RelationSchemaGeneration ||
		image.Digest == ([32]byte{}) {
		return nil, errors.Join(err, ErrReplicatedSchemaCatalogImage)
	}
	dataDir := absolute + ".tables"
	record, activationFound, err := readReplicatedSchemaActivation(dataDir)
	if err != nil || !activationFound || record.targetDigest != image.Digest {
		return nil, errors.Join(err, ErrReplicatedSchemaCatalogImage)
	}
	transition, err := schemacat.OpenSchemaTransition(record.command)
	if err != nil || transition.ToSchemaGeneration != image.SchemaGeneration ||
		transition.ToManifest != image.RelationManifestDigest ||
		transition.ToApplyContract == ([32]byte{}) {
		return nil, errors.Join(err, ErrReplicatedSchemaCatalogImage)
	}
	machineCommand, machineTransition, err := schemacat.ResolveCommittedTransition(
		transition, record.command, openOptions.SchemaCommittedTransition, ErrReplicatedSchemaCatalogImage,
	)
	if err != nil {
		return nil, err
	}
	marker, markerFound, err := readReplicatedSchemaStageMarker(dataDir)
	if err != nil || !markerFound || marker.catalogDigest != image.Digest ||
		marker.schemaGeneration != image.SchemaGeneration ||
		marker.authorization != transition.RequestDigest ||
		marker.applyContract != transition.ToApplyContract || marker.placementDigest != transition.ToPlacementDigest {
		return nil, errors.Join(err, ErrReplicatedSchemaCatalogImage)
	}
	if err := verifyReplicatedSchemaCatalogIdentity(raw, expected, expectedApply); err != nil {
		return nil, err
	}
	if err := fencePublishedReplicatedSchemaCatalog(absolute); err != nil {
		return nil, err
	}
	if err := durable.ValidateFinalizedCheckpointMembershipTransition(
		dataDir, marker.membership, marker.authorization, record.committedApplied, sha256.Sum256(record.command),
	); err != nil {
		return nil, err
	}
	if err := activateReplicatedSchemaNamespace(dataDir, marker, expected, openOptions); err != nil {
		return nil, err
	}
	// TODO(seam): wire OpenWithPolicySpec ExpectedReplicatedApply and clusterdriver/driver type conversion in sql/driver/cluster_seam_store.go
	core, err := driver.OpenWithPolicySpec(path, nil, driver.OpenPolicy{
		Mode:                      driver.ShardStoreOpenReplicatedSchemaTransition,
		OpenOptions:               openOptions,
		ExpectedReplicated:        ownedReplicatedShardStoreIdentity(expected),
		ExpectedReplicatedApply:   expectedApply,
		SchemaTransition:          machineCommand,
		SchemaMembership:          marker.membership,
		SchemaCheckpointAuthority: transition.RequestDigest,
		SchemaAuthorization:       machineTransition.AuthorizationDigest,
		SchemaCatalogCAS:          machineTransition.CatalogCASDigest,
	})
	if err != nil {
		return nil, err
	}
	return wrapOpenedDatabase(core), nil
}

// PersistReplicatedSchemaTransition records the exact authorized command
// before proposal.
func (a *ReplicatedApply) PersistReplicatedSchemaTransition(command []byte) error {
	if a == nil || a.database == nil {
		return ErrReplicatedApplyClosed
	}
	return schemacat.PersistTransition(a.database.DataDir(), command, schemaCatActivationDeps())
}
