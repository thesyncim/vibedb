package schemacat

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/store/durable"
)

var targetProofDomain = []byte("vibedb/sql/replicated-schema-target-proof\x00")

// TargetProofDigest computes the canonical digest binding catalog, relations,
// apply contract, source cut, and membership witness.
func TargetProofDigest(proof TargetProof) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(targetProofDomain)
	_, _ = h.Write(proof.Catalog.Digest[:])
	_, _ = h.Write(proof.Catalog.LocalRelationManifestDigest[:])
	_, _ = h.Write(proof.Catalog.ApplyProfileDigest[:])
	_, _ = h.Write(proof.Relations.Witness[:])
	_, _ = h.Write(proof.ApplyContract[:])
	var fixed [24]byte
	binary.LittleEndian.PutUint64(fixed[0:8], proof.SourceApplied)
	binary.LittleEndian.PutUint64(fixed[8:16], proof.Membership.Sequence)
	_, _ = h.Write(fixed[:16])
	_, _ = h.Write(proof.Membership.Source[:])
	_, _ = h.Write(proof.Membership.Target[:])
	var result [sha256.Size]byte
	_ = h.Sum(result[:0])
	return result
}

// RecoverPreparedProof binds an already audited image to its durable stage
// marker and target catalog without opening target tables or scanning rows.
func RecoverPreparedProof(
	dataDir string,
	raw []byte,
	requestDigest [32]byte,
	proof TargetProof,
	deps ActivationDeps,
) (TargetProof, error) {
	catalogImageErr := deps.Errors.CatalogImage
	marker, found, err := ReadStageMarker(dataDir, deps.SyncDir, catalogImageErr)
	if err != nil || !found || marker.Authorization != requestDigest ||
		marker.CatalogDigest != sha256.Sum256(raw) ||
		marker.CatalogDigest != proof.Catalog.Digest ||
		marker.RelationWitness != proof.Relations.Witness ||
		marker.PlacementDigest != proof.Relations.PlacementDigest ||
		marker.ApplyContract != proof.ApplyContract {
		return proof, errors.Join(err, catalogImageErr)
	}
	proof.SourceApplied = marker.SourceApplied
	proof.Membership = marker.Membership
	proof.Witness = TargetProofDigest(proof)
	if proof.Witness != marker.TargetWitness {
		return proof, catalogImageErr
	}
	if _, err := ReadTargetCatalog(dataDir, proof.Catalog, deps.MaxCatalogBytes, deps.ValidateImage, catalogImageErr); err != nil {
		return TargetProof{}, err
	}
	if err := FenceFiles(dataDir, catalogImageErr, deps.SyncDir, deps.SyncHook,
		StageMarkerName, TargetCatalogName); err != nil {
		return TargetProof{}, err
	}
	return proof, nil
}

// ObservePreparedTarget settles a durable prepare after a restart without
// opening the serving apply machine or rescanning relation rows.
func ObservePreparedTarget(
	path string,
	raw []byte,
	requestDigest [sha256.Size]byte,
	deps ActivationDeps,
) ([sha256.Size]byte, bool, error) {
	catalogImageErr := deps.Errors.CatalogImage
	if path == "" || requestDigest == ([sha256.Size]byte{}) {
		return [sha256.Size]byte{}, false, catalogImageErr
	}
	image, err := deps.ValidateImage(raw)
	if err != nil {
		return [sha256.Size]byte{}, false, err
	}
	absolute, err := deps.CanonicalCatalogPath(path)
	if err != nil {
		return [sha256.Size]byte{}, false, err
	}
	marker, found, err := ReadStageMarker(absolute+".tables", deps.SyncDir, catalogImageErr)
	if err != nil || !found {
		return [sha256.Size]byte{}, found, err
	}
	if marker.CatalogDigest != image.Digest {
		retired, err := ProofRetired(absolute+".tables", marker.CatalogDigest, marker.SchemaGeneration, deps.Lineage)
		if err != nil || retired {
			return [sha256.Size]byte{}, false, err
		}
	}
	if marker.Authorization != requestDigest || marker.CatalogDigest != image.Digest ||
		marker.SchemaGeneration != image.SchemaGeneration || marker.TargetWitness == ([32]byte{}) {
		return [sha256.Size]byte{}, false, catalogImageErr
	}
	if _, err := ReadTargetCatalog(absolute+".tables", image, deps.MaxCatalogBytes, deps.ValidateImage, catalogImageErr); err != nil {
		return [sha256.Size]byte{}, false, err
	}
	if err := FenceFiles(absolute+".tables", catalogImageErr, deps.SyncDir, deps.SyncHook,
		StageMarkerName, TargetCatalogName); err != nil {
		return [sha256.Size]byte{}, false, err
	}
	return marker.TargetWitness, true, nil
}

// CheckAndWritePreparedArtifacts validates any prior stage marker, ensures the
// origin catalog is retained, prepares membership, and durably writes the
// target catalog and stage marker.
func CheckAndWritePreparedArtifacts(
	dataDir, path string,
	raw []byte,
	expectedApplied uint64,
	authorization [32]byte,
	targetGeneration uint64,
	targetStorages, sourceStorages []string,
	prepareMembership func() (durable.CheckpointMembershipWitness, error),
	proof *TargetProof,
	deps ActivationDeps,
) error {
	catalogImageErr := deps.Errors.CatalogImage
	if prior, found, err := ReadStageMarker(dataDir, deps.SyncDir, catalogImageErr); err != nil {
		return err
	} else if found && prior.CatalogDigest == proof.Catalog.Digest {
		if prior.Authorization != authorization || prior.SourceApplied != expectedApplied {
			return catalogImageErr
		}
	} else if found && prior.CatalogDigest != proof.Catalog.Digest {
		retired, err := ProofRetired(dataDir, prior.CatalogDigest, prior.SchemaGeneration, deps.Lineage)
		if err != nil || !retired {
			return errors.Join(err, catalogImageErr)
		}
	}
	if err := EnsureOrigin(path, deps.Lineage); err != nil {
		return err
	}
	witness, err := prepareMembership()
	if err != nil {
		return err
	}
	proof.SourceApplied = expectedApplied
	proof.Membership = witness
	proof.Witness = TargetProofDigest(*proof)
	retiredFn := func(dir string, digest [32]byte, gen uint64) (bool, error) {
		return ProofRetired(dir, digest, gen, deps.Lineage)
	}
	if err := WriteTargetCatalog(dataDir, raw, proof.Catalog, deps.MaxCatalogBytes, deps.ValidateImage,
		deps.SyncDir, deps.SyncHook, retiredFn, catalogImageErr); err != nil {
		return err
	}
	storages, err := ParseStorageIDs(targetStorages, catalogImageErr)
	if err != nil {
		return err
	}
	srcStorages, err := ParseStorageIDs(sourceStorages, catalogImageErr)
	if err != nil {
		return err
	}
	return WriteStageMarker(dataDir, StageMarker{
		SchemaGeneration: targetGeneration,
		SourceApplied:    expectedApplied,
		Membership:       witness,
		CatalogDigest:    proof.Catalog.Digest,
		RelationWitness:  proof.Relations.Witness,
		PlacementDigest:  proof.Relations.PlacementDigest,
		ApplyContract:    proof.ApplyContract,
		Authorization:    authorization,
		TargetWitness:    proof.Witness,
		Storages:         storages,
		SourceStorages:   srcStorages,
	}, deps.SyncDir, deps.SyncHook, retiredFn, catalogImageErr)
}

// ValidatePreparedMarkerForRecovery checks that the stage marker exists and
// matches requestDigest and raw before auditing a retained shadow.
func ValidatePreparedMarkerForRecovery(dataDir string, raw []byte, requestDigest [32]byte, deps ActivationDeps) (uint64, error) {
	catalogImageErr := deps.Errors.CatalogImage
	marker, found, err := ReadStageMarker(dataDir, deps.SyncDir, catalogImageErr)
	if err != nil || !found || marker.Authorization != requestDigest || marker.CatalogDigest != sha256.Sum256(raw) {
		return 0, errors.Join(err, catalogImageErr)
	}
	return marker.SourceApplied, nil
}

// MatchesPreparedCatalogBytes reports whether a catalog digest equals raw's digest.
func MatchesPreparedCatalogBytes(expected, raw []byte) bool {
	return bytes.Equal(expected, raw)
}
