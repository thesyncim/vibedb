package clusterdriver

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/repldriver/schemacat"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/bytemap"
)

// ReplicatedSchemaTargetProof binds the canonical catalog image to the exact
// immutable relation images and deterministic apply contract prepared for it.
type ReplicatedSchemaTargetProof = schemacat.TargetProof

// CertifyReplicatedSchemaTarget opens only non-serving target storage names
// from ReplicatedSchemaTargetDirectory and computes their bounded
// content/cardinality/placement certificate.
func (a *ReplicatedApply) CertifyReplicatedSchemaTarget(
	raw []byte,
) (proof ReplicatedSchemaTargetProof, resultErr error) {
	return a.certifyReplicatedSchemaTarget(raw, nil)
}

// PrepareReplicatedSchemaTarget performs the same immutable image audit and,
// only if no entry after expectedApplied could have changed the live machine's
// rows or schema, prepares the exact checkpoint replacement membership.
func (a *ReplicatedApply) PrepareReplicatedSchemaTarget(
	raw []byte,
	expectedApplied uint64,
	authorization [sha256.Size]byte,
) (ReplicatedSchemaTargetProof, error) {
	if expectedApplied == 0 || authorization == ([sha256.Size]byte{}) {
		return ReplicatedSchemaTargetProof{}, ErrReplicatedSchemaCatalogImage
	}
	return a.certifyReplicatedSchemaTarget(raw, func(
		staged *database,
		target ReplicatedShardStoreIdentity,
		proof *ReplicatedSchemaTargetProof,
	) error {
		return a.prepareVerifiedSchemaMembership(raw, expectedApplied, authorization, staged, target, proof)
	})
}

func (a *ReplicatedApply) prepareVerifiedSchemaMembership(raw []byte, expectedApplied uint64, authorization [32]byte,
	staged *database, target ReplicatedShardStoreIdentity, proof *ReplicatedSchemaTargetProof,
) error {
	a.database.Lock()
	defer a.database.Unlock()
	if err := a.checkLocked(); err != nil || !a.machine.ContentUnchangedSince(expectedApplied) ||
		a.database.CheckpointGroup() == nil {
		return errors.Join(err, ErrReplicatedSchemaCatalogImage)
	}
	currentRS := a.database.Catalog().getReplicatedShardStore()
	if currentRS == nil {
		return ErrReplicatedSchemaCatalogImage
	}
	targetStorages := make([]string, len(target.Relations))
	for i := range target.Relations {
		targetStorages[i] = target.Relations[i].Storage
	}
	sourceStorages := make([]string, len(currentRS.Relations))
	for i := range currentRS.Relations {
		sourceStorages[i] = currentRS.Relations[i].Storage
	}
	return schemacat.CheckAndWritePreparedArtifacts(
		a.database.DataDir(), a.database.Path(),
		raw, expectedApplied, authorization,
		target.RelationSchemaGeneration, targetStorages, sourceStorages,
		func() (durable.CheckpointMembershipWitness, error) {
			// TODO(seam): *database staged apply/capture table setters & DriverStoreOps adapter not exported for staged *database
			staged.setReplicatedApplyTable(a.database.ReplicatedApplyTable())
			staged.setReplicatedCaptureTable(a.database.ReplicatedCaptureTable())
			members, err := replicatedApplyCheckpointMembers(target, staged)
			if err != nil {
				return durable.CheckpointMembershipWitness{}, err
			}
			return a.database.CheckpointGroup().PrepareMembershipTransition(members, authorization)
		},
		proof,
		schemaCatActivationDeps(),
	)
}

// RecoverPreparedReplicatedSchemaTarget reconstructs the bounded target proof
// from the exact canonical catalog plus the durable membership marker.
func (a *ReplicatedApply) RecoverPreparedReplicatedSchemaTarget(
	raw []byte,
	requestDigest [sha256.Size]byte,
) (ReplicatedSchemaTargetProof, error) {
	return a.recoverReplicatedSchemaTarget(raw, requestDigest, true)
}

// RecoverCommittedReplicatedSchemaTarget re-audits the exact immutable target
// after the source machine applied a peer's proposal of the same change.
func (a *ReplicatedApply) RecoverCommittedReplicatedSchemaTarget(
	raw []byte, requestDigest [sha256.Size]byte,
) (ReplicatedSchemaTargetProof, error) {
	return a.recoverReplicatedSchemaTarget(raw, requestDigest, false)
}

func (a *ReplicatedApply) recoverReplicatedSchemaTarget(
	raw []byte, requestDigest [sha256.Size]byte, requireUnchanged bool,
) (ReplicatedSchemaTargetProof, error) {
	if a == nil || a.database == nil || requestDigest == ([32]byte{}) {
		return ReplicatedSchemaTargetProof{}, ErrReplicatedSchemaCatalogImage
	}
	sourceApplied, err := schemacat.ValidatePreparedMarkerForRecovery(a.database.DataDir(), raw, requestDigest, schemaCatActivationDeps())
	if err != nil {
		return ReplicatedSchemaTargetProof{}, err
	}
	verified, err := a.preflightReplicatedSchemaTarget(context.Background(), raw, sourceApplied, requireUnchanged)
	if err != nil {
		return ReplicatedSchemaTargetProof{}, err
	}
	proof := verified.proof
	if err := verified.Close(); err != nil {
		return ReplicatedSchemaTargetProof{}, err
	}
	return a.recoverPreparedSchemaTargetProof(raw, requestDigest, proof)
}

func (a *ReplicatedApply) recoverPreparedSchemaTargetProof(raw []byte, requestDigest [32]byte, proof ReplicatedSchemaTargetProof) (ReplicatedSchemaTargetProof, error) {
	return schemacat.RecoverPreparedProof(a.database.DataDir(), raw, requestDigest, proof, schemaCatActivationDeps())
}

// ObservePreparedReplicatedSchemaTarget settles a durable prepare after a
// restart without opening the serving apply machine or rescanning relation rows.
func ObservePreparedReplicatedSchemaTarget(
	path string, raw []byte, requestDigest [sha256.Size]byte,
) ([sha256.Size]byte, bool, error) {
	return schemacat.ObservePreparedTarget(path, raw, requestDigest, schemaCatActivationDeps())
}

func (a *ReplicatedApply) certifyReplicatedSchemaTarget(
	raw []byte,
	settle func(*database, ReplicatedShardStoreIdentity, *ReplicatedSchemaTargetProof) error,
) (proof ReplicatedSchemaTargetProof, resultErr error) {
	return a.certifyReplicatedSchemaTargetWithHandoff(raw, settle, nil)
}

func (a *ReplicatedApply) certifyReplicatedSchemaTargetWithHandoff(
	raw []byte,
	settle func(*database, ReplicatedShardStoreIdentity, *ReplicatedSchemaTargetProof) error,
	handoff *VerifiedReplicatedSchemaTarget,
) (proof ReplicatedSchemaTargetProof, resultErr error) {
	if a == nil || a.database == nil || a.owner == nil {
		return proof, ErrReplicatedApplyClosed
	}
	if handoff == nil {
		if err := rejectMutableSchemaShadow(a.database.DataDir()); err != nil {
			return proof, err
		}
	}
	targetCatalog, image, err := openReplicatedSchemaCatalogImage(raw)
	if err != nil {
		return proof, err
	}
	a.database.RLock()
	if err = a.checkLocked(); err != nil {
		a.database.RUnlock()
		return proof, err
	}
	current := a.database.Catalog().getReplicatedShardStore()
	targetRS := targetCatalog.getReplicatedShardStore()
	targetApply := targetCatalog.getReplicatedApply()
	currentSS := a.database.Catalog().getShardStore()
	currentApply := a.database.Catalog().getReplicatedApply()
	targetSS := targetCatalog.getShardStore()
	if current == nil || targetRS == nil ||
		targetApply == nil || currentSS == nil || currentApply == nil {
		a.database.RUnlock()
		return proof, ErrReplicatedSchemaCatalogImage
	}
	wantBinding := current.Binding
	wantBinding.Authority.SchemaGeneration++
	targetIdentity := targetRS.Clone()
	wantApply := *currentApply
	wantApply.ValidationDigest = targetApply.ValidationDigest
	if targetIdentity.Binding != wantBinding ||
		targetIdentity.RelationSchemaGeneration != wantBinding.Authority.SchemaGeneration ||
		targetIdentity.LogID != current.LogID ||
		validateReplicatedUserTableName(targetIdentity.UserTable) != nil ||
		!slices.Equal(targetIdentity.UserPrimaryKeys, current.UserPrimaryKeys) ||
		targetSS == nil ||
		*targetSS != *currentSS ||
		!targetApply.equal(wantApply) {
		a.database.RUnlock()
		return proof, ErrReplicatedSchemaCatalogImage
	}
	var currentStorages bytemap.Set
	currentStorages.Reserve(len(current.Relations) + 2)
	for ordinal := range current.Relations {
		currentStorages.AddString(current.Relations[ordinal].Storage)
	}
	currentStorages.AddString(currentApply.Storage)
	currentStorages.AddString(currentApply.CaptureStorage)
	dataDir := filepath.Join(a.database.DataDir(), replicatedSchemaTargetsDirectory)
	a.database.RUnlock()
	directory, err := os.Lstat(dataDir)
	if err != nil || !directory.IsDir() || directory.Mode()&os.ModeSymlink != 0 {
		return proof, errors.Join(ErrReplicatedSchemaCatalogImage, err)
	}

	// TODO(seam): *database / *table staging construction; use driver.NewNameTable when TableHost/CatalogHost staging constructor is exported
	staged := &database{catalog: targetCatalog, tables: driver.NewNameTable[*table](len(targetIdentity.Relations))}
	opened := make([]*table, 0, len(targetIdentity.Relations))
	defer func() {
		if handoff != nil && handoff.staged == staged && resultErr == nil {
			return
		}
		for i := len(opened) - 1; i >= 0; i-- {
			resultErr = errors.Join(resultErr, opened[i].collection.Close(), opened[i].file.Close())
		}
	}()
	for ordinal := range targetIdentity.Relations {
		relation := targetIdentity.Relations[ordinal]
		if currentStorages.HasString(relation.Storage) {
			return proof, fmt.Errorf(
				"%w: target relation %q reuses serving storage",
				ErrReplicatedSchemaCatalogImage, relation.Table,
			)
		}
		meta := targetCatalog.Tables.get(relation.Table)
		if meta == nil || meta.Storage != relation.Storage || !meta.Materialized {
			return proof, ErrReplicatedSchemaCatalogImage
		}
		staged.dataDir = dataDir
		path := staged.tablePathForMeta(meta)
		file, openErr := os.OpenFile(path, os.O_RDWR, 0)
		if openErr != nil {
			return proof, openErr
		}
		// TODO(seam): export TableHost.SetSchema/SetDurable/SetPrimary/File constructor for unpublished relation staging in sql/driver/cluster_seam_store.go
		candidate := &table{meta: meta, file: file}
		candidate.schema, openErr = meta.Schema.compile()
		if openErr != nil {
			_ = file.Close()
			return proof, openErr
		}
		options := driver.AsTableHost(candidate).DurableOptions()
		options.Indexes = nil
		candidate.collection, openErr = durable.Open(file, options)
		if openErr != nil {
			_ = file.Close()
			return proof, openErr
		}
		if relation.Kind == ReplicatedShardRelationJSON {
			candidate.primary, openErr = vibejson.CompilePointer(meta.PrimaryKey)
			if openErr != nil {
				_ = candidate.collection.Close()
				_ = file.Close()
				return proof, openErr
			}
		}
		staged.tables.set(relation.Table, candidate)
		opened = append(opened, candidate)
	}
	applyIdentity := targetApply.identity()
	relations, err := replicatedApplyRelations(targetIdentity, applyIdentity, staged, a)
	if err != nil {
		return proof, err
	}
	binding := replicatedStateBindingAt(targetIdentity, applyIdentity.Placement.Range)
	var identities []durable.ImageIdentity
	if handoff != nil {
		identities = make([]durable.ImageIdentity, len(opened))
		for i, candidate := range opened {
			var ok bool
			identities[i], ok = candidate.collection.DurableImageIdentity()
			if !ok {
				return proof, ErrReplicatedSchemaCatalogImage
			}
		}
	}
	var certificate schemacat.RelationImageCertificate
	var audit *schemacat.SchemaImageAudit
	if handoff != nil {
		audit, err = schemacat.AuditSchemaImages(binding, relations)
		certificate = audit.Certificate()
	} else {
		certificate, err = schemacat.CertifyRelationImages(binding, relations)
	}
	if err != nil || certificate.ManifestDigest != image.RelationManifestDigest {
		return proof, errors.Join(err, ErrReplicatedSchemaCatalogImage)
	}
	for i := range identities {
		if !opened[i].collection.MatchesDurableImage(identities[i]) {
			return proof, driver.ErrTransactionConflict
		}
	}
	contract, err := schemacat.RelationBundleApplyContractDigest(
		binding, relations, schemacat.BundleApplyContractOptions{
			MaxSessions: applyIdentity.MaxSessions, RetryWindow: applyIdentity.RetryWindow,
			RequestLedgerCapacityBytes:       applyIdentity.RequestLedgerCapacityBytes,
			RequestLedgerCleanupReserveBytes: applyIdentity.RequestLedgerCleanupReserveBytes,
			RequestLedgerRange: schemacat.RequestLedgerRange{
				Start:    schemacat.LedgerHome(applyIdentity.RequestLedgerRangeStart),
				End:      schemacat.LedgerHome(applyIdentity.RequestLedgerRangeEnd),
				Identity: schemacat.RequestLedgerDigest(applyIdentity.RequestLedgerRangeIdentity),
			},
		},
	)
	if err != nil {
		return proof, err
	}
	proof = ReplicatedSchemaTargetProof{
		Catalog: image, Relations: certificate, ApplyContract: contract,
	}
	if settle != nil {
		if err := settle(staged, targetIdentity, &proof); err != nil {
			return proof, err
		}
	} else if handoff != nil {
		proof.SourceApplied = handoff.expectedApplied
	} else {
		a.database.RLock()
		if err := a.checkLocked(); err == nil {
			proof.SourceApplied = a.machine.Applied()
		}
		a.database.RUnlock()
	}
	proof.Witness = replicatedSchemaTargetProofDigest(proof)
	if handoff != nil {
		handoff.staged, handoff.target, handoff.proof = staged, targetIdentity, proof
		handoff.opened, handoff.images = opened, identities
		handoff.audit = audit
	}
	return proof, nil
}

func replicatedSchemaTargetProofDigest(proof ReplicatedSchemaTargetProof) [sha256.Size]byte {
	return schemacat.TargetProofDigest(proof)
}
