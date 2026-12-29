//go:build !norepl

package driver

import (
	"context"
	"os"

	"github.com/thesyncim/vibedb/internal/repldriver/schemacat"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/schemachange"
	"github.com/thesyncim/vibedb/store/durable"
)

func schemaCatErrors() schemacat.Errors {
	return schemacat.Errors{
		Closed:          ErrReplicatedApplyClosed,
		CatalogImage:    ErrReplicatedSchemaCatalogImage,
		DDLConflict:     ErrReplicatedSchemaDDLConflict,
		TxConflict:      ErrTransactionConflict,
		CatalogTooLarge: ErrCatalogTooLarge,
	}
}

func schemaCatLineageDeps() schemacat.LineageDeps {
	return schemacat.LineageDeps{
		MaxCatalogBytes: maxCatalogBytes,
		CatalogImageErr: ErrReplicatedSchemaCatalogImage,
		SyncDir:         syncDirectory,
		SyncHook:        replicatedSchemaDirectorySyncHook,
		ReadCatalogFile: readCatalogFile,
		ValidateImage:   ValidateReplicatedSchemaCatalogImage,
	}
}

func schemaCatActivationDeps() schemacat.ActivationDeps {
	return schemacat.ActivationDeps{
		MaxCatalogBytes:      maxCatalogBytes,
		Errors:               schemaCatErrors(),
		SyncDir:              syncDirectory,
		SyncHook:             replicatedSchemaDirectorySyncHook,
		CanonicalCatalogPath: canonicalCatalogPath,
		ReadCatalogFile:      readCatalogFile,
		ValidateImage:        ValidateReplicatedSchemaCatalogImage,
		Lineage:              schemaCatLineageDeps(),
	}
}

func stageMarkerToSchemacat(m replicatedSchemaStageMarker) schemacat.StageMarker {
	return schemacat.StageMarker{
		SchemaGeneration: m.schemaGeneration,
		SourceApplied:    m.sourceApplied,
		Membership:       m.membership,
		CatalogDigest:    m.catalogDigest,
		RelationWitness:  m.relationWitness,
		PlacementDigest:  m.placementDigest,
		ApplyContract:    m.applyContract,
		Authorization:    m.authorization,
		TargetWitness:    m.targetWitness,
		Storages:         m.storages,
		SourceStorages:   m.sourceStorages,
	}
}

func stageMarkerFromSchemacat(m schemacat.StageMarker) replicatedSchemaStageMarker {
	return replicatedSchemaStageMarker{
		schemaGeneration: m.SchemaGeneration,
		sourceApplied:    m.SourceApplied,
		membership:       m.Membership,
		catalogDigest:    m.CatalogDigest,
		relationWitness:  m.RelationWitness,
		placementDigest:  m.PlacementDigest,
		applyContract:    m.ApplyContract,
		authorization:    m.Authorization,
		targetWitness:    m.TargetWitness,
		storages:         m.Storages,
		sourceStorages:   m.SourceStorages,
	}
}

func activationToSchemacat(r replicatedSchemaActivation) schemacat.Activation {
	return schemacat.Activation{
		TargetDigest:     r.targetDigest,
		CommittedApplied: r.committedApplied,
		Command:          r.command,
	}
}

func activationFromSchemacat(r schemacat.Activation) replicatedSchemaActivation {
	return replicatedSchemaActivation{
		targetDigest:     r.TargetDigest,
		committedApplied: r.CommittedApplied,
		command:          r.Command,
	}
}

func lineageToSchemacat(l replicatedSchemaLineage) schemacat.Lineage {
	return schemacat.Lineage{
		Origin:     l.origin,
		Catalog:    l.catalog,
		Marker:     stageMarkerToSchemacat(l.marker),
		Activation: activationToSchemacat(l.activation),
	}
}

func lineageFromSchemacat(l schemacat.Lineage) replicatedSchemaLineage {
	return replicatedSchemaLineage{
		origin:     l.Origin,
		catalog:    l.Catalog,
		marker:     stageMarkerFromSchemacat(l.Marker),
		activation: activationFromSchemacat(l.Activation),
	}
}

type schemaCatPublishHost struct {
	a *ReplicatedApply
}

func (h schemaCatPublishHost) Valid() bool     { return h.a != nil && h.a.database != nil }
func (h schemaCatPublishHost) DataDir() string { return h.a.database.dataDir }
func (h schemaCatPublishHost) Path() string    { return h.a.database.path }
func (h schemaCatPublishHost) Lock()           { h.a.database.mu.Lock() }
func (h schemaCatPublishHost) Unlock()         { h.a.database.mu.Unlock() }
func (h schemaCatPublishHost) CheckLocked() error {
	return h.a.checkLocked()
}
func (h schemaCatPublishHost) ObserveSchemaTransition(command []byte) (uint64, bool, error) {
	return h.a.machine.ObserveSchemaTransition(command)
}
func (h schemaCatPublishHost) HasCheckpointGroup() bool {
	return h.a.database.checkpointGroup != nil
}
func (h schemaCatPublishHost) FinalizeMembershipTransition(membership durable.CheckpointMembershipWitness, authorization [32]byte, applied uint64, commandDigest [32]byte) error {
	return h.a.database.checkpointGroup.FinalizeMembershipTransition(membership, authorization, applied, commandDigest)
}
func (h schemaCatPublishHost) MarshalCatalogLocked() ([]byte, error) {
	bound, err := catalogSizeUpperBound(h.a.database.catalog)
	if err != nil {
		return nil, err
	}
	return appendCatalogJSON(make([]byte, 0, bound), h.a.database.catalog)
}
func (h schemaCatPublishHost) DirectorySync(dir string) error {
	return h.a.database.directorySync(dir)
}
func (h schemaCatPublishHost) WrapCatalogEnvelope(raw []byte) []byte {
	return wrapCatalogEnvelope(raw)
}
func (h schemaCatPublishHost) ReplaceCatalogFile(src, dst string) error {
	return replaceCatalogFile(src, dst)
}

type schemaCatTransitionHost struct {
	a *ReplicatedApply
}

func (h schemaCatTransitionHost) Valid() bool     { return h.a != nil && h.a.database != nil }
func (h schemaCatTransitionHost) DataDir() string { return h.a.database.dataDir }
func (h schemaCatTransitionHost) RLock()          { h.a.database.mu.RLock() }
func (h schemaCatTransitionHost) RUnlock()        { h.a.database.mu.RUnlock() }
func (h schemaCatTransitionHost) CheckLocked() error {
	return h.a.checkLocked()
}
func (h schemaCatTransitionHost) ReadTransitionSourceLocked(sourceApplied uint64) (schemacat.TransitionSourceState, error) {
	d := h.a.database
	base := d.catalog.getReplicatedShardStore()
	apply := d.catalog.getReplicatedApply()
	if base == nil || apply == nil {
		return schemacat.TransitionSourceState{}, ErrReplicatedSchemaCatalogImage
	}
	fromManifest, err := h.a.machine.RelationManifestDigest()
	if err != nil {
		return schemacat.TransitionSourceState{}, err
	}
	fromContract, err := h.a.machine.ApplyContractDigest()
	if err != nil {
		return schemacat.TransitionSourceState{}, err
	}
	fromPlacement, err := h.a.machine.RelationPlacementDigest()
	if err != nil {
		return schemacat.TransitionSourceState{}, err
	}
	publication := h.a.machine.Published()
	bound, err := catalogSizeUpperBound(d.catalog)
	if err != nil {
		return schemacat.TransitionSourceState{}, err
	}
	canonical, err := appendCatalogJSON(make([]byte, 0, bound), d.catalog)
	if err != nil {
		return schemacat.TransitionSourceState{}, err
	}
	return schemacat.TransitionSourceState{
		DataDir:             d.dataDir,
		Path:                d.path,
		SchemaGeneration:    base.RelationSchemaGeneration,
		Applied:             h.a.machine.Applied(),
		ContentUnchanged:    h.a.machine.ContentUnchangedSince(sourceApplied),
		ReplicaSetVersion:   publication.ReplicaSetVersion,
		From:                replicatedStateBindingAt(*base, apply.Placement.Range),
		FromManifest:        fromManifest,
		FromApplyContract:   fromContract,
		FromPlacementDigest: fromPlacement,
		SourceCanonical:     canonical,
	}, nil
}
func (h schemaCatTransitionHost) VerifySourceCatalogMatchesLocked(sourceRaw []byte, expectedFrom replicatedstate.Binding, expectedManifest [32]byte) error {
	h.a.database.mu.RLock()
	base := *h.a.database.catalog.getReplicatedShardStore()
	applyProfile := *h.a.database.catalog.getReplicatedApply()
	from := replicatedStateBindingAt(base, applyProfile.Placement.Range)
	h.a.database.mu.RUnlock()
	sourceCatalog, sourceImage, err := openReplicatedSchemaCatalogImage(sourceRaw)
	sourceRS := sourceCatalog.getReplicatedShardStore()
	sourceApply := sourceCatalog.getReplicatedApply()
	if err != nil || sourceImage.SchemaGeneration != expectedFrom.SchemaGeneration ||
		sourceImage.RelationManifestDigest != expectedManifest || expectedFrom != from ||
		!sourceRS.Equal(base) ||
		sourceApply == nil || !sourceApply.equal(applyProfile) ||
		(sourceApply.Placement.ShardKeys == nil) != (applyProfile.Placement.ShardKeys == nil) {
		return ErrReplicatedSchemaCatalogImage
	}
	return nil
}
func (h schemaCatTransitionHost) ObserveSchemaTransitionAlias(local, committed []byte) (uint64, bool, error) {
	return h.a.ObserveReplicatedSchemaTransitionAlias(local, committed)
}

type schemaCatDiscardHost struct {
	a *ReplicatedApply
}

func (h schemaCatDiscardHost) LockShadow(ctx context.Context) (*os.Root, func(), error) {
	return h.a.lockSchemaDDLShadow(ctx)
}
func (h schemaCatDiscardHost) Lock()              { h.a.database.mu.Lock() }
func (h schemaCatDiscardHost) Unlock()            { h.a.database.mu.Unlock() }
func (h schemaCatDiscardHost) CheckLocked() error { return h.a.checkLocked() }
func (h schemaCatDiscardHost) CheckActivationBaseLocked() error {
	return h.a.checkActivationBaseLocked()
}
func (h schemaCatDiscardHost) Path() string    { return h.a.database.path }
func (h schemaCatDiscardHost) DataDir() string { return h.a.database.dataDir }
func (h schemaCatDiscardHost) SchemaGeneration() (uint64, bool) {
	rs := h.a.database.catalog.getReplicatedShardStore()
	if rs == nil {
		return 0, false
	}
	return rs.RelationSchemaGeneration, true
}
func (h schemaCatDiscardHost) CaptureTable() *durable.Table {
	return h.a.database.getReplicatedCaptureTable()
}
func (h schemaCatDiscardHost) SchemaCapture() *schemachange.SourceCapture {
	return h.a.schemaCapture
}
func (h schemaCatDiscardHost) SetSchemaCapture(c *schemachange.SourceCapture) {
	h.a.schemaCapture = c
}
func (h schemaCatDiscardHost) AttachTransitionCaptureTarget(target replicatedstate.TransitionCaptureTarget) error {
	return h.a.machine.AttachTransitionCaptureTarget(target)
}
func (h schemaCatDiscardHost) DiscardUnpublishedCapture(capture *schemachange.SourceCapture, header [32]byte, generation uint64) (bool, error) {
	return h.a.machine.DiscardUnpublishedCapture(capture, header, generation)
}
func (h schemaCatDiscardHost) ReadShadowRecord(root *os.Root) ([32]byte, uint64, schemachange.CaptureConfig, []byte, bool, func(string) (bool, error), error) {
	shadow, found, err := readSchemaDDLShadowRecord(root)
	if err != nil || !found {
		return [32]byte{}, 0, schemachange.CaptureConfig{}, nil, found, nil, err
	}
	matchesRetired := func(path string) (bool, error) {
		lineage, selected, err := selectedSchemaLineage(path)
		if err != nil {
			return false, err
		}
		return selected && schemaShadowMatchesRetiredLineage(shadow, lineage), nil
	}
	return shadow.Shadow.Operation, shadow.SourceGeneration, shadow.Capture, shadow.Shadow.Catalog, true, matchesRetired, nil
}
func (h schemaCatDiscardHost) HasBuildForOp(root *os.Root, op [32]byte) (bool, error) {
	prior, built, err := readSchemaDDLBuildRecord(root)
	return built && prior.Operation == op, err
}
func (h schemaCatDiscardHost) RemoveReservedImagesForCatalog(dataDir string, catalog []byte) error {
	target, _, err := openReplicatedSchemaCatalogImage(catalog)
	if err != nil {
		return err
	}
	return removeReservedSchemaDDLImages(dataDir, target)
}
func (h schemaCatDiscardHost) ShadowFault(stage string) error {
	return schemaDDLShadowFault(stage)
}
func (h schemaCatDiscardHost) SyncDir(path string) error {
	return syncDirectory(path)
}
func (h schemaCatDiscardHost) SyncHook(path string) error {
	if replicatedSchemaDirectorySyncHook != nil {
		return replicatedSchemaDirectorySyncHook(path)
	}
	return nil
}
func (h schemaCatDiscardHost) ConflictError() error {
	return ErrReplicatedSchemaDDLConflict
}

type schemaCatJournalBuildHost struct {
	a *ReplicatedApply
}

func (h schemaCatJournalBuildHost) Valid() bool {
	return h.a != nil && h.a.database != nil
}
func (h schemaCatJournalBuildHost) ReadBuildSource(expectedApplied uint64) (string, []byte, uint64, bool, error) {
	core := h.a.database
	core.mu.RLock()
	err := h.a.checkLocked()
	var source []byte
	var generation uint64
	var unchanged bool
	if err == nil {
		source, err = appendCatalogJSON(nil, core.catalog)
		generation = core.catalog.getReplicatedShardStore().RelationSchemaGeneration
		unchanged = h.a.machine.ContentUnchangedSince(expectedApplied)
	}
	directory := core.dataDir
	core.mu.RUnlock()
	return directory, source, generation, unchanged, err
}
func (h schemaCatJournalBuildHost) RejectMutableShadow(directory string) error {
	return rejectMutableSchemaShadow(directory)
}
func (h schemaCatJournalBuildHost) BuildTarget(ctx context.Context, expectedApplied uint64, text string, hasPrevious bool, previousCatalog []byte, onReserve func(raw []byte) error) (schemacat.DDLTarget, error) {
	directory := h.a.database.dataDir
	reserve := func(target *catalogFile) error {
		if hasPrevious {
			if err := reuseReservedSchemaDDLTarget(directory, target, previousCatalog); err != nil {
				return err
			}
		}
		raw, err := appendCatalogJSON(nil, *target)
		if err != nil {
			return err
		}
		return onReserve(raw)
	}
	return h.a.buildReplicatedSchemaDDLTarget(ctx, expectedApplied, text, reserve)
}

var (
	_ schemacat.PublishHost      = schemaCatPublishHost{}
	_ schemacat.TransitionHost   = schemaCatTransitionHost{}
	_ schemacat.DiscardHost      = schemaCatDiscardHost{}
	_ schemacat.JournalBuildHost = schemaCatJournalBuildHost{}
)
