package clusterdriver

import (
	"context"
	"os"

	"github.com/thesyncim/vibedb/internal/repldriver/schemacat"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

func schemaCatErrors() schemacat.Errors {
	return schemacat.Errors{
		Closed:          ErrReplicatedApplyClosed,
		CatalogImage:    ErrReplicatedSchemaCatalogImage,
		DDLConflict:     ErrReplicatedSchemaDDLConflict,
		TxConflict:      driver.ErrTransactionConflict,
		CatalogTooLarge: driver.ErrCatalogTooLarge,
	}
}

func schemaCatLineageDeps() schemacat.LineageDeps {
	return schemacat.LineageDeps{
		MaxCatalogBytes: driver.MaxCatalogBytes,
		CatalogImageErr: ErrReplicatedSchemaCatalogImage,
		SyncDir:         driver.SyncDirectory,
		SyncHook:        replicatedSchemaDirectorySyncHook,
		ReadCatalogFile: driver.ReadCatalogFile,
		ValidateImage:   ValidateReplicatedSchemaCatalogImage,
	}
}

func schemaCatActivationDeps() schemacat.ActivationDeps {
	return schemacat.ActivationDeps{
		MaxCatalogBytes:      driver.MaxCatalogBytes,
		Errors:               schemaCatErrors(),
		SyncDir:              driver.SyncDirectory,
		SyncHook:             replicatedSchemaDirectorySyncHook,
		CanonicalCatalogPath: driver.CanonicalCatalogPath,
		ReadCatalogFile:      driver.ReadCatalogFile,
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
func (h schemaCatPublishHost) DataDir() string { return h.a.database.DataDir() }
func (h schemaCatPublishHost) Path() string    { return h.a.database.Path() }
func (h schemaCatPublishHost) Lock()           { h.a.database.Lock() }
func (h schemaCatPublishHost) Unlock()         { h.a.database.Unlock() }
func (h schemaCatPublishHost) CheckLocked() error {
	return h.a.checkLocked()
}
func (h schemaCatPublishHost) ObserveSchemaTransition(command []byte) (uint64, bool, error) {
	return h.a.machine.ObserveSchemaTransition(command)
}
func (h schemaCatPublishHost) HasCheckpointGroup() bool {
	return h.a.database.CheckpointGroup() != nil
}
func (h schemaCatPublishHost) FinalizeMembershipTransition(membership durable.CheckpointMembershipWitness, authorization [32]byte, applied uint64, commandDigest [32]byte) error {
	return h.a.database.CheckpointGroup().FinalizeMembershipTransition(membership, authorization, applied, commandDigest)
}
func (h schemaCatPublishHost) MarshalCatalogLocked() ([]byte, error) {
	bound, err := driver.CatalogHostSizeUpperBound(h.a.database.Catalog())
	if err != nil {
		return nil, err
	}
	return driver.AppendCatalogHostJSON(make([]byte, 0, bound), h.a.database.Catalog())
}
func (h schemaCatPublishHost) DirectorySync(dir string) error {
	return h.a.database.DirectorySync(dir)
}
func (h schemaCatPublishHost) WrapCatalogEnvelope(raw []byte) []byte {
	return driver.WrapCatalogEnvelope(raw)
}
func (h schemaCatPublishHost) ReplaceCatalogFile(src, dst string) error {
	return driver.ReplaceCatalogFile(src, dst)
}

type schemaCatTransitionHost struct {
	a *ReplicatedApply
}

func (h schemaCatTransitionHost) Valid() bool     { return h.a != nil && h.a.database != nil }
func (h schemaCatTransitionHost) DataDir() string { return h.a.database.DataDir() }
func (h schemaCatTransitionHost) RLock()          { h.a.database.RLock() }
func (h schemaCatTransitionHost) RUnlock()        { h.a.database.RUnlock() }
func (h schemaCatTransitionHost) CheckLocked() error {
	return h.a.checkLocked()
}
func (h schemaCatTransitionHost) ReadTransitionSourceLocked(sourceApplied uint64) (schemacat.TransitionSourceState, error) {
	d := h.a.database
	// TODO(seam): export CatalogHost / CatalogFile GetReplicatedShardStore() and GetReplicatedApply() in sql/driver/cluster_seam_schema.go
	base := d.Catalog().getReplicatedShardStore()
	apply := d.Catalog().getReplicatedApply()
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
	bound, err := driver.CatalogHostSizeUpperBound(d.Catalog())
	if err != nil {
		return schemacat.TransitionSourceState{}, err
	}
	canonical, err := driver.AppendCatalogHostJSON(make([]byte, 0, bound), d.Catalog())
	if err != nil {
		return schemacat.TransitionSourceState{}, err
	}
	return schemacat.TransitionSourceState{
		DataDir:             d.DataDir(),
		Path:                d.Path(),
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
func (h schemaCatTransitionHost) VerifySourceCatalogMatchesLocked(sourceRaw []byte, expectedFrom schemacat.Binding, expectedManifest [32]byte) error {
	h.a.database.RLock()
	base := *h.a.database.Catalog().getReplicatedShardStore()
	applyProfile := *h.a.database.Catalog().getReplicatedApply()
	from := replicatedStateBindingAt(base, applyProfile.Placement.Range)
	h.a.database.RUnlock()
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
func (h schemaCatDiscardHost) Lock()              { h.a.database.Lock() }
func (h schemaCatDiscardHost) Unlock()            { h.a.database.Unlock() }
func (h schemaCatDiscardHost) CheckLocked() error { return h.a.checkLocked() }
func (h schemaCatDiscardHost) CheckActivationBaseLocked() error {
	return h.a.checkActivationBaseLocked()
}
func (h schemaCatDiscardHost) Path() string    { return h.a.database.Path() }
func (h schemaCatDiscardHost) DataDir() string { return h.a.database.DataDir() }
func (h schemaCatDiscardHost) SchemaGeneration() (uint64, bool) {
	rs := h.a.database.Catalog().getReplicatedShardStore()
	if rs == nil {
		return 0, false
	}
	return rs.RelationSchemaGeneration, true
}
func (h schemaCatDiscardHost) CaptureTable() *durable.Table {
	return h.a.database.ReplicatedCaptureTable()
}
func (h schemaCatDiscardHost) SchemaCapture() *schemacat.SourceCapture {
	return h.a.schemaCapture
}
func (h schemaCatDiscardHost) SetSchemaCapture(c *schemacat.SourceCapture) {
	h.a.schemaCapture = c
}
func (h schemaCatDiscardHost) AttachTransitionCaptureTarget(target schemacat.TransitionCaptureTarget) error {
	return h.a.machine.AttachTransitionCaptureTarget(target)
}
func (h schemaCatDiscardHost) DiscardUnpublishedCapture(capture *schemacat.SourceCapture, header [32]byte, generation uint64) (bool, error) {
	return h.a.machine.DiscardUnpublishedCapture(capture, header, generation)
}
func (h schemaCatDiscardHost) ReadShadowRecord(root *os.Root) ([32]byte, uint64, schemacat.CaptureConfig, []byte, bool, func(string) (bool, error), error) {
	shadow, found, err := readSchemaDDLShadowRecord(root)
	if err != nil || !found {
		return [32]byte{}, 0, schemacat.CaptureConfig{}, nil, found, nil, err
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
	return driver.SyncDirectory(path)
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
	core.RLock()
	err := h.a.checkLocked()
	var source []byte
	var generation uint64
	var unchanged bool
	if err == nil {
		source, err = driver.AppendCatalogHostJSON(nil, core.Catalog())
		generation = core.Catalog().getReplicatedShardStore().RelationSchemaGeneration
		unchanged = h.a.machine.ContentUnchangedSince(expectedApplied)
	}
	directory := core.DataDir()
	core.RUnlock()
	return directory, source, generation, unchanged, err
}
func (h schemaCatJournalBuildHost) RejectMutableShadow(directory string) error {
	return rejectMutableSchemaShadow(directory)
}
func (h schemaCatJournalBuildHost) BuildTarget(ctx context.Context, expectedApplied uint64, text string, hasPrevious bool, previousCatalog []byte, onReserve func(raw []byte) error) (schemacat.DDLTarget, error) {
	directory := h.a.database.DataDir()
	reserve := func(target *catalogFile) error {
		if hasPrevious {
			if err := reuseReservedSchemaDDLTarget(directory, target, previousCatalog); err != nil {
				return err
			}
		}
		raw, err := driver.AppendCatalogJSON(nil, *target)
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
