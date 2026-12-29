package clusterdriver

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"

	"github.com/thesyncim/vibedb/internal/repldriver/schemaddl"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// schemaDDLHost adapts *ReplicatedApply to schemaddl.CaptureHost,
// schemaddl.ShadowHost, and schemaddl.PreflightHost.
type schemaDDLHost struct {
	a *ReplicatedApply
}

func (a *ReplicatedApply) schemaDDLHost() schemaDDLHost {
	return schemaDDLHost{a: a}
}

func (h schemaDDLHost) Valid() bool {
	return h.a != nil && h.a.database != nil
}

func (h schemaDDLHost) Lock()    { h.a.database.Lock() }
func (h schemaDDLHost) RLock()   { h.a.database.RLock() }
func (h schemaDDLHost) Unlock()  { h.a.database.Unlock() }
func (h schemaDDLHost) RUnlock() { h.a.database.RUnlock() }

func (h schemaDDLHost) CheckLocked() error {
	return h.a.checkLocked()
}

func (h schemaDDLHost) CheckActivationBaseLocked() error {
	return h.a.checkActivationBaseLocked()
}

func (h schemaDDLHost) Path() string {
	return h.a.database.Path()
}

func (h schemaDDLHost) DataDir() string {
	return h.a.database.DataDir()
}

func (h schemaDDLHost) CaptureTable() *durable.Table {
	return h.a.database.ReplicatedCaptureTable()
}

func (h schemaDDLHost) EnsureCaptureStorageLocked() (*durable.Table, error) {
	// TODO(seam): export DriverStoreOps.EnsureReplicatedCaptureStorageLocked() in sql/driver/cluster_seam_store.go
	return h.a.database.ensureReplicatedCaptureStorageLocked()
}

func (h schemaDDLHost) SourceRecoveryCommand() ([]byte, bool) {
	recovery, _ := h.a.database.SchemaSourceRecovery().(*schemaddl.SchemaSourceRecoveryProof)
	if recovery == nil {
		return nil, false
	}
	return recovery.Command, true
}

func (h schemaDDLHost) ActiveTransitionCapture() schemaddl.TransitionCapture {
	return h.a.machine.ActiveTransitionCapture()
}

func (h schemaDDLHost) AttachTransitionCaptureTarget(target schemaddl.TransitionCaptureTarget) error {
	return h.a.machine.AttachTransitionCaptureTarget(target)
}

func (h schemaDDLHost) DrainRetiredCaptureBacklog() error {
	return h.a.machine.DrainRetiredCaptureBacklog()
}

func (h schemaDDLHost) BeginTransitionCapture(capture *schemaddl.SourceCapture) error {
	return h.a.machine.BeginTransitionCapture(capture)
}

func (h schemaDDLHost) FinishTransitionCapture(capture *schemaddl.SourceCapture, expectedApplied uint64) error {
	return h.a.machine.FinishTransitionCapture(capture, expectedApplied)
}

func (h schemaDDLHost) SnapshotAuthorizationFence() (schemaddl.SnapshotFence, error) {
	return h.a.machine.SnapshotAuthorizationFence()
}

func (h schemaDDLHost) ReclaimRetiredTransitionCapture(headerDigest [32]byte, schemaGeneration uint64, maxEntries int) (bool, error) {
	return h.a.machine.ReclaimRetiredTransitionCapture(headerDigest, schemaGeneration, maxEntries)
}

func (h schemaDDLHost) SchemaCapture() *schemaddl.SourceCapture {
	return h.a.schemaCapture
}

func (h schemaDDLHost) SetSchemaCapture(capture *schemaddl.SourceCapture) {
	h.a.schemaCapture = capture
}

func (h schemaDDLHost) ReadDiscard(root *os.Root) (schemaddl.DiscardRecord, bool, error) {
	d, pending, err := readDiscard(root)
	if err != nil || !pending {
		return schemaddl.DiscardRecord{}, pending, err
	}
	return schemaddl.DiscardRecord{
		Operation:  d.Operation,
		Header:     d.Header,
		Generation: d.Generation,
	}, true, nil
}

func (h schemaDDLHost) FinishDiscardLocked(root *os.Root, d schemaddl.DiscardRecord) error {
	return h.a.finishDiscardLocked(root, discardRecord{
		Operation:  d.Operation,
		Header:     d.Header,
		Generation: d.Generation,
	})
}

func (h schemaDDLHost) SelectedLineage(path string) (schemaddl.LineageView, bool, error) {
	lineage, selected, err := selectedSchemaLineage(path)
	if err != nil || !selected {
		return schemaddl.LineageView{}, selected, err
	}
	return schemaddl.LineageView{
		Command:       lineage.activation.command,
		Catalog:       lineage.catalog,
		SourceApplied: lineage.marker.sourceApplied,
		TargetDigest:  lineage.activation.targetDigest,
	}, true, nil
}

func (h schemaDDLHost) CatalogCASDigest(source, target, request, authorization [32]byte) [32]byte {
	return replicatedSchemaCatalogCASDigest(source, target, request, authorization)
}

func (h schemaDDLHost) AwaitWALBaseSettledLocked(ctx context.Context) error {
	return h.a.awaitWALBaseSettledLocked(ctx)
}

func (h schemaDDLHost) SyncDir(root *os.Root, name string) error {
	return syncSchemaNamespaceDirectory(root, name)
}

func (h schemaDDLHost) OpenRegular(root *os.Root, name string, flags int) (*os.File, error) {
	return openSchemaDDLRegular(root, name, flags)
}

func (h schemaDDLHost) ShadowFault(stage string) error {
	return schemaDDLShadowFault(stage)
}

func (h schemaDDLHost) Errors() schemaddl.Errors {
	return schemaddl.Errors{
		Closed:       ErrReplicatedApplyClosed,
		Conflict:     ErrReplicatedSchemaDDLConflict,
		CatalogImage: ErrReplicatedSchemaCatalogImage,
		TxConflict:   driver.ErrTransactionConflict,
	}
}

func (h schemaDDLHost) ShadowSource() ([]byte, uint64, error) {
	h.a.database.RLock()
	defer h.a.database.RUnlock()
	if err := h.a.checkLocked(); err != nil {
		return nil, 0, err
	}
	if err := h.a.checkActivationBaseLocked(); err != nil {
		return nil, 0, err
	}
	raw, err := driver.AppendCatalogHostJSON(nil, h.a.database.Catalog())
	// TODO(seam): export CatalogHost.GetReplicatedShardStore() in sql/driver/cluster_seam_schema.go
	return raw, h.a.database.Catalog().getReplicatedShardStore().RelationSchemaGeneration, err
}

func (h schemaDDLHost) ReadBuildRecord(root *os.Root) (schemaddl.BuildRecordView, bool, error) {
	old, exists, err := readSchemaDDLBuildRecord(root)
	if err != nil || !exists {
		return schemaddl.BuildRecordView{}, exists, err
	}
	return schemaddl.BuildRecordView{
		Ready:            old.Ready,
		NoOp:             old.Target.NoOp,
		Applied:          old.Applied,
		SchemaGeneration: old.Target.Proof.Catalog.SchemaGeneration,
		Catalog:          old.Target.Catalog,
	}, true, nil
}

func (h schemaDDLHost) ValidateCatalogImage(raw []byte) (uint64, error) {
	image, err := ValidateReplicatedSchemaCatalogImage(raw)
	if err != nil {
		return 0, err
	}
	return image.SchemaGeneration, nil
}

func (h schemaDDLHost) LowerShadowDDL(source []byte, statement *query.DMLStatement) (bool, bool, error) {
	var decoded catalogFileVibe
	if err := driver.DecodeCatalogJSON(source, &decoded); err != nil {
		return false, false, err
	}
	target := catalogFile(decoded)
	return lowerReplicatedSchemaDDL(&target, statement)
}

func (h schemaDDLHost) BuildShadowImage(
	ctx context.Context,
	expectedApplied uint64,
	text string,
	source []byte,
	capture *schemaddl.SourceCapture,
	hasPrevious bool,
	previousCatalog []byte,
	onReserve func(catalog []byte, cursor schemaddl.Cursor) error,
) ([]byte, bool, error) {
	online := &schemaDDLOnlineCopy{capture: capture, source: source}
	reserve := func(target *catalogFile) error {
		if hasPrevious {
			if err := reuseReservedSchemaDDLTarget(h.a.database.DataDir(), target, previousCatalog); err != nil {
				return err
			}
		}
		raw, err := driver.AppendCatalogJSON(nil, *target)
		if err != nil {
			return err
		}
		return onReserve(raw, online.cursor)
	}
	image, err := h.a.buildReplicatedSchemaDDLImage(ctx, expectedApplied, text, reserve, online)
	if err != nil {
		return nil, false, err
	}
	return image.Catalog, image.NoOp, nil
}

func (h schemaDDLHost) OpenReplayPlan(source, target []byte, sqlText, dataDir string) (schemaddl.ReplayPlan, error) {
	catalog, image, err := openReplicatedSchemaCatalogImage(target)
	if err != nil {
		return nil, err
	}
	marker, staged, err := readReplicatedSchemaStageMarker(dataDir)
	if err != nil || staged && marker.schemaGeneration >= image.SchemaGeneration {
		return nil, errors.Join(err, ErrReplicatedSchemaDDLConflict)
	}
	var sourceDecoded catalogFileVibe
	if err := driver.DecodeCatalogJSON(source, &sourceDecoded); err != nil {
		return nil, errors.Join(err, ErrReplicatedSchemaDDLConflict)
	}
	sourceCatalog := catalogFile(sourceDecoded)
	sourceRS := sourceCatalog.getReplicatedShardStore()
	catalogRS := catalog.getReplicatedShardStore()
	plan := &schemaDDLReplayPlan{
		catalog:     catalog,
		catalogRS:   catalogRS,
		sourceRS:    sourceRS,
		collections: driver.NewUint64Map[*durable.Table](len(catalogRS.Relations)),
	}
	// TODO(seam): export SchemaDDLTransform field accessors and Close/PrepareExpireTransform/ShouldExpireDocument in sql/driver/cluster_seam_schema.go
	if parsed, pErr := sqlast.ParseStatement(sqlText); pErr == nil &&
		parsed.Kind == sqlast.KindAlterTable && parsed.AlterTable != nil {
		alt := parsed.AlterTable
		switch alt.Action {
		case sqlast.AlterAddColumn:
			if alt.Column.Path != nil && alt.Column.HasDefault && strings.TrimSpace(alt.Column.DefaultSQL) != "" {
				addCol := strings.TrimPrefix(string(alt.Column.Path.AppendPointer(nil)), "/")
				if !strings.Contains(addCol, "/") {
					defaultVal, evalErr := driver.EvalClusterAddedColumnDefault(&alt.Column, catalogRS.UserLimits.MaxDocumentBytes)
					if evalErr != nil {
						plan.rowTransform.close()
						return nil, evalErr
					}
					plan.rowTransform.addDefaultKey = addCol
					plan.rowTransform.addDefaultVal = defaultVal
				}
			}
		case sqlast.AlterRenameColumn:
			if alt.Column.Path != nil {
				plan.rowTransform.renameOldKey = strings.TrimPrefix(string(alt.Column.Path.AppendPointer(nil)), "/")
				plan.rowTransform.renameNewKey = alt.NewName
			}
		case sqlast.AlterDropColumn:
			if alt.Column.Path != nil {
				dropCol := strings.TrimPrefix(string(alt.Column.Path.AppendPointer(nil)), "/")
				if !strings.Contains(dropCol, "/") {
					plan.rowTransform.dropKey = dropCol
				}
			}
		case sqlast.AlterSetType:
			if alt.Column.Path != nil {
				colPtr := string(alt.Column.Path.AppendPointer(nil))
				colName := strings.TrimPrefix(colPtr, "/")
				srcMeta := sourceCatalog.Tables.get(sourceRS.UserTable)
				dstMeta := catalog.Tables.get(catalogRS.UserTable)
				if srcMeta != nil && srcMeta.Schema != nil && dstMeta != nil && dstMeta.Schema != nil {
					var oldSQLType sqlast.JSONType
					var required bool
					foundOld := false
					for _, f := range srcMeta.Schema.Fields {
						if f.Path == colPtr {
							oldSQLType = driver.JSONTypeFromStore(store.SchemaType(f.Types))
							required = f.Required
							foundOld = true
							break
						}
					}
					if foundOld && driver.AlterTypeNeedsRowRewrite(oldSQLType, alt.Column.Type, alt.UsingSQL) {
						conv, convErr := driver.NewAlterTypeConverter(colName, alt.Column.Type, required, alt.UsingSQL, srcMeta)
						if convErr != nil {
							plan.rowTransform.close()
							return nil, convErr
						}
						plan.rowTransform.typeConv = conv
					}
				}
			}
		case sqlast.AlterExpirePartitions:
			srcMeta := sourceCatalog.Tables.get(sourceRS.UserTable)
			if srcMeta == nil || srcMeta.Partitioning == nil || !srcMeta.Partitioning.isParent() {
				plan.rowTransform.close()
				return nil, ErrReplicatedSchemaDDLConflict
			}
			if expErr := plan.rowTransform.prepareExpireTransform(srcMeta.Partitioning, alt.ExpireBefore); expErr != nil {
				plan.rowTransform.close()
				return nil, expErr
			}
		}
	}
	return plan, nil
}

func (h schemaDDLHost) CheckPriorBuildForFinalize(root *os.Root, operation [32]byte, sourceGen uint64, sourceDigest [32]byte) error {
	prior, priorFound, priorErr := readSchemaDDLBuildRecord(root)
	if priorErr != nil {
		return priorErr
	}
	if priorFound && prior.Operation != operation && (!prior.Ready || prior.Target.NoOp ||
		prior.Target.Proof.Catalog.SchemaGeneration != sourceGen ||
		prior.Target.Proof.Catalog.Digest != sourceDigest) {
		return ErrReplicatedSchemaDDLConflict
	}
	return nil
}

func (h schemaDDLHost) PreflightAndDetach(ctx context.Context, catalog []byte, expectedApplied uint64) (any, []byte, error) {
	verified, err := h.a.PreflightReplicatedSchemaTarget(ctx, catalog, expectedApplied)
	if err != nil {
		return nil, nil, err
	}
	result, err := verified.DetachedTarget()
	resultErr := errors.Join(err, verified.Close())
	if resultErr != nil {
		return nil, nil, resultErr
	}
	return result, result.Catalog, nil
}

func (h schemaDDLHost) CommitFinalizedBuild(
	root *os.Root,
	operation [32]byte,
	expectedApplied uint64,
	sourceGen uint64,
	sourceDigest [32]byte,
	sqlText string,
	detached any,
) (any, error) {
	result := detached.(ReplicatedSchemaDDLTarget)
	build := schemaDDLBuildRecord{
		Version:          1,
		Operation:        operation,
		Applied:          expectedApplied,
		SourceGeneration: sourceGen,
		SourceDigest:     sourceDigest,
		SQL:              sqlText,
		Ready:            true,
		Target:           result,
	}
	if prior, exists, readErr := readSchemaDDLBuildRecord(root); readErr != nil {
		return ReplicatedSchemaDDLTarget{}, readErr
	} else if exists {
		if prior.Operation == operation {
			if prior.Applied != expectedApplied || prior.SQL != sqlText || !prior.Ready ||
				!bytes.Equal(prior.Target.Catalog, result.Catalog) || prior.Target.Proof != result.Proof {
				return ReplicatedSchemaDDLTarget{}, ErrReplicatedSchemaDDLConflict
			}
			return prior.Target, nil
		}
		// A completed predecessor may occupy the one-slot recovery journal.
		// Replace it only when its authenticated target is byte-for-byte this
		// online build's source generation; no absence or generation number
		// alone authorizes rollover.
		if !prior.Ready || prior.Target.NoOp ||
			prior.Target.Proof.Catalog.SchemaGeneration != sourceGen ||
			prior.Target.Proof.Catalog.Digest != sourceDigest {
			return ReplicatedSchemaDDLTarget{}, ErrReplicatedSchemaDDLConflict
		}
	}
	if err := writeSchemaDDLBuildRecord(root, build); err != nil {
		return ReplicatedSchemaDDLTarget{}, err
	}
	return result, nil
}

func (h schemaDDLHost) ContentUnchangedSince(expectedApplied uint64) bool {
	return h.a.contentUnchangedSince(expectedApplied)
}

func (h schemaDDLHost) Applied() uint64 {
	return h.a.Applied()
}

type schemaDDLReplayPlan struct {
	catalog      catalogFile
	catalogRS    *ReplicatedShardStoreIdentity
	sourceRS     *ReplicatedShardStoreIdentity
	collections  uint64Map[*durable.Table]
	files        []*os.File
	rowTransform schemaDDLTransform
}

func (p *schemaDDLReplayPlan) Close() error {
	var resultErr error
	// TODO(seam): export uint64Map.ForEach/Get/Set (or use a Go map[*durable.Table]) in sql/driver/cluster_seam_store.go
	p.collections.forEach(func(_ uint64, tbl *durable.Table) bool {
		resultErr = errors.Join(resultErr, tbl.Close())
		return true
	})
	for _, f := range p.files {
		resultErr = errors.Join(resultErr, f.Close())
	}
	p.rowTransform.close()
	return resultErr
}

func (p *schemaDDLReplayPlan) SourceRelations() []schemaddl.RelationMapping {
	out := make([]schemaddl.RelationMapping, len(p.sourceRS.Relations))
	for i, rel := range p.sourceRS.Relations {
		out[i] = schemaddl.RelationMapping{
			ID:    schemaddl.RelationID(rel.Relation),
			Table: rel.Table,
		}
	}
	return out
}

func (p *schemaDDLReplayPlan) TargetRelations() []schemaddl.RelationMapping {
	out := make([]schemaddl.RelationMapping, len(p.catalogRS.Relations))
	for i, rel := range p.catalogRS.Relations {
		out[i] = schemaddl.RelationMapping{
			ID:    schemaddl.RelationID(rel.Relation),
			Table: rel.Table,
		}
	}
	return out
}

func (p *schemaDDLReplayPlan) OpenTarget(targetRoot *os.Root, id schemaddl.RelationID) (*durable.Table, int, bool, error) {
	if id == 0 || int(id) > len(p.catalogRS.Relations) {
		return nil, 0, false, ErrReplicatedSchemaDDLConflict
	}
	relation := p.catalogRS.Relations[id-1]
	hasChecks := false
	if m := p.catalog.Tables.get(relation.Table); m != nil && len(m.Checks) != 0 {
		hasChecks = true
	}
	if c, ok := p.collections.get(uint64(id)); ok && c != nil {
		return c, relation.Limits.MaxDocumentBytes, hasChecks, nil
	}
	meta := p.catalog.Tables.get(relation.Table)
	candidate := driver.CloneTableForReplacement(nil, meta)
	candHost := driver.AsTableHost(candidate)
	var err error
	// TODO(seam): export TableHost.SetSchema / CompileSchemaMeta in sql/driver/cluster_seam_apply.go
	candidate.schema, err = meta.Schema.compile()
	if err != nil {
		return nil, 0, false, err
	}
	if err := candHost.InitColumnarLayout(); err != nil {
		return nil, 0, false, err
	}
	file, err := openSchemaDDLRegular(targetRoot, relation.Storage+".vjc", os.O_RDWR)
	if err != nil {
		return nil, 0, false, err
	}
	p.files = append(p.files, file)
	c, err := durable.Open(file, candHost.DurableOptions())
	if err != nil {
		return nil, 0, false, err
	}
	p.collections.set(uint64(id), c)
	return c, relation.Limits.MaxDocumentBytes, hasChecks, nil
}

func (p *schemaDDLReplayPlan) IsRenaming() bool {
	return p.rowTransform.renameOldKey != "" && p.rowTransform.renameNewKey != ""
}

func (p *schemaDDLReplayPlan) IsNonInvertible() bool {
	return p.rowTransform.dropKey != "" || p.rowTransform.addDefaultKey != "" ||
		p.rowTransform.typeConv != nil || p.rowTransform.expirePartitions
}

func (p *schemaDDLReplayPlan) IsExpiring() bool {
	return p.rowTransform.expirePartitions
}

func (p *schemaDDLReplayPlan) ShouldExpire(doc []byte) (bool, error) {
	return p.rowTransform.shouldExpireDocument(doc)
}

func (p *schemaDDLReplayPlan) TransformAfter(after []byte, maxDocBytes int) ([]byte, error) {
	switch {
	case p.IsRenaming():
		return driver.RewriteJSONDocumentRenameColumn(after, p.rowTransform.renameOldKey, p.rowTransform.renameNewKey, maxDocBytes)
	case p.rowTransform.dropKey != "":
		return driver.RewriteJSONDocumentDropColumn(after, p.rowTransform.dropKey, maxDocBytes)
	case p.rowTransform.addDefaultKey != "":
		return driver.RewriteJSONDocumentAddDefaultColumn(after, p.rowTransform.addDefaultKey, p.rowTransform.addDefaultVal, maxDocBytes)
	case p.rowTransform.typeConv != nil:
		return p.rowTransform.typeConv.ConvertDocument(after, maxDocBytes)
	default:
		return after, nil
	}
}

func (p *schemaDDLReplayPlan) ReverseRename(doc []byte, maxDocBytes int) ([]byte, error) {
	return driver.RewriteJSONDocumentRenameColumn(doc, p.rowTransform.renameNewKey, p.rowTransform.renameOldKey, maxDocBytes)
}

func (p *schemaDDLReplayPlan) ValidateRowChecks(targetID schemaddl.RelationID, doc []byte) error {
	if targetID == 0 || int(targetID) > len(p.catalogRS.Relations) {
		return ErrReplicatedSchemaDDLConflict
	}
	relation := p.catalogRS.Relations[targetID-1]
	m := p.catalog.Tables.get(relation.Table)
	if m == nil || len(m.Checks) == 0 {
		return nil
	}
	return driver.AsTableMetaOps(m).ValidateRowChecks(doc, false, driver.ExprEnv{})
}

var (
	_ schemaddl.CaptureHost   = schemaDDLHost{}
	_ schemaddl.ShadowHost    = schemaDDLHost{}
	_ schemaddl.PreflightHost = schemaDDLHost{}
	_ schemaddl.ReplayPlan    = (*schemaDDLReplayPlan)(nil)
)
