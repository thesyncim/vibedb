package clusterdriver

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/internal/repldriver/schemacat"
	"github.com/thesyncim/vibedb/internal/repldriver/schemaddl"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/bytemap"
)

// ReplicatedSchemaDDLTarget is an unpublished, certified schema successor.
// The coordinator must retain Catalog and SourceApplied in its operation
// journal before preparing the existing replicated schema rollout. Building
// this artifact alone never authorizes activation or changes serving data.
type ReplicatedSchemaDDLTarget = schemacat.DDLTarget

// ValidateReplicatedSchemaDDLTarget checks a detached build receipt. It does
// not open images or grant serving authority; prepare still verifies the files.
func ValidateReplicatedSchemaDDLTarget(target ReplicatedSchemaDDLTarget, applied, sourceSchema uint64) error {
	return schemacat.ValidateDDLTarget(target, applied, sourceSchema, ValidateReplicatedSchemaCatalogImage, ErrReplicatedSchemaCatalogImage)
}

// BuildReplicatedSchemaDDLTarget builds CREATE/DROP INDEX and TRUNCATE images
// from one exact data cut. The caller must first fence new distributed writes
// and obtain expectedApplied from a quorum barrier. A concurrent publication
// causes a conflict, never a target that silently omits an acknowledged write.
// This is a maintenance/offline primitive, NOT an online DDL implementation.
// Do not expose it as online SQL by holding a route gate across the build.
// An online coordinator must reconcile writes made after its snapshot before
// certifying the target, and bound the final cutover independently of row count.
//
// All row work is outside the serving catalog lock. Only one bounded batch of
// documents is retained; every relation gets a fresh physical identity, while
// the WAL, member, logical relation IDs, retry state and capture storage stay
// unchanged. The returned files belong to the rollout operation, not a local
// DDL commit. ALTER and DROP TABLE require their own schema/namespace lowering.
func (a *ReplicatedApply) BuildReplicatedSchemaDDLTarget(
	ctx context.Context, expectedApplied uint64, text string,
) (ReplicatedSchemaDDLTarget, error) {
	return a.buildReplicatedSchemaDDLTarget(ctx, expectedApplied, text, nil)
}

func (a *ReplicatedApply) buildReplicatedSchemaDDLTarget(
	ctx context.Context, expectedApplied uint64, text string, reserve func(*catalogFile) error,
) (result ReplicatedSchemaDDLTarget, resultErr error) {
	return a.buildReplicatedSchemaDDLImage(ctx, expectedApplied, text, reserve, nil)
}

type schemaDDLOnlineCopy struct {
	capture *schemaddl.SourceCapture
	source  []byte
	cursor  schemaddl.Cursor
}

func (a *ReplicatedApply) buildReplicatedSchemaDDLImage(
	ctx context.Context, expectedApplied uint64, text string, reserve func(*catalogFile) error, online *schemaDDLOnlineCopy,
) (result ReplicatedSchemaDDLTarget, resultErr error) {
	if ctx == nil || expectedApplied == 0 || a == nil || a.database == nil ||
		len(text) == 0 || len(text) > ReplicatedChildSchemaMaxBytes {
		return result, ErrReplicatedSchemaCatalogImage
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	statement, err := query.PrepareDML(text)
	if err != nil {
		return result, err
	}
	defer statement.Release()
	var cut schemaddl.DataReadCut
	core := a.database
	core.RLock()
	err = a.checkLocked()
	if err == nil {
		err = a.checkActivationBaseLocked()
	}
	if err == nil && online == nil && !a.machine.ContentUnchangedSince(expectedApplied) {
		err = driver.ErrTransactionConflict
	}
	var raw []byte
	if err == nil {
		raw, err = driver.AppendCatalogHostJSON(nil, core.Catalog())
	}
	if err == nil && online != nil {
		// The online copy pairs this cut with a capture cursor at the same
		// fence, so a concurrent writer's unresolved intent is not a reason to
		// fail: its release is a later captured publication that replay
		// applies. The exclusive build below keeps the conservative refusal.
		err = a.machine.CommittedDataReadCutInto(nil, expectedApplied, &cut)
	} else if err == nil {
		err = a.machine.DataReadCutInto(nil, expectedApplied, &cut)
	}
	core.RUnlock()
	if err != nil {
		return result, err
	}
	defer func() { resultErr = errors.Join(resultErr, cut.Close()) }()
	if online == nil && cut.Fence().Applied < expectedApplied {
		return result, driver.ErrTransactionConflict
	}
	if online != nil {
		online.cursor, err = online.capture.CursorAt(cut.Fence())
		if err != nil || !bytes.Equal(raw, online.source) {
			return result, errors.Join(err, driver.ErrTransactionConflict)
		}
	}
	var decoded catalogFileVibe
	if err := driver.DecodeCatalogJSON(raw, &decoded); err != nil {
		return result, err
	}
	target := catalogFile(decoded)
	identity := catalogFileReplicatedShardStore(&target)
	var sourceRelByTable bytemap.Table[schemaddl.RelationID]
	sourceRelByTable.Reserve(len(identity.Relations))
	for _, rel := range identity.Relations {
		sourceRelByTable.PutString(rel.Table, schemaddl.RelationID(rel.Relation))
	}
	transform, noOp, err := lowerReplicatedSchemaDDLForIdentity(&target, statement, identity)
	defer transform.Close()
	if err != nil || noOp {
		return ReplicatedSchemaDDLTarget{NoOp: noOp}, err
	}
	truncate := transform.Truncate()
	if identity.RelationSchemaGeneration == ^uint64(0) || identity.Binding.Authority.SchemaGeneration == ^uint64(0) {
		return result, ErrReplicatedSchemaCatalogImage
	}
	identity.RelationSchemaGeneration++
	identity.Binding.Authority.SchemaGeneration++
	directory, err := a.ReplicatedSchemaTargetDirectory()
	if err != nil {
		return result, err
	}
	staged := driver.NewStagingDatabase(directory, &target)
	stagedOps := driver.DatabaseCoreStoreOps(staged)
	for ordinal := range identity.Relations {
		relation := &identity.Relations[ordinal]
		storage, err := stagedOps.NewStorageIdentityLocked()
		if err != nil {
			return result, err
		}
		meta := target.Tables.Get(relation.Table)
		meta.Storage, relation.Storage, meta.Materialized = storage, storage, true
	}
	refreshSchemaDDLTargetIdentity(&target, identity)
	if reserve != nil {
		if err := reserve(&target); err != nil {
			return result, err
		}
		identity = catalogFileReplicatedShardStore(&target)
	}
	created := make([]string, 0, len(identity.Relations))
	defer func() {
		if resultErr == nil {
			return
		}
		// No membership or rollout record can refer to this failed build: its
		// catalog has not escaped the method. Remove only files we created.
		for _, path := range created {
			for _, name := range []string{durable.RecoveryJournalPath(path), path} {
				if err := os.Remove(name); err != nil && !os.IsNotExist(err) {
					resultErr = errors.Join(resultErr, err)
				}
			}
		}
		file, err := os.Open(directory)
		if err == nil {
			err = errors.Join(file.Sync(), file.Close())
		}
		resultErr = errors.Join(resultErr, err)
	}()
	for ordinal := range identity.Relations {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		relation := &identity.Relations[ordinal]
		meta := target.Tables.Get(relation.Table)
		compiledSchema, err := compileSchemaMeta(meta.Schema)
		if err != nil {
			return result, err
		}
		candidate := driver.NewStagingTable(meta, compiledSchema, nil, nil)
		candHost := driver.AsTableHost(candidate)
		if err := candHost.InitColumnarLayout(); err != nil {
			return result, err
		}
		path := filepath.Join(directory, relation.Storage+".vjc")
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return result, err
		}
		created = append(created, path)
		collection, err := durable.Create(file, candHost.DurableOptions())
		if err == nil && !truncate {
			var sourceID schemaddl.RelationID
			var existed bool
			if ordinal == 0 {
				sourceID, existed = 1, true
			} else {
				sourceID, existed = sourceRelByTable.GetString(relation.Table)
			}
			if existed {
				var checkMeta *tableMeta
				var rowTransform *schemaDDLTransform
				if ordinal == 0 {
					if len(meta.Checks) != 0 {
						checkMeta = meta
					}
					rowTransform = &transform
				}
				err = copyReplicatedSchemaRelation(ctx, &cut, sourceID, collection, checkMeta, rowTransform, relation.Limits.MaxDocumentBytes)
				if err == nil && ordinal == 0 && candHost.IsColumnar() && (transform.Seal() || transform.ExpirePartitions()) {
					_, err = collection.SealWideColumnar(nil, resolveColumnarSkipTextCols(candidate))
				}
			}
		}
		if collection != nil {
			err = errors.Join(err, collection.Close())
		}
		err = errors.Join(err, file.Close())
		if err != nil {
			return result, err
		}
	}
	raw, err = driver.AppendCatalogJSON(nil, target)
	if err != nil {
		return result, err
	}
	if online != nil {
		// A mutable shadow is not a certified rollout target. Its distinct
		// public receipt carries the snapshot cursor, never a target proof.
		d, err := online.capture.Descriptor()
		if err != nil || d.Abort != schemaddl.NotAborted {
			return result, errors.Join(err, driver.ErrTransactionConflict)
		}
		file, err := os.Open(directory)
		if err == nil {
			err = errors.Join(file.Sync(), file.Close())
		}
		return ReplicatedSchemaDDLTarget{Catalog: raw}, err
	}
	proof, err := a.certifyReplicatedSchemaTarget(raw, func(
		_ *database, _ ReplicatedShardStoreIdentity, proof *ReplicatedSchemaTargetProof,
	) error {
		proof.SourceApplied = expectedApplied
		return nil
	})
	if err != nil {
		return result, err
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	core.RLock()
	err = a.checkLocked()
	if err == nil && !a.machine.ContentUnchangedSince(expectedApplied) {
		err = driver.ErrTransactionConflict
	}
	core.RUnlock()
	if err != nil {
		return result, err
	}
	file, err := os.Open(directory)
	if err == nil {
		err = errors.Join(file.Sync(), file.Close())
	}
	if err != nil {
		return result, err
	}
	return ReplicatedSchemaDDLTarget{Catalog: raw, Proof: proof}, nil
}

func refreshSchemaDDLTargetIdentity(target *catalogFile, identity *ReplicatedShardStoreIdentity) {
	if identity == nil {
		identity = catalogFileReplicatedShardStore(target)
	}
	identity.RelationCount = uint16(len(identity.Relations))
	identity.UserStorage = identity.Relations[0].Storage
	meta := target.Tables.Get(identity.UserTable)
	identity.Relations[0].LocalIndexDigest = replicatedLocalIndexDigest(meta.Indexes)
	identity.Relations[0].SchemaDigest = driver.AsTableMetaOps(meta).ReplicatedDigest()
	identity.RelationManifestDigest = replicatedRelationManifestDigest(*identity)
	catalogSetReplicatedShardStore(target.CatalogHost(), identity)
	if apply := catalogGetReplicatedApply(target.CatalogHost()); apply != nil {
		apply.ValidationDigest = replicatedApplyProfileDigest(*identity, apply.Placement)
		catalogSetReplicatedApply(target.CatalogHost(), apply)
	}
}

func compileSchemaMeta(meta *schemaMeta) (*store.Schema, error) {
	if meta == nil {
		return nil, nil
	}
	return store.CompileSchema(store.SchemaDefinition{
		Root:   store.SchemaType(meta.Root),
		Fields: driver.SchemaMetaFields(meta),
	})
}

// ReplicatedGlobalIndexDDLDirective carries coordinator-allocated global-index
// identity into shard schema target building via a leading SQL block comment.
type ReplicatedGlobalIndexDDLDirective = schemaddl.GlobalIndexDDLDirective

// HasInternalReplicatedDDLDirective reports whether user-supplied SQL embeds
// an internal vibedb directive comment.
func HasInternalReplicatedDDLDirective(text string) bool {
	return schemaddl.HasInternalReplicatedDDLDirective(text)
}

// FormatReplicatedGlobalIndexDDLSQL prefixes sql with a canonical internal
// global-index directive comment.
func FormatReplicatedGlobalIndexDDLSQL(text string, dir ReplicatedGlobalIndexDDLDirective) string {
	return schemaddl.FormatReplicatedGlobalIndexDDLSQL(text, dir)
}

// ParseReplicatedGlobalIndexDDLDirective parses a leading internal global-index
// directive comment if present.
func ParseReplicatedGlobalIndexDDLDirective(text string) (ReplicatedGlobalIndexDDLDirective, bool, error) {
	return schemaddl.ParseReplicatedGlobalIndexDDLDirective(text, validateReplicatedBundleRelationName, ErrReplicatedSchemaCatalogImage)
}

// UniqueGlobalIndexRelationName derives a deterministic, valid, <=63-byte
// hidden relation name for a colocated global unique index on table.
func UniqueGlobalIndexRelationName(table, indexName string) string {
	return schemaddl.UniqueGlobalIndexRelationName(table, indexName, validateReplicatedBundleRelationName)
}

func resolveColumnarSkipTextCols(t *table) []int {
	if t == nil {
		return nil
	}
	th := driver.AsTableHost(t)
	cols := th.ColumnarCols()
	if len(cols) == 0 {
		return nil
	}
	meta := th.Meta()
	var skipCols []int
	if meta != nil && meta.Partitioning != nil {
		for _, colName := range meta.Partitioning.SkipColumns {
			if idx := driver.FindColumnarColIndex(cols, colName); idx >= 0 && cols[idx].Type == columnbatch.TypeBytes {
				skipCols = append(skipCols, idx)
			}
		}
	}
	if len(skipCols) == 0 {
		for i := range cols {
			if cols[i].Type == columnbatch.TypeBytes {
				skipCols = append(skipCols, i)
			}
		}
	}
	return skipCols
}

func copyReplicatedSchemaRelation(ctx context.Context, cut *schemaddl.DataReadCut, id schemaddl.RelationID, target *durable.Table, checkMeta *tableMeta, transform *schemaDDLTransform, maxDocumentBytes int) error {
	var shouldExpire func([]byte) (bool, error)
	if transform != nil && transform.ExpirePartitions() {
		shouldExpire = transform.ShouldExpireDocument
	}
	var copyDocument func([]byte, int) ([]byte, error)
	if transform != nil {
		copyDocument = transform.CopyDocument
	}
	var validateChecks func([]byte) error
	if checkMeta != nil && len(checkMeta.Checks) != 0 {
		validateChecks = func(doc []byte) error {
			return driver.AsTableMetaOps(checkMeta).ValidateRowChecks(doc, false, driver.ExprEnv{})
		}
	}
	return schemaddl.CopySchemaRelation(ctx, cut, id, target, maxDocumentBytes, ErrReplicatedSchemaCatalogImage, shouldExpire, copyDocument, validateChecks)
}

// ColumnReferencedByGeneratedSQL reports the first generated column name in
// columns whose expression references colPath (e.g. "/price"), or "" if none.
func ColumnReferencedByGeneratedSQL(columns []sqlast.ColumnDef, colPath string) string {
	return schemaddl.ColumnReferencedByGeneratedSQL(columns, colPath)
}

// RewriteCheckColumnName rewrites standalone column references matching oldCol
// to newCol in a CHECK constraint SQL expression, leaving string literals,
// comments, function names, and dotted field paths untouched.
func RewriteCheckColumnName(checkSQL, oldCol, newCol string) string {
	return schemaddl.RewriteCheckColumnName(checkSQL, oldCol, newCol)
}
