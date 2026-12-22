package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/schemachange"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

// ReplicatedSchemaDDLTarget is an unpublished, certified schema successor.
// The coordinator must retain Catalog and SourceApplied in its operation
// journal before preparing the existing replicated schema rollout. Building
// this artifact alone never authorizes activation or changes serving data.
type ReplicatedSchemaDDLTarget struct {
	Catalog []byte
	Proof   ReplicatedSchemaTargetProof
	NoOp    bool
}

// ValidateReplicatedSchemaDDLTarget checks a detached build receipt. It does
// not open images or grant serving authority; prepare still verifies the files.
func ValidateReplicatedSchemaDDLTarget(target ReplicatedSchemaDDLTarget, applied, sourceSchema uint64) error {
	if applied == 0 || sourceSchema == 0 || sourceSchema == ^uint64(0) {
		return ErrReplicatedSchemaCatalogImage
	}
	if target.NoOp {
		if len(target.Catalog) != 0 || target.Proof != (ReplicatedSchemaTargetProof{}) {
			return ErrReplicatedSchemaCatalogImage
		}
		return nil
	}
	image, err := ValidateReplicatedSchemaCatalogImage(target.Catalog)
	proof := target.Proof
	if err != nil || image.SchemaGeneration != sourceSchema+1 || proof.Catalog != image ||
		proof.SourceApplied != applied || proof.Membership != (durable.CheckpointMembershipWitness{}) ||
		proof.ApplyContract == ([32]byte{}) || proof.Relations.Witness == ([32]byte{}) ||
		proof.Witness != replicatedSchemaTargetProofDigest(proof) {
		return errors.Join(err, ErrReplicatedSchemaCatalogImage)
	}
	return nil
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
	capture *schemachange.SourceCapture
	source  []byte
	cursor  schemachange.Cursor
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
	var cut replicatedstate.DataReadCut
	core := a.database
	core.mu.RLock()
	err = a.checkLocked()
	if err == nil {
		err = a.checkActivationBaseLocked()
	}
	if err == nil && online == nil && !a.machine.ContentUnchangedSince(expectedApplied) {
		err = ErrTransactionConflict
	}
	var raw []byte
	if err == nil {
		raw, err = appendCatalogJSON(nil, core.catalog)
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
	core.mu.RUnlock()
	if err != nil {
		return result, err
	}
	defer func() { resultErr = errors.Join(resultErr, cut.Close()) }()
	if online == nil && cut.Fence().Applied < expectedApplied {
		return result, ErrTransactionConflict
	}
	if online != nil {
		online.cursor, err = online.capture.CursorAt(cut.Fence())
		if err != nil || !bytes.Equal(raw, online.source) {
			return result, errors.Join(err, ErrTransactionConflict)
		}
	}
	var decoded catalogFileVibe
	if err := decodeCatalogJSON(raw, &decoded); err != nil {
		return result, err
	}
	target := catalogFile(decoded)
	sourceRelByTable := make(map[string]replication.RelationID, len(target.ReplicatedShardStore.Relations))
	for _, rel := range target.ReplicatedShardStore.Relations {
		sourceRelByTable[rel.Table] = replication.RelationID(rel.Relation)
	}
	transform, noOp, err := lowerReplicatedSchemaDDLWithTransform(&target, statement)
	defer transform.close()
	if err != nil || noOp {
		return ReplicatedSchemaDDLTarget{NoOp: noOp}, err
	}
	truncate := transform.truncate
	identity := target.ReplicatedShardStore
	if identity.RelationSchemaGeneration == ^uint64(0) || identity.Binding.Authority.SchemaGeneration == ^uint64(0) {
		return result, ErrReplicatedSchemaCatalogImage
	}
	identity.RelationSchemaGeneration++
	identity.Binding.Authority.SchemaGeneration++
	directory, err := a.ReplicatedSchemaTargetDirectory()
	if err != nil {
		return result, err
	}
	// This private catalog is only an identity allocator; it is never serving.
	staged := &database{dataDir: directory, catalog: target}
	for ordinal := range identity.Relations {
		relation := &identity.Relations[ordinal]
		storage, err := staged.newStorageIdentityLocked()
		if err != nil {
			return result, err
		}
		meta := target.Tables[relation.Table]
		meta.Storage, relation.Storage, meta.Materialized = storage, storage, true
	}
	refreshSchemaDDLTargetIdentity(&target)
	if reserve != nil {
		if err := reserve(&target); err != nil {
			return result, err
		}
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
		meta := target.Tables[relation.Table]
		candidate := &table{meta: meta}
		candidate.schema, err = compileSchemaMeta(meta.Schema)
		if err != nil {
			return result, err
		}
		if err := candidate.initColumnarLayout(); err != nil {
			return result, err
		}
		path := filepath.Join(directory, relation.Storage+".vjc")
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return result, err
		}
		created = append(created, path)
		collection, err := durable.Create(file, durableOptions(candidate))
		if err == nil && !truncate {
			var sourceID replication.RelationID
			var existed bool
			if ordinal == 0 {
				sourceID, existed = 1, true
			} else {
				sourceID, existed = sourceRelByTable[relation.Table]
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
	raw, err = appendCatalogJSON(nil, target)
	if err != nil {
		return result, err
	}
	if online != nil {
		// A mutable shadow is not a certified rollout target. Its distinct
		// public receipt carries the snapshot cursor, never a target proof.
		d, err := online.capture.Descriptor()
		if err != nil || d.Abort != schemachange.NotAborted {
			return result, errors.Join(err, ErrTransactionConflict)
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
	core.mu.RLock()
	err = a.checkLocked()
	if err == nil && !a.machine.ContentUnchangedSince(expectedApplied) {
		err = ErrTransactionConflict
	}
	core.mu.RUnlock()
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

func refreshSchemaDDLTargetIdentity(target *catalogFile) {
	identity := target.ReplicatedShardStore
	identity.RelationCount = uint16(len(identity.Relations))
	identity.UserStorage = identity.Relations[0].Storage
	meta := target.Tables[identity.UserTable]
	identity.Relations[0].LocalIndexDigest = replicatedLocalIndexDigest(meta.Indexes)
	identity.Relations[0].SchemaDigest = replicatedTableDigest(meta)
	identity.RelationManifestDigest = replicatedRelationManifestDigest(*identity)
	target.ReplicatedApply.ValidationDigest = replicatedApplyProfileDigest(*identity, target.ReplicatedApply.Placement)
}

// ReplicatedGlobalIndexDDLDirective carries coordinator-allocated global-index
// identity into shard schema target building via a leading SQL block comment.
// Because SQL lexers skip /* ... */ comments, existing schemainstall RPCs,
// digests, and crash-recovery resumes authenticate it without wire changes.
type ReplicatedGlobalIndexDDLDirective struct {
	IndexID    uint64
	Relation   string
	BucketBits uint8
}

const replicatedGlobalIndexDirectivePrefix = "/* vibedb:global_index "

// HasInternalReplicatedDDLDirective reports whether user-supplied SQL embeds
// an internal vibedb directive comment.
func HasInternalReplicatedDDLDirective(text string) bool {
	return strings.Contains(text, "/* vibedb:")
}

// FormatReplicatedGlobalIndexDDLSQL prefixes sql with a canonical internal
// global-index directive comment.
func FormatReplicatedGlobalIndexDDLSQL(text string, dir ReplicatedGlobalIndexDDLDirective) string {
	return fmt.Sprintf("%sid=%d relation=%s bucket_bits=%d */ %s",
		replicatedGlobalIndexDirectivePrefix, dir.IndexID, dir.Relation, dir.BucketBits, text)
}

// ParseReplicatedGlobalIndexDDLDirective parses a leading internal global-index
// directive comment if present.
func ParseReplicatedGlobalIndexDDLDirective(text string) (ReplicatedGlobalIndexDDLDirective, bool, error) {
	trimmed := strings.TrimSpace(text)
	if !strings.HasPrefix(trimmed, replicatedGlobalIndexDirectivePrefix) {
		return ReplicatedGlobalIndexDDLDirective{}, false, nil
	}
	end := strings.Index(trimmed, "*/")
	if end < len(replicatedGlobalIndexDirectivePrefix) {
		return ReplicatedGlobalIndexDDLDirective{}, true, ErrReplicatedSchemaCatalogImage
	}
	body := strings.TrimSpace(trimmed[len(replicatedGlobalIndexDirectivePrefix):end])
	var dir ReplicatedGlobalIndexDDLDirective
	for _, field := range strings.Fields(body) {
		key, val, ok := strings.Cut(field, "=")
		if !ok || val == "" {
			return ReplicatedGlobalIndexDDLDirective{}, true, ErrReplicatedSchemaCatalogImage
		}
		switch key {
		case "id":
			parsed, err := strconv.ParseUint(val, 10, 64)
			if err != nil || parsed == 0 {
				return ReplicatedGlobalIndexDDLDirective{}, true, ErrReplicatedSchemaCatalogImage
			}
			dir.IndexID = parsed
		case "relation":
			if err := validateReplicatedBundleRelationName(val); err != nil {
				return ReplicatedGlobalIndexDDLDirective{}, true, ErrReplicatedSchemaCatalogImage
			}
			dir.Relation = val
		case "bucket_bits":
			parsed, err := strconv.ParseUint(val, 10, 8)
			if err != nil || !distribution.ValidVirtualBucketBits(uint8(parsed)) {
				return ReplicatedGlobalIndexDDLDirective{}, true, ErrReplicatedSchemaCatalogImage
			}
			dir.BucketBits = uint8(parsed)
		default:
			return ReplicatedGlobalIndexDDLDirective{}, true, ErrReplicatedSchemaCatalogImage
		}
	}
	if dir.IndexID == 0 || dir.Relation == "" || !distribution.ValidVirtualBucketBits(dir.BucketBits) {
		return ReplicatedGlobalIndexDDLDirective{}, true, ErrReplicatedSchemaCatalogImage
	}
	return dir, true, nil
}

// UniqueGlobalIndexRelationName derives a deterministic, valid, <=63-byte
// hidden relation name for a colocated global unique index on table.
func UniqueGlobalIndexRelationName(table, indexName string) string {
	candidate := table + "__" + indexName
	if len(candidate) <= 63 && validateReplicatedBundleRelationName(candidate) == nil {
		return candidate
	}
	sum := sha256.Sum256([]byte(table + "\x00" + indexName))
	suffix := "__" + hex.EncodeToString(sum[:4])
	maxPrefix := 63 - len(suffix)
	prefix := table
	if len(prefix) > maxPrefix {
		prefix = prefix[:maxPrefix]
	}
	if prefix == "" {
		prefix = "idx"
	}
	return prefix + suffix
}

type schemaDDLTransform struct {
	truncate      bool
	renameOldKey  string
	renameNewKey  string
	dropKey       string
	addDefaultKey string
	addDefaultVal []byte
	typeConv      *AlterTypeConverter
	added         *addedColumn // local rewrites only
}

// copyDocument always returns owned bytes. The local replacement and shard
// copy paths can both release their source row as soon as this returns.
func (t *schemaDDLTransform) copyDocument(value []byte, maxBytes int) ([]byte, error) {
	switch {
	case t == nil:
	case t.renameOldKey != "" && t.renameNewKey != "":
		return rewriteJSONDocumentRenameColumn(value, t.renameOldKey, t.renameNewKey, maxBytes)
	case t.dropKey != "":
		return RewriteJSONDocumentDropColumn(value, t.dropKey, maxBytes)
	case t.addDefaultKey != "":
		return RewriteJSONDocumentAddDefaultColumn(value, t.addDefaultKey, t.addDefaultVal, maxBytes)
	case t.typeConv != nil:
		return t.typeConv.ConvertDocument(value, maxBytes)
	}
	return append([]byte(nil), value...), nil
}

func (t *schemaDDLTransform) close() {
	if t != nil && t.typeConv != nil {
		t.typeConv.Close()
		t.typeConv = nil
	}
}

func lowerReplicatedSchemaDDL(target *catalogFile, statement *query.DMLStatement) (truncate, noOp bool, err error) {
	transform, noOp, err := lowerReplicatedSchemaDDLWithTransform(target, statement)
	defer transform.close()
	return transform.truncate, noOp, err
}

func lowerReplicatedSchemaDDLWithTransform(target *catalogFile, statement *query.DMLStatement) (transform schemaDDLTransform, noOp bool, err error) {
	if target.ReplicatedShardStore == nil || target.ReplicatedApply == nil {
		return transform, false, ErrReplicatedSchemaCatalogImage
	}
	name := target.ReplicatedShardStore.UserTable
	meta := target.Tables[name]
	if meta == nil {
		return transform, false, ErrReplicatedSchemaCatalogImage
	}
	tree := statement.Tree()
	switch tree.Kind {
	case sqlast.KindAlterTable:

		definition, err := statement.LowerAlterTable()
		if err != nil {
			return transform, false, err
		}
		if definition.Table != name {
			return transform, false, ErrTableNotFound
		}
		alt := tree.AlterTable
		if alt == nil {
			return transform, false, ErrReplicatedSchemaCatalogImage
		}
		if err := ValidateClusterSchemaStatement(statement.SQL(), tree, ClusterSchemaOnline); err != nil {
			return transform, false, err
		}
		if len(meta.Triggers) > 0 && !((alt.Action == sqlast.AlterAddConstraint || alt.Action == sqlast.AlterDropConstraint) && strings.HasPrefix(alt.NewName, ReplicatedTriggerPrefix)) {
			return transform, false, errTriggerDependency
		}
		prevSchema := meta.Schema
		switch alt.Action {
		case sqlast.AlterAddColumn:
			schema, noOp, err := compileAddedColumnSchema(
				meta, definition.Field, definition.IfNotExists,
			)
			if err != nil || noOp {
				return transform, noOp, err
			}
			nextSchema := schemaMetaFrom(schema)
			if prevSchema != nil && nextSchema != nil {
				preserveSchemaFieldMetadata(nextSchema, prevSchema)
			}
			if nextSchema != nil && alt.Column.Path != nil {
				colPtr := string(alt.Column.Path.AppendPointer(nil))
				var defaultSQL string
				var defaultVal []byte
				if alt.Column.HasDefault && strings.TrimSpace(alt.Column.DefaultSQL) != "" {
					defaultSQL = strings.TrimSpace(alt.Column.DefaultSQL)
					var evalErr error
					defaultVal, evalErr = evalClusterAddedColumnDefault(&alt.Column, target.ReplicatedShardStore.UserLimits.MaxDocumentBytes)
					if evalErr != nil {
						return transform, false, evalErr
					}
					if alt.Column.Required && (len(defaultVal) == 0 || declaredJSONColumn(&alt.Column) == nil && bytes.Equal(bytes.TrimSpace(defaultVal), jsonNullBytes)) {
						return transform, false, fmt.Errorf("%w: column %q of relation %q cannot have a NULL default when NOT NULL", store.ErrSchemaViolation, strings.TrimPrefix(colPtr, "/"), name)
					}
				}
				for i := range nextSchema.Fields {
					if nextSchema.Fields[i].Path == colPtr {
						nextSchema.Fields[i].ExactNumeric = alt.Column.ExactNumeric
						nextSchema.Fields[i].SQLType = alt.Column.SQLType
						if defaultSQL != "" {
							nextSchema.Fields[i].DefaultSQL = defaultSQL
						}
						break
					}
				}
				if len(defaultVal) != 0 {
					addCol := strings.TrimPrefix(colPtr, "/")
					if !strings.Contains(addCol, "/") {
						transform.addDefaultKey = addCol
						transform.addDefaultVal = defaultVal
					}
				}
			}
			meta.Schema = nextSchema
			meta.invalidateCompiledConstraints()
		case sqlast.AlterRenameTable:
			newName := alt.NewName
			if err := ValidateReplicatedUserTableName(newName); err != nil {
				return transform, false, err
			}
			if newName == name || target.Tables[newName] != nil {
				return transform, false, fmt.Errorf("%w: %q", ErrTableExists, newName)
			}
			target.Tables[newName] = meta
			delete(target.Tables, name)
			target.ReplicatedShardStore.UserTable = newName
			if len(target.ReplicatedShardStore.Relations) > 0 {
				target.ReplicatedShardStore.Relations[0].Table = newName
			}
			for i := range meta.ForeignKeys {
				if meta.ForeignKeys[i].RefTable == name {
					meta.ForeignKeys[i].RefTable = newName
				}
			}
		case sqlast.AlterDropColumn:
			colPtr := definition.Field.Path
			dropCol := strings.TrimPrefix(colPtr, "/")
			if slices.Contains(tableMetaPrimaryKeys(meta), colPtr) {
				return transform, false, fmt.Errorf("%w: ALTER TABLE cannot drop primary key column %q", ErrDependentObjects, colPtr)
			}
			for _, idx := range meta.Indexes {
				if slices.Contains(idx.Paths, colPtr) {
					return transform, false, fmt.Errorf("%w: cannot drop indexed column %q of table %q", ErrDependentObjects, dropCol, name)
				}
			}
			if genCol := columnReferencedByGenerated(meta, colPtr); genCol != "" {
				return transform, false, fmt.Errorf("%w: cannot drop column %q of table %q because generated column %q depends on it", ErrDependentObjects, dropCol, name, genCol)
			}
			for _, fk := range meta.ForeignKeys {
				if slices.Contains(fk.Columns, colPtr) {
					return transform, false, fmt.Errorf("%w: cannot drop column %q of table %q because foreign key constraint %q depends on it", ErrDependentObjects, dropCol, name, fk.Name)
				}
			}
			var allCols []string
			if prevSchema != nil {
				allCols = make([]string, 0, len(prevSchema.Fields))
				for _, f := range prevSchema.Fields {
					allCols = append(allCols, strings.TrimPrefix(f.Path, "/"))
				}
			}
			for _, chk := range meta.Checks {
				if refsDrop, refsOther := ClassifyCheckColumnDependencies(chk, dropCol, allCols); refsDrop && refsOther {
					return transform, false, fmt.Errorf("%w: cannot drop column %q of table %q because a check constraint depends on it", ErrDependentObjects, dropCol, name)
				}
			}
			schema, noOp, err := compileMutatedColumnSchema(meta, colPtr, definition.IfExists, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
				return append(fields[:idx], fields[idx+1:]...), nil
			})
			if err != nil || noOp {
				return transform, noOp, err
			}
			nextSchema := schemaMetaFrom(schema)
			if prevSchema != nil && nextSchema != nil {
				preserveSchemaFieldMetadata(nextSchema, prevSchema)
			}
			meta.Schema = nextSchema
			if len(meta.Checks) != 0 {
				keptChecks := make([]string, 0, len(meta.Checks))
				var keptNames []string
				for i, chk := range meta.Checks {
					if refsDrop, refsOther := ClassifyCheckColumnDependencies(chk, dropCol, allCols); refsDrop && !refsOther {
						continue
					}
					keptChecks = append(keptChecks, chk)
					if i < len(meta.CheckNames) {
						keptNames = append(keptNames, meta.CheckNames[i])
					} else if len(meta.CheckNames) != 0 {
						keptNames = append(keptNames, "")
					}
				}
				meta.Checks = keptChecks
				if hasNonEmptyString(keptNames) {
					meta.CheckNames = keptNames
				} else {
					meta.CheckNames = nil
				}
				meta.invalidateCompiledConstraints()
			}
			if !strings.Contains(dropCol, "/") {
				transform.dropKey = dropCol
			}
		case sqlast.AlterRenameColumn:
			colPtr := definition.Field.Path
			if slices.Contains(tableMetaPrimaryKeys(meta), colPtr) {
				return transform, false, sqlast.NewFeatureNotSupportedError(statement.SQL(), alt.Pos,
					fmt.Sprintf("ALTER TABLE cannot rename primary key column %q on a cluster table", strings.TrimPrefix(colPtr, "/")))
			}
			for _, idx := range meta.Indexes {
				if slices.Contains(idx.Paths, colPtr) {
					return transform, false, fmt.Errorf("%w: cannot rename indexed column %q of table %q", ErrDependentObjects, strings.TrimPrefix(colPtr, "/"), name)
				}
			}
			if genCol := columnReferencedByGenerated(meta, colPtr); genCol != "" {
				return transform, false, fmt.Errorf("%w: cannot rename column %q of table %q because generated column %q depends on it", ErrDependentObjects, strings.TrimPrefix(colPtr, "/"), name, genCol)
			}
			for _, fk := range meta.ForeignKeys {
				if slices.Contains(fk.Columns, colPtr) {
					return transform, false, fmt.Errorf("%w: cannot rename column %q of table %q because foreign key constraint %q depends on it", ErrDependentObjects, strings.TrimPrefix(colPtr, "/"), name, fk.Name)
				}
			}
			oldCol := strings.TrimPrefix(colPtr, "/")
			newCol := alt.NewName
			newPtr := "/" + newCol
			var renamedField schemaFieldMeta
			if prevSchema != nil {
				for _, f := range prevSchema.Fields {
					if f.Path == colPtr {
						renamedField = f
						break
					}
				}
			}
			if renamedField.GeneratedExpr != "" {
				return transform, false, sqlast.NewFeatureNotSupportedError(statement.SQL(), alt.Pos,
					fmt.Sprintf("ALTER TABLE RENAME COLUMN on generated column %q is not supported on the cluster endpoint", oldCol))
			}
			schema, noOp, err := compileMutatedColumnSchema(meta, colPtr, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
				for i := range fields {
					if fields[i].Path == newPtr {
						return nil, fmt.Errorf("%w: %q", ErrColumnExists, newPtr)
					}
				}
				fields[idx].Path = newPtr
				return fields, nil
			})
			if err != nil || noOp {
				return transform, noOp, err
			}
			nextSchema := schemaMetaFrom(schema)
			if prevSchema != nil && nextSchema != nil {
				preserveSchemaFieldMetadata(nextSchema, prevSchema)
				for i := range nextSchema.Fields {
					if nextSchema.Fields[i].Path == newPtr {
						nextSchema.Fields[i].DefaultSQL = renamedField.DefaultSQL
						nextSchema.Fields[i].Identity = renamedField.Identity
						nextSchema.Fields[i].IdentitySequence = renamedField.IdentitySequence
						nextSchema.Fields[i].GeneratedExpr = renamedField.GeneratedExpr
						nextSchema.Fields[i].ExactNumeric = renamedField.ExactNumeric
						nextSchema.Fields[i].SQLType = renamedField.SQLType
						break
					}
				}
			}
			meta.Schema = nextSchema
			for i := range meta.Checks {
				meta.Checks[i] = RewriteCheckColumnName(meta.Checks[i], oldCol, newCol)
			}
			meta.invalidateCompiledConstraints()
			transform.renameOldKey = oldCol
			transform.renameNewKey = newCol
		case sqlast.AlterSetNotNull:
			if prevSchema != nil {
				for _, f := range prevSchema.Fields {
					if f.Path == definition.Field.Path && f.Required && (store.SchemaType(f.Types)&store.SchemaNull == 0 || isJSONColumnPath(meta, f.Path)) {
						return transform, true, nil
					}
				}
			}
			json := isJSONColumnPath(meta, definition.Field.Path)
			schema, noOp, err := compileMutatedColumnSchema(meta, definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
				fields[idx].Required = true
				if !json {
					fields[idx].Types &^= store.SchemaNull
				}
				return fields, nil
			})
			if err != nil || noOp {
				return transform, noOp, err
			}
			nextSchema := schemaMetaFrom(schema)
			if prevSchema != nil && nextSchema != nil {
				preserveSchemaFieldMetadata(nextSchema, prevSchema)
			}
			meta.Schema = nextSchema
		case sqlast.AlterDropNotNull:
			if slices.Contains(tableMetaPrimaryKeys(meta), definition.Field.Path) {
				return transform, false, fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", ErrInvalidTableDefinition, definition.Field.Path)
			}
			if prevSchema != nil {
				for _, f := range prevSchema.Fields {
					if f.Path == definition.Field.Path && !f.Required && store.SchemaType(f.Types)&store.SchemaNull != 0 {
						return transform, true, nil
					}
				}
			}
			schema, noOp, err := compileMutatedColumnSchema(meta, definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
				fields[idx].Required = false
				fields[idx].Types |= store.SchemaNull
				return fields, nil
			})
			if err != nil || noOp {
				return transform, noOp, err
			}
			nextSchema := schemaMetaFrom(schema)
			if prevSchema != nil && nextSchema != nil {
				preserveSchemaFieldMetadata(nextSchema, prevSchema)
			}
			meta.Schema = nextSchema
		case sqlast.AlterSetType:
			colPtr := definition.Field.Path
			colName := strings.TrimPrefix(colPtr, "/")
			if prevSchema == nil {
				return transform, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, colPtr)
			}
			oldIdx := -1
			for i := range prevSchema.Fields {
				if prevSchema.Fields[i].Path == colPtr {
					oldIdx = i
					break
				}
			}
			if oldIdx < 0 {
				return transform, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, colPtr)
			}
			oldField := prevSchema.Fields[oldIdx]
			oldSQLType := jsonTypeFromStore(store.SchemaType(oldField.Types))
			newSQLType := alt.Column.Type
			usingSQL := strings.TrimSpace(alt.UsingSQL)
			if slices.Contains(tableMetaPrimaryKeys(meta), colPtr) {
				if (oldSQLType&^sqlast.TypeNull) != (newSQLType&^sqlast.TypeNull) || usingSQL != "" {
					return transform, false, sqlast.NewFeatureNotSupportedError(statement.SQL(), alt.Pos,
						fmt.Sprintf("ALTER TABLE cannot change data type of primary key column %q on a cluster table", colName))
				}
			}
			if oldField.GeneratedExpr != "" {
				return transform, false, sqlast.NewFeatureNotSupportedError(statement.SQL(), alt.Pos,
					fmt.Sprintf("ALTER TABLE ALTER COLUMN TYPE on generated column %q is not supported on the cluster endpoint", colName))
			}
			if genCol := columnReferencedByGenerated(meta, colPtr); genCol != "" {
				return transform, false, fmt.Errorf("%w: cannot alter type of column %q of table %q because generated column %q depends on it", ErrDependentObjects, colName, name, genCol)
			}
			if (oldSQLType &^ sqlast.TypeNull) != (newSQLType &^ sqlast.TypeNull) {
				for _, fk := range meta.ForeignKeys {
					if slices.Contains(fk.Columns, colPtr) {
						return transform, false, fmt.Errorf("%w: cannot alter type of column %q of table %q because foreign key constraint %q depends on it", ErrDependentObjects, colName, name, fk.Name)
					}
				}
			}
			if err := ValidateAlterTypeCompatibility(oldSQLType, newSQLType, usingSQL != ""); err != nil {
				return transform, false, err
			}
			if err := ValidateAlterTypeDefaultCompatibility(oldField.DefaultSQL, newSQLType); err != nil {
				return transform, false, err
			}
			toJSON := declaredJSONColumn(&alt.Column) != nil
			schema, noOp, err := compileMutatedColumnSchema(meta, colPtr, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
				newTypes := definition.Field.Types
				if !fields[idx].Required || toJSON {
					newTypes |= store.SchemaNull
				}
				fields[idx].Types = newTypes
				return fields, nil
			})
			if err != nil || noOp {
				return transform, noOp, err
			}
			nextSchema := schemaMetaFrom(schema)
			if nextSchema != nil {
				preserveSchemaFieldMetadata(nextSchema, prevSchema)
				for i := range nextSchema.Fields {
					if nextSchema.Fields[i].Path == colPtr {
						nextSchema.Fields[i].ExactNumeric = alt.Column.ExactNumeric
						nextSchema.Fields[i].SQLType = alt.Column.SQLType
						break
					}
				}
			}
			meta.Schema = nextSchema
			meta.invalidateCompiledConstraints()
			if AlterTypeNeedsRowRewrite(oldSQLType, oldField.SQLType, &alt.Column, usingSQL) {
				conv, convErr := NewAlterTypeConverter(colName, &alt.Column, oldField.Required, usingSQL, &tableMeta{Schema: prevSchema})
				if convErr != nil {
					return transform, false, convErr
				}
				transform.typeConv = conv
			}
		case sqlast.AlterSetDefault:
			if meta.Schema == nil || alt.Column.Path == nil {
				return transform, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, definition.Field.Path)
			}
			ptr := string(alt.Column.Path.AppendPointer(nil))
			found := false
			for i := range meta.Schema.Fields {
				if meta.Schema.Fields[i].Path != ptr {
					continue
				}
				if meta.Schema.Fields[i].GeneratedExpr != "" {
					return transform, false, fmt.Errorf("%w: column %q is a generated column and cannot have a DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
				}
				if meta.Schema.Fields[i].Identity != "" {
					return transform, false, fmt.Errorf("%w: column %q is an identity column and cannot have a DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
				}
				if err := ValidateAlterTypeDefaultCompatibility(alt.Column.DefaultSQL, jsonTypeFromStore(store.SchemaType(meta.Schema.Fields[i].Types))); err != nil {
					return transform, false, err
				}
				meta.Schema.Fields[i].DefaultSQL = strings.TrimSpace(alt.Column.DefaultSQL)
				meta.invalidateCompiledConstraints()
				found = true
				break
			}
			if !found {
				return transform, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
			}
		case sqlast.AlterDropDefault:
			if meta.Schema == nil || alt.Column.Path == nil {
				return transform, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, definition.Field.Path)
			}
			ptr := string(alt.Column.Path.AppendPointer(nil))
			found := false
			for i := range meta.Schema.Fields {
				if meta.Schema.Fields[i].Path != ptr {
					continue
				}
				if meta.Schema.Fields[i].GeneratedExpr != "" {
					return transform, false, fmt.Errorf("%w: column %q is a generated column and cannot drop DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
				}
				if meta.Schema.Fields[i].Identity != "" {
					return transform, false, fmt.Errorf("%w: column %q is an identity column and cannot drop DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
				}
				meta.Schema.Fields[i].DefaultSQL = ""
				meta.invalidateCompiledConstraints()
				found = true
				break
			}
			if !found {
				return transform, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
			}
		case sqlast.AlterAddConstraint:
			chkSQL := strings.TrimSpace(alt.Column.CheckSQL)
			if chkSQL == "" {
				return transform, false, ErrReplicatedSchemaCatalogImage
			}
			if tr, isTrigger, err := ParseReplicatedTriggerCheck(alt.NewName, chkSQL); isTrigger {
				if err != nil {
					return transform, false, err
				}
				if err = addReplicatedTrigger(meta, tr); err != nil {
					return transform, false, err
				}
				if err = validateReplicatedTriggers(meta); err != nil {
					return transform, false, err
				}
			} else {
				meta.addCheckConstraint(alt.NewName, chkSQL)
			}
			if err := meta.validateRules(); err != nil {
				return transform, false, err
			}
		case sqlast.AlterDropConstraint:
			cname := alt.NewName
			if tr, isTrigger, err := ParseReplicatedTriggerCheck(cname, ""); isTrigger {
				if err != nil {
					return transform, false, err
				}
				i := slices.Index(meta.Triggers, tr)
				if i < 0 {
					return transform, false, ErrConstraintNotFound
				}
				meta.Triggers = slices.Delete(slices.Clone(meta.Triggers), i, i+1)
				meta.invalidateCompiledConstraints()
				break
			}
			idx := -1
			for i := range meta.ForeignKeys {
				if meta.ForeignKeys[i].Name == cname {
					idx = i
					break
				}
			}
			if idx >= 0 {
				meta.ForeignKeys = append(meta.ForeignKeys[:idx], meta.ForeignKeys[idx+1:]...)
			} else if !meta.dropCheckConstraint(cname) {
				if definition.IfExists || alt.IfExists {
					return transform, true, nil
				}
				return transform, false, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, cname, name)
			}
		case sqlast.AlterRenameConstraint:
			oldName, newName := alt.OldName, alt.NewName
			if meta.hasConstraintName(newName) {
				return transform, false, fmt.Errorf("%w: constraint %q for relation %q already exists", ErrConstraintExists, newName, name)
			}
			renamed := false
			for i := range meta.ForeignKeys {
				if meta.ForeignKeys[i].Name == oldName {
					meta.ForeignKeys[i].Name = newName
					renamed = true
					break
				}
			}
			if !renamed && meta.renameCheckConstraint(oldName, newName) {
				renamed = true
			}
			if !renamed {
				return transform, false, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, oldName, name)
			}
		default:
			return transform, false, ErrReplicatedSchemaCatalogImage
		}
	case sqlast.KindCreateIndex:
		if err := ValidateClusterSchemaStatement(statement.SQL(), tree, ClusterSchemaOnline); err != nil {
			return transform, false, err
		}
		definition, err := statement.LowerIndex()
		if err != nil {
			return transform, false, err
		}
		if definition.Table != name {
			return transform, false, ErrTableNotFound
		}
		if definition.Unique || len(definition.Include) != 0 {
			if len(definition.Definition.Paths) < 1 || len(definition.Definition.Paths) > 4 {
				return transform, false, sqlast.NewFeatureNotSupportedError(
					statement.SQL(), 0,
					"a global index on the cluster endpoint supports between 1 and 4 columns",
				)
			}
			// A unique entry locates its row by the placement key. A covering
			// entry carries the primary key and the INCLUDE columns.
			locators := 1
			if !definition.Unique {
				locator, ok := CoveringIndexLocator(target.ReplicatedShardStore.UserPrimaryKeys, definition.Include)
				if !ok {
					return transform, false, sqlast.NewFeatureNotSupportedError(statement.SQL(), 0,
						"CREATE INDEX ... INCLUDE on the cluster endpoint stores at most 8 columns with the primary key")
				}
				locators = len(locator)
			}
			if _, err := store.CompileExactIndex(definition.Definition); err != nil {
				return transform, false, err
			}
			for _, existing := range meta.Indexes {
				if existing.Name == definition.Definition.Name {
					if definition.IfNotExists {
						return transform, true, nil
					}
					return transform, false, ErrIndexExists
				}
			}
			dir, hasDir, dirErr := ParseReplicatedGlobalIndexDDLDirective(statement.SQL())
			if dirErr != nil {
				return transform, false, dirErr
			}
			relName := UniqueGlobalIndexRelationName(name, definition.Definition.Name)
			bucketBits := uint8(distribution.DefaultVirtualBucketBits)
			var indexID uint64
			if hasDir {
				relName = dir.Relation
				indexID = dir.IndexID
				bucketBits = dir.BucketBits
			} else {
				var maxID uint64
				for _, rel := range target.ReplicatedShardStore.Relations[1:] {
					if rel.IndexID > maxID {
						maxID = rel.IndexID
					}
				}
				indexID = maxID + 1
			}
			if err := validateReplicatedBundleRelationName(relName); err != nil {
				return transform, false, err
			}
			for _, rel := range target.ReplicatedShardStore.Relations {
				if rel.Table == relName || (hasDir && rel.Kind == ReplicatedShardRelationGlobalIndex && rel.IndexID == indexID) {
					if definition.IfNotExists {
						return transform, true, nil
					}
					return transform, false, ErrIndexExists
				}
			}
			if len(target.ReplicatedShardStore.Relations) >= replication.MaxRelationsPerBundle {
				return transform, false, fmt.Errorf("%w: relation bundle limit (%d) reached", ErrReplicatedShardStoreProfile, replication.MaxRelationsPerBundle)
			}
			relMeta := &tableMeta{
				PrimaryKey:                 "/key",
				Materialized:               true,
				SealedRecoveryJournalBytes: target.ReplicatedShardStore.Sidecars.UserRecoveryJournalBytes,
			}
			normalized, normErr := durable.NormalizeOptions(durableOptions(&table{meta: relMeta}))
			if normErr != nil {
				return transform, false, normErr
			}
			limits := ReplicatedShardStoreLimits{
				MaxKeyBytes:       normalized.MaxKeyBytes,
				MaxDocumentBytes:  normalized.MaxDocumentBytes,
				MaxBatchDocuments: normalized.MaxBatchDocuments,
				MaxBatchBytes:     normalized.MaxBatchBytes,
			}
			target.ReplicatedShardStore.Relations = append(target.ReplicatedShardStore.Relations, ReplicatedShardRelationIdentity{
				Relation:      uint16(len(target.ReplicatedShardStore.Relations) + 1),
				Kind:          ReplicatedShardRelationGlobalIndex,
				Table:         relName,
				Limits:        limits,
				IndexID:       indexID,
				Incarnation:   1,
				LocatorCount:  uint8(locators),
				Unique:        definition.Unique,
				KeyEncoding:   ReplicatedRelationKeyCanonicalTuple,
				KeyArity:      uint8(len(definition.Definition.Paths)),
				TupleVersion:  distribution.CurrentTupleVersion,
				MapperVersion: distribution.NativeMapperVersion,
				BucketBits:    bucketBits,
			})
			target.ReplicatedShardStore.RelationCount = uint16(len(target.ReplicatedShardStore.Relations))
			target.Tables[relName] = relMeta
			return transform, false, nil
		}
		index, err := compileReplicatedLocalIndex(definition.Definition)
		if err != nil {
			return transform, false, err
		}
		for _, existing := range meta.Indexes {
			if existing.Name == index.Name {
				if definition.IfNotExists {
					return transform, true, nil
				}
				return transform, false, ErrIndexExists
			}
		}
		meta.Indexes = append(meta.Indexes, index)
	case sqlast.KindDropIndex:
		if tree.DropIndex.HasTable && tree.DropIndex.Table != name {
			return transform, false, ErrTableNotFound
		}
		for i, index := range meta.Indexes {
			if index.Name == tree.DropIndex.Name {
				meta.Indexes = append(meta.Indexes[:i], meta.Indexes[i+1:]...)
				return transform, false, nil
			}
		}
		dir, hasDir, dirErr := ParseReplicatedGlobalIndexDDLDirective(statement.SQL())
		if dirErr != nil {
			return transform, false, dirErr
		}
		defaultRel := UniqueGlobalIndexRelationName(name, tree.DropIndex.Name)
		for i := 1; i < len(target.ReplicatedShardStore.Relations); i++ {
			rel := target.ReplicatedShardStore.Relations[i]
			if rel.Kind != ReplicatedShardRelationGlobalIndex {
				continue
			}
			matched := (hasDir && rel.Table == dir.Relation) || (!hasDir && (rel.Table == defaultRel || rel.Table == name+"__"+tree.DropIndex.Name))
			if !matched {
				continue
			}
			delete(target.Tables, rel.Table)
			target.ReplicatedShardStore.Relations = append(
				target.ReplicatedShardStore.Relations[:i],
				target.ReplicatedShardStore.Relations[i+1:]...,
			)
			for j := range target.ReplicatedShardStore.Relations {
				target.ReplicatedShardStore.Relations[j].Relation = uint16(j + 1)
			}
			target.ReplicatedShardStore.RelationCount = uint16(len(target.ReplicatedShardStore.Relations))
			return transform, false, nil
		}
		if tree.DropIndex.IfExists {
			return transform, true, nil
		}
		return transform, false, ErrIndexNotFound
	case sqlast.KindTruncate:
		if tree.Truncate.Table != name {
			return transform, false, ErrTableNotFound
		}
		transform.truncate = true
		return transform, false, nil
	default:
		return transform, false, fmt.Errorf("%w: DDL target requires ALTER TABLE, CREATE INDEX, DROP INDEX or TRUNCATE", ErrReplicatedSchemaCatalogImage)
	}
	return transform, false, nil
}

func copyReplicatedSchemaRelation(ctx context.Context, cut *replicatedstate.DataReadCut, id replication.RelationID, target *durable.Table, checkMeta *tableMeta, transform *schemaDDLTransform, maxDocumentBytes int) error {
	snapshot, ok := cut.Relation(id)
	if !ok {
		return ErrReplicatedSchemaCatalogImage
	}
	batch := make([]seedDocument, 0, target.MaxBatchDocuments())
	batchBytes := 0
	flush := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		if err := target.Update(func(write *durable.WriteBatch) error {
			for _, row := range batch {
				if err := write.Put([]byte(row.key), row.document); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		clear(batch)
		batch, batchBytes = batch[:0], 0
		return nil
	}
	err := snapshot.RangeRaw(func(key, value []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !cut.OwnsKey(id, key) {
			return nil
		}
		doc, rewriteErr := transform.copyDocument(value, maxDocumentBytes)
		if rewriteErr != nil {
			return rewriteErr
		}
		if checkMeta != nil && len(checkMeta.Checks) != 0 {
			if err := validateRowChecks(checkMeta, doc, false, ExprEnv{}); err != nil {
				return err
			}
		}
		size := len(key) + len(doc)
		if size > target.MaxBatchBytes() {
			return durable.ErrBatchTooLarge
		}
		if len(batch) == cap(batch) || batchBytes > target.MaxBatchBytes()-size {
			if err := flush(); err != nil {
				return err
			}
		}
		batch = append(batch, seedDocument{key: string(key), document: doc})
		batchBytes += size
		return nil
	})
	if err == nil {
		err = flush()
	}
	return err
}

// rewriteJSONDocumentRenameColumn renames a top-level JSON object key from
// oldKey to newKey while preserving exact scalar representations and member
// order. If oldKey is absent, a copy of document is returned unchanged.
func rewriteJSONDocumentRenameColumn(document []byte, oldKey, newKey string, maxBytes int) ([]byte, error) {
	if oldKey == "" || newKey == "" || oldKey == newKey {
		return append([]byte(nil), document...), nil
	}
	parsed, err := vibejson.ParseOptions(document, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, fmt.Errorf("vibedb: RENAME COLUMN requires an object document: %w", err)
	}
	root := parsed.Node()
	iter, ok := root.ObjectIter()
	if !ok {
		return nil, errors.New("vibedb: RENAME COLUMN requires an object document")
	}
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	oldFound := false
	memberCount := 0
	for {
		key, _, ok := iter.NextRaw()
		if !ok {
			break
		}
		memberCount++
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, fmt.Errorf("vibedb: decode document key: %w", textErr)
			}
			keyBytes = keyText
		}
		if string(keyBytes) == oldKey {
			oldFound = true
		}
	}
	if !oldFound {
		return append([]byte(nil), document...), nil
	}
	encodedNewKey := appendJSONString(make([]byte, 0, len(newKey)+2), newKey)
	out := make([]byte, 0, len(document)+len(encodedNewKey))
	out = append(out, '{')
	wrote := 0
	iter, _ = root.ObjectIter()
	for i := 0; i < memberCount; i++ {
		key, value, ok := iter.NextRaw()
		if !ok {
			break
		}
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, fmt.Errorf("vibedb: decode document key: %w", textErr)
			}
			keyBytes = keyText
		}
		k := string(keyBytes)
		// Drop any stale pre-existing newKey member when oldKey is being moved to newKey.
		if k == newKey {
			continue
		}
		if wrote != 0 {
			out = append(out, ',')
		}
		if k == oldKey {
			out = append(out, encodedNewKey...)
		} else {
			out = append(out, key.Bytes()...)
		}
		out = append(out, ':')
		out = append(out, value.Bytes()...)
		wrote++
		if maxBytes > 0 && len(out)+1 > maxBytes {
			return nil, durable.ErrDocumentTooLarge
		}
	}
	out = append(out, '}')
	if maxBytes > 0 && len(out) > maxBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return out, nil
}

// ColumnReferencedByGeneratedSQL reports the first generated column name in
// columns whose expression references colPath (e.g. "/price"), or "" if none.
func ColumnReferencedByGeneratedSQL(columns []sqlast.ColumnDef, colPath string) string {
	targetCol := strings.TrimPrefix(colPath, "/")
	if targetCol == "" {
		return ""
	}
	for i := range columns {
		c := columns[i]
		if !c.HasGenerated || strings.TrimSpace(c.GeneratedSQL) == "" || c.Path == nil {
			continue
		}
		cPtr := string(c.Path.AppendPointer(nil))
		if cPtr == colPath {
			continue
		}
		var p sqlast.Parser
		var stmt sqlast.Statement
		if err := p.ParseStatement(&stmt, "SELECT ("+c.GeneratedSQL+") FROM _gen"); err != nil {
			continue
		}
		if stmt.Select != nil && len(stmt.Select.Columns) > 0 {
			col := stmt.Select.Columns[0]
			if scalarReferencesColumn(col.Scalar, targetCol) || pathReferencesColumn(col.Path, targetCol) {
				return strings.TrimPrefix(cPtr, "/")
			}
		}
	}
	return ""
}

// RewriteCheckColumnName rewrites standalone column references matching oldCol
// to newCol in a CHECK constraint SQL expression, leaving string literals,
// comments, function names, and dotted field paths untouched.
func RewriteCheckColumnName(checkSQL, oldCol, newCol string) string {
	if checkSQL == "" || oldCol == "" || newCol == "" || oldCol == newCol {
		return checkSQL
	}
	var out strings.Builder
	out.Grow(len(checkSQL))
	n := len(checkSQL)
	var prevNonSpace byte
	for i := 0; i < n; {
		c := checkSQL[i]
		// Single-quoted string literal
		if c == '\'' {
			start := i
			i++
			for i < n {
				if checkSQL[i] == '\'' {
					i++
					if i < n && checkSQL[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
			out.WriteString(checkSQL[start:i])
			prevNonSpace = '\''
			continue
		}
		// Line comment
		if c == '-' && i+1 < n && checkSQL[i+1] == '-' {
			start := i
			i += 2
			for i < n && checkSQL[i] != '\n' {
				i++
			}
			out.WriteString(checkSQL[start:i])
			continue
		}
		// Block comment
		if c == '/' && i+1 < n && checkSQL[i+1] == '*' {
			start := i
			i += 2
			for i+1 < n && !(checkSQL[i] == '*' && checkSQL[i+1] == '/') {
				i++
			}
			if i+1 < n {
				i += 2
			} else {
				i = n
			}
			out.WriteString(checkSQL[start:i])
			continue
		}
		// Double-quoted identifier
		if c == '"' {
			start := i
			i++
			var unquoted strings.Builder
			for i < n {
				if checkSQL[i] == '"' {
					i++
					if i < n && checkSQL[i] == '"' {
						unquoted.WriteByte('"')
						i++
						continue
					}
					break
				}
				unquoted.WriteByte(checkSQL[i])
				i++
			}
			if prevNonSpace != '.' && unquoted.String() == oldCol {
				out.WriteByte('"')
				out.WriteString(strings.ReplaceAll(newCol, "\"", "\"\""))
				out.WriteByte('"')
			} else {
				out.WriteString(checkSQL[start:i])
			}
			prevNonSpace = '"'
			continue
		}
		// Unquoted identifier
		if isSQLIdentStart(c) {
			start := i
			i++
			for i < n && isSQLIdentPart(checkSQL[i]) {
				i++
			}
			ident := checkSQL[start:i]
			nextIdx := i
			for nextIdx < n && (checkSQL[nextIdx] == ' ' || checkSQL[nextIdx] == '\t' || checkSQL[nextIdx] == '\n' || checkSQL[nextIdx] == '\r') {
				nextIdx++
			}
			isFuncCall := nextIdx < n && checkSQL[nextIdx] == '('
			if prevNonSpace != '.' && !isFuncCall && strings.EqualFold(ident, oldCol) {
				if isPlainSQLIdent(newCol) {
					out.WriteString(newCol)
				} else {
					out.WriteByte('"')
					out.WriteString(strings.ReplaceAll(newCol, "\"", "\"\""))
					out.WriteByte('"')
				}
			} else {
				out.WriteString(ident)
			}
			prevNonSpace = 'a'
			continue
		}
		out.WriteByte(c)
		if c != ' ' && c != '\t' && c != '\n' && c != '\r' {
			prevNonSpace = c
		}
		i++
	}
	return out.String()
}

func isSQLIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isSQLIdentPart(c byte) bool {
	return isSQLIdentStart(c) || (c >= '0' && c <= '9')
}

func isPlainSQLIdent(s string) bool {
	if len(s) == 0 || !isSQLIdentStart(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !isSQLIdentPart(s[i]) {
			return false
		}
	}
	return true
}
