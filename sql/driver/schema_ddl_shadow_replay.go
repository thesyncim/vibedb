//go:build !norepl

package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/schemachange"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// ReplayReplicatedSchemaDDLShadow applies at most maxEntries (1..1024) captured
// publications, never chasing beyond the head observed at entry. Per-relation
// commits may survive independently; the cursor is published only after all
// effects of an entry are durable. Exact after-value comparisons make retries
// safe after a crash between those commits and cursor publication. Otherwise
// the fixed before witness must match, or the build fails without touching the
// source. Source serving locks are not held during target I/O.
func (a *ReplicatedApply) ReplayReplicatedSchemaDDLShadow(ctx context.Context, operation [32]byte, maxEntries int) (ReplicatedSchemaDDLShadow, error) {
	return a.replaySchemaDDLShadowThrough(ctx, operation, maxEntries, ^uint64(0))
}

func (a *ReplicatedApply) replaySchemaDDLShadowThrough(ctx context.Context, operation [32]byte, maxEntries int, through uint64) (result ReplicatedSchemaDDLShadow, resultErr error) {
	if operation == [32]byte{} || maxEntries < 1 || maxEntries > 1024 {
		return result, ErrReplicatedSchemaDDLConflict
	}
	root, unlock, err := a.lockSchemaDDLShadow(ctx)
	if err != nil {
		return result, err
	}
	defer unlock()
	record, found, err := readSchemaDDLShadowRecord(root)
	if err != nil || !found || !record.Ready || record.Shadow.Operation != operation {
		return result, errors.Join(err, ErrReplicatedSchemaDDLConflict)
	}
	source, generation, err := a.schemaDDLShadowSource()
	if err != nil || generation != record.SourceGeneration || sha256.Sum256(source) != record.SourceDigest {
		return result, errors.Join(err, ErrReplicatedSchemaDDLConflict)
	}
	d, err := a.ReplicatedSchemaCaptureDescriptor(operation)
	if err != nil || d.Config != record.Capture || d.Abort != schemachange.NotAborted ||
		record.Shadow.Cursor.Publication.Applied > d.Head.Publication.Applied ||
		record.Shadow.Cursor.Publication.Applied == d.Head.Publication.Applied && record.Shadow.Cursor != d.Head {
		return result, errors.Join(err, ErrReplicatedSchemaDDLConflict)
	}
	catalog, image, err := openReplicatedSchemaCatalogImage(record.Shadow.Catalog)
	if err != nil {
		return result, err
	}
	marker, staged, err := readReplicatedSchemaStageMarker(a.database.dataDir)
	if err != nil || staged && marker.schemaGeneration >= image.SchemaGeneration {
		return result, errors.Join(err, ErrReplicatedSchemaDDLConflict)
	}
	targetRoot, err := os.OpenRoot(filepath.Join(a.database.dataDir, replicatedSchemaTargetsDirectory))
	if err != nil {
		return result, err
	}
	defer targetRoot.Close()
	collections := newUint64Map[*durable.Table](len(catalog.ReplicatedShardStore.Relations))
	var files []*os.File
	defer func() {
		for i := range collections.slots {
			if collections.slots[i].used {
				resultErr = errors.Join(resultErr, collections.slots[i].val.Close())
			}
		}
		for _, f := range files {
			resultErr = errors.Join(resultErr, f.Close())
		}
	}()
	open := func(id replication.RelationID) (*durable.Table, error) {
		if c, ok := collections.get(uint64(id)); ok && c != nil {
			return c, nil
		}
		if id == 0 || int(id) > len(catalog.ReplicatedShardStore.Relations) {
			return nil, ErrReplicatedSchemaDDLConflict
		}
		relation := catalog.ReplicatedShardStore.Relations[id-1]
		meta := catalog.Tables.get(relation.Table)
		candidate := &table{meta: meta}
		candidate.schema, err = meta.Schema.compile()
		if err != nil {
			return nil, err
		}
		if err := candidate.initColumnarLayout(); err != nil {
			return nil, err
		}
		file, err := openSchemaDDLRegular(targetRoot, relation.Storage+".vjc", os.O_RDWR)
		if err != nil {
			return nil, err
		}
		files = append(files, file)
		c, err := durable.Open(file, candidate.durableOptions())
		if err != nil {
			return nil, err
		}
		collections.set(uint64(id), c)
		return c, nil
	}
	var sourceDecoded catalogFileVibe
	if err := decodeCatalogJSON(source, &sourceDecoded); err != nil {
		return result, errors.Join(err, ErrReplicatedSchemaDDLConflict)
	}
	sourceCatalog := catalogFile(sourceDecoded)
	sourceToTarget := newUint64Map[replication.RelationID](len(sourceCatalog.ReplicatedShardStore.Relations))
	var targetByTable bytemap.Table[replication.RelationID]
	targetByTable.Reserve(len(catalog.ReplicatedShardStore.Relations))
	for _, rel := range catalog.ReplicatedShardStore.Relations {
		targetByTable.PutString(rel.Table, replication.RelationID(rel.Relation))
	}
	for ordinal, rel := range sourceCatalog.ReplicatedShardStore.Relations {
		if ordinal == 0 && len(catalog.ReplicatedShardStore.Relations) > 0 {
			// Ordinal 0 is always the base user table, even across ALTER TABLE RENAME TO.
			sourceToTarget.set(uint64(rel.Relation), replication.RelationID(catalog.ReplicatedShardStore.Relations[0].Relation))
			continue
		}
		if targetID, ok := targetByTable.GetString(rel.Table); ok {
			sourceToTarget.set(uint64(rel.Relation), targetID)
		}
	}
	var rowTransform schemaDDLTransform
	defer rowTransform.close()
	if parsed, pErr := sqlast.ParseStatement(record.SQL); pErr == nil &&
		parsed.Kind == sqlast.KindAlterTable && parsed.AlterTable != nil {
		alt := parsed.AlterTable
		switch alt.Action {
		case sqlast.AlterAddColumn:
			if alt.Column.Path != nil && alt.Column.HasDefault && strings.TrimSpace(alt.Column.DefaultSQL) != "" {
				addCol := strings.TrimPrefix(string(alt.Column.Path.AppendPointer(nil)), "/")
				if !strings.Contains(addCol, "/") {
					defaultVal, evalErr := evalClusterAddedColumnDefault(&alt.Column, catalog.ReplicatedShardStore.UserLimits.MaxDocumentBytes)
					if evalErr != nil {
						return result, evalErr
					}
					rowTransform.addDefaultKey = addCol
					rowTransform.addDefaultVal = defaultVal
				}
			}
		case sqlast.AlterRenameColumn:
			if alt.Column.Path != nil {
				rowTransform.renameOldKey = strings.TrimPrefix(string(alt.Column.Path.AppendPointer(nil)), "/")
				rowTransform.renameNewKey = alt.NewName
			}
		case sqlast.AlterDropColumn:
			if alt.Column.Path != nil {
				dropCol := strings.TrimPrefix(string(alt.Column.Path.AppendPointer(nil)), "/")
				if !strings.Contains(dropCol, "/") {
					rowTransform.dropKey = dropCol
				}
			}
		case sqlast.AlterSetType:
			if alt.Column.Path != nil {
				colPtr := string(alt.Column.Path.AppendPointer(nil))
				colName := strings.TrimPrefix(colPtr, "/")
				srcMeta := sourceCatalog.Tables.get(sourceCatalog.ReplicatedShardStore.UserTable)
				dstMeta := catalog.Tables.get(catalog.ReplicatedShardStore.UserTable)
				if srcMeta != nil && srcMeta.Schema != nil && dstMeta != nil && dstMeta.Schema != nil {
					var oldSQLType sqlast.JSONType
					var required bool
					foundOld := false
					for _, f := range srcMeta.Schema.Fields {
						if f.Path == colPtr {
							oldSQLType = jsonTypeFromStore(store.SchemaType(f.Types))
							required = f.Required
							foundOld = true
							break
						}
					}
					if foundOld && AlterTypeNeedsRowRewrite(oldSQLType, alt.Column.Type, alt.UsingSQL) {
						conv, convErr := NewAlterTypeConverter(colName, alt.Column.Type, required, alt.UsingSQL, srcMeta)
						if convErr != nil {
							return result, convErr
						}
						rowTransform.typeConv = conv
					}
				}
			}
		case sqlast.AlterExpirePartitions:
			srcMeta := sourceCatalog.Tables.get(sourceCatalog.ReplicatedShardStore.UserTable)
			if srcMeta == nil || srcMeta.Partitioning == nil || !srcMeta.Partitioning.isParent() {
				return result, ErrReplicatedSchemaDDLConflict
			}
			if expErr := rowTransform.prepareExpireTransform(srcMeta.Partitioning, alt.ExpireBefore); expErr != nil {
				return result, expErr
			}
		}
	}
	var workspace schemachange.CaptureWorkspace
	for n := 0; n < maxEntries && record.Shadow.Cursor.Publication.Applied < min(through, d.Head.Publication.Applied); n++ {
		entry, found, err := a.ReadReplicatedSchemaCapture(ctx, operation, record.Shadow.Cursor, &workspace)
		if err != nil || !found || entry.Abort != schemachange.NotAborted {
			return result, errors.Join(err, ErrReplicatedSchemaDDLConflict)
		}
		if !record.Truncate {
			for first := 0; first < len(entry.Mutations); {
				end := first + 1
				for end < len(entry.Mutations) && entry.Mutations[end].Relation == entry.Mutations[first].Relation {
					end++
				}
				targetRelID, surviving := sourceToTarget.get(uint64(entry.Mutations[first].Relation))
				if !surviving {
					first = end
					continue
				}
				c, err := open(targetRelID)
				if err == nil {
					var checkMeta *tableMeta
					var relTransform *schemaDDLTransform
					maxDocBytes := 0
					if targetRelID == 1 {
						relation := catalog.ReplicatedShardStore.Relations[0]
						maxDocBytes = relation.Limits.MaxDocumentBytes
						if m := catalog.Tables.get(relation.Table); m != nil && len(m.Checks) != 0 {
							checkMeta = m
						}
						relTransform = &rowTransform
					}
					err = replaySchemaDDLShadowRelation(ctx, c, entry.Mutations[first:end], checkMeta, relTransform, maxDocBytes)
				}
				if err != nil {
					return result, err
				}
				if err := schemaDDLShadowFault("replay-relation"); err != nil {
					return result, err
				}
				first = end
			}
		}
		latest, err := a.ReplicatedSchemaCaptureDescriptor(operation)
		if err != nil || latest.Config != record.Capture || latest.Abort != schemachange.NotAborted {
			return result, errors.Join(err, ErrReplicatedSchemaDDLConflict)
		}
		record.Shadow.Cursor = schemachange.Cursor{Publication: entry.After, Digest: entry.Digest}
		if err := schemaDDLShadowFault("replay-cursor"); err != nil {
			return result, err
		}
		if err := writeSchemaDDLShadowRecord(root, record); err != nil {
			return result, err
		}
	}
	return record.Shadow, nil
}

// FinalizeReplicatedSchemaDDLShadow catches an online target up to the exact
// externally fenced source cut, seals capture, audits the target and publishes
// the ordinary detached build receipt used by schema installation. Row work
// happened before the fence; this path is bounded by retained capture entries,
// catalog size and relation count. The caller must hold the distributed write
// fence from expectedApplied selection through return.
func (a *ReplicatedApply) FinalizeReplicatedSchemaDDLShadow(
	ctx context.Context, operation [32]byte, expectedApplied uint64,
) (result ReplicatedSchemaDDLTarget, resultErr error) {
	if a == nil || a.database == nil || ctx == nil || operation == ([32]byte{}) || expectedApplied == 0 {
		return result, ErrReplicatedSchemaDDLConflict
	}
	for {
		shadow, err := a.replaySchemaDDLShadowThrough(ctx, operation, 1024, expectedApplied)
		if err != nil {
			return result, err
		}
		if shadow.NoOp {
			return ReplicatedSchemaDDLTarget{NoOp: true}, nil
		}
		if shadow.Cursor.Publication.Applied > expectedApplied {
			return result, ErrTransactionConflict
		}
		if shadow.Cursor.Publication.Applied == expectedApplied {
			break
		}
	}
	root, unlock, err := a.lockSchemaDDLShadow(ctx)
	if err != nil {
		return result, err
	}
	record, found, err := readSchemaDDLShadowRecord(root)
	prior, priorFound, priorErr := readSchemaDDLBuildRecord(root)
	unlock()
	if err != nil || priorErr != nil || !found || !record.Ready || record.Shadow.Operation != operation ||
		record.Shadow.Cursor.Publication.Applied != expectedApplied {
		return result, errors.Join(err, priorErr, ErrReplicatedSchemaDDLConflict)
	}
	if priorFound && prior.Operation != operation && (!prior.Ready || prior.Target.NoOp ||
		prior.Target.Proof.Catalog.SchemaGeneration != record.SourceGeneration ||
		prior.Target.Proof.Catalog.Digest != record.SourceDigest) {
		return result, ErrReplicatedSchemaDDLConflict
	}
	if _, err := a.FinishReplicatedSchemaCapture(ctx, operation, expectedApplied); err != nil {
		return result, err
	}
	verified, err := a.PreflightReplicatedSchemaTarget(ctx, record.Shadow.Catalog, expectedApplied)
	if err != nil {
		return result, err
	}
	result, err = verified.DetachedTarget()
	resultErr = errors.Join(err, verified.Close())
	if resultErr != nil {
		return ReplicatedSchemaDDLTarget{}, resultErr
	}
	root, unlock, err = a.lockSchemaDDLShadow(ctx)
	if err != nil {
		return ReplicatedSchemaDDLTarget{}, err
	}
	defer unlock()
	current, found, err := readSchemaDDLShadowRecord(root)
	if err != nil || !found || current.SourceGeneration != record.SourceGeneration ||
		current.SourceDigest != record.SourceDigest || current.SQL != record.SQL ||
		current.Shadow.Cursor != record.Shadow.Cursor || !bytes.Equal(current.Shadow.Catalog, result.Catalog) {
		return ReplicatedSchemaDDLTarget{}, errors.Join(err, ErrReplicatedSchemaDDLConflict)
	}
	build := schemaDDLBuildRecord{Version: 1, Operation: operation, Applied: expectedApplied,
		SourceGeneration: record.SourceGeneration, SourceDigest: record.SourceDigest,
		SQL: record.SQL, Ready: true, Target: result}
	if prior, exists, readErr := readSchemaDDLBuildRecord(root); readErr != nil {
		return ReplicatedSchemaDDLTarget{}, readErr
	} else if exists {
		if prior.Operation == operation {
			if prior.Applied != expectedApplied || prior.SQL != record.SQL || !prior.Ready ||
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
			prior.Target.Proof.Catalog.SchemaGeneration != record.SourceGeneration ||
			prior.Target.Proof.Catalog.Digest != record.SourceDigest {
			return ReplicatedSchemaDDLTarget{}, ErrReplicatedSchemaDDLConflict
		}
	}
	if err := writeSchemaDDLBuildRecord(root, build); err != nil {
		return ReplicatedSchemaDDLTarget{}, err
	}
	return result, nil
}

func replaySchemaDDLShadowRelation(ctx context.Context, target *durable.Table, mutations []schemachange.Mutation, checkMeta *tableMeta, transform *schemaDDLTransform, maxDocBytes int) (resultErr error) {
	if len(mutations) > target.MaxBatchDocuments() {
		return durable.ErrBatchTooLarge
	}
	snapshot, err := target.Snapshot()
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, snapshot.Close()) }()
	pending := make([]schemachange.Mutation, 0, len(mutations))
	var value []byte
	renaming := transform != nil && transform.renameOldKey != "" && transform.renameNewKey != ""
	dropping := transform != nil && transform.dropKey != ""
	addingDefault := transform != nil && transform.addDefaultKey != ""
	converting := transform != nil && transform.typeConv != nil
	expiring := transform != nil && transform.expirePartitions
	nonInvertible := dropping || addingDefault || converting || expiring
	for _, mutation := range mutations {
		if err := ctx.Err(); err != nil {
			return err
		}
		if expiring && mutation.AfterPresent {
			expired, expErr := transform.shouldExpireDocument(mutation.After)
			if expErr != nil {
				return expErr
			}
			if expired {
				var found bool
				value, found, err = snapshot.AppendDocument(value[:0], mutation.Key)
				if err != nil {
					return err
				}
				if !found {
					continue
				}
				staged := mutation
				staged.AfterPresent = false
				staged.After = nil
				pending = append(pending, staged)
				continue
			}
		}
		after := mutation.After
		if mutation.AfterPresent {
			switch {
			case renaming:
				after, err = rewriteJSONDocumentRenameColumn(mutation.After, transform.renameOldKey, transform.renameNewKey, maxDocBytes)
			case dropping:
				after, err = RewriteJSONDocumentDropColumn(mutation.After, transform.dropKey, maxDocBytes)
			case addingDefault:
				after, err = RewriteJSONDocumentAddDefaultColumn(mutation.After, transform.addDefaultKey, transform.addDefaultVal, maxDocBytes)
			case converting:
				after, err = transform.typeConv.ConvertDocument(mutation.After, maxDocBytes)
			}
			if err != nil {
				return err
			}
		}
		var found bool
		value, found, err = snapshot.AppendDocument(value[:0], mutation.Key)
		if err != nil {
			return err
		}
		if found == mutation.AfterPresent && (!found || bytes.Equal(value, after)) {
			continue // durable effect from a partially completed prior attempt
		}
		if expiring {
			// A row whose prior version had ts < cutoff is intentionally absent
			// from the target shadow; replay deletes idempotently and admits
			// updates that move a row into the surviving [cutoff, +inf) range.
			if !mutation.AfterPresent && !found {
				continue
			}
		} else if nonInvertible {
			if found != mutation.BeforePresent {
				return ErrReplicatedSchemaDDLConflict
			}
		} else {
			beforeValue := value
			if renaming && found {
				reversed, revErr := rewriteJSONDocumentRenameColumn(value, transform.renameNewKey, transform.renameOldKey, maxDocBytes)
				if revErr != nil {
					return errors.Join(revErr, ErrReplicatedSchemaDDLConflict)
				}
				beforeValue = reversed
			}
			if !mutation.MatchesBefore(beforeValue, found) {
				return ErrReplicatedSchemaDDLConflict
			}
		}
		if mutation.AfterPresent && checkMeta != nil && len(checkMeta.Checks) != 0 {
			if err := checkMeta.validateRowChecks(after, false, ExprEnv{}); err != nil {
				return err
			}
		}
		staged := mutation
		staged.After = after
		pending = append(pending, staged)
	}
	if len(pending) == 0 {
		return nil
	}
	return target.Update(func(batch *durable.WriteBatch) error {
		for _, mutation := range pending {
			var err error
			if mutation.AfterPresent {
				err = batch.Put(mutation.Key, mutation.After)
			} else {
				err = batch.Delete(mutation.Key)
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
}
