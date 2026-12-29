package schemaddl

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/schemachange"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/bytemap"
)

// ReplaySchemaDDLShadow applies at most maxEntries (1..1024) captured
// publications, never chasing beyond the head observed at entry.
func ReplaySchemaDDLShadow(host ShadowHost, ctx context.Context, operation [32]byte, maxEntries int) (Shadow, error) {
	return ReplaySchemaDDLShadowThrough(host, ctx, operation, maxEntries, ^uint64(0))
}

// ReplaySchemaDDLShadowThrough applies at most maxEntries captured publications
// up to through without holding source serving locks during target I/O.
func ReplaySchemaDDLShadowThrough(host ShadowHost, ctx context.Context, operation [32]byte, maxEntries int, through uint64) (result Shadow, resultErr error) {
	errs := host.Errors()
	if operation == [32]byte{} || maxEntries < 1 || maxEntries > 1024 {
		return result, errs.Conflict
	}
	root, unlock, err := LockShadow(host, ctx)
	if err != nil {
		return result, err
	}
	defer unlock()
	record, found, err := ReadShadowRecord(host, root)
	if err != nil || !found || !record.Ready || record.Shadow.Operation != operation {
		return result, errors.Join(err, errs.Conflict)
	}
	source, generation, err := host.ShadowSource()
	if err != nil || generation != record.SourceGeneration || sha256.Sum256(source) != record.SourceDigest {
		return result, errors.Join(err, errs.Conflict)
	}
	d, err := SchemaCaptureDescriptor(host, operation)
	if err != nil || d.Config != record.Capture || d.Abort != schemachange.NotAborted ||
		record.Shadow.Cursor.Publication.Applied > d.Head.Publication.Applied ||
		record.Shadow.Cursor.Publication.Applied == d.Head.Publication.Applied && record.Shadow.Cursor != d.Head {
		return result, errors.Join(err, errs.Conflict)
	}
	plan, err := host.OpenReplayPlan(source, record.Shadow.Catalog, record.SQL, host.DataDir())
	if err != nil {
		return result, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, plan.Close())
	}()
	targetRoot, err := os.OpenRoot(filepath.Join(host.DataDir(), TargetsDirectory))
	if err != nil {
		return result, err
	}
	defer targetRoot.Close()

	sourceRels := plan.SourceRelations()
	targetRels := plan.TargetRelations()
	sourceToTarget := make(map[replication.RelationID]replication.RelationID, len(sourceRels))
	var targetByTable bytemap.Table[replication.RelationID]
	targetByTable.Reserve(len(targetRels))
	for _, rel := range targetRels {
		targetByTable.PutString(rel.Table, rel.ID)
	}
	for ordinal, rel := range sourceRels {
		if ordinal == 0 && len(targetRels) > 0 {
			// Ordinal 0 is always the base user table, even across ALTER TABLE RENAME TO.
			sourceToTarget[rel.ID] = targetRels[0].ID
			continue
		}
		if targetID, ok := targetByTable.GetString(rel.Table); ok {
			sourceToTarget[rel.ID] = targetID
		}
	}

	var workspace schemachange.CaptureWorkspace
	for n := 0; n < maxEntries && record.Shadow.Cursor.Publication.Applied < min(through, d.Head.Publication.Applied); n++ {
		entry, found, err := ReadSchemaCapture(host, ctx, operation, record.Shadow.Cursor, &workspace)
		if err != nil || !found || entry.Abort != schemachange.NotAborted {
			return result, errors.Join(err, errs.Conflict)
		}
		if !record.Truncate {
			for first := 0; first < len(entry.Mutations); {
				end := first + 1
				for end < len(entry.Mutations) && entry.Mutations[end].Relation == entry.Mutations[first].Relation {
					end++
				}
				targetRelID, surviving := sourceToTarget[entry.Mutations[first].Relation]
				if !surviving {
					first = end
					continue
				}
				c, maxDocBytes, hasChecks, err := plan.OpenTarget(targetRoot, targetRelID)
				if err == nil {
					var transform ReplayPlan
					if targetRelID == 1 {
						transform = plan
					}
					var validateCheck func([]byte) error
					if targetRelID == 1 && hasChecks {
						id := targetRelID
						validateCheck = func(doc []byte) error {
							return plan.ValidateRowChecks(id, doc)
						}
					}
					err = ReplayShadowRelation(ctx, c, entry.Mutations[first:end], validateCheck, transform, maxDocBytes, errs.Conflict)
				}
				if err != nil {
					return result, err
				}
				if err := host.ShadowFault("replay-relation"); err != nil {
					return result, err
				}
				first = end
			}
		}
		latest, err := SchemaCaptureDescriptor(host, operation)
		if err != nil || latest.Config != record.Capture || latest.Abort != schemachange.NotAborted {
			return result, errors.Join(err, errs.Conflict)
		}
		record.Shadow.Cursor = schemachange.Cursor{Publication: entry.After, Digest: entry.Digest}
		if err := host.ShadowFault("replay-cursor"); err != nil {
			return result, err
		}
		if err := WriteShadowRecord(host, root, record); err != nil {
			return result, err
		}
	}
	return record.Shadow, nil
}

// FinalizeSchemaDDLShadow catches an online target up to the exact externally
// fenced source cut, seals capture, audits the target and publishes the
// ordinary detached build receipt used by schema installation. Row work
// happened before the fence; this path is bounded by retained capture entries,
// catalog size and relation count. The caller must hold the distributed write
// fence from expectedApplied selection through return.
func FinalizeSchemaDDLShadow(
	host ShadowHost,
	ctx context.Context,
	operation [32]byte,
	expectedApplied uint64,
) (any, bool, error) {
	errs := host.Errors()
	if !host.Valid() || ctx == nil || operation == ([32]byte{}) || expectedApplied == 0 {
		return nil, false, errs.Conflict
	}
	for {
		shadow, err := ReplaySchemaDDLShadowThrough(host, ctx, operation, 1024, expectedApplied)
		if err != nil {
			return nil, false, err
		}
		if shadow.NoOp {
			return nil, true, nil
		}
		if shadow.Cursor.Publication.Applied > expectedApplied {
			return nil, false, errs.TxConflict
		}
		if shadow.Cursor.Publication.Applied == expectedApplied {
			break
		}
	}
	root, unlock, err := LockShadow(host, ctx)
	if err != nil {
		return nil, false, err
	}
	record, found, err := ReadShadowRecord(host, root)
	priorErr := host.CheckPriorBuildForFinalize(root, operation, record.SourceGeneration, record.SourceDigest)
	unlock()
	if err != nil || priorErr != nil || !found || !record.Ready || record.Shadow.Operation != operation ||
		record.Shadow.Cursor.Publication.Applied != expectedApplied {
		return nil, false, errors.Join(err, priorErr, errs.Conflict)
	}
	if _, err := FinishSchemaCapture(host, ctx, operation, expectedApplied); err != nil {
		return nil, false, err
	}
	detached, catalogBytes, err := host.PreflightAndDetach(ctx, record.Shadow.Catalog, expectedApplied)
	if err != nil {
		return nil, false, err
	}
	root, unlock, err = LockShadow(host, ctx)
	if err != nil {
		return nil, false, err
	}
	defer unlock()
	current, found, err := ReadShadowRecord(host, root)
	if err != nil || !found || current.SourceGeneration != record.SourceGeneration ||
		current.SourceDigest != record.SourceDigest || current.SQL != record.SQL ||
		current.Shadow.Cursor != record.Shadow.Cursor || !bytes.Equal(current.Shadow.Catalog, catalogBytes) {
		return nil, false, errors.Join(err, errs.Conflict)
	}
	committed, err := host.CommitFinalizedBuild(root, operation, expectedApplied, record.SourceGeneration, record.SourceDigest, record.SQL, detached)
	if err != nil {
		return nil, false, err
	}
	return committed, false, nil
}

// ReplayShadowRelation applies a single relation's captured mutation slice with
// idempotent after-value comparison and strict before-witness checks.
func ReplayShadowRelation(
	ctx context.Context,
	target *durable.Table,
	mutations []schemachange.Mutation,
	validateCheck func([]byte) error,
	transform ReplayPlan,
	maxDocBytes int,
	conflictErr error,
) (resultErr error) {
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
	renaming := transform != nil && transform.IsRenaming()
	nonInvertible := transform != nil && transform.IsNonInvertible()
	expiring := transform != nil && transform.IsExpiring()
	for _, mutation := range mutations {
		if err := ctx.Err(); err != nil {
			return err
		}
		if expiring && mutation.AfterPresent {
			expired, expErr := transform.ShouldExpire(mutation.After)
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
		if mutation.AfterPresent && transform != nil {
			after, err = transform.TransformAfter(mutation.After, maxDocBytes)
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
				return conflictErr
			}
		} else {
			beforeValue := value
			if renaming && found {
				reversed, revErr := transform.ReverseRename(value, maxDocBytes)
				if revErr != nil {
					return errors.Join(revErr, conflictErr)
				}
				beforeValue = reversed
			}
			if !mutation.MatchesBefore(beforeValue, found) {
				return conflictErr
			}
		}
		if mutation.AfterPresent && validateCheck != nil {
			if err := validateCheck(after); err != nil {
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
