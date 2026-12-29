package schemaddl

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/schemachange"
)

// SchemaCaptureMatchesRetiredLineage reports whether config matches lineage's
// committed transition command.
func SchemaCaptureMatchesRetiredLineage(config schemachange.CaptureConfig, lineage LineageView) bool {
	return SchemaCaptureMatchesTransition(config, lineage.Command)
}

// SchemaCaptureMatchesTransition reports whether config matches the decoded
// schema transition command.
func SchemaCaptureMatchesTransition(config schemachange.CaptureConfig, command []byte) bool {
	t, err := replicatedstate.OpenSchemaTransition(command)
	return err == nil && config.Operation == t.RequestDigest && config.SchemaGeneration == t.From.SchemaGeneration &&
		config.BindingDigest == replicatedstate.SplitCaptureBindingDigest(t.From) && config.ManifestDigest == t.FromManifest
}

// SchemaShadowMatchesRetiredLineage reports whether shadow is a ready build
// matching the selected drained lineage.
func SchemaShadowMatchesRetiredLineage(shadow ShadowRecord, lineage LineageView, casDigest func(source, target, request, authorization [32]byte) [32]byte) bool {
	t, err := replicatedstate.OpenSchemaTransition(lineage.Command)
	return err == nil && shadow.Ready && SchemaCaptureMatchesRetiredLineage(shadow.Capture, lineage) &&
		bytes.Equal(shadow.Shadow.Catalog, lineage.Catalog) && shadow.Shadow.Cursor.Publication.Applied == lineage.SourceApplied &&
		casDigest(shadow.SourceDigest, lineage.TargetDigest, t.RequestDigest, t.AuthorizationDigest) == t.CatalogCASDigest
}

// SchemaCaptureIsRetired reports whether config belongs to a selected, drained
// lineage, giving durable permission to ignore a partially reclaimed capture
// prefix on restart. An active or foreign capture still goes through full
// stream validation; no row absence is treated as authority.
func SchemaCaptureIsRetired(host CaptureHost, config schemachange.CaptureConfig) (bool, error) {
	lineage, selected, err := host.SelectedLineage(host.Path())
	if err != nil || !selected {
		return false, err
	}
	return SchemaCaptureMatchesRetiredLineage(config, lineage), nil
}

// ObserveReclaimedSchemaCapture reports completion only after both capture rows
// and the completed build journal are absent. Drained relation files alone do
// not prove that a partially reclaimed capture is finished.
func ObserveReclaimedSchemaCapture(host ShadowHost, ctx context.Context, command []byte) (bool, error) {
	errs := host.Errors()
	root, unlock, err := LockShadow(host, ctx)
	if err != nil {
		return false, err
	}
	defer unlock()
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return false, err
	}
	if _, err := host.SnapshotAuthorizationFence(); err != nil {
		return false, err
	}
	lineage, selected, err := host.SelectedLineage(host.Path())
	if err != nil || !selected || !bytes.Equal(command, lineage.Command) {
		return false, errors.Join(err, errs.Conflict)
	}
	_, found, err := ReadShadowRecord(host, root)
	if err != nil || found {
		return false, err
	}
	if collection := host.CaptureTable(); collection != nil && collection.Len() != 0 {
		return false, nil
	}
	if err := host.SyncDir(root, "."); err != nil {
		return false, err
	}
	return true, nil
}

// ReclaimSchemaCapture reclaims at most maxEntries retired capture rows, then
// removes the exact completed shadow journal. It requires selected, drained
// schema lineage, not just a prepared/activated target. Call repeatedly
// outside the cutover fence; each call releases the serving lock after one
// bounded durability batch. Interrupted cleanup resumes using the same lineage.
func ReclaimSchemaCapture(host ShadowHost, ctx context.Context, command []byte, maxEntries int) (bool, error) {
	errs := host.Errors()
	if maxEntries < 1 || maxEntries > 1024 {
		return false, errs.Conflict
	}
	root, unlock, err := LockShadow(host, ctx)
	if err != nil {
		return false, err
	}
	defer unlock()
	host.Lock()
	defer host.Unlock()
	if err := host.CheckLocked(); err != nil {
		return false, err
	}
	if err := host.AwaitWALBaseSettledLocked(ctx); err != nil {
		return false, err
	}
	if _, err := host.SnapshotAuthorizationFence(); err != nil {
		return false, err
	}
	lineage, selected, err := host.SelectedLineage(host.Path())
	if err != nil || !selected || !bytes.Equal(command, lineage.Command) {
		return false, errors.Join(err, errs.Conflict)
	}
	shadow, shadowFound, err := ReadShadowRecord(host, root)
	if err != nil {
		return false, err
	}
	if shadowFound && !SchemaShadowMatchesRetiredLineage(shadow, lineage, host.CatalogCASDigest) {
		return false, errs.Conflict
	}
	if collection := host.CaptureTable(); collection != nil && collection.Len() != 0 {
		target := replicatedstate.TransitionCaptureTarget{Name: replicatedstate.TransitionCaptureTableName, Table: collection}
		capture, found, err := schemachange.RestoreSourceCapture(target)
		if err != nil || !found || !SchemaCaptureMatchesRetiredLineage(capture.Configuration(), lineage) {
			return false, errors.Join(err, errs.Conflict)
		}
		if shadowFound && capture.Configuration() != shadow.Capture {
			return false, errs.Conflict
		}
		var key [8]byte
		header, found, err := collection.AppendRaw(nil, key[:])
		if err != nil || !found {
			return false, errors.Join(err, errs.Conflict)
		}
		done, err := host.ReclaimRetiredTransitionCapture(sha256.Sum256(header), capture.Configuration().SchemaGeneration, maxEntries)
		if err != nil || !done {
			return false, err
		}
	}
	host.SetSchemaCapture(nil)
	if shadowFound {
		if err := host.ShadowFault("reclaim-journal"); err != nil {
			return false, err
		}
		if err := root.Remove(ShadowFileName); err != nil && !os.IsNotExist(err) {
			return false, err
		}
		if err := host.ShadowFault("reclaim-journal-removed"); err != nil {
			return false, err
		}
	}
	// Also fence a retry that observes a previous unsynced removal as absent.
	if err := host.SyncDir(root, "."); err != nil {
		return false, err
	}
	return true, nil
}
