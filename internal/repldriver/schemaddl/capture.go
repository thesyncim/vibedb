package schemaddl

import (
	"context"
	"errors"
	"os"

	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/schemachange"
)

// RestoreSchemaCaptureLocked runs only during apply-claim construction, before
// serving or Raft replay can advance beyond an unfinished local build stream.
func RestoreSchemaCaptureLocked(host CaptureHost) error {
	root, err := os.OpenRoot(host.DataDir())
	if err != nil {
		return err
	}
	defer root.Close()
	if d, pending, err := host.ReadDiscard(root); err != nil {
		return err
	} else if pending {
		return host.FinishDiscardLocked(root, d)
	}
	captureTable := host.CaptureTable()
	if host.ActiveTransitionCapture() != nil || captureTable == nil || captureTable.Len() == 0 {
		return nil
	}
	target := replicatedstate.TransitionCaptureTarget{Name: replicatedstate.TransitionCaptureTableName, Table: captureTable}
	var key [8]byte
	raw, found, err := target.Table.AppendRaw(nil, key[:])
	if err != nil || !found {
		return errors.Join(err, schemachange.ErrCapture)
	}
	// Legacy split controllers also support a locally installed capture. They
	// recover it from their retained recipe, not from the schema grammar.
	if rangesplit.RecognizesSourceCaptureHeader(raw) {
		return nil
	}
	capture, found, err := schemachange.RestoreSourceCapture(target)
	if err != nil || !found {
		return errors.Join(err, schemachange.ErrCapture)
	}
	if cmd, recovering := host.SourceRecoveryCommand(); recovering {
		// OpenBundle has authenticated the committed schema entry and keeps
		// this source handle permanently fenced from serving. Its only job is
		// to finish catalog publication; attaching a capture would incorrectly
		// invoke normal admission on that deliberately fenced machine.
		if !SchemaCaptureMatchesTransition(capture.Configuration(), cmd) {
			return schemachange.ErrCapture
		}
		return nil
	}
	if retired, err := SchemaCaptureIsRetired(host, capture.Configuration()); retired || err != nil {
		return err
	}
	if err := host.BeginTransitionCapture(capture); err != nil {
		return err
	}
	descriptor, err := capture.Descriptor()
	if err != nil {
		return err
	}
	if !capture.CaptureStopped() {
		fence, err := host.SnapshotAuthorizationFence()
		if err != nil || descriptor.Config.ManifestDigest != fence.RelationManifestDigest {
			return errors.Join(err, schemachange.ErrCapture)
		}
	}
	host.SetSchemaCapture(capture)
	return nil
}

// BeginSchemaCapture installs a bounded, replica-local build stream.
// It changes no serving authority, source rows, session identity or frozen
// provisioning limit. Each replica may start at its own cut; the coordinator
// must reconcile every target to one common cut before schema activation.
func BeginSchemaCapture(host CaptureHost, ctx context.Context, operation, plan [32]byte, maxRecords, maxBytes uint64) (schemachange.CaptureDescriptor, error) {
	errs := host.Errors()
	if !host.Valid() || ctx == nil {
		return schemachange.CaptureDescriptor{}, errs.Closed
	}
	if err := ctx.Err(); err != nil {
		return schemachange.CaptureDescriptor{}, err
	}
	host.Lock()
	defer host.Unlock()
	if err := host.CheckLocked(); err != nil {
		return schemachange.CaptureDescriptor{}, err
	}
	if err := host.CheckActivationBaseLocked(); err != nil {
		return schemachange.CaptureDescriptor{}, err
	}
	if active := host.SchemaCapture(); active != nil {
		d, err := active.Descriptor()
		if err != nil || d.Config.Operation != operation || d.Config.PlanDigest != plan || d.Config.MaxRecords != maxRecords || d.Config.MaxBytes != maxBytes {
			return schemachange.CaptureDescriptor{}, errors.Join(err, errs.Conflict)
		}
		return d, nil
	}
	if host.ActiveTransitionCapture() != nil {
		return schemachange.CaptureDescriptor{}, errs.Conflict
	}
	captureTable, err := host.EnsureCaptureStorageLocked()
	if err != nil {
		return schemachange.CaptureDescriptor{}, err
	}
	if err := host.AttachTransitionCaptureTarget(replicatedstate.TransitionCaptureTarget{
		Name:  replicatedstate.TransitionCaptureTableName,
		Table: captureTable,
	}); err != nil {
		return schemachange.CaptureDescriptor{}, err
	}
	// A retired split capture's records drain through apply; a schema build
	// waits for none of them.
	if err := host.DrainRetiredCaptureBacklog(); err != nil {
		return schemachange.CaptureDescriptor{}, err
	}
	if captureTable.Len() != 0 {
		return schemachange.CaptureDescriptor{}, errs.Conflict
	}
	fence, err := host.SnapshotAuthorizationFence()
	if err != nil {
		return schemachange.CaptureDescriptor{}, err
	}
	config := schemachange.CaptureConfig{
		Operation:        operation,
		PlanDigest:       plan,
		BindingDigest:    replicatedstate.SplitCaptureBindingDigest(fence.Binding),
		ManifestDigest:   fence.RelationManifestDigest,
		SchemaGeneration: fence.Binding.SchemaGeneration,
		MaxRecords:       maxRecords,
		MaxBytes:         maxBytes,
	}
	capture, err := schemachange.NewSourceCapture(config, replicatedstate.TransitionCaptureTarget{
		Name:  replicatedstate.TransitionCaptureTableName,
		Table: captureTable,
	})
	if err != nil {
		return schemachange.CaptureDescriptor{}, err
	}
	if err := host.BeginTransitionCapture(capture); err != nil {
		return schemachange.CaptureDescriptor{}, err
	}
	host.SetSchemaCapture(capture)
	return capture.Descriptor()
}

// SchemaCaptureDescriptor returns the current descriptor for operation.
func SchemaCaptureDescriptor(host CaptureHost, operation [32]byte) (schemachange.CaptureDescriptor, error) {
	errs := host.Errors()
	if !host.Valid() {
		return schemachange.CaptureDescriptor{}, errs.Closed
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return schemachange.CaptureDescriptor{}, err
	}
	active := host.SchemaCapture()
	if active == nil {
		return schemachange.CaptureDescriptor{}, errs.Conflict
	}
	d, err := active.Descriptor()
	if err != nil || d.Config.Operation != operation {
		return schemachange.CaptureDescriptor{}, errors.Join(err, errs.Conflict)
	}
	return d, nil
}

// ReadSchemaCapture reads the next captured entry after cursor without holding
// the database or capture-publication lock across storage I/O.
func ReadSchemaCapture(host CaptureHost, ctx context.Context, operation [32]byte, cursor schemachange.Cursor, workspace *schemachange.CaptureWorkspace) (schemachange.Entry, bool, error) {
	errs := host.Errors()
	if !host.Valid() || ctx == nil {
		return schemachange.Entry{}, false, errs.Closed
	}
	if err := ctx.Err(); err != nil {
		return schemachange.Entry{}, false, err
	}
	host.RLock()
	err := host.CheckLocked()
	capture := host.SchemaCapture()
	host.RUnlock()
	if err != nil || capture == nil {
		return schemachange.Entry{}, false, errors.Join(err, errs.Conflict)
	}
	d, err := capture.Descriptor()
	if err != nil || d.Config.Operation != operation {
		return schemachange.Entry{}, false, errors.Join(err, errs.Conflict)
	}
	// No database or capture-publication lock is held across the storage read.
	return capture.Next(cursor, workspace)
}

// FinishSchemaCapture is historical/idempotent after a successful seal. Its
// returned cut is not proof that serving still equals that cut; schema
// prepare/activation must perform their own exact applied comparison.
func FinishSchemaCapture(host CaptureHost, ctx context.Context, operation [32]byte, expectedApplied uint64) (schemachange.CaptureDescriptor, error) {
	errs := host.Errors()
	if !host.Valid() || ctx == nil {
		return schemachange.CaptureDescriptor{}, errs.Closed
	}
	if err := ctx.Err(); err != nil {
		return schemachange.CaptureDescriptor{}, err
	}
	host.Lock()
	defer host.Unlock()
	if err := host.CheckLocked(); err != nil {
		return schemachange.CaptureDescriptor{}, err
	}
	active := host.SchemaCapture()
	if active == nil {
		return schemachange.CaptureDescriptor{}, errs.Conflict
	}
	d, err := active.Descriptor()
	if err != nil || d.Config.Operation != operation || d.Abort != schemachange.NotAborted || d.Head.Publication.Applied < expectedApplied {
		return schemachange.CaptureDescriptor{}, errors.Join(err, errs.Conflict)
	}
	if d.SealDigest != [32]byte{} {
		return d, nil
	}
	if err := host.FinishTransitionCapture(active, expectedApplied); err != nil {
		return schemachange.CaptureDescriptor{}, err
	}
	return active.Descriptor()
}
