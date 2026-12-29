//go:build !norepl

package driver

import (
	"context"

	"github.com/thesyncim/vibedb/internal/repldriver/schemaddl"
	"github.com/thesyncim/vibedb/internal/schemachange"
)

// restoreSchemaCaptureLocked runs only during apply-claim construction, before
// serving or Raft replay can advance beyond an unfinished local build stream.
func (a *ReplicatedApply) restoreSchemaCaptureLocked() error {
	return schemaddl.RestoreSchemaCaptureLocked(a.schemaDDLHost())
}

// BeginReplicatedSchemaCapture installs a bounded, replica-local build stream.
// It changes no serving authority, source rows, session identity or frozen
// provisioning limit. Each replica may start at its own cut; the coordinator
// must reconcile every target to one common cut before schema activation.
func (a *ReplicatedApply) BeginReplicatedSchemaCapture(ctx context.Context, operation, plan [32]byte, maxRecords, maxBytes uint64) (schemachange.CaptureDescriptor, error) {
	return schemaddl.BeginSchemaCapture(a.schemaDDLHost(), ctx, operation, plan, maxRecords, maxBytes)
}

func (a *ReplicatedApply) ReplicatedSchemaCaptureDescriptor(operation [32]byte) (schemachange.CaptureDescriptor, error) {
	return schemaddl.SchemaCaptureDescriptor(a.schemaDDLHost(), operation)
}

func (a *ReplicatedApply) ReadReplicatedSchemaCapture(ctx context.Context, operation [32]byte, cursor schemachange.Cursor, workspace *schemachange.CaptureWorkspace) (schemachange.Entry, bool, error) {
	return schemaddl.ReadSchemaCapture(a.schemaDDLHost(), ctx, operation, cursor, workspace)
}

// FinishReplicatedSchemaCapture is historical/idempotent after a successful
// seal. Its returned cut is not proof that serving still equals that cut;
// schema prepare/activation must perform their own exact applied comparison.
func (a *ReplicatedApply) FinishReplicatedSchemaCapture(ctx context.Context, operation [32]byte, expectedApplied uint64) (schemachange.CaptureDescriptor, error) {
	return schemaddl.FinishSchemaCapture(a.schemaDDLHost(), ctx, operation, expectedApplied)
}
