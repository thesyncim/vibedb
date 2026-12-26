package gatewayruntime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func (r *gatewaySchemaDDLRuntime) retainedOperation(ctx context.Context,
	descriptors []gateway.ReplicatedShardDescriptor, sql string, current [32]byte,
) ([32]byte, error) {
	entries, err := os.ReadDir(r.journal)
	if os.IsNotExist(err) {
		return current, nil
	}
	if err != nil {
		return [32]byte{}, err
	}
	const maxRetainedSchemaOperations = 4096
	if len(entries) > maxRetainedSchemaOperations {
		return [32]byte{}, gateway.ErrSchemaRolloutConflict
	}
	selected := current
	for _, entry := range entries {
		if !entry.IsDir() || len(entry.Name()) != sha256.Size*2 {
			continue
		}
		raw, decodeErr := hex.DecodeString(entry.Name())
		if decodeErr != nil || len(raw) != sha256.Size {
			continue
		}
		var candidate [32]byte
		copy(candidate[:], raw)
		if candidate == ([32]byte{}) || candidate == current {
			continue
		}
		if r.authority != nil {
			if record, readErr := r.authority.ReadOperation(ctx, candidate); readErr == nil &&
				record.Kind == gateway.ReplicatedOperationSchema &&
				(record.State == gateway.ReplicatedOperationComplete ||
					record.State == gateway.ReplicatedOperationCancelled) {
				continue
			}
		}
		retainedSQL, recoveryErr := r.recoverySQL(ctx, descriptors, candidate)
		if recoveryErr != nil || retainedSQL != sql {
			continue
		}
		if selected != current && selected != candidate {
			return [32]byte{}, gateway.ErrSchemaRolloutConflict
		}
		selected = candidate
	}
	return selected, nil
}

func (r *gatewaySchemaDDLRuntime) Recover(ctx context.Context) error {
	if r == nil || ctx == nil {
		return gateway.ErrSchemaRollout
	}
	ctx, err := serviceauthz.WithAuthority(ctx, r.principal)
	if err != nil {
		return err
	}
	drainErr := r.releaseOrphanedDrains(ctx)
	if drainErr != nil {
		drainErr = fmt.Errorf("release orphaned schema drains: %w", drainErr)
	}
	_, settleErr := r.recoverPendingSchemaOperationsLocked(ctx, [32]byte{}, false)
	return errors.Join(drainErr, settleErr, r.recoverRetainedTableDrop(ctx))
}

func (r *gatewaySchemaDDLRuntime) recoverPendingSchemaOperationsLocked(
	ctx context.Context, skipOperation [32]byte, exclusive bool,
) (bool, error) {
	if r == nil || r.authority == nil {
		return false, gateway.ErrSchemaRollout
	}
	operations, err := r.authority.ReadOperationIDs(ctx)
	if err != nil {
		return false, fmt.Errorf("read schema recovery directory: %w", err)
	}
	settled := false
	var failed error
	for _, operation := range operations {
		if operation == skipOperation {
			continue
		}
		record, readErr := r.authority.ReadOperation(ctx, operation)
		if readErr != nil {
			return settled, fmt.Errorf("read schema recovery operation %x: %w", operation, readErr)
		}
		if record.Kind != gateway.ReplicatedOperationSchema ||
			(record.State != gateway.ReplicatedOperationPlanned &&
				record.State != gateway.ReplicatedOperationRunning) {
			continue
		}
		// A live publisher may own this record. Wait for it, then rescan.
		if !exclusive {
			lane, err := r.jobs.enter(ctx, "")
			if err != nil {
				return false, err
			}
			defer lane.leave()
			return r.recoverPendingSchemaOperationsLocked(ctx, skipOperation, true)
		}
		settleErr := r.settleSchemaOperationLocked(ctx, operation)
		if settleErr != nil && record.State == gateway.ReplicatedOperationPlanned && ctx.Err() == nil {
			// No replica has acted on it yet, so it can be undone, and then it
			// blocks nobody. Past that point it can only be finished.
			if undoErr := r.undoPlannedOperationLocked(ctx, operation); undoErr != nil {
				settleErr = errors.Join(settleErr, undoErr)
			} else {
				if r.logf != nil {
					r.logf("gateway: undid schema change %x: %v", operation, settleErr)
				}
				settleErr = nil
			}
		}
		if settleErr != nil {
			failed = errors.Join(failed, settleErr)
			continue
		}
		settled = true
	}
	return settled, failed
}

// undoPlannedOperationLocked cancels an operation that never reached Running
// and releases the traffic gates it holds.
func (r *gatewaySchemaDDLRuntime) undoPlannedOperationLocked(ctx context.Context, operation [32]byte) error {
	if _, err := r.authority.AbortSchemaRollout(ctx, operation); err != nil {
		return fmt.Errorf("undo schema operation %x: %w", operation, err)
	}
	current, err := r.authority.Read(ctx)
	if err != nil {
		return err
	}
	for _, descriptor := range current.ReplicatedShardDescriptors() {
		if descriptor.Distribution != gateway.ReplicatedCatalogDistribution && len(descriptor.RequestLedgerRanges) == 0 {
			err = errors.Join(err, r.releaseAbandonedDrain(ctx, operation, descriptor.Group))
		}
	}
	return err
}

// settleSchemaOperationLocked replays one open operation to its end.
func (r *gatewaySchemaDDLRuntime) settleSchemaOperationLocked(ctx context.Context, operation [32]byte) error {
	current, readErr := r.authority.Read(ctx)
	if readErr != nil {
		return fmt.Errorf("read schema recovery catalog: %w", readErr)
	}
	sql, findErr := r.recoverySQL(ctx, current.ReplicatedShardDescriptors(), operation)
	if findErr != nil {
		return fmt.Errorf("recover schema operation %x: %w", operation, findErr)
	}
	table, resolveErr := gateway.ResolveReplicatedSchemaDDLTable(current, sql)
	derived, operationErr := gatewaySchemaDDLOperation(current, table, sql)
	_, legacyJournalErr := os.Stat(filepath.Join(r.journal, hex.EncodeToString(operation[:])))
	legacyBound := legacyJournalErr == nil
	if resolveErr != nil || operationErr != nil || table == "" || derived != operation && !legacyBound {
		return fmt.Errorf("recover schema operation %x SQL binding: %w",
			operation, errors.Join(resolveErr, operationErr, legacyJournalErr, gateway.ErrSchemaRolloutConflict))
	}
	formattedSQL, uniqueIndexName, formatErr := gateway.FormatReplicatedSchemaDDLSQL(current, table, sql)
	if formatErr != nil {
		return fmt.Errorf("format recovered schema operation %x: %w", operation, formatErr)
	}
	noOp, executeErr := r.executeSchemaRolloutLocked(ctx, formattedSQL, true)
	if executeErr != nil {
		return fmt.Errorf("resume schema operation %x: %w", operation, executeErr)
	}
	if !noOp && uniqueIndexName != "" {
		if completeErr := r.completeOnlineUniqueIndexLocked(ctx, table, uniqueIndexName, true); completeErr != nil {
			return fmt.Errorf("complete recovered unique index operation %x: %w", operation, completeErr)
		}
	}
	return nil
}

// settleOpenSchemaChanges finishes the open operations but skipOperation, for
// a statement that can't go on before. A change can wait for a leader or a
// node, so the statement tries again on each event that can unblock it, until
// its own time ends, as it would wait for a lock.
func (r *gatewaySchemaDDLRuntime) settleOpenSchemaChanges(
	ctx context.Context, skipOperation [32]byte, exclusive bool,
) (bool, error) {
	settled := false
	for {
		// Taken before the attempt, so that no event during it is missed.
		var event <-chan struct{}
		if r.recovery != nil {
			event = r.recovery.nextEvent()
		}
		some, err := r.recoverPendingSchemaOperationsLocked(ctx, skipOperation, exclusive)
		settled = settled || some
		if err == nil {
			return settled, nil
		}
		// The recovery watches for the events, and goes on after this
		// statement gave up.
		r.recovery.request()
		select {
		case <-ctx.Done():
			return settled, schemaWaitEnded(ctx, err)
		case <-event:
		}
	}
}

// schemaWaitEnded classifies a wait for another schema change as PostgreSQL
// does for a lock: 55P03 when its time ran out, else the cancellation.
func schemaWaitEnded(ctx context.Context, last error) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return &schemaLockTimeout{last: last}
	}
	return fmt.Errorf("waiting for an unfinished schema change: %w", errors.Join(context.Cause(ctx), last))
}

type schemaLockTimeout struct{ last error }

func (e *schemaLockTimeout) Error() string {
	return "canceling statement due to lock timeout: an earlier schema change has not finished: " + e.last.Error()
}
func (e *schemaLockTimeout) SQLState() string { return "55P03" }
func (e *schemaLockTimeout) Unwrap() error    { return sqldriver.ErrLockNotAvailable }

// enterPublication takes the lane of the single catalog head for a change that
// isn't a schema rollout. An open rollout is bound to the head it started
// from, so it is finished first.
func (r *gatewaySchemaDDLRuntime) enterPublication(ctx context.Context) (*schemaJob, error) {
	lane, err := r.jobs.enter(ctx, "")
	if err != nil {
		return nil, err
	}
	if r.authority == nil {
		return lane, nil
	}
	principal, err := serviceauthz.WithAuthority(ctx, r.principal)
	if err == nil {
		_, err = r.settleOpenSchemaChanges(principal, [32]byte{}, true)
	}
	if err != nil {
		lane.leave()
		return nil, err
	}
	return lane, nil
}

func (r *gatewaySchemaDDLRuntime) recoverRetainedTableDrop(ctx context.Context) error {
	entries, exists, err := r.readRetainedSchemaOperationEntries()
	if err != nil || !exists {
		return err
	}
	retained := bytemap.NewSet(len(entries))
	for _, entry := range entries {
		if entry.IsDir() && len(entry.Name()) == sha256.Size*2 {
			retained.AddString(entry.Name())
		}
	}
	// No statement can start or finish a drop while this looks.
	lane, err := r.jobs.enter(ctx, "")
	if err != nil {
		return err
	}
	defer lane.leave()
	current, err := r.authority.Read(ctx)
	if err != nil {
		return err
	}
	if table, _, pending := current.PendingProvisionedTableRetirement(); pending {
		if r.refresh == nil {
			return fmt.Errorf("%w: refresh live control directory after pending table retirement %q is unavailable", gateway.ErrSchemaRollout, table)
		}
		if err := r.refresh(ctx); err != nil {
			return fmt.Errorf("refresh live control directory after pending table retirement: %w", err)
		}
		return nil
	}
	var opHex [sha256.Size * 2]byte
	for _, profile := range current.ReplicatedTableProfiles() {
		operation, operationErr := gatewayTableDropOperation(current, profile.Table)
		if operationErr != nil {
			return operationErr
		}
		hex.Encode(opHex[:], operation[:])
		if !retained.Has(opHex[:]) {
			continue
		}
		placement, found := current.Placement(profile.Table)
		if !found {
			continue
		}
		fenced := false
		for _, descriptor := range current.ReplicatedShardDescriptors() {
			if descriptor.Distribution != placement.Distribution {
				continue
			}
			var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
			route, ok := current.ResolveReplicatedRoute(descriptor.Distribution, descriptor.Shard, replicas[:0])
			if !ok {
				return gateway.ErrReplicatedRoute
			}
			observed, readErr := r.readRouteGate(ctx, route, 1)
			if readErr != nil {
				return readErr
			}
			identity, binding := gatewaySchemaDDLGateIdentity(operation, route.Group)
			drain := observed.Status.Drain
			if (drain.State == routegate.DrainPending || drain.State == routegate.DrainActive) &&
				drain.Identity == identity && drain.Binding == binding {
				fenced = true
			}
		}
		if !fenced {
			continue
		}
		if dropErr := r.dropTable(ctx, profile.Table, false); dropErr != nil {
			return fmt.Errorf("resume table retirement %q: %w", profile.Table, dropErr)
		}
		return nil
	}
	return nil
}

func (r *gatewaySchemaDDLRuntime) recoverySQL(ctx context.Context,
	descriptors []gateway.ReplicatedShardDescriptor, operation [32]byte,
) (string, error) {
	if r == nil || r.resumer == nil || len(descriptors) == 0 || operation == ([32]byte{}) {
		return "", gateway.ErrSchemaRollout
	}
	var retained string
	for _, descriptor := range descriptors {
		if descriptor.Distribution == gateway.ReplicatedCatalogDistribution ||
			len(descriptor.RequestLedgerRanges) != 0 {
			continue
		}
		for _, replica := range descriptor.Replicas {
			request, sql, target, _, err := r.resumer.ResumeBuild(ctx, replica.Node, operation, descriptor.Group)
			if errors.Is(err, schemainstall.ErrMissing) {
				continue
			}
			if err != nil {
				return "", err
			}
			sourceMatch := request.FromSchemaGeneration == descriptor.Command.SchemaGeneration &&
				request.FromRelationManifestDigest == descriptor.Command.RelationManifestDigest
			targetMatch := !target.NoOp && request.FromSchemaGeneration+1 == descriptor.Command.SchemaGeneration &&
				target.Proof.Catalog.SchemaGeneration == descriptor.Command.SchemaGeneration &&
				target.Proof.Catalog.RelationManifestDigest == descriptor.Command.RelationManifestDigest
			if sql == "" || request.Operation != operation || request.Group != descriptor.Group ||
				request.AllocationGeneration != descriptor.AllocationGeneration || !sourceMatch && !targetMatch ||
				retained != "" && retained != sql {
				return "", fmt.Errorf("%w: retained member %d binding sql=%t operation=%t group=%t allocation=%t generation=%t(%d/%d) manifest=%t(%x/%x) consistent-sql=%t",
					gateway.ErrSchemaRolloutConflict, replica.Member, sql != "", request.Operation == operation,
					request.Group == descriptor.Group, request.AllocationGeneration == descriptor.AllocationGeneration,
					sourceMatch || targetMatch,
					request.FromSchemaGeneration, descriptor.Command.SchemaGeneration,
					request.FromRelationManifestDigest == descriptor.Command.RelationManifestDigest,
					request.FromRelationManifestDigest, descriptor.Command.RelationManifestDigest,
					retained == "" || retained == sql)
			}
			retained = sql
		}
	}
	if retained == "" {
		return "", errors.Join(schemainstall.ErrMissing, gateway.ErrSchemaRolloutConflict)
	}
	return retained, nil
}

func (r *gatewaySchemaDDLRuntime) resumeSchemaJob(ctx context.Context, rec dbjob.Record) error {
	snap, err := r.authority.Read(ctx)
	if err != nil {
		return err
	}
	table, err := gateway.ResolveReplicatedSchemaDDLTable(snap, rec.Plan)
	if err != nil || table == "" {
		return gateway.ErrSchemaRolloutConflict
	}
	operation, err := gatewaySchemaDDLOperation(snap, table, rec.Plan)
	if err != nil || rec.Checkpoint != hex.EncodeToString(operation[:])+table {
		return gateway.ErrSchemaRolloutConflict
	}
	return r.Execute(ctx, rec.Plan)
}
