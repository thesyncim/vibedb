package splitcontroller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/gateway"
)

var ErrReplicatedExecution = errors.New("splitcontroller: replicated operation record conflicts with plan")

// ReplicatedOperationJournal is the narrow catalog-Raft capability consumed by
// the split controller. The shipped implementation is
// gateway.ReplicatedCatalogAuthority; no controller-local journal or second
// consensus mechanism is permitted at this boundary.
type ReplicatedOperationJournal interface {
	ReadOperation(context.Context, [32]byte) (gateway.ReplicatedOperationRecord, error)
	SubmitOperation(context.Context, gateway.ReplicatedOperationRecord) error
	PublishOperation(context.Context, uint64, gateway.ReplicatedOperationRecord) error
	DeleteOperation(context.Context, [32]byte, uint64) error
	RetryPending(context.Context) error
}

// ReplicatedActionExecutor executes one idempotent reconciliation action. The
// stable split OperationID and fixed action tuple are its complete retry key.
type ReplicatedActionExecutor func(context.Context, OperationID, Action) error

// AdmitReplicatedPlan publishes the immutable split intent into catalog RF3
// without guessing its first data-plane action. The source that owns the
// range binds Cursor and Proof from one coherent observation before execution.
// Repeating admission for the same exact plan is idempotent; any conflicting
// record for the operation identity fails closed.
func AdmitReplicatedPlan(
	ctx context.Context,
	journal ReplicatedOperationJournal,
	catalog *gateway.Snapshot,
	plan *Plan,
) (gateway.ReplicatedOperationRecord, error) {
	if ctx == nil || journal == nil || catalog == nil || plan == nil ||
		catalog.Generation() != plan.current {
		return gateway.ReplicatedOperationRecord{}, ErrReplicatedExecution
	}
	intent, err := AppendPlanIntent(nil, catalog, plan)
	if err != nil {
		return gateway.ReplicatedOperationRecord{}, errors.Join(ErrReplicatedExecution, err)
	}
	record := gateway.ReplicatedOperationRecord{
		ID: [32]byte(plan.OperationID()), Kind: gateway.ReplicatedOperationSplit,
		State: gateway.ReplicatedOperationPlanned, Revision: 1,
		CatalogGeneration: catalog.Generation(), IntentDigest: sha256.Sum256(intent),
		Intent: intent,
	}
	record.Cursor = preparationCursor(preparationPending)
	record.Proof = preparationProof(record.ID, record.IntentDigest, preparationPending)
	if !record.Valid() {
		return gateway.ReplicatedOperationRecord{}, ErrReplicatedExecution
	}
	existing, readErr := journal.ReadOperation(ctx, record.ID)
	switch {
	case errors.Is(readErr, gateway.ErrReplicatedOperationMissing):
		if err := settleReplicatedOperationSubmit(ctx, journal, record); err != nil {
			return gateway.ReplicatedOperationRecord{}, err
		}
		return record, nil
	case readErr != nil:
		return gateway.ReplicatedOperationRecord{}, readErr
	case existing.ID == record.ID && existing.Kind == record.Kind &&
		existing.Revision >= record.Revision &&
		existing.CatalogGeneration >= record.CatalogGeneration &&
		existing.CatalogGeneration <= record.CatalogGeneration+1 &&
		existing.IntentDigest == record.IntentDigest && bytes.Equal(existing.Intent, record.Intent) &&
		existing.State >= gateway.ReplicatedOperationPlanned &&
		existing.State <= gateway.ReplicatedOperationComplete:
		return existing, nil
	default:
		return gateway.ReplicatedOperationRecord{}, ErrReplicatedExecution
	}
}

// ReplicatedActionRoute resolves every destination of a decided action
// before anything is written. A nil route means the action has none.
type ReplicatedActionRoute func(context.Context, Action) error

// ExecuteReplicatedStep decides one step with Resume before writing anything,
// then records the decided action in the catalog RF3 row before invoking it.
// A row that retains an outcome-unknown wave replays that wave instead. A
// barrier, including an action whose destinations do not route, writes no
// action and no wave: it records only a changed barrier reason.
func ExecuteReplicatedStep(
	ctx context.Context,
	journal ReplicatedOperationJournal,
	plan *Plan,
	view SourceView,
	route ReplicatedActionRoute,
	execute ReplicatedActionExecutor,
) (Decision, error) {
	observed := view.Observed
	if ctx == nil || journal == nil || plan == nil || execute == nil || observed.Catalog == nil {
		return Decision{}, ErrReplicatedExecution
	}
	id := [32]byte(plan.OperationID())
	intent, err := AppendPlanIntent(nil, observed.Catalog, plan)
	if err != nil {
		return Decision{}, errors.Join(ErrReplicatedExecution, err)
	}
	intentDigest := sha256.Sum256(intent)
	record, readErr := journal.ReadOperation(ctx, id)
	present := true
	switch {
	case errors.Is(readErr, gateway.ErrReplicatedOperationMissing):
		present, record = false, gateway.ReplicatedOperationRecord{}
	case readErr != nil:
		return Decision{}, readErr
	case record.ID != id || record.Kind != gateway.ReplicatedOperationSplit ||
		record.IntentDigest != intentDigest || !bytes.Equal(record.Intent, intent) ||
		record.CatalogGeneration > observed.Catalog.Generation() ||
		record.State < gateway.ReplicatedOperationPlanned ||
		record.State > gateway.ReplicatedOperationComplete:
		return Decision{}, ErrReplicatedExecution
	case len(record.Execution) != 0 && !record.ExecutionSettled:
		prior, err := pendingRemoteAction(record)
		if err != nil {
			return Decision{}, err
		}
		return Decision{Action: prior, Phase: SplitRowPhase(record)}, execute(ctx, plan.OperationID(), prior)
	}
	decision, err := Resume(plan, record, view)
	if err != nil {
		return Decision{}, err
	}
	if !decision.Waiting() && route != nil {
		if routeErr := route(ctx, decision.Action); routeErr != nil {
			if cause := context.Cause(ctx); cause != nil {
				return Decision{}, errors.Join(routeErr, cause)
			}
			decision = Decision{
				Phase: SplitRowPhase(record), Barrier: BarrierActionUnroutable,
				Cause: fmt.Errorf("action %d child %d: %w", decision.Action.Kind, decision.Action.Child, routeErr),
			}
		}
	}
	if decision.Waiting() {
		if present {
			return decision, recordSplitBarrier(ctx, journal, record, decision.Barrier)
		}
		return decision, nil
	}
	action := decision.Action
	var owner uint64
	if present && record.Cursor[0] != 0 {
		owner = record.Cursor[gateway.SplitCursorOwner]
	}
	if owner == 0 && decision.Phase >= PhaseArtifacts {
		// The member whose capture the first artifact action reads owns
		// every later source action and every later source observation.
		owner = view.Member
	}
	wantCursor := operationCursor(action, decision.Phase, owner)
	wantProof := operationProof(id, wantCursor)
	switch {
	case !present:
		if action.Kind == ActionComplete {
			return decision, nil
		}
		record = gateway.ReplicatedOperationRecord{
			ID: id, Kind: gateway.ReplicatedOperationSplit,
			State: gateway.ReplicatedOperationPlanned, Revision: 1,
			CatalogGeneration: observed.Catalog.Generation(), Cursor: wantCursor,
			Proof: wantProof, IntentDigest: intentDigest, Intent: intent,
		}
		if err := settleReplicatedOperationSubmit(ctx, journal, record); err != nil {
			return Decision{}, err
		}
	case record.Cursor != wantCursor || record.Proof != wantProof:
		unbound := record.Cursor == preparationCursor(preparationPending) && record.Proof == preparationProof(id, intentDigest, preparationPending)
		if record.State != gateway.ReplicatedOperationRunning &&
			!(record.State == gateway.ReplicatedOperationPlanned && unbound) {
			return Decision{}, ErrReplicatedExecution
		}
		next := record
		next.State = gateway.ReplicatedOperationPlanned
		next.Revision++
		next.CatalogGeneration = observed.Catalog.Generation()
		next.Cursor, next.Proof = wantCursor, wantProof
		if cursorWithoutBarrier(record.Cursor) != wantCursor || record.Proof != wantProof {
			next.Execution, next.ExecutionRevision, next.ExecutionSettled = nil, 0, false
		} else {
			// Only the barrier reason is cleared: the settled wave still names
			// this action.
			next.State = record.State
		}
		if err := settleReplicatedOperationPublish(ctx, journal, record.Revision, next); err != nil {
			return Decision{}, err
		}
		record = next
	}
	if action.Kind == ActionComplete {
		if record.State != gateway.ReplicatedOperationComplete {
			next := record
			next.State = gateway.ReplicatedOperationComplete
			next.Execution, next.ExecutionRevision, next.ExecutionSettled = nil, 0, false
			next.Revision++
			if err := settleReplicatedOperationPublish(ctx, journal, record.Revision, next); err != nil {
				return Decision{}, err
			}
			record = next
		}
		execErr := execute(ctx, plan.OperationID(), action)
		// Complete is already certified in the catalog. Retirement RPCs may
		// race a stale fence; failing closed here leaves the operation in the
		// directory forever. Collect regardless, and only surface execute
		// errors when the delete itself cannot settle.
		if err := settleReplicatedOperationDelete(ctx, journal, record); err != nil {
			return Decision{}, errors.Join(execErr, err)
		}
		return decision, nil
	}
	if record.State == gateway.ReplicatedOperationComplete ||
		record.State == gateway.ReplicatedOperationCancelled {
		return Decision{}, ErrReplicatedExecution
	}
	if record.State == gateway.ReplicatedOperationPlanned {
		next := record
		next.State = gateway.ReplicatedOperationRunning
		next.Revision++
		if err := settleReplicatedOperationPublish(ctx, journal, record.Revision, next); err != nil {
			return Decision{}, err
		}
	}
	return decision, execute(ctx, plan.OperationID(), action)
}

// recordSplitBarrier writes reason into the barrier slot of a split row
// whose cursor names an action, and nothing else. A preparation cursor and a
// terminal row carry no barrier reason.
func recordSplitBarrier(
	ctx context.Context, journal ReplicatedOperationJournal,
	record gateway.ReplicatedOperationRecord, reason BarrierReason,
) error {
	if record.Cursor[0] == 0 || record.Cursor[gateway.SplitCursorBarrier] == uint64(reason) ||
		(record.State != gateway.ReplicatedOperationPlanned && record.State != gateway.ReplicatedOperationRunning) {
		return nil
	}
	next := record
	next.Revision++
	next.Cursor[gateway.SplitCursorBarrier] = uint64(reason)
	return settleReplicatedOperationPublish(ctx, journal, record.Revision, next)
}

func cursorWithoutBarrier(cursor [8]uint64) [8]uint64 {
	cursor[gateway.SplitCursorBarrier] = 0
	return cursor
}

func settleReplicatedOperationSubmit(
	ctx context.Context,
	journal ReplicatedOperationJournal,
	record gateway.ReplicatedOperationRecord,
) error {
	err := journal.SubmitOperation(ctx, record)
	if !errors.Is(err, gateway.ErrReplicatedCatalogPending) {
		return err
	}
	if err = journal.RetryPending(ctx); err != nil {
		return err
	}
	settled, err := journal.ReadOperation(ctx, record.ID)
	if err != nil || !settled.Equal(record) {
		return errors.Join(err, ErrReplicatedExecution)
	}
	return nil
}

func settleReplicatedOperationPublish(
	ctx context.Context,
	journal ReplicatedOperationJournal,
	expected uint64,
	record gateway.ReplicatedOperationRecord,
) error {
	err := journal.PublishOperation(ctx, expected, record)
	if !errors.Is(err, gateway.ErrReplicatedCatalogPending) {
		return err
	}
	if err = journal.RetryPending(ctx); err != nil {
		return err
	}
	settled, err := journal.ReadOperation(ctx, record.ID)
	if err != nil || !settled.Equal(record) {
		return errors.Join(err, ErrReplicatedExecution)
	}
	return nil
}

func settleReplicatedOperationDelete(
	ctx context.Context,
	journal ReplicatedOperationJournal,
	record gateway.ReplicatedOperationRecord,
) error {
	err := journal.DeleteOperation(ctx, record.ID, record.Revision)
	if errors.Is(err, gateway.ErrReplicatedCatalogPending) {
		if err = journal.RetryPending(ctx); err != nil {
			return err
		}
	}
	if err != nil {
		return err
	}
	_, err = journal.ReadOperation(ctx, record.ID)
	if !errors.Is(err, gateway.ErrReplicatedOperationMissing) {
		return errors.Join(err, ErrReplicatedExecution)
	}
	return nil
}

func replicatedActionCursor(action Action) [8]uint64 {
	return [8]uint64{uint64(action.Kind), uint64(action.Child), action.CatalogGeneration}
}

func replicatedActionProof(operation [32]byte, cursor [8]uint64) [32]byte {
	var raw [32 + 8*8]byte
	copy(raw[:32], operation[:])
	for index := range cursor {
		binary.LittleEndian.PutUint64(raw[32+index*8:], cursor[index])
	}
	return sha256.Sum256(raw[:])
}
