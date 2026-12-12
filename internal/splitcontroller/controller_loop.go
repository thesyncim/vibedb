package splitcontroller

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/migrationbudget"
	"github.com/thesyncim/vibedb/shardcontrol"
)

type ControllerDirectory interface {
	Read(context.Context) (*gateway.Snapshot, error)
	ReadOperationIDs(context.Context) ([][32]byte, error)
	ReadOperation(context.Context, [32]byte) (gateway.ReplicatedOperationRecord, error)
}

type ControllerTriggerClient interface {
	TriggerSplitController(
		context.Context, gateway.ReplicatedRoute, shardcontrol.Request,
	) (shardcontrol.Response, error)
}

type ControllerPass struct {
	Discovered uint16
	// Triggered counts successfully attempted direct actions or accepted remote
	// trigger requests. It is not proof that the durable operation advanced.
	Triggered uint16
	// Progressed counts direct operations whose authoritative durable record
	// changed after execution. Remote trigger passes cannot observe this value.
	Progressed uint16
	Completed  uint16
	// BackoffSkipped counts operations skipped this pass due to exponential
	// failure backoff.
	BackoffSkipped uint16
	// BudgetDeferred counts operations deferred this pass by the cluster/table
	// split concurrency budget or foreground pressure pause.
	BudgetDeferred uint16
	// Barriers counts operations that waited this pass, by reason. A barrier
	// is neither triggered nor progressed, even when it records its reason.
	Barriers [BarrierReasonCount]uint16
	// Waiting names each operation that waited and why.
	Waiting []OperationBarrier
	// Faults names each operation whose step failed this pass. A failing
	// operation is recorded and the pass continues with the next row, so one
	// row that fails on every pass never starves the rows after it.
	Faults []OperationFault
}

// OperationFault is one operation's failed step in one pass.
type OperationFault struct {
	Operation [32]byte
	Err       error
}

func (fault OperationFault) Error() string {
	return fmt.Sprintf("operation %x: %v", fault.Operation[:8], fault.Err)
}

func (fault OperationFault) Unwrap() error { return fault.Err }

// fault records err against operation.
func (pass *ControllerPass) fault(operation [32]byte, err error) {
	pass.Faults = append(pass.Faults, OperationFault{Operation: operation, Err: err})
}

// err joins every recorded fault.
func (pass *ControllerPass) err() error {
	var joined error
	for _, fault := range pass.Faults {
		joined = errors.Join(joined, fault)
	}
	return joined
}

// OperationBarrier is one operation's barrier in one pass.
type OperationBarrier struct {
	Operation [32]byte
	Phase     SplitPhase
	Reason    BarrierReason
	Cause     error
}

func (barrier OperationBarrier) String() string {
	return fmt.Sprintf("operation %x waits at phase %d: %s: %v",
		barrier.Operation[:8], barrier.Phase, barrier.Reason, barrier.Cause)
}

// RunDirectControllerPass is the production authority composition. The
// gateway reads the bounded operation directory and executes each operation
// locally; it never asks a shard to host catalog/controller authority.
func RunDirectControllerPass(
	ctx context.Context,
	directory ControllerDirectory,
	controller *ControllerService,
) (ControllerPass, error) {
	if ctx == nil || directory == nil || controller == nil {
		return ControllerPass{}, ErrControllerTrigger
	}
	if cause := context.Cause(ctx); cause != nil {
		return ControllerPass{}, cause
	}
	ids, err := directory.ReadOperationIDs(ctx)
	if err != nil || len(ids) > maxControllerPassOperations {
		return ControllerPass{}, errors.Join(err, ErrControllerTrigger)
	}
	pass := ControllerPass{Discovered: uint16(len(ids))}
	passNum, backoffEnabled, budget := controller.beginDirectPass(ids)
	for _, id := range ids {
		if cause := context.Cause(ctx); cause != nil {
			return pass, errors.Join(pass.err(), cause)
		}
		if backoffEnabled && controller.isBackedOff(id, passNum) {
			pass.BackoffSkipped++
			continue
		}
		record, readErr := directory.ReadOperation(ctx, id)
		if errors.Is(readErr, gateway.ErrReplicatedOperationMissing) {
			continue
		}
		if cause := context.Cause(ctx); cause != nil {
			return pass, errors.Join(pass.err(), cause)
		}
		if readErr != nil || record.ID != id || !record.Valid() {
			err := errors.Join(readErr, ErrControllerTrigger)
			pass.fault(id, err)
			if backoffEnabled {
				controller.recordOpOutcome(id, passNum, err)
			}
			continue
		}
		// The shared directory also carries schema, move, and backup witnesses.
		// Direct split execution is intentionally limited to split records; the
		// other valid kinds are owned by their respective controllers and must
		// not poison this pass.
		if record.Kind != gateway.ReplicatedOperationSplit {
			continue
		}
		var lease *migrationbudget.ScopeLease
		if budget != nil {
			var budgetErr error
			lease, budgetErr = budget.TryAcquireSplit(splitRecordBudgetKey(record))
			if budgetErr != nil {
				pass.BudgetDeferred++
				continue
			}
		}
		// The controller may publish a new operation record while it executes.
		// Keep an owned snapshot because some directory implementations may
		// reuse decoded byte storage on their next read.
		before := record
		before.Intent = bytes.Clone(record.Intent)
		before.Execution = bytes.Clone(record.Execution)
		decision, executeErr := controller.ExecuteReplicatedOperation(ctx, id)
		if lease != nil {
			lease.Release()
		}
		if cause := context.Cause(ctx); cause != nil {
			return pass, errors.Join(pass.err(), cause)
		}
		if executeErr != nil {
			pass.fault(id, executeErr)
			if backoffEnabled {
				controller.recordOpOutcome(id, passNum, executeErr)
			}
			continue
		}
		if backoffEnabled {
			controller.recordOpOutcome(id, passNum, nil)
		}
		if decision.Waiting() {
			if decision.Barrier < BarrierReasonCount {
				pass.Barriers[decision.Barrier]++
			}
			pass.Waiting = append(pass.Waiting, OperationBarrier{
				Operation: id, Phase: decision.Phase, Reason: decision.Barrier, Cause: decision.Cause,
			})
			continue
		}
		pass.Triggered++
		if decision.Action.Kind == ActionComplete {
			pass.Completed++
		}
		if cause := context.Cause(ctx); cause != nil {
			return pass, errors.Join(pass.err(), cause)
		}
		after, postReadErr := directory.ReadOperation(ctx, id)
		if cause := context.Cause(ctx); cause != nil {
			return pass, errors.Join(pass.err(), cause)
		}
		progressed, progressErr := directOperationProgress(id, before, after, postReadErr)
		if progressErr != nil {
			pass.fault(id, progressErr)
			continue
		}
		if progressed {
			pass.Progressed++
		}
	}
	return pass, pass.err()
}

func directOperationProgress(
	id [32]byte,
	before, after gateway.ReplicatedOperationRecord,
	readErr error,
) (bool, error) {
	if id == ([32]byte{}) || !before.Valid() || before.ID != id {
		return false, ErrReplicatedExecution
	}
	if errors.Is(readErr, gateway.ErrReplicatedOperationMissing) {
		return true, nil
	}
	if readErr != nil {
		return false, errors.Join(readErr, ErrControllerTrigger)
	}
	if !after.Valid() || after.ID != id || after.Kind != before.Kind ||
		after.IntentDigest != before.IntentDigest || !bytes.Equal(after.Intent, before.Intent) ||
		after.CatalogGeneration < before.CatalogGeneration {
		return false, ErrReplicatedExecution
	}
	if after.Revision < before.Revision {
		return false, ErrReplicatedExecution
	}
	if after.Revision > before.Revision {
		return true, nil
	}
	if !after.Equal(before) {
		return false, ErrReplicatedExecution
	}
	return false, nil
}

// RunControllerPass reads the bounded RF3 directory and triggers at most one
// exact step per operation. It stores no local queue: a crash before, during,
// or after a trigger resumes from the directory, operation revision, and the
// shard-control result journal.
func RunControllerPass(
	ctx context.Context, directory ControllerDirectory, client ControllerTriggerClient,
) (ControllerPass, error) {
	if ctx == nil || directory == nil || client == nil {
		return ControllerPass{}, ErrControllerTrigger
	}
	catalog, err := directory.Read(ctx)
	if err != nil {
		return ControllerPass{}, err
	}
	ids, err := directory.ReadOperationIDs(ctx)
	if err != nil || len(ids) > maxControllerPassOperations {
		return ControllerPass{}, errors.Join(err, ErrControllerTrigger)
	}
	pass := ControllerPass{Discovered: uint16(len(ids))}
	var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	for index := range ids {
		if cause := context.Cause(ctx); cause != nil {
			return pass, errors.Join(pass.err(), cause)
		}
		record, readErr := directory.ReadOperation(ctx, ids[index])
		if errors.Is(readErr, gateway.ErrReplicatedOperationMissing) {
			continue
		}
		if readErr != nil {
			pass.fault(ids[index], readErr)
			continue
		}
		if record.ID != ids[index] || !record.Valid() {
			pass.fault(ids[index], ErrControllerTrigger)
			continue
		}
		// Schema, move, and backup witnesses share the bounded directory but
		// are dispatched by their own controllers. A split trigger must never
		// try to decode their intent as a split plan.
		if record.Kind != gateway.ReplicatedOperationSplit {
			continue
		}
		plan, openErr := OpenPlanIntent(record.Intent, catalog)
		if openErr != nil || [32]byte(plan.OperationID()) != record.ID {
			pass.fault(record.ID, errors.Join(openErr, ErrControllerTrigger))
			continue
		}
		route, ok := catalog.ResolveReplicatedRoute(
			plan.source.Distribution, plan.source.Shard, replicas[:0],
		)
		if !ok || len(route.Replicas) != gateway.ServingReplicaCount {
			pass.fault(record.ID, ErrControllerTrigger)
			continue
		}
		routable := true
		for replica := range route.Replicas {
			if route.Replicas[replica].ControlEndpoint == "" ||
				route.Replicas[replica].ControlAddress == "" {
				routable = false
			}
		}
		if !routable {
			pass.fault(record.ID, ErrControllerTrigger)
			continue
		}
		request, requestErr := AppendReconcileTrigger(nil, record)
		if requestErr != nil {
			pass.fault(record.ID, requestErr)
			continue
		}
		response, triggerErr := client.TriggerSplitController(ctx, route, request)
		if cause := context.Cause(ctx); cause != nil {
			return pass, errors.Join(pass.err(), cause)
		}
		if triggerErr != nil {
			pass.fault(record.ID, triggerErr)
			continue
		}
		if response.Code != shardcontrol.ResultAccepted || response.Operation != request.Operation ||
			response.Step != request.Step {
			pass.fault(record.ID, ErrControllerTrigger)
			continue
		}
		pass.Triggered++
		if record.State == gateway.ReplicatedOperationComplete {
			pass.Completed++
		}
	}
	return pass, pass.err()
}

func splitRecordBudgetKey(record gateway.ReplicatedOperationRecord) string {
	// Extract the distribution key from canonical JSON without full unmarshal
	// when possible; fall back to a constant scope so non-JSON test fixtures
	// remain bounded by the cluster concurrency cap.
	const marker = `"distribution":"`
	if idx := bytes.Index(record.Intent, []byte(marker)); idx >= 0 {
		rest := record.Intent[idx+len(marker):]
		if end := bytes.IndexByte(rest, '"'); end > 0 && end <= 256 {
			return string(rest[:end])
		}
	}
	return "split-direct"
}

const maxControllerPassOperations = 512
