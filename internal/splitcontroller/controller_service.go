package splitcontroller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/migrationbudget"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/shardcontrol"
	vibejson "github.com/thesyncim/vibejson"
)

var ErrControllerTrigger = errors.New("splitcontroller: invalid replicated controller trigger")

type ControllerCatalog interface {
	ReplicatedOperationJournal
	Read(context.Context) (*gateway.Snapshot, error)
}

// PlanObserver returns one coherent cut from the durable split, SQL, WAL,
// runtime, and catalog-drain authorities. It receives the plan decoded from
// RF3 and the row's phase and evidence owner, which select the source member
// whose cut the decision reads; it retains no process state.
type PlanObserver interface {
	ObservePlan(context.Context, *Plan, SourceSelection) (SourceView, error)
}

// SourceSelection names the source member cut a decision reads: the evidence
// owner once the split has one, otherwise the member whose cut carries the
// evidence the row's phase implies.
type SourceSelection struct {
	Phase SplitPhase
	Owner uint64
}

type reconcileTriggerPayload struct {
	Revision     uint64   `json:"revision"`
	IntentDigest [32]byte `json:"intent_digest"`
}

type reconcileTriggerResult struct {
	Action   uint8  `json:"action"`
	Child    uint8  `json:"child"`
	Revision uint64 `json:"revision"`
}

// AppendReconcileTrigger constructs the source-host request from one exact
// replicated directory record. The request carries no guessed data fence; the
// source obtains a coherent observation before emitting an ordinary fenced
// per-action RPC.
func AppendReconcileTrigger(
	dst []byte, record gateway.ReplicatedOperationRecord,
) (shardcontrol.Request, error) {
	if record.ID == ([32]byte{}) || record.Kind != gateway.ReplicatedOperationSplit ||
		record.Revision == 0 || record.IntentDigest == ([32]byte{}) {
		return shardcontrol.Request{}, ErrControllerTrigger
	}
	payload := reconcileTriggerPayload{
		Revision: record.Revision, IntentDigest: record.IntentDigest,
	}
	raw, err := vibejson.Marshal(&payload)
	if err != nil {
		return shardcontrol.Request{}, err
	}
	dst, err = vibejson.AppendCanonicalize(dst, raw)
	if err != nil || len(dst) > shardcontrol.MaxPayloadBytes {
		return shardcontrol.Request{}, errors.Join(err, ErrControllerTrigger)
	}
	step := reconcileTriggerStep(record.ID, record.Revision, record.IntentDigest)
	return shardcontrol.Request{
		Action:    shardcontrol.ActionReconcileSplit,
		Operation: record.ID, Step: step, PlanDigest: record.IntentDigest, Payload: dst,
	}, nil
}

type splitOpBackoff struct {
	id       [32]byte
	nextPass uint64
	failures uint8
}

func findSplitOpBackoff(entries []splitOpBackoff, id [32]byte) int {
	for i := range entries {
		if entries[i].id == id {
			return i
		}
	}
	return -1
}

// ControllerService is the gateway-local replicated split controller. Catalog
// reads/publication remain in the catalog RF3 authority; shard processes expose
// only observation, artifact/tail data, and idempotent fenced actions.
type ControllerService struct {
	catalog   ControllerCatalog
	observer  PlanObserver
	router    ShardControlRouter
	admission PlanAdmissionCoordinator
	gateway   GatewaySplitActionExecutor
	preparer  CommittedPlanPreparer
	owners    SourceOwnerRestorer

	guardMu           sync.Mutex
	backoffBasePasses uint32
	backoffMaxPasses  uint32
	passCounter       uint64
	opBackoff         []splitOpBackoff
	budget            *migrationbudget.ConcurrencyBudget
}

// SetFailureBackoff enables capped exponential pass-based backoff on failing
// split operations in RunDirectControllerPass so a persistently failing split
// does not retry in a tight storm loop while healthy splits continue advancing.
// Passing basePasses==0 disables failure backoff.
func (service *ControllerService) SetFailureBackoff(basePasses, maxPasses uint32) {
	if service == nil {
		return
	}
	service.guardMu.Lock()
	service.backoffBasePasses = basePasses
	if basePasses > 0 && maxPasses < basePasses {
		maxPasses = max(basePasses*16, 32)
	}
	service.backoffMaxPasses = maxPasses
	if basePasses == 0 {
		clear(service.opBackoff)
		service.opBackoff = service.opBackoff[:0]
	}
	service.guardMu.Unlock()
}

// SetConcurrencyBudget attaches a cluster/table concurrency budget enforced
// during RunDirectControllerPass to prevent split storms and respect foreground
// pressure pauses.
func (service *ControllerService) SetConcurrencyBudget(budget *migrationbudget.ConcurrencyBudget) {
	if service == nil {
		return
	}
	service.guardMu.Lock()
	service.budget = budget
	service.guardMu.Unlock()
}

func (service *ControllerService) beginDirectPass(activeIDs [][32]byte) (passNum uint64, backoffEnabled bool, budget *migrationbudget.ConcurrencyBudget) {
	service.guardMu.Lock()
	defer service.guardMu.Unlock()
	budget = service.budget
	if service.backoffBasePasses == 0 {
		return 0, false, budget
	}
	service.passCounter++
	passNum = service.passCounter
	if len(service.opBackoff) > 0 {
		kept := service.opBackoff[:0]
		for i := range service.opBackoff {
			if slices.Contains(activeIDs, service.opBackoff[i].id) {
				kept = append(kept, service.opBackoff[i])
			}
		}
		clear(service.opBackoff[len(kept):])
		service.opBackoff = kept
	}
	return passNum, true, budget
}

func (service *ControllerService) isBackedOff(id [32]byte, passNum uint64) bool {
	service.guardMu.Lock()
	defer service.guardMu.Unlock()
	idx := findSplitOpBackoff(service.opBackoff, id)
	return idx >= 0 && passNum < service.opBackoff[idx].nextPass
}

func (service *ControllerService) recordOpOutcome(id [32]byte, passNum uint64, err error) {
	service.guardMu.Lock()
	defer service.guardMu.Unlock()
	if service.backoffBasePasses == 0 {
		return
	}
	if err == nil {
		if idx := findSplitOpBackoff(service.opBackoff, id); idx >= 0 {
			last := len(service.opBackoff) - 1
			service.opBackoff[idx] = service.opBackoff[last]
			service.opBackoff[last] = splitOpBackoff{}
			service.opBackoff = service.opBackoff[:last]
		}
		return
	}
	idx := findSplitOpBackoff(service.opBackoff, id)
	var st splitOpBackoff
	if idx >= 0 {
		st = service.opBackoff[idx]
	} else {
		st.id = id
	}
	if st.failures < 16 {
		st.failures++
	}
	delay := uint64(service.backoffBasePasses)
	ceiling := uint64(service.backoffMaxPasses)
	for step := uint8(1); step < st.failures && delay < ceiling; step++ {
		if delay > ceiling-delay {
			delay = ceiling
			break
		}
		delay <<= 1
	}
	if delay > ceiling {
		delay = ceiling
	}
	st.nextPass = passNum + delay
	if idx >= 0 {
		service.opBackoff[idx] = st
	} else {
		service.opBackoff = append(service.opBackoff, st)
	}
}

// ExecuteReplicatedOperation reconstructs and advances one operation directly
// from catalog RF3. It owns no local progress record. Its order is fixed: a
// Complete row is deleted without admission; otherwise the plan is admitted,
// leadership is offered back to the split's evidence owner, an
// outcome-unknown wave is replayed exactly, and only then is the source
// observed and the next step decided by Resume.
func (service *ControllerService) ExecuteReplicatedOperation(
	ctx context.Context,
	operation [32]byte,
) (Decision, error) {
	if service == nil || ctx == nil || operation == ([32]byte{}) {
		return Decision{}, ErrControllerTrigger
	}
	record, err := service.catalog.ReadOperation(ctx, operation)
	if err != nil {
		return Decision{}, errors.Join(err, ErrControllerTrigger)
	}
	if record.ID != operation || !record.Valid() || record.Kind != gateway.ReplicatedOperationSplit {
		return Decision{}, ErrControllerTrigger
	}
	if record.State == gateway.ReplicatedOperationComplete {
		// The catalog already certified completion; the runtimes may have
		// collected the operation, so admission would be refused.
		if err := settleReplicatedOperationDelete(ctx, service.catalog, record); err != nil {
			return Decision{}, err
		}
		return Decision{Action: Action{Kind: ActionComplete}, Phase: PhaseComplete}, nil
	}
	catalog, err := service.catalog.Read(ctx)
	if err != nil {
		return Decision{}, err
	}
	plan, err := OpenPlanIntent(record.Intent, catalog)
	if err != nil || [32]byte(plan.OperationID()) != operation ||
		record.IntentDigest != sha256.Sum256(record.Intent) {
		return Decision{}, errors.Join(err, ErrControllerTrigger)
	}
	if err := service.prepareCommittedPlan(ctx, record, plan, catalog); err != nil {
		return Decision{}, err
	}
	if service.admission != nil {
		admission, admissionErr := NewPlanAdmission(catalog, plan)
		if admissionErr != nil {
			return Decision{}, admissionErr
		}
		if admissionErr = service.admission.AdmitPlan(ctx, catalog, plan, admission); admissionErr != nil {
			return Decision{}, admissionErr
		}
	}
	if owner := SplitRowOwner(record); owner != 0 && service.owners != nil {
		// Unjournaled and offered on every pass: a refusal, or a source that
		// cannot be reached, is retried by the next pass while the split
		// waits for its owner to lead.
		if restoreErr := service.owners.RestoreSourceOwner(ctx, catalog, plan, owner); restoreErr != nil {
			if cause := context.Cause(ctx); cause != nil {
				return Decision{}, errors.Join(restoreErr, cause)
			}
		}
	}
	if len(record.Execution) != 0 && !record.ExecutionSettled {
		// A destination may already have changed ownership. Obtaining another
		// global cut is neither necessary nor safe as a prerequisite to replay:
		// the catalog already owns every byte and target of this pending wave.
		action, err := pendingRemoteAction(record)
		if err != nil {
			return Decision{}, err
		}
		phase := SplitRowPhase(record)
		replayErr := executeRemoteActionWave(ctx, service.catalog, plan, Observation{}, action, service.router, service.gateway != nil)
		if replayErr == nil {
			return Decision{Action: action, Phase: phase}, nil
		}
		if cause := context.Cause(ctx); cause != nil {
			return Decision{}, errors.Join(replayErr, cause)
		}
		current, err := service.catalog.ReadOperation(ctx, operation)
		if err != nil {
			return Decision{}, errors.Join(replayErr, err)
		}
		decision := Decision{Phase: phase, Barrier: BarrierPendingWave,
			Cause: fmt.Errorf("replay action %d child %d: %w", action.Kind, action.Child, replayErr)}
		return decision, recordSplitBarrier(ctx, service.catalog, current, BarrierPendingWave)
	}
	view, err := service.observer.ObservePlan(ctx, plan, SourceSelection{Phase: SplitRowPhase(record), Owner: SplitRowOwner(record)})
	if err != nil {
		return Decision{}, err
	}
	if view.Observed.Catalog != nil && view.Observed.Catalog.Generation() > catalog.Generation() {
		if rebased, changed, rebaseErr := plan.RebaseUnrelatedCatalog(view.Observed.Catalog); rebaseErr != nil {
			return Decision{}, rebaseErr
		} else if changed {
			plan = rebased
		}
		if service.admission != nil {
			admission, admissionErr := NewPlanAdmission(view.Observed.Catalog, plan)
			if admissionErr != nil {
				return Decision{}, admissionErr
			}
			if admissionErr = service.admission.AdmitPlan(ctx, view.Observed.Catalog, plan, admission); admissionErr != nil {
				return Decision{}, admissionErr
			}
		}
	}
	if service.gateway != nil {
		return ExecuteCoordinatedReplicatedStep(
			ctx, service.catalog, plan, view, service.router, service.gateway,
		)
	}
	return ExecuteRemoteReplicatedStep(ctx, service.catalog, plan, view, service.router)
}

func NewServingControllerService(
	catalog ControllerCatalog,
	observer PlanObserver,
	router ShardControlRouter,
	admission PlanAdmissionCoordinator,
	gateway GatewaySplitActionExecutor,
	preparer CommittedPlanPreparer,
	owners SourceOwnerRestorer,
) (*ControllerService, error) {
	if catalog == nil || observer == nil || router == nil || admission == nil || gateway == nil || preparer == nil ||
		owners == nil {
		return nil, ErrControllerTrigger
	}
	return &ControllerService{
		catalog: catalog, observer: observer, router: router,
		admission: admission, gateway: gateway, preparer: preparer, owners: owners,
	}, nil
}

func NewControllerService(
	catalog ControllerCatalog, observer PlanObserver, router ShardControlRouter,
) (*ControllerService, error) {
	if catalog == nil || observer == nil || router == nil {
		return nil, ErrControllerTrigger
	}
	return &ControllerService{catalog: catalog, observer: observer, router: router}, nil
}

func (service *ControllerService) ExecuteAction(
	ctx context.Context, _ rafttransport.PeerIdentity, request shardcontrol.Request,
) (shardcontrol.Response, error) {
	if service == nil || ctx == nil || request.Action != shardcontrol.ActionReconcileSplit ||
		request.Fence != (shardcontrol.Fence{}) || request.Child != 0 {
		return shardcontrol.Response{}, ErrControllerTrigger
	}
	var payload reconcileTriggerPayload
	if err := vibejson.Unmarshal(request.Payload, &payload); err != nil {
		return shardcontrol.Response{}, errors.Join(err, ErrControllerTrigger)
	}
	canonical, err := vibejson.Marshal(&payload)
	if err != nil {
		return shardcontrol.Response{}, err
	}
	canonical, err = vibejson.AppendCanonicalize(nil, canonical)
	if err != nil || !bytes.Equal(canonical, request.Payload) || payload.Revision == 0 ||
		payload.IntentDigest == ([32]byte{}) || request.PlanDigest != payload.IntentDigest ||
		request.Step != reconcileTriggerStep(request.Operation, payload.Revision, payload.IntentDigest) {
		return shardcontrol.Response{}, errors.Join(err, ErrControllerTrigger)
	}
	record, err := service.catalog.ReadOperation(ctx, request.Operation)
	if err != nil || record.Revision != payload.Revision ||
		record.IntentDigest != payload.IntentDigest {
		return shardcontrol.Response{}, errors.Join(err, ErrControllerTrigger)
	}
	decision, err := service.ExecuteReplicatedOperation(ctx, request.Operation)
	if err != nil {
		return shardcontrol.Response{}, err
	}
	action := decision.Action
	result := reconcileTriggerResult{
		Action: uint8(action.Kind), Child: action.Child, Revision: payload.Revision,
	}
	resultRaw, err := vibejson.Marshal(&result)
	if err != nil {
		return shardcontrol.Response{}, err
	}
	resultRaw, err = vibejson.AppendCanonicalize(nil, resultRaw)
	if err != nil {
		return shardcontrol.Response{}, err
	}
	digest := sha256.Sum256(append(request.Step[:], resultRaw...))
	return shardcontrol.Response{
		Code: shardcontrol.ResultAccepted, Operation: request.Operation, Step: request.Step,
		ResultDigest: digest, Payload: resultRaw,
	}, nil
}

func reconcileTriggerStep(operation [32]byte, revision uint64, intent [32]byte) [32]byte {
	var raw [32 + 8 + 32]byte
	copy(raw[:32], operation[:])
	binary.LittleEndian.PutUint64(raw[32:40], revision)
	copy(raw[40:], intent[:])
	return sha256.Sum256(raw[:])
}
