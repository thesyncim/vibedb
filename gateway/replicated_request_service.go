package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// DurableRequestExecutionPinAuthority acquires or recovers the one logical
// execution pin sealed by a request recipe. A retry must return the same
// logical pin and a currently valid lease, never create parallel authority.
type DurableRequestExecutionPinAuthority interface {
	AcquireOrRecover(
		context.Context,
		DurableRequestTypedExecutionContext,
	) (ReplicatedRoute, executionpin.AcquireCertificate, executionpin.LeaseCertificate, error)
}

type DurableRequestExecutionPinRetirer interface {
	RetireTerminal(context.Context, DurableRequestTypedExecutionContext) error
}

// DurableRequestExecutionPinAckRetirer removes one gateway's local exact-retry
// session after replicated ACK state proves that the global pin was released.
// It exists for cross-gateway recovery after terminal plan rows were collected.
type DurableRequestExecutionPinAckRetirer interface {
	RetireAcknowledged(
		context.Context,
		DurableRequestLedgerHome,
		requestledger.AckRecord,
	) error
}

// DurableRequestService is the shipped typed request boundary. It admits the
// immutable recipe through RF3 lifecycle CAS, reopens it from authenticated
// pages, binds the logical execution-pin lease, and runs the distributed
// transaction protocol. It has no process-local request registry.
type DurableRequestService struct {
	topology *DurableRequestLedgerTopologyHolder
	ledger   DurableRequestLedger
	runner   DurableRequestTypedRunner
	pins     DurableRequestExecutionPinAuthority
	acks     *DurableRequestAckCollector
	// stalls counts Begin, ExecuteBegun and Replay calls that returned a
	// classified stall, by reason.
	stalls durableRequestStallCounters
	// recovery carries capacity refusals to the recovery driver.
	recovery DurableRequestRecoveryDemand
	// inflight holds the request keys this process is itself driving right
	// now (Begin, ExecuteBegun and Replay calls). The recovery driver in the
	// same process never attempts one of them: the request is live.
	inflight durableRequestInFlight
}

// durableRequestInFlight is a bounded in-process multiset of request keys:
// one entry per concurrent coordinated-lane call, removed when the call
// returns. The direct single-shard lane does not use it.
type durableRequestInFlight struct {
	mu   sync.Mutex
	keys map[requestledger.RequestKey]uint32
}

func (inflight *durableRequestInFlight) enter(key requestledger.RequestKey) {
	inflight.mu.Lock()
	if inflight.keys == nil {
		inflight.keys = make(map[requestledger.RequestKey]uint32)
	}
	inflight.keys[key]++
	inflight.mu.Unlock()
}

func (inflight *durableRequestInFlight) leave(key requestledger.RequestKey) {
	inflight.mu.Lock()
	if count := inflight.keys[key]; count <= 1 {
		delete(inflight.keys, key)
	} else {
		inflight.keys[key] = count - 1
	}
	inflight.mu.Unlock()
}

func (inflight *durableRequestInFlight) contains(key requestledger.RequestKey) bool {
	inflight.mu.Lock()
	_, found := inflight.keys[key]
	inflight.mu.Unlock()
	return found
}

// DrivingLocally reports whether a call in this process is driving the
// request right now.
func (service *DurableRequestService) DrivingLocally(key DurableRequestLedgerKey) bool {
	return service != nil && service.inflight.contains(key.RequestKey)
}

// RecoveryDemand is the non-blocking channel a capacity refusal at Create
// signals with the refused ledger home's identity.
func (service *DurableRequestService) RecoveryDemand() *DurableRequestRecoveryDemand {
	if service == nil {
		return nil
	}
	return &service.recovery
}

// durableRequestAckOutcome is what a call observes once the request's ACK
// tombstone exists: a not-executed tombstone is the definite expired outcome,
// any other tombstone means the client already acknowledged a terminal.
func durableRequestAckOutcome(ack requestledger.AckRecord) (DurableRequestOutcome, error) {
	if ack.NotExecuted() {
		return DurableRequestOutcome{}, ErrDurableRequestExpired
	}
	return DurableRequestOutcome{Acknowledged: true}, ErrDurableRequestAcknowledged
}

// StallSnapshot returns the per-reason count of calls that stopped without a
// terminal outcome.
func (service *DurableRequestService) StallSnapshot() DurableRequestStallSnapshot {
	if service == nil {
		return DurableRequestStallSnapshot{}
	}
	return service.stalls.snapshot()
}

// DurableRequestBeginResult is the authoritative settlement of the fused
// request admission. Head is the materialized persisted head; Applied and the
// absolute expiry come from the same committed OperationCreate result.
type DurableRequestBeginResult struct {
	Home                     DurableRequestLedgerHome
	Head                     requestledger.HeadRecord
	Applied                  uint64
	PlanningLeaseExpiryIndex uint64
	Created                  bool
	ProgramMatches           bool
}

func NewDurableRequestService(
	topology *DurableRequestLedgerTopologyHolder,
	ledger DurableRequestLedger,
	runner *DurableRequestDistributedRunner,
	pins DurableRequestExecutionPinAuthority,
) (*DurableRequestService, error) {
	if _, ok := pins.(DurableRequestExecutionPinRetirer); !ok {
		return nil, ErrDurableRequest
	}
	if _, ok := pins.(DurableRequestExecutionPinAckRetirer); !ok {
		return nil, ErrDurableRequest
	}
	return newDurableRequestService(topology, ledger, runner, pins)
}

func newDurableRequestService(
	topology *DurableRequestLedgerTopologyHolder,
	ledger DurableRequestLedger,
	runner DurableRequestTypedRunner,
	pins DurableRequestExecutionPinAuthority,
) (*DurableRequestService, error) {
	if topology == nil || topology.Current() == nil || ledger == nil || runner == nil || pins == nil {
		return nil, ErrDurableRequest
	}
	acks, err := NewDurableRequestAckCollector(ledger)
	if err != nil {
		return nil, err
	}
	return &DurableRequestService{
		topology: topology, ledger: ledger, runner: runner, pins: pins, acks: acks,
		recovery: NewDurableRequestRecoveryDemand(),
	}, nil
}

func (service *DurableRequestService) Execute(
	ctx context.Context,
	request DurableRequest,
) (DurableRequestOutcome, error) {
	if service == nil || ctx == nil {
		return DurableRequestOutcome{}, ErrDurableRequest
	}
	// Execution memory is reserved before Create: a request admitted and then
	// left waiting for memory past its deadline would be an unknown outcome.
	grant, err := acquireDurableRequestStreamBytes(ctx, durableRequestProgramDemand(request.Program))
	if err != nil {
		return DurableRequestOutcome{}, err
	}
	begin, err := service.Begin(ctx, request)
	if err != nil {
		grant.Release()
		return DurableRequestOutcome{}, err
	}
	if !begin.ProgramMatches {
		grant.Release()
		outcome, found, replayErr := service.Replay(ctx, request.Key)
		if !found && replayErr == nil {
			replayErr = ErrDurableRequestConflict
		}
		return outcome, replayErr
	}
	defer grant.Release()
	return service.executeBegun(ctx, request, begin, true)
}

// Begin performs the sole issuer-sequence linearization and Create admission.
// It deliberately does not point-read before proposing. A read is used only
// to recover an outcome-unknown proposal or an already-progressed retry.
func (service *DurableRequestService) Begin(
	ctx context.Context,
	request DurableRequest,
) (_ DurableRequestBeginResult, err error) {
	if service == nil || ctx == nil || !validDurableRequestLedgerKey(request.Key) ||
		!validDurableRequestLogicalProgram(request.Program) {
		return DurableRequestBeginResult{}, ErrDurableRequest
	}
	service.inflight.enter(request.Key.RequestKey)
	defer service.inflight.leave(request.Key.RequestKey)
	defer func() {
		if err != nil {
			service.stalls.observe(err)
		}
	}()
	if !matchesDurableRequestProgramKey(request.Key, request.Program) {
		return DurableRequestBeginResult{}, fmt.Errorf("gateway: logical program key mismatch: %w", ErrDurableRequestConflict)
	}
	measurement, err := measureDurableRequestPlan(request.Key, request.Program)
	if err != nil {
		return DurableRequestBeginResult{}, err
	}
	home, err := service.home(request.Key)
	if err != nil {
		return DurableRequestBeginResult{}, err
	}
	head, applied, created, err := service.create(ctx, home, request.Key, measurement)
	// Only an authenticated wrong-range completion can enter this loop.
	// Rebuild any fused execution pin for the newly certified route.
	for err == errLedgerAdmissionMoved {
		home, err = service.topology.successor(ctx, home)
		if err != nil {
			return DurableRequestBeginResult{}, err
		}
		head, applied, created, err = service.create(ctx, home, request.Key, measurement)
	}
	if err != nil {
		return DurableRequestBeginResult{}, err
	}
	matches := durableRequestHeadMatchesMeasurement(head, request.Key, measurement)
	if !matches && (head.Phase == requestledger.PhasePlanning || head.Phase == requestledger.PhaseExpired) {
		return DurableRequestBeginResult{}, fmt.Errorf("gateway: unfinished planning measurement mismatch (phase=%d): %w", head.Phase, ErrDurableRequestConflict)
	}
	return DurableRequestBeginResult{Home: home, Head: head, Applied: applied,
		PlanningLeaseExpiryIndex: head.PlanningLeaseExpiryIndex,
		Created:                  created, ProgramMatches: matches}, nil
}

// ExecuteBegun continues from a Begin settlement without issuing a duplicate
// Create. This is the shipped path used after the gateway has incorporated the
// actual applied-index expiry proof into its operational execution context.
func (service *DurableRequestService) ExecuteBegun(
	ctx context.Context,
	request DurableRequest,
	begin DurableRequestBeginResult,
) (DurableRequestOutcome, error) {
	return service.executeBegun(ctx, request, begin, false)
}

// executeBegun drives a begun request. reserved is set when the caller
// already holds the request's execution memory, taken before its Create.
func (service *DurableRequestService) executeBegun(
	ctx context.Context,
	request DurableRequest,
	begin DurableRequestBeginResult,
	reserved bool,
) (_ DurableRequestOutcome, err error) {
	if service == nil || ctx == nil || begin.Applied == 0 ||
		begin.PlanningLeaseExpiryIndex == 0 ||
		!begin.ProgramMatches ||
		begin.Head.PlanningLeaseExpiryIndex != begin.PlanningLeaseExpiryIndex ||
		!validDurableRequestLedgerKey(request.Key) ||
		!validDurableRequestLogicalProgram(request.Program) ||
		!matchesDurableRequestProgramKey(request.Key, request.Program) {
		return DurableRequestOutcome{}, ErrDurableRequest
	}
	service.inflight.enter(request.Key.RequestKey)
	defer service.inflight.leave(request.Key.RequestKey)
	defer func() {
		if err != nil {
			service.stalls.observe(err)
		}
	}()
	measurement, err := measureDurableRequestPlan(request.Key, request.Program)
	if err != nil {
		return DurableRequestOutcome{}, err
	}
	if !reserved {
		grant, grantErr := acquireDurableRequestStreamBytes(ctx, durableRequestProgramDemand(request.Program))
		if grantErr != nil {
			return DurableRequestOutcome{}, errors.Join(grantErr, ErrDurableRequestUnavailable)
		}
		defer grant.Release()
	}
	home, err := service.home(request.Key)
	if err != nil || home.Identity != begin.Home.Identity || home.Point != begin.Home.Point ||
		home.TopologyGeneration != begin.Home.TopologyGeneration ||
		!sameReplicatedCatalogRoute(home.borrowedRoute(), begin.Home.borrowedRoute()) ||
		!durableRequestHeadMatchesMeasurement(begin.Head, request.Key, measurement) {
		return DurableRequestOutcome{}, ErrDurableRequestConflict
	}
	head, applied := begin.Head, begin.Applied
	if head.Phase == requestledger.PhasePlanning {
		head, applied, err = service.appendPlan(ctx, home, request.Key, head, applied, measurement, request.Program)
		if err != nil {
			return DurableRequestOutcome{}, err
		}
	}
	return service.drive(ctx, home, request.Key, head, applied)
}

// Replay starts solely from the exact structured key and replicated state.
// An incomplete planning record needs the original program to supply missing
// immutable pages, so only Execute may resume that pre-seal state.
func (service *DurableRequestService) Replay(
	ctx context.Context,
	key DurableRequestLedgerKey,
) (_ DurableRequestOutcome, _ bool, err error) {
	if service == nil || ctx == nil || !validDurableRequestLedgerKey(key) {
		return DurableRequestOutcome{}, false, ErrDurableRequest
	}
	service.inflight.enter(key.RequestKey)
	defer service.inflight.leave(key.RequestKey)
	defer func() {
		if err != nil {
			service.stalls.observe(err)
		}
	}()
	home, err := service.home(key)
	if err != nil {
		return DurableRequestOutcome{}, false, err
	}
	head, ack, applied, err := service.openHead(ctx, home, key.RequestKey, 1)
	if err != nil {
		return DurableRequestOutcome{}, false, err
	}
	if ack.Revision != 0 {
		outcome, ackErr := durableRequestAckOutcome(ack)
		return outcome, true, ackErr
	}
	if head.Revision == 0 {
		return DurableRequestOutcome{}, false, nil
	}
	if head.RequestDigest != requestledger.Digest(key.Digest) {
		return DurableRequestOutcome{}, true, ErrDurableRequestConflict
	}
	if head.Phase == requestledger.PhasePlanning || head.Phase == requestledger.PhaseExpired {
		return DurableRequestOutcome{}, true, ErrDurableRequestUnresolved
	}
	// Recovery drives the request with the execution memory its sealed head
	// declares, from the same budget as a first execution.
	grant, err := acquireDurableRequestStreamBytes(ctx, durableRequestStreamDemand(head.MaxActivePayloadBytes))
	if err != nil {
		return DurableRequestOutcome{}, true, errors.Join(err, ErrDurableRequestUnavailable)
	}
	defer grant.Release()
	outcome, err := service.drive(ctx, home, key, head, applied)
	return outcome, true, err
}

// Acknowledge proves possession of the raw terminal capability and performs
// bounded replicated collection through the typed ACK collector.
func (service *DurableRequestService) Acknowledge(
	ctx context.Context,
	key DurableRequestLedgerKey,
	terminalRevision uint64,
	resultDigest replication.Digest,
	token DurableRequestAckToken,
) (DurableRequestAckResult, error) {
	if service == nil || ctx == nil || !validDurableRequestLedgerKey(key) ||
		terminalRevision == 0 || resultDigest == (replication.Digest{}) ||
		token == (DurableRequestAckToken{}) {
		return DurableRequestAckResult{}, ErrDurableRequest
	}
	home, err := service.home(key)
	if err != nil {
		return DurableRequestAckResult{}, err
	}
	head, ack, applied, err := service.openHead(ctx, home, key.RequestKey, 1)
	if err != nil {
		return DurableRequestAckResult{}, err
	}
	if ack.NotExecuted() {
		return DurableRequestAckResult{}, ErrDurableRequestExpired
	}
	if ack.Revision != 0 {
		plan := DurableRequestAckPlan{
			Home: home, Key: key.RequestKey, TerminalRevision: terminalRevision,
			ResultDigest: requestledger.Digest(resultDigest), AckToken: requestledger.AckToken(token),
		}
		if !ackMatchesPlan(ack, plan) || ack.RequestDigest != requestledger.Digest(key.Digest) {
			return DurableRequestAckResult{}, ErrDurableRequestConflict
		}
		result, collectErr := service.acks.AcknowledgeAndCollect(ctx, plan)
		if collectErr != nil {
			return result, collectErr
		}
		if retirer, ok := service.pins.(DurableRequestExecutionPinAckRetirer); ok {
			if retireErr := retirer.RetireAcknowledged(ctx, home, result.Ack); retireErr != nil {
				return result, errors.Join(retireErr, ErrDurableRequestUnresolved)
			}
		}
		return result, nil
	}
	if head.Phase != requestledger.PhaseTerminal || head.RequestDigest != requestledger.Digest(key.Digest) {
		return DurableRequestAckResult{}, ErrDurableRequestUnresolved
	}
	terminal, _, err := service.readTerminal(ctx, home, key.RequestKey, applied)
	if err != nil {
		return DurableRequestAckResult{}, err
	}
	if !durableRequestTerminalMatchesKey(terminal, key, head.PlanRoot) {
		return DurableRequestAckResult{}, ErrDurableRequestConflict
	}
	if terminal.Revision != terminalRevision ||
		terminal.ResultDigest != requestledger.Digest(resultDigest) {
		return DurableRequestAckResult{}, ErrDurableRequestConflict
	}
	retirer, ok := service.pins.(DurableRequestExecutionPinRetirer)
	if ok {
		execution, executionErr := service.openTerminalExecution(ctx, home, key, head, applied)
		if executionErr != nil {
			return DurableRequestAckResult{}, errors.Join(executionErr, ErrDurableRequestUnresolved)
		}
		if retireErr := retirer.RetireTerminal(ctx, execution); retireErr != nil {
			return DurableRequestAckResult{}, errors.Join(retireErr, ErrDurableRequestUnresolved)
		}
	}
	return service.acks.AcknowledgeAndCollect(ctx, DurableRequestAckPlan{
		Home: home, Key: key.RequestKey, TerminalRevision: terminalRevision,
		ResultDigest: requestledger.Digest(resultDigest), AckToken: requestledger.AckToken(token),
	})
}

func (service *DurableRequestService) home(key DurableRequestLedgerKey) (DurableRequestLedgerHome, error) {
	point, err := requestledger.Home(key.RequestKey)
	if err != nil {
		return DurableRequestLedgerHome{}, errors.Join(err, ErrDurableRequest)
	}
	home, _, ok := service.topology.Lookup(point)
	if !ok || home.Point != point || home.Identity == (replication.Digest{}) {
		return DurableRequestLedgerHome{}, ErrDurableRequestUnavailable
	}
	return home, nil
}

func (service *DurableRequestService) openHead(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key requestledger.RequestKey,
	minimum uint64,
) (requestledger.HeadRecord, requestledger.AckRecord, uint64, error) {
	row, err := service.ledger.ReadRow(ctx, home, DurableRequestLifecycleRead{
		Key: key, Kind: replicatedstate.RequestLedgerReadHead, MinimumApplied: max(uint64(1), minimum),
	})
	if err != nil {
		return requestledger.HeadRecord{}, requestledger.AckRecord{}, 0, err
	}
	if !row.Found {
		return requestledger.HeadRecord{}, requestledger.AckRecord{}, row.Applied, nil
	}
	switch row.Kind {
	case replicatedstate.RequestLedgerReadHead:
		return row.Head, requestledger.AckRecord{}, row.Applied, nil
	case replicatedstate.RequestLedgerReadAck:
		return requestledger.HeadRecord{}, row.Ack, row.Applied, nil
	default:
		return requestledger.HeadRecord{}, requestledger.AckRecord{}, 0, ErrDurableRequestConflict
	}
}

func durableRequestLifecycleExecutionContract(
	contract DurableRequestExecutionContract,
) requestledger.ExecutionContract {
	return requestledger.ExecutionContract{
		CatalogGeneration: contract.CatalogGeneration,
		PinID:             requestledger.PinID(contract.PinID), PinDigest: requestledger.Digest(contract.PinDigest),
		RouteSchemaCertificateDigest: requestledger.Digest(contract.RouteSchemaCertificateDigest),
		MaxPendingWaveBytes:          contract.MaxPendingWaveBytes,
		MaxContinuationBytes:         contract.MaxContinuationBytes,
		MaxTerminalBytes:             contract.MaxTerminalBytes,
		MaxActivePayloadBytes:        contract.MaxActivePayloadBytes,
		MaxActivePayloadChunks:       contract.MaxActivePayloadChunks,
		PlanBuildID:                  requestledger.Digest(contract.PlanBuildID),
		PlanBuildGeneration:          contract.PlanningLeaseGeneration,
		PlanningLeaseSpan:            contract.PlanningLeaseSpan,
		PlanningLeaseGeneration:      contract.PlanningLeaseGeneration,
		TerminalTransitionTag:        contract.CommitTransitionTag,
		FinalWaveCount:               contract.CommitFinalWaveCount,
		TerminalStateDigest:          requestledger.Digest(contract.CommitTerminalStateDigest),
		// The ledger head's TerminalSummaryDigest is the expected retirement
		// witness checked by ValidateTerminalContinuation, not the gateway's
		// distinct aggregate terminal-summary digest. Both remain authenticated
		// by the recipe's terminal contract; never substitute one for the other.
		TerminalSummaryDigest:      requestledger.Digest(contract.RetirementWitnessDigest),
		AbortTerminalTransitionTag: contract.AbortTransitionTag,
		AbortFinalWaveCount:        contract.AbortFinalWaveCount,
		AbortTerminalStateDigest:   requestledger.Digest(contract.AbortTerminalStateDigest),
	}
}

func durableRequestHeadForMeasurement(
	key DurableRequestLedgerKey,
	measurement durableRequestPlanMeasurement,
) (requestledger.HeadRecord, error) {
	contract := durableRequestLifecycleExecutionContract(measurement.contract)
	if len(measurement.Inline) != 0 {
		return requestledger.NewHeadWithExecutionContract(
			key.RequestKey, requestledger.Digest(key.Digest),
			requestledger.Digest(measurement.contract.TerminalContractDigest), contract,
			measurement.Inline,
		)
	}
	return requestledger.NewPagedHeadWithExecutionContract(
		key.RequestKey, requestledger.Digest(key.Digest),
		requestledger.Digest(measurement.contract.TerminalContractDigest),
		measurement.PlanBytes, requestledger.Digest(measurement.Root), contract,
	)
}

var errLedgerAdmissionMoved = errors.New("gateway: ledger admission moved")

func (service *DurableRequestService) create(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key DurableRequestLedgerKey,
	measurement durableRequestPlanMeasurement,
) (requestledger.HeadRecord, uint64, bool, error) {
	want, err := durableRequestHeadForMeasurement(key, measurement)
	if err != nil {
		return requestledger.HeadRecord{}, 0, false, errors.Join(err, ErrDurableRequestConflict)
	}
	cas := DurableRequestLifecycleCAS{Operation: requestledger.OperationCreate, Revision: 1, Head: want}
	if pin := service.ledgerAcquireCommand(home, key, measurement, want); pin != nil {
		// A plan sealed at Create acquires its execution pin in the same
		// entry. An Acquire apply refuses leaves no head: the two steps are
		// then proposed separately, as for a paged plan.
		fused := cas
		fused.Operation, fused.ExecutionPin = requestledger.OperationCreateAcquireExecutionPin, pin
		result, applyErr := service.ledger.ApplyCAS(ctx, home, key.RequestKey, fused)
		if durableRequestFusedCreateSettles(result, applyErr) || result.Ledger.ResultCode == replicatedstate.ResultRequestLedgerWrongRange {
			return service.settleCreate(ctx, home, key, want, result, applyErr)
		}
	}
	result, applyErr := service.ledger.ApplyCAS(ctx, home, key.RequestKey, cas)
	return service.settleCreate(ctx, home, key, want, result, applyErr)
}

// durableRequestFusedCreateSettles reports whether a fused Create-and-Acquire
// settlement is the Create's own: applied, refused for the ledger budget, or
// of unknown outcome, which the head read settles. Any other definite result
// wrote nothing (the Acquire was refused, or this exact command is not the
// durable one), so the gateway proposes Create alone.
func durableRequestFusedCreateSettles(result DurableRequestLifecycleCASResult, err error) bool {
	return err != nil || result.Ledger.ResultCode == replicatedstate.ResultApplied ||
		result.Ledger.ResultCode == replicatedstate.ResultRequestLedgerCapacity
}

// ledgerAcquireCommand returns the pin Acquire a Create of want carries, or
// nil when the pin authority cannot build one or the plan is not sealed at
// Create.
func (service *DurableRequestService) ledgerAcquireCommand(
	home DurableRequestLedgerHome,
	key DurableRequestLedgerKey,
	measurement durableRequestPlanMeasurement,
	want requestledger.HeadRecord,
) []byte {
	acquirer, ok := service.pins.(interface {
		ledgerAcquireCommand(DurableRequestTypedExecutionContext) ([]byte, error)
	})
	if !ok || want.Phase != requestledger.PhaseSealed || len(measurement.Inline) == 0 {
		return nil
	}
	contract := measurement.contract
	command, err := acquirer.ledgerAcquireCommand(DurableRequestTypedExecutionContext{
		Home: home, Key: key,
		Recipe: DurableRequestRecipe{
			CatalogGeneration: contract.CatalogGeneration, Contract: contract,
			KeyDigest: contract.KeyDigest, RequestDigest: contract.RequestDigest,
			TargetCount: contract.TargetCount,
		},
	})
	if err != nil {
		return nil
	}
	return command
}

// settleCreate turns one Create proposal's settlement into the created head,
// reading the head when the outcome is unknown or not this Create's.
func (service *DurableRequestService) settleCreate(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key DurableRequestLedgerKey,
	want requestledger.HeadRecord,
	result DurableRequestLifecycleCASResult,
	applyErr error,
) (requestledger.HeadRecord, uint64, bool, error) {
	if applyErr == nil && result.Applied != 0 && result.Ledger.ResultCode == replicatedstate.ResultRequestLedgerWrongRange && service.topology.catalog != nil {
		return requestledger.HeadRecord{}, 0, false, errLedgerAdmissionMoved
	}
	minimum := uint64(1)
	if applyErr == nil {
		if result.Ledger.ResultCode == replicatedstate.ResultApplied {
			materialized, materializeErr := requestledger.MaterializeCreateAtExpiry(
				want, result.Ledger.PlanningLeaseExpiryIndex,
			)
			if materializeErr == nil {
				return materialized, result.Applied, !result.Ledger.ExactDuplicate, nil
			}
			applyErr = errors.Join(materializeErr, ErrDurableRequestConflict)
			minimum = result.Applied
		} else if result.Ledger.ResultCode == replicatedstate.ResultRequestLedgerCapacity {
			// The ledger checks an existing head before its byte budget, so a
			// capacity refusal proves no head exists and nothing was written.
			// It is a definite admission refusal, not an unknown outcome. It
			// also asks the recovery driver for a pass on this ledger home, so
			// abandoned requests holding the budget are settled sooner.
			service.recovery.demand(home.Identity)
			return requestledger.HeadRecord{}, 0, false, fmt.Errorf("%w: Create settlement code=%d phase=%d revision=%d",
				ErrDurableRequestCapacity, result.Ledger.ResultCode, result.Ledger.Phase, result.Ledger.Revision)
		} else {
			applyErr = fmt.Errorf("%w: Create settlement code=%d phase=%d revision=%d",
				durableRequestLedgerRefusal(result.Ledger.ResultCode), result.Ledger.ResultCode, result.Ledger.Phase, result.Ledger.Revision)
		}
	}
	head, ack, applied, readErr := service.openHead(ctx, home, key.RequestKey, minimum)
	if readErr == nil && ack.Revision != 0 {
		_, ackErr := durableRequestAckOutcome(ack)
		return requestledger.HeadRecord{}, 0, false, ackErr
	}
	if readErr != nil || head.Revision == 0 {
		return requestledger.HeadRecord{}, 0, false, errors.Join(applyErr, readErr, ErrDurableRequestUnresolved)
	}
	if head.RequestDigest != requestledger.Digest(key.Digest) {
		return requestledger.HeadRecord{}, 0, false, fmt.Errorf("gateway: retained Create request digest mismatch: %w", ErrDurableRequestConflict)
	}
	return head, applied, false, nil
}

func durableRequestHeadMatchesMeasurement(
	head requestledger.HeadRecord,
	key DurableRequestLedgerKey,
	measurement durableRequestPlanMeasurement,
) bool {
	wantPages := uint64(measurement.PhysicalPages)
	if len(measurement.Inline) != 0 {
		wantPages = 0
	}
	return head.Key == key.RequestKey && head.RequestDigest == requestledger.Digest(key.Digest) &&
		head.PlanRoot == requestledger.Digest(measurement.Root) &&
		head.TotalPlanBytes == measurement.PlanBytes &&
		head.PlanPageCount == wantPages &&
		head.TerminalContractDigest == requestledger.Digest(measurement.contract.TerminalContractDigest) &&
		head.CatalogGeneration == measurement.contract.CatalogGeneration &&
		head.PlanBuildID == requestledger.Digest(measurement.contract.PlanBuildID) &&
		head.PlanBuildGeneration == measurement.contract.PlanningLeaseGeneration &&
		head.PlanningLeaseGeneration == measurement.contract.PlanningLeaseGeneration &&
		head.PlanningLeaseSpan == measurement.contract.PlanningLeaseSpan &&
		head.PlanningLeaseExpiryIndex > head.PlanningLeaseSpan
}

func (service *DurableRequestService) appendPlan(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key DurableRequestLedgerKey,
	head requestledger.HeadRecord,
	applied uint64,
	measurement durableRequestPlanMeasurement,
	program DurableRequestLogicalProgram,
) (requestledger.HeadRecord, uint64, error) {
	err := streamDurableRequestPlan(measurement, program, durableRequestPlanPageSinkFunc(
		func(ordinal uint32, raw []byte) error {
			if uint64(ordinal) < head.AppendedPageCount {
				return nil
			}
			if uint64(ordinal) != head.AppendedPageCount || head.Phase != requestledger.PhasePlanning {
				return ErrDurableRequestConflict
			}
			page, pageErr := requestledger.NewPlanPageData(head, uint64(ordinal), head.PageChain, raw)
			if pageErr != nil {
				return errors.Join(pageErr, ErrDurableRequestConflict)
			}
			seal := uint64(ordinal)+1 == head.PlanPageCount
			result, applyErr := service.ledger.ApplyCAS(ctx, home, key.RequestKey,
				DurableRequestLifecycleCAS{
					Operation:        requestledger.OperationAppendPages,
					ExpectedRevision: head.Revision, Revision: head.Revision + 1,
					Seal: seal, Head: head, PlanPages: []requestledger.PlanPageRecord{page},
				})
			minimum := applied
			if applyErr == nil {
				if result.Ledger.ResultCode == replicatedstate.ResultApplied {
					minimum = result.Applied
				} else {
					applyErr = durableRequestLedgerRefusal(result.Ledger.ResultCode)
				}
			}
			next, ack, nextApplied, readErr := service.openHead(ctx, home, key.RequestKey, minimum)
			if readErr == nil && ack.Revision != 0 {
				// Recovery expired and retired the request while its plan was
				// streaming: the definite outcome is not executed.
				_, ackErr := durableRequestAckOutcome(ack)
				return ackErr
			}
			if readErr != nil || next.Revision <= head.Revision ||
				next.AppendedPageCount <= head.AppendedPageCount ||
				!durableRequestHeadMatchesMeasurement(next, key, measurement) {
				return errors.Join(applyErr, readErr, ErrDurableRequestUnresolved)
			}
			head, applied = next, nextApplied
			return nil
		}))
	if err != nil {
		return requestledger.HeadRecord{}, 0, err
	}
	if head.Phase != requestledger.PhaseSealed || head.AppendedPageCount != head.PlanPageCount ||
		head.PageChain != head.PlanRoot {
		return requestledger.HeadRecord{}, 0, ErrDurableRequestUnresolved
	}
	return head, applied, nil
}

func (service *DurableRequestService) drive(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key DurableRequestLedgerKey,
	head requestledger.HeadRecord,
	applied uint64,
) (DurableRequestOutcome, error) {
	var waits int
	for {
		outcome, err := service.driveOnce(ctx, home, key, head, applied)
		if err != nil && durableRequestTransient(err) && service.canWaitOut(ctx) {
			// A group without a reachable leader, or a proposal whose outcome
			// this call could not learn, stops this drive but not the
			// request: every step is a CAS from the replicated head, so the
			// drive resumes from a fresh head read once a leader answers,
			// within the caller's deadline, exactly as recovery would.
			next, nextApplied, ackOutcome, done, waitErr := service.awaitHead(ctx, home, key, head, applied, waits, err)
			if done {
				return ackOutcome, waitErr
			}
			head, applied, waits = next, nextApplied, waits+1
			continue
		}
		var advanced *durableRequestAdvancedError
		// An identity conflict and every classified stall re-read the head;
		// only proven revision progress continues the drive.
		if !errors.As(err, &advanced) && !durableRequestStalled(err) {
			return outcome, err
		}
		minimumApplied, minimumRevision := applied, head.Revision
		if advanced != nil {
			minimumApplied, minimumRevision = max(applied, advanced.applied), advanced.revision
		}
		if ctx.Err() != nil {
			return DurableRequestOutcome{}, errors.Join(err, ctx.Err())
		}
		next, ack, nextApplied, readErr := service.openHead(ctx, home, key.RequestKey, minimumApplied)
		if readErr == nil && ack.Revision != 0 {
			return durableRequestAckOutcome(ack)
		}
		if readErr != nil || next.Key != head.Key || next.KeyDigest != head.KeyDigest ||
			next.RequestDigest != head.RequestDigest || next.PlanRoot != head.PlanRoot {
			return DurableRequestOutcome{}, errors.Join(err, readErr, ErrDurableRequestUnresolved)
		}
		if next.Revision >= minimumRevision && next.Revision > head.Revision {
			// Strict durable revision progress and the caller's deadline bound
			// this loop. Rebuild all execution state from the retained recipe,
			// never from the losing invocation's partially staged payload.
			head, applied, waits = next, nextApplied, 0
			continue
		}
		// No progress is visible yet. When another controller holds the
		// request (its execution pin, or the wave or terminal CAS this call
		// lost), the request is being advanced by someone else: follow it to
		// its terminal within the caller's deadline instead of reporting an
		// unknown outcome. Every re-drive re-reads the replicated head and is
		// a CAS, so following can neither skip nor repeat a step; the wait
		// between reads is pacing only.
		if !durableRequestAdvancedElsewhere(err) {
			return DurableRequestOutcome{}, errors.Join(err, ErrDurableRequestUnresolved)
		}
		if ctx.Done() == nil || durableRequestRecoveryAttempt(ctx) {
			// A context that can never end cannot bound following; a recovery
			// attempt reports what it saw and moves on to the next request.
			return DurableRequestOutcome{}, errors.Join(err, ErrDurableRequestUnresolved)
		}
		if waitErr := durableRequestFollowPause(ctx, waits); waitErr != nil {
			return DurableRequestOutcome{}, errors.Join(err, waitErr, ErrDurableRequestUnresolved)
		}
		waits++
		applied = max(applied, nextApplied)
	}
}

// durableRequestTransient reports an error after which the request can be
// driven again from its replicated head: no leader was reachable, or a
// proposal's outcome is unknown to this call. A refusal, a conflict and a
// stall are not transient.
func durableRequestTransient(err error) bool {
	return (errors.Is(err, ErrReplicatedLeader) || errors.Is(err, raftservice.ErrOutcomeUnknown)) &&
		!durableRequestStalled(err) && !errors.Is(err, ErrDurableRequestAcknowledged)
}

// canWaitOut reports whether this drive may wait for an unavailable group: a
// client call with a deadline. A recovery attempt reports and moves on, and a
// context that can never end cannot bound the wait.
func (service *DurableRequestService) canWaitOut(ctx context.Context) bool {
	_, bounded := ctx.Deadline()
	return bounded && !durableRequestRecoveryAttempt(ctx)
}

// awaitHead pauses, then re-reads the request head until it reads or ctx
// ends, starting from cause, the transient error that stopped the drive. done
// is set with the outcome to return: an acknowledged request's outcome, or an
// unresolved error when ctx ended, the read failed for another reason, or the
// head no longer names this request.
func (service *DurableRequestService) awaitHead(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key DurableRequestLedgerKey,
	head requestledger.HeadRecord,
	applied uint64,
	waits int,
	cause error,
) (requestledger.HeadRecord, uint64, DurableRequestOutcome, bool, error) {
	for {
		if waitErr := durableRequestFollowPause(ctx, waits); waitErr != nil {
			return head, applied, DurableRequestOutcome{}, true, errors.Join(cause, waitErr, ErrDurableRequestUnresolved)
		}
		waits++
		next, ack, nextApplied, readErr := service.openHead(ctx, home, key.RequestKey, applied)
		if readErr != nil {
			if durableRequestTransient(readErr) {
				cause = readErr
				continue
			}
			return head, applied, DurableRequestOutcome{}, true, errors.Join(cause, readErr, ErrDurableRequestUnresolved)
		}
		if ack.Revision != 0 {
			outcome, ackErr := durableRequestAckOutcome(ack)
			return head, applied, outcome, true, ackErr
		}
		if next.Key != head.Key || next.KeyDigest != head.KeyDigest ||
			next.RequestDigest != head.RequestDigest || next.PlanRoot != head.PlanRoot ||
			next.Revision < head.Revision {
			return head, applied, DurableRequestOutcome{}, true, errors.Join(cause, ErrDurableRequestUnresolved)
		}
		return next, max(applied, nextApplied), DurableRequestOutcome{}, false, nil
	}
}

// durableRequestAdvancedElsewhere reports an error that means another
// controller holds the request: its execution pin is held under a live lease,
// or the lease this call held was taken over. A lifecycle CAS lost to a newer
// revision is not here: the head read after it shows that revision, and a
// head that does not is an anomaly, not progress to wait for.
func durableRequestAdvancedElsewhere(err error) bool {
	var leaseAdvanced *durableExecutionPinAdvancedError
	return errors.Is(err, ErrDurableRequestPinHeld) || errors.As(err, &leaseAdvanced)
}

type durableRequestRecoveryAttemptKey struct{}

// withDurableRequestRecoveryAttempt marks ctx as a recovery driver's attempt.
// Such an attempt never follows another controller: it is not a client
// waiting for an outcome, and following would hold its range's pass.
func withDurableRequestRecoveryAttempt(ctx context.Context) context.Context {
	return context.WithValue(ctx, durableRequestRecoveryAttemptKey{}, true)
}

func durableRequestRecoveryAttempt(ctx context.Context) bool {
	marked, _ := ctx.Value(durableRequestRecoveryAttemptKey{}).(bool)
	return marked
}

// durableRequestFollowPause paces re-reads while another controller advances
// the request: 5 ms doubling to 250 ms, ending early with the caller's
// context. The decision to continue is always the head read that follows.
func durableRequestFollowPause(ctx context.Context, waits int) error {
	timer := time.NewTimer(min(5*time.Millisecond<<min(waits, 6), 250*time.Millisecond))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (service *DurableRequestService) driveOnce(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key DurableRequestLedgerKey,
	head requestledger.HeadRecord,
	applied uint64,
) (DurableRequestOutcome, error) {
	if head.Phase == requestledger.PhaseTerminal {
		terminal, _, err := service.readTerminal(ctx, home, key.RequestKey, applied)
		if err != nil {
			return DurableRequestOutcome{}, err
		}
		if !durableRequestTerminalMatchesKey(terminal, key, head.PlanRoot) {
			return DurableRequestOutcome{}, fmt.Errorf("gateway: retained terminal key/plan mismatch: %w", ErrDurableRequestConflict)
		}
		retirer, ok := service.pins.(DurableRequestExecutionPinRetirer)
		if ok {
			if head.SchemaPinReleaseCertificateDigest == (requestledger.Digest{}) {
				return DurableRequestOutcome{}, ErrDurableRequestUnresolved
			}
			execution, executionErr := service.openTerminalExecution(ctx, home, key, head, applied)
			if executionErr != nil {
				return DurableRequestOutcome{}, errors.Join(executionErr, ErrDurableRequestUnresolved)
			}
			if retireErr := retirer.RetireTerminal(ctx, execution); retireErr != nil {
				return DurableRequestOutcome{}, errors.Join(retireErr, ErrDurableRequestUnresolved)
			}
		}
		return durableRequestTypedOutcome(terminal)
	}
	if head.Phase != requestledger.PhaseSealed {
		return DurableRequestOutcome{}, ErrDurableRequestUnresolved
	}
	descriptor := DurableRequestPlanDescriptor{
		TotalBytes: head.TotalPlanBytes, Root: replication.Digest(head.PlanRoot),
	}
	if len(head.InlinePlan) != 0 {
		descriptor.Inline = head.InlinePlan
	} else if head.PlanPageCount > math.MaxUint32 {
		return DurableRequestOutcome{}, ErrDurableRequestBound
	} else {
		descriptor.PageCount = uint32(head.PlanPageCount)
	}
	source := durableRequestPlanPageSourceFunc(func(ordinal uint32) ([]byte, error) {
		row, err := service.ledger.ReadRow(ctx, home, DurableRequestLifecycleRead{
			Key: key.RequestKey, Kind: replicatedstate.RequestLedgerReadPlanPage,
			Ordinal: uint64(ordinal), MinimumApplied: max(uint64(1), applied),
		})
		if err != nil || !row.Found || row.Kind != replicatedstate.RequestLedgerReadPlanPage {
			return nil, errors.Join(err, ErrDurableRequestUnresolved)
		}
		return row.PlanPage.Data, nil
	})
	reader, err := openDurableRequestRecipeStream(key, descriptor, source)
	if err != nil {
		return DurableRequestOutcome{}, err
	}
	recipe := DurableRequestRecipe{
		CatalogGeneration: reader.CatalogGeneration, Identity: reader.Identity,
		Contract: reader.Contract, Tenant: bytes.Clone(reader.Tenant),
		KeyDigest: reader.KeyDigest, RequestID: reader.RequestID,
		RequestDigest: reader.RequestDigest, TargetCount: reader.TargetCount,
		TargetStream: reader, ResumeRevision: head.Revision,
	}
	execution, err := NewDurableRequestTypedExecutionContext(home, key, recipe)
	if err != nil {
		return DurableRequestOutcome{}, err
	}
	route, acquire, lease, err := service.pins.AcquireOrRecover(ctx, execution)
	if err != nil {
		return DurableRequestOutcome{}, fmt.Errorf("gateway: execution pin acquire/recover: %w", err)
	}
	execution, err = BindDurableRequestExecutionPin(execution, route, acquire, lease)
	if err != nil {
		return DurableRequestOutcome{}, fmt.Errorf("gateway: execution pin binding: %w", err)
	}
	terminal, runErr := service.runner.RunTyped(ctx, execution)
	if runErr == nil {
		if !durableRequestTerminalMatchesKey(terminal.Terminal, key, head.PlanRoot) {
			return DurableRequestOutcome{}, ErrDurableRequestConflict
		}
		retirer, ok := service.pins.(DurableRequestExecutionPinRetirer)
		if !ok {
			return DurableRequestOutcome{}, ErrDurableRequestUnresolved
		}
		if retireErr := retirer.RetireTerminal(ctx, execution); retireErr != nil {
			return DurableRequestOutcome{}, errors.Join(retireErr, ErrDurableRequestUnresolved)
		}
		outcome, err := durableRequestTypedOutcome(terminal.Terminal)
		if err == nil && !outcome.Committed {
			outcome.AbortRefusal = terminal.AbortRefusal
		}
		return outcome, err
	}
	var advanced *durableRequestAdvancedError
	if errors.As(runErr, &advanced) {
		return DurableRequestOutcome{}, runErr
	}
	after, ack, nextApplied, readErr := service.openHead(ctx, home, key.RequestKey, applied)
	if readErr == nil && ack.Revision != 0 {
		return durableRequestAckOutcome(ack)
	}
	if readErr == nil && after.Phase == requestledger.PhaseTerminal {
		return service.drive(ctx, home, key, after, nextApplied)
	}
	return DurableRequestOutcome{}, errors.Join(runErr, readErr, ErrDurableRequestUnresolved)
}

func (service *DurableRequestService) openTerminalExecution(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key DurableRequestLedgerKey,
	head requestledger.HeadRecord,
	applied uint64,
) (DurableRequestTypedExecutionContext, error) {
	descriptor := DurableRequestPlanDescriptor{
		TotalBytes: head.TotalPlanBytes, Root: replication.Digest(head.PlanRoot),
	}
	if len(head.InlinePlan) != 0 {
		descriptor.Inline = head.InlinePlan
	} else if head.PlanPageCount > math.MaxUint32 {
		return DurableRequestTypedExecutionContext{}, ErrDurableRequestBound
	} else {
		descriptor.PageCount = uint32(head.PlanPageCount)
	}
	source := durableRequestPlanPageSourceFunc(func(ordinal uint32) ([]byte, error) {
		row, err := service.ledger.ReadRow(ctx, home, DurableRequestLifecycleRead{
			Key: key.RequestKey, Kind: replicatedstate.RequestLedgerReadPlanPage,
			Ordinal: uint64(ordinal), MinimumApplied: max(uint64(1), applied),
		})
		if err != nil || !row.Found || row.Kind != replicatedstate.RequestLedgerReadPlanPage {
			return nil, errors.Join(err, ErrDurableRequestUnresolved)
		}
		return row.PlanPage.Data, nil
	})
	reader, err := openDurableRequestRecipeStream(key, descriptor, source)
	if err != nil {
		return DurableRequestTypedExecutionContext{}, err
	}
	return NewDurableRequestTypedExecutionContext(home, key, DurableRequestRecipe{
		CatalogGeneration: reader.CatalogGeneration, Identity: reader.Identity,
		Contract: reader.Contract, Tenant: bytes.Clone(reader.Tenant),
		KeyDigest: reader.KeyDigest, RequestID: reader.RequestID,
		RequestDigest: reader.RequestDigest, TargetCount: reader.TargetCount,
		TargetStream: reader, ResumeRevision: head.Revision,
	})
}

func (service *DurableRequestService) readTerminal(
	ctx context.Context,
	home DurableRequestLedgerHome,
	key requestledger.RequestKey,
	minimum uint64,
) (requestledger.TerminalRecord, uint64, error) {
	row, err := service.ledger.ReadRow(ctx, home, DurableRequestLifecycleRead{
		Key: key, Kind: replicatedstate.RequestLedgerReadTerminal,
		MinimumApplied: max(uint64(1), minimum),
	})
	if err != nil || !row.Found || row.Kind != replicatedstate.RequestLedgerReadTerminal {
		return requestledger.TerminalRecord{}, 0, errors.Join(err, ErrDurableRequestUnresolved)
	}
	return row.Terminal, row.Applied, nil
}

func durableRequestTerminalMatchesKey(
	terminal requestledger.TerminalRecord,
	key DurableRequestLedgerKey,
	planRoot requestledger.Digest,
) bool {
	keyDigest, err := requestledger.KeyDigest(key.RequestKey)
	return err == nil && planRoot != (requestledger.Digest{}) &&
		terminal.KeyDigest == keyDigest &&
		terminal.RequestDigest == requestledger.Digest(key.Digest) &&
		terminal.PlanRoot == planRoot
}

func durableRequestTypedOutcome(terminal requestledger.TerminalRecord) (DurableRequestOutcome, error) {
	result, err := OpenDurableRequestResult(terminal.Result)
	if err != nil || terminal.AckToken == (requestledger.AckToken{}) ||
		terminal.ResultDigest != requestledger.ResultDigest(terminal.Result) ||
		result.CatalogGeneration != terminal.CatalogGeneration ||
		result.TerminalContractDigest != replication.Digest(terminal.TerminalContractDigest) {
		return DurableRequestOutcome{}, errors.Join(err, ErrDurableRequestConflict)
	}
	return DurableRequestOutcome{
		ReplicatedTransactionResult: ReplicatedTransactionResult{
			ID: result.Transaction, Committed: result.Committed, AffectedRows: result.AffectedRows,
			CommitTimestamp: result.CommitTimestamp,
		},
		CatalogGeneration: result.CatalogGeneration, ShardsFanned: int(result.ShardsFanned),
		Result: bytes.Clone(result.Payload), TerminalRevision: terminal.Revision,
		ResultDigest: replication.Digest(terminal.ResultDigest),
		AckToken:     DurableRequestAckToken(terminal.AckToken),
	}, nil
}
