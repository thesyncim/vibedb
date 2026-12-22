package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

var ErrDurableSQLRequest = errors.New("gateway: durable RF3 SQL request is unavailable")

// ErrDurableSQLNotAdmitted proves this invocation did not attempt ledger
// admission. It is not proof that an earlier invocation with the same identity
// was never admitted; recovery must always retain that earlier identity.
var ErrDurableSQLNotAdmitted = errors.New("gateway: SQL request was not admitted by this invocation")
var ErrDurableSQLAborted = errors.New("gateway: durable SQL transaction aborted")

// ErrDurableSQLAdmissionBackpressure is a definite refusal of the fused ledger
// Create because the request ledger's byte budget is full. Admission was
// attempted and refused; no request state exists, so the client may retry the
// statement. PostgreSQL clients see SQLSTATE 53000 (insufficient_resources).
var ErrDurableSQLAdmissionBackpressure error = &durableSQLStateError{
	message: "gateway: durable SQL request refused by request-ledger capacity; nothing was admitted, retry later",
	state:   "53000",
}

// ErrDurableSQLExpired is the definite outcome of a coordinated request whose
// planning lease passed before its plan was sealed: recovery settled it as not
// executed, and nothing was applied. The identity is spent (its issuer
// sequence was admitted), so the caller retries the statement under the next
// sequence. PostgreSQL clients see SQLSTATE 40001 (serialization_failure), the
// class clients retry.
var ErrDurableSQLExpired error = &durableSQLStateError{
	message: "gateway: durable SQL request expired before execution; nothing was applied, retry",
	state:   "40001",
}

// durableSQLDefinite marks a durable request that recovery settled as not
// executed with the SQL lane's definite, retryable class.
func durableSQLDefinite(err error) error {
	if errors.Is(err, ErrDurableRequestExpired) && !errors.Is(err, ErrDurableSQLExpired) {
		return errors.Join(ErrDurableSQLExpired, err)
	}
	return err
}

type durableSQLStateError struct{ message, state string }

func (err *durableSQLStateError) Error() string    { return err.message }
func (err *durableSQLStateError) SQLState() string { return err.state }

const durableSQLAbortDiagnosticEnvironment = "VIBEDB_RF3_DIAGNOSTIC_ABORT_REASON"
const durableSQLAbortDiagnosticTableEnvironment = "VIBEDB_RF3_DIAGNOSTIC_ABORT_TABLE"

// DurableSQLAbortError carries the exact replicated result which durably
// rejected a prepared direct write. Callers must distinguish retryable intent
// and transaction-control conflicts from permanent row precondition failures.
type DurableSQLAbortError struct {
	ResultCode uint32
	Refusal    replicatedstate.MutationRefusal
	HasRefusal bool
}

func (err *DurableSQLAbortError) Error() string {
	if err == nil {
		return ErrDurableSQLAborted.Error()
	}
	if os.Getenv(durableSQLAbortDiagnosticEnvironment) == "1" {
		return fmt.Sprintf("%s: VIBEDB_RF3_DIRECT_ABORT result_code=%d", ErrDurableSQLAborted, err.ResultCode)
	}
	return ErrDurableSQLAborted.Error()
}

func (*DurableSQLAbortError) Unwrap() error { return ErrDurableSQLAborted }

// DurableSQLAbortResultCode returns the typed replicated result code retained
// by an abort error. An untyped sentinel is terminal and must not be retried.
func DurableSQLAbortResultCode(err error) (uint32, bool) {
	var abort *DurableSQLAbortError
	if !errors.As(err, &abort) || abort == nil {
		return 0, false
	}
	return abort.ResultCode, true
}

// DurableSQLAbortRefusal returns the advisory replica MutationRefusal carried
// by an abort error, if present.
func DurableSQLAbortRefusal(err error) (replicatedstate.MutationRefusal, bool) {
	var abort *DurableSQLAbortError
	if !errors.As(err, &abort) || abort == nil || !abort.HasRefusal {
		return replicatedstate.MutationRefusal{}, false
	}
	return abort.Refusal, true
}

func durableSQLAborted(resultCode uint32) error {
	return &DurableSQLAbortError{ResultCode: resultCode}
}

func durableSQLAbortedWithRefusal(resultCode uint32, refusal replicatedstate.MutationRefusal, hasRefusal bool) error {
	return &DurableSQLAbortError{ResultCode: resultCode, Refusal: refusal, HasRefusal: hasRefusal}
}

// DurableSQLExecutionMode fixes the consensus protocol for one durable issuer
// lane. Direct and coordinated lanes require independent sequence counters.
type DurableSQLExecutionMode uint8

const (
	// DurableSQLLegacyAuto is only for recovery of pre-mode durable outboxes.
	DurableSQLLegacyAuto DurableSQLExecutionMode = iota
	DurableSQLDirectOnly
	DurableSQLCoordinated
)

// ErrDurableSQLDirectIneligible accompanies ErrDurableSQLNotAdmitted when a
// direct-only request cannot be lowered without entering the request ledger.
var ErrDurableSQLDirectIneligible = errors.New("gateway: SQL request requires coordinated execution")

// ErrReturnDocsUnavailable reports that a committed single-request write used
// the replica ReturnDoc sidecar, but the row exceeded the bounded sidecar cap
// or all shard sidecar slots were busy.
var ErrReturnDocsUnavailable = errors.New("gateway: returned row document exceeded replica sidecar bounds")

type DurableSQLRequestExecutorOptions struct {
	LocalCommit    DirectCommitLookup
	Planner        *Executor
	ReplicatedData *ReplicatedExecutor
	Requests       *DurableRequestService
	// RecoveryLease is the recovery lease every coordinator record of the
	// executor's requests carries; it must be positive.
	RecoveryLease     time.Duration
	PlanningLeaseSpan uint64
	// SingleTargetFastPath enables explicit direct execution and prepared
	// recipes. Execute itself always uses the coordinated issuer domain.
	SingleTargetFastPath bool
}

// DurableSQLRequestExecutor is the production composition boundary from one
// authenticated structured request to the fused request-ledger Create and the
// typed distributed runner. It has no legacy orchestrator or local registry.
type DurableSQLRequestExecutor struct {
	localCommit       DirectCommitLookup
	planner           *Executor
	data              *ReplicatedExecutor
	requests          *DurableRequestService
	recoveryLease     time.Duration
	planningLeaseSpan uint64
	singleFast        bool
}

type DurableSQLRequestResult struct {
	Key              DurableRequestLedgerKey
	Result           *Result
	TerminalRevision uint64
	ResultDigest     replication.Digest
	AckToken         DurableRequestAckToken
	// Direct is terminal in the target group itself and therefore has no
	// request-ledger ACK capability or terminal-ledger revision.
	Direct bool
}

func NewDurableRequestLedgerKey(
	key requestledger.RequestKey,
	requestDigest replication.Digest,
) (DurableRequestLedgerKey, error) {
	result := DurableRequestLedgerKey{RequestKey: key, Digest: requestDigest}
	if !validDurableRequestLedgerKey(result) {
		return DurableRequestLedgerKey{}, ErrDurableSQLRequest
	}
	return result, nil
}

func NewDurableSQLRequestExecutor(
	options DurableSQLRequestExecutorOptions,
) (*DurableSQLRequestExecutor, error) {
	if options.Planner == nil || options.Planner.catalog == nil ||
		options.ReplicatedData == nil || options.Requests == nil ||
		options.RecoveryLease <= 0 ||
		options.PlanningLeaseSpan == 0 ||
		options.PlanningLeaseSpan > requestledger.MaxPlanningLeaseSpan {
		return nil, ErrDurableSQLRequest
	}
	return &DurableSQLRequestExecutor{
		localCommit: options.LocalCommit,
		planner:     options.Planner, data: options.ReplicatedData, requests: options.Requests,
		recoveryLease: options.RecoveryLease, planningLeaseSpan: options.PlanningLeaseSpan,
		singleFast: options.SingleTargetFastPath,
	}, nil
}

func (executor *DurableSQLRequestExecutor) Execute(
	ctx context.Context,
	requestKey requestledger.RequestKey,
	tenant []byte,
	queries []Query,
) (DurableSQLRequestResult, error) {
	// An unqualified issuer may mix SQL shapes. Keep all its sequences in the
	// ledger; direct callers must explicitly own an independent issuer lane.
	return executor.ExecuteMode(ctx, requestKey, tenant, queries, DurableSQLCoordinated)
}

// ExecuteMode never silently switches a direct-only request into the ledger.
// Persist mode with the caller's identity before its first invocation. An
// unknown outcome must be recovered in that original mode.
func (executor *DurableSQLRequestExecutor) ExecuteMode(
	ctx context.Context, requestKey requestledger.RequestKey, tenant []byte,
	queries []Query, mode DurableSQLExecutionMode,
) (result DurableSQLRequestResult, err error) {
	started := time.Now()
	admitted := false
	defer func() {
		if err == nil && executor != nil && executor.planner != nil {
			executor.planner.metrics.ObserveWriteLatency(time.Since(started))
		}
		if err != nil && !admitted {
			err = errors.Join(ErrDurableSQLNotAdmitted, err)
		}
	}()
	if executor == nil || ctx == nil || executor.planner == nil || executor.data == nil ||
		executor.requests == nil || mode > DurableSQLCoordinated || !requestKey.Valid() || len(tenant) == 0 || len(queries) == 0 ||
		requestledger.Digest(sha256.Sum256(tenant)) != requestKey.TenantDigest {
		return DurableSQLRequestResult{}, ErrDurableSQLRequest
	}
	if executor.planner.resourceGuard != nil {
		if err := executor.planner.resourceGuard.AdmitWrite(); err != nil {
			return DurableSQLRequestResult{}, err
		}
	}
	profile, err := executor.profile(queries)
	if err != nil {
		return DurableSQLRequestResult{}, err
	}
	if err := validateQueryBatchAdmission(queries, profile); err != nil {
		return DurableSQLRequestResult{}, err
	}
	if err := validateTypedQueries(ctx, queries); err != nil {
		return DurableSQLRequestResult{}, err
	}
	key, err := NewDurableRequestLedgerKey(requestKey, replicatedSQLTransactionRequestDigest(queries))
	if err != nil {
		return DurableSQLRequestResult{}, err
	}
	opctx, cancel := tightenTimeout(ctx, profile.GlobalDeadline)
	defer cancel()
	var lease catalogLease
	var home DurableRequestLedgerHome
	var targets []ReplicatedTransactionTarget
	var handled bool
	refreshedMiss := false
	for {
		if contextErr := context.Cause(opctx); contextErr != nil {
			return DurableSQLRequestResult{}, contextErr
		}
		lease = executor.planner.catalog.pinCurrent()
		if lease.snapshot == nil || lease.generation == 0 {
			lease.release()
			return DurableSQLRequestResult{}, ErrNoCatalog
		}
		home, err = executor.requests.home(key)
		if err != nil {
			lease.release()
			return DurableSQLRequestResult{}, err
		}
		if home.TopologyGeneration > lease.generation &&
			executor.planner.catalog.Current().Generation() >= home.TopologyGeneration {
			// The ledger directory follows the catalog's current generation,
			// so a publication between the pin and the lookup leaves it one
			// step ahead. Pin the generation it follows and plan there.
			lease.release()
			continue
		}
		if home.TopologyGeneration != lease.generation {
			lease.release()
			return DurableSQLRequestResult{}, fmt.Errorf("gateway: SQL catalog generation %d differs from ledger topology %d: %w",
				lease.generation, home.TopologyGeneration, ErrDurableRequestConflict)
		}
		targets, handled, err = executor.planner.planReplicatedSQLTransactionWithData(
			opctx, lease.snapshot, queries, profile, executor.data,
		)
		if provesCatalogBehind(err) {
			// A replica refused the planning read because it applied a route
			// this catalog does not publish yet; nothing was admitted. Wait for
			// the publication that covers it and plan the statement again.
			lease.release()
			if _, waitErr := awaitReplicatedRouteConvergence(
				opctx, executor.planner.catalog, executor.planner.refresh, err,
			); waitErr != nil {
				err = waitErr
				lease = catalogLease{}
				break
			}
			continue
		}
		if !errors.Is(err, ErrTableNotPlaced) || refreshedMiss {
			break
		}
		refreshedMiss = true
		staleGeneration := lease.generation
		lease.release()
		if refreshErr := executor.planner.refreshAfterCatalogMiss(opctx, staleGeneration); refreshErr != nil {
			// Keep the existing lowering-failure replay path intact. The
			// request may already have a retained terminal recipe even when
			// this process still has stale table metadata; refresh failure
			// must never turn that recoverable identity into a new refusal.
			err = preserveCatalogMiss(err, refreshErr)
			break
		}
	}
	defer lease.release()
	if err == nil && handled && len(targets) == 0 {
		// An exact retry of an already-committed non-PK UPDATE/DELETE or
		// INSERT ... SELECT may now match zero rows in Phase 1. Check the
		// read-only request ledger before short-circuiting so retries return
		// their authentic committed outcome while fresh 0-row matches still
		// emit zero Raft proposals.
		replayResult, found, replayErr := executor.Replay(opctx, key)
		if found {
			admitted = true
			return replayResult, replayErr
		}
		if replayErr != nil {
			return DurableSQLRequestResult{}, fmt.Errorf(
				"gateway: durable SQL replay: %w", errors.Join(replayErr, ErrDurableSQLRequest),
			)
		}
		return DurableSQLRequestResult{
			Key:    key,
			Direct: true,
			Result: &Result{
				Kind:         shardservice.ResponseCompletion,
				RowsAffected: 0,
				RouteKind:    distribution.RouteTargeted,
				Generation:   lease.generation,
			},
		}, nil
	}
	if err != nil || !handled || len(targets) == 0 {
		if err != nil {
			// Planning happens before the fused ledger Create. An exact retry can
			// therefore observe its own prepared intent or a committed row whose
			// computed UPDATE now evaluates differently. Recover the authenticated
			// retained recipe on every lowering failure; no matching record leaves
			// the original refusal authoritative.
			result, found, replayErr := executor.Replay(opctx, key)
			if found {
				admitted = true
				return result, replayErr
			}
			err = errors.Join(err, replayErr)
		}
		return DurableSQLRequestResult{}, fmt.Errorf("gateway: durable SQL lowering: %w", errors.Join(err, ErrDurableSQLRequest))
	}
	if contextErr := context.Cause(opctx); contextErr != nil {
		return DurableSQLRequestResult{}, contextErr
	}
	if mode != DurableSQLCoordinated && executor.singleFast && key.IssuerSequence != 0 &&
		directSQLMutationEligible(queries, targets) {
		admitted = true
		direct, directErr := executor.executeDirect(
			opctx, key, tenant, lease.generation, targets[0], false,
		)
		if direct.Result != nil && !direct.duplicate {
			executor.observeMutationPressure(lease.snapshot, targets)
		}
		if directErr != nil {
			if errors.Is(directErr, ErrReplicatedTransactionConflict) {
				return direct.DurableSQLRequestResult, fmt.Errorf(
					"gateway: direct SQL execution: %w", durableSQLAbortedWithRefusal(direct.resultCode, direct.refusal, direct.hasRefusal),
				)
			}
			return DurableSQLRequestResult{}, fmt.Errorf("gateway: direct SQL execution: %w", directErr)
		}
		if direct.Result != nil && len(direct.returnDocs) > 0 {
			if docs, ok := decodeReturnDocsInto(nil, direct.returnDocs); ok {
				direct.Result.ReturningDocs = docs
			} else {
				return DurableSQLRequestResult{}, fmt.Errorf("gateway: direct SQL execution: %w", ErrReturnDocsUnavailable)
			}
		} else if targets[0].NeedsReturnDocs && direct.Result != nil && direct.Result.RowsAffected > 0 {
			return DurableSQLRequestResult{}, fmt.Errorf("gateway: direct SQL execution: %w", ErrReturnDocsUnavailable)
		} else if direct.Result != nil && len(targets[0].ReturningDocs) > 0 {
			direct.Result.ReturningDocs = targets[0].ReturningDocs
		}
		return direct.DurableSQLRequestResult, nil
	}
	if mode == DurableSQLDirectOnly {
		return DurableSQLRequestResult{}, ErrDurableSQLDirectIneligible
	}
	if contextErr := context.Cause(opctx); contextErr != nil {
		return DurableSQLRequestResult{}, contextErr
	}
	program, err := BuildDurableRequestLogicalProgram(DurableRequestLogicalProgramBuild{
		Home: home, Key: key, Tenant: tenant, CatalogGeneration: lease.generation,
		RecoveryLease:           int64(executor.recoveryLease),
		PlanningLeaseSpan:       executor.planningLeaseSpan,
		PlanningLeaseGeneration: home.TopologyGeneration,
		PinEpoch:                home.TopologyGeneration, Targets: targets,
		MembershipStable: true,
	})
	if err != nil {
		return DurableSQLRequestResult{}, fmt.Errorf("gateway: durable SQL program construction: %w", err)
	}
	if contextErr := context.Cause(opctx); contextErr != nil {
		return DurableSQLRequestResult{}, contextErr
	}
	request := DurableRequest{Key: key, Program: program}
	// Execution memory is reserved before Create, so overload that outlasts
	// the deadline refuses the request before admission instead of leaving
	// an admitted request unknown.
	grant, grantErr := acquireDurableRequestStreamBytes(opctx, durableRequestProgramDemand(program))
	if grantErr != nil {
		return DurableSQLRequestResult{}, fmt.Errorf("gateway: durable SQL admission: %w",
			errors.Join(grantErr, ErrDurableSQLNotAdmitted))
	}
	reserved := true
	defer func() {
		if reserved {
			grant.Release()
		}
	}()
	admitted = true // Even an unsuccessful Begin can have an unknown outcome.
	begin, err := executor.requests.Begin(opctx, request)
	if errors.Is(err, ErrDurableRequestCapacity) {
		return DurableSQLRequestResult{}, fmt.Errorf("gateway: durable SQL admission: %w",
			errors.Join(ErrDurableSQLAdmissionBackpressure, err))
	}
	if err != nil {
		return DurableSQLRequestResult{}, fmt.Errorf("gateway: durable SQL admission: %w", durableSQLDefinite(err))
	}
	var outcome DurableRequestOutcome
	if begin.ProgramMatches {
		// The fused Create is the one logical admission point for a caller
		// request. Sample its already-grouped shard targets only for the
		// successful creator: request retries and transaction recovery waves must
		// not amplify hot-shard pressure.
		if begin.Created {
			executor.observeMutationPressure(lease.snapshot, targets)
		}
		outcome, err = executor.requests.executeBegun(opctx, request, begin, true)
	} else {
		// Replay reserves its own execution memory.
		grant.Release()
		reserved = false
		var found bool
		outcome, found, err = executor.requests.Replay(opctx, key)
		if err == nil && !found {
			err = ErrDurableRequestUnresolved
		}
	}
	if err != nil {
		return DurableSQLRequestResult{}, fmt.Errorf("gateway: durable SQL execution (matching plan=%t): %w", begin.ProgramMatches, durableSQLDefinite(err))
	}
	res, resErr := executor.result(key, outcome)
	if resErr == nil && res.Result != nil && len(targets) > 0 && len(targets[0].ReturningDocs) > 0 {
		res.Result.ReturningDocs = targets[0].ReturningDocs
	}
	return res, resErr
}

type directSQLRequestResult struct {
	DurableSQLRequestResult
	duplicate  bool
	resultCode uint32
	refusal    replicatedstate.MutationRefusal
	hasRefusal bool
	returnDocs []byte
}

func (executor *DurableSQLRequestExecutor) executeDirect(
	ctx context.Context,
	key DurableRequestLedgerKey,
	tenant []byte,
	catalogGeneration uint64,
	target ReplicatedTransactionTarget,
	priorUnknown bool,
) (directSQLRequestResult, error) {
	request := ReplicatedDirectMutation{
		Key: key.RequestKey, RequestDigest: key.Digest, Tenant: tenant, Target: target,
	}
	var direct ReplicatedDirectMutationResult
	var err error
	recoveryAttempted := priorUnknown
	if priorUnknown {
		catalogGeneration, request, direct, err = executor.retryDirectOutcome(
			ctx, request, catalogGeneration,
		)
	} else {
		direct, err = executor.data.DirectMutate(ctx, request)
		if errors.Is(err, raftservice.ErrOutcomeUnknown) {
			diagnoseDirectSQLRecovery(request, direct, key, false, err)
			originalErr := err
			recoveryAttempted = true
			catalogGeneration, request, direct, err = executor.retryDirectOutcome(
				ctx, request, catalogGeneration,
			)
			if err != nil {
				err = errors.Join(originalErr, err)
			}
		}
	}
	diagnoseDirectSQLRecovery(request, direct, key, recoveryAttempted, err)
	if direct.ID == (distributedtxn.ID{}) {
		return directSQLRequestResult{}, err
	}
	result := directSQLRequestResult{
		DurableSQLRequestResult: DurableSQLRequestResult{
			Key: key, Direct: true,
			Result: &Result{
				Kind: shardservice.ResponseCompletion, RowsAffected: direct.AffectedRows,
				TransactionID: replication.ID128(direct.ID), RouteKind: distribution.RouteTargeted,
				Generation: catalogGeneration, ShardsFanned: 1, Retries: direct.Retries,
			},
		},
		duplicate: direct.Duplicate, resultCode: direct.ResultCode,
		refusal: direct.Refusal, hasRefusal: direct.HasRefusal,
		returnDocs: direct.ReturnDocs,
	}
	if executor.planner != nil {
		executor.planner.metrics.observeRoute(distribution.RouteTargeted, 1, ScatterNone)
	}
	return result, err
}

// diagnoseDirectSQLRecovery emits only outcome-unknown and deterministic
// transaction outcomes for one opt-in distribution. It is an error-path
// aid for a retained request identity; the ordinary successful SQL path does
// not inspect or format the diagnostic fields.
func diagnoseDirectSQLRecovery(
	request ReplicatedDirectMutation,
	direct ReplicatedDirectMutationResult,
	key DurableRequestLedgerKey,
	priorUnknown bool,
	err error,
) {
	if !errors.Is(err, raftservice.ErrOutcomeUnknown) &&
		(direct.ResultCode == 0 || direct.Committed) {
		return
	}
	if os.Getenv(durableSQLAbortDiagnosticEnvironment) != "1" {
		return
	}
	table := os.Getenv(durableSQLAbortDiagnosticTableEnvironment)
	if table == "" || !strings.Contains(string(request.Target.Route.Distribution), table) {
		return
	}
	route := request.Target.Route
	fence := route.Command
	planDigest, _ := replication.TransactionMutationDigest(request.Target.Batches)
	fmt.Fprintf(os.Stderr,
		"VIBEDB_RF3_DIRECT_SQL_OUTCOME time=%s distribution=%s issuer_sequence=%d request_id=%x issuer_epoch=%d issuer_lane=%x prior_unknown=%t group=%v allocation_generation=%d replica_set=%d ownership=%d routing=%d route_generation=%d schema_generation=%d request_digest=%x plan_digest=%x transaction_id=%x result_code=%d applied=%d committed=%t duplicate=%t error=%q\n",
		time.Now().UTC().Format(time.RFC3339Nano), route.Distribution,
		key.IssuerSequence, key.Request, key.IssuerEpoch, key.IssuerLane, priorUnknown,
		route.Group, route.AllocationGeneration, fence.ReplicaSetVersion, fence.OwnershipEpoch,
		fence.RoutingVersion, fence.RouteGeneration, fence.SchemaGeneration, request.RequestDigest, planDigest,
		direct.ID, direct.ResultCode, direct.Applied, direct.Committed, direct.Duplicate, err)
}

func directSQLMutationEligible(
	queries []Query,
	targets []ReplicatedTransactionTarget,
) bool {
	if len(queries) != 1 || len(targets) != 1 || len(targets[0].Batches) != 1 {
		return false
	}
	mutations := targets[0].Batches[0].Mutations
	if len(mutations) == 0 {
		return false
	}
	for index := range mutations {
		switch mutations[index].Kind {
		case replication.MutationPut, replication.MutationPutAbsentOrEqual,
			replication.MutationDelete, replication.MutationPutAbsent, replication.MutationPutIfAbsent,
			replication.MutationPutConflict, replication.MutationJSONInt64Delta:
		default:
			return false
		}
	}
	if containsFoldASCII(queries[0].SQL, "SELECT") || containsFoldASCII(queries[0].SQL, "RETURNING") {
		// Without the catalog, an INSERT without a column list does not parse.
		statement, err := sqlast.ParseStatement(queries[0].SQL)
		if err != nil || statement.Kind == sqlast.KindInsert && statement.Insert != nil &&
			(statement.Insert.Source != nil || (statement.Insert.Returning != nil && statement.Insert.HasConflictAction())) {
			return false
		}
	}
	return true
}

// containsFoldASCII reports whether s contains upper (an all-uppercase ASCII
// needle) using ASCII case-folding with zero allocations.
func containsFoldASCII(s, upper string) bool {
	n := len(upper)
	if n == 0 {
		return true
	}
	if len(s) < n {
		return false
	}
	firstUpper := upper[0]
	firstLower := firstUpper
	if firstUpper >= 'A' && firstUpper <= 'Z' {
		firstLower = firstUpper + ('a' - 'A')
	}
	limit := len(s) - n
	for i := 0; i <= limit; i++ {
		c := s[i]
		if c != firstUpper && c != firstLower {
			continue
		}
		match := true
		for j := 1; j < n; j++ {
			b := s[i+j]
			if b >= 'a' && b <= 'z' {
				b -= 'a' - 'A'
			}
			if b != upper[j] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

// ReplayRequest resolves retained caller bytes before any new planning. A
// committed INSERT may now conflict with its own row; replay must not replan it.
func (executor *DurableSQLRequestExecutor) ReplayRequest(ctx context.Context, requestKey requestledger.RequestKey, queries []Query) (DurableSQLRequestResult, bool, error) {
	if executor == nil || ctx == nil || !requestKey.Valid() {
		return DurableSQLRequestResult{}, false, ErrDurableSQLRequest
	}
	if err := validateDurableSQLReplayAdmission(queries); err != nil {
		return DurableSQLRequestResult{}, false, err
	}
	key, err := NewDurableRequestLedgerKey(requestKey, replicatedSQLTransactionRequestDigest(queries))
	if err != nil {
		return DurableSQLRequestResult{}, false, err
	}
	return executor.Replay(ctx, key)
}

// ReplayRequestWithTenant reconstructs the terminal one-group command after a
// gateway or client-outbox restart. The direct command is a pure function of
// the authenticated request identity, caller digest, route, and replay-stable
// canonical mutation, so no gateway-local session state is required.
func (executor *DurableSQLRequestExecutor) ReplayRequestWithTenant(
	ctx context.Context,
	requestKey requestledger.RequestKey,
	tenant []byte,
	queries []Query,
) (DurableSQLRequestResult, bool, error) {
	if executor == nil || ctx == nil || !executor.singleFast || !requestKey.Valid() ||
		len(tenant) == 0 || requestledger.Digest(sha256.Sum256(tenant)) != requestKey.TenantDigest {
		return executor.ReplayRequest(ctx, requestKey, queries)
	}
	if err := validateDurableSQLReplayAdmission(queries); err != nil {
		return DurableSQLRequestResult{}, false, err
	}
	key, err := NewDurableRequestLedgerKey(requestKey, replicatedSQLTransactionRequestDigest(queries))
	if err != nil {
		return DurableSQLRequestResult{}, false, err
	}
	profile, err := executor.profile(queries)
	if err != nil {
		return DurableSQLRequestResult{}, false, err
	}
	if err = validateQueryBatchAdmission(queries, profile); err != nil {
		return DurableSQLRequestResult{}, false, err
	}
	opctx, cancel := tightenTimeout(ctx, profile.GlobalDeadline)
	defer cancel()
	lease := executor.planner.catalog.pinCurrent()
	if lease.snapshot == nil || lease.generation == 0 {
		return DurableSQLRequestResult{}, false, ErrNoCatalog
	}
	defer lease.release()
	// Reconstruct the same committed-preimage lowering used by the prepared
	// direct lane. In particular, JID1/JID2 integer deltas must survive a gateway
	// restart as the same operation descriptor; replanning through the old
	// linearizable path would manufacture a different digest-guarded command
	// after the row had already changed.
	targets, handled, planErr := executor.planner.planReplicatedSQLTransactionWithDataMode(
		opctx, lease.snapshot, queries, profile, executor.data,
		replicatedSQLCommittedLeaderPreimage,
	)
	if errors.Is(planErr, errPreparedDirectFallback) {
		targets, handled, planErr = executor.planner.planReplicatedSQLTransactionWithData(
			opctx, lease.snapshot, queries, profile, executor.data,
		)
	}
	if planErr != nil || !handled || key.IssuerSequence == 0 ||
		!directSQLMutationEligible(queries, targets) {
		return executor.Replay(opctx, key)
	}
	direct, directErr := executor.executeDirect(
		opctx, key, tenant, lease.generation, targets[0], false,
	)
	if direct.Result == nil || direct.Result.TransactionID == (replication.ID128{}) {
		return DurableSQLRequestResult{}, true, directErr
	}
	if !direct.duplicate {
		executor.observeMutationPressure(lease.snapshot, targets)
	}
	if errors.Is(directErr, ErrReplicatedTransactionConflict) {
		return direct.DurableSQLRequestResult, true, durableSQLAbortedWithRefusal(direct.resultCode, direct.refusal, direct.hasRefusal)
	}
	return direct.DurableSQLRequestResult, true, directErr
}

// observeMutationPressure samples one logical write per routed target.
// Target scopes were canonicalized by SQL lowering, so this boundary
// preserves exact bucket locality without counting every statement, relation
// batch, global-index side effect, or distributed-transaction retry again.
func (executor *DurableSQLRequestExecutor) observeMutationPressure(
	snapshot *Snapshot,
	targets []ReplicatedTransactionTarget,
) {
	if executor == nil || executor.planner == nil || executor.planner.pressure == nil ||
		snapshot == nil {
		return
	}
	for index := range targets {
		target := &targets[index]
		source := replicatedDataPressureSource(snapshot, target.Route)
		if source == (autosplit.SourceIdentity{}) {
			continue
		}
		executor.planner.pressure.ObservePressure(PressureObservation{
			Source: source, AccessScopes: target.IntentScopes, Write: true,
		})
	}
}

func (executor *DurableSQLRequestExecutor) Replay(
	ctx context.Context,
	key DurableRequestLedgerKey,
) (DurableSQLRequestResult, bool, error) {
	if executor == nil || ctx == nil || executor.requests == nil ||
		!validDurableRequestLedgerKey(key) {
		return DurableSQLRequestResult{}, false, ErrDurableSQLRequest
	}
	outcome, found, err := executor.requests.Replay(ctx, key)
	if err != nil || !found {
		return DurableSQLRequestResult{}, found, durableSQLDefinite(err)
	}
	result, err := executor.result(key, outcome)
	return result, true, err
}

func (executor *DurableSQLRequestExecutor) Acknowledge(
	ctx context.Context,
	key DurableRequestLedgerKey,
	terminalRevision uint64,
	resultDigest replication.Digest,
	token DurableRequestAckToken,
) (DurableRequestAckResult, error) {
	if executor == nil || executor.requests == nil {
		return DurableRequestAckResult{}, ErrDurableSQLRequest
	}
	return executor.requests.Acknowledge(ctx, key, terminalRevision, resultDigest, token)
}

func (executor *DurableSQLRequestExecutor) profile(queries []Query) (Profile, error) {
	if len(queries) == 0 {
		return Profile{}, ErrDurableSQLRequest
	}
	class := queries[0].Class
	profile, ok := executor.planner.profiles[class]
	if !ok {
		return Profile{}, ErrDurableSQLRequest
	}
	if profile.MaxTransactionMutations == 0 || profile.MaxTransactionBytes == 0 {
		return Profile{}, ErrDurableSQLRequest
	}
	if uint64(len(queries)) > profile.MaxTransactionMutations {
		return Profile{}, ErrTransactionMutationLimit
	}
	for index := 1; index < len(queries); index++ {
		if queries[index].Class != class {
			return Profile{}, ErrBatchClassMismatch
		}
	}
	return profile, nil
}

func (executor *DurableSQLRequestExecutor) result(
	key DurableRequestLedgerKey,
	outcome DurableRequestOutcome,
) (DurableSQLRequestResult, error) {
	if outcome.CatalogGeneration == 0 ||
		outcome.ShardsFanned <= 0 || outcome.TerminalRevision == 0 ||
		outcome.ResultDigest == (replication.Digest{}) || outcome.AckToken == (DurableRequestAckToken{}) {
		return DurableSQLRequestResult{}, ErrDurableSQLRequest
	}
	if executor.planner != nil {
		executor.planner.metrics.observeRoute(distribution.RouteTargeted, outcome.ShardsFanned, ScatterNone)
	}
	result := DurableSQLRequestResult{
		Key: key,
		Result: &Result{
			Kind: shardservice.ResponseCompletion, RowsAffected: outcome.AffectedRows,
			TransactionID: replication.ID128(outcome.ID), RouteKind: distribution.RouteTargeted,
			Generation: outcome.CatalogGeneration, ShardsFanned: outcome.ShardsFanned,
		},
		TerminalRevision: outcome.TerminalRevision,
		ResultDigest:     outcome.ResultDigest, AckToken: outcome.AckToken,
	}
	if !outcome.Committed {
		if outcome.AbortRefusal != 0 {
			return result, durableSQLAborted(outcome.AbortRefusal)
		}
		return result, ErrDurableSQLAborted
	}
	return result, nil
}
