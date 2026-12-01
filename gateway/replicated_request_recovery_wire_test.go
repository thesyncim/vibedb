package gateway

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// TestDurableRequestRecoveryOperationsEncodeThroughRF3Ledger sends the two
// ledger operations the recovery driver proposes through the production RF3
// ledger adapter. The inner command the RF3 client receives decodes under the
// replicated grammar with the expected subject, revision CAS and payload.
func TestDurableRequestRecoveryOperationsEncodeThroughRF3Ledger(t *testing.T) {
	targets := durableFaultTargets(t)
	request := durableFaultRequest(t, targets)
	planning, err := requestledger.NewPagedHead(request.Key.RequestKey, requestledger.Digest(request.Key.Digest),
		requestledger.Digest{0x43}, requestledger.MaxPlanPageBytes+1, requestledger.Digest{0x53})
	if err != nil {
		t.Fatal(err)
	}
	planning, err = requestledger.MaterializeCreate(planning, 20)
	if err != nil {
		t.Fatal(err)
	}
	expiry, err := requestledger.NewPlanningExpiryRequest(planning, planning.PlanningLeaseExpiryIndex)
	if err != nil {
		t.Fatal(err)
	}
	expired, err := requestledger.MarkPlanningExpired(planning, expiry, planning.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	cleanup := requestledger.PlanningCleanupRequest{BuildGeneration: expired.PlanBuildGeneration,
		PlanBuildID: expired.PlanBuildID, MaxRows: requestledger.MaxAckGCDeleteRows, MaxBytes: durableRequestPlanningCleanupBytes}
	point, _ := requestledger.Home(request.Key.RequestKey)
	home := DurableRequestLedgerHome{Identity: replication.Digest{0x77}, Point: point}
	for _, test := range []struct {
		name  string
		cas   DurableRequestLifecycleCAS
		phase requestledger.Phase
		check func(requestledger.CommandView) bool
	}{
		{"expire_planning", DurableRequestLifecycleCAS{
			Operation: requestledger.OperationExpirePlanning, ExpectedRevision: planning.Revision,
			Revision: planning.Revision + 1, Head: planning, PlanningExpiry: expiry,
		}, requestledger.PhaseExpired, func(view requestledger.CommandView) bool {
			decoded, ok := view.PlanningExpiry()
			return ok && decoded == expiry && view.SubjectDigest == planning.PlanBuildID
		}},
		{"cleanup_planning", DurableRequestLifecycleCAS{
			Operation: requestledger.OperationCleanupPlanning, ExpectedRevision: expired.Revision,
			Revision: expired.Revision + 1, Head: expired, PlanningCleanup: cleanup,
		}, requestledger.PhaseExpired, func(view requestledger.CommandView) bool {
			decoded, ok := view.PlanningCleanup()
			return ok && decoded == cleanup && view.SubjectDigest == expired.PlanBuildID
		}},
		{"retire_expired_planning", DurableRequestLifecycleCAS{
			Operation: requestledger.OperationRetireExpiredPlanning, ExpectedRevision: expired.Revision,
			Revision: expired.Revision + 2, Head: expired,
		}, requestledger.PhaseAcked, func(view requestledger.CommandView) bool {
			return len(view.Payload) == 0 && view.SubjectDigest == expired.PlanBuildID
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			sent := 0
			stub := lifecycleRF3Stub{apply: func(_ context.Context, gotHome DurableRequestLedgerHome, raw []byte) (ReplicatedRequestLedgerApplyResult, error) {
				sent++
				view, err := requestledger.OpenCommandInto(raw, nil)
				if err != nil || view.Operation != test.cas.Operation || view.ExpectedRevision != test.cas.ExpectedRevision ||
					view.Revision != test.cas.Revision || view.KeyDigest != planning.KeyDigest ||
					view.RequestDigest != planning.RequestDigest || view.PlanRoot != planning.PlanRoot ||
					view.Home != point || view.ExpectedRangeIdentity != requestledger.Digest(gotHome.Identity) || !test.check(view) {
					t.Fatalf("command=%+v err=%v", view.Command, err)
				}
				return ReplicatedRequestLedgerApplyResult{
					Ledger: replicatedstate.RequestLedgerCompletionResult{
						Operation: view.Operation, Phase: test.phase, ResultCode: replicatedstate.ResultApplied,
						Revision: view.Revision, KeyDigest: view.KeyDigest, RequestDigest: view.RequestDigest,
						PlanRoot: view.PlanRoot, RangeIdentity: view.ExpectedRangeIdentity, StateDigest: requestledger.Digest{1},
					},
					Native: ReplicatedResult{Outcome: raftserve.Outcome{AppliedIndex: 41}},
				}, nil
			}}
			ledger := &DurableRequestLedgerRF3{client: stub}
			result, err := ledger.ApplyCAS(t.Context(), home, request.Key.RequestKey, test.cas)
			if err != nil || sent != 1 || result.Ledger.ResultCode != replicatedstate.ResultApplied || result.Applied != 41 {
				t.Fatalf("result=%+v sent=%d err=%v", result, sent, err)
			}
		})
	}
}

// recoveryNoPin answers that the request holds no execution pin.
type recoveryNoPin struct{ reads int }

func (pins *recoveryNoPin) ReadExecutionPin(context.Context, ReplicatedRoute, ReplicatedExecutionPinRead) (ReplicatedExecutionPinReadResult, error) {
	pins.reads++
	return ReplicatedExecutionPinReadResult{Applied: 1}, nil
}

// TestDurableRequestRecoveryReplaysRequestAbandonedBeforePin abandons a
// request on the shipped service between its Create and its execution-pin
// acquisition: the head is Sealed and no pin exists. The driver finds it in
// the open-request index, reads that no pin is held, and replays it to the pin
// step without a second Create.
func TestDurableRequestRecoveryReplaysRequestAbandonedBeforePin(t *testing.T) {
	targets := durableFaultTargets(t)
	ledger := newRecoveryTypedLedger(16)
	topology := durableFaultTopology(t, targets)
	pins := new(replayPinRecorder)
	service, err := newDurableRequestService(topology, ledger, typedServiceRunnerStop{}, pins)
	if err != nil {
		t.Fatal(err)
	}
	request := durableFaultRequest(t, targets)
	begin, err := service.Begin(t.Context(), request)
	if err != nil || !begin.Created || begin.Head.Phase != requestledger.PhaseSealed {
		t.Fatalf("begin=%+v err=%v", begin, err)
	}
	// The client is gone before it acquires the execution pin.
	reader := new(recoveryNoPin)
	scanner := &recoveryListScanner{list: ledger.list, applied: ledger.appliedIndex}
	recovery := newTestDurableRequestRecovery(t, topology, service, scanner, reader, 8)
	runRecoveryPasses(t, recovery, 2)
	snapshot := recovery.Snapshot()
	ledger.mu.Lock()
	creates := ledger.applies[requestledger.OperationCreate]
	ledger.mu.Unlock()
	if len(pins.keys) != 1 || pins.keys[0] != request.Key || creates != 1 || reader.reads == 0 ||
		snapshot.Attempts[DurableRequestRecoveryBackground] != 1 ||
		snapshot.Waiting[DurableRequestRecoveryWaitUnresolved] != 1 {
		t.Fatalf("pins=%+v creates=%d pin reads=%d snapshot=%+v", pins.keys, creates, reader.reads, snapshot)
	}
	if _, _, err := service.Replay(t.Context(), request.Key); !errors.Is(err, errTypedServicePin) {
		t.Fatalf("client replay err=%v", err)
	}
}

// TestDurableRequestRecoveryDerivesTheAcquiredPinID: the pin the driver reads
// for a request is the one its execution acquires. The head carries the
// binding digest the recipe seals, and the pin identity derives from it.
func TestDurableRequestRecoveryDerivesTheAcquiredPinID(t *testing.T) {
	execution := typedExecutionFixture(t)
	_, _, route := lifecycleRunnerFixture(t)
	execution, _ = bindTypedExecutionPin(t, execution, route)
	derived, err := executionpin.DerivePinIDFromBindingDigest(executionpin.Digest(execution.Recipe.Contract.PinDigest))
	if err != nil || derived != execution.ExecutionPinAcquire.PinID || derived != execution.ExecutionPinLease.PinID {
		t.Fatalf("derived=%x acquired=%x err=%v", derived, execution.ExecutionPinAcquire.PinID, err)
	}
	contract := durableRequestLifecycleExecutionContract(execution.Recipe.Contract)
	if contract.PinDigest != requestledger.Digest(execution.Recipe.Contract.PinDigest) {
		t.Fatal("ledger head does not carry the recipe's pin binding digest")
	}
}

// TestDurableSQLExpiredIsDefiniteAndRetryable: the SQL lane reports a request
// recovery settled as not executed with the definite ErrDurableSQLExpired,
// SQLSTATE 40001, never as an unknown outcome.
func TestDurableSQLExpiredIsDefiniteAndRetryable(t *testing.T) {
	err := durableSQLDefinite(errors.Join(ErrDurableRequestExpired, ErrDurableRequestUnresolved))
	var state interface{ SQLState() string }
	if !errors.Is(err, ErrDurableSQLExpired) || !errors.Is(err, ErrDurableRequestExpired) ||
		!errors.As(err, &state) || state.SQLState() != "40001" {
		t.Fatalf("expired class err=%v", err)
	}
	if other := durableSQLDefinite(ErrDurableRequestUnresolved); errors.Is(other, ErrDurableSQLExpired) {
		t.Fatal("unresolved outcome reported as expired")
	}
}
