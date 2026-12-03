package replicatedstate

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

func transactionRetirementPayload(
	t testing.TB,
	summary distributedtxn.ReplicatedRetirementSummary,
) []byte {
	t.Helper()
	payload, err := distributedtxn.AppendReplicatedRetirementSummary(nil, summary)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func TestTransactionRetirementAffectedRowsReopenRecoveryAndExactRetry(t *testing.T) {
	for _, committed := range []bool{false, true} {
		name := "aborted"
		if committed {
			name = "committed"
		}
		t.Run(name, func(t *testing.T) {
			fixture := newRelationBundleFixture(t, true)
			id := transactionCodecID(0xe4)
			batches := []replication.RelationMutationBatch{{
				Relation: 1,
				Mutations: []replication.Mutation{{
					Kind: replication.MutationPutAbsentOrEqual,
					Key:  []byte("retired-" + name), Value: []byte(`{"n":1}`),
				}},
			}}
			begin := transactionCompletionCommand(
				t, fixture.binding, fusedLocalBeginControl(
					t, fixture.binding, fixture.machine.manifestDigest, id, batches,
				), batches,
			)
			applyTransactionCommand(t, fixture.machine, 3, begin)
			decision := distributedtxn.ReplicatedAbortCoordinator
			finish := distributedtxn.ReplicatedAbortReleaseTarget
			if committed {
				decision = distributedtxn.ReplicatedCommitCoordinator
				finish = distributedtxn.ReplicatedApplyReleaseTarget
			}
			decide := transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
				Role: distributedtxn.ReplicatedRoleCoordinator, Operation: decision, ID: id,
				ExpectedRevision: 1, PayloadKind: distributedtxn.ReplicatedPayloadNone,
			}, nil)
			applyTransactionCommand(t, fixture.machine, 4, decide)
			applyTransactionCommand(t, fixture.machine, 5, transactionCompletionCommand(
				t, fixture.binding, fusedTargetControl(t, fixture, id, finish, 2, nil), nil,
			))

			summary := distributedtxn.ReplicatedRetirementSummary{}
			if committed {
				summary.AffectedRows, summary.AffectedRowsValid = 4096, true
			}
			retireControl := distributedtxn.ReplicatedCommand{
				Role:      distributedtxn.ReplicatedRoleCoordinator,
				Operation: distributedtxn.ReplicatedRetireCoordinator, ID: id,
				ExpectedRevision: 2, PayloadKind: distributedtxn.ReplicatedPayloadRetirement,
				Payload: transactionRetirementPayload(t, summary),
			}
			retire := transactionCompletionCommand(t, fixture.binding, retireControl, nil)
			result := applyTransactionCommand(t, fixture.machine, 6, retire)
			if result.AffectedRowsValid != summary.AffectedRowsValid ||
				result.AffectedRows != summary.AffectedRows || result.Revision != 3 {
				t.Fatalf("retirement completion=%+v want=%+v", result, summary)
			}

			assertRecovery := func(machine *Machine) {
				t.Helper()
				var records [1]TransactionRecoveryRecord
				recovery, err := machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
					Kind: TransactionRecoveryLookupCoordinator, ID: id, MinimumApplied: 6,
					MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes,
				}, records[:0], make([]byte, 0, MaxTransactionRecoveryPayloadArenaBytes))
				if err != nil || len(recovery.Records) != 1 ||
					recovery.Records[0].AffectedRowsValid != summary.AffectedRowsValid ||
					recovery.Records[0].AffectedRows != summary.AffectedRows ||
					len(recovery.Records[0].Payload) != 0 {
					t.Fatalf("retirement recovery=%+v err=%v", recovery, err)
				}
			}
			assertRecovery(fixture.machine)

			reopened := reopenRelationBundleFixture(t, fixture)
			assertRecovery(reopened)
			if beginRetry, _ := openTransactionCompletion(t, reopened, begin); beginRetry.ResultCode != ResultApplied {
				t.Fatalf("retired begin retry result=%d", beginRetry.ResultCode)
			}
			_, retry := openTransactionCompletion(t, reopened, retire)
			if retry.AffectedRowsValid != summary.AffectedRowsValid ||
				retry.AffectedRows != summary.AffectedRows || retry.Revision != 3 {
				t.Fatalf("retirement retry=%+v want=%+v", retry, summary)
			}

			other := distributedtxn.ReplicatedRetirementSummary{
				AffectedRows: 1, AffectedRowsValid: true,
			}
			if committed {
				other = distributedtxn.ReplicatedRetirementSummary{}
			}
			retireControl.Payload = transactionRetirementPayload(t, other)
			competing := transactionCompletionCommand(t, fixture.binding, retireControl, nil)
			completion, competingResult := openTransactionCompletion(t, reopened, competing)
			if completion.ResultCode != ResultTransactionConflict ||
				competingResult.AffectedRowsValid || competingResult.AffectedRows != 0 {
				t.Fatalf("altered retirement completion=%+v result=%+v",
					completion, competingResult)
			}
		})
	}
}
