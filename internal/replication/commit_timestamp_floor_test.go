package replication

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
)

// TestCommandCommitTimestampFloorReadsOnlyCommitTimestamps pins the leader's
// stamping floor: a commit decision or commit apply-release yields the
// timestamp it carries, every other command yields nothing, and the peek
// never allocates.
func TestCommandCommitTimestampFloorReadsOnlyCommitTimestamps(t *testing.T) {
	id := transactionControlID(0xc4)
	commit := hlc.Timestamp{WallTime: 1_900_000_000_000_000_000, Logical: 9}
	for _, tc := range []struct {
		control distributedtxn.ReplicatedCommand
		want    hlc.Timestamp
	}{
		{distributedtxn.ReplicatedCommand{Role: distributedtxn.ReplicatedRoleCoordinator,
			Operation: distributedtxn.ReplicatedCommitCoordinator, ID: id, ExpectedRevision: 3,
			PayloadKind: distributedtxn.ReplicatedPayloadNone, CommitTimestamp: commit}, commit},
		{distributedtxn.ReplicatedCommand{Role: distributedtxn.ReplicatedRoleTarget,
			Operation: distributedtxn.ReplicatedApplyReleaseTarget, ID: id, ExpectedRevision: 2,
			PayloadKind: distributedtxn.ReplicatedPayloadNone, CommitTimestamp: commit}, commit},
		{distributedtxn.ReplicatedCommand{Role: distributedtxn.ReplicatedRoleTarget,
			Operation: distributedtxn.ReplicatedApplyReleaseTarget, ID: id, ExpectedRevision: 2,
			PayloadKind: distributedtxn.ReplicatedPayloadNone}, hlc.Timestamp{}},
		{distributedtxn.ReplicatedCommand{Role: distributedtxn.ReplicatedRoleTarget,
			Operation: distributedtxn.ReplicatedAbortReleaseTarget, ID: id, ExpectedRevision: 1,
			PayloadKind: distributedtxn.ReplicatedPayloadNone}, hlc.Timestamp{}},
	} {
		encoded := encodeCommand(t, testTransactionTransitionCommand(t, tc.control))
		if got := CommandCommitTimestampFloor(encoded); got != tc.want {
			t.Fatalf("operation %d floor %s, want %s", tc.control.Operation, got, tc.want)
		}
		if allocations := testing.AllocsPerRun(1000, func() {
			_ = CommandCommitTimestampFloor(encoded)
		}); allocations != 0 {
			t.Fatalf("floor peek allocations=%v", allocations)
		}
	}
	if got := CommandCommitTimestampFloor(encodeCommand(t, testCommand())); !got.IsEmpty() {
		t.Fatalf("mutation command floor %s", got)
	}
}
