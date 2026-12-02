package distributedtxn

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// TestReplicatedCommitTimestampRidesOnlyCommitOperations pins the commit
// timestamp grammar: a decision and a commit apply-release carry it in header
// bytes 48:60 without growing, it round-trips exactly, every other operation
// refuses one, negative components are refused, and decoding stays
// allocation-free.
func TestReplicatedCommitTimestampRidesOnlyCommitOperations(t *testing.T) {
	commit := hlc.Timestamp{WallTime: 1_900_000_000_000_000_000, Logical: 7}
	for _, control := range []ReplicatedCommand{
		fencedReplicatedTestCommand(ReplicatedCommand{Role: ReplicatedRoleCoordinator,
			Operation: ReplicatedCommitCoordinator, ID: ID{0xc1}, ExpectedRevision: 3,
			PayloadKind: ReplicatedPayloadNone, CommitTimestamp: commit}),
		fencedReplicatedTestCommand(ReplicatedCommand{Role: ReplicatedRoleTarget,
			Operation: ReplicatedApplyReleaseTarget, ID: ID{0xc1}, ExpectedRevision: 2,
			PayloadKind: ReplicatedPayloadNone, CommitTimestamp: commit}),
	} {
		raw, err := AppendReplicatedCommand(nil, control)
		if err != nil {
			t.Fatal(err)
		}
		if len(raw) != ReplicatedCommandBytes(0, 0) {
			t.Fatalf("operation %d grew to %d bytes", control.Operation, len(raw))
		}
		if ValidateReplicatedCommand(raw) != nil {
			t.Fatalf("operation %d failed validation", control.Operation)
		}
		view, err := OpenReplicatedCommandInto(raw, nil)
		if err != nil || view.CommitTimestamp != commit || ReplicatedCommitTimestampFloor(raw) != commit {
			t.Fatalf("operation %d decoded %s err=%v", control.Operation, view.CommitTimestamp, err)
		}
		if allocations := testing.AllocsPerRun(1000, func() {
			if _, err := OpenReplicatedCommandInto(raw, nil); err != nil {
				panic(err)
			}
		}); allocations != 0 {
			t.Fatalf("decode allocations=%v", allocations)
		}
		negative := control
		negative.CommitTimestamp.Logical = -1
		if _, err := AppendReplicatedCommand(nil, negative); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("negative logical accepted: %v", err)
		}
		forged := append([]byte(nil), raw...)
		binary.LittleEndian.PutUint32(forged[60:64], 1)
		if _, err := OpenReplicatedCommandInto(forged, nil); err == nil {
			t.Fatal("nonzero bytes after the commit timestamp accepted")
		}
	}
	abort := fencedReplicatedTestCommand(ReplicatedCommand{Role: ReplicatedRoleCoordinator,
		Operation: ReplicatedAbortCoordinator, ID: ID{0xc1}, ExpectedRevision: 3,
		PayloadKind: ReplicatedPayloadNone, CommitTimestamp: commit})
	if _, err := AppendReplicatedCommand(nil, abort); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("abort carrying a commit timestamp: %v", err)
	}
}
