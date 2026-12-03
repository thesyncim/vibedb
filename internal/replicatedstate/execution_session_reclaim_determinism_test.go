package replicatedstate

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
)

// fullRingLapseScenario opens three execution sessions at one clock; the
// first holds the pin and the other two fill their retry rings with refused
// Acquires. Past the lapse deadline one more Open reclaims what its budget
// holds.
func fullRingLapseScenario(t *testing.T, r *executionSessionReclaim) State {
	t.Helper()
	machine := r.fixture.machine
	window := machine.options.RetryWindow
	binding := executionPinTestBinding()
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	holder := id128(0xd0)
	orphans := [...]replication.ID128{id128(0x10), id128(0x30)}
	const wall = int64(1_000)
	holderEpoch := r.open(wall, holder)
	var orphanEpochs [len(orphans)]uint64
	for index, orphan := range orphans {
		orphanEpochs[index] = r.open(wall, orphan)
	}
	acquire := executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(holder), AuthorityGeneration: 7,
		NextController: executionpin.ID(holder), NextControllerEpoch: 1, NextLeaseExpiry: 50_000,
	}
	r.apply(wall, executionSessionPinCommand(r.fixture.binding, holder, holderEpoch, 2, acquire))
	for sequence := uint64(2); sequence <= uint64(window); sequence++ {
		for index, orphan := range orphans {
			refused := acquire
			refused.AuthorityNode, refused.NextController = executionpin.ID(orphan), executionpin.ID(orphan)
			r.apply(wall, executionSessionPinCommand(r.fixture.binding, orphan, orphanEpochs[index], sequence, refused))
		}
	}
	for _, orphan := range orphans {
		if view, _ := r.session(orphan); view.PhysicalSlotCount != window {
			t.Fatalf("orphan %x has %d slots, want %d", orphan, view.PhysicalSlotCount, window)
		}
	}
	r.open(wall+ExecutionSessionLapse+10, id128(0x50))
	return machine.state
}

// TestLapseReclaimIsAFunctionOfReplicatedStateAlone runs one entry stream on
// two machines with the same apply contract, one at the minimum hidden
// collection and transaction limits and one far above them. A lapse reclaim
// spends a budget derived from the retry window alone, so both reclaim the
// same sessions and publish the same state.
func TestLapseReclaimIsAFunctionOfReplicatedStateAlone(t *testing.T) {
	small := newMinimumProfileExecutionSessionReclaim(t)
	large := newExecutionSessionReclaim(t)
	if small.fixture.machine.system.Limits == large.fixture.machine.system.Limits {
		t.Fatal("the two machines share one hidden-collection profile")
	}
	smallDigest, err := small.fixture.machine.ApplyContractDigest()
	if err != nil {
		t.Fatal(err)
	}
	largeDigest, err := large.fixture.machine.ApplyContractDigest()
	if err != nil {
		t.Fatal(err)
	}
	if smallDigest != largeDigest {
		t.Fatal("the two machines bind different apply contracts")
	}
	smallState := fullRingLapseScenario(t, small)
	largeState := fullRingLapseScenario(t, large)
	if smallState.SessionCount != largeState.SessionCount || !equalState(smallState, largeState) {
		t.Fatalf("one entry stream, two states: sessions %d and %d\nminimum %+v\nlarge   %+v",
			smallState.SessionCount, largeState.SessionCount, smallState, largeState)
	}
	// The minimum profile holds one full-ring session: one of the two
	// orphans is reclaimed and the Open adds one.
	if smallState.SessionCount != 3 {
		t.Fatalf("sessions after the lapse Open = %d, want 3", smallState.SessionCount)
	}
	small.reopen()
	large.reopen()
}
