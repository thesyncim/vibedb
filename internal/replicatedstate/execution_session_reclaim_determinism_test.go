package replicatedstate

import (
	"errors"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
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

// TestAtCapacityOpenIsRefusedBeforeRaftUntilALapseDeadlinePasses fills the
// session bound with data sessions and one execution session whose lapse
// deadline lies ahead. While the leader's estimate of the next entry's clock
// is before that deadline, admission refuses every Open before Raft, so no
// entry commits. Once the estimate reaches it, with no entry applied in
// between, the Open is admitted, and the entry, applying at that clock,
// reclaims the lapsed session and opens the new one.
func TestAtCapacityOpenIsRefusedBeforeRaftUntilALapseDeadlinePasses(t *testing.T) {
	r := newExecutionSessionReclaim(t)
	machine := r.fixture.machine
	maxSessions := machine.options.MaxSessions
	for client := range maxSessions - 1 {
		prototype := commandValue(r.fixture.binding, 1)
		prototype.ClientID = id128(byte(0x80 + client))
		r.apply(1_000, encodeCommand(t, sessionOpenFor(prototype)))
	}
	lapsing := id128(0x10)
	r.open(1_000, lapsing)
	if machine.state.SessionCount != maxSessions {
		t.Fatalf("sessions %d, want %d", machine.state.SessionCount, maxSessions)
	}
	deadline := int64(1_000) + ExecutionSessionLapse
	attempt := encodeCommand(t, sessionOpenFor(executionSessionPrototype(r.fixture.binding, id128(0x11))))
	before := machine.state
	for _, estimate := range []hlc.Timestamp{{}, {WallTime: 2_000}, {WallTime: deadline - 1, Logical: 1 << 20}} {
		for range 50 {
			if err := machine.AdmitCommandAt(attempt, estimate); !errors.Is(err, ErrAdmissionBound) {
				t.Fatalf("admission at capacity with estimate %s = %v, want ErrAdmissionBound", estimate, err)
			}
		}
	}
	if !equalState(machine.state, before) {
		t.Fatal("a refused admission changed the state")
	}
	// The group stayed idle: its commit clock is still 1,000 ns.
	if err := machine.AdmitCommandAt(attempt, hlc.Timestamp{WallTime: deadline}); err != nil {
		t.Fatalf("admission once the estimate reaches the deadline = %v", err)
	}
	r.apply(deadline, attempt)
	if _, found := r.session(id128(0x11)); !found {
		t.Fatal("the admitted Open did not open its session")
	}
	if _, found := r.session(lapsing); found || machine.state.SessionCount != maxSessions ||
		machine.state.Applied != before.Applied+1 {
		t.Fatalf("lapsed session found=%t sessions %d applied %d", found, machine.state.SessionCount, machine.state.Applied)
	}
	r.reopen()
}

// TestRefusedOpenReclaimsNothing applies, past two sessions' lapse deadline,
// one Open refused for stale fences and one refused because its own lapse
// deadline would overflow. Neither reclaims anything: a refused entry changes
// only the clock.
func TestRefusedOpenReclaimsNothing(t *testing.T) {
	r := newMinimumProfileExecutionSessionReclaim(t)
	machine := r.fixture.machine
	orphans := [...]replication.ID128{id128(0x10), id128(0x30)}
	for _, orphan := range orphans {
		r.openAt(1_000, orphan)
	}
	r.fence(1)
	stale := encodeCommand(t, sessionOpenFor(executionSessionPrototype(r.fixture.binding, id128(0x70))))
	if err := machine.AdmitCommand(stale); !errors.Is(err, ErrStaleCommand) {
		t.Fatalf("stale Open admission = %v", err)
	}
	overflow := encodeCommand(t, sessionOpenFor(executionSessionPrototype(machine.state.Binding, id128(0x71))))
	for _, step := range []struct {
		wall    int64
		command []byte
	}{
		{1_000 + ExecutionSessionLapse + 5, stale},
		{math.MaxInt64 - ExecutionSessionLapse, overflow},
	} {
		before := machine.state
		r.apply(step.wall, step.command)
		if _, err := machine.LookupCompletion(step.command); !errors.Is(err, ErrCompletionNotFound) {
			t.Fatalf("refused Open completion = %v", err)
		}
		after := machine.state
		if after.SessionCount != before.SessionCount || after.SessionSlotCount != before.SessionSlotCount ||
			after.AuthorityBindingCount != before.AuthorityBindingCount ||
			after.ExecutionSessionLapseCount != before.ExecutionSessionLapseCount ||
			after.DataChainDigest != before.DataChainDigest {
			t.Fatalf("a refused Open changed the sessions: %+v, before %+v", after, before)
		}
		for _, orphan := range orphans {
			if _, found := r.session(orphan); !found {
				t.Fatalf("a refused Open reclaimed %x", orphan)
			}
		}
		r.reopen()
	}
}
