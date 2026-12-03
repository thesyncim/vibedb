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

// TestTerminalPinTransitionThroughTheHolderReturnsItToTheLapseClock ends a
// pin with Release, and with Expire, proposed through the very session the
// pin names as holder. That entry returns the session to the non-holder
// state: a lapse deadline ExecutionSessionLapse after the entry's clock and
// its lapse row. Reopen validates it, and the first Open at that deadline
// reclaims it.
func TestTerminalPinTransitionThroughTheHolderReturnsItToTheLapseClock(t *testing.T) {
	for _, operation := range []executionpin.Operation{executionpin.OperationRelease, executionpin.OperationExpire} {
		t.Run(map[executionpin.Operation]string{
			executionpin.OperationRelease: "release", executionpin.OperationExpire: "expire",
		}[operation], func(t *testing.T) {
			r := newExecutionSessionReclaim(t)
			machine := r.fixture.machine
			holder := id128(0xd0)
			binding := executionPinTestBinding()
			pin, err := executionpin.DerivePinID(binding)
			if err != nil {
				t.Fatal(err)
			}
			epoch := r.open(1_000, holder)
			acquire := executionpin.Command{
				Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
				AuthorityNode: executionpin.ID(holder), AuthorityGeneration: 7,
				NextController: executionpin.ID(holder), NextControllerEpoch: 1, NextLeaseExpiry: 5_000,
			}
			r.apply(1_100, executionSessionPinCommand(r.fixture.binding, holder, epoch, 2, acquire))
			if view, _ := r.session(holder); view.LeaseDeadlineUnixNano != executionSessionHeldDeadline ||
				machine.state.ExecutionSessionLapseCount != 0 {
				t.Fatalf("holder deadline %d lapse rows %d", view.LeaseDeadlineUnixNano, machine.state.ExecutionSessionLapseCount)
			}
			record, _, _ := machine.LookupExecutionPin(pin)
			terminal := executionpin.Command{
				Operation: operation, Binding: binding, PinID: pin,
				AuthorityNode: executionpin.ID(holder), AuthorityGeneration: 7,
				ExpectedController: executionpin.ID(holder), ExpectedControllerEpoch: 1,
				ExpectedLeaseExpiry: record.LeaseExpiry, ExpectedLeaseRevision: record.LeaseRevision,
			}
			wall := int64(1_200)
			if operation == executionpin.OperationRelease {
				certificate, _ := record.AcquireCertificate()
				terminal.AcquireCertificateDigest, err = executionpin.AcquireCertificateDigest(certificate)
				if err != nil {
					t.Fatal(err)
				}
				terminal.PrepareTerminalDigest = executionpin.Digest{1}
			} else {
				wall = int64(record.LeaseExpiry) + 1
			}
			r.apply(wall, executionSessionPinCommand(r.fixture.binding, holder, epoch, 3, terminal))
			ended, _, _ := machine.LookupExecutionPin(pin)
			if ended.Status == executionpin.StatusActive || ended.HolderEpoch != 0 {
				t.Fatalf("terminal pin %+v", ended)
			}
			view, found := r.session(holder)
			if !found || view.LeaseDeadlineUnixNano != wall+ExecutionSessionLapse ||
				r.rowsFor(holder) != 1+3+1+1 || machine.state.ExecutionSessionLapseCount != 1 {
				t.Fatalf("holder after its own %d: found=%t deadline %d rows %d lapse rows %d",
					operation, found, view.LeaseDeadlineUnixNano, r.rowsFor(holder), machine.state.ExecutionSessionLapseCount)
			}
			r.reopen()
			r.open(wall+ExecutionSessionLapse, id128(0x20))
			if _, found := r.session(holder); found || r.rowsFor(holder) != 0 {
				t.Fatal("the returned holder session did not lapse")
			}
			r.reopen()
		})
	}
}

// TestPinTransitionThroughAnotherPrincipalsSessionIsRefused proposes, through
// G3's own session, a Renew of G1's live lease and an Acquire and a Recover
// that install someone other than their proposer. Each is refused with an
// index conflict: the lease, its revision and its holder are unchanged, and
// G1's session survives.
func TestPinTransitionThroughAnotherPrincipalsSessionIsRefused(t *testing.T) {
	r := newExecutionSessionReclaim(t)
	machine := r.fixture.machine
	binding := executionPinTestBinding()
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	g1, g3 := id128(0xd0), id128(0xd8)
	e1 := r.open(1_000, g1)
	e3 := r.open(1_000, g3)
	acquire := executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(g1), AuthorityGeneration: 7,
		NextController: executionpin.ID(g1), NextControllerEpoch: 1, NextLeaseExpiry: 50_000,
	}
	r.apply(1_100, executionSessionPinCommand(r.fixture.binding, g1, e1, 2, acquire))
	held, _, _ := machine.LookupExecutionPin(pin)
	certificate, _ := held.AcquireCertificate()
	certificateDigest, err := executionpin.AcquireCertificateDigest(certificate)
	if err != nil {
		t.Fatal(err)
	}
	renew := executionpin.Command{
		Operation: executionpin.OperationRenew, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(g3), AuthorityGeneration: 7,
		ExpectedController: executionpin.ID(g1), ExpectedControllerEpoch: 1,
		ExpectedLeaseExpiry: held.LeaseExpiry, ExpectedLeaseRevision: held.LeaseRevision,
		NextController: executionpin.ID(g1), NextControllerEpoch: 1, NextLeaseExpiry: held.LeaseExpiry + 1_000,
		AcquireCertificateDigest: certificateDigest,
	}
	recoverForG1 := renew
	recoverForG1.Operation = executionpin.OperationRecover
	recoverForG1.NextControllerEpoch = 2
	acquireForG1 := acquire
	acquireForG1.AuthorityNode = executionpin.ID(g3)
	for sequence, step := range []struct {
		wall    int64
		command executionpin.Command
	}{
		{1_200, renew},
		{int64(held.LeaseExpiry), recoverForG1},
		{int64(held.LeaseExpiry) + 1, acquireForG1},
	} {
		misaddressed := executionSessionPinCommand(r.fixture.binding, g3, e3, uint64(sequence)+2, step.command)
		before := machine.state
		r.apply(step.wall, misaddressed)
		if completion := r.completion(misaddressed); completion.ResultCode != ResultIndexConflict {
			t.Fatalf("misaddressed %d = %+v, want an index conflict", step.command.Operation, completion)
		}
		after, _, _ := machine.LookupExecutionPin(pin)
		if after != held {
			t.Fatalf("misaddressed %d moved the pin: %+v, was %+v", step.command.Operation, after, held)
		}
		if _, found := r.session(g1); !found || machine.state.SessionCount != before.SessionCount ||
			machine.state.ExecutionSessionLapseCount != before.ExecutionSessionLapseCount {
			t.Fatalf("misaddressed %d reclaimed the holder: found=%t sessions %d", step.command.Operation,
				found, machine.state.SessionCount)
		}
	}
	r.reopen()
}
