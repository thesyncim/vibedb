package routegate

import (
	"math"
	"testing"
	"unsafe"
)

func mustMachine(t testing.TB, epoch, max uint64) *Machine {
	t.Helper()
	machine, ok := NewMachine(epoch, max)
	if !ok {
		t.Fatalf("NewMachine(%d, %d) rejected", epoch, max)
	}
	return machine
}

func requireReason(t testing.TB, outcome Outcome, reason Reason, mutated bool) {
	t.Helper()
	if outcome.Reason != reason || outcome.Mutated != mutated {
		t.Fatalf("outcome = %+v, want reason %d mutated %t", outcome, reason, mutated)
	}
}

// seedPins installs retained pin records directly. No command creates a pin;
// the stored gate image still carries the record section, so its codecs,
// restore checks, and compaction are exercised over seeded records.
func seedPins(t testing.TB, machine *Machine, records ...PinRecord) {
	t.Helper()
	if len(records) > 0 && machine.pins == nil {
		machine.pins = make(map[Identity]storedPin, len(records))
	}
	for _, record := range records {
		if _, duplicate := machine.pins[record.Identity]; duplicate {
			t.Fatalf("duplicate seeded pin %x", record.Identity)
		}
		machine.pins[record.Identity] = storedPin{
			Binding: record.Binding, Epoch: record.Epoch, State: record.State,
		}
		switch record.State {
		case PinHeld:
			machine.activePins++
		case PinReleased:
			machine.releasedPins++
		default:
			t.Fatalf("seeded pin state %d", record.State)
		}
		machine.retainedPins++
	}
}

func testPin(epoch, value uint64, state PinState) PinRecord {
	return PinRecord{
		Identity: testIdentity(value), Binding: testBinding(value), Epoch: epoch, State: state,
	}
}

func TestExclusiveDrainActivatesReleasesAndAdvancesEpoch(t *testing.T) {
	machine := mustMachine(t, 5, 16)
	drain := testCommand(OperationBeginExclusive, 5, 99)
	requireReason(t, machine.Apply(drain), ReasonDrainAcquired, true)
	requireReason(t, machine.Apply(drain), ReasonIdempotent, false)
	if !machine.Draining() || machine.Status().Drain.State != DrainActive {
		t.Fatalf("drain did not activate: %+v", machine.Status())
	}
	requireReason(t, machine.Apply(testCommand(OperationBeginExclusive, 5, 100)), ReasonIdentityConflict, false)
	conflict := testCommand(OperationReleaseExclusive, 5, 99)
	conflict.Binding = testBinding(101)
	requireReason(t, machine.Apply(conflict), ReasonIdentityConflict, false)
	requireReason(t, machine.Apply(Command{Operation: OperationCompactReleased, Epoch: 5}), ReasonDrainBusy, false)

	finish := testCommand(OperationReleaseExclusive, 5, 99)
	requireReason(t, machine.Apply(finish), ReasonDrainReleased, true)
	requireReason(t, machine.Apply(finish), ReasonIdempotent, false)
	status := machine.Status()
	if status.Epoch != 6 || status.ActivePins != 0 || status.RetainedRecords != 0 ||
		status.Drain.State != DrainReleased || machine.Draining() {
		t.Fatalf("released drain status = %+v", status)
	}
	requireReason(t, machine.Apply(drain), ReasonStaleEpoch, false)
	requireReason(t, machine.Apply(testCommand(OperationReleaseExclusive, 6, 7)), ReasonIdentityConflict, false)
	requireReason(t, machine.Apply(testCommand(OperationBeginExclusive, 6, 7)), ReasonDrainAcquired, true)
}

func TestReleaseExclusiveWithoutDrainIsNotFound(t *testing.T) {
	machine := mustMachine(t, 2, 4)
	requireReason(t, machine.Apply(testCommand(OperationReleaseExclusive, 2, 1)), ReasonNotFound, false)
	requireReason(t, machine.Apply(testCommand(OperationReleaseExclusive, 1, 1)), ReasonStaleEpoch, false)
}

func TestCompactionReclaimsOneDeterministicTombstonePerTransition(t *testing.T) {
	machine := mustMachine(t, 1, 8)
	seedPins(t, machine,
		testPin(1, 3, PinReleased), testPin(1, 1, PinReleased), testPin(1, 2, PinReleased))
	candidate, found := machine.CompactCandidate()
	if !found || candidate != testIdentity(1) {
		t.Fatalf("candidate = %x, %v", candidate, found)
	}
	requireReason(t, machine.Apply(Command{Operation: OperationCompactReleased, Epoch: 1}), ReasonCompacted, true)
	status := machine.Status()
	if status.Epoch != 2 || status.ReleasedPins != 2 || status.RetainedRecords != 2 {
		t.Fatalf("one compact = %+v", status)
	}
	if _, retained := machine.pins[candidate]; retained {
		t.Fatal("deterministic candidate survived compact")
	}
}

func TestCompactionReclaimsOnlyReleasedPinsAndClearsReleasedDrain(t *testing.T) {
	machine := mustMachine(t, 1, 4)
	seedPins(t, machine, testPin(1, 1, PinHeld), testPin(1, 2, PinReleased))
	requireReason(t, machine.Apply(Command{Operation: OperationCompactReleased, Epoch: 1}), ReasonCompacted, true)
	status := machine.Status()
	if status.Epoch != 2 || status.ActivePins != 1 || status.ReleasedPins != 0 || status.RetainedRecords != 1 {
		t.Fatalf("compacted status = %+v", status)
	}
	if record, found := machine.pins[testIdentity(1)]; !found || record.State != PinHeld {
		t.Fatalf("held pin = %+v, %t", record, found)
	}
	requireReason(t, machine.Apply(Command{Operation: OperationCompactReleased, Epoch: 1}), ReasonStaleEpoch, false)

	empty := mustMachine(t, 3, 4)
	requireReason(t, empty.Apply(testCommand(OperationBeginExclusive, 3, 9)), ReasonDrainAcquired, true)
	requireReason(t, empty.Apply(testCommand(OperationReleaseExclusive, 3, 9)), ReasonDrainReleased, true)
	requireReason(t, empty.Apply(Command{Operation: OperationCompactReleased, Epoch: 4}), ReasonCompacted, true)
	if got := empty.Status(); got.Epoch != 5 || got.Drain != (DrainRecord{}) {
		t.Fatalf("compaction kept the released drain: %+v", got)
	}
}

func TestDrainBegunOverHeldPinStaysPending(t *testing.T) {
	machine := mustMachine(t, 1, 4)
	seedPins(t, machine, testPin(1, 1, PinHeld))
	drain := testCommand(OperationBeginExclusive, 1, 99)
	requireReason(t, machine.Apply(drain), ReasonDrainPending, true)
	if machine.Status().Drain.State != DrainPending || !machine.Draining() {
		t.Fatalf("drain over a held pin = %+v", machine.Status())
	}
	requireReason(t, machine.Apply(testCommand(OperationReleaseExclusive, 1, 99)), ReasonDrainBusy, false)
}

func TestPreviewIsAllocationFreeNonMutatingAndMatchesApply(t *testing.T) {
	machine := mustMachine(t, 1, 8)
	begin := testCommand(OperationBeginExclusive, 1, 9)
	if allocs := testing.AllocsPerRun(1000, func() {
		outcome := machine.Preview(begin)
		if outcome.Reason != ReasonDrainAcquired || !outcome.Mutated {
			panic(outcome)
		}
	}); allocs != 0 {
		t.Fatalf("Preview allocations = %v, want 0", allocs)
	}
	if machine.Status() != (Status{Epoch: 1}) || len(machine.pins) != 0 {
		t.Fatalf("preview mutated empty gate: %+v, pins=%d", machine.Status(), len(machine.pins))
	}

	seedPins(t, machine, testPin(1, 1, PinReleased), testPin(1, 2, PinReleased))
	commands := []Command{
		{Operation: OperationCompactReleased, Epoch: 1},
		testCommand(OperationBeginExclusive, 2, 9),
		testCommand(OperationReleaseExclusive, 2, 9),
		{Operation: OperationCompactReleased, Epoch: 3},
	}
	for index, command := range commands {
		beforeStatus := machine.Status()
		before := machine.Clone()
		preview := machine.Preview(command)
		if machine.Status() != beforeStatus {
			t.Fatalf("preview %d changed status: before=%+v after=%+v",
				index, beforeStatus, machine.Status())
		}
		if len(machine.pins) != len(before.pins) {
			t.Fatalf("preview %d changed record count", index)
		}
		for identity, record := range before.pins {
			if after, found := machine.pins[identity]; !found || after != record {
				t.Fatalf("preview %d changed record %x", index, identity)
			}
		}
		if applied := machine.Apply(command); applied != preview {
			t.Fatalf("preview %d = %+v, apply = %+v", index, preview, applied)
		}
	}
}

func TestMachineRejectsInvalidGeometryAndExhaustion(t *testing.T) {
	for _, limits := range [][2]uint64{{0, 1}, {1, 0}, {1, MaxRetainedRecords + 1}} {
		if machine, ok := NewMachine(limits[0], limits[1]); ok || machine != nil {
			t.Fatalf("accepted limits %+v", limits)
		}
	}
	machine := mustMachine(t, 1, 2)
	machine.revision = math.MaxUint64
	requireReason(t, machine.Apply(testCommand(OperationBeginExclusive, 1, 1)), ReasonExhausted, false)
	machine.revision = 0
	machine.epoch = math.MaxUint64
	requireReason(t, machine.Apply(Command{Operation: OperationCompactReleased, Epoch: math.MaxUint64}), ReasonExhausted, false)
}

func TestRetainedPinSpaceGeometry(t *testing.T) {
	if got := unsafe.Sizeof(storedPin{}); got != 48 {
		t.Fatalf("stored pin bytes = %d, want 48", got)
	}
	if got := unsafe.Sizeof(PinRecord{}); got != SnapshotRecordBytes {
		t.Fatalf("detached pin bytes = %d, want %d", got, SnapshotRecordBytes)
	}
	if got := unsafe.Sizeof(DrainRecord{}); got != 80 {
		t.Fatalf("drain bytes = %d, want 80", got)
	}
}

func BenchmarkMachineApplyIdempotentDrain(b *testing.B) {
	machine, ok := NewMachine(1, 1)
	if !ok {
		b.Fatal("machine")
	}
	command := testCommand(OperationBeginExclusive, 1, 1)
	if outcome := machine.Apply(command); !outcome.Mutated {
		b.Fatal(outcome)
	}
	b.ReportAllocs()
	for range b.N {
		outcome := machine.Apply(command)
		if outcome.Reason != ReasonIdempotent {
			b.Fatal(outcome)
		}
	}
}
