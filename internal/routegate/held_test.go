package routegate

import "testing"

// A drain stays pending while the owner reports held transactions, whatever
// the retained pin records, and activates in the same step that clears the last hold. The
// stored head never carries the count, so a gate restored from its head and
// given the same count reports the same status.
func TestHeldTransactionsKeepDrainPendingUntilReleased(t *testing.T) {
	machine := mustMachine(t, 3, 8)
	machine.SetHeldTransactions(2)
	seedPins(t, machine, testPin(3, 1, PinReleased))
	drain := testCommand(OperationBeginExclusive, 3, 90)
	requireReason(t, machine.Apply(drain), ReasonDrainPending, true)
	status := machine.Status()
	if status.Drain.State != DrainPending || status.ActivePins != 0 || status.HeldTransactions != 2 {
		t.Fatalf("status with held transactions = %+v, want a pending drain", status)
	}

	head, err := AppendHead(nil, status)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := OpenHead(head)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Drain.State != DrainActive || stored.HeldTransactions != 0 {
		t.Fatalf("stored head = %+v, want the pin-only drain state and no count", stored)
	}
	restored, err := RestoreMachine(stored, 8, machine.Records(nil))
	if err != nil {
		t.Fatal(err)
	}
	restored.SetHeldTransactions(2)
	if restored.Status() != status {
		t.Fatalf("restored status = %+v, want %+v", restored.Status(), status)
	}
	// An operation that abandons its drain while transactions still hold it
	// releases it; the group stops refusing prepares at once.
	release := testCommand(OperationReleaseExclusive, 3, 90)
	requireReason(t, restored.Apply(release), ReasonDrainReleased, true)
	if restored.Draining() || restored.Status().Drain.State != DrainReleased {
		t.Fatalf("released held drain = %+v", restored.Status())
	}

	encoded, err := AppendOutcome(nil, Outcome{Reason: ReasonDrainBusy, Status: status})
	if err != nil {
		t.Fatal(err)
	}
	if opened, err := OpenOutcome(encoded); err != nil || opened.Status != status {
		t.Fatalf("outcome round trip = %+v, %v", opened, err)
	}
	read, err := AppendStatus(nil, status)
	if err != nil {
		t.Fatal(err)
	}
	if opened, err := OpenStatus(read); err != nil || opened != status {
		t.Fatalf("status round trip = %+v, %v", opened, err)
	}

	machine.SetHeldTransactions(1)
	if machine.Status().Drain.State != DrainPending {
		t.Fatalf("drain activated with a hold left: %+v", machine.Status())
	}
	machine.SetHeldTransactions(0)
	if got := machine.Status(); got.Drain.State != DrainActive || got.Revision != status.Revision {
		t.Fatalf("status after the last hold = %+v, want an active drain at the same revision", got)
	}
	requireReason(t, machine.Apply(release), ReasonDrainReleased, true)
}

// A drain begun while transactions are held and no pin is active reports
// pending, and an active drain status with a nonzero count is not canonical.
func TestHeldTransactionsDrainBeginAndStatusValidity(t *testing.T) {
	machine := mustMachine(t, 1, 4)
	machine.SetHeldTransactions(1)
	requireReason(t, machine.Apply(testCommand(OperationBeginExclusive, 1, 7)), ReasonDrainPending, true)
	if !machine.Draining() || machine.Status().Drain.State != DrainPending {
		t.Fatalf("status = %+v, want a pending drain", machine.Status())
	}
	bad := machine.Status()
	bad.Drain.State = DrainActive
	if _, err := AppendStatus(nil, bad); err == nil {
		t.Fatal("encoded an active drain over a held transaction")
	}
	if _, err := AppendOutcome(nil, Outcome{Reason: ReasonDrainBusy, Status: bad}); err == nil {
		t.Fatal("encoded an outcome with an active drain over a held transaction")
	}
}
