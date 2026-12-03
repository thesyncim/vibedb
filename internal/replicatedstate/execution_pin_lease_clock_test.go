package replicatedstate

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
)

// TestExecutionPinTakeoverWaitsForCommitClockExpiryAcrossReopen drives the
// lease through real applies: writes that do not touch the pin leave it live
// however many there are, a takeover is refused until the replicated commit
// clock reaches the expiry, and the bumped epoch still fences the old holder
// after the machine reopens from disk.
func TestExecutionPinTakeoverWaitsForCommitClockExpiryAcrossReopen(t *testing.T) {
	store := newPersistentPinLedgerStore(t, 8, 1)
	defer store.close(t)
	if _, err := store.machine.InstallSnapshot(store.bootstrap); err != nil {
		t.Fatal(err)
	}
	client := id128(0xd0)
	applySessionOpen(t, store.machine, 2, executionPinSessionPrototype(store.binding, client))
	binding := sealExecutionPinRequestAt(t, store.machine, store.binding,
		stampedMeta(3, absoluteStamp(900, 0)), executionPinTestBinding())
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	// A pin transition through an execution session installs its proposer.
	holder, taker := executionpin.ID(client), executionpin.ID(client)
	const expiry = uint64(5_000)
	acquire := executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID(client), AuthorityGeneration: 7,
		NextController: holder, NextControllerEpoch: 1, NextLeaseExpiry: expiry,
	}
	sequence, index := uint64(2), uint64(4)
	seal := func(wall int64, binding executionpin.Binding) executionpin.Binding {
		t.Helper()
		sealed := sealExecutionPinRequestAt(t, store.machine, store.binding,
			stampedMeta(index, absoluteStamp(wall, 0)), binding)
		index++
		return sealed
	}
	apply := func(wall int64, logical int32, nested executionpin.Command) []byte {
		t.Helper()
		command := executionPinCommand(store.binding, client, 2, sequence, nested)
		if _, err := store.machine.ApplyNormal(stampedMeta(index, absoluteStamp(wall, logical)), command); err != nil {
			t.Fatal(err)
		}
		sequence++
		index++
		return command
	}
	apply(1_000, 0, acquire)
	original, found, err := store.machine.LookupExecutionPin(pin)
	if err != nil || !found {
		t.Fatalf("acquired pin: found=%t err=%v", found, err)
	}
	lease, ok := original.LeaseCertificate()
	if !ok || lease.LeaseExpiry != expiry {
		t.Fatalf("acquired lease = %+v", lease)
	}

	// Unrelated writes: other pins on the same group, stamped up to just
	// short of the expiry.
	for other := range 6 {
		unrelated := executionPinTestBinding()
		unrelated.RequestKey = testExecutionPinRequestKey(byte(other + 2))
		unrelated = seal(int64(1_500+500*other), unrelated)
		unrelatedPin, deriveErr := executionpin.DerivePinID(unrelated)
		if deriveErr != nil {
			t.Fatal(deriveErr)
		}
		apply(int64(1_500+500*other), 1, executionpin.Command{
			Operation: executionpin.OperationAcquire, Binding: unrelated, PinID: unrelatedPin,
			AuthorityNode: executionpin.ID(client), AuthorityGeneration: 7,
			NextController: holder, NextControllerEpoch: 1, NextLeaseExpiry: 60_000,
		})
	}
	read, err := store.machine.ExecutionPinRead(pin, 1)
	if err != nil || !read.Found || read.Record != original || read.CommitClock.WallTime != 4_000 {
		t.Fatalf("pin after unrelated writes = %+v, %v", read, err)
	}
	if executionpin.ValidateSideEffectFence(lease, read.Record, read.Fence.Applied, read.CommitClock) != nil {
		t.Fatal("unrelated writes expired a live lease")
	}

	acquireCertificate, ok := original.AcquireCertificate()
	if !ok {
		t.Fatal("missing acquire certificate")
	}
	acquireDigest, err := executionpin.AcquireCertificateDigest(acquireCertificate)
	if err != nil {
		t.Fatal(err)
	}
	recover := acquire
	recover.Operation = executionpin.OperationRecover
	recover.ExpectedController, recover.ExpectedControllerEpoch = holder, 1
	recover.ExpectedLeaseExpiry, recover.ExpectedLeaseRevision = expiry, original.LeaseRevision
	recover.NextController, recover.NextControllerEpoch, recover.NextLeaseExpiry = taker, 2, 9_000
	recover.AcquireCertificateDigest = acquireDigest
	early := apply(4_999, 7, recover)
	if outer, _ := openExecutionPinProof(t, store.machine, early); outer.ResultCode != ResultIntentBusy {
		t.Fatalf("takeover before expiry = %d", outer.ResultCode)
	}
	if got, _, _ := store.machine.LookupExecutionPin(pin); got != original {
		t.Fatal("refused takeover changed the pin")
	}
	won := apply(5_000, 0, recover)
	if outer, proof := openExecutionPinProof(t, store.machine, won); outer.ResultCode != ResultApplied ||
		proof.Lease.Controller != taker || proof.Lease.ControllerEpoch != 2 || proof.Lease.LeaseExpiry != 9_000 {
		t.Fatalf("takeover at expiry = %+v %+v", outer, proof)
	}

	store.reopen(t)
	read, err = store.machine.ExecutionPinRead(pin, 1)
	if err != nil || !read.Found || read.Record.Controller != taker || read.Record.ControllerEpoch != 2 ||
		read.CommitClock.WallTime != 5_000 {
		t.Fatalf("pin after reopen = %+v, %v", read, err)
	}
	if executionpin.ValidateSideEffectFence(lease, read.Record, read.Fence.Applied, read.CommitClock) == nil {
		t.Fatal("superseded lease authorized a side effect after reopen")
	}
	newLease, ok := read.Record.LeaseCertificate()
	if !ok || executionpin.ValidateSideEffectFence(newLease, read.Record, read.Fence.Applied, read.CommitClock) != nil {
		t.Fatal("recovered lease lost its authority across reopen")
	}
	// The old holder's renewal carries its old epoch and is refused.
	staleRenew := recover
	staleRenew.Operation = executionpin.OperationRenew
	staleRenew.NextController, staleRenew.NextControllerEpoch, staleRenew.NextLeaseExpiry = holder, 1, 9_500
	stale := apply(5_100, 0, staleRenew)
	if outer, _ := openExecutionPinProof(t, store.machine, stale); outer.ResultCode != ResultIntentBusy {
		t.Fatalf("stale-epoch renewal = %d", outer.ResultCode)
	}
	if got, _, _ := store.machine.LookupExecutionPin(pin); got != read.Record {
		t.Fatal("stale-epoch renewal changed the pin")
	}
}
