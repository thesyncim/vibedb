package replicatedstate

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
)

// TestFusedTerminalReclaimsTheReleasedPinsHolderSession installs a pin's
// lease through an execution session whose retry slots sit on two historical
// fences, then releases the pin with the fused PrepareReleaseComplete. That
// one entry deletes the holder session whole: header, every slot, its scoped
// binding and every fence reference. A reopen rebuilds the same state, and
// the holder's next command is refused as retry-retired.
func TestFusedTerminalReclaimsTheReleasedPinsHolderSession(t *testing.T) {
	m := newHomeLedgerMachine(t)
	machine := m.fixture.machine
	head, binding := homeLedgerHead(t, m.fixture, 0x63)
	_, _, epoch := applySessionOpen(t, machine, 2, executionSessionPrototype(m.fixture.binding, homeLedgerPinNode))
	applyLedgerCreate(t, machine, m.fixture.binding, normalMeta(3), head)
	m.next = 4
	acquire, _ := homeLedgerAcquire(t, binding, 1_000)
	m.applyAt(m.next, raftmodel.EntryStamp{}, executionSessionPinCommand(machine.state.Binding, homeLedgerPinNode, epoch, 2, acquire))
	// Each Renew lands after a fence, so the holder's ring references the
	// fences its earlier slots were written under.
	for sequence := uint64(3); sequence <= 4; sequence++ {
		applyAccountedTestFence(t, machine, sequence, sequence)
		m.next = machine.state.Applied + 1
		record, found, err := machine.LookupExecutionPin(acquire.PinID)
		if err != nil || !found {
			t.Fatal("pin", err)
		}
		certificate, _ := record.AcquireCertificate()
		certificateDigest, err := executionpin.AcquireCertificateDigest(certificate)
		if err != nil {
			t.Fatal(err)
		}
		renew := acquire
		renew.Operation = executionpin.OperationRenew
		renew.ExpectedController, renew.ExpectedControllerEpoch = record.Controller, record.ControllerEpoch
		renew.ExpectedLeaseExpiry, renew.ExpectedLeaseRevision = record.LeaseExpiry, record.LeaseRevision
		renew.NextLeaseExpiry = record.LeaseExpiry + 1
		renew.AcquireCertificateDigest = certificateDigest
		renewBytes := executionSessionPinCommand(machine.state.Binding, homeLedgerPinNode, epoch, sequence, renew)
		m.applyAt(m.next, raftmodel.EntryStamp{}, renewBytes)
		if completion, _ := openExecutionPinProof(t, machine, renewBytes); completion.ResultCode != ResultApplied {
			t.Fatalf("renew %d = %+v", sequence, completion)
		}
	}
	pin, _, _ := machine.LookupExecutionPin(acquire.PinID)
	holder := SessionKey(replication.CommandAuthorityExecutionSession, []byte("pin-controller"), homeLedgerPinNode)
	if pin.HolderSession != executionpin.Digest(holder) || pin.HolderEpoch != epoch {
		t.Fatalf("pin holder %x/%d, want %x/%d", pin.HolderSession, pin.HolderEpoch, holder, epoch)
	}
	if machine.state.HistoricalFenceCount != 2 || machine.state.HistoricalFenceSlots == 0 {
		t.Fatalf("historical fences %d rows %d slots, want the holder's ring on two",
			machine.state.HistoricalFenceCount, machine.state.HistoricalFenceSlots)
	}
	head, continuation := m.advanceToTerminalStage(head)
	releaseIndex := m.next
	script := newTerminalScript(t, m, head, continuation, pin, releaseIndex)
	before := machine.state
	fused := homeLedgerOuterAt(t, machine.state.Binding, 1, homeLedgerPinNode, script.fused)
	m.applyAt(releaseIndex, raftmodel.EntryStamp{}, fused)
	if completion := m.completion(fused); completion.ResultCode != ResultApplied {
		t.Fatalf("fused terminal %+v", completion)
	}
	if _, found, err := machine.LookupExecutionPin(acquire.PinID); err != nil || found {
		t.Fatalf("the released pin's record survived: found=%t err=%v", found, err)
	}
	if _, found, err := sessionAt(pointSnapshot{live: m.fixture.system.Collection}, SessionStorageKey(holder), nil); err != nil || found {
		t.Fatalf("the released pin's holder session survived: found=%t err=%v", found, err)
	}
	after := machine.state
	if after.SessionCount != before.SessionCount-1 ||
		after.AuthorityBindingCount != before.AuthorityBindingCount-1 ||
		after.SessionSlotCount != before.SessionSlotCount-uint64(min(uint64(machine.options.RetryWindow), 4)) ||
		after.HistoricalFenceCount != 0 || after.HistoricalFenceSlots != 0 ||
		after.ExecutionSessionLapseCount != 0 ||
		after.ExecutionPinRecordCount != before.ExecutionPinRecordCount-1 ||
		after.ActiveExecutionPinCount != after.ExecutionPinRecordCount {
		t.Fatalf("fused terminal counters %+v, before %+v", after, before)
	}
	reopened := m.reopened()
	if !equalState(reopened.state, after) {
		t.Fatalf("reopened state %+v, applied %+v", reopened.state, after)
	}
	// The holder's next command names a reclaimed epoch.
	renew := acquire
	renew.Operation = executionpin.OperationRenew
	renew.ExpectedController, renew.ExpectedControllerEpoch = pin.Controller, pin.ControllerEpoch
	renew.ExpectedLeaseExpiry, renew.ExpectedLeaseRevision = pin.LeaseExpiry, pin.LeaseRevision
	renew.NextLeaseExpiry = pin.LeaseExpiry + 1
	certificate, _ := pin.AcquireCertificate()
	renew.AcquireCertificateDigest, _ = executionpin.AcquireCertificateDigest(certificate)
	late := executionSessionPinCommand(reopened.state.Binding, homeLedgerPinNode, epoch, 5, renew)
	if err := reopened.AdmitCommand(late); !errors.Is(err, ErrRetryRetired) {
		t.Fatalf("holder's command after the fused terminal: %v", err)
	}
}
