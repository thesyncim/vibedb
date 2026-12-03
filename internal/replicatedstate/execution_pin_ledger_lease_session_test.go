package replicatedstate

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
)

// A pin the sessionless fused Create-and-Acquire installed is renewed through
// a pin session the gateway opens later, which becomes its holder; a second
// Renew through that holder applies too, and the fused terminal releases the
// pin and reclaims the holder: every counter returns to its baseline and a
// reopen rebuilds the same state.
func TestALedgerInstalledLeaseRenewedThroughASessionIsReleasedByTheTerminal(t *testing.T) {
	m := newHomeLedgerMachine(t)
	machine := m.fixture.machine
	baseline := machine.state
	const wall = int64(1_000_000_000)
	head, binding := lifetimeLedgerHead(t, m.fixture, 1)
	code, pinID := m.createAcquire(head, binding, wall)
	if code != ResultApplied {
		t.Fatalf("create-and-acquire = %d", code)
	}
	record, _, _ := machine.LookupExecutionPin(pinID)
	certificate, _ := record.AcquireCertificate()
	certificateDigest, _ := executionpin.AcquireCertificateDigest(certificate)

	m.next = machine.state.Applied + 1
	_, _, epoch := applySessionOpen(t, machine, m.next, executionSessionPrototype(m.fixture.binding, homeLedgerPinNode))
	m.next = machine.state.Applied + 1
	renew := executionpin.Command{
		Operation: executionpin.OperationRenew, Binding: binding, PinID: pinID,
		AuthorityNode: executionpin.ID(homeLedgerPinNode), AuthorityGeneration: 7,
		ExpectedController: record.Controller, ExpectedControllerEpoch: record.ControllerEpoch,
		ExpectedLeaseExpiry: record.LeaseExpiry, ExpectedLeaseRevision: record.LeaseRevision,
		NextController: record.Controller, NextControllerEpoch: record.ControllerEpoch,
		NextLeaseExpiry: record.LeaseExpiry + 5_000_000_000, AcquireCertificateDigest: certificateDigest,
	}
	renewBytes := executionSessionPinCommand(machine.state.Binding, homeLedgerPinNode, epoch, 2, renew)
	m.applyAt(m.next, absoluteStamp(wall+1_000, 0), renewBytes)
	if completion, proof := openExecutionPinProof(t, machine, renewBytes); completion.ResultCode != ResultApplied || !proof.Found {
		t.Fatalf("session renew of a ledger-installed lease = %+v %+v", completion, proof)
	}
	renewed, _, _ := machine.LookupExecutionPin(pinID)
	holder := SessionKey(replication.CommandAuthorityExecutionSession, []byte("pin-controller"), homeLedgerPinNode)
	if renewed.HolderSession != executionpin.Digest(holder) || renewed.HolderEpoch != epoch {
		t.Fatalf("holder after renew %x/%d", renewed.HolderSession, renewed.HolderEpoch)
	}
	again := renew
	again.ExpectedLeaseExpiry, again.ExpectedLeaseRevision = renewed.LeaseExpiry, renewed.LeaseRevision
	again.NextLeaseExpiry = renewed.LeaseExpiry + 1_000_000_000
	againBytes := executionSessionPinCommand(machine.state.Binding, homeLedgerPinNode, epoch, 3, again)
	m.next = machine.state.Applied + 1
	m.applyAt(m.next, absoluteStamp(wall+2_000, 0), againBytes)
	if completion, _ := openExecutionPinProof(t, machine, againBytes); completion.ResultCode != ResultApplied {
		t.Fatalf("second renew through the holder = %+v", completion)
	}

	head, continuation := m.advanceToTerminalStage(head)
	pin, _, _ := machine.LookupExecutionPin(pinID)
	script := newTerminalScript(t, m, head, continuation, pin, m.next)
	outer := homeLedgerOuter(t, m.fixture, m.next, homeLedgerPinNode, script.fused)
	m.applyAt(m.next, raftmodel.EntryStamp{}, outer)
	if result := m.completion(outer); result.ResultCode != ResultApplied {
		t.Fatalf("terminal = %+v", result)
	}
	state := machine.state
	if state.SessionCount != baseline.SessionCount || state.AuthorityBindingCount != baseline.AuthorityBindingCount ||
		state.ExecutionPinRecordCount != 0 || state.ExecutionSessionLapseCount != baseline.ExecutionSessionLapseCount ||
		state.SessionSlotCount != baseline.SessionSlotCount {
		t.Fatalf("after terminal %+v, baseline %+v", state, baseline)
	}
	if reopened := m.reopened(); !equalState(reopened.state, machine.state) {
		t.Fatal("reopen rebuilt a different state")
	}
}
