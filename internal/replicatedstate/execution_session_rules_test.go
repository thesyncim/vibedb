package replicatedstate

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
)

// TestExactReleaseOfALapsingSessionDeletesItsLapseRow retires and releases an
// execution session that never held a pin. The release deletes its lapse row
// and the state's lapse count falls with it, so reopen, which matches the
// count against the rows, rebuilds the same state.
func TestExactReleaseOfALapsingSessionDeletesItsLapseRow(t *testing.T) {
	r := newExecutionSessionReclaim(t)
	machine := r.fixture.machine
	client := id128(0x40)
	r.open(1_000, client)
	before := machine.state
	if before.ExecutionSessionLapseCount != 1 || r.rowsFor(client) != 4 {
		t.Fatalf("opened session: lapse rows %d, own rows %d", before.ExecutionSessionLapseCount, r.rowsFor(client))
	}
	if !r.lifecycleRetire(client, 1_100) || !r.lifecycleRelease(client, 1_200) {
		t.Fatal("retire and release did not apply")
	}
	after := machine.state
	if _, found := r.session(client); found || r.rowsFor(client) != 0 ||
		after.ExecutionSessionLapseCount != 0 || after.SessionCount != before.SessionCount-1 ||
		after.AuthorityBindingCount != before.AuthorityBindingCount-1 {
		t.Fatalf("after release: own rows %d, state %+v, before %+v", r.rowsFor(client), after, before)
	}
	r.reopen()
}

// TestAnExecutionSessionHoldsAtMostOnePin acquires one pin through session H,
// then proposes through H an Acquire of a second Sealed request's pin. It is
// refused as an index conflict and writes no pin; H and its pin are
// unchanged, and a fresh session acquires the second pin.
func TestAnExecutionSessionHoldsAtMostOnePin(t *testing.T) {
	r := newExecutionSessionReclaim(t)
	machine := r.fixture.machine
	first := r.seal(900, executionPinTestBinding())
	secondBinding := executionPinTestBinding()
	secondBinding.RequestKey = testExecutionPinRequestKey(2)
	second := r.seal(950, secondBinding)
	firstPin, err := executionpin.DerivePinID(first)
	if err != nil {
		t.Fatal(err)
	}
	secondPin, err := executionpin.DerivePinID(second)
	if err != nil {
		t.Fatal(err)
	}
	acquire := func(binding executionpin.Binding, pin executionpin.PinID, client replication.ID128) executionpin.Command {
		return executionpin.Command{
			Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
			AuthorityNode: executionpin.ID(client), AuthorityGeneration: 7,
			NextController: executionpin.ID(client), NextControllerEpoch: 1, NextLeaseExpiry: 50_000,
		}
	}
	holder, other := id128(0xd0), id128(0xd8)
	holderEpoch := r.open(1_000, holder)
	r.apply(1_100, executionSessionPinCommand(r.fixture.binding, holder, holderEpoch, 2, acquire(first, firstPin, holder)))
	held, found, _ := machine.LookupExecutionPin(firstPin)
	if !found {
		t.Fatal("the first acquire installed no pin")
	}
	before := machine.state
	command := executionSessionPinCommand(r.fixture.binding, holder, holderEpoch, 3, acquire(second, secondPin, holder))
	r.apply(1_200, command)
	if completion := r.completion(command); completion.ResultCode != ResultIndexConflict {
		t.Fatalf("second pin through a holder = %d, want an index conflict", completion.ResultCode)
	}
	if _, found, _ := machine.LookupExecutionPin(secondPin); found ||
		machine.state.ExecutionPinRecordCount != before.ExecutionPinRecordCount ||
		machine.state.SessionCount != before.SessionCount {
		t.Fatalf("the refused acquire wrote: second pin found=%t, state %+v", found, machine.state)
	}
	if still, _, _ := machine.LookupExecutionPin(firstPin); still != held {
		t.Fatalf("the holder's pin moved: %+v, was %+v", still, held)
	}
	otherEpoch := r.open(1_300, other)
	r.apply(1_400, executionSessionPinCommand(r.fixture.binding, other, otherEpoch, 2, acquire(second, secondPin, other)))
	got, found, _ := machine.LookupExecutionPin(secondPin)
	otherDigest := SessionKey(replication.CommandAuthorityExecutionSession, []byte("pin-controller"), other)
	if !found || got.HolderSession != executionpin.Digest(otherDigest) || got.HolderEpoch != otherEpoch {
		t.Fatalf("fresh session's acquire: found=%t %+v", found, got)
	}
	if _, found := r.session(holder); !found {
		t.Fatal("the first pin's holder session was reclaimed")
	}
	r.reopen()
}

// TestExecutionPinAdmissionNamesARefusalApartFromTheBound checks the two
// pre-admission answers a pin transition can get. One the pin's state
// refuses (here, a holder session's Acquire of a second pin) is
// ErrExecutionPinRefused; an Acquire of a Sealed request's pin at the
// group's pin bound is ErrAdmissionBound, a bound the proposer waits out,
// and never reads as a refused transition. Neither proposes anything.
func TestExecutionPinAdmissionNamesARefusalApartFromTheBound(t *testing.T) {
	r := newExecutionSessionReclaim(t)
	machine := r.fixture.machine
	machine.options.executionPinBound = 1
	first := r.seal(900, executionPinTestBinding())
	secondBinding := executionPinTestBinding()
	secondBinding.RequestKey = testExecutionPinRequestKey(2)
	second := r.seal(950, secondBinding)
	firstPin, err := executionpin.DerivePinID(first)
	if err != nil {
		t.Fatal(err)
	}
	secondPin, err := executionpin.DerivePinID(second)
	if err != nil {
		t.Fatal(err)
	}
	acquire := func(binding executionpin.Binding, pin executionpin.PinID, client replication.ID128) executionpin.Command {
		return executionpin.Command{
			Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
			AuthorityNode: executionpin.ID(client), AuthorityGeneration: 7,
			NextController: executionpin.ID(client), NextControllerEpoch: 1, NextLeaseExpiry: 50_000,
		}
	}
	holder, other := id128(0xd0), id128(0xd8)
	holderEpoch := r.open(1_000, holder)
	r.apply(1_100, executionSessionPinCommand(r.fixture.binding, holder, holderEpoch, 2, acquire(first, firstPin, holder)))
	if _, found, _ := machine.LookupExecutionPin(firstPin); !found {
		t.Fatal("the first acquire installed no pin")
	}
	refused := executionSessionPinCommand(r.fixture.binding, holder, holderEpoch, 3, acquire(second, secondPin, holder))
	if err := machine.AdmitCommand(refused); !errors.Is(err, ErrExecutionPinRefused) || errors.Is(err, ErrAdmissionBound) {
		t.Fatalf("a holder's second pin at admission = %v, want ErrExecutionPinRefused", err)
	}
	otherEpoch := r.open(1_300, other)
	bound := executionSessionPinCommand(r.fixture.binding, other, otherEpoch, 2, acquire(second, secondPin, other))
	if err := machine.AdmitCommand(bound); !errors.Is(err, ErrAdmissionBound) || errors.Is(err, ErrExecutionPinRefused) {
		t.Fatalf("a Sealed request's acquire at the pin bound = %v, want ErrAdmissionBound", err)
	}
	machine.options.executionPinBound = 2
	if err := machine.AdmitCommand(bound); err != nil {
		t.Fatalf("the same acquire under a larger bound = %v", err)
	}
}

// TestDataOpenAtTheSessionBoundReclaimsLapsedExecutionSessions fills the
// session bound with data sessions and one lapsing execution session. Every
// session holds an authority binding, so bindings equal the bound too. Once
// the lapse deadline passes, a data-class Open of a new identity is admitted
// and applies: no separate binding bound refuses it, its entry reclaims the
// lapsed session, and bindings still equal sessions.
func TestDataOpenAtTheSessionBoundReclaimsLapsedExecutionSessions(t *testing.T) {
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
	if machine.state.SessionCount != maxSessions || machine.state.AuthorityBindingCount != maxSessions {
		t.Fatalf("sessions %d bindings %d, want %d", machine.state.SessionCount, machine.state.AuthorityBindingCount, maxSessions)
	}
	deadline := int64(1_000) + ExecutionSessionLapse
	prototype := commandValue(r.fixture.binding, 1)
	prototype.ClientID = id128(0x7f)
	attempt := encodeCommand(t, sessionOpenFor(prototype))
	if err := machine.AdmitCommandAt(attempt, hlc.Timestamp{WallTime: deadline}); err != nil {
		t.Fatalf("admission of a data Open at the bound past a lapse deadline = %v", err)
	}
	r.apply(deadline, attempt)
	if completion := r.completion(attempt); completion.ResultCode != ResultSessionOpened {
		t.Fatalf("data Open at the bound = %+v", completion)
	}
	if _, found := r.session(lapsing); found || machine.state.SessionCount != maxSessions ||
		machine.state.AuthorityBindingCount != machine.state.SessionCount {
		t.Fatalf("lapsed session found=%t, sessions %d bindings %d", found,
			machine.state.SessionCount, machine.state.AuthorityBindingCount)
	}
	r.reopen()
}

// TestExecutionSessionReclaimDocumentsMatchesAWorstCaseReclaim builds the
// largest victim a reclaim deletes: a lapsing session whose full ring has
// every slot on its own historical fence. Planning its reclaim, as a
// takeover or an Open does, writes exactly executionSessionReclaimDocuments
// documents with the state row, and no more bytes than
// executionSessionReclaimBytes.
func TestExecutionSessionReclaimDocumentsMatchesAWorstCaseReclaim(t *testing.T) {
	for _, w := range []uint16{2, 5, 8} {
		r := newMinimumProfileExecutionSessionReclaimAt(t, w, true)
		machine := r.fixture.machine
		victim := id128(0x10)
		epoch := r.openAt(1_000, victim)
		binding := executionPinTestBinding()
		pin, err := executionpin.DerivePinID(binding)
		if err != nil {
			t.Fatal(err)
		}
		// No request is Sealed, so each Acquire is refused; each still takes
		// a retry slot under the fence current when it applied.
		for sequence := uint64(2); sequence <= uint64(w); sequence++ {
			r.fence(sequence)
			r.apply(1_000+int64(sequence), executionSessionPinCommand(machine.state.Binding, victim, epoch, sequence,
				executionpin.Command{
					Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
					AuthorityNode: executionpin.ID(victim), AuthorityGeneration: 7,
					NextController: executionpin.ID(victim), NextControllerEpoch: 1, NextLeaseExpiry: 50_000,
				}))
		}
		r.fence(uint64(w) + 1)
		view, found := r.session(victim)
		if !found || view.PhysicalSlotCount != w || machine.state.HistoricalFenceCount != uint64(w) {
			t.Fatalf("w=%d victim found=%t slots %d, fences %d", w, found, view.PhysicalSlotCount, machine.state.HistoricalFenceCount)
		}
		snapshot := pointSnapshot{live: r.fixture.system.Collection}
		var counts sessionReclaimCounts
		digest := SessionKey(replication.CommandAuthorityExecutionSession, []byte("pin-controller"), victim)
		rows, reclaimed, ok, err := planExecutionSessionReclaim(snapshot, digest, epoch, nil, &counts)
		if err != nil || !ok {
			t.Fatalf("w=%d plan reclaim: found=%t err=%v", w, ok, err)
		}
		var account sessionFenceAccount
		if err := account.removeSession(machine.state, snapshot, reclaimed); err != nil {
			t.Fatal(err)
		}
		if rows, err = account.appendRows(machine.state, snapshot, rows); err != nil {
			t.Fatal(err)
		}
		documents, bytes := len(rows)+1, 0
		for _, row := range rows {
			bytes += len(row.key) + len(row.value)
		}
		if documents != executionSessionReclaimDocuments(w) || documents != 4+2*int(w) ||
			bytes > executionSessionReclaimBytes(w) {
			t.Fatalf("w=%d reclaim writes %d documents, %d bytes; bound %d documents, %d bytes",
				w, documents, bytes, executionSessionReclaimDocuments(w), executionSessionReclaimBytes(w))
		}
	}
}

// TestPinSessionWritesReturnEveryCounterToBaseline runs six times a small
// injected pin bound of writes on one ledger-home group, each through its
// own pin session as a gateway does after a renewal: open the session,
// create the request, acquire through the session, then the fused terminal.
// After each write sessions, slots, bindings, lapse rows and pin records are
// back at the baseline, and a reopen rebuilds the same state.
func TestPinSessionWritesReturnEveryCounterToBaseline(t *testing.T) {
	const bound = 4
	m := newHomeLedgerMachine(t)
	machine := m.fixture.machine
	machine.options.executionPinBound = bound
	baseline := machine.state
	for request := 1; request <= 6*bound; request++ {
		head, binding := homeLedgerHead(t, m.fixture, byte(request))
		m.next = machine.state.Applied + 1
		_, _, epoch := applySessionOpen(t, machine, m.next, executionSessionPrototype(m.fixture.binding, homeLedgerPinNode))
		applyLedgerCreate(t, machine, m.fixture.binding, normalMeta(machine.state.Applied+1), head)
		m.next = machine.state.Applied + 1
		acquire, _ := homeLedgerAcquire(t, binding, 1_000)
		command := executionSessionPinCommand(machine.state.Binding, homeLedgerPinNode, epoch, 2, acquire)
		m.applyAt(m.next, raftmodel.EntryStamp{}, command)
		pin, found, err := machine.LookupExecutionPin(acquire.PinID)
		if err != nil || !found {
			t.Fatalf("write %d: acquire found=%t err=%v", request, found, err)
		}
		head, continuation := m.advanceToTerminalStage(head)
		releaseIndex := m.next
		script := newTerminalScript(t, m, head, continuation, pin, releaseIndex)
		fused := homeLedgerOuterAt(t, machine.state.Binding, 1, homeLedgerPinNode, script.fused)
		m.applyAt(releaseIndex, raftmodel.EntryStamp{}, fused)
		if completion := m.completion(fused); completion.ResultCode != ResultApplied {
			t.Fatalf("write %d: fused terminal %+v", request, completion)
		}
		state := machine.state
		if state.SessionCount != baseline.SessionCount || state.SessionSlotCount != baseline.SessionSlotCount ||
			state.AuthorityBindingCount != baseline.AuthorityBindingCount ||
			state.ExecutionSessionLapseCount != baseline.ExecutionSessionLapseCount ||
			state.ExecutionPinRecordCount != 0 || state.ActiveExecutionPinCount != 0 ||
			state.ExecutionPinResidentBytes != 0 {
			t.Fatalf("after write %d: %+v, baseline %+v", request, state, baseline)
		}
	}
	if reopened := m.reopened(); !equalState(reopened.state, machine.state) {
		t.Fatalf("reopened state %+v, applied %+v", reopened.state, machine.state)
	}
}

// TestSessionAcquireOfALedgerInstalledLeaseDoesNotPoisonTheMachine installs a
// pin through a sessionless Create-and-Acquire, then proposes through an
// execution session an Acquire naming exactly that lease. Looking up the
// session command's completion afterwards must answer, not fail the machine:
// the Acquire installed nothing, so it is refused as an index conflict.
func TestSessionAcquireOfALedgerInstalledLeaseDoesNotPoisonTheMachine(t *testing.T) {
	m := newHomeLedgerMachine(t)
	machine := m.fixture.machine
	const wall = int64(1_000_000_000)
	head, binding := lifetimeLedgerHead(t, m.fixture, 1)
	code, pinID := m.createAcquire(head, binding, wall)
	if code != ResultApplied {
		t.Fatalf("create-and-acquire = %d", code)
	}
	record, found, err := machine.LookupExecutionPin(pinID)
	if err != nil || !found || record.HolderEpoch != 0 {
		t.Fatalf("ledger-installed pin found=%t holder %d err=%v", found, record.HolderEpoch, err)
	}
	m.next = machine.state.Applied + 1
	_, _, epoch := applySessionOpen(t, machine, m.next, executionSessionPrototype(m.fixture.binding, homeLedgerPinNode))
	m.next = machine.state.Applied + 1
	acquire := executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pinID,
		AuthorityNode: executionpin.ID(homeLedgerPinNode), AuthorityGeneration: 7,
		NextController: record.Controller, NextControllerEpoch: record.ControllerEpoch,
		NextLeaseExpiry: record.LeaseExpiry,
	}
	command := executionSessionPinCommand(machine.state.Binding, homeLedgerPinNode, epoch, 2, acquire)
	m.applyAt(m.next, raftmodel.EntryStamp{}, command)
	lookup, err := machine.LookupCompletion(command)
	if err != nil {
		t.Fatalf("completion lookup of the session acquire: %v", err)
	}
	completion, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil || completion.ResultCode != ResultIndexConflict {
		t.Fatalf("session acquire of a ledger-installed lease = %+v err %v, want an index conflict", completion, err)
	}
	if after, _, _ := machine.LookupExecutionPin(pinID); after != record {
		t.Fatalf("the refused acquire moved the pin: %+v, was %+v", after, record)
	}
	if _, err := machine.LookupCompletion(command); err != nil {
		t.Fatalf("machine after the lookup: %v", err)
	}
	if reopened := m.reopened(); !equalState(reopened.state, machine.state) {
		t.Fatalf("reopened state %+v, applied %+v", reopened.state, machine.state)
	}
}
