package replicatedstate

import (
	"bytes"
	"errors"
	"sort"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// lifetimeLedgerHead is homeLedgerHead with a two-byte request ID, so one
// machine can run more requests than a byte seed names.
func lifetimeLedgerHead(t *testing.T, fixture machineFixture, request uint16) (requestledger.HeadRecord, executionpin.Binding) {
	t.Helper()
	return homeLedgerRequestHead(t, fixture, requestledger.RequestID{0x7e, byte(request >> 8), byte(request)}, byte(request))
}

// createAcquire proposes the fused Create-and-Acquire a gateway proposes for
// an inline request and returns its applied completion code.
func (m *homeLedgerMachine) createAcquire(head requestledger.HeadRecord, binding executionpin.Binding, wall int64) (uint32, executionpin.PinID) {
	m.t.Helper()
	acquire, acquireRaw := homeLedgerAcquire(m.t, binding, uint64(wall)+20_000_000_000)
	payload, err := requestledger.AppendCreateAcquire(nil, head, acquireRaw)
	if err != nil {
		m.t.Fatal(err)
	}
	inner := homeLedgerInner(m.t, m.fixture, head, requestledger.Command{
		Operation: requestledger.OperationCreateAcquireExecutionPin, Revision: 1,
		SubjectDigest: requestledger.CreateAcquireDigest(head, acquireRaw), Payload: payload,
	})
	outer := homeLedgerOuter(m.t, m.fixture, m.next, homeLedgerPinNode, inner)
	m.applyAt(m.next, absoluteStamp(wall, 0), outer)
	return m.completion(outer).ResultCode, acquire.PinID
}

// ledgerImageTotals is what the ledger image scanner counts for rows alone.
func ledgerImageTotals(t *testing.T, machine *Machine, rows []transactionRowMutation) (uint64, uint64, uint64) {
	t.Helper()
	sorted := append([]transactionRowMutation(nil), rows...)
	sort.Slice(sorted, func(i, j int) bool { return bytes.Compare(sorted[i].key, sorted[j].key) < 0 })
	scan := newRequestLedgerImageScanner(machine.options.RequestLedgerCapacityBytes,
		machine.options.RequestLedgerCleanupReserveBytes, machine.options.RequestLedgerRange)
	for _, row := range sorted {
		var err error
		if row.key[0] == requestledger.OpenRequestStoragePrefix {
			err = scan.observeOpenRequest(row.key, row.value)
		} else {
			err = scan.observe(row.key, row.value)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := scan.finish(State{RequestLedgerRows: scan.rows, RequestLedgerResidentBytes: scan.resident,
		RequestLedgerReservedBytes: scan.reserved}); err != nil {
		t.Fatal(err)
	}
	return scan.rows, scan.resident, scan.reserved
}

// advanceToTerminalStage moves a Create-acquired request through one settled
// wave whose route pin is released, as seedTerminalStage does, by writing the
// ledger rows that wave leaves; the pin is the one Create acquired.
func (m *homeLedgerMachine) advanceToTerminalStage(head requestledger.HeadRecord) (requestledger.HeadRecord, requestledger.ContinuationRecord) {
	t := m.t
	t.Helper()
	home, _ := requestledger.Home(head.Key)
	openKey, err := requestledger.AppendOpenRequestKey(nil, head.Key)
	if err != nil {
		t.Fatal(err)
	}
	headRaw, _ := requestledger.AppendHead(nil, head)
	before := []transactionRowMutation{
		newTransactionPut(requestledger.AppendHeadKey(nil, home, head.KeyDigest), headRaw),
		newTransactionPut(openKey, requestLedgerOpenRequestValue[:]),
	}
	cursor := []byte("ledger-home fusion cursor")
	acquiring, err := requestledger.NewRoutePinAcquiring(head, requestledger.PinID{0xb1},
		requestLedgerStateTestDigest("route binding"), requestLedgerStateTestDigest("physical witness"),
		[]byte("acquire route pin"))
	if err != nil {
		t.Fatal(err)
	}
	if head, err = requestledger.AdvanceHeadRoutePin(head, requestledger.RoutePinRecord{}, acquiring, 2); err != nil {
		t.Fatal(err)
	}
	acquired, err := requestledger.RecordVerifiedRoutePinAcquired(acquiring, 2, []byte("acquired route pin"))
	if err != nil {
		t.Fatal(err)
	}
	if head, err = requestledger.AdvanceHeadRoutePin(head, acquiring, acquired, 3); err != nil {
		t.Fatal(err)
	}
	step := requestledger.StepRef{
		TargetSource: requestledger.PayloadSourcePlan, CommandSource: requestledger.PayloadSourcePlan,
		TargetOffset: 0, TargetLength: 1, CommandOffset: 1, CommandLength: 1,
		TargetDigest:  requestLedgerStateTestDigest("target"),
		CommandDigest: requestLedgerStateTestDigest("command"),
	}
	pending, err := requestledger.NewPendingWaveWithRoutePin(head, requestledger.PayloadBuildRecord{}, 4, acquired, []requestledger.StepRef{step})
	if err != nil {
		t.Fatal(err)
	}
	if head, err = requestledger.InstallPendingWave(head, pending, requestledger.PayloadBuildRecord{}, acquired); err != nil {
		t.Fatal(err)
	}
	continuation, err := requestledger.NewContinuation(head, pending, acquired, 5, 11, cursor, []byte("ledger-home fusion observation"))
	if err != nil {
		t.Fatal(err)
	}
	if head, err = requestledger.AdvancePending(head, pending, continuation); err != nil {
		t.Fatal(err)
	}
	releasing, err := requestledger.BeginRoutePinRelease(acquired, 3, []byte("release route pin"))
	if err != nil {
		t.Fatal(err)
	}
	if head, err = requestledger.AdvanceHeadRoutePin(head, acquired, releasing, 6); err != nil {
		t.Fatal(err)
	}
	released, err := requestledger.RecordVerifiedRoutePinReleased(releasing, 4, []byte("released route pin"))
	if err != nil {
		t.Fatal(err)
	}
	if head, err = requestledger.MarkRoutePinReleased(head, released, 7); err != nil {
		t.Fatal(err)
	}
	headRaw, _ = requestledger.AppendHead(nil, head)
	continuationRaw, _ := requestledger.AppendContinuation(nil, continuation)
	releasedRaw, _ := requestledger.AppendRoutePin(nil, released)
	after := []transactionRowMutation{
		newTransactionPut(requestledger.AppendHeadKey(nil, home, head.KeyDigest), headRaw),
		newTransactionPut(requestledger.AppendContinuationKey(nil, home, head.KeyDigest), continuationRaw),
		newTransactionPut(requestledger.AppendRoutePinKey(nil, home, head.KeyDigest), releasedRaw),
		newTransactionPut(openKey, requestLedgerOpenRequestValue[:]),
	}
	machine := m.fixture.machine
	beforeRows, beforeResident, beforeReserved := ledgerImageTotals(t, machine, before)
	afterRows, afterResident, afterReserved := ledgerImageTotals(t, machine, after)
	sort.Slice(after, func(i, j int) bool { return bytes.Compare(after[i].key, after[j].key) < 0 })
	meta := normalMeta(m.next)
	next := machine.nextState(meta, RecordNormal, normalEntryDigest(meta, []byte("terminal-stage fixture")))
	next.RequestLedgerRows += afterRows - beforeRows
	next.RequestLedgerResidentBytes += afterResident - beforeResident
	next.RequestLedgerReservedBytes += afterReserved - beforeReserved
	if err = machine.persistTransitionRows(next, nil, commandPlan{dataChainDigest: next.DataChainDigest}, after); err != nil {
		t.Fatal(err)
	}
	m.next++
	return head, continuation
}

// writeRequest runs one fault-free inline write's ledger-home entries: the
// fused Create-and-Acquire, then (after its wave) the fused terminal. It
// returns the Create-and-Acquire's result code; a refused one ends there.
func (m *homeLedgerMachine) writeRequest(request uint16, wall int64) uint32 {
	m.t.Helper()
	code, _, _, _ := m.writeRequestRecord(request, wall)
	return code
}

// writeRequestRecord is writeRequest returning the request's Create-time
// head, its binding and the pin record its acquisition installed.
func (m *homeLedgerMachine) writeRequestRecord(request uint16, wall int64) (uint32, requestledger.HeadRecord, executionpin.Binding, executionpin.Record) {
	t := m.t
	t.Helper()
	head, binding := lifetimeLedgerHead(t, m.fixture, request)
	created := head
	code, pinID := m.createAcquire(head, binding, wall)
	if code != ResultApplied {
		return code, created, binding, executionpin.Record{}
	}
	pin, found, err := m.fixture.machine.LookupExecutionPin(pinID)
	if err != nil || !found {
		t.Fatalf("request %d: Create-acquired pin found=%v err=%v", request, found, err)
	}
	head, continuation := m.advanceToTerminalStage(head)
	script := newTerminalScript(t, m, head, continuation, pin, m.next)
	outer := homeLedgerOuter(t, m.fixture, m.next, homeLedgerPinNode, script.fused)
	m.applyAt(m.next, raftmodel.EntryStamp{}, outer)
	if result := m.completion(outer); result.ResultCode != ResultApplied || result.Phase != requestledger.PhaseTerminal {
		t.Fatalf("request %d: fused terminal %+v", request, result)
	}
	return ResultApplied, created, binding, pin
}

// A fault-free write leaves no execution-pin record once its terminal entry
// releases the pin, so a ledger group admits writes without end: many times
// the pin bound of writes all apply, and the pin counters return to zero after
// each one, across reopen.
func TestExecutionPinRecordsEndWithTheirRequest(t *testing.T) {
	const bound = 8
	m := newHomeLedgerMachine(t)
	m.fixture.machine.options.executionPinBound = bound
	const wall = int64(1_000_000_000)
	baseline := m.fixture.machine.state
	for request := uint16(1); request <= 5*bound; request++ {
		if code := m.writeRequest(request, wall); code != ResultApplied {
			state := m.fixture.machine.state
			t.Fatalf("write %d refused with result %d: %d pin records (%d active), bound %d",
				request, code, state.ExecutionPinRecordCount, state.ActiveExecutionPinCount, bound)
		}
		if state := m.fixture.machine.state; state.ExecutionPinRecordCount != 0 ||
			state.ActiveExecutionPinCount != 0 || state.ExecutionPinResidentBytes != 0 {
			t.Fatalf("after write %d: %d pin records (%d active, %d bytes) remain",
				request, state.ExecutionPinRecordCount, state.ActiveExecutionPinCount, state.ExecutionPinResidentBytes)
		}
		if state := m.fixture.machine.state; state.SessionCount != baseline.SessionCount ||
			state.SessionSlotCount != baseline.SessionSlotCount ||
			state.AuthorityBindingCount != baseline.AuthorityBindingCount ||
			state.ExecutionSessionLapseCount != baseline.ExecutionSessionLapseCount {
			t.Fatalf("after write %d: sessions %d slots %d bindings %d lapse rows %d, baseline %+v",
				request, state.SessionCount, state.SessionSlotCount, state.AuthorityBindingCount,
				state.ExecutionSessionLapseCount, baseline)
		}
	}
	reopened := m.reopened()
	if !equalState(reopened.state, m.fixture.machine.state) ||
		reopened.state.ExecutionPinRecordCount != 0 || reopened.state.ActiveExecutionPinCount != 0 {
		t.Fatalf("reopened state %+v, applied %+v", reopened.state, m.fixture.machine.state)
	}
}

// Once a request's terminal entry has deleted its pin, nothing re-creates
// it. A zombie gateway's Acquire, Renew or Recover of the deleted pin is
// refused, as is an Acquire that reuses the request's key with another
// binding, or names a request never created; the replayed Create-and-Acquire
// is Create's exact duplicate and acquires nothing. None writes a pin row.
func TestDeletedExecutionPinIsNeverAcquiredAfresh(t *testing.T) {
	m := newHomeLedgerMachine(t)
	const wall = int64(1_000_000_000)
	code, head, binding, pin := m.writeRequestRecord(1, wall)
	if code != ResultApplied {
		t.Fatalf("write %d", code)
	}
	zombie := id128(0xd7)
	applySessionOpen(t, m.fixture.machine, m.next, executionPinSessionPrototype(m.fixture.binding, zombie))
	epoch := m.next
	m.next++
	acquire, acquireRaw := homeLedgerAcquire(t, binding, uint64(wall)+20_000_000_000)
	acquire.AuthorityNode, acquire.NextController = executionpin.ID(zombie), executionpin.ID(zombie)
	acquireCertificate, _ := pin.AcquireCertificate()
	acquireDigest, err := executionpin.AcquireCertificateDigest(acquireCertificate)
	if err != nil {
		t.Fatal(err)
	}
	renew := acquire
	renew.Operation, renew.AcquireCertificateDigest = executionpin.OperationRenew, acquireDigest
	renew.ExpectedController, renew.ExpectedControllerEpoch = pin.Controller, pin.ControllerEpoch
	renew.ExpectedLeaseExpiry, renew.ExpectedLeaseRevision = pin.LeaseExpiry, pin.LeaseRevision
	renew.NextController, renew.NextControllerEpoch = pin.Controller, pin.ControllerEpoch
	recover := renew
	recover.Operation = executionpin.OperationRecover
	recover.NextController, recover.NextControllerEpoch = executionpin.ID(zombie), pin.ControllerEpoch+1
	reused := binding
	reused.RequestDigest[0] ^= 0xff
	reusedAcquire := acquire
	reusedAcquire.Binding = reused
	reusedAcquire.PinID, err = executionpin.DerivePinID(reused)
	if err != nil {
		t.Fatal(err)
	}
	_, never := lifetimeLedgerHead(t, m.fixture, 0x7fff)
	neverAcquire := acquire
	neverAcquire.Binding = never
	neverAcquire.PinID, err = executionpin.DerivePinID(never)
	if err != nil {
		t.Fatal(err)
	}
	before := m.fixture.machine.state
	for sequence, command := range []executionpin.Command{acquire, renew, recover, reusedAcquire, neverAcquire} {
		raw := executionPinCommand(m.fixture.binding, zombie, epoch, uint64(sequence)+2, command)
		if err := m.fixture.machine.AdmitCommand(raw); !errors.Is(err, ErrExecutionPinRefused) ||
			errors.Is(err, ErrAdmissionBound) {
			t.Fatalf("operation %d admission = %v, want ErrExecutionPinRefused", command.Operation, err)
		}
		// Admission only predicts; a proposal admitted before the terminal
		// entry applies after it, and apply refuses it the same way.
		m.applyAt(m.next, absoluteStamp(wall, int32(sequence)+1), raw)
		outer, proof := openExecutionPinProof(t, m.fixture.machine, raw)
		if outer.ResultCode != ResultIndexConflict || proof.Found {
			t.Fatalf("operation %d applied after the pin ended: %+v %+v", command.Operation, outer, proof)
		}
	}
	// The gateway's own lost-reply replay of Create-and-Acquire.
	payload, err := requestledger.AppendCreateAcquire(nil, head, acquireRaw)
	if err != nil {
		t.Fatal(err)
	}
	inner := homeLedgerInner(t, m.fixture, head, requestledger.Command{
		Operation: requestledger.OperationCreateAcquireExecutionPin, Revision: 1,
		SubjectDigest: requestledger.CreateAcquireDigest(head, acquireRaw), Payload: payload,
	})
	replay := homeLedgerOuter(t, m.fixture, m.next, homeLedgerPinNode, inner)
	m.applyAt(m.next, absoluteStamp(wall, 9), replay)
	if result := m.completion(replay); result.ResultCode == ResultApplied && !result.ExactDuplicate {
		t.Fatalf("replayed Create-and-Acquire created again: %+v", result)
	}
	state := m.fixture.machine.state
	if state.ExecutionPinRecordCount != 0 || state.ActiveExecutionPinCount != 0 ||
		state.ExecutionPinResidentBytes != 0 || state.RequestLedgerRows != before.RequestLedgerRows {
		t.Fatalf("zombie commands wrote: %+v", state)
	}
	for _, id := range []executionpin.PinID{pin.PinID, reusedAcquire.PinID, neverAcquire.PinID} {
		if _, found, err := m.fixture.machine.LookupExecutionPin(id); err != nil || found {
			t.Fatalf("pin %x found=%t err=%v", id[:4], found, err)
		}
	}
}
