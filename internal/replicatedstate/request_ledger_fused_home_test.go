package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
)

// homeLedgerMachine applies outer commands to one request-ledger machine at
// chosen indexes; a gap is filled with empty entries.
type homeLedgerMachine struct {
	t       *testing.T
	fixture machineFixture
	next    uint64
}

func newHomeLedgerMachine(t *testing.T) *homeLedgerMachine {
	t.Helper()
	fixture := newRequestLedgerMachineFixture(t, 64<<20)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	return &homeLedgerMachine{t: t, fixture: fixture, next: 2}
}

func (m *homeLedgerMachine) applyAt(index uint64, stamp raftmodel.EntryStamp, command []byte) {
	m.t.Helper()
	for m.next < index {
		if _, err := m.fixture.machine.ApplyNormal(normalMeta(m.next), nil); err != nil {
			m.t.Fatal(err)
		}
		m.next++
	}
	if m.next != index {
		m.t.Fatalf("apply at %d after %d", index, m.next)
	}
	meta := normalMeta(index)
	meta.Stamp = stamp
	if _, err := m.fixture.machine.ApplyNormal(meta, command); err != nil {
		m.t.Fatal(err)
	}
	m.next++
}

func (m *homeLedgerMachine) completion(command []byte) RequestLedgerCompletionResult {
	m.t.Helper()
	return requestLedgerCompletionForCommand(m.t, m.fixture.machine, command)
}

// homeLedgerRecords returns every lifecycle record of key as stored.
func (m *homeLedgerMachine) records(key requestledger.RequestKey) map[RequestLedgerReadKind][]byte {
	m.t.Helper()
	records := make(map[RequestLedgerReadKind][]byte)
	for _, kind := range []RequestLedgerReadKind{
		RequestLedgerReadHead, RequestLedgerReadRoutePin, RequestLedgerReadContinuation,
		RequestLedgerReadPending, RequestLedgerReadTerminal, RequestLedgerReadPrepared,
		RequestLedgerReadSchemaPin,
	} {
		read := RequestLedgerReadRequest{
			Key: key, ExpectedRangeIdentity: m.fixture.machine.options.RequestLedgerRange.Identity,
			Kind: kind, MinimumApplied: 1, MaxBytes: uint32(RequestLedgerReadMaxBytes(kind)),
		}
		result, err := m.fixture.machine.RequestLedgerReadInto(read, make([]byte, 0, read.MaxBytes))
		if err != nil {
			m.t.Fatalf("read %d: %v", kind, err)
		}
		if result.Found && result.AuthoritativeKind == kind {
			records[kind] = bytes.Clone(result.Value)
		}
	}
	return records
}

type homeLedgerCounters struct {
	usage                    RequestLedgerUsage
	pins, active, pinResiden uint64
}

func (m *homeLedgerMachine) counters() homeLedgerCounters {
	m.t.Helper()
	usage, err := m.fixture.machine.RequestLedgerUsage()
	if err != nil {
		m.t.Fatal(err)
	}
	state := m.fixture.machine.state
	return homeLedgerCounters{usage: usage, pins: state.ExecutionPinRecordCount,
		active: state.ActiveExecutionPinCount, pinResiden: state.ExecutionPinResidentBytes}
}

// reopened closes the machine's system collection, reopens it from its file
// and opens a machine over it, so its counters are rebuilt from the rows.
func (m *homeLedgerMachine) reopened() *Machine {
	m.t.Helper()
	if err := m.fixture.system.Collection.Close(); err != nil {
		m.t.Fatal(err)
	}
	file, err := os.OpenFile(filepath.Join(m.fixture.dir, "system.vdb"), os.O_RDWR, 0)
	if err != nil {
		m.t.Fatal(err)
	}
	m.t.Cleanup(func() { _ = file.Close() })
	collection, err := durable.Open(file, durable.Options{OpaqueValues: true,
		MaxDocumentBytes: requestledger.MaxCommandBytes, MaxBatchDocuments: requestledger.MaxAckGCDeleteRows + 8,
		MaxBatchBytes: 128 << 20, ResidentBytes: 192 << 20})
	if err != nil {
		m.t.Fatal(err)
	}
	m.t.Cleanup(func() { _ = collection.Close() })
	m.fixture.system = systemTargetOf(collection)
	reopened, err := Open(m.fixture.binding, m.fixture.bootstrap, m.fixture.system,
		UserCollection{Name: "docs", Target: m.fixture.user}, m.fixture.log, m.fixture.machine.options)
	if err != nil {
		m.t.Fatal("reopen", err)
	}
	m.fixture.machine = reopened
	return reopened
}

func requireSameHomeLedger(t *testing.T, stage string, key requestledger.RequestKey, unfused, fused *homeLedgerMachine) {
	t.Helper()
	want, got := unfused.records(key), fused.records(key)
	if len(got) != len(want) {
		t.Fatalf("%s: %d records, sequence left %d", stage, len(got), len(want))
	}
	for kind, raw := range want {
		if !bytes.Equal(got[kind], raw) {
			t.Fatalf("%s: record kind %d differs from the sequence's", stage, kind)
		}
	}
	if gotCounters, wantCounters := fused.counters(), unfused.counters(); gotCounters != wantCounters {
		t.Fatalf("%s: counters %+v, sequence left %+v", stage, gotCounters, wantCounters)
	}
	for _, machine := range []*homeLedgerMachine{unfused, fused} {
		live := machine.fixture.machine.state
		state := machine.reopened().state
		if state.ExecutionPinRecordCount != live.ExecutionPinRecordCount ||
			state.ActiveExecutionPinCount != live.ActiveExecutionPinCount ||
			state.ExecutionPinResidentBytes != live.ExecutionPinResidentBytes ||
			state.RequestLedgerRows != live.RequestLedgerRows ||
			state.RequestLedgerResidentBytes != live.RequestLedgerResidentBytes ||
			state.RequestLedgerReservedBytes != live.RequestLedgerReservedBytes {
			t.Fatalf("%s: reopen rebuilt different counters", stage)
		}
	}
}

// homeLedgerOuter frames one inner ledger command as the authenticated
// gateway node pinNode proposes it.
func homeLedgerOuter(t *testing.T, fixture machineFixture, sequence uint64, pinNode replication.ID128, inner []byte) []byte {
	t.Helper()
	return homeLedgerOuterAt(t, fixture.binding, sequence, pinNode, inner)
}

// homeLedgerOuterAt is homeLedgerOuter at the serving fence binding.
func homeLedgerOuterAt(t *testing.T, binding Binding, sequence uint64, pinNode replication.ID128, inner []byte) []byte {
	t.Helper()
	outer := commandValue(binding, sequence)
	outer.ClientID = pinNode
	outer.Kind, outer.AuthorityClass, outer.Batches, outer.RequestLedger =
		replication.CommandRequestLedger, replication.CommandAuthorityRequestLedger, nil, inner
	outer.Fingerprint = sha256.Sum256(inner)
	return encodeCommand(t, outer)
}

func homeLedgerInner(t *testing.T, fixture machineFixture, head requestledger.HeadRecord, command requestledger.Command) []byte {
	t.Helper()
	home, err := requestledger.Home(head.Key)
	if err != nil {
		t.Fatal(err)
	}
	command.KeyDigest, command.RequestDigest, command.PlanRoot = head.KeyDigest, head.RequestDigest, head.PlanRoot
	command.ExpectedRangeIdentity, command.Home = fixture.machine.options.RequestLedgerRange.Identity, home
	raw, err := requestledger.AppendCommand(nil, command)
	if err != nil {
		t.Fatalf("operation %d: %v", command.Operation, err)
	}
	return raw
}

// homeLedgerHead is one inline request head and the execution-pin binding its
// recipe seals.
func homeLedgerHead(t *testing.T, fixture machineFixture, seed byte) (requestledger.HeadRecord, executionpin.Binding) {
	t.Helper()
	plan, err := requestledger.AppendPlan(nil, []byte("ledger-home fusion recipe"))
	if err != nil {
		t.Fatal(err)
	}
	key := requestledger.RequestKey{
		Scope:        requestledger.ScopeAuthenticated,
		TenantDigest: requestLedgerStateTestDigest("ledger-home fusion tenant"),
		Principal:    requestledger.PrincipalID{0x41}, Request: requestledger.RequestID{seed},
	}
	requestDigest := requestLedgerStateTestDigest("ledger-home fusion request")
	binding := executionpin.Binding{
		RequestKey: mustExecutionPinRequestKey(t, key), RequestDigest: executionpin.Digest(requestDigest),
		CatalogGeneration:         7,
		SchemaManifestDigest:      executionpin.Digest(requestLedgerStateTestDigest("fusion schema")),
		TransactionManifestDigest: executionpin.Digest(requestLedgerStateTestDigest("fusion manifest")),
		TargetAuthorityRoot:       executionpin.Digest(requestLedgerStateTestDigest("fusion authority")),
		TargetCount:               2,
		ExecutionContractDigest:   executionpin.Digest(requestLedgerStateTestDigest("fusion contract")),
		LedgerHomeGroup:           executionpin.ID(fixture.binding.GroupID),
	}
	pinDigest, err := executionpin.BindingDigest(binding)
	if err != nil {
		t.Fatal(err)
	}
	cursor := []byte("ledger-home fusion cursor")
	contract := requestledger.ExecutionContract{
		CatalogGeneration: 7, PinID: requestledger.PinID{0xa1, seed}, PinDigest: requestledger.Digest(pinDigest),
		RouteSchemaCertificateDigest: requestLedgerStateTestDigest("fusion route certificate"),
		MaxPendingWaveBytes:          requestledger.MaxPendingWaveRecordBytes,
		MaxContinuationBytes:         requestledger.MaxContinuationRecordBytes,
		MaxTerminalBytes:             requestledger.MaxLifecyclePayloadBytes,
		PlanBuildID:                  requestLedgerStateTestDigest("fusion plan build"), PlanBuildGeneration: 1,
		PlanningLeaseSpan: requestledger.MaxPlanningLeaseSpan, PlanningLeaseGeneration: 1,
		TerminalTransitionTag: 11, FinalWaveCount: 1,
		TerminalStateDigest:        requestledger.NextStateDigest(11, cursor),
		TerminalSummaryDigest:      requestLedgerStateTestDigest("fusion terminal summary"),
		AbortTerminalTransitionTag: 12, AbortFinalWaveCount: 1,
		AbortTerminalStateDigest: requestledger.NextStateDigest(12, cursor),
	}
	head, err := requestledger.NewHeadWithExecutionContract(
		key, requestDigest, requestLedgerStateTestDigest("fusion terminal contract"), contract, plan)
	if err != nil || head.Phase != requestledger.PhaseSealed {
		t.Fatalf("inline head phase=%d err=%v", head.Phase, err)
	}
	return head, binding
}

var homeLedgerPinNode = id128(0xd4)

func homeLedgerAcquire(t *testing.T, binding executionpin.Binding, expiry uint64) (executionpin.Command, []byte) {
	t.Helper()
	pinID, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	acquire := executionpin.Command{Operation: executionpin.OperationAcquire, Binding: binding, PinID: pinID,
		AuthorityNode: executionpin.ID(homeLedgerPinNode), AuthorityGeneration: 7,
		NextController: executionpin.ID(homeLedgerPinNode), NextControllerEpoch: 1, NextLeaseExpiry: expiry}
	raw, err := executionpin.AppendCommand(nil, acquire)
	if err != nil {
		t.Fatal(err)
	}
	return acquire, raw
}

// The fused Create-and-Acquire leaves exactly the ledger records and the
// ledger and pin accounting of Create followed by the pin Acquire, and a pin
// record equal to that sequence's except where one entry replaces two: the
// authority and command digests name the ledger entry instead of a
// pin-session envelope, and the applied indexes name its one entry. It replays
// as an exact duplicate after a lost reply, and a different or refused
// Acquire writes nothing.
func TestRequestLedgerCreateAcquireMatchesItsSequence(t *testing.T) {
	unfused, fused := newHomeLedgerMachine(t), newHomeLedgerMachine(t)
	head, binding := homeLedgerHead(t, unfused.fixture, 0x51)
	const wall = int64(1_000_000_000)
	expiry := uint64(wall) + 20_000_000_000
	acquire, acquireRaw := homeLedgerAcquire(t, binding, expiry)
	headRaw, err := requestledger.AppendHead(nil, head)
	if err != nil {
		t.Fatal(err)
	}
	create := homeLedgerInner(t, unfused.fixture, head, requestledger.Command{
		Operation: requestledger.OperationCreate, Revision: 1,
		SubjectDigest: head.TerminalContractDigest, Payload: headRaw,
	})
	fusedPayload, err := requestledger.AppendCreateAcquire(nil, head, acquireRaw)
	if err != nil {
		t.Fatal(err)
	}
	fusedInner := homeLedgerInner(t, fused.fixture, head, requestledger.Command{
		Operation: requestledger.OperationCreateAcquireExecutionPin, Revision: 1,
		SubjectDigest: requestledger.CreateAcquireDigest(head, acquireRaw), Payload: fusedPayload,
	})
	stamp := absoluteStamp(wall, 0)

	// The sequence: Create at 10, then the pin session's Acquire at 12.
	applySessionOpen(t, unfused.fixture.machine, 2, executionPinSessionPrototype(unfused.fixture.binding, homeLedgerPinNode))
	unfused.next = 3
	unfused.applyAt(10, stamp, homeLedgerOuter(t, unfused.fixture, 1, homeLedgerPinNode, create))
	unfused.applyAt(12, stamp, executionPinCommand(unfused.fixture.binding, homeLedgerPinNode, 2, 2, acquire))
	if result := unfused.completion(homeLedgerOuter(t, unfused.fixture, 1, homeLedgerPinNode, create)); result.ResultCode != ResultApplied {
		t.Fatalf("unfused create %+v", result)
	}

	// The fused command at Create's index.
	fusedOuter := homeLedgerOuter(t, fused.fixture, 1, homeLedgerPinNode, fusedInner)
	fused.applyAt(10, stamp, fusedOuter)
	result := fused.completion(fusedOuter)
	want := unfused.completion(homeLedgerOuter(t, unfused.fixture, 1, homeLedgerPinNode, create))
	if result.ResultCode != ResultApplied || result.Revision != want.Revision || result.Phase != want.Phase ||
		result.StateDigest != want.StateDigest || result.PlanningLeaseExpiryIndex != want.PlanningLeaseExpiryIndex {
		t.Fatalf("fused completion %+v, Create's %+v", result, want)
	}
	requireSameHomeLedger(t, "create-acquire", head.Key, unfused, fused)
	sequencePin, found, err := unfused.fixture.machine.LookupExecutionPin(acquire.PinID)
	if err != nil || !found {
		t.Fatal("sequence pin", err)
	}
	fusedPin, found, err := fused.fixture.machine.LookupExecutionPin(acquire.PinID)
	if err != nil || !found {
		t.Fatal("fused pin", err)
	}
	if fusedPin.AcquireApplied != 10 || fusedPin.LeaseApplied != 10 || fusedPin.LastApplied != 10 ||
		sequencePin.AcquireApplied != 12 {
		t.Fatalf("applied indexes fused=%d/%d/%d sequence=%d", fusedPin.AcquireApplied, fusedPin.LeaseApplied,
			fusedPin.LastApplied, sequencePin.AcquireApplied)
	}
	ledgerAuthority, err := executionpin.LedgerAcquireAuthorityDigest(acquireRaw)
	if err != nil || fusedPin.AcquireAuthorityDigest != ledgerAuthority ||
		fusedPin.CurrentAuthorityDigest != ledgerAuthority ||
		fusedPin.LastCommandDigest != executionpin.Digest(sha256.Sum256(acquireRaw)) {
		t.Fatal("fused pin does not name the ledger entry's authority and command")
	}
	normalized := fusedPin
	normalized.AcquireApplied, normalized.LeaseApplied, normalized.LastApplied =
		sequencePin.AcquireApplied, sequencePin.LeaseApplied, sequencePin.LastApplied
	normalized.AcquireAuthorityDigest, normalized.CurrentAuthorityDigest, normalized.LastCommandDigest =
		sequencePin.AcquireAuthorityDigest, sequencePin.CurrentAuthorityDigest, sequencePin.LastCommandDigest
	if normalized != sequencePin {
		t.Fatalf("fused pin %+v differs from the sequence's %+v beyond the named fields", fusedPin, sequencePin)
	}

	// A lost reply: the exact command again is an exact duplicate.
	before := fused.counters()
	fused.applyAt(fused.next, stamp, homeLedgerOuter(t, fused.fixture, 2, homeLedgerPinNode, fusedInner))
	if replay := fused.completion(homeLedgerOuter(t, fused.fixture, 2, homeLedgerPinNode, fusedInner)); replay.ResultCode != ResultApplied ||
		!replay.ExactDuplicate || fused.counters() != before {
		t.Fatalf("replay %+v", replay)
	}
	// A retry that recomputed its expiry finds the head it would create: it is
	// Create's exact duplicate, and nothing changes.
	_, laterRaw := homeLedgerAcquire(t, binding, expiry+1)
	laterPayload, _ := requestledger.AppendCreateAcquire(nil, head, laterRaw)
	later := homeLedgerInner(t, fused.fixture, head, requestledger.Command{
		Operation: requestledger.OperationCreateAcquireExecutionPin, Revision: 1,
		SubjectDigest: requestledger.CreateAcquireDigest(head, laterRaw), Payload: laterPayload,
	})
	fused.applyAt(fused.next, stamp, homeLedgerOuter(t, fused.fixture, 3, homeLedgerPinNode, later))
	if retry := fused.completion(homeLedgerOuter(t, fused.fixture, 3, homeLedgerPinNode, later)); retry.ResultCode != ResultApplied ||
		!retry.ExactDuplicate || retry.StateDigest != result.StateDigest || fused.counters() != before {
		t.Fatalf("different retry %+v", retry)
	}
	after, _, _ := fused.fixture.machine.LookupExecutionPin(acquire.PinID)
	if after != fusedPin {
		t.Fatal("a different retry changed the pin")
	}
}

// An Acquire the kernel refuses, or one another gateway frames, leaves no
// head and no pin: the gateway then proposes Create and Acquire separately.
func TestRequestLedgerCreateAcquireRefusedAcquireWritesNothing(t *testing.T) {
	const wall = int64(1_000_000_000)
	stamp := absoluteStamp(wall, 0)
	for _, testCase := range []struct {
		name   string
		expiry uint64
		node   replication.ID128
	}{
		{"lease past the admitted bound", uint64(wall) + 3_600_000_000_000, homeLedgerPinNode},
		{"lease already expired", uint64(wall) - 1, homeLedgerPinNode},
		{"another gateway's command", uint64(wall) + 20_000_000_000, id128(0xfa)},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			machine := newHomeLedgerMachine(t)
			head, binding := homeLedgerHead(t, machine.fixture, 0x52)
			acquire, acquireRaw := homeLedgerAcquire(t, binding, testCase.expiry)
			payload, err := requestledger.AppendCreateAcquire(nil, head, acquireRaw)
			if err != nil {
				t.Fatal(err)
			}
			inner := homeLedgerInner(t, machine.fixture, head, requestledger.Command{
				Operation: requestledger.OperationCreateAcquireExecutionPin, Revision: 1,
				SubjectDigest: requestledger.CreateAcquireDigest(head, acquireRaw), Payload: payload,
			})
			before := machine.counters()
			outer := homeLedgerOuter(t, machine.fixture, 1, testCase.node, inner)
			machine.applyAt(machine.next, stamp, outer)
			if result := machine.completion(outer); result.ResultCode == ResultApplied {
				t.Fatalf("refused acquire applied: %+v", result)
			}
			if machine.counters() != before || len(machine.records(head.Key)) != 0 {
				t.Fatal("a refused fused command wrote")
			}
			if _, found, _ := machine.fixture.machine.LookupExecutionPin(acquire.PinID); found {
				t.Fatal("a refused fused command installed a pin")
			}
		})
	}
}

// preReleaseCut seeds a request at its terminal stage: the final wave
// settled and its route released, the execution pin acquired.
func seedTerminalStage(t *testing.T, m *homeLedgerMachine, seed byte) (requestledger.HeadRecord, requestledger.ContinuationRecord, executionpin.Record) {
	t.Helper()
	head, binding := homeLedgerHead(t, m.fixture, seed)
	applySessionOpen(t, m.fixture.machine, 2, executionPinSessionPrototype(m.fixture.binding, homeLedgerPinNode))
	m.next = 3
	acquire, _ := homeLedgerAcquire(t, binding, 1)
	m.applyAt(3, raftmodel.EntryStamp{}, executionPinCommand(m.fixture.binding, homeLedgerPinNode, 2, 2, acquire))
	pin, found, err := m.fixture.machine.LookupExecutionPin(acquire.PinID)
	if err != nil || !found {
		t.Fatal("acquire", err)
	}
	head, continuation := seedTerminalLedgerRows(t, m, head)
	return head, continuation, pin
}

// seedTerminalLedgerRows writes, in one entry at m.next, the ledger records of
// head at the stage where only the terminal remains: route pin acquired and
// released, the final wave's continuation recorded.
func seedTerminalLedgerRows(t *testing.T, m *homeLedgerMachine, head requestledger.HeadRecord) (requestledger.HeadRecord, requestledger.ContinuationRecord) {
	t.Helper()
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
	home, _ := requestledger.Home(head.Key)
	headRaw, _ := requestledger.AppendHead(nil, head)
	continuationRaw, _ := requestledger.AppendContinuation(nil, continuation)
	releasedRaw, _ := requestledger.AppendRoutePin(nil, released)
	openKey, err := requestledger.AppendOpenRequestKey(nil, head.Key)
	if err != nil {
		t.Fatal(err)
	}
	rows := []transactionRowMutation{
		newTransactionPut(requestledger.AppendHeadKey(nil, home, head.KeyDigest), headRaw),
		newTransactionPut(requestledger.AppendContinuationKey(nil, home, head.KeyDigest), continuationRaw),
		newTransactionPut(requestledger.AppendRoutePinKey(nil, home, head.KeyDigest), releasedRaw),
		newTransactionPut(openKey, requestLedgerOpenRequestValue[:]),
	}
	sort.Slice(rows, func(i, j int) bool { return bytes.Compare(rows[i].key, rows[j].key) < 0 })
	machine := m.fixture.machine
	scan := newRequestLedgerImageScanner(machine.options.RequestLedgerCapacityBytes,
		machine.options.RequestLedgerCleanupReserveBytes, machine.options.RequestLedgerRange)
	for _, row := range rows {
		if row.key[0] == requestledger.OpenRequestStoragePrefix {
			err = scan.observeOpenRequest(row.key, row.value)
		} else {
			err = scan.observe(row.key, row.value)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err = scan.finish(State{RequestLedgerRows: scan.rows, RequestLedgerResidentBytes: scan.resident,
		RequestLedgerReservedBytes: scan.reserved}); err != nil {
		t.Fatal(err)
	}
	meta := normalMeta(m.next)
	next := machine.nextState(meta, RecordNormal, normalEntryDigest(meta, []byte("terminal-stage fixture")))
	next.RequestLedgerRows, next.RequestLedgerResidentBytes, next.RequestLedgerReservedBytes = scan.rows, scan.resident, scan.reserved
	if err = machine.persistTransitionRows(next, nil, commandPlan{dataChainDigest: next.DataChainDigest}, rows); err != nil {
		t.Fatal(err)
	}
	m.next++
	return head, continuation
}

type terminalScript struct {
	prepare, release, complete, fused []byte
}

func newTerminalScript(t *testing.T, m *homeLedgerMachine, head requestledger.HeadRecord, continuation requestledger.ContinuationRecord, pin executionpin.Record, applied uint64) terminalScript {
	t.Helper()
	prepared, err := requestledger.NewPreparedTerminal(head, continuation, head.Revision+1,
		requestledger.OutcomeCommitted, 1, true, []byte("ledger-home fusion result"),
		head.TerminalSummaryDigest, requestledger.AckToken{0xc4})
	if err != nil {
		t.Fatal(err)
	}
	preparedHead, err := requestledger.MarkTerminalPrepared(head, continuation, prepared)
	if err != nil {
		t.Fatal(err)
	}
	acquire, _ := pin.AcquireCertificate()
	acquireDigest, _ := executionpin.AcquireCertificateDigest(acquire)
	release := executionpin.Command{Operation: executionpin.OperationRelease, Binding: pin.Binding, PinID: pin.PinID,
		AuthorityNode: executionpin.ID(homeLedgerPinNode), AuthorityGeneration: 7,
		ExpectedController: pin.Controller, ExpectedControllerEpoch: pin.ControllerEpoch,
		ExpectedLeaseExpiry: pin.LeaseExpiry, ExpectedLeaseRevision: pin.LeaseRevision,
		PrepareTerminalDigest: executionpin.Digest(prepared.PreparedDigest), AcquireCertificateDigest: acquireDigest}
	releaseRaw, err := executionpin.AppendCommand(nil, release)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := requestledger.NewSchemaPinRelease(preparedHead, prepared, preparedHead.Revision+1, releaseRaw)
	if err != nil {
		t.Fatal(err)
	}
	preparedRaw, _ := requestledger.AppendPreparedTerminal(nil, prepared)
	intentRaw, _ := requestledger.AppendSchemaPinRelease(nil, intent)
	var script terminalScript
	script.prepare = homeLedgerInner(t, m.fixture, head, requestledger.Command{
		Operation: requestledger.OperationPrepareTerminal, ExpectedRevision: head.Revision,
		Revision: prepared.Revision, SubjectDigest: prepared.PreparedDigest, Payload: preparedRaw,
	})
	script.release = homeLedgerInner(t, m.fixture, head, requestledger.Command{
		Operation: requestledger.OperationReleaseSchemaPin, ExpectedRevision: preparedHead.Revision,
		Revision: intent.Revision, SubjectDigest: intent.RecordDigest, Payload: intentRaw,
	})
	// Complete's terminal binds the release certificate, which names the
	// release's applied index: it is derived the way the gateway derives it,
	// from the released row the sequence's release leaves.
	releasedRecord, releasedPin := completeSchemaRelease(t, preparedHead, prepared, intent, pin, release, releaseRaw, applied)
	_ = releasedPin
	releasedHead, released, err := requestledger.CompleteSchemaPinRelease(preparedHead, prepared, intent, releasedRecord)
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := requestledger.NewTerminal(releasedHead, prepared, released, releasedHead.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	terminalRaw, _ := requestledger.AppendTerminal(nil, terminal)
	script.complete = homeLedgerInner(t, m.fixture, head, requestledger.Command{
		Operation: requestledger.OperationComplete, ExpectedRevision: releasedHead.Revision,
		Revision: terminal.Revision, SubjectDigest: terminal.ResultDigest, Payload: terminalRaw,
	})
	fusedPayload, err := requestledger.AppendPrepareReleaseComplete(nil, prepared, intent)
	if err != nil {
		t.Fatal(err)
	}
	subject, err := requestledger.PrepareReleaseCompleteDigest(prepared, intent)
	if err != nil {
		t.Fatal(err)
	}
	script.fused = homeLedgerInner(t, m.fixture, head, requestledger.Command{
		Operation: requestledger.OperationPrepareReleaseComplete, ExpectedRevision: head.Revision,
		Revision: head.Revision + 3, SubjectDigest: subject, Payload: fusedPayload,
	})
	return script
}

// completeSchemaRelease is the pin-release proof ReleaseSchemaPin's apply
// seals at index applied.
func completeSchemaRelease(t *testing.T, head requestledger.HeadRecord, prepared requestledger.PreparedTerminalRecord,
	intent requestledger.SchemaPinReleaseRecord, pin executionpin.Record, release executionpin.Command,
	releaseRaw []byte, applied uint64,
) ([]byte, executionpin.Record) {
	t.Helper()
	authority, err := executionpin.ReleaseAuthorityDigest(releaseRaw)
	if err != nil {
		t.Fatal(err)
	}
	transition := executionpin.Apply(pin, true, release, applied, hlc.Timestamp{}, authority,
		executionpin.Digest(sha256.Sum256(releaseRaw)))
	if transition.Reason != executionpin.ReasonApplied {
		t.Fatalf("release transition %+v", transition)
	}
	proof, err := executionpin.CompletionFromRecord(executionpin.OperationRelease, transition.Record)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := executionpin.AppendCompletion(nil, proof)
	if err != nil {
		t.Fatal(err)
	}
	return raw, transition.Record
}

// The fused PrepareTerminal, ReleaseSchemaPin and Complete leaves exactly the
// ledger records, the pin record and the ledger and pin accounting of the
// three commands when it lands at the release's index, replays as an exact
// duplicate after a lost reply, and a stale command writes nothing.
func TestRequestLedgerPrepareReleaseCompleteMatchesItsSequence(t *testing.T) {
	unfused, fused := newHomeLedgerMachine(t), newHomeLedgerMachine(t)
	head, continuation, pin := seedTerminalStage(t, unfused, 0x61)
	fusedHead, _, fusedPin := seedTerminalStage(t, fused, 0x61)
	headRaw, _ := requestledger.AppendHead(nil, head)
	fusedHeadRaw, _ := requestledger.AppendHead(nil, fusedHead)
	if !bytes.Equal(fusedHeadRaw, headRaw) || fusedPin != pin {
		t.Fatal("the two machines seeded different cuts")
	}
	const releaseIndex = 21
	script := newTerminalScript(t, unfused, head, continuation, pin, releaseIndex)
	unfused.applyAt(releaseIndex-1, raftmodel.EntryStamp{}, homeLedgerOuter(t, unfused.fixture, 1, homeLedgerPinNode, script.prepare))
	unfused.applyAt(releaseIndex, raftmodel.EntryStamp{}, homeLedgerOuter(t, unfused.fixture, 2, homeLedgerPinNode, script.release))
	unfused.applyAt(releaseIndex+1, raftmodel.EntryStamp{}, homeLedgerOuter(t, unfused.fixture, 3, homeLedgerPinNode, script.complete))
	want := unfused.completion(homeLedgerOuter(t, unfused.fixture, 3, homeLedgerPinNode, script.complete))
	if want.ResultCode != ResultApplied {
		t.Fatalf("unfused complete %+v", want)
	}

	fusedOuter := homeLedgerOuter(t, fused.fixture, 2, homeLedgerPinNode, script.fused)
	fused.applyAt(releaseIndex, raftmodel.EntryStamp{}, fusedOuter)
	got := fused.completion(fusedOuter)
	if got.ResultCode != ResultApplied || got.Revision != want.Revision || got.Phase != want.Phase ||
		got.StateDigest != want.StateDigest {
		t.Fatalf("fused completion %+v, Complete's %+v", got, want)
	}
	requireSameHomeLedger(t, "prepare-release-complete", head.Key, unfused, fused)
	sequencePin, _, _ := unfused.fixture.machine.LookupExecutionPin(pin.PinID)
	releasedPin, _, _ := fused.fixture.machine.LookupExecutionPin(pin.PinID)
	if releasedPin != sequencePin || releasedPin.Status != executionpin.StatusReleased {
		t.Fatalf("fused pin %+v, sequence's %+v", releasedPin, sequencePin)
	}

	// A lost reply: the exact command again is an exact duplicate.
	after := fused.counters()
	replay := homeLedgerOuter(t, fused.fixture, 3, homeLedgerPinNode, script.fused)
	fused.applyAt(fused.next, raftmodel.EntryStamp{}, replay)
	if result := fused.completion(replay); result.ResultCode != ResultApplied || !result.ExactDuplicate ||
		fused.counters() != after {
		t.Fatalf("replay %+v", result)
	}

	// Against a head another proposal already moved, the fused command is
	// stale: it writes nothing.
	partial := newHomeLedgerMachine(t)
	seedTerminalStage(t, partial, 0x61)
	partial.applyAt(releaseIndex-1, raftmodel.EntryStamp{}, homeLedgerOuter(t, partial.fixture, 1, homeLedgerPinNode, script.prepare))
	before := partial.counters()
	beforeRecords := partial.records(head.Key)
	stale := homeLedgerOuter(t, partial.fixture, 2, homeLedgerPinNode, script.fused)
	partial.applyAt(releaseIndex, raftmodel.EntryStamp{}, stale)
	if result := partial.completion(stale); result.ResultCode == ResultApplied || partial.counters() != before {
		t.Fatalf("stale fused terminal %+v", result)
	}
	for kind, raw := range partial.records(head.Key) {
		if !bytes.Equal(beforeRecords[kind], raw) {
			t.Fatalf("stale fused terminal changed record kind %d", kind)
		}
	}
}
