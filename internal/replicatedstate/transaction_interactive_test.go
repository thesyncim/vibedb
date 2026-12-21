package replicatedstate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

const (
	interactiveTestWall  = int64(1_900_000_000_000_000_000)
	interactiveTestLease = uint64(5_000_000_000)
)

type interactiveHarness struct {
	t       *testing.T
	fixture relationBundleFixture
	machine *Machine
	next    uint64
	id      distributedtxn.ID
	members []uint64
}

func newInteractiveHarness(t *testing.T, seed byte, members ...uint64) *interactiveHarness {
	t.Helper()
	fixture := newRelationBundleFixture(t, true)
	if len(members) == 0 {
		members = []uint64{4, 11, 30}
	}
	return &interactiveHarness{
		t: t, fixture: fixture, machine: fixture.machine, next: 3,
		id: transactionCodecID(seed), members: members,
	}
}

func (h *interactiveHarness) index() uint64 {
	index := h.next
	h.next++
	return index
}

func (h *interactiveHarness) begin() []byte {
	h.t.Helper()
	payload, err := distributedtxn.AppendInteractiveCoordinator(nil, distributedtxn.InteractiveCoordinatorRecord{
		ID: h.id, LeaseNanos: interactiveTestLease, Participants: h.members,
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return transactionCompletionCommand(h.t, h.fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedBeginInteractiveCoordinator,
		ID: h.id, PayloadKind: distributedtxn.ReplicatedPayloadInteractiveCoordinator, Payload: payload,
	}, nil)
}

func (h *interactiveHarness) transition(
	operation distributedtxn.ReplicatedOperation, revision uint64,
) []byte {
	h.t.Helper()
	return transactionCompletionCommand(h.t, h.fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: operation, ID: h.id,
		ExpectedRevision: revision, PayloadKind: distributedtxn.ReplicatedPayloadNone,
	}, nil)
}

func (h *interactiveHarness) commit(revision uint64, ts hlc.Timestamp) []byte {
	h.t.Helper()
	return transactionCompletionCommand(h.t, h.fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedCommitCoordinator,
		ID: h.id, ExpectedRevision: revision, PayloadKind: distributedtxn.ReplicatedPayloadNone,
		CommitTimestamp: ts,
	}, nil)
}

func (h *interactiveHarness) retire(revision uint64, summary distributedtxn.ReplicatedRetirementSummary) []byte {
	h.t.Helper()
	return transactionCompletionCommand(h.t, h.fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedRetireCoordinator,
		ID: h.id, ExpectedRevision: revision, PayloadKind: distributedtxn.ReplicatedPayloadRetirement,
		Payload: transactionRetirementPayload(h.t, summary),
	}, nil)
}

// admit runs leader admission with the leader's clock estimate at wall.
func (h *interactiveHarness) admit(wall int64, command []byte) error {
	return h.machine.AdmitCommandAt(command, hlc.Timestamp{WallTime: wall})
}

// apply applies command stamped at wall without leader admission, as an
// entry proposed earlier or by another leader does.
func (h *interactiveHarness) apply(wall int64, command []byte) {
	h.t.Helper()
	if _, err := h.machine.ApplyNormal(wallStampedMeta(h.index(), wall), command); err != nil {
		h.t.Fatalf("apply at wall %d: %v", wall, err)
	}
}

// run admits and applies command at wall and returns its completion code.
func (h *interactiveHarness) run(wall int64, command []byte) (uint32, TransactionCompletionResult) {
	h.t.Helper()
	if err := h.admit(wall, command); err != nil {
		h.t.Fatalf("admit at wall %d: %v", wall, err)
	}
	h.apply(wall, command)
	completion, result := openTransactionCompletion(h.t, h.machine, command)
	return completion.ResultCode, result
}

func (h *interactiveHarness) control() TransactionControl {
	h.t.Helper()
	return readTransactionControl(h.t, h.fixture, distributedtxn.ReplicatedRoleCoordinator, h.id)
}

// stored returns the stored VTCI, or nil when the payload row is absent.
func (h *interactiveHarness) stored() []byte {
	h.t.Helper()
	key, _ := TransactionCoordinatorPayloadStorageKey(h.id)
	raw, found, err := h.fixture.system.Table.AppendRaw(nil, key[:])
	if err != nil {
		h.t.Fatal(err)
	}
	if !found {
		return nil
	}
	view, err := OpenTransactionCoordinatorPayload(raw)
	if err != nil || view.Kind != distributedtxn.ReplicatedPayloadInteractiveCoordinator {
		h.t.Fatalf("stored payload kind=%d err=%v", view.Kind, err)
	}
	return bytes.Clone(view.Payload)
}

func (h *interactiveHarness) expiry() int64 {
	h.t.Helper()
	record, err := distributedtxn.OpenInteractiveCoordinator(h.stored())
	if err != nil {
		h.t.Fatal(err)
	}
	return record.ExpiryWall()
}

func (h *interactiveHarness) requireNoCompletion(command []byte) {
	h.t.Helper()
	if _, err := h.machine.LookupCompletion(command); !errors.Is(err, ErrCompletionNotFound) {
		h.t.Fatalf("completion lookup error = %v, want not found", err)
	}
}

func TestInteractiveCoordinatorBeginCommitRetireAccounting(t *testing.T) {
	h := newInteractiveHarness(t, 0xa1)
	before := h.machine.state
	begin := h.begin()
	if code, result := h.run(interactiveTestWall, begin); code != ResultApplied || result.Revision != 1 {
		t.Fatalf("begin result=%d revision=%d", code, result.Revision)
	}
	control := h.control()
	controlBytes, _ := TransactionControlResidentBytes(0)
	payloadBytes, _ := TransactionCoordinatorPayloadResidentBytes(len(h.stored()))
	if control.State != uint8(distributedtxn.CoordinatorStaging) || control.Revision != 1 ||
		control.PayloadKind != distributedtxn.ReplicatedPayloadInteractiveCoordinator ||
		control.PrepareResultCode != ResultApplied || control.PayloadCount != 3 ||
		control.ResidentPayloadBytes != payloadBytes ||
		control.CoordinatorGroup != h.fixture.binding.GroupID {
		t.Fatalf("begun control %+v", control)
	}
	if got := h.expiry(); got != interactiveTestWall+int64(interactiveTestLease) {
		t.Fatalf("expiry %d, want entry wall + lease", got)
	}
	state := h.machine.state
	if state.TransactionControlCount != before.TransactionControlCount+1 ||
		state.ActiveTransactionCount != before.ActiveTransactionCount+1 ||
		state.TransactionPayloadRows != before.TransactionPayloadRows+1 ||
		state.TransactionResidentBytes != before.TransactionResidentBytes+controlBytes+payloadBytes {
		t.Fatalf("begin accounting %+v from %+v", state, before)
	}

	// An exact duplicate begin settles to the same result and changes nothing.
	if code, result := h.run(interactiveTestWall+1, begin); code != ResultApplied || result.Revision != 1 {
		t.Fatalf("duplicate begin result=%d revision=%d", code, result.Revision)
	}
	if h.machine.state.TransactionControlCount != state.TransactionControlCount ||
		h.machine.state.TransactionResidentBytes != state.TransactionResidentBytes {
		t.Fatal("duplicate begin changed accounting")
	}

	// A commit decision needs a commit timestamp: the coordinator group
	// stages no target of its own to raise an empty one.
	empty := h.commit(1, hlc.Timestamp{})
	h.apply(interactiveTestWall+2, empty)
	if control := h.control(); control.State != uint8(distributedtxn.CoordinatorStaging) {
		t.Fatalf("empty-timestamp commit decided: %+v", control)
	}
	commitTS := hlc.Timestamp{WallTime: interactiveTestWall + 3}
	if code, result := h.run(interactiveTestWall+3, h.commit(1, commitTS)); code != ResultApplied ||
		result.Revision != 2 || result.Timestamp != commitTS {
		t.Fatalf("commit result=%d %+v", code, result)
	}
	if code, result := h.run(interactiveTestWall+4, h.retire(2, distributedtxn.ReplicatedRetirementSummary{
		AffectedRows: 5, AffectedRowsValid: true,
	})); code != ResultApplied || result.Revision != 3 {
		t.Fatalf("retire result=%d %+v", code, result)
	}
	if h.stored() != nil {
		t.Fatal("retire left the interactive payload row")
	}
	state = h.machine.state
	if state.TransactionControlCount != before.TransactionControlCount+1 ||
		state.ActiveTransactionCount != before.ActiveTransactionCount ||
		state.TransactionPayloadRows != before.TransactionPayloadRows ||
		state.TransactionResidentBytes != before.TransactionResidentBytes+controlBytes {
		t.Fatalf("retired accounting %+v from %+v", state, before)
	}
	// The begin still settles exactly after retirement.
	if completion, _ := openTransactionCompletion(t, h.machine, begin); completion.ResultCode != ResultApplied {
		t.Fatalf("retired begin completion %d", completion.ResultCode)
	}
}

func TestInteractiveCoordinatorHeartbeatExtendsLease(t *testing.T) {
	h := newInteractiveHarness(t, 0xa2)
	h.run(interactiveTestWall, h.begin())
	first := h.transition(distributedtxn.ReplicatedHeartbeatInteractiveCoordinator, 1)
	if code, result := h.run(interactiveTestWall+700, first); code != ResultApplied || result.Revision != 2 {
		t.Fatalf("heartbeat result=%d revision=%d", code, result.Revision)
	}
	if got := h.expiry(); got != interactiveTestWall+700+int64(interactiveTestLease) {
		t.Fatalf("heartbeat expiry %d", got)
	}
	second := h.transition(distributedtxn.ReplicatedHeartbeatInteractiveCoordinator, 2)
	if code, _ := h.run(interactiveTestWall+900, second); code != ResultApplied {
		t.Fatalf("second heartbeat %d", code)
	}
	if control := h.control(); control.Revision != 3 ||
		h.expiry() != interactiveTestWall+900+int64(interactiveTestLease) {
		t.Fatalf("second heartbeat revision=%d expiry=%d", control.Revision, h.expiry())
	}
	// The overtaken heartbeat still settles exactly; a stale one conflicts.
	if completion, _ := openTransactionCompletion(t, h.machine, first); completion.ResultCode != ResultApplied {
		t.Fatalf("earlier heartbeat completion %d", completion.ResultCode)
	}
	h.apply(interactiveTestWall+950, first)
	if control := h.control(); control.Revision != 3 {
		t.Fatalf("replayed stale heartbeat moved revision to %d", control.Revision)
	}
}

func TestInteractiveCoordinatorPushAbortWaitsForExpiry(t *testing.T) {
	h := newInteractiveHarness(t, 0xa3)
	h.run(interactiveTestWall, h.begin())
	expiry := interactiveTestWall + int64(interactiveTestLease)
	push := h.transition(distributedtxn.ReplicatedPushAbortCoordinator, 1)

	// While the lease is live the leader refuses the push before proposal.
	if err := h.admit(expiry, push); !errors.Is(err, ErrTransactionLive) {
		t.Fatalf("live push admission error = %v", err)
	}
	// One that reaches apply anyway changes nothing and stamps no witness.
	before := h.control()
	beforeState := h.machine.state
	h.apply(expiry, push)
	if after := h.control(); after.Revision != before.Revision || after.State != before.State ||
		after.LastOperation != before.LastOperation || after.LastAppliedIndex != before.LastAppliedIndex ||
		h.machine.state.TransactionResidentBytes != beforeState.TransactionResidentBytes {
		t.Fatalf("live push changed the control: %+v", after)
	}
	h.requireNoCompletion(push)

	// The same bytes push again after the expiry and abort.
	if code, result := h.run(expiry+1, push); code != ResultApplied || result.Revision != 2 {
		t.Fatalf("expired push result=%d revision=%d", code, result.Revision)
	}
	control := h.control()
	if control.State != uint8(distributedtxn.CoordinatorAborted) ||
		control.CoordinatorDecision != distributedtxn.CoordinatorAborted ||
		control.LastOperation != distributedtxn.ReplicatedPushAbortCoordinator {
		t.Fatalf("pushed control %+v", control)
	}
	// The owner's commit at the revision it read loses.
	stale := h.commit(1, hlc.Timestamp{WallTime: expiry + 2})
	if err := h.admit(expiry+2, stale); err != nil {
		t.Fatalf("stale commit admission: %v", err)
	}
	h.apply(expiry+2, stale)
	if completion, _ := openTransactionCompletion(t, h.machine, stale); completion.ResultCode != ResultTransactionConflict {
		t.Fatalf("owner commit after push = %d, want conflict", completion.ResultCode)
	}
	records := make([]TransactionRecoveryRecord, 0, 1)
	arena := make([]byte, 0, MaxTransactionRecoveryPayloadArenaBytes)
	lookup, err := h.machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryLookupCoordinator, ID: h.id, MinimumApplied: 1,
		MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes + distributedtxn.MaxCoordinatorRecordBytes,
	}, records, arena)
	if err != nil || len(lookup.Records) != 1 ||
		lookup.Records[0].State != uint8(distributedtxn.CoordinatorAborted) ||
		lookup.Records[0].CoordinatorDecision != distributedtxn.CoordinatorAborted {
		t.Fatalf("lookup after push %+v err=%v", lookup, err)
	}
	// The aborted coordinator retires like any other.
	if code, _ := h.run(expiry+3, h.retire(2, distributedtxn.ReplicatedRetirementSummary{})); code != ResultApplied {
		t.Fatalf("retire after push %d", code)
	}
	if h.machine.state.ActiveTransactionCount != 0 || h.machine.state.TransactionPayloadRows != 0 {
		t.Fatalf("retired push accounting %+v", h.machine.state)
	}
}

func TestInteractiveCoordinatorCommitThenPushConflicts(t *testing.T) {
	h := newInteractiveHarness(t, 0xa4)
	h.run(interactiveTestWall, h.begin())
	h.run(interactiveTestWall+1, h.commit(1, hlc.Timestamp{WallTime: interactiveTestWall + 1}))
	expired := interactiveTestWall + int64(interactiveTestLease) + 1
	for _, revision := range []uint64{1, 2} {
		push := h.transition(distributedtxn.ReplicatedPushAbortCoordinator, revision)
		h.apply(expired, push)
		if control := h.control(); control.State != uint8(distributedtxn.CoordinatorCommitted) ||
			control.Revision != 2 {
			t.Fatalf("push at revision %d changed a committed control: %+v", revision, control)
		}
	}
	stale := h.transition(distributedtxn.ReplicatedPushAbortCoordinator, 1)
	if completion, _ := openTransactionCompletion(t, h.machine, stale); completion.ResultCode != ResultTransactionConflict {
		t.Fatalf("push after commit = %d, want conflict", completion.ResultCode)
	}
	// A heartbeat after the decision conflicts too.
	h.apply(expired, h.transition(distributedtxn.ReplicatedHeartbeatInteractiveCoordinator, 2))
	if control := h.control(); control.Revision != 2 {
		t.Fatalf("heartbeat moved a committed control to %d", control.Revision)
	}
}

func TestInteractiveCoordinatorBeginRefusedDuringDrain(t *testing.T) {
	h := newInteractiveHarness(t, 0xa5)
	participant := &drainParticipant{fixture: h.fixture, machine: h.machine, next: h.next}
	participant.beginDrain(t)
	h.next = participant.next
	before := h.machine.state
	begin := h.begin()
	if err := h.admit(interactiveTestWall, begin); !errors.Is(err, ErrRouteGateDraining) {
		t.Fatalf("begin admission during drain = %v", err)
	}
	h.apply(interactiveTestWall, begin)
	key, _ := TransactionControlStorageKey(distributedtxn.ReplicatedRoleCoordinator, h.id)
	if _, found, err := h.fixture.system.Table.AppendRaw(nil, key[:]); err != nil || found {
		t.Fatalf("drain-refused begin left a control: found=%v err=%v", found, err)
	}
	state := h.machine.state
	if h.stored() != nil || state.TransactionControlCount != before.TransactionControlCount ||
		state.ActiveTransactionCount != before.ActiveTransactionCount ||
		state.TransactionResidentBytes != before.TransactionResidentBytes {
		t.Fatalf("drain-refused begin changed state %+v from %+v", state, before)
	}
	h.requireNoCompletion(begin)
	requireDrainActive(t, "after a refused begin", participant)
}

func TestInteractiveCoordinatorHoldsDrainUntilRetired(t *testing.T) {
	h := newInteractiveHarness(t, 0xa6)
	h.run(interactiveTestWall, h.begin())
	participant := &drainParticipant{fixture: h.fixture, machine: h.machine, next: h.next}
	participant.beginDrain(t)
	h.next = participant.next
	requireCoordinatorHoldsDrain(t, "staging interactive coordinator", h.machine)
	expired := interactiveTestWall + int64(interactiveTestLease) + 1
	h.run(expired, h.transition(distributedtxn.ReplicatedPushAbortCoordinator, 1))
	requireCoordinatorHoldsDrain(t, "aborted interactive coordinator", h.machine)
	participant.next = h.next
	h.run(expired+1, h.retire(2, distributedtxn.ReplicatedRetirementSummary{}))
	requireDrainActive(t, "after retirement", participant)
}

func TestInteractiveCoordinatorReopenRecoveryReadAndSnapshotRows(t *testing.T) {
	h := newInteractiveHarness(t, 0xa7)
	h.run(interactiveTestWall, h.begin())
	h.run(interactiveTestWall+40, h.transition(distributedtxn.ReplicatedHeartbeatInteractiveCoordinator, 1))
	wantExpiry := interactiveTestWall + 40 + int64(interactiveTestLease)
	stored := h.stored()
	state := h.machine.state

	reopened := reopenRelationBundleFixture(t, h.fixture)
	if reopened.state.TransactionControlCount != state.TransactionControlCount ||
		reopened.state.ActiveTransactionCount != state.ActiveTransactionCount ||
		reopened.state.TransactionPayloadRows != state.TransactionPayloadRows ||
		reopened.state.TransactionResidentBytes != state.TransactionResidentBytes {
		t.Fatalf("reopened accounting %+v, want %+v", reopened.state, state)
	}
	request := TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryLookupCoordinator, ID: h.id, MinimumApplied: 1, MaxRows: 1,
		MaxBytes: TransactionRecoverySummaryBytes + uint32(len(stored)),
	}
	arena := make([]byte, 0, TransactionRecoveryPayloadArenaBytes(request))
	records := make([]TransactionRecoveryRecord, 0, 1)
	lookup, err := reopened.TransactionRecoveryReadInto(request, records, arena)
	if err != nil || len(lookup.Records) != 1 {
		t.Fatalf("lookup %+v err=%v", lookup, err)
	}
	record := lookup.Records[0]
	view, err := distributedtxn.OpenInteractiveCoordinator(record.Payload)
	if err != nil || !bytes.Equal(record.Payload, stored) || view.ExpiryWall() != wantExpiry ||
		record.PayloadKind != distributedtxn.ReplicatedPayloadInteractiveCoordinator ||
		record.PayloadCount != 3 || record.Revision != 2 ||
		record.State != uint8(distributedtxn.CoordinatorStaging) {
		t.Fatalf("lookup record %+v expiry=%d err=%v", record, view.ExpiryWall(), err)
	}
	// A budget one byte short of the record is refused, never truncated.
	short := request
	short.MaxBytes--
	if _, err := reopened.TransactionRecoveryReadInto(short, records, arena); !errors.Is(err, ErrReadBufferBound) {
		t.Fatalf("short lookup error = %v", err)
	}
	scan, err := reopened.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryScanCoordinator, MinimumApplied: 1,
		MaxRows: 4, MaxBytes: 4 * TransactionRecoverySummaryBytes,
	}, make([]TransactionRecoveryRecord, 0, 4), nil)
	if err != nil || !scan.Complete || len(scan.Records) != 1 || scan.Records[0].ID != h.id ||
		scan.Records[0].PayloadKind != distributedtxn.ReplicatedPayloadInteractiveCoordinator ||
		len(scan.Records[0].Payload) != 0 {
		t.Fatalf("scan %+v err=%v", scan, err)
	}

	// The reopened machine keeps operating on the record.
	h.machine = reopened
	h.run(wantExpiry+1, h.transition(distributedtxn.ReplicatedPushAbortCoordinator, 2))
	if control := h.control(); control.State != uint8(distributedtxn.CoordinatorAborted) {
		t.Fatalf("push after reopen %+v", control)
	}

	// Snapshot transfer validates both rows exactly.
	controlKey, _ := TransactionControlStorageKey(distributedtxn.ReplicatedRoleCoordinator, h.id)
	controlValue, found, err := h.fixture.system.Table.AppendRaw(nil, controlKey[:])
	if err != nil || !found {
		t.Fatal(err)
	}
	payloadKey, _ := TransactionCoordinatorPayloadStorageKey(h.id)
	payloadValue, found, err := h.fixture.system.Table.AppendRaw(nil, payloadKey[:])
	if err != nil || !found {
		t.Fatal(err)
	}
	for name, row := range map[string]struct{ key, value []byte }{
		"control": {controlKey[:], controlValue}, "payload": {payloadKey[:], payloadValue},
	} {
		if err := consumeInteractiveSnapshotRow(row.key, row.value); err != nil {
			t.Fatalf("%s snapshot row: %v", name, err)
		}
		corrupt := bytes.Clone(row.value)
		corrupt[len(corrupt)-1] ^= 1
		if err := consumeInteractiveSnapshotRow(row.key, corrupt); !errors.Is(err, ErrSnapshotArtifact) {
			t.Fatalf("%s corrupt snapshot row error = %v", name, err)
		}
	}
}

func consumeInteractiveSnapshotRow(key, value []byte) error {
	row := make([]byte, snapshotArtifactRowHeaderBytes+len(key)+len(value))
	binary.LittleEndian.PutUint32(row[0:4], uint32(len(key)))
	binary.LittleEndian.PutUint32(row[4:8], uint32(len(value)))
	copy(row[snapshotArtifactRowHeaderBytes:], key)
	copy(row[snapshotArtifactRowHeaderBytes+len(key):], value)
	previous := make([]byte, replication.MaxMutationKeyBytes)
	previousBytes := 0
	_, err := consumeSnapshotArtifactRows(
		snapshotArtifactChunk{Table: SnapshotArtifactSystem, Rows: 1},
		row, nil, previous, &previousBytes, nil, true, nil, new(snapshotArtifactTransactionScratch),
	)
	return err
}

// The largest begin a command can carry survives apply, reopen and the
// recovery read at its own byte budget.
func TestInteractiveCoordinatorLargestRecordEndToEnd(t *testing.T) {
	most := (distributedtxn.MaxInteractiveCoordinatorRecordBytes -
		distributedtxn.InteractiveCoordinatorRecordBytes(0)) / 8
	members := make([]uint64, most)
	for i := range members {
		members[i] = uint64(i + 1)
	}
	h := newInteractiveHarness(t, 0xa8, members...)
	if code, _ := h.run(interactiveTestWall, h.begin()); code != ResultApplied {
		t.Fatalf("largest begin %d", code)
	}
	h.run(interactiveTestWall+1, h.transition(distributedtxn.ReplicatedHeartbeatInteractiveCoordinator, 1))
	stored := h.stored()
	if len(stored) != distributedtxn.InteractiveCoordinatorRecordBytes(most) ||
		distributedtxn.MaxInteractiveCoordinatorRecordBytes-len(stored) >= 8 {
		t.Fatalf("stored %d bytes", len(stored))
	}
	reopened := reopenRelationBundleFixture(t, h.fixture)
	request := TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryLookupCoordinator, ID: h.id, MinimumApplied: 1, MaxRows: 1,
		MaxBytes: TransactionRecoverySummaryBytes + uint32(len(stored)),
	}
	if request.MaxBytes > MaxTransactionRecoveryReadBytes ||
		MaxTransactionRecoveryReadBytes-request.MaxBytes >= 8 {
		t.Fatalf("largest lookup budget %d, read bound %d", request.MaxBytes, MaxTransactionRecoveryReadBytes)
	}
	lookup, err := reopened.TransactionRecoveryReadInto(
		request, make([]TransactionRecoveryRecord, 0, 1),
		make([]byte, 0, TransactionRecoveryPayloadArenaBytes(request)),
	)
	if err != nil || len(lookup.Records) != 1 || !bytes.Equal(lookup.Records[0].Payload, stored) ||
		lookup.Records[0].PayloadCount != uint64(most) {
		t.Fatalf("largest lookup err=%v", err)
	}
}

// TestInteractiveCoordinatorHeartbeatRaisesBegin checks that a heartbeat
// carrying a begin raises the record's begin and never lowers it, so the
// begin recovery fences with covers every begin the owner moved to.
func TestInteractiveCoordinatorHeartbeatRaisesBegin(t *testing.T) {
	h := newInteractiveHarness(t, 0xa9)
	begin := transactionCompletionCommand(h.t, h.fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedBeginInteractiveCoordinator,
		ID: h.id, PayloadKind: distributedtxn.ReplicatedPayloadInteractiveCoordinator,
		Payload: mustInteractivePayload(t, h), BeginWall: interactiveTestWall,
	}, nil)
	if code, _ := h.run(interactiveTestWall, begin); code != ResultApplied {
		t.Fatalf("begin %d", code)
	}
	heartbeat := func(revision uint64, beginWall int64) []byte {
		return transactionCompletionCommand(h.t, h.fixture.binding, distributedtxn.ReplicatedCommand{
			Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedHeartbeatInteractiveCoordinator,
			ID: h.id, ExpectedRevision: revision, PayloadKind: distributedtxn.ReplicatedPayloadNone, BeginWall: beginWall,
		}, nil)
	}
	raised := interactiveTestWall + 5000
	if code, _ := h.run(interactiveTestWall+10, heartbeat(1, raised)); code != ResultApplied {
		t.Fatalf("raising heartbeat %d", code)
	}
	if got := h.control().BeginWall; got != raised {
		t.Fatalf("begin after raise %d, want %d", got, raised)
	}
	// A plain heartbeat and a lower begin leave it.
	h.run(interactiveTestWall+20, heartbeat(2, 0))
	h.run(interactiveTestWall+30, heartbeat(3, interactiveTestWall+1))
	if control := h.control(); control.BeginWall != raised || control.Revision != 4 {
		t.Fatalf("begin %d revision %d, want %d and 4", control.BeginWall, control.Revision, raised)
	}
	// The recovery summary cold fences read reports the raised begin.
	summary := transactionRecoveryRecord(h.control())
	if summary.BeginWall != raised {
		t.Fatalf("recovery summary begin %d, want %d", summary.BeginWall, raised)
	}
}

func mustInteractivePayload(t *testing.T, h *interactiveHarness) []byte {
	t.Helper()
	payload, err := distributedtxn.AppendInteractiveCoordinator(nil, distributedtxn.InteractiveCoordinatorRecord{
		ID: h.id, LeaseNanos: interactiveTestLease, Participants: h.members,
	})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}
