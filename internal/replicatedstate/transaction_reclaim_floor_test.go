package replicatedstate

import (
	"fmt"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

// floorHarness drives one group with wall-stamped entries so begin walls and
// the entry clock are realistic, and keeps the retention window tiny so
// retired controls are reclaimed after a few entries.
type floorHarness struct {
	t       *testing.T
	fixture relationBundleFixture
	machine *Machine
	next    uint64
	wall    int64
}

const floorTestWall = int64(1_900_000_000_000_000_000)

func newFloorHarness(t *testing.T) *floorHarness {
	t.Helper()
	fixture := newRelationBundleFixture(t, true)
	fixture.machine.options.TransactionRetentionWindow = 4
	return &floorHarness{t: t, fixture: fixture, machine: fixture.machine, next: 3, wall: floorTestWall}
}

// tick advances the harness clock by one millisecond and returns it.
func (h *floorHarness) tick() int64 {
	h.wall += int64(time.Millisecond)
	return h.wall
}

func (h *floorHarness) batches(key string) []replication.RelationMutationBatch {
	return []replication.RelationMutationBatch{{
		Relation: 1,
		Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: []byte(key),
			Value: []byte(fmt.Sprintf(`{"k":%q}`, key)),
		}},
	}}
}

func (h *floorHarness) stage(id distributedtxn.ID, begin int64, key string) []byte {
	h.t.Helper()
	batches := h.batches(key)
	control := fusedTargetControl(h.t, h.fixture, id, distributedtxn.ReplicatedStagePrepareTarget, 0, batches)
	control.BeginWall = begin
	return transactionCompletionCommand(h.t, h.fixture.binding, control, batches)
}

func (h *floorHarness) release(id distributedtxn.ID) []byte {
	h.t.Helper()
	return transactionCompletionCommand(h.t, h.fixture.binding,
		fusedTargetControl(h.t, h.fixture, id, distributedtxn.ReplicatedAbortReleaseTarget, 2, nil), nil)
}

func (h *floorHarness) fence(id distributedtxn.ID, begin int64) []byte {
	h.t.Helper()
	return transactionCompletionCommand(h.t, h.fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleTarget, Operation: distributedtxn.ReplicatedAbortReleaseTarget,
		ID: id, PayloadKind: distributedtxn.ReplicatedPayloadTargetStage, BeginWall: begin,
		Target: distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(h.fixture.binding.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(h.fixture.binding.ShardIncarnation),
			CoordinatorAllocation:       h.fixture.binding.AllocationGeneration,
			MutationDigest:              transactionCodecDigest(77),
		},
	}, nil)
}

// run admits and applies command at the next tick and returns its completion.
func (h *floorHarness) run(command []byte) (uint32, TransactionCompletionResult) {
	h.t.Helper()
	wall := h.tick()
	if err := h.machine.AdmitCommandAt(command, hlc.Timestamp{WallTime: wall}); err != nil {
		h.t.Fatalf("admit at %d: %v", h.next, err)
	}
	if _, err := h.machine.ApplyNormal(wallStampedMeta(h.next, wall), command); err != nil {
		h.t.Fatalf("apply at %d: %v", h.next, err)
	}
	h.next++
	completion, result := openTransactionCompletion(h.t, h.machine, command)
	return completion.ResultCode, result
}

func (h *floorHarness) mustApply(command []byte) {
	h.t.Helper()
	if code, _ := h.run(command); code != ResultApplied {
		h.t.Fatalf("result %d, want applied", code)
	}
}

func (h *floorHarness) controlFound(role distributedtxn.ReplicatedRole, id distributedtxn.ID) bool {
	h.t.Helper()
	key, _ := TransactionControlStorageKey(role, id)
	_, found, err := h.fixture.system.Table.AppendRaw(nil, key[:])
	if err != nil {
		h.t.Fatal(err)
	}
	return found
}

// churn runs short stage+abort transactions with fresh begin walls until the
// target control of id is reclaimed.
func (h *floorHarness) churnUntilReclaimed(id distributedtxn.ID, seed byte) {
	h.t.Helper()
	for i := 0; h.controlFound(distributedtxn.ReplicatedRoleTarget, id); i++ {
		if i > 32 {
			h.t.Fatalf("target %x never reclaimed", id)
		}
		filler := transactionCodecID(seed + byte(i))
		h.mustApply(h.stage(filler, h.tick(), fmt.Sprintf("churn-%d-%d", seed, i)))
		h.mustApply(h.release(filler))
	}
}

// TestReclaimFloorRefusesLatePrepareAfterReclaim is the Gap 12 fault: a
// transaction stages and aborts, its control is reclaimed, and then a delayed
// byte-identical stage of it arrives. Without the floor it would recreate
// the intent of a transaction that already finished.
func TestReclaimFloorRefusesLatePrepareAfterReclaim(t *testing.T) {
	h := newFloorHarness(t)
	id := transactionCodecID(1)
	begin := h.tick()
	late := h.stage(id, begin, "late-prepare")
	h.mustApply(late)
	h.mustApply(h.release(id))
	h.churnUntilReclaimed(id, 0x20)
	if h.machine.state.TransactionReclaimFloor <= begin {
		t.Fatalf("floor %d, want above begin %d", h.machine.state.TransactionReclaimFloor, begin)
	}
	before := h.machine.state
	code, result := h.run(late)
	if code != ResultTransactionReclaimed || result.RevisionValid ||
		result.Timestamp.WallTime != h.machine.state.TransactionReclaimFloor {
		t.Fatalf("late stage code=%d result=%+v floor=%d", code, result, h.machine.state.TransactionReclaimFloor)
	}
	after := h.machine.state
	if h.controlFound(distributedtxn.ReplicatedRoleTarget, id) ||
		after.TransactionControlCount != before.TransactionControlCount ||
		after.TransactionIntentRows != before.TransactionIntentRows ||
		after.TransactionPayloadRows != before.TransactionPayloadRows ||
		after.ActiveTransactionCount != before.ActiveTransactionCount ||
		after.TransactionResidentBytes != before.TransactionResidentBytes {
		t.Fatalf("refused stage changed state: before=%+v after=%+v", before, after)
	}
	// The floor and the refusal survive a reopen.
	reopened := reopenRelationBundleFixture(t, h.fixture)
	if reopened.state.TransactionReclaimFloor != after.TransactionReclaimFloor {
		t.Fatalf("reopened floor %d, want %d", reopened.state.TransactionReclaimFloor, after.TransactionReclaimFloor)
	}
}

// TestReclaimFloorAbortFenceHolds proves the abort fence keeps holding after
// its witness is reclaimed: the witness carries the begin wall, so reclaiming
// it raises the floor past the fenced transaction.
func TestReclaimFloorAbortFenceHolds(t *testing.T) {
	h := newFloorHarness(t)
	id := transactionCodecID(2)
	begin := h.tick()
	late := h.stage(id, begin, "fenced")
	h.mustApply(h.fence(id, begin))
	if !h.controlFound(distributedtxn.ReplicatedRoleTarget, id) {
		t.Fatal("fence wrote no witness")
	}
	// While the witness is retained it refuses the stage itself.
	if code, _ := h.run(late); code != ResultTransactionConflict {
		t.Fatalf("stage against witness = %d, want conflict", code)
	}
	h.churnUntilReclaimed(id, 0x40)
	if code, _ := h.run(late); code != ResultTransactionReclaimed {
		t.Fatalf("stage after witness reclaim = %d, want reclaimed", code)
	}
	if h.controlFound(distributedtxn.ReplicatedRoleTarget, id) {
		t.Fatal("refused stage recreated the target")
	}
}

// TestReclaimFloorFenceBelowFloorWritesNothing: a fence whose begin wall is
// already below the floor needs no witness and settles as applied.
func TestReclaimFloorFenceBelowFloorWritesNothing(t *testing.T) {
	h := newFloorHarness(t)
	oldBegin := h.tick()
	reclaimed := transactionCodecID(3)
	h.mustApply(h.stage(reclaimed, h.tick(), "raise"))
	h.mustApply(h.release(reclaimed))
	h.churnUntilReclaimed(reclaimed, 0x60)
	id := transactionCodecID(4)
	before := h.machine.state.TransactionControlCount
	code, result := h.run(h.fence(id, oldBegin))
	if code != ResultApplied || !result.RevisionValid || result.Revision != 1 {
		t.Fatalf("fence below floor code=%d result=%+v", code, result)
	}
	if h.controlFound(distributedtxn.ReplicatedRoleTarget, id) || h.machine.state.TransactionControlCount != before {
		t.Fatal("fence below floor wrote a witness")
	}
	// A late stage of the same transaction is still refused.
	if code, _ := h.run(h.stage(id, oldBegin, "never")); code != ResultTransactionReclaimed {
		t.Fatalf("late stage = %d, want reclaimed", code)
	}
}

// TestReclaimFloorCoversEveryCreation checks the fused coordinator begin, the
// interactive begin and a direct apply below the floor, and a direct apply
// past it.
func TestReclaimFloorCoversEveryCreation(t *testing.T) {
	h := newFloorHarness(t)
	oldBegin := h.tick()
	reclaimed := transactionCodecID(5)
	h.mustApply(h.stage(reclaimed, h.tick(), "raise-all"))
	h.mustApply(h.release(reclaimed))
	h.churnUntilReclaimed(reclaimed, 0x80)

	fusedID := transactionCodecID(6)
	fusedBatches := h.batches("fused")
	fused := fusedLocalBeginControl(t, h.fixture.binding, h.machine.manifestDigest, fusedID, fusedBatches)
	fused.BeginWall = oldBegin
	if code, _ := h.run(transactionCompletionCommand(t, h.fixture.binding, fused, fusedBatches)); code != ResultTransactionReclaimed {
		t.Fatalf("fused begin = %d, want reclaimed", code)
	}
	if h.controlFound(distributedtxn.ReplicatedRoleCoordinator, fusedID) || h.controlFound(distributedtxn.ReplicatedRoleTarget, fusedID) {
		t.Fatal("refused fused begin created a control")
	}

	interactiveID := transactionCodecID(7)
	payload, err := distributedtxn.AppendInteractiveCoordinator(nil, distributedtxn.InteractiveCoordinatorRecord{
		ID: interactiveID, LeaseNanos: interactiveTestLease, Participants: []uint64{4},
	})
	if err != nil {
		t.Fatal(err)
	}
	interactive := transactionCompletionCommand(t, h.fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedBeginInteractiveCoordinator,
		ID: interactiveID, PayloadKind: distributedtxn.ReplicatedPayloadInteractiveCoordinator, Payload: payload,
		BeginWall: oldBegin,
	}, nil)
	if code, _ := h.run(interactive); code != ResultTransactionReclaimed {
		t.Fatalf("interactive begin = %d, want reclaimed", code)
	}

	directID := transactionCodecID(8)
	directBatches := h.batches("direct")
	direct := fusedTargetControl(t, h.fixture, directID, distributedtxn.ReplicatedApplySingleTarget, 1, directBatches)
	direct.BeginWall = oldBegin
	if code, _ := h.run(transactionCompletionCommand(t, h.fixture.binding, direct, directBatches)); code != ResultTransactionReclaimed {
		t.Fatalf("direct apply = %d, want reclaimed", code)
	}
	lane := fusedTargetControl(t, h.fixture, directID, distributedtxn.ReplicatedApplySingleTarget, 1, directBatches)
	lane.BeginWall = h.tick()
	if code, _ := h.run(transactionCompletionCommand(t, h.fixture.binding, lane, directBatches)); code != ResultApplied {
		t.Fatalf("direct apply past the floor = %d, want applied", code)
	}

}

func TestReclaimFloorStateCodecRoundTrip(t *testing.T) {
	h := newFloorHarness(t)
	state := h.machine.state
	for _, floor := range []int64{0, 1, floorTestWall} {
		state.TransactionReclaimFloor = floor
		encoded, err := AppendState(nil, state)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := OpenState(encoded)
		if err != nil || !equalState(decoded, state) {
			t.Fatalf("floor %d round trip: err=%v decoded=%d", floor, err, decoded.TransactionReclaimFloor)
		}
		if want := floor != 0; (len(encoded) > stateEncodingSizeWithoutFloor(t, state)) != want {
			t.Fatalf("floor %d: extension present=%v", floor, !want)
		}
	}
}

func stateEncodingSizeWithoutFloor(t *testing.T, state State) int {
	t.Helper()
	state.TransactionReclaimFloor = 0
	encoded, err := AppendState(nil, state)
	if err != nil {
		t.Fatal(err)
	}
	return len(encoded)
}

// TestReclaimFloorLaneReplayAfterReclaim covers direct applies retried after
// their control was reclaimed. An interactive single-group commit and an
// issuer-lane request both carry a begin (a lane request's is stamped into
// its request ID at first issue), so both retries are refused. A lane control
// serves every sequence of its lane and keeps the largest begin applied
// through it, so reclaiming it fences the replay of every sequence it served,
// while a new request issued above the floor still applies exactly once.
func TestReclaimFloorLaneReplayAfterReclaim(t *testing.T) {
	h := newFloorHarness(t)
	laneBatches := func(key string) []replication.RelationMutationBatch {
		return []replication.RelationMutationBatch{{
			Relation: 1,
			Mutations: []replication.Mutation{{
				Kind: replication.MutationPut, Key: []byte(key), Value: []byte(fmt.Sprintf(`{"k":%q}`, key)),
			}},
		}}
	}
	batches := laneBatches("timed")
	timedID := transactionCodecID(10)
	timed := fusedTargetControl(t, h.fixture, timedID, distributedtxn.ReplicatedApplySingleTarget, 1, batches)
	timed.BeginWall = h.tick()
	command := transactionCompletionCommand(t, h.fixture.binding, timed, batches)
	h.mustApply(command)
	h.churnUntilReclaimed(timedID, 0xa0)
	if code, result := h.run(command); code != ResultTransactionReclaimed || result.RevisionValid {
		t.Fatalf("direct replay after reclaim: code=%d result=%+v", code, result)
	}
	if h.controlFound(distributedtxn.ReplicatedRoleTarget, timedID) {
		t.Fatal("refused direct replay recreated its control")
	}

	laneID := transactionCodecID(11)
	laneRequest := func(sequence uint64, begin int64, key string) []byte {
		t.Helper()
		requestBatches := laneBatches(key)
		control := fusedTargetControl(t, h.fixture, laneID, distributedtxn.ReplicatedApplySingleTarget, sequence, requestBatches)
		control.BeginWall = begin
		return transactionCompletionCommand(t, h.fixture.binding, control, requestBatches)
	}
	first := laneRequest(1, h.tick(), "lane-1")
	h.mustApply(first)
	// The second sequence carries the larger begin; the lane control must
	// keep it, or the floor would pass only the first sequence's begin.
	second := laneRequest(2, h.tick()+int64(time.Second), "lane-2")
	h.mustApply(second)
	h.churnUntilReclaimed(laneID, 0xc0)
	for sequence, replay := range [][]byte{first, second} {
		code, result := h.run(replay)
		if code != ResultTransactionReclaimed || result.RevisionValid || result.AffectedRowsValid {
			t.Fatalf("lane sequence %d replay after reclaim: code=%d result=%+v", sequence+1, code, result)
		}
		if result.Timestamp.WallTime != h.machine.state.TransactionReclaimFloor {
			t.Fatalf("refusal floor %d, want %d", result.Timestamp.WallTime, h.machine.state.TransactionReclaimFloor)
		}
		if h.controlFound(distributedtxn.ReplicatedRoleTarget, laneID) {
			t.Fatalf("refused lane sequence %d replay recreated its lane control", sequence+1)
		}
	}
	// A new request is issued with a begin at or above the floor that
	// refused the replays, and applies once.
	third := laneRequest(3, max(h.tick(), h.machine.state.TransactionReclaimFloor), "lane-3")
	code, result := h.run(third)
	if code != ResultApplied || !result.AffectedRowsValid || result.AffectedRows != 1 {
		t.Fatalf("fresh lane request: code=%d result=%+v", code, result)
	}
	if code, result := h.run(third); code != ResultApplied || result.AffectedRows != 1 {
		t.Fatalf("fresh lane request retry: code=%d result=%+v", code, result)
	}
}

// TestReclaimFloorLiveTransactionRaisesBegin plays the protocol a staging
// transaction follows when a reclaim floor passes its creation begin: the
// refused stage writes nothing, the owner raises its record's begin past the
// floor with a heartbeat (allowed only while the record stages), and the
// stage reissued with the raised begin applies. The record keeps the raised
// begin, which recovery's fences use, so a fence is never below a begin a
// creation of the transaction carried.
func TestReclaimFloorLiveTransactionRaisesBegin(t *testing.T) {
	h := newFloorHarness(t)
	long := transactionCodecID(0x30)
	payload, err := distributedtxn.AppendInteractiveCoordinator(nil, distributedtxn.InteractiveCoordinatorRecord{
		ID: long, LeaseNanos: uint64(time.Hour), Participants: []uint64{4},
	})
	if err != nil {
		t.Fatal(err)
	}
	recordBegin := h.tick()
	h.mustApply(transactionCompletionCommand(t, h.fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedBeginInteractiveCoordinator,
		ID: long, PayloadKind: distributedtxn.ReplicatedPayloadInteractiveCoordinator, Payload: payload,
		BeginWall: recordBegin,
	}, nil))
	// Younger transactions finish and are reclaimed while the long one has
	// not yet reached this participant: the floor passes its begin.
	filler := transactionCodecID(0x31)
	h.mustApply(h.stage(filler, h.tick(), "younger"))
	h.mustApply(h.release(filler))
	h.churnUntilReclaimed(filler, 0xd0)
	if floor := h.machine.state.TransactionReclaimFloor; floor <= recordBegin {
		t.Fatalf("floor %d did not pass the record begin %d", floor, recordBegin)
	}
	code, refused := h.run(h.stage(long, recordBegin, "long"))
	if code != ResultTransactionReclaimed || refused.Timestamp.WallTime <= recordBegin {
		t.Fatalf("stage below the floor: code=%d result=%+v", code, refused)
	}
	if h.controlFound(distributedtxn.ReplicatedRoleTarget, long) {
		t.Fatal("refused stage created its control")
	}
	// Each apply may reclaim more retired controls and raise the floor
	// again, so the owner repeats raise-and-stage as the gateway does; each
	// round clears the floor that refused the previous one.
	revision := uint64(1)
	for round := 0; ; round++ {
		if round == 8 {
			t.Fatal("stage never cleared the floor")
		}
		h.mustApply(transactionCompletionCommand(t, h.fixture.binding, distributedtxn.ReplicatedCommand{
			Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedHeartbeatInteractiveCoordinator,
			ID: long, ExpectedRevision: revision, PayloadKind: distributedtxn.ReplicatedPayloadNone,
			BeginWall: refused.Timestamp.WallTime,
		}, nil))
		revision++
		record := readTransactionControl(t, h.fixture, distributedtxn.ReplicatedRoleCoordinator, long)
		if record.BeginWall != refused.Timestamp.WallTime {
			t.Fatalf("record begin after raise %d, want %d", record.BeginWall, refused.Timestamp.WallTime)
		}
		code, result := h.run(h.stage(long, record.BeginWall, "long"))
		if code == ResultApplied {
			break
		}
		if code != ResultTransactionReclaimed || result.Timestamp.WallTime <= record.BeginWall {
			t.Fatalf("stage with the raised begin %d: code=%d result=%+v", record.BeginWall, code, result)
		}
		refused = result
	}
}
