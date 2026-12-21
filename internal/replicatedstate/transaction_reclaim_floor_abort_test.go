package replicatedstate

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
)

func (h *floorHarness) coordinator(
	id distributedtxn.ID,
	operation distributedtxn.ReplicatedOperation,
	revision uint64,
	begin int64,
	committed bool,
) []byte {
	h.t.Helper()
	control := distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: operation,
		ID: id, ExpectedRevision: revision, PayloadKind: distributedtxn.ReplicatedPayloadNone,
		BeginWall: begin,
	}
	if operation == distributedtxn.ReplicatedRetireCoordinator {
		summary := distributedtxn.ReplicatedRetirementSummary{AffectedRowsValid: committed}
		payload, err := distributedtxn.AppendReplicatedRetirementSummary(nil, summary)
		if err != nil {
			h.t.Fatal(err)
		}
		control.PayloadKind, control.Payload = distributedtxn.ReplicatedPayloadRetirement, payload
	}
	return transactionCompletionCommand(h.t, h.fixture.binding, control, nil)
}

// runUnsettled applies command and requires that the group retains no
// completion for it.
func (h *floorHarness) runUnsettled(command []byte) {
	h.t.Helper()
	wall := h.tick()
	if err := h.machine.AdmitCommandAt(command, hlc.Timestamp{WallTime: wall}); err != nil {
		h.t.Fatalf("admit: %v", err)
	}
	if _, err := h.machine.ApplyNormal(wallStampedMeta(h.next, wall), command); err != nil {
		h.t.Fatalf("apply: %v", err)
	}
	h.next++
	if _, err := h.machine.LookupCompletion(command); !errors.Is(err, ErrCompletionNotFound) {
		t := h.t
		t.Fatalf("lookup err=%v, want no completion", err)
	}
}

// TestReclaimFloorSettlesRefusedRequestAbortTail is the durable request
// whose staged coordinator begin a reclaim floor passed: the group refuses
// the begin and records nothing, so the request aborts with no coordinator
// and no participant there. Every transition of that abort carries the
// refused begin and settles as applied, writing nothing. Without that, an
// abort, a retirement or a release on the absent control commits no
// completion and the request's fixed wave sequence stalls forever.
func TestReclaimFloorSettlesRefusedRequestAbortTail(t *testing.T) {
	h := newFloorHarness(t)
	oldBegin := h.tick()
	reclaimed := transactionCodecID(3)
	h.mustApply(h.stage(reclaimed, h.tick(), "raise"))
	h.mustApply(h.release(reclaimed))
	h.churnUntilReclaimed(reclaimed, 0x60)
	floor := h.machine.state.TransactionReclaimFloor
	if floor <= oldBegin {
		t.Fatalf("floor %d, want above begin %d", floor, oldBegin)
	}
	id := transactionCodecID(4)
	before := h.machine.state.TransactionControlCount

	// The coordinator group's own target: the refused stage, then the abort
	// fence and release.
	if code, _ := h.run(h.stage(id, oldBegin, "refused")); code != ResultTransactionReclaimed {
		t.Fatalf("stage = %d, want reclaimed", code)
	}
	if code, result := h.run(h.fence(id, oldBegin)); code != ResultApplied || result.Revision != 1 {
		t.Fatalf("fence code=%d result=%+v", code, result)
	}
	release := fusedTargetControl(t, h.fixture, id, distributedtxn.ReplicatedAbortReleaseTarget, 2, nil)
	release.BeginWall = oldBegin
	if code, result := h.run(transactionCompletionCommand(t, h.fixture.binding, release, nil)); code != ResultApplied ||
		!result.RevisionValid || result.Revision != 3 {
		t.Fatalf("release code=%d result=%+v", code, result)
	}
	// The coordinator's abort decision and its aborted retirement.
	if code, result := h.run(h.coordinator(id, distributedtxn.ReplicatedAbortCoordinator, 1, oldBegin, false)); code != ResultApplied ||
		result.Revision != 2 || result.Operation != distributedtxn.ReplicatedAbortCoordinator {
		t.Fatalf("abort code=%d result=%+v", code, result)
	}
	if code, result := h.run(h.coordinator(id, distributedtxn.ReplicatedRetireCoordinator, 2, oldBegin, false)); code != ResultApplied ||
		result.Revision != 3 || result.AffectedRowsValid || !result.Timestamp.IsEmpty() {
		t.Fatalf("retire code=%d result=%+v", code, result)
	}
	if h.controlFound(distributedtxn.ReplicatedRoleTarget, id) || h.controlFound(distributedtxn.ReplicatedRoleCoordinator, id) ||
		h.machine.state.TransactionControlCount != before {
		t.Fatal("the abort tail below the floor wrote a control")
	}

	// Nothing settles for a transition that carries no begin, a begin at the
	// floor, or a retirement claiming a commit: the group cannot tell what a
	// reclaimed coordinator decided.
	other := transactionCodecID(5)
	h.runUnsettled(h.coordinator(other, distributedtxn.ReplicatedAbortCoordinator, 1, 0, false))
	h.runUnsettled(h.coordinator(other, distributedtxn.ReplicatedAbortCoordinator, 1, floor, false))
	h.runUnsettled(h.coordinator(other, distributedtxn.ReplicatedRetireCoordinator, 2, oldBegin, true))
	unfenced := fusedTargetControl(t, h.fixture, other, distributedtxn.ReplicatedAbortReleaseTarget, 2, nil)
	h.runUnsettled(transactionCompletionCommand(t, h.fixture.binding, unfenced, nil))
}

// TestReclaimFloorBeginOnlyOnAbortTransitions pins the codec: a commit
// decision never carries a begin, an abort decision may.
func TestReclaimFloorBeginOnlyOnAbortTransitions(t *testing.T) {
	control := distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedAbortCoordinator,
		ID: transactionCodecID(9), ExpectedRevision: 1, PayloadKind: distributedtxn.ReplicatedPayloadNone,
		ControllerEpoch: 7, ExecutionPinDigest: transactionCodecDigest(19), BeginWall: floorTestWall,
	}
	if _, err := distributedtxn.AppendReplicatedCommand(nil, control); err != nil {
		t.Fatalf("abort with a begin: %v", err)
	}
	control.Operation = distributedtxn.ReplicatedCommitCoordinator
	control.CommitTimestamp = hlc.Timestamp{WallTime: floorTestWall}
	if _, err := distributedtxn.AppendReplicatedCommand(nil, control); err == nil {
		t.Fatal("commit with a begin encoded")
	}
}

// TestReclaimFloorSettlesRefusedRequestManifestAppend: a request whose
// coordinator begin the floor refused may still have manifest segments to
// append when it aborts (a manifest larger than one command). Each append
// carries the refused begin and settles as applied on the absent
// coordinator, writing nothing, so the fixed wave sequence reaches the
// abort. An append with no begin, or with one at the floor, settles
// nothing.
func TestReclaimFloorSettlesRefusedRequestManifestAppend(t *testing.T) {
	h := newFloorHarness(t)
	oldBegin := h.tick()
	reclaimed := transactionCodecID(3)
	h.mustApply(h.stage(reclaimed, h.tick(), "raise"))
	h.mustApply(h.release(reclaimed))
	h.churnUntilReclaimed(reclaimed, 0x60)
	floor := h.machine.state.TransactionReclaimFloor
	if floor <= oldBegin {
		t.Fatalf("floor %d, want above begin %d", floor, oldBegin)
	}
	page := transactionCompletionManifestPage(t)
	appendAt := func(id distributedtxn.ID, begin int64) []byte {
		return transactionCompletionCommand(t, h.fixture.binding, distributedtxn.ReplicatedCommand{
			Role:      distributedtxn.ReplicatedRoleCoordinator,
			Operation: distributedtxn.ReplicatedAppendManifestSegments, ID: id,
			ExpectedRevision: 1, PayloadKind: distributedtxn.ReplicatedPayloadManifestSegments,
			Payload: page.Raw, BeginWall: begin,
		}, nil)
	}
	id := transactionCodecID(4)
	before := h.machine.state.TransactionControlCount
	if code, _ := h.run(appendAt(id, oldBegin)); code != ResultApplied {
		t.Fatalf("append below the floor = %d, want applied", code)
	}
	if h.controlFound(distributedtxn.ReplicatedRoleCoordinator, id) || h.machine.state.TransactionControlCount != before {
		t.Fatal("the append below the floor wrote a control")
	}
	other := transactionCodecID(5)
	h.runUnsettled(appendAt(other, 0))
	h.runUnsettled(appendAt(other, floor))
}
