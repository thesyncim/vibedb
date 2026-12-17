package replicatedstate

import (
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
	"testing"
)

func TestRequestLedgerSplitFreeze(t *testing.T) {
	l, parent, left, right := splitPairSource(t)
	if u, err := l.machine.RequestLedgerUsage(); err != nil || u.Frozen || u.Range != parent {
		t.Fatal("incorrect initial scheduler hint", err)
	}
	j := splitTestJournal(t, l)
	gate, err := RequestLedgerSplitFreeze(parent, left, right, SplitCaptureBindingDigest(j.Left), SplitCaptureBindingDigest(j.Right), 1)
	if err != nil {
		t.Fatal(err)
	}
	outer := topologyCommandValue(l.f.binding, 1)
	l.applied++
	_, _, outer.ClientEpoch = applySessionOpen(t, l.machine, l.applied, outer)
	stale := outer
	stale.Kind = replication.CommandRouteGate
	stale.Batches = nil
	stale.RouteGate, err = routegate.AppendCommand(nil, gate)
	if err != nil {
		t.Fatal(err)
	}
	stale.AuthorityClass = commandValue(l.f.binding, 1).AuthorityClass
	if _, err = replication.AppendCommand(nil, stale); err == nil {
		t.Fatal("data writer authorized to freeze")
	}
	stale.AuthorityClass = replication.CommandAuthorityRequestLedger
	if _, err = replication.AppendCommand(nil, stale); err == nil {
		t.Fatal("ledger worker authorized to freeze")
	}
	l.applied++
	applyRouteGateAndReason(t, l.machine, l.applied, outer, gate, routegate.ReasonDrainAcquired)
	if !l.machine.ledgerFrozen() {
		t.Fatal("no fence")
	}
	outer.ClientSequence++
	gate.Operation = routegate.OperationReleaseExclusive
	l.applied++
	applyRouteGateAndReason(t, l.machine, l.applied, outer, gate, routegate.ReasonDrainBusy)
	f := l.f
	m, err := Open(f.binding, f.bootstrap, f.system, UserTable{Name: "docs", Target: f.user}, f.log, l.machine.options)
	if err != nil || !m.ledgerFrozen() {
		t.Fatal("reopen", err)
	}
	if u, err := m.RequestLedgerUsage(); err != nil || !u.Frozen || u.Range != parent {
		t.Fatal("missing durable scheduler hint", err)
	}
	create, _ := requestLedgerCreateCommand(t, f, openScanKey(1))
	l.applied++
	if _, err = m.ApplyNormal(normalMeta(l.applied), create); err != nil {
		t.Fatal(err)
	}
	if got := requestLedgerCompletionForCommand(t, m, create); got.ResultCode != ResultRequestLedgerWrongRange {
		t.Fatal(got)
	}
	client := id128(0xd0)
	l.applied++
	_, _, epoch := applySessionOpen(t, m, l.applied, executionPinSessionPrototype(f.binding, client))
	binding := executionPinTestBinding()
	binding.LedgerHomeGroup = executionpin.ID(f.binding.GroupID)
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	acquire := executionPinCommand(f.binding, client, epoch, 2, executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin, AuthorityNode: executionpin.ID(client), AuthorityGeneration: 7, NextController: executionpin.ID(client), NextControllerEpoch: 1, NextLeaseExpiry: 97,
	})
	l.applied++
	if _, err = m.ApplyNormal(normalMeta(l.applied), acquire); err != nil {
		t.Fatal(err)
	}
	result, proof := openExecutionPinProof(t, m, acquire)
	if result.ResultCode != ResultIndexConflict || proof.Found || m.state.ActiveExecutionPinCount != 0 {
		t.Fatal("acquired pin after freeze")
	}
	a, b := newLedgerSplitStage(t), newLedgerSplitStage(t)
	var scratch RequestLedgerSplitScratch
	p, err := m.CheckpointRequestLedgerSplit(t.Context(), parent, left, right, l.applied, j, a, b, &scratch)
	if err != nil {
		t.Fatal(err)
	}
	recovered, drain, err := m.FrozenRequestLedgerSplit(t.Context(), j, a, b, &scratch)
	if err != nil || p != recovered || drain.Identity != gate.Identity {
		t.Fatal("recovery", err)
	}
}

func BenchmarkRequestLedgerSplitScheduleRead(b *testing.B) {
	l, parent, _, _ := splitPairSource(b)
	b.ReportAllocs()
	for b.Loop() {
		if u, err := l.machine.RequestLedgerUsage(); err != nil || u.Frozen || u.Range != parent {
			b.Fatal(err)
		}
	}
}

func TestRequestLedgerSplitFreezeBusy(t *testing.T) {
	l, parent, left, right := splitPairSource(t)
	j := splitTestJournal(t, l)
	gate, err := RequestLedgerSplitFreeze(parent, left, right, SplitCaptureBindingDigest(j.Left), SplitCaptureBindingDigest(j.Right), 1)
	if err != nil {
		t.Fatal(err)
	}
	l.create(openScanSealedHead(t, openScanKey(1)))
	outer := topologyCommandValue(l.f.binding, 1)
	l.applied++
	_, _, outer.ClientEpoch = applySessionOpen(t, l.machine, l.applied, outer)
	l.applied++
	applyRouteGateAndReason(t, l.machine, l.applied, outer, gate, routegate.ReasonDrainBusy)
	if l.machine.ledgerFrozen() {
		t.Fatal("stranded open request")
	}
}

func TestRequestLedgerSplitFreezeRejectsDataGroup(t *testing.T) {
	l, parent, left, right := splitPairSource(t)
	j := splitTestJournal(t, l)
	gate, err := RequestLedgerSplitFreeze(parent, left, right, SplitCaptureBindingDigest(j.Left), SplitCaptureBindingDigest(j.Right), 1)
	if err != nil {
		t.Fatal(err)
	}
	f := newMachineFixture(t)
	if _, err = f.machine.InstallSnapshot(f.bootstrap); err != nil {
		t.Fatal(err)
	}
	outer := topologyCommandValue(f.binding, 1)
	_, _, outer.ClientEpoch = applySessionOpen(t, f.machine, 2, outer)
	applyRouteGateAndReason(t, f.machine, 3, outer, gate, routegate.ReasonDrainBusy)
	if f.machine.routeGate.Draining() {
		t.Fatal("ledger gate occupied a data group")
	}
}

func BenchmarkRequestLedgerSplitFreeze(b *testing.B) {
	l, parent, left, right := splitPairSource(b)
	j := splitTestJournal(b, l)
	a, d := SplitCaptureBindingDigest(j.Left), SplitCaptureBindingDigest(j.Right)
	b.ReportAllocs()
	for b.Loop() {
		_, err := RequestLedgerSplitFreeze(parent, left, right, a, d, 1)
		if err != nil {
			b.Fatal(err)
		}
	}
}
