package replicatedstate

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
)

func newLedgerBootstrapFixture(
	t testing.TB,
	binding Binding, ledgerRange RequestLedgerRange,
) normalBatchFixture {
	t.Helper()
	dir := t.TempDir()
	openTable := func(name string, options durable.Options) TableTarget {
		file, err := os.OpenFile(
			filepath.Join(dir, name+".vdb"),
			os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
		)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		collection, err := durable.Create(file, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = collection.Close() })
		return targetOf(collection)
	}
	retryWindow := uint16(8)
	systemDocuments := requestledger.MaxAckGCDeleteRows + 8
	systemOptions := durable.Options{
		Durability:   durable.DurabilityBufferedVisible,
		OpaqueValues: true, MaxDocumentBytes: requestledger.MaxCommandBytes, MaxBatchBytes: 128 << 20, ResidentBytes: 192 << 20,
		MaxBatchDocuments: systemDocuments,
	}
	userOptions := durable.Options{
		Durability:        durable.DurabilityBufferedVisible,
		MaxBatchDocuments: 64,
	}
	system := openTable("system", systemOptions)
	system = systemTargetOf(system.Table)
	user := openTable("user", userOptions)
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	members := []durable.NamedTable{
		{Name: systemTableName, Table: system.Table},
		{Name: "docs", Table: user.Table},
	}
	group, err := durable.NewCheckpointGroup(
		log, members, durable.CheckpointGroupOptions{
			CheckpointEvery: 4096,
			WALBacked:       true,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })

	bootstrap := testBootstrap()
	options := Options{
		TxnLimits: durable.TxnLimits{
			MaxTables:    2,
			MaxDocuments: systemDocuments,
			MaxBytes:     128 << 20,
		},
		MaxSessions:     128,
		RetryWindow:     retryWindow,
		CheckpointGroup: group, RequestLedgerRange: ledgerRange, RequestLedgerCapacityBytes: openScanCapacity, RequestLedgerCleanupReserveBytes: 1 << 20,
	}
	machine, err := Open(
		binding, bootstrap, system,
		UserTable{Name: "docs", Target: user}, log, options,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = machine.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	return normalBatchFixture{
		machineFixture: machineFixture{
			machine: machine, binding: binding, bootstrap: bootstrap,
			system: system, user: user, log: log, dir: dir,
		},
		group: group, systemOptions: systemOptions, userOptions: userOptions,
		machineOptions: options,
	}
}
func frozenBootstrapSource(t testing.TB) (*Machine, *RequestLedgerSplitJournal, *durable.Table, *durable.Table, RequestLedgerSplitPair) {
	l, parent, left, right := splitPairSource(t)
	j := splitTestJournal(t, l)
	gate, err := RequestLedgerSplitFreeze(parent, left, right, SplitCaptureBindingDigest(j.Left), SplitCaptureBindingDigest(j.Right), 1)
	if err != nil {
		t.Fatal(err)
	}
	outer := topologyCommandValue(l.f.binding, 1)
	l.applied++
	_, _, outer.ClientEpoch = applySessionOpen(t, l.machine, l.applied, outer)
	l.applied++
	applyRouteGateAndReason(t, l.machine, l.applied, outer, gate, routegate.ReasonDrainAcquired)
	a, b := newLedgerSplitStage(t), newLedgerSplitStage(t)
	pair, err := l.machine.CheckpointRequestLedgerSplit(t.Context(), parent, left, right, l.applied, j, a, b, new(RequestLedgerSplitScratch))
	if err != nil {
		t.Fatal(err)
	}
	return l.machine, j, a, b, pair
}
func TestRequestLedgerSplitBootstrap(t *testing.T) {
	source, j, a, b, pair := frozenBootstrapSource(t)
	var scratch RequestLedgerSplitScratch
	if pair.Left.Rows == 0 || pair.Right.Rows == 0 {
		t.Fatal("fixture requires both halves populated")
	}
	var previous RequestLedgerBootstrapProof
	for _, left := range []bool{false, true} {
		target, image := j.Right, pair.Right
		if left {
			target, image = j.Left, pair.Left
		}
		f := newLedgerBootstrapFixture(t, target, image.Child)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if proof, err := f.machine.BootstrapRequestLedgerSplit(ctx, source, j, a, b, &scratch); proof.Valid() || !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		proof, err := f.machine.BootstrapRequestLedgerSplit(t.Context(), source, j, a, b, &scratch)
		if err != nil || !proof.Valid() || proof.Image() != image || proof.BindingDigest() != SplitCaptureBindingDigest(target) {
			t.Fatal("bootstrap", err)
		}
		if previous.Valid() && proof.SameReplica(previous) {
			t.Fatal("distinct storage confused")
		}
		previous = proof
		reopened, _ := crashReopenWALBackedFixture(t, f, 4096)
		retry, err := reopened.machine.BootstrapRequestLedgerSplit(t.Context(), source, j, a, b, &scratch)
		if err != nil || retry != proof || !retry.SameReplica(proof) {
			t.Fatal("reopen", err)
		}
		status, e := reopened.machine.RouteGateStatus()
		if e != nil || status != proof.GateStatus() || status.Drain.State != routegate.DrainReleased {
			t.Fatal("unverified live bootstrap status", status, e)
		}
		if busy, err := reopened.machine.refuseLedgerFreeze(routegate.Command{Identity: status.Drain.Identity}, 0, State{}, pointSnapshot{}); err != nil || !busy {
			t.Fatal("bootstrap receipt may be forged")
		}
		usage, err := reopened.machine.RequestLedgerUsage()
		if err != nil || usage.Rows != image.Rows || usage.ResidentBytes != image.ResidentBytes || usage.AckBytes != image.AckBytes || usage.Range != image.Child {
			t.Fatal("accounting", usage, err)
		}
	}
	small := newLedgerBootstrapFixture(t, j.Left, pair.Left.Child)
	// Force a durable cut after two issuer rows, then stop before the
	// next transaction. No ordinary open or live read may observe the prefix.
	small.machine.options.TxnLimits.MaxDocuments = 4
	ctx := cancelAfterLedgerChunk{Context: t.Context(), child: small.machine}
	if p, e := small.machine.BootstrapRequestLedgerSplit(ctx, source, j, a, b, &scratch); p.Valid() || !errors.Is(e, context.Canceled) {
		t.Fatal("cancel", e)
	}
	if small.system.Table.Len() != 4 {
		t.Fatalf("prefix rows: %d", small.system.Table.Len())
	}
	if _, e := small.machine.ApplyNormal(normalMeta(2), nil); !errors.Is(e, ErrLedgerImportPending) {
		t.Fatal("partial apply", e)
	}
	if _, e := small.machine.RequestLedgerUsage(); !errors.Is(e, ErrLedgerImportPending) {
		t.Fatal("partial usage", e)
	}
	if _, e := Open(small.binding, small.bootstrap, small.system, UserTable{Name: "docs", Target: small.user}, small.log, small.machineOptions); !errors.Is(e, ErrLedgerImportPending) {
		t.Fatal("serving partial", e)
	}
	small.machineOptions.ResumeLedgerBootstrap = true
	recovered, _ := crashReopenWALBackedFixture(t, small, 4096)
	if _, e := recovered.machine.RouteGateStatus(); !errors.Is(e, ErrLedgerImportPending) {
		t.Fatal("partial status", e)
	}
	recovered.machine.options.TxnLimits.MaxDocuments = 4
	resumed, e := recovered.machine.BootstrapRequestLedgerSplit(t.Context(), source, j, a, b, &scratch)
	if e != nil || !resumed.Valid() || resumed.Image() != pair.Left {
		t.Fatal("resume", e)
	}
	recovered.machineOptions.ResumeLedgerBootstrap = false
	finished, _ := crashReopenWALBackedFixture(t, recovered, 4096)
	if usage, e := finished.machine.RequestLedgerUsage(); e != nil || usage.Rows != pair.Left.Rows {
		t.Fatal("final usage", usage, e)
	}
	if _, e := finished.machine.ApplyNormal(normalMeta(2), nil); e != nil {
		t.Fatal(e)
	}
	if ack, e := finished.machine.BootstrapRequestLedgerSplit(t.Context(), source, j, a, b, &scratch); e != nil || ack != resumed {
		t.Fatal("lost reply after startup", e)
	}
	wrong := newLedgerBootstrapFixture(t, j.Left, pair.Right.Child)
	if p, err := wrong.machine.BootstrapRequestLedgerSplit(t.Context(), source, j, a, b, &scratch); p.Valid() || !errors.Is(err, ErrWrongBinding) {
		t.Fatal(err)
	}
}
func BenchmarkRequestLedgerSplitBootstrapVerify(b *testing.B) {
	source, j, a, r, pair := frozenBootstrapSource(b)
	f := newLedgerBootstrapFixture(b, j.Left, pair.Left.Child)
	var scratch RequestLedgerSplitScratch
	if _, err := f.machine.BootstrapRequestLedgerSplit(b.Context(), source, j, a, r, &scratch); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := f.machine.BootstrapRequestLedgerSplit(b.Context(), source, j, a, r, &scratch); err != nil {
			b.Fatal(err)
		}
	}
}

type cancelAfterLedgerChunk struct {
	context.Context
	child *Machine
}

func (c cancelAfterLedgerChunk) Err() error {
	if c.child.ledgerImporting.Load() {
		return context.Canceled
	}
	return c.Context.Err()
}
