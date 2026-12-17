package replicatedstate

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/requestledger"
)

func TestRequestLedgerSplitTerminalAckAfterRestart(t *testing.T) {
	l, head, terminal := seedTerminalLedger(t)
	parent := l.machine.options.RequestLedgerRange
	right := RequestLedgerRange{Start: requestledger.LedgerHome{0x80}, Identity: requestledger.Digest{0x92}}
	left := RequestLedgerRange{Start: parent.Start, End: right.Start, Identity: requestledger.Digest{0x93}}
	c := liveSplit{source: l, journal: splitTestJournal(t, l), a: newLedgerSplitStage(t), b: newLedgerSplitStage(t)}
	var err error
	c.pair, err = l.machine.CheckpointRequestLedgerSplit(t.Context(), parent, left, right, l.applied, c.journal, c.a, c.b, &c.scratch)
	if err != nil {
		t.Fatal(err)
	}
	image, binding := c.pair.Left, c.journal.Left
	home, _ := requestledger.Home(head.Key)
	if right.contains(home) {
		image, binding = c.pair.Right, c.journal.Right
	}
	if image.OpenRequests != 0 || image.ReservedBytes != requestledger.FixedStorageKeyBytes+requestledger.AckRecordBytes {
		t.Fatalf("bad terminal accounting %+v", image)
	}
	f := newLedgerBootstrapFixture(t, binding, image.Child)
	old := f.machine.options.RequestLedgerCapacityBytes
	f.machine.options.RequestLedgerCapacityBytes = image.ResidentBytes + image.ReservedBytes - 1 + f.machine.options.RequestLedgerCleanupReserveBytes
	if _, err := f.machine.ValidateLedgerSplitTarget(binding, image, c.journal, c.a, c.b); !errors.Is(err, ErrInvalidOptions) {
		t.Fatal("omitted prepaid ACK", err)
	}
	f.machine.options.RequestLedgerCapacityBytes = old
	if err := f.machine.PreStageRequestLedgerSplit(t.Context(), l.machine, c.journal, c.a, c.b, &c.scratch); err != nil {
		t.Fatal(err)
	}
	c.freeze(t)
	proof, err := f.machine.BootstrapRequestLedgerSplit(t.Context(), l.machine, c.journal, c.a, c.b, &c.scratch)
	if err != nil || proof.Image() != image {
		t.Fatal("bootstrap", err)
	}
	child, _ := crashReopenWALBackedFixture(t, f, 4096)
	usage, err := child.machine.RequestLedgerUsage()
	if err != nil || usage.ReservedBytes != image.ReservedBytes {
		t.Fatal("lost reservation", usage, err)
	}
	moved := newOpenScanLedger(t, machineFixture{machine: child.machine, binding: binding})
	if moved.head(head.Key).Revision != terminal.Revision {
		t.Fatal("lost terminal head")
	}
	ack := requestledger.AckRequest{TerminalRevision: terminal.Revision, ResultDigest: terminal.ResultDigest, AckToken: terminal.AckToken}
	raw, err := requestledger.AppendAckRequest(nil, ack)
	if err != nil {
		t.Fatal(err)
	}
	cmd := requestledger.Command{Operation: requestledger.OperationAck, ExpectedRevision: terminal.Revision, Revision: terminal.Revision + 1,
		KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot, Home: home,
		SubjectDigest: requestledger.AckRequestDigest(ack), Payload: raw}
	if got := moved.apply(cmd); got.ResultCode != ResultApplied || got.Phase != requestledger.PhaseAcked {
		t.Fatal(got)
	}
	after, err := child.machine.RequestLedgerUsage()
	if err != nil || after.ReservedBytes != 0 || after.AckRows != 1 || after.ResidentBytes != image.ResidentBytes+image.ReservedBytes {
		t.Fatal("bad ACK accounting", after, err)
	}
}

func BenchmarkRequestLedgerSplitOpenSeek(b *testing.B) {
	for _, name := range []string{"empty", "first"} {
		b.Run(name, func(b *testing.B) {
			l, _, _, _ := splitPairSource(b)
			want := name == "first"
			if want {
				l.create(openScanSealedHead(b, openScanKey(1)))
			}
			m := l.machine
			m.mu.Lock()
			defer m.mu.Unlock()
			s := pointSnapshot{live: m.system.Table}
			if got, err := m.hasOpenLedgerRequest(s); err != nil || got != want {
				b.Fatal(got, err)
			}
			b.ReportAllocs()
			for b.Loop() {
				got, err := m.hasOpenLedgerRequest(s)
				if err != nil || got != want {
					b.Fatal(got, err)
				}
			}
		})
	}
}

func TestRequestLedgerSplitPreStageOpenHead(t *testing.T) {
	l, parent, left, right := splitPairSource(t)
	head := l.create(openScanSealedHead(t, openScanKey(1)))
	j := splitTestJournal(t, l)
	a, b := newLedgerSplitStage(t), newLedgerSplitStage(t)
	var scratch RequestLedgerSplitScratch
	pair, err := l.machine.CheckpointRequestLedgerSplit(t.Context(), parent, left, right, l.applied, j, a, b, &scratch)
	if err != nil {
		t.Fatal(err)
	}
	image, binding := pair.Left, j.Left
	home, _ := requestledger.Home(head.Key)
	if right.contains(home) {
		image, binding = pair.Right, j.Right
	}
	if image.OpenRequests != 1 {
		t.Fatal(image)
	}
	f := newLedgerBootstrapFixture(t, binding, image.Child)
	if err := f.machine.PreStageRequestLedgerSplit(t.Context(), l.machine, j, a, b, &scratch); err != nil {
		t.Fatal(err)
	}
	if _, err := f.machine.BootstrapRequestLedgerSplit(t.Context(), l.machine, j, a, b, &scratch); !errors.Is(err, ErrExecutionPinRefused) {
		t.Fatal("released open head", err)
	}
	if _, err := f.machine.RequestLedgerUsage(); !errors.Is(err, ErrLedgerImportPending) {
		t.Fatal("exposed open child", err)
	}
	if l.head(head.Key).Revision != head.Revision {
		t.Fatal("source no longer serving")
	}
}
