package replicatedstate

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/requestledger"
)

func TestRequestLedgerSplitPreStage(t *testing.T) {
	c := preStage(t)
	f := newLedgerBootstrapFixture(t, c.journal.Left, c.pair.Left.Child)
	f.machine.options.TxnLimits.MaxDocuments = 4
	stage := func() error {
		return f.machine.PreStageRequestLedgerSplit(t.Context(), c.source.machine, c.journal, c.a, c.b, &c.scratch)
	}
	if err := stage(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.machine.RequestLedgerUsage(); !errors.Is(err, ErrLedgerImportPending) {
		t.Fatal("pre-stage serving", err)
	}
	gen := f.system.Table.Generation()
	if err := stage(); err != nil || f.system.Table.Generation() != gen {
		t.Fatal("pre-stage retry", err)
	}
	if _, err := f.machine.ValidateLedgerSplitTarget(c.journal.Left, c.pair.Left, c.journal, c.a, c.b); err != nil {
		t.Fatal(err)
	}
	if _, err := f.machine.BootstrapRequestLedgerSplit(t.Context(), c.source.machine, c.journal, c.a, c.b, &c.scratch); err == nil {
		t.Fatal("released without freeze")
	}
	c.freeze(t)
	p, err := f.machine.BootstrapRequestLedgerSplit(t.Context(), c.source.machine, c.journal, c.a, c.b, &c.scratch)
	if err != nil || !p.Valid() || p.Image() != c.pair.Left || f.system.Table.Generation() != gen+1 {
		t.Fatalf("metadata-only release generation=%d->%d err=%v", gen, f.system.Table.Generation(), err)
	}
}

func TestRequestLedgerSplitPreStageChangedCut(t *testing.T) {
	c := preStage(t)
	f := newLedgerBootstrapFixture(t, c.journal.Left, c.pair.Left.Child)
	f.machine.options.TxnLimits.MaxDocuments = 4
	if err := f.machine.PreStageRequestLedgerSplit(t.Context(), c.source.machine, c.journal, c.a, c.b, &c.scratch); err != nil {
		t.Fatal(err)
	}
	other := newLedgerBootstrapFixture(t, c.journal.Right, c.pair.Right.Child)
	if err := other.machine.PreStageRequestLedgerSplit(t.Context(), c.source.machine, c.journal, c.a, c.b, &c.scratch); err != nil {
		t.Fatal(err)
	}
	before := other.system.Table.Generation()
	f.machineOptions.ResumeLedgerBootstrap = true
	recovered, _ := crashReopenWALBackedFixture(t, f, 4096)
	recovered.machine.options.TxnLimits.MaxDocuments = 4
	if _, err := recovered.machine.ValidateLedgerSplitTarget(c.journal.Left, c.pair.Left, c.journal, c.a, c.b); err != nil {
		t.Fatal(err)
	}
	for i := 17; i <= 255; i++ {
		key := issuerPlannerKey(1, byte(i))
		key.IssuerLane[0] = byte(i)
		hw, err := requestledger.NewIssuerHighwater(key)
		if err != nil {
			t.Fatal(err)
		}
		if !c.pair.Left.Child.contains(hw.Home) {
			continue
		}
		raw, err := requestledger.AppendIssuerHighwater(nil, hw)
		if err != nil {
			t.Fatal(err)
		}
		got := c.source.apply(requestledger.Command{Operation: requestledger.OperationOpenIssuerLane, Revision: 1, KeyDigest: hw.IssuerDigest, RequestDigest: hw.HighwaterDigest, PlanRoot: hw.HighwaterDigest, SubjectDigest: hw.HighwaterDigest, Home: hw.Home, Payload: raw})
		if got.ResultCode != ResultApplied {
			t.Fatal(got)
		}
		break
	}
	if err := recovered.machine.PreStageRequestLedgerSplit(t.Context(), c.source.machine, c.journal, c.a, c.b, &c.scratch); err != nil {
		t.Fatal("concurrent write interrupted private staging", err)
	}
	c.freeze(t)
	newer, err := c.source.machine.CheckpointRequestLedgerSplit(t.Context(), c.pair.Left.Parent, c.pair.Left.Child, c.pair.Right.Child, c.source.applied, c.journal, c.a, c.b, &c.scratch)
	if err != nil || newer.Left.Rows != c.pair.Left.Rows+1 {
		t.Fatal("checkpoint", err)
	}
	gen := recovered.system.Table.Generation()
	p, err := recovered.machine.BootstrapRequestLedgerSplit(t.Context(), c.source.machine, c.journal, c.a, c.b, &c.scratch)
	if err != nil || p.Image() != newer.Left || recovered.system.Table.Generation() != gen+2 {
		t.Fatalf("delta + release generation=%d->%d err=%v", gen, recovered.system.Table.Generation(), err)
	}
	if newer.Right.Digest == c.pair.Right.Digest {
		t.Fatal("fence digest did not advance")
	}
	p, err = other.machine.BootstrapRequestLedgerSplit(t.Context(), c.source.machine, c.journal, c.a, c.b, &c.scratch)
	if err != nil || p.Image() != newer.Right || other.system.Table.Generation() != before+1 {
		t.Fatalf("untouched half must only commit its final metadata generation=%d->%d err=%v", before, other.system.Table.Generation(), err)
	}
}

// Release the WAL and table handles on each iteration instead of accumulating
// open files and buffers until the entire benchmark finishes.
type ledgerReleaseScope struct {
	testing.TB
	cleanup []func()
}

func (s *ledgerReleaseScope) Cleanup(fn func()) { s.cleanup = append(s.cleanup, fn) }

func (s *ledgerReleaseScope) close() {
	for len(s.cleanup) > 0 {
		i := len(s.cleanup) - 1
		fn := s.cleanup[i]
		s.cleanup[i] = nil
		s.cleanup = s.cleanup[:i]
		fn()
	}
}

func BenchmarkRequestLedgerSplitPreStageRelease(b *testing.B) {
	for _, live := range []bool{false, true} {
		name := "full"
		if live {
			name = "prestaged"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.StopTimer()
			scope := &ledgerReleaseScope{TB: b}
			defer scope.close()
			for i := 0; i < b.N; i++ {
				c := preStage(scope)
				f := newLedgerBootstrapFixture(scope, c.journal.Left, c.pair.Left.Child)
				if live {
					if err := f.machine.PreStageRequestLedgerSplit(b.Context(), c.source.machine, c.journal, c.a, c.b, &c.scratch); err != nil {
						b.Fatal(err)
					}
				}
				c.freeze(scope)
				b.StartTimer()
				p, err := f.machine.BootstrapRequestLedgerSplit(b.Context(), c.source.machine, c.journal, c.a, c.b, &c.scratch)
				if err != nil || !p.Valid() {
					b.Fatal(err)
				}
				b.StopTimer()
				scope.close()
			}
		})
	}
}
