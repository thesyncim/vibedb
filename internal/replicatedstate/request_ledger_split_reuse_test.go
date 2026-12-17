package replicatedstate

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/store/durable"
)

type liveSplit struct {
	source  *openScanLedger
	journal *RequestLedgerSplitJournal
	a, b    *durable.Table
	pair    RequestLedgerSplitPair
	scratch RequestLedgerSplitScratch
}

func preStage(t testing.TB) *liveSplit {
	t.Helper()
	l, parent, left, right := splitPairSource(t)
	c := &liveSplit{source: l, journal: splitTestJournal(t, l), a: newLedgerSplitStage(t), b: newLedgerSplitStage(t)}
	var err error
	c.pair, err = l.machine.CheckpointRequestLedgerSplit(t.Context(), parent, left, right, l.applied, c.journal, c.a, c.b, &c.scratch)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func (c *liveSplit) freeze(t testing.TB) {
	t.Helper()
	l, j := c.source, c.journal
	gate, err := RequestLedgerSplitFreeze(c.pair.Left.Parent, c.pair.Left.Child, c.pair.Right.Child, SplitCaptureBindingDigest(j.Left), SplitCaptureBindingDigest(j.Right), 1)
	if err != nil {
		t.Fatal(err)
	}
	outer := topologyCommandValue(l.f.binding, 1)
	l.applied++
	_, _, outer.ClientEpoch = applySessionOpen(t, l.machine, l.applied, outer)
	l.applied++
	applyRouteGateAndReason(t, l.machine, l.applied, outer, gate, routegate.ReasonDrainAcquired)
}

func TestRequestLedgerSplitLiveReuse(t *testing.T) {
	c := preStage(t)
	l := c.source
	c.freeze(t)
	a, b := c.a.Generation(), c.b.Generation()
	p, d, err := l.machine.FrozenRequestLedgerSplit(t.Context(), c.journal, c.a, c.b, &c.scratch)
	if err != nil || p != c.pair || a != c.a.Generation() || b != c.b.Generation() {
		t.Fatal("pre-stage not reused", err)
	}
	gen := c.journal.Table.Generation()
	l.applied++
	if _, err = l.machine.ApplyNormal(normalMeta(l.applied), nil); err != nil {
		t.Fatal(err)
	}
	f := l.f
	m, err := Open(f.binding, f.bootstrap, f.system, UserTable{Name: "docs", Target: f.user}, f.log, l.machine.options)
	if err != nil {
		t.Fatal(err)
	}
	c.scratch = RequestLedgerSplitScratch{}
	got, d2, err := m.FrozenRequestLedgerSplit(t.Context(), c.journal, c.a, c.b, &c.scratch)
	if err != nil || got != p || d2 != d || c.journal.Table.Generation() != gen {
		t.Fatal("recovered a different cut", err)
	}
	if _, err = c.a.Put([]byte("foreign"), []byte("row")); err != nil {
		t.Fatal(err)
	}
	if _, _, err = m.FrozenRequestLedgerSplit(t.Context(), c.journal, c.a, c.b, &c.scratch); err == nil {
		t.Fatal("ignored changed generation")
	}
}

func TestRequestLedgerSplitLiveInvalidation(t *testing.T) {
	c := preStage(t)
	l := c.source
	key := issuerPlannerKey(1, 0xc0)
	key.IssuerLane[0] = 0xc0
	hw, err := requestledger.NewIssuerHighwater(key)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := requestledger.AppendIssuerHighwater(nil, hw)
	if err != nil {
		t.Fatal(err)
	}
	got := l.apply(requestledger.Command{
		Operation: requestledger.OperationOpenIssuerLane, Revision: 1, KeyDigest: hw.IssuerDigest, RequestDigest: hw.HighwaterDigest,
		PlanRoot: hw.HighwaterDigest, SubjectDigest: hw.HighwaterDigest, Home: hw.Home, Payload: raw})
	if got.ResultCode != ResultApplied || l.machine.lastLedgerWrite != l.applied {
		t.Fatal("missing mutation watermark")
	}
	c.freeze(t)
	if _, _, err = l.machine.FrozenRequestLedgerSplit(t.Context(), c.journal, c.a, c.b, &c.scratch); err == nil {
		t.Fatal("stale live stage")
	}
}

func BenchmarkRequestLedgerSplitFrozenReuse(b *testing.B) {
	c := preStage(b)
	c.freeze(b)
	check := func() {
		p, _, err := c.source.machine.FrozenRequestLedgerSplit(b.Context(), c.journal, c.a, c.b, &c.scratch)
		if err != nil || p != c.pair {
			b.Fatal(err)
		}
	}
	check()
	b.ReportAllocs()
	for b.Loop() {
		check()
	}
}
