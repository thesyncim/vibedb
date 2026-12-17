package replicatedstate

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
)

func splitPairSource(t testing.TB) (*openScanLedger, RequestLedgerRange, RequestLedgerRange, RequestLedgerRange) {
	t.Helper()
	l, parent, right := splitLedgerFixture(t)
	left := RequestLedgerRange{Start: parent.Start, End: right.Start, Identity: requestledger.Digest{0x93}}
	for lane := byte(1); lane <= 16; lane++ {
		key := issuerPlannerKey(1, lane)
		key.IssuerLane[0] = lane
		hw, err := requestledger.NewIssuerHighwater(key)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := requestledger.AppendIssuerHighwater(nil, hw)
		if err != nil {
			t.Fatal(err)
		}
		got := l.apply(requestledger.Command{
			Operation: requestledger.OperationOpenIssuerLane, Revision: 1, KeyDigest: hw.IssuerDigest,
			RequestDigest: hw.HighwaterDigest, PlanRoot: hw.HighwaterDigest, SubjectDigest: hw.HighwaterDigest,
			Home: hw.Home, Payload: payload,
		})
		if got.ResultCode != ResultApplied {
			t.Fatal(got)
		}
	}
	return l, parent, left, right
}

func splitTestJournal(t testing.TB, l *openScanLedger) *RequestLedgerSplitJournal {
	binding := l.machine.state.Binding
	j := &RequestLedgerSplitJournal{Left: binding, Right: binding, Table: newLedgerSplitStage(t), Key: [32]byte{0x33}}
	j.Left.GroupID[0] ^= 1
	j.Right.GroupID[0] ^= 2
	j.Left.GroupID[15] = 1
	j.Right.GroupID[15] = 2
	return j
}

func TestRequestLedgerSplitPair(t *testing.T) {
	l, parent, left, right := splitPairSource(t)
	var scratch RequestLedgerSplitScratch
	ctx := t.Context()
	journal := splitTestJournal(t, l)
	opts := durable.Options{OpaqueValues: true}
	jf, err := os.Create(filepath.Join(t.TempDir(), "journal"))
	if err != nil {
		t.Fatal(err)
	}
	defer jf.Close()
	journal.Table, err = durable.Create(jf, opts)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.Create(filepath.Join(t.TempDir(), "stage"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	a, err := durable.Create(file, opts)
	if err != nil {
		t.Fatal(err)
	}
	b := newLedgerSplitStage(t)
	checkpoint := func() (RequestLedgerSplitPair, error) {
		return l.machine.CheckpointRequestLedgerSplit(ctx, parent, left, right, l.applied, journal, a, b, &scratch)
	}
	p, err := checkpoint()
	if err != nil || p.Left.Rows == 0 || p.Right.Rows == 0 || p.Left.Rows+p.Right.Rows != 16 {
		t.Fatal(p.Left.Rows, p.Right.Rows, err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	a, err = durable.Open(file, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err = journal.Table.Close(); err != nil {
		t.Fatal(err)
	}
	journal.Table, err = durable.Open(jf, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Table.Close()
	scratch = RequestLedgerSplitScratch{}
	recovered, err := l.machine.RecoverRequestLedgerSplit(ctx, journal, a, b, &scratch)
	if err != nil || p != recovered {
		t.Fatal("restart", err)
	}
	wrong := *journal
	wrong.Key[1]++
	if _, err = l.machine.RecoverRequestLedgerSplit(ctx, &wrong, a, b, &scratch); !errors.Is(err, ErrInconsistentSnapshot) {
		t.Fatal("wrong key", err)
	}
	wrong = *journal
	wrong.Left, wrong.Right = wrong.Right, wrong.Left
	if _, err = l.machine.RecoverRequestLedgerSplit(ctx, &wrong, a, b, &scratch); !errors.Is(err, ErrInconsistentSnapshot) {
		t.Fatal("wrong destination", err)
	}
	if err = l.machine.CheckRequestLedgerSplit(ctx, &p, a, b, &scratch); err != nil {
		t.Fatal(err)
	}
	if err = l.machine.CheckRequestLedgerSplit(ctx, &p, b, a, &scratch); err == nil {
		t.Fatal("accepted exchanged stages")
	}
	x, y, z := a.Generation(), b.Generation(), journal.Table.Generation()
	q, err := checkpoint()
	if err != nil || q != p || x != a.Generation() || y != b.Generation() || z != journal.Table.Generation() {
		t.Fatal("unchanged replay", err)
	}
	if _, err = journal.Table.Put(splitJournalKey, []byte("truncated")); err != nil {
		t.Fatal(err)
	}
	if _, err = l.machine.RecoverRequestLedgerSplit(ctx, journal, a, b, &scratch); !errors.Is(err, ErrInconsistentSnapshot) {
		t.Fatal("truncated journal", err)
	}
	if _, err = checkpoint(); err != nil {
		t.Fatal(err)
	}
	l.create(openScanSealedHead(t, openScanKey(1)))
	if err = l.machine.CheckRequestLedgerSplit(ctx, &p, a, b, &scratch); !errors.Is(err, ErrWrongBinding) {
		t.Fatal("stale", err)
	}
	q, err = checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if err = l.machine.CheckRequestLedgerSplit(ctx, &q, a, b, &scratch); !errors.Is(err, ErrExecutionPinRefused) {
		t.Fatal("open request", err)
	}
	if _, err = l.machine.CheckpointRequestLedgerSplit(ctx, parent, left, right, l.applied, journal, a, l.machine.system.Table, &scratch); !errors.Is(err, ErrWrongBinding) {
		t.Fatal("aliased source", err)
	}
	left.End[1]++
	if _, err = checkpoint(); !errors.Is(err, ErrRequestLedgerRead) {
		t.Fatal("overlap", err)
	}
}

func BenchmarkRequestLedgerSplitPair(b *testing.B) {
	l, parent, left, right := splitPairSource(b)
	var scratch RequestLedgerSplitScratch
	a, d := newLedgerSplitStage(b), newLedgerSplitStage(b)
	journal := splitTestJournal(b, l)
	check := func() {
		p, err := l.machine.CheckpointRequestLedgerSplit(b.Context(), parent, left, right, l.applied, journal, a, d, &scratch)
		if err != nil || p.Left.Rows+p.Right.Rows != 16 {
			b.Fatal(err)
		}
	}
	check()
	b.ReportAllocs()
	for b.Loop() {
		check()
	}
}
