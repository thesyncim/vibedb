package replicatedstate

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
)

func splitLedgerFixture(t testing.TB) (*openScanLedger, RequestLedgerRange, RequestLedgerRange) {
	t.Helper()
	f := newRequestLedgerMachineFixture(t, openScanCapacity)
	if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
		t.Fatal(err)
	}
	parent := f.machine.options.RequestLedgerRange
	child := RequestLedgerRange{Start: requestledger.LedgerHome{0x80}, Identity: requestledger.Digest{0x92}}
	return newOpenScanLedger(t, f), parent, child
}

func TestRequestLedgerSplitPinnedCopy(t *testing.T) {
	var scratch RequestLedgerSplitScratch
	l, parent, child := splitLedgerFixture(t)
	var left, right []requestledger.RequestKey
	for i := 1; len(left) < 1 || len(right) < 3; i++ {
		key := openScanKey(byte(i))
		home, _ := requestledger.Home(key)
		if child.contains(home) {
			right = append(right, key)
		} else {
			left = append(left, key)
		}
	}
	l.create(openScanPlanningHead(t, left[0]))
	l.create(openScanSealedHead(t, right[0]))
	l.create(openScanPlanningHead(t, right[1]))
	cut := l.applied
	stage := newLedgerSplitStage(t)
	var last []byte
	image, e := l.machine.StreamRequestLedgerSplit(t.Context(), parent, child, cut, &scratch, func(k, v []byte) error {
		if last == nil {
			l.create(openScanSealedHead(t, right[2]))
		}
		if bytes.Compare(last, k) >= 0 {
			t.Fatal("unordered row")
		}
		last = bytes.Clone(k)
		_, err := stage.Put(k, v)
		return err
	})
	if e != nil || image.Rows != 5 || image.Fence.Applied != cut || image.ReservedBytes == 0 {
		t.Fatalf("rows=%d cut=%d: %v", image.Rows, image.Fence.Applied, e)
	}
	snap, e := stage.Snapshot()
	if e != nil {
		t.Fatal(e)
	}
	defer snap.Close()
	if e = image.Verify(t.Context(), snap, &scratch); e != nil {
		t.Fatal(e)
	}
	bad := image
	bad.Fence.Applied++
	if bad.Verify(t.Context(), snap, &scratch) == nil {
		t.Fatal("accepted rebound cut")
	}
	again, e := l.machine.StreamRequestLedgerSplit(t.Context(), parent, child, l.applied, &scratch, func([]byte, []byte) error { return nil })
	if e != nil || again.Rows != 7 || again.Verify(t.Context(), snap, &scratch) == nil {
		t.Fatalf("stale stage: %v", e)
	}
	if _, e = stage.Put(last, []byte("corrupt")); e != nil {
		t.Fatal(e)
	}
	damaged, e := stage.Snapshot()
	if e != nil {
		t.Fatal(e)
	}
	defer damaged.Close()
	if image.Verify(t.Context(), damaged, &scratch) == nil {
		t.Fatal("accepted damaged stage")
	}
}

func TestRequestLedgerSplitFailure(t *testing.T) {
	var scratch RequestLedgerSplitScratch
	l, parent, child := splitLedgerFixture(t)
	child.Start = requestledger.LedgerHome{31: 1}
	l.create(openScanSealedHead(t, openScanKey(1)))
	fail := errors.New("connection lost")
	sink := func([]byte, []byte) error { return fail }
	for _, tc := range []struct {
		child RequestLedgerRange
		floor uint64
		want  error
	}{
		{parent, l.applied, ErrRequestLedgerRead}, {child, l.applied + 1, ErrReadBehind}, {child, l.applied, fail},
	} {
		if image, err := l.machine.StreamRequestLedgerSplit(t.Context(), parent, tc.child, tc.floor, &scratch, sink); !errors.Is(err, tc.want) || image.Digest != ([32]byte{}) {
			t.Fatal(image, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if image, err := l.machine.StreamRequestLedgerSplit(ctx, parent, child, l.applied, &scratch, func([]byte, []byte) error { cancel(); return nil }); !errors.Is(err, context.Canceled) || image.Digest != ([32]byte{}) {
		t.Fatal(image, err)
	}
}

func BenchmarkRequestLedgerSplit(b *testing.B) {
	var scratch RequestLedgerSplitScratch
	l, parent, child := splitLedgerFixture(b)
	child.Start = requestledger.LedgerHome{31: 1}
	for i := 1; i <= 16; i++ {
		l.create(openScanSealedHead(b, openScanKey(byte(i))))
	}
	b.ReportAllocs()
	for b.Loop() {
		image, e := l.machine.StreamRequestLedgerSplit(b.Context(), parent, child, l.applied, &scratch, func([]byte, []byte) error { return nil })
		if e != nil || image.Rows != 32 {
			b.Fatal(image.Rows, e)
		}
		b.SetBytes(int64(image.ResidentBytes))
	}
}

func TestRequestLedgerSplitSequencedIssuers(t *testing.T) {
	l, parent, child := splitLedgerFixture(t)
	child.Start = requestledger.LedgerHome{31: 1}
	for lane := byte(1); lane <= 4; lane++ {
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
		l.create(issuerPlannerHead(t, key))
	}
	var scratch RequestLedgerSplitScratch
	image, err := l.machine.StreamRequestLedgerSplit(t.Context(), parent, child, l.applied, &scratch, func([]byte, []byte) error { return nil })
	if err != nil || image.Rows != 16 {
		t.Fatal(image.Rows, err)
	}
	snap, err := l.machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err = snap.Close(); err != nil {
		t.Fatal(err)
	}
}

func newLedgerSplitStage(t testing.TB) *durable.Table {
	t.Helper()
	file, err := os.Create(filepath.Join(t.TempDir(), "copy.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { file.Close() })
	table, err := durable.Create(file, durable.Options{OpaqueValues: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { table.Close() })
	return table
}

func TestRequestLedgerSplitCatchUp(t *testing.T) {
	l, parent, child := splitLedgerFixture(t)
	child.Start = requestledger.LedgerHome{31: 1}
	var scratch RequestLedgerSplitScratch
	planning := l.create(openScanPlanningHead(t, openScanKey(1)))
	stage := newLedgerSplitStage(t)
	var stale []byte
	image, err := l.machine.StreamRequestLedgerSplit(t.Context(), parent, child, l.applied, &scratch, func(k, v []byte) error {
		if k[0] == requestledger.PlanningExpiryStoragePrefix {
			stale = bytes.Clone(k)
		}
		_, err := stage.Put(k, v)
		return err
	})
	if err != nil || len(stale) == 0 || image.Rows != 3 {
		t.Fatal(image.Rows, err)
	}
	expiry, err := requestledger.NewPlanningExpiryRequest(planning, l.applied+1)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := requestledger.AppendPlanningExpiryRequest(nil, expiry)
	home, _ := requestledger.Home(planning.Key)
	got := l.apply(requestledger.Command{
		Operation: requestledger.OperationExpirePlanning, ExpectedRevision: planning.Revision,
		Revision: planning.Revision + 1, KeyDigest: planning.KeyDigest, RequestDigest: planning.RequestDigest, PlanRoot: planning.PlanRoot,
		SubjectDigest: expiry.PlanBuildID, Home: home, Payload: raw,
	})
	if got.ResultCode != ResultApplied {
		t.Fatal(got)
	}
	l.create(openScanSealedHead(t, openScanKey(2)))
	expected, err := l.machine.StreamRequestLedgerSplit(t.Context(), parent, child, l.applied, &scratch, func([]byte, []byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if _, err = l.machine.CatchUpRequestLedgerSplit(t.Context(), image, l.applied, l.machine.system.Table, &scratch); !errors.Is(err, ErrWrongBinding) {
		t.Fatal("source cannot be its own stage", err)
	}
	before := stage.Generation()
	next, err := l.machine.CatchUpRequestLedgerSplit(t.Context(), image, l.applied, stage, &scratch)
	if err != nil || next != expected || next.Rows != 4 || stage.Generation()-before != 4 {
		t.Fatalf("rows=%d changes=%d err=%v", next.Rows, stage.Generation()-before, err)
	}
	if _, found, err := stage.AppendRaw(nil, stale); err != nil || found {
		t.Fatal("stale expiry remained", err)
	}
	before = stage.Generation()
	replay, err := l.machine.CatchUpRequestLedgerSplit(t.Context(), image, l.applied, stage, &scratch)
	if err != nil || replay != next || stage.Generation() != before {
		t.Fatal("retry rewrote unchanged stage", err)
	}
	if _, err = stage.Put(stale, []byte("partial")); err != nil {
		t.Fatal(err)
	}
	replay, err = l.machine.CatchUpRequestLedgerSplit(t.Context(), image, l.applied, stage, &scratch)
	if err != nil || replay != next {
		t.Fatal("partial retry", err)
	}
	if _, err = stage.Put([]byte("unrelated"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if _, err = l.machine.CatchUpRequestLedgerSplit(t.Context(), next, l.applied, stage, &scratch); !errors.Is(err, ErrWrongBinding) {
		t.Fatal("unrelated stage", err)
	}
}

func BenchmarkRequestLedgerSplitCatchUp(b *testing.B) {
	l, parent, child := splitLedgerFixture(b)
	child.Start = requestledger.LedgerHome{31: 1}
	for i := 1; i <= 16; i++ {
		l.create(openScanSealedHead(b, openScanKey(byte(i))))
	}
	stage := newLedgerSplitStage(b)
	var scratch RequestLedgerSplitScratch
	image, err := l.machine.StreamRequestLedgerSplit(b.Context(), parent, child, l.applied, &scratch, func(k, v []byte) error { _, err := stage.Put(k, v); return err })
	if err != nil {
		b.Fatal(err)
	}
	if _, e := l.machine.CatchUpRequestLedgerSplit(b.Context(), image, l.applied, stage, &scratch); e != nil {
		b.Fatal(e)
	}
	b.ReportAllocs()
	for b.Loop() {
		next, e := l.machine.CatchUpRequestLedgerSplit(b.Context(), image, l.applied, stage, &scratch)
		if e != nil || image != next {
			b.Fatal(e)
		}
	}
}
