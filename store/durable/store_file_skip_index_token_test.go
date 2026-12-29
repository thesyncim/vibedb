package durable

import (
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

func TestDataSkippingVSK1TokenAndLike(t *testing.T) {
	const (
		numLeaves   = 1000
		rowsPerLeaf = 32
		targetLeaf  = 742
	)
	var sc storeio.VSK1TokenScratch
	b, err := storeio.NewVSK1Builder(storeio.VSK1Config{NumCols: 2})
	if err != nil {
		t.Fatal(err)
	}
	for l := range numLeaves {
		vals := make([][]byte, rowsPerLeaf)
		for r := range rowsPerLeaf {
			if l == targetLeaf && r == 11 {
				vals[r] = []byte("svc=gateway level=ERROR msg=err_504_timeout trace=req-9f8e7d6c")
			} else {
				vals[r] = []byte(fmt.Sprintf("svc=worker level=INFO msg=job_ok seq=%d_%d", l, r))
			}
		}
		if err := b.AddLeaf(storeio.VSK1LeafInput{
			RowCount: rowsPerLeaf,
			Cols:     []storeio.VSK1ColInput{{IsString: true}, {IsString: true}},
		}); err != nil {
			t.Fatal(err)
		}
		if err := b.AddLeafTokens(l, 0, vals, &sc); err != nil {
			t.Fatal(err)
		}
		if err := b.AddLeafTrigrams(l, 1, vals, &sc); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := b.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	view, err := storeio.OpenVSK1ZeroCopy(raw)
	if err != nil {
		t.Fatal(err)
	}

	var filter DataSkippingFilter
	colPaths := []string{"/tok", "/msg"}
	preds := []DataSkippingPredicate{
		{Path: "/tok", Op: DataSkippingTokenContains, Pattern: "err_504_timeout gateway"},
		{Path: "/msg", Op: DataSkippingILike, Pattern: "%ERR_504_TIMEOUT%"},
	}
	if !compileVSK1FilterForTest(&filter, view, colPaths, preds) {
		t.Fatal("expected compileVSK1FilterForTest to enable")
	}
	if filter.TextConstraintCount() != 2 {
		t.Fatalf("TextConstraintCount = %d, want 2", filter.TextConstraintCount())
	}

	kept := 0
	for l := range numLeaves {
		ok, err := filter.MayContainLeaf(l, nil)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			kept++
		}
	}
	if ok, _ := filter.MayContainLeaf(targetLeaf, nil); !ok {
		t.Fatalf("FALSE NEGATIVE on targetLeaf=%d", targetLeaf)
	}
	skipRate := float64(numLeaves-kept) / float64(numLeaves) * 100
	t.Logf("DataSkippingFilter+VSK1 skip rate: %.2f%% (%d/%d kept)", skipRate, kept, numLeaves)
	if skipRate < 99.0 {
		t.Fatalf("expected >99%% skip rate, got %.2f%%", skipRate)
	}

	// Warm zero-alloc compile & probe.
	if allocs := alloctest.PerRun(50, func() {
		_ = compileVSK1FilterForTest(&filter, view, colPaths, preds)
		_, _ = filter.MayContainLeaf(0, nil)
		_, _ = filter.MayContainLeaf(targetLeaf, nil)
	}); allocs != 0 {
		t.Fatalf("warm DataSkippingFilter+VSK1 allocs = %v, want 0", allocs)
	}
}

func compileVSK1FilterForTest(
	f *DataSkippingFilter,
	view *storeio.VSK1View,
	colPaths []string,
	predicates []DataSkippingPredicate,
) bool {
	if f == nil {
		return false
	}
	for i := 0; i < f.count; i++ {
		f.constraints[i].hasLower = false
		f.constraints[i].hasUpper = false
	}
	f.count = 0
	for i := 0; i < f.textCount; i++ {
		f.textConstraints[i].pattern = nil
		f.textConstraints[i].tokens = nil
	}
	f.textCount = 0
	f.tokenBuf = f.tokenBuf[:0]
	f.summaryCount = 0
	f.skippedRows = 0
	f.skippedStripes = 0
	f.alwaysFalse = false
	f.vsk1 = view
	f.vsk1LeafID = -1
	f.vsk1HasColMap = false

	for _, predicate := range predicates {
		if predicate.Op < DataSkippingLike || predicate.Op > DataSkippingTokenContains {
			continue
		}
		ordinal := slices.Index(colPaths, predicate.Path)
		if ordinal < 0 || ordinal > int(^uint8(0)) {
			continue
		}
		f.appendTextConstraint(uint8(ordinal), predicate)
	}
	return f.textCount > 0 && view != nil
}

func TestDataSkippingZeroOLTPPenaltyAndSnapshotAttach(t *testing.T) {
	// 1. Table without SkipIndexes returns immediately with 0 allocs.
	fNoSkip, err := os.CreateTemp(t.TempDir(), "durable-noskip-*")
	if err != nil {
		t.Fatal(err)
	}
	defer fNoSkip.Close()
	src := &store.Table{}
	if _, err := src.Put([]byte("k1"), []byte(`{"id":1,"msg":"hello world"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := CreateFromPrimary(src, fNoSkip, Options{Durability: DurabilityAsyncVisible}); err != nil {
		t.Fatal(err)
	}
	cNoSkip, err := Open(fNoSkip, Options{Durability: DurabilityAsyncVisible})
	if err != nil {
		t.Fatal(err)
	}
	defer cNoSkip.Close()
	sNoSkip, err := cNoSkip.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer sNoSkip.Close()

	var f DataSkippingFilter
	preds := []DataSkippingPredicate{{Path: "/msg", Op: DataSkippingLike, Pattern: "%hello%"}}
	if allocs := alloctest.PerRun(50, func() {
		ok, err := sNoSkip.CompileDataSkippingFilter(&f, preds)
		if err != nil || ok {
			t.Fatalf("expected false,nil for table without SkipIndexes; got %v,%v", ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("no-skip table CompileDataSkippingFilter allocs = %v, want 0", allocs)
	}

	// 2. Table with SkipIndexes compiles LIKE / ILIKE / TokenContains and attaches VSK1.
	fSkip, err := os.CreateTemp(t.TempDir(), "durable-skip-*")
	if err != nil {
		t.Fatal(err)
	}
	defer fSkip.Close()
	if _, err := CreateFromPrimary(src, fSkip, Options{
		SkipIndexes: []string{"/msg", "/score"},
		Durability:  DurabilityAsyncVisible,
	}); err != nil {
		t.Fatal(err)
	}
	cSkip, err := Open(fSkip, Options{Durability: DurabilityAsyncVisible})
	if err != nil {
		t.Fatal(err)
	}
	defer cSkip.Close()
	sSkip, err := cSkip.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer sSkip.Close()

	// Without VSK1 attached, LIKE-only compile returns false (zero leafSkipper overhead)
	// while recording the text constraint for AttachVSK1.
	ok, err := sSkip.CompileDataSkippingFilter(&f, preds)
	if err != nil || ok {
		t.Fatalf("LIKE-only without VSK1 = %v, %v; want false, nil", ok, err)
	}
	if f.TextConstraintCount() != 1 {
		t.Fatalf("TextConstraintCount = %d, want 1", f.TextConstraintCount())
	}

	// Build matching VSK1 for col 0 (/msg -> trigram filter).
	var sc storeio.VSK1TokenScratch
	b, err := storeio.NewVSK1Builder(storeio.VSK1Config{NumCols: 1})
	if err != nil {
		t.Fatal(err)
	}
	_ = b.AddLeaf(storeio.VSK1LeafInput{RowCount: 1, Cols: []storeio.VSK1ColInput{{IsString: true}}})
	if err := b.AddLeafTrigrams(0, 0, [][]byte{[]byte("hello world")}, &sc); err != nil {
		t.Fatal(err)
	}
	rawVSK1, err := b.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	view, err := storeio.OpenVSK1ZeroCopy(rawVSK1)
	if err != nil {
		t.Fatal(err)
	}

	if !f.AttachVSK1(view, 0) {
		t.Fatal("expected AttachVSK1 to activate sentinel")
	}
	if keep, err := f.MayContainLeaf(0, nil); err != nil || !keep {
		t.Fatalf("expected matching leaf kept: %v, %v", keep, err)
	}
	// Recompile with non-matching pattern via JSON Value.
	patIdx, err := vibejson.BuildIndex([]byte(`"%absent_needle%"`), make([]vibejson.IndexEntry, 1))
	if err != nil {
		t.Fatal(err)
	}
	_, err = sSkip.CompileDataSkippingFilter(&f, []DataSkippingPredicate{
		{Path: "/msg", Op: DataSkippingLike, Value: patIdx},
	})
	if err != nil {
		t.Fatal(err)
	}
	f.AttachVSK1(view, 0)
	if keep, err := f.MayContainLeaf(0, nil); err != nil || keep {
		t.Fatalf("expected non-matching leaf skipped: %v, %v", keep, err)
	}
	// Unknown op fails closed.
	if ok, err := sSkip.CompileDataSkippingFilter(&f, []DataSkippingPredicate{
		{Path: "/msg", Op: DataSkippingOp(255), Pattern: "%hello%"},
	}); err != nil || ok {
		t.Fatalf("unknown op = %v, %v; want false, nil", ok, err)
	}
}
