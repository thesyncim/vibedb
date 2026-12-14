package lexstats

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/internal/tin"
)

// referenceTinIDF matches internal/tin/query.go:idf bit-for-bit.
func referenceTinIDF(nDocs, df uint64) float64 {
	return math.Log1p((float64(nDocs-df) + 0.5) / (float64(df) + 0.5))
}

// referenceTinBM25One matches internal/tin/bm25.go:bm25One bit-for-bit.
func referenceTinBM25One(idf, avg, boost, f, dl, k1, b float64) float64 {
	norm := (1 - b) + float64(b*(dl/avg))
	den := f + float64(k1*norm)
	return boost * idf * f * (k1 + 1) / den
}

func TestBM25AndIDFExactTinParity(t *testing.T) {
	// Verify IDF matches internal/tin bit-for-bit across range and boundaries.
	cases := [][2]uint64{
		{1, 1},
		{1, 10},
		{5, 10},
		{10, 10},
		{3, 1000},
		{1, 1_000_000},
		{500_000, 1_000_000},
		{1, math.MaxUint64},
		{math.MaxUint64, math.MaxUint64},
	}
	for _, tc := range cases {
		df, n := tc[0], tc[1]
		got := IDF(df, n)
		want := referenceTinIDF(n, df)
		if math.Float64bits(got) != math.Float64bits(want) {
			t.Fatalf("IDF(%d, %d) = %.17g (0x%x), want %.17g (0x%x)",
				df, n, got, math.Float64bits(got), want, math.Float64bits(want))
		}
		if got <= 0 || math.IsNaN(got) || math.IsInf(got, 0) {
			t.Fatalf("IDF(%d, %d) = %v, want finite > 0", df, n, got)
		}
		// Verify agreement with math.Log(1 + (N-df+0.5)/(df+0.5)) within 1e-12.
		alt := math.Log(1 + (float64(n-df)+0.5)/(float64(df)+0.5))
		if math.Abs(got-alt) > 1e-12 {
			t.Fatalf("IDF(%d, %d) = %v diverges from math.Log(1+...) = %v", df, n, got, alt)
		}
	}

	// Strictly decreasing in df.
	for df := uint64(1); df < 100; df++ {
		if IDF(df+1, 100) >= IDF(df, 100) {
			t.Fatalf("IDF not strictly decreasing at df=%d", df)
		}
	}

	// Guard against 0 and uint64 underflow (df > n).
	for _, bad := range [][2]uint64{{0, 0}, {0, 10}, {1, 0}, {11, 10}, {math.MaxUint64, 1}} {
		if got := IDF(bad[0], bad[1]); got != 0 {
			t.Fatalf("IDF(%d, %d) = %v, want 0", bad[0], bad[1], got)
		}
		if got := RSJIDF(bad[0], bad[1]); got != 0 {
			t.Fatalf("RSJIDF(%d, %d) = %v, want 0", bad[0], bad[1], got)
		}
	}

	// Classic RSJ IDF properties: positive when df < N/2, negative when df > N/2.
	if rsjRare := RSJIDF(1, 100); rsjRare <= 0 {
		t.Fatalf("RSJIDF(1, 100) = %v, want > 0", rsjRare)
	}
	if rsjCommon := RSJIDF(80, 100); rsjCommon >= 0 {
		t.Fatalf("RSJIDF(80, 100) = %v, want < 0", rsjCommon)
	}

	// Exact bit-for-bit BM25 parity against internal/tin.bm25One.
	idfVal := IDF(7, 500)
	avg := AvgDocLenFrom(12345, 500)
	tfs := []uint32{0, 1, 2, 5, 17, 100}
	dls := []uint32{0, 1, 12, 25, 80, 500}
	for _, tf := range tfs {
		for _, dl := range dls {
			got := BM25(tf, dl, idfVal, avg, DefaultBM25K1, DefaultBM25B)
			if tf == 0 {
				if got != 0 {
					t.Fatalf("BM25(tf=0) = %v, want 0", got)
				}
				continue
			}
			want := referenceTinBM25One(idfVal, avg, 1.0, float64(tf), float64(dl), DefaultBM25K1, DefaultBM25B)
			if math.Float64bits(got) != math.Float64bits(want) {
				t.Fatalf("BM25(tf=%d, dl=%d) = %.17g, want %.17g", tf, dl, got, want)
			}

			gotBoosted := BM25Boosted(tf, dl, idfVal, avg, 2.5, DefaultBM25K1, DefaultBM25B)
			wantBoosted := referenceTinBM25One(idfVal, avg, 2.5, float64(tf), float64(dl), DefaultBM25K1, DefaultBM25B)
			if math.Float64bits(gotBoosted) != math.Float64bits(wantBoosted) {
				t.Fatalf("BM25Boosted(tf=%d, dl=%d) = %.17g, want %.17g", tf, dl, gotBoosted, wantBoosted)
			}

			gotPlus := BM25Plus(tf, dl, idfVal, avg, DefaultBM25K1, DefaultBM25B, DefaultBM25PlusDelta)
			if gotPlus <= got {
				t.Fatalf("BM25Plus(%d,%d) = %v should exceed BM25 %v", tf, dl, gotPlus, got)
			}
		}
	}

	// k1 == 0 identity: BM25 == idf for any tf > 0.
	if got := BM25(3, 50, idfVal, avg, 0, DefaultBM25B); math.Abs(got-idfVal) > 1e-12 {
		t.Fatalf("BM25(k1=0) = %v, want %v", got, idfVal)
	}
	// b == 1 with dl == 0 -> norm == 0, den == tf > 0.
	if got := BM25(2, 0, idfVal, avg, DefaultBM25K1, 1.0); math.Abs(got-idfVal*(DefaultBM25K1+1)) > 1e-12 {
		t.Fatalf("BM25(b=1,dl=0) = %v, want %v", got, idfVal*(DefaultBM25K1+1))
	}

	// Batch bit-for-bit parity (both pre-allocated dst reuse and nil dst growth).
	batchTFs := []uint32{0, 1, 3, 7, 15, 2}
	batchDLs := []uint32{10, 20, 30, 40, 50, 0}
	dst := make([]float64, 6)
	gotBatch := BM25Batch(batchTFs, batchDLs, idfVal, avg, DefaultBM25K1, DefaultBM25B, dst)
	gotBatchNil := BM25Batch(batchTFs, batchDLs, idfVal, avg, DefaultBM25K1, DefaultBM25B, nil)
	gotPlusBatch := BM25PlusBatch(batchTFs, batchDLs, idfVal, avg, DefaultBM25K1, DefaultBM25B, DefaultBM25PlusDelta, nil)
	for i := range batchTFs {
		want := BM25(batchTFs[i], batchDLs[i], idfVal, avg, DefaultBM25K1, DefaultBM25B)
		if math.Float64bits(gotBatch[i]) != math.Float64bits(want) || math.Float64bits(gotBatchNil[i]) != math.Float64bits(want) {
			t.Fatalf("BM25Batch[%d] mismatch: got=%v nil=%v want=%v", i, gotBatch[i], gotBatchNil[i], want)
		}
		wantPlus := BM25Plus(batchTFs[i], batchDLs[i], idfVal, avg, DefaultBM25K1, DefaultBM25B, DefaultBM25PlusDelta)
		if math.Float64bits(gotPlusBatch[i]) != math.Float64bits(wantPlus) {
			t.Fatalf("BM25PlusBatch[%d] mismatch: got=%v want=%v", i, gotPlusBatch[i], wantPlus)
		}
	}

	// Mismatched slice lengths & empty slices.
	if short := BM25Batch([]uint32{1, 2, 3}, []uint32{10}, idfVal, avg, DefaultBM25K1, DefaultBM25B, nil); len(short) != 1 {
		t.Fatalf("BM25Batch mismatched len = %d, want 1", len(short))
	}
	if empty := BM25Batch(nil, nil, idfVal, avg, DefaultBM25K1, DefaultBM25B, dst); len(empty) != 0 {
		t.Fatalf("BM25Batch empty len = %d, want 0", len(empty))
	}
	if emptyP := BM25PlusBatch([]uint32{1, 2}, []uint32{10}, idfVal, avg, DefaultBM25K1, DefaultBM25B, 1.0, nil); len(emptyP) != 1 {
		t.Fatalf("BM25PlusBatch mismatched len = %d, want 1", len(emptyP))
	}
	if emptyP0 := BM25PlusBatch(nil, nil, idfVal, avg, DefaultBM25K1, DefaultBM25B, 1.0, dst); len(emptyP0) != 0 {
		t.Fatalf("BM25PlusBatch empty len = %d, want 0", len(emptyP0))
	}

	// Invalid / non-finite parameters fail safe to 0 (never NaN/Inf).
	badParams := [][4]float64{
		{idfVal, 0, 1.2, 0.75},
		{idfVal, -1, 1.2, 0.75},
		{idfVal, math.NaN(), 1.2, 0.75},
		{idfVal, math.Inf(1), 1.2, 0.75},
		{math.NaN(), avg, 1.2, 0.75},
		{math.Inf(1), avg, 1.2, 0.75},
		{idfVal, avg, -0.1, 0.75},
		{idfVal, avg, math.NaN(), 0.75},
		{idfVal, avg, 1.2, -0.1},
		{idfVal, avg, 1.2, 1.1},
		{idfVal, avg, 1.2, math.NaN()},
	}
	for _, p := range badParams {
		if v := BM25(2, 10, p[0], p[1], p[2], p[3]); v != 0 {
			t.Fatalf("BM25 invalid params %v = %v, want 0", p, v)
		}
		if v := BM25Boosted(2, 10, p[0], p[1], 1.0, p[2], p[3]); v != 0 {
			t.Fatalf("BM25Boosted invalid params %v = %v, want 0", p, v)
		}
		if v := BM25Plus(2, 10, p[0], p[1], p[2], p[3], 1.0); v != 0 {
			t.Fatalf("BM25Plus invalid params %v = %v, want 0", p, v)
		}
		out := BM25Batch([]uint32{2}, []uint32{10}, p[0], p[1], p[2], p[3], nil)
		if out[0] != 0 {
			t.Fatalf("BM25Batch invalid params %v = %v, want 0", p, out[0])
		}
		outP := BM25PlusBatch([]uint32{2}, []uint32{10}, p[0], p[1], p[2], p[3], 1.0, nil)
		if outP[0] != 0 {
			t.Fatalf("BM25PlusBatch invalid params %v = %v, want 0", p, outP[0])
		}
	}
	if BM25Boosted(2, 10, idfVal, avg, 0, 1.2, 0.75) != 0 ||
		BM25Boosted(2, 10, idfVal, avg, -1, 1.2, 0.75) != 0 ||
		BM25Boosted(2, 10, idfVal, avg, math.NaN(), 1.2, 0.75) != 0 {
		t.Fatal("BM25Boosted should return 0 for invalid boost")
	}
	if BM25Plus(2, 10, idfVal, avg, 1.2, 0.75, -0.5) != 0 ||
		BM25Plus(2, 10, idfVal, avg, 1.2, 0.75, math.Inf(1)) != 0 {
		t.Fatal("BM25Plus should return 0 for invalid delta")
	}
	// AvgDocLenFrom returns +0.0 (not -0.0) when empty.
	if math.Float64bits(AvgDocLenFrom(0, 0)) != 0 || math.Float64bits(AvgDocLenFrom(0, 10)) != 0 {
		t.Fatal("AvgDocLenFrom zero should return +0.0")
	}
}

func TestBuilderModesRoundTripAndDeterminism(t *testing.T) {
	dir := t.TempDir()

	// 1. Empty corpus (0 docs, 0 tokens, 0 terms).
	bEmpty, err := NewBuilder(BuilderConfig{BaseGen: 1})
	if err != nil {
		t.Fatalf("NewBuilder empty: %v", err)
	}
	emptyRaw, emptySum, err := bEmpty.BuildBytes()
	if err != nil {
		t.Fatalf("BuildBytes empty: %v", err)
	}
	if uint64(len(emptyRaw)) != SectionAlign || emptySum.SizeBytes != int64(SectionAlign) {
		t.Fatalf("empty size = %d, want %d", len(emptyRaw), SectionAlign)
	}
	if emptySum.DocCount != 0 || emptySum.AvgDocLen != 0 || emptySum.VocabSize != 0 || emptySum.HasTermDict || emptySum.DenseTermIDs {
		t.Fatalf("unexpected empty summary: %+v", emptySum)
	}
	sfEmpty, err := OpenBytes(emptyRaw, WithExpectedBaseGen(1))
	if err != nil {
		t.Fatalf("OpenBytes empty: %v", err)
	}
	if sfEmpty.LiveDocCount() != 0 || sfEmpty.AvgDocLen() != 0 || sfEmpty.DF(0) != 0 || sfEmpty.IDF(0) != 0 ||
		sfEmpty.BM25Score(1, 10, 0, DefaultBM25K1, DefaultBM25B) != 0 || sfEmpty.DFByTerm("alpha") != 0 {
		t.Fatal("empty StatsFile returned non-zero stats")
	}
	_ = sfEmpty.Close()

	// 2. Live docs with 0 total tokens (valid empty documents).
	bZeroTok, err := NewBuilder(BuilderConfig{BaseGen: 2, LiveDocCount: 5, LiveTotalDocLen: 0})
	if err != nil {
		t.Fatalf("NewBuilder zero tokens: %v", err)
	}
	sfZeroTok, err := bZeroTok.Build()
	if err != nil {
		t.Fatalf("Build zero tokens: %v", err)
	}
	if sfZeroTok.LiveDocCount() != 5 || sfZeroTok.LiveTotalDocLen() != 0 || sfZeroTok.AvgDocLen() != 0 {
		t.Fatalf("zero-token stats mismatch: N=%d DL=%d avg=%v",
			sfZeroTok.LiveDocCount(), sfZeroTok.LiveTotalDocLen(), sfZeroTok.AvgDocLen())
	}
	_ = sfZeroTok.Close()

	// 3. Mode 1: AddTerm (auto dense lexicographic IDs) — verify order-independent determinism.
	b1, _ := NewBuilder(BuilderConfig{BaseGen: 7, DeltaSeq: 3, LiveDocCount: 100, LiveTotalDocLen: 2500})
	_ = b1.AddTerm("gamma", 5)
	_ = b1.AddTerm("alpha", 50)
	_ = b1.AddTerm("beta", 20)
	raw1, sum1, err := b1.BuildBytes()
	if err != nil {
		t.Fatalf("b1.BuildBytes: %v", err)
	}

	b2, _ := NewBuilder(BuilderConfig{BaseGen: 7, DeltaSeq: 3, LiveDocCount: 100, LiveTotalDocLen: 2500})
	_ = b2.AddTerm("beta", 20)
	_ = b2.AddTerm("gamma", 5)
	_ = b2.AddTerm("alpha", 50)
	raw2, sum2, err := b2.BuildBytes()
	if err != nil {
		t.Fatalf("b2.BuildBytes: %v", err)
	}
	if !bytes.Equal(raw1, raw2) || sum1 != sum2 {
		t.Fatal("BuildBytes not deterministic across insertion orders")
	}

	p1 := filepath.Join(dir, "dense.vlxs")
	wSum, err := b1.WriteFile(p1)
	if err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if wSum != sum1 {
		t.Fatalf("WriteFile summary mismatch: got %+v want %+v", wSum, sum1)
	}
	// os.Link must NOT clobber existing immutable sidecar.
	if _, err := b1.WriteFile(p1); !errors.Is(err, os.ErrExist) {
		t.Fatalf("second WriteFile err = %v, want os.ErrExist", err)
	}

	sf1, err := Open(p1, WithExpectedBaseGen(7))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = sf1.Close() }()
	if !sf1.IsDenseTermIDs() || !sf1.HasTermDict() || sf1.VocabSize() != 3 || sf1.MaxDF() != 50 || sf1.DeltaSeq() != 3 {
		t.Fatalf("unexpected dense StatsFile metadata: dense=%v dict=%v V=%d maxDF=%d seq=%d",
			sf1.IsDenseTermIDs(), sf1.HasTermDict(), sf1.VocabSize(), sf1.MaxDF(), sf1.DeltaSeq())
	}
	for i, want := range []struct {
		term string
		df   uint64
	}{{"alpha", 50}, {"beta", 20}, {"gamma", 5}} {
		id, ok := sf1.LookupTermID(want.term)
		if !ok || id != uint32(i) {
			t.Fatalf("LookupTermID(%q) = (%d,%v), want (%d,true)", want.term, id, ok, i)
		}
		if got := sf1.DF(id); got != want.df {
			t.Fatalf("DF(%d) = %d, want %d", id, got, want.df)
		}
		if got := sf1.DFByTerm(want.term); got != want.df {
			t.Fatalf("DFByTerm(%q) = %d, want %d", want.term, got, want.df)
		}
	}
	if _, ok := sf1.LookupTermID("missing"); ok {
		t.Fatal("LookupTermID(missing) returned true")
	}

	// 4. Mode 2: AddTermID sparse numeric-only (including MaxUint32).
	bNum, _ := NewBuilder(BuilderConfig{BaseGen: 8, LiveDocCount: 50, LiveTotalDocLen: 500})
	_ = bNum.AddTermID(math.MaxUint32, 7)
	_ = bNum.AddTermID(10, 25)
	_ = bNum.AddTermID(0, 1)
	sfNum, err := bNum.Build()
	if err != nil {
		t.Fatalf("Build numeric-only: %v", err)
	}
	defer func() { _ = sfNum.Close() }()
	if sfNum.HasTermDict() || sfNum.IsDenseTermIDs() {
		t.Fatalf("numeric sparse flags wrong: dict=%v dense=%v", sfNum.HasTermDict(), sfNum.IsDenseTermIDs())
	}
	if sfNum.DF(0) != 1 || sfNum.DF(10) != 25 || sfNum.DF(math.MaxUint32) != 7 || sfNum.DF(5) != 0 {
		t.Fatalf("numeric sparse DF lookup mismatch")
	}
	if _, ok := sfNum.LookupTermID("alpha"); ok {
		t.Fatal("numeric-only StatsFile should not resolve string terms")
	}

	// 5. Mode 3: AddTermWithID explicit non-lexicographic IDs.
	bExp, _ := NewBuilder(BuilderConfig{BaseGen: 9, LiveDocCount: 40, LiveTotalDocLen: 800})
	_ = bExp.AddTermWithID(500, "alpha", 12)
	_ = bExp.AddTermWithID(3, "zeta", 4)
	_ = bExp.AddTermWithID(42, "middle", 9)
	sfExp, err := bExp.Build()
	if err != nil {
		t.Fatalf("Build explicit: %v", err)
	}
	defer func() { _ = sfExp.Close() }()
	if !sfExp.HasTermDict() || sfExp.IsDenseTermIDs() {
		t.Fatalf("explicit sparse flags wrong: dict=%v dense=%v", sfExp.HasTermDict(), sfExp.IsDenseTermIDs())
	}
	if id, ok := sfExp.LookupTermID("alpha"); !ok || id != 500 || sfExp.DF(500) != 12 || sfExp.DFByTerm("alpha") != 12 {
		t.Fatalf("explicit alpha lookup failed: id=%d ok=%v", id, ok)
	}
	if id, ok := sfExp.LookupTermID("zeta"); !ok || id != 3 || sfExp.DF(3) != 4 || sfExp.DFByTerm("zeta") != 4 {
		t.Fatalf("explicit zeta lookup failed: id=%d ok=%v", id, ok)
	}
	var seenOrder []string
	sfExp.ForEachTerm(func(tb []byte, termID uint32, df uint64) bool {
		seenOrder = append(seenOrder, fmt.Sprintf("%s:%d:%d", tb, termID, df))
		return true
	})
	wantOrder := []string{"alpha:500:12", "middle:42:9", "zeta:3:4"}
	if !slices.Equal(seenOrder, wantOrder) {
		t.Fatalf("ForEachTerm = %v, want %v", seenOrder, wantOrder)
	}
}

func TestBuilderValidationAndDurabilityErrors(t *testing.T) {
	// Invalid configs.
	if _, err := NewBuilder(BuilderConfig{LiveDocCount: 0, LiveTotalDocLen: 10}); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("zero docs with non-zero tokens err = %v, want ErrInvalidStats", err)
	}
	if _, err := NewBuilder(BuilderConfig{
		LiveDocCount: 5, BaseDocCount: 3, ShadowedBaseDocCount: 4, LiveDeltaDocCount: 6,
	}); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("shadowed > base err = %v, want ErrInvalidStats", err)
	}
	if _, err := NewBuilder(BuilderConfig{
		LiveDocCount: 99, BaseDocCount: 10, ShadowedBaseDocCount: 2, LiveDeltaDocCount: 1,
	}); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("provenance mismatch err = %v, want ErrInvalidStats", err)
	}

	// Nil builder checks.
	var nilB *Builder
	if err := nilB.AddTerm("a", 1); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil AddTerm err = %v", err)
	}
	if err := nilB.AddTermID(0, 1); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil AddTermID err = %v", err)
	}
	if err := nilB.AddTermWithID(0, "a", 1); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil AddTermWithID err = %v", err)
	}
	if _, _, err := nilB.BuildBytes(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil BuildBytes err = %v", err)
	}
	if _, err := nilB.WriteFile("x"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil WriteFile err = %v", err)
	}
	if nilB.VocabSize() != 0 {
		t.Fatal("nil VocabSize != 0")
	}

	b, _ := NewBuilder(BuilderConfig{LiveDocCount: 10, LiveTotalDocLen: 100})
	if err := b.AddTerm("", 1); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("empty term err = %v", err)
	}
	if err := b.AddTerm(string([]byte{0xff, 0xfe}), 1); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("invalid UTF-8 term err = %v", err)
	}
	if err := b.AddTerm("alpha", 0); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("zero df err = %v", err)
	}
	if err := b.AddTerm("alpha", 11); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("df > N err = %v, want ErrInvalidStats", err)
	}
	if err := b.AddTerm("alpha", 5); err != nil {
		t.Fatalf("valid AddTerm: %v", err)
	}
	if err := b.AddTerm("alpha", 5); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("duplicate term err = %v", err)
	}
	if err := b.AddTermID(0, 5); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("mixed mode AddTermID err = %v", err)
	}
	if err := b.AddTermWithID(0, "beta", 5); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("mixed mode AddTermWithID err = %v", err)
	}
	if _, err := b.WriteFile(""); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("empty WriteFile path err = %v", err)
	}

	// 32-bit platform limit check via encodeWithLimit.
	if _, _, err := b.encodeWithLimit(SectionAlign - 1); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("encodeWithLimit small limit err = %v, want ErrTooLarge", err)
	}

	// ErrDurabilityUnknown when parent dir fsync fails after os.Link.
	dir := t.TempDir()
	target := filepath.Join(dir, "durability.vlxs")
	origSyncDir := syncDirFunc
	syncDirFunc = func(string) error { return errors.New("injected dir fsync failure") }
	t.Cleanup(func() { syncDirFunc = origSyncDir })
	sum, err := b.WriteFile(target)
	if !errors.Is(err, ErrDurabilityUnknown) {
		t.Fatalf("WriteFile with dir sync failure err = %v, want ErrDurabilityUnknown", err)
	}
	if sum.DocCount != 10 || sum.VocabSize != 1 || sum.SHA256 == "" {
		t.Fatalf("WriteFile should return populated Summary on ErrDurabilityUnknown: %+v", sum)
	}
	syncDirFunc = origSyncDir

	// Verify published file is actually readable.
	sf, err := Open(target)
	if err != nil {
		t.Fatalf("Open published file: %v", err)
	}
	_ = sf.Close()

	// SweepOrphanTemps removes only regular files with TempPrefix.
	orphan := filepath.Join(dir, TempPrefix+"deadbeef")
	keep := filepath.Join(dir, "keep.vlxs")
	subDir := filepath.Join(dir, TempPrefix+"subdir")
	_ = os.WriteFile(orphan, []byte("orphan"), 0o600)
	_ = os.WriteFile(keep, []byte("keep"), 0o600)
	_ = os.Mkdir(subDir, 0o700)
	removed, err := SweepOrphanTemps(dir)
	if err != nil || removed != 1 {
		t.Fatalf("SweepOrphanTemps = (%d, %v), want (1, nil)", removed, err)
	}
	if _, err := os.Stat(orphan); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("orphan temp not removed")
	}
	if _, err := os.Stat(keep); err != nil {
		t.Fatal("keep file unexpectedly removed")
	}
	if _, err := os.Stat(subDir); err != nil {
		t.Fatal("subdir unexpectedly removed")
	}
	if _, err := SweepOrphanTemps(""); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("SweepOrphanTemps empty dir err = %v", err)
	}
}

func TestVLXSCorruptionMatrixAndLimits(t *testing.T) {
	b, _ := NewBuilder(BuilderConfig{BaseGen: 5, DeltaSeq: 2, LiveDocCount: 20, LiveTotalDocLen: 200})
	_ = b.AddTerm("alpha", 5)
	_ = b.AddTerm("beta", 12)
	_ = b.AddTerm("gamma", 3)
	validRaw, _, err := b.BuildBytes()
	if err != nil {
		t.Fatalf("BuildBytes: %v", err)
	}

	clone := func() []byte {
		cp := make([]byte, len(validRaw))
		copy(cp, validRaw)
		return cp
	}

	// Open empty path & expected BaseGen mismatch.
	if _, err := Open(""); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Open empty path = %v, want ErrInvalidConfig", err)
	}
	if _, err := OpenBytes(validRaw, WithExpectedBaseGen(999)); !errors.Is(err, ErrBaseGenMismatch) {
		t.Fatalf("WithExpectedBaseGen mismatch = %v, want ErrBaseGenMismatch", err)
	}

	// Header truncation and bad magic/version/checksum.
	if _, err := OpenBytes(validRaw[:10]); !errors.Is(err, ErrCorruptStats) {
		t.Fatalf("truncated header = %v", err)
	}
	if _, err := OpenBytes(validRaw[:len(validRaw)-1]); !errors.Is(err, ErrCorruptStats) {
		t.Fatalf("truncated body = %v", err)
	}
	badMagic := clone()
	badMagic[0] = 'X'
	if _, err := OpenBytes(badMagic); !errors.Is(err, ErrCorruptStats) || !errors.Is(err, ErrBadMagic) {
		t.Fatalf("bad magic = %v", err)
	}
	badVer := clone()
	binary.LittleEndian.PutUint32(badVer[8:12], 99)
	if _, err := OpenBytes(badVer); !errors.Is(err, ErrCorruptStats) || !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("bad version = %v", err)
	}

	// Bit-flip in FileSize (without re-signing) MUST fail as ErrChecksumMismatch, NOT bare ErrTooLarge.
	flipSize := clone()
	binary.LittleEndian.PutUint64(flipSize[80:88], math.MaxUint64)
	if _, err := DecodeHeader(flipSize[:HeaderSize]); !errors.Is(err, ErrCorruptStats) || !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("bit-flipped FileSize = %v, want ErrCorruptStats+ErrChecksumMismatch", err)
	}

	// Body checksum corruption.
	badBody := clone()
	badBody[SectionAlign] ^= 0x01
	if _, err := OpenBytes(badBody); !errors.Is(err, ErrCorruptStats) || !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("bad body hash = %v", err)
	}

	// 32-bit platform limit check via decodeHeaderWithLimit.
	if _, err := decodeHeaderWithLimit(validRaw[:HeaderSize], SectionAlign); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("decodeHeaderWithLimit = %v, want ErrTooLarge", err)
	}

	// Resigned structural corruptions.
	sec0Off := int(binary.LittleEndian.Uint64(validRaw[headerSectionsOff : headerSectionsOff+8]))
	sec1Off := int(binary.LittleEndian.Uint64(validRaw[headerSectionsOff+16 : headerSectionsOff+24]))

	cases := []struct {
		name   string
		mutate func([]byte)
		want   error
	}{
		{
			name: "unknown header flags",
			mutate: func(img []byte) {
				f := binary.LittleEndian.Uint32(img[12:16])
				binary.LittleEndian.PutUint32(img[12:16], f|0x80)
			},
			want: ErrCorruptStats,
		},
		{
			name: "non-zero Reserved0",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[120:128], 1)
			},
			want: ErrCorruptStats,
		},
		{
			name: "non-zero Reserved1",
			mutate: func(img []byte) {
				img[200] = 1
			},
			want: ErrCorruptStats,
		},
		{
			name: "non-zero header page padding",
			mutate: func(img []byte) {
				img[HeaderSize+10] = 0xAA
			},
			want: ErrCorruptStats,
		},
		{
			name: "non-zero trailing file padding",
			mutate: func(img []byte) {
				img[len(img)-1] = 0x55
			},
			want: ErrCorruptStats,
		},
		{
			name: "AvgDocLenBits negative zero mismatch",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[104:112], math.Float64bits(math.Copysign(0, -1)))
			},
			want: ErrCorruptStats,
		},
		{
			name: "MaxDF mismatch",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[112:120], 11)
			},
			want: ErrCorruptStats,
		},
		{
			name: "FlagDenseTermIDs cleared when dense",
			mutate: func(img []byte) {
				f := binary.LittleEndian.Uint32(img[12:16])
				binary.LittleEndian.PutUint32(img[12:16], f&^FlagDenseTermIDs)
			},
			want: ErrCorruptStats,
		},
		{
			name: "Section 0 non-zero record reserved field",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint32(img[sec0Off+32+4:sec0Off+32+8], 1)
			},
			want: ErrCorruptStats,
		},
		{
			name: "Section 0 record DF zero",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[sec0Off+32+8:sec0Off+32+16], 0)
			},
			want: ErrCorruptStats,
		},
		{
			name: "Section 0 unsorted TermIDs",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint32(img[sec0Off+32+16:sec0Off+32+20], 0)
			},
			want: ErrCorruptStats,
		},
		{
			name: "Section 1 duplicate EntryIdx",
			mutate: func(img []byte) {
				// Entry 1 points to EntryIdx 0 (same as Entry 0).
				binary.LittleEndian.PutUint32(img[sec1Off+32+16+12:sec1Off+32+16+16], 0)
				binary.LittleEndian.PutUint32(img[sec1Off+32+16+8:sec1Off+32+16+12], 0)
			},
			want: ErrCorruptStats,
		},
		{
			name: "Section 1 mismatched TermID",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint32(img[sec1Off+32+8:sec1Off+32+12], 99)
			},
			want: ErrCorruptStats,
		},
		{
			name: "Section 1 invalid UTF-8 in term blob",
			mutate: func(img []byte) {
				blobStart := sec1Off + 32 + 3*16
				img[blobStart] = 0xff
			},
			want: ErrCorruptStats,
		},
		{
			name: "Section 1 unsorted terms",
			mutate: func(img []byte) {
				// Overwrite "alpha" with "zzzzz" so entry 0 > entry 1 ("beta").
				blobStart := sec1Off + 32 + 3*16
				copy(img[blobStart:blobStart+5], "zzzzz")
			},
			want: ErrCorruptStats,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			img := clone()
			tc.mutate(img)
			resignVLXSImage(img)
			if _, err := OpenBytes(img); !errors.Is(err, tc.want) {
				t.Fatalf("OpenBytes(%s) = %v, want %v", tc.name, err, tc.want)
			}
		})
	}
}

func TestZeroDoubleCountAcrossStackedDeltasAndOverlay(t *testing.T) {
	// Base corpus: 5 docs (ord 0..4, extID 100..104).
	type doc struct {
		extID  uint64
		docLen uint32
		terms  map[string]uint32
	}
	baseDocs := []doc{
		{100, 10, map[string]uint32{"alpha": 2, "common": 1}},
		{101, 20, map[string]uint32{"beta": 3, "common": 1, "only1": 1}},
		{102, 30, map[string]uint32{"alpha": 1, "gamma": 2, "common": 1}},
		{103, 40, map[string]uint32{"delta": 4, "common": 1}},
		{104, 50, map[string]uint32{"epsilon": 5, "common": 1}},
	}
	extToBase := map[uint64]uint32{100: 0, 101: 1, 102: 2, 103: 3, 104: 4}
	baseDocLens := []uint32{10, 20, 30, 40, 50}
	baseStats := BaseCorpusStats{
		BaseGen:     11,
		DocCount:    5,
		TotalDocLen: 150,
		Terms: []BaseTermStats{
			{Term: "alpha", DF: 2},
			{Term: "beta", DF: 1},
			{Term: "common", DF: 5},
			{Term: "delta", DF: 1},
			{Term: "epsilon", DF: 1},
			{Term: "gamma", DF: 1},
			{Term: "only1", DF: 1},
		},
		DocLens: baseDocLens,
		ResolveExternalID: func(extID uint64) (uint32, bool) {
			ord, ok := extToBase[extID]
			return ord, ok
		},
		BaseDocTermsFn: func(baseOrd uint32, fn func(term string) bool) {
			for term := range baseDocs[baseOrd].terms {
				if !fn(term) {
					return
				}
			}
		},
	}

	// Delta 1:
	// - Updates base doc 1 (extID=101, len 20 -> 25, terms {zeta}) via ShadowBaseOrdinal(1) + AddDoc
	// - Tombstones base doc 2 (extID=102) via TombstoneExternalID ONLY (no ShadowBaseOrdinal)
	// - Inserts fresh doc extID=200 (len 15, terms {fresh_d1, alpha})
	d1, _ := delta.NewBuilder(11, 1, delta.BuilderConfig{MinOrdinal: 1000})
	_ = d1.ShadowBaseOrdinal(1)
	_ = d1.RecordShadowedTermDF("beta", 1)
	_ = d1.RecordShadowedTermDF("common", 1)
	_ = d1.RecordShadowedTermDF("only1", 1)
	_ = d1.AddDoc(delta.DeltaDocInput{
		ExternalID: 101,
		TokenCount: 25,
		Terms:      []delta.TermFreq{{Term: "zeta", TF: 2}},
	})
	_ = d1.TombstoneExternalID(102)
	_ = d1.AddDoc(delta.DeltaDocInput{
		ExternalID: 200,
		TokenCount: 15,
		Terms:      []delta.TermFreq{{Term: "fresh_d1", TF: 1}, {Term: "alpha", TF: 3}},
	})
	raw1, _, err := d1.BuildBytes()
	if err != nil {
		t.Fatalf("d1.BuildBytes: %v", err)
	}

	// Delta 2:
	// - Updates extID=101 AGAIN (shadows D1's doc 101 -> len 35, terms {eta})
	// - ALSO calls ShadowBaseOrdinal(2) for base doc 2 (overlapping with D1's TombstoneExternalID(102)!)
	//   -> must NEVER double-subtract base doc 2!
	// - Tombstones D1's fresh doc extID=200 (kills fresh_d1 completely!)
	d2, _ := delta.NewBuilder(11, 2, delta.BuilderConfig{MinOrdinal: 2000})
	_ = d2.AddDoc(delta.DeltaDocInput{
		ExternalID: 101,
		TokenCount: 35,
		Terms:      []delta.TermFreq{{Term: "eta", TF: 4}},
	})
	_ = d2.ShadowBaseOrdinal(2)
	_ = d2.TombstoneExternalID(200)
	raw2, _, err := d2.BuildBytes()
	if err != nil {
		t.Fatalf("d2.BuildBytes: %v", err)
	}

	// Delta 3:
	// - Tombstones extID=101 (kills D2's doc 101; base doc 1 ALREADY shadowed in D1 -> never double-counted!)
	// - Resurrects extID=102 with len 12, terms {resurrected}
	d3, _ := delta.NewBuilder(11, 3, delta.BuilderConfig{MinOrdinal: 3000})
	_ = d3.TombstoneExternalID(101)
	_ = d3.AddDoc(delta.DeltaDocInput{
		ExternalID: 102,
		TokenCount: 12,
		Terms:      []delta.TermFreq{{Term: "resurrected", TF: 2}},
	})
	raw3, _, err := d3.BuildBytes()
	if err != nil {
		t.Fatalf("d3.BuildBytes: %v", err)
	}

	stack, err := delta.OpenStackBytes([][]byte{raw1, raw2, raw3})
	if err != nil {
		t.Fatalf("OpenStackBytes: %v", err)
	}
	defer func() { _ = stack.Close() }()

	// Expected surviving corpus:
	// - Base doc 0 (len 10: alpha, common)
	// - Base doc 3 (len 40: delta, common)
	// - Base doc 4 (len 50: epsilon, common)
	// - Delta 3 doc extID=102 (len 12: resurrected)
	// Total N = 4, TotalDocLen = 112, AvgDocLen = 28.0, VocabSize = 5:
	//   alpha:1, common:3, delta:1, epsilon:1, resurrected:1
	// Dead terms (DF == 0): beta, gamma, only1, zeta, eta, fresh_d1.
	sf, err := BuildCombined(baseStats, stack)
	if err != nil {
		t.Fatalf("BuildCombined: %v", err)
	}
	defer func() { _ = sf.Close() }()

	baseSF, err := BuildCombined(baseStats, nil)
	if err != nil {
		t.Fatalf("BuildCombined base-only: %v", err)
	}
	defer func() { _ = baseSF.Close() }()

	ov, err := NewOverlay(baseSF, stack, OverlayOptions{
		DocLens:           baseDocLens,
		ResolveExternalID: baseStats.ResolveExternalID,
		BaseDocTermsFn:    baseStats.BaseDocTermsFn,
	})
	if err != nil {
		t.Fatalf("NewOverlay: %v", err)
	}
	defer func() { _ = ov.Close() }()

	mat, err := ov.Materialize()
	if err != nil {
		t.Fatalf("ov.Materialize: %v", err)
	}
	defer func() { _ = mat.Close() }()

	wantDF := map[string]uint64{
		"alpha": 1, "common": 3, "delta": 1, "epsilon": 1, "resurrected": 1,
		"beta": 0, "gamma": 0, "only1": 0, "zeta": 0, "eta": 0, "fresh_d1": 0,
	}

	for _, view := range []struct {
		name    string
		n       uint64
		totalDL uint64
		avg     float64
		vocab   uint64
		dfByT   func(string) uint64
		lookup  func(string) (uint32, bool)
		dfByID  func(uint32) uint64
	}{
		{"BuildCombined", sf.LiveDocCount(), sf.LiveTotalDocLen(), sf.AvgDocLen(), sf.VocabSize(), sf.DFByTerm, sf.LookupTermID, sf.DF},
		{"StatsOverlay", ov.LiveDocCount(), ov.LiveTotalDocLen(), ov.AvgDocLen(), ov.VocabSize(), ov.DFByTerm, ov.LookupTermID, ov.DF},
		{"MaterializedOverlay", mat.LiveDocCount(), mat.LiveTotalDocLen(), mat.AvgDocLen(), mat.VocabSize(), mat.DFByTerm, mat.LookupTermID, mat.DF},
	} {
		if view.n != 4 || view.totalDL != 112 || view.avg != 28.0 || view.vocab != 5 {
			t.Fatalf("%s totals mismatch: N=%d DL=%d avg=%v V=%d",
				view.name, view.n, view.totalDL, view.avg, view.vocab)
		}
		for term, expected := range wantDF {
			if got := view.dfByT(term); got != expected {
				t.Fatalf("%s DFByTerm(%q) = %d, want %d", view.name, term, got, expected)
			}
			id, ok := view.lookup(term)
			if expected == 0 {
				if ok {
					t.Fatalf("%s LookupTermID(%q) = (%d,true), want false for dead term", view.name, term, id)
				}
			} else {
				if !ok || view.dfByID(id) != expected {
					t.Fatalf("%s LookupTermID(%q) = (%d,%v) DF=%d, want %d", view.name, term, id, ok, view.dfByID(id), expected)
				}
			}
		}
	}

	// Verify dead base term ID also returns 0 through StatsOverlay.DF(baseID).
	only1BaseID, ok := baseSF.LookupTermID("only1")
	if !ok {
		t.Fatal("only1 missing from base")
	}
	if ov.DF(only1BaseID) != 0 || ov.IDF(only1BaseID) != 0 || ov.BM25Score(2, 10, only1BaseID, 1.2, 0.75) != 0 {
		t.Fatal("StatsOverlay failed to mask dead base termID to 0")
	}
	if ov.BaseDocCount() != 5 || ov.ShadowedBaseDocCount() != 2 || ov.LiveDeltaDocCount() != 1 || ov.DeltaSeq() != 3 {
		t.Fatalf("StatsOverlay provenance mismatch: base=%d shad=%d delta=%d seq=%d",
			ov.BaseDocCount(), ov.ShadowedBaseDocCount(), ov.LiveDeltaDocCount(), ov.DeltaSeq())
	}

	// Verify StatsOverlay.WriteFile round-trips cleanly.
	matPath := filepath.Join(t.TempDir(), "mat.vlxs")
	if _, err := ov.WriteFile(matPath); err != nil {
		t.Fatalf("ov.WriteFile: %v", err)
	}
	reopened, err := Open(matPath, WithExpectedBaseGen(11))
	if err != nil {
		t.Fatalf("Open materialized: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	if reopened.LiveDocCount() != 4 || reopened.LiveTotalDocLen() != 112 || reopened.VocabSize() != 5 {
		t.Fatal("reopened materialized StatsFile mismatch")
	}
}

func TestReconcileUnderflowAndErrorGuards(t *testing.T) {
	// 1. Shadowed base ordinal count exceeds BaseDocCount -> underflow.
	d1, _ := delta.NewBuilder(3, 1, delta.BuilderConfig{MinOrdinal: 100})
	_ = d1.ShadowBaseOrdinal(0)
	_ = d1.ShadowBaseOrdinal(1)
	_ = d1.ShadowBaseOrdinal(2)
	raw1, _, _ := d1.BuildBytes()
	st1, _ := delta.OpenStackBytes([][]byte{raw1})
	defer func() { _ = st1.Close() }()

	if _, err := Reconcile(BaseCorpusStats{
		BaseGen: 3, DocCount: 2, TotalDocLen: 20, DocLens: []uint32{10, 10},
	}, st1); !errors.Is(err, ErrInvalidStats) || !errors.Is(err, ErrCorruptStats) {
		t.Fatalf("shadowed > baseDocCount err = %v, want ErrInvalidStats+ErrCorruptStats", err)
	}

	// 2. Shadowed base doc length exceeds BaseTotalDocLen -> underflow.
	d2, _ := delta.NewBuilder(3, 1, delta.BuilderConfig{MinOrdinal: 100})
	_ = d2.ShadowBaseOrdinal(0)
	raw2, _, _ := d2.BuildBytes()
	st2, _ := delta.OpenStackBytes([][]byte{raw2})
	defer func() { _ = st2.Close() }()

	if _, err := Reconcile(BaseCorpusStats{
		BaseGen: 3, DocCount: 2, TotalDocLen: 5, DocLens: []uint32{10, 10},
	}, st2); !errors.Is(err, ErrInvalidStats) || !errors.Is(err, ErrCorruptStats) {
		t.Fatalf("shadowedDocLen > baseTotalDocLen err = %v, want ErrInvalidStats+ErrCorruptStats", err)
	}

	// 3. Missing DocLens/DocLenFn when baseTotalDocLen > 0.
	if _, err := Reconcile(BaseCorpusStats{
		BaseGen: 3, DocCount: 2, TotalDocLen: 20,
	}, st2); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("missing DocLens err = %v, want ErrInvalidStats", err)
	}

	// 4. Section 5 shadowed DF exceeds base DF -> underflow.
	d3, _ := delta.NewBuilder(3, 1, delta.BuilderConfig{MinOrdinal: 100})
	_ = d3.ShadowBaseOrdinal(0)
	_ = d3.ShadowBaseOrdinal(1)
	_ = d3.RecordShadowedTermDF("alpha", 2)
	raw3, _, _ := d3.BuildBytes()
	st3, _ := delta.OpenStackBytes([][]byte{raw3})
	defer func() { _ = st3.Close() }()

	if _, err := Reconcile(BaseCorpusStats{
		BaseGen: 3, DocCount: 2, TotalDocLen: 20,
		Terms:   []BaseTermStats{{Term: "alpha", DF: 1}},
		DocLens: []uint32{10, 10},
	}, st3); !errors.Is(err, ErrInvalidStats) || !errors.Is(err, ErrCorruptStats) {
		t.Fatalf("shadowedDF > baseDF err = %v, want ErrInvalidStats+ErrCorruptStats", err)
	}

	// 5. BaseGen mismatch and closed stack.
	if _, err := Reconcile(BaseCorpusStats{BaseGen: 99, DocCount: 2, TotalDocLen: 20}, st2); !errors.Is(err, ErrBaseGenMismatch) {
		t.Fatalf("BaseGen mismatch err = %v, want ErrBaseGenMismatch", err)
	}
	stClosed, _ := delta.OpenStackBytes([][]byte{raw2})
	_ = stClosed.Close()
	if _, err := Reconcile(BaseCorpusStats{BaseGen: 3, DocCount: 2, TotalDocLen: 20}, stClosed); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed stack err = %v, want ErrClosed", err)
	}

	// 6. NewOverlay error guards (nil base, closed base, numeric-only base without term dict).
	if _, err := NewOverlay(nil, st2, OverlayOptions{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("NewOverlay nil base err = %v", err)
	}
	bNum, _ := NewBuilder(BuilderConfig{BaseGen: 3, LiveDocCount: 5, LiveTotalDocLen: 50})
	_ = bNum.AddTermID(0, 2)
	sfNum, _ := bNum.Build()
	if _, err := NewOverlay(sfNum, st2, OverlayOptions{DocLens: []uint32{10, 10, 10, 10, 10}}); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("NewOverlay without term dict err = %v", err)
	}
	_ = sfNum.Close()
	if _, err := NewOverlay(sfNum, st2, OverlayOptions{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("NewOverlay closed base err = %v", err)
	}
}

func TestPreserveBaseTermIDsAndDocLenFn(t *testing.T) {
	d1, _ := delta.NewBuilder(10, 1, delta.BuilderConfig{MinOrdinal: 5000})
	_ = d1.ShadowBaseOrdinal(0)
	_ = d1.RecordShadowedTermDF("alpha", 1)
	_ = d1.AddDoc(delta.DeltaDocInput{
		ExternalID: 777,
		TokenCount: 25,
		Terms:      []delta.TermFreq{{Term: "brand_new", TF: 2}, {Term: "retired_term", TF: 1}},
	})
	raw, _, _ := d1.BuildBytes()
	st, _ := delta.OpenStackBytes([][]byte{raw})
	defer func() { _ = st.Close() }()

	docLenMap := map[uint32]uint32{0: 15, 1: 35}
	sf, err := BuildCombined(BaseCorpusStats{
		BaseGen:             10,
		DocCount:            2,
		TotalDocLen:         50,
		PreserveBaseTermIDs: true,
		Terms: []BaseTermStats{
			{TermID: 42, Term: "alpha", DF: 2},
			{TermID: 7, Term: "beta", DF: 1},
			// Retired DF==0 base terms MUST still reserve their TermIDs:
			// - retired_term resurrected by delta keeps its original ID 99
			// - dead_never_used reserves ID 100 so brand_new gets 101 (never recycles 100)
			{TermID: 99, Term: "retired_term", DF: 0},
			{TermID: 100, Term: "dead_never_used", DF: 0},
		},
		DocLenFn: func(baseOrd uint32) (uint32, bool) {
			dl, ok := docLenMap[baseOrd]
			return dl, ok
		},
	}, st)
	if err != nil {
		t.Fatalf("BuildCombined preserveIDs+docLenFn: %v", err)
	}
	defer func() { _ = sf.Close() }()

	if sf.LiveDocCount() != 2 || sf.LiveTotalDocLen() != 60 || sf.AvgDocLen() != 30.0 {
		t.Fatalf("totals mismatch: N=%d DL=%d avg=%v", sf.LiveDocCount(), sf.LiveTotalDocLen(), sf.AvgDocLen())
	}
	if id, ok := sf.LookupTermID("alpha"); !ok || id != 42 || sf.DF(42) != 1 {
		t.Fatalf("alpha preserved ID failed: id=%d ok=%v df=%d", id, ok, sf.DF(42))
	}
	if id, ok := sf.LookupTermID("beta"); !ok || id != 7 || sf.DF(7) != 1 {
		t.Fatalf("beta preserved ID failed: id=%d ok=%v df=%d", id, ok, sf.DF(7))
	}
	if id, ok := sf.LookupTermID("retired_term"); !ok || id != 99 || sf.DF(99) != 1 {
		t.Fatalf("resurrected retired_term did not retain ID 99: id=%d ok=%v df=%d", id, ok, sf.DF(99))
	}
	if id, ok := sf.LookupTermID("brand_new"); !ok || id != 101 || sf.DF(101) != 1 {
		t.Fatalf("brand_new should be assigned 101 (never recycling 100): id=%d ok=%v df=%d", id, ok, sf.DF(101))
	}
	if _, ok := sf.LookupTermID("dead_never_used"); ok || sf.DF(100) != 0 {
		t.Fatal("dead_never_used should remain absent with DF 0")
	}

	// Out-of-bounds base ordinal (>= BaseDocCount) must fail closed even when DocLenFn returns ok.
	dOOB, _ := delta.NewBuilder(10, 1, delta.BuilderConfig{MinOrdinal: 5000})
	_ = dOOB.ShadowBaseOrdinal(100) // >= DocCount (2)
	_ = dOOB.RecordShadowedTermDF("alpha", 1)
	rawOOB, _, _ := dOOB.BuildBytes()
	stOOB, _ := delta.OpenStackBytes([][]byte{rawOOB})
	defer func() { _ = stOOB.Close() }()

	if _, err := BuildCombined(BaseCorpusStats{
		BaseGen:     10,
		DocCount:    2,
		TotalDocLen: 50,
		Terms:       []BaseTermStats{{Term: "alpha", DF: 2}},
		DocLenFn:    func(uint32) (uint32, bool) { return 10, true },
	}, stOOB); !errors.Is(err, ErrInvalidStats) || !errors.Is(err, ErrCorruptStats) {
		t.Fatalf("DocLenFn with baseOrd >= BaseDocCount err = %v, want ErrInvalidStats+ErrCorruptStats", err)
	}

	// Duplicate base term with DF == 0 must be rejected.
	if _, err := Reconcile(BaseCorpusStats{
		BaseGen:     10,
		DocCount:    2,
		TotalDocLen: 50,
		Terms: []BaseTermStats{
			{Term: "dup_zero", DF: 0},
			{Term: "dup_zero", DF: 0},
		},
	}, nil); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("duplicate DF==0 base term err = %v, want ErrInvalidStats", err)
	}
}

// TestEquivalenceMultiDeltaVsCompactedGroundTruth verifies exact 0-diff DF,
// LiveDocCount, LiveTotalDocLen, AvgDocLen, VocabSize, and <= 1e-12 (bit-exact)
// BM25 / BM25+ parity across 12,000 randomized queries against a freshly
// ground-truth compacted single-segment corpus over Base + 3 stacked deltas.
func TestEquivalenceMultiDeltaVsCompactedGroundTruth(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x15c0ffee, 0x9e3779b97f4a7c15))
	dir := t.TempDir()

	const (
		numBaseDocs = 180
		numVocab    = 64
		numQueries  = 12000
	)
	vocab := make([]string, numVocab)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("tok_%03d", i)
	}

	type docRecord struct {
		extID  uint64
		docLen uint32
		terms  map[string]uint32
	}

	makeRandomDoc := func(extID uint64, allowEmpty bool) docRecord {
		terms := make(map[string]uint32)
		var dl uint32
		if allowEmpty && rng.IntN(15) == 0 {
			return docRecord{extID: extID, docLen: 0, terms: terms}
		}
		k := 1 + rng.IntN(10)
		for range k {
			term := vocab[rng.IntN(numVocab)]
			tf := uint32(1 + rng.IntN(6))
			terms[term] += tf
			dl += tf
		}
		return docRecord{extID: extID, docLen: dl, terms: terms}
	}

	// Build Base corpus.
	baseDocs := make([]docRecord, numBaseDocs)
	extToBaseOrd := make(map[uint64]uint32, numBaseDocs)
	liveCorpus := make(map[uint64]docRecord, numBaseDocs)
	baseDocLens := make([]uint32, numBaseDocs)
	baseDF := make(map[string]uint64)
	var baseTotalDL uint64

	for i := 0; i < numBaseDocs; i++ {
		extID := uint64(1000 + i)
		d := makeRandomDoc(extID, true)
		baseDocs[i] = d
		extToBaseOrd[extID] = uint32(i)
		liveCorpus[extID] = d
		baseDocLens[i] = d.docLen
		baseTotalDL += uint64(d.docLen)
		for term := range d.terms {
			baseDF[term]++
		}
	}

	baseTerms := make([]BaseTermStats, 0, len(baseDF))
	for term, df := range baseDF {
		baseTerms = append(baseTerms, BaseTermStats{Term: term, DF: df})
	}
	baseStats := BaseCorpusStats{
		BaseGen:     101,
		DocCount:    uint64(numBaseDocs),
		TotalDocLen: baseTotalDL,
		Terms:       baseTerms,
		DocLens:     baseDocLens,
		ResolveExternalID: func(extID uint64) (uint32, bool) {
			ord, ok := extToBaseOrd[extID]
			return ord, ok
		},
		BaseDocTermsFn: func(baseOrd uint32, fn func(term string) bool) {
			for term := range baseDocs[baseOrd].terms {
				if !fn(term) {
					return
				}
			}
		},
	}

	// Build 3 stacked deltas with rich mixes of:
	// - fresh inserts
	// - updates/shadows of base docs
	// - updates of earlier delta docs
	// - tombstones of base docs
	// - tombstones of earlier delta docs
	// - resurrections of tombstoned docs
	deltaPaths := make([]string, 3)
	shadowedBaseOrds := make(map[uint32]bool)
	tombstonedExtIDs := make(map[uint64]bool)
	deltaCreatedExtIDs := make([]uint64, 0, 128)
	nextFreshExtID := uint64(50000)

	for gen := 0; gen < 3; gen++ {
		db, err := delta.NewBuilder(101, uint64(gen+1), delta.BuilderConfig{
			SourceTag:  "prop-stream",
			MinOrdinal: uint32(100000 + gen*10000),
		})
		if err != nil {
			t.Fatalf("delta.NewBuilder[%d]: %v", gen, err)
		}
		usedExt := make(map[uint64]bool)

		addDocToDelta := func(extID uint64) {
			if usedExt[extID] {
				return
			}
			usedExt[extID] = true
			d := makeRandomDoc(extID, true)
			tfs := make([]delta.TermFreq, 0, len(d.terms))
			for term, tf := range d.terms {
				tfs = append(tfs, delta.TermFreq{Term: term, TF: tf})
			}
			if baseOrd, isBase := extToBaseOrd[extID]; isBase && !shadowedBaseOrds[baseOrd] {
				_ = db.ShadowBaseOrdinal(baseOrd)
				shadowedBaseOrds[baseOrd] = true
				for term := range baseDocs[baseOrd].terms {
					_ = db.RecordShadowedTermDF(term, 1)
				}
			}
			if err := db.AddDoc(delta.DeltaDocInput{
				ExternalID: extID,
				TokenCount: d.docLen,
				Terms:      tfs,
			}); err != nil {
				t.Fatalf("AddDoc gen=%d ext=%d: %v", gen, extID, err)
			}
			delete(tombstonedExtIDs, extID)
			liveCorpus[extID] = d
		}

		tombstoneInDelta := func(extID uint64) {
			if usedExt[extID] || tombstonedExtIDs[extID] {
				return
			}
			usedExt[extID] = true
			if err := db.TombstoneExternalID(extID); err != nil {
				t.Fatalf("TombstoneExternalID gen=%d ext=%d: %v", gen, extID, err)
			}
			tombstonedExtIDs[extID] = true
			if baseOrd, isBase := extToBaseOrd[extID]; isBase && !shadowedBaseOrds[baseOrd] {
				_ = db.ShadowBaseOrdinal(baseOrd)
				shadowedBaseOrds[baseOrd] = true
				for term := range baseDocs[baseOrd].terms {
					_ = db.RecordShadowedTermDF(term, 1)
				}
			}
			delete(liveCorpus, extID)
		}

		// 1. Fresh inserts.
		for range 25 {
			extID := nextFreshExtID
			nextFreshExtID++
			addDocToDelta(extID)
			deltaCreatedExtIDs = append(deltaCreatedExtIDs, extID)
		}
		// 2. Updates of base docs (including repeat updates of already-shadowed base docs in later deltas).
		for range 30 {
			extID := uint64(1000 + rng.IntN(numBaseDocs))
			addDocToDelta(extID)
		}
		// 3. Tombstones of base docs.
		for range 20 {
			extID := uint64(1000 + rng.IntN(numBaseDocs))
			tombstoneInDelta(extID)
		}
		// 4. Updates & tombstones of earlier delta docs.
		if len(deltaCreatedExtIDs) > 0 {
			for range 15 {
				extID := deltaCreatedExtIDs[rng.IntN(len(deltaCreatedExtIDs))]
				addDocToDelta(extID)
			}
			for range 12 {
				extID := deltaCreatedExtIDs[rng.IntN(len(deltaCreatedExtIDs))]
				tombstoneInDelta(extID)
			}
		}

		p := filepath.Join(dir, fmt.Sprintf("d%d.vdelta", gen+1))
		if _, err := db.WriteFile(p); err != nil {
			t.Fatalf("delta.WriteFile[%d]: %v", gen, err)
		}
		deltaPaths[gen] = p
	}

	stack, err := delta.OpenStack(deltaPaths, delta.WithExpectedBaseGen(101))
	if err != nil {
		t.Fatalf("delta.OpenStack: %v", err)
	}
	defer func() { _ = stack.Close() }()

	// Build ground-truth freshly compacted single-segment corpus from surviving docs.
	gtN := uint64(len(liveCorpus))
	var gtTotalDL uint64
	gtDF := make(map[string]uint64)
	survivingDocs := make([]docRecord, 0, len(liveCorpus))
	for _, d := range liveCorpus {
		survivingDocs = append(survivingDocs, d)
		gtTotalDL += uint64(d.docLen)
		for term := range d.terms {
			gtDF[term]++
		}
	}
	slices.SortFunc(survivingDocs, func(a, b docRecord) int {
		if a.extID < b.extID {
			return -1
		}
		if a.extID > b.extID {
			return 1
		}
		return 0
	})
	gtAvg := AvgDocLenFrom(gtTotalDL, gtN)
	gtVocab := uint64(len(gtDF))

	// Build ground-truth standalone StatsFile from compacted corpus.
	gtBuilder, err := NewBuilder(BuilderConfig{
		BaseGen:         101,
		LiveDocCount:    gtN,
		LiveTotalDocLen: gtTotalDL,
	})
	if err != nil {
		t.Fatalf("gtBuilder: %v", err)
	}
	for term, df := range gtDF {
		if err := gtBuilder.AddTerm(term, df); err != nil {
			t.Fatalf("gtBuilder.AddTerm: %v", err)
		}
	}
	gtFile, err := gtBuilder.Build()
	if err != nil {
		t.Fatalf("gtBuilder.Build: %v", err)
	}
	defer func() { _ = gtFile.Close() }()

	// View 1: Reconcile (direct BaseDocTermsFn) -> in-memory StatsFile.
	sfDirect, err := BuildCombined(baseStats, stack)
	if err != nil {
		t.Fatalf("BuildCombined direct: %v", err)
	}
	defer func() { _ = sfDirect.Close() }()

	// B1 check: 3 deltas shadow base documents, so BaseDocTermsFn == nil must fail closed.
	baseNoDocTerms := baseStats
	baseNoDocTerms.BaseDocTermsFn = nil
	if _, err := Reconcile(baseNoDocTerms, stack); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("multi-segment base shadow without BaseDocTermsFn err = %v, want ErrInvalidStats", err)
	}

	// View 2: Reconcile -> disk VLXS0001 -> mmap Open.
	bDisk, err := Reconcile(baseStats, stack)
	if err != nil {
		t.Fatalf("Reconcile disk: %v", err)
	}
	vlxsPath := filepath.Join(dir, "combined.vlxs")
	if _, err := bDisk.WriteFile(vlxsPath); err != nil {
		t.Fatalf("WriteFile combined.vlxs: %v", err)
	}
	sfMmap, err := Open(vlxsPath, WithExpectedBaseGen(101))
	if err != nil {
		t.Fatalf("Open combined.vlxs: %v", err)
	}
	defer func() { _ = sfMmap.Close() }()

	// View 3: StatsOverlay over mmap base StatsFile + DeltaStack, plus Materialized copy.
	basePath := filepath.Join(dir, "base.vlxs")
	bBase, err := Reconcile(baseStats, nil)
	if err != nil {
		t.Fatalf("Reconcile base-only: %v", err)
	}
	if _, err := bBase.WriteFile(basePath); err != nil {
		t.Fatalf("WriteFile base.vlxs: %v", err)
	}
	baseFile, err := Open(basePath, WithExpectedBaseGen(101))
	if err != nil {
		t.Fatalf("Open base.vlxs: %v", err)
	}
	defer func() { _ = baseFile.Close() }()

	overlay, err := NewOverlay(baseFile, stack, OverlayOptions{
		DocLens:           baseDocLens,
		ResolveExternalID: baseStats.ResolveExternalID,
		BaseDocTermsFn:    baseStats.BaseDocTermsFn,
	})
	if err != nil {
		t.Fatalf("NewOverlay: %v", err)
	}
	defer func() { _ = overlay.Close() }()

	matFile, err := overlay.Materialize()
	if err != nil {
		t.Fatalf("overlay.Materialize: %v", err)
	}
	defer func() { _ = matFile.Close() }()

	// 1. Exact 0-diff corpus globals and per-term DF across ALL terms + unknown probes.
	type statsView interface {
		LiveDocCount() uint64
		LiveTotalDocLen() uint64
		AvgDocLen() float64
		VocabSize() uint64
		LookupTermID(string) (uint32, bool)
		DF(uint32) uint64
		IDF(uint32) float64
		DFByTerm(string) uint64
		IDFByTerm(string) float64
		BM25Score(tf, docLen, termID uint32, k1, b float64) float64
		BM25PlusScore(tf, docLen, termID uint32, k1, b, deltaParam float64) float64
		BM25ScoreByTerm(tf, docLen uint32, term string, k1, b float64) float64
		BM25ScoreBatch(tfs, docLens []uint32, termID uint32, k1, b float64, dst []float64) []float64
	}

	views := []struct {
		name string
		v    statsView
	}{
		{"reconcile-direct", sfDirect},
		{"reconcile-sec5-mmap", sfMmap},
		{"overlay", overlay},
		{"overlay-materialized", matFile},
	}

	allProbeTerms := append(slices.Clone(vocab), "nonexistent_term_a", "nonexistent_term_b")
	for _, vw := range views {
		if vw.v.LiveDocCount() != gtN ||
			vw.v.LiveTotalDocLen() != gtTotalDL ||
			vw.v.VocabSize() != gtVocab ||
			math.Float64bits(vw.v.AvgDocLen()) != math.Float64bits(gtAvg) {
			t.Fatalf("%s global mismatch: got (N=%d DL=%d avg=%v V=%d) want (N=%d DL=%d avg=%v V=%d)",
				vw.name, vw.v.LiveDocCount(), vw.v.LiveTotalDocLen(), vw.v.AvgDocLen(), vw.v.VocabSize(),
				gtN, gtTotalDL, gtAvg, gtVocab)
		}
		for _, term := range allProbeTerms {
			wantDF := gtDF[term]
			gotDF := vw.v.DFByTerm(term)
			if gotDF != wantDF {
				t.Fatalf("%s DFByTerm(%q) = %d, want %d", vw.name, term, gotDF, wantDF)
			}
			wantIDF := gtFile.IDFByTerm(term)
			gotIDF := vw.v.IDFByTerm(term)
			if math.Abs(gotIDF-wantIDF) > 1e-12 || math.Float64bits(gotIDF) != math.Float64bits(wantIDF) {
				t.Fatalf("%s IDFByTerm(%q) = %.17g, want %.17g", vw.name, term, gotIDF, wantIDF)
			}
			id, ok := vw.v.LookupTermID(term)
			if wantDF == 0 {
				if ok {
					t.Fatalf("%s LookupTermID(%q) = (%d, true), want false", vw.name, term, id)
				}
			} else {
				if !ok || vw.v.DF(id) != wantDF || math.Float64bits(vw.v.IDF(id)) != math.Float64bits(wantIDF) {
					t.Fatalf("%s TermID(%q -> %d) mismatch", vw.name, term, id)
				}
			}
		}
	}

	// 2. 12,000 randomized BM25 / BM25+ / Batch queries across surviving docs & terms.
	k1Choices := []float64{0.0, 0.9, DefaultBM25K1, 1.5, 2.0}
	bChoices := []float64{0.0, 0.3, 0.5, DefaultBM25B, 1.0}
	batchTF := make([]uint32, 8)
	batchDL := make([]uint32, 8)
	batchDst := make([]float64, 8)

	for q := 0; q < numQueries; q++ {
		d := survivingDocs[rng.IntN(len(survivingDocs))]
		term := vocab[rng.IntN(numVocab)]
		tf := d.terms[term]
		if tf == 0 && rng.IntN(3) == 0 {
			tf = uint32(1 + rng.IntN(5)) // synthetic TF probe for any surviving doc/term
		}
		k1 := k1Choices[rng.IntN(len(k1Choices))]
		bVal := bChoices[rng.IntN(len(bChoices))]

		wantBM25 := gtFile.BM25ScoreByTerm(tf, d.docLen, term, k1, bVal)
		wantPlus := gtFile.BM25PlusScoreByTerm(tf, d.docLen, term, k1, bVal, DefaultBM25PlusDelta)

		for _, vw := range views {
			gotByTerm := vw.v.BM25ScoreByTerm(tf, d.docLen, term, k1, bVal)
			if math.Abs(gotByTerm-wantBM25) > 1e-12 || math.Float64bits(gotByTerm) != math.Float64bits(wantBM25) {
				t.Fatalf("q=%d %s BM25ScoreByTerm(%q) = %.17g, want %.17g", q, vw.name, term, gotByTerm, wantBM25)
			}
			if id, ok := vw.v.LookupTermID(term); ok {
				gotByID := vw.v.BM25Score(tf, d.docLen, id, k1, bVal)
				if math.Abs(gotByID-wantBM25) > 1e-12 || math.Float64bits(gotByID) != math.Float64bits(wantBM25) {
					t.Fatalf("q=%d %s BM25Score(id=%d) = %.17g, want %.17g", q, vw.name, id, gotByID, wantBM25)
				}
				gotPlus := vw.v.BM25PlusScore(tf, d.docLen, id, k1, bVal, DefaultBM25PlusDelta)
				if math.Abs(gotPlus-wantPlus) > 1e-12 || math.Float64bits(gotPlus) != math.Float64bits(wantPlus) {
					t.Fatalf("q=%d %s BM25PlusScore(id=%d) = %.17g, want %.17g", q, vw.name, id, gotPlus, wantPlus)
				}
				if q%100 == 0 {
					for bi := range batchTF {
						bd := survivingDocs[rng.IntN(len(survivingDocs))]
						batchTF[bi] = bd.terms[term]
						batchDL[bi] = bd.docLen
					}
					gotB := vw.v.BM25ScoreBatch(batchTF, batchDL, id, k1, bVal, batchDst)
					for bi := range batchTF {
						wantB := gtFile.BM25ScoreByTerm(batchTF[bi], batchDL[bi], term, k1, bVal)
						if math.Abs(gotB[bi]-wantB) > 1e-12 || math.Float64bits(gotB[bi]) != math.Float64bits(wantB) {
							t.Fatalf("q=%d %s batch[%d] = %.17g, want %.17g", q, vw.name, bi, gotB[bi], wantB)
						}
					}
				}
			}
		}
	}
}

func TestConcurrentReadersAndIdempotentClose(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "concurrent.vlxs")

	b, _ := NewBuilder(BuilderConfig{BaseGen: 33, LiveDocCount: 500, LiveTotalDocLen: 15000})
	for i := 0; i < 64; i++ {
		_ = b.AddTerm(fmt.Sprintf("item_%03d", i), uint64(1+i))
	}
	if _, err := b.WriteFile(path); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	sf, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	db, _ := delta.NewBuilder(33, 1, delta.BuilderConfig{MinOrdinal: 2000})
	_ = db.AddDoc(delta.DeltaDocInput{
		ExternalID: 4444,
		TokenCount: 30,
		Terms:      []delta.TermFreq{{Term: "item_001", TF: 2}, {Term: "extra_term", TF: 1}},
	})
	dBytes, _, _ := db.BuildBytes()
	st, err := delta.OpenStackBytes([][]byte{dBytes})
	if err != nil {
		t.Fatalf("OpenStackBytes: %v", err)
	}
	defer func() { _ = st.Close() }()

	ov, err := NewOverlay(sf, st, OverlayOptions{})
	if err != nil {
		t.Fatalf("NewOverlay: %v", err)
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			dst := make([]float64, 4)
			tfs := []uint32{1, 2, 3, 4}
			dls := []uint32{10, 20, 30, 40}
			for iter := 0; iter < 500; iter++ {
				tid := uint32((id + iter) % 64)
				_ = sf.DF(tid)
				_ = sf.IDF(tid)
				_ = sf.BM25Score(2, 20, tid, DefaultBM25K1, DefaultBM25B)
				_ = sf.BM25ScoreBatch(tfs, dls, tid, DefaultBM25K1, DefaultBM25B, dst)
				_ = sf.DFByTerm("item_010")
				_, _ = sf.LookupTermID("item_010")
				_ = sf.WithFaultGuard(func() error {
					_ = sf.DF(tid)
					return nil
				})

				_ = ov.DF(tid)
				_ = ov.IDF(tid)
				_ = ov.BM25Score(2, 20, tid, DefaultBM25K1, DefaultBM25B)
				_ = ov.BM25ScoreBatch(tfs, dls, tid, DefaultBM25K1, DefaultBM25B, dst)
				_ = ov.DFByTerm("extra_term")
				_, _ = ov.LookupTermID("extra_term")
				_ = ov.WithFaultGuard(func() error {
					_ = ov.DF(tid)
					return nil
				})
			}
		}(g)
	}

	// Concurrent closers race with readers (idempotent Close must drain cleanly).
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_ = ov.Close()
			_ = sf.Close()
		}()
	}

	close(start)
	wg.Wait()

	// Post-close idempotency and fail-closed verification.
	if !ov.Closed() || !sf.Closed() {
		t.Fatal("expected Closed() == true after Close")
	}
	if err := ov.Close(); err != nil {
		t.Fatalf("second ov.Close: %v", err)
	}
	if err := sf.Close(); err != nil {
		t.Fatalf("second sf.Close: %v", err)
	}
	if sf.DF(0) != 0 || sf.DFByTerm("item_000") != 0 || ov.DF(0) != 0 || ov.DFByTerm("extra_term") != 0 {
		t.Fatal("closed readers returned non-zero DF")
	}
	if err := sf.WithFaultGuard(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed sf.WithFaultGuard = %v, want ErrClosed", err)
	}
	if err := sf.VerifyIntegrity(); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed sf.VerifyIntegrity = %v, want ErrClosed", err)
	}
	if err := ov.WithFaultGuard(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed ov.WithFaultGuard = %v, want ErrClosed", err)
	}
	if _, err := ov.Materialize(); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed ov.Materialize = %v, want ErrClosed", err)
	}

	// Nil receivers fail safe.
	var nilSF *StatsFile
	var nilOV *StatsOverlay
	if !nilSF.Closed() || nilSF.Close() != nil || nilSF.DF(0) != 0 || nilSF.IDF(0) != 0 ||
		nilSF.RSJIDF(0) != 0 || nilSF.BM25Score(1, 10, 0, 1.2, 0.75) != 0 ||
		nilSF.BM25BoostedScore(1, 10, 0, 1, 1.2, 0.75) != 0 || nilSF.BM25PlusScore(1, 10, 0, 1.2, 0.75, 1) != 0 ||
		nilSF.LiveDocCount() != 0 || nilSF.LiveTotalDocLen() != 0 || nilSF.AvgDocLen() != 0 ||
		nilSF.VocabSize() != 0 || nilSF.MaxDF() != 0 || nilSF.BaseGen() != 0 || nilSF.DeltaSeq() != 0 ||
		nilSF.Header() != (Header{}) {
		t.Fatal("nil StatsFile did not fail safe")
	}
	if !nilOV.Closed() || nilOV.Close() != nil || nilOV.DF(0) != 0 || nilOV.IDF(0) != 0 ||
		nilOV.RSJIDF(0) != 0 || nilOV.BM25Score(1, 10, 0, 1.2, 0.75) != 0 ||
		nilOV.BM25BoostedScore(1, 10, 0, 1, 1.2, 0.75) != 0 || nilOV.BM25PlusScore(1, 10, 0, 1.2, 0.75, 1) != 0 ||
		nilOV.LiveDocCount() != 0 || nilOV.LiveTotalDocLen() != 0 || nilOV.AvgDocLen() != 0 ||
		nilOV.VocabSize() != 0 || nilOV.OverrideCount() != 0 || nilOV.BaseGen() != 0 || nilOV.DeltaSeq() != 0 ||
		nilOV.BaseDocCount() != 0 || nilOV.ShadowedBaseDocCount() != 0 || nilOV.LiveDeltaDocCount() != 0 ||
		nilOV.IDFByTerm("a") != 0 || nilOV.BM25ScoreByTerm(1, 10, "a", 1.2, 0.75) != 0 ||
		nilOV.BM25PlusScoreByTerm(1, 10, "a", 1.2, 0.75, 1) != 0 {
		t.Fatal("nil StatsOverlay did not fail safe")
	}
	if out := nilSF.BM25ScoreBatch([]uint32{1}, []uint32{10}, 0, 1.2, 0.75, nil); len(out) != 1 || out[0] != 0 {
		t.Fatal("nil StatsFile BM25ScoreBatch failed")
	}
	if out := nilSF.BM25PlusScoreBatch([]uint32{1}, []uint32{10}, 0, 1.2, 0.75, 1, nil); len(out) != 1 || out[0] != 0 {
		t.Fatal("nil StatsFile BM25PlusScoreBatch failed")
	}
	if out := nilSF.BM25ScoreBatchByTerm([]uint32{1}, []uint32{10}, "a", 1.2, 0.75, nil); len(out) != 1 || out[0] != 0 {
		t.Fatal("nil StatsFile BM25ScoreBatchByTerm failed")
	}
	if out := nilOV.BM25ScoreBatch([]uint32{1}, []uint32{10}, 0, 1.2, 0.75, nil); len(out) != 1 || out[0] != 0 {
		t.Fatal("nil StatsOverlay BM25ScoreBatch failed")
	}
	if out := nilOV.BM25PlusScoreBatch([]uint32{1}, []uint32{10}, 0, 1.2, 0.75, 1, nil); len(out) != 1 || out[0] != 0 {
		t.Fatal("nil StatsOverlay BM25PlusScoreBatch failed")
	}
	if out := nilOV.BM25ScoreBatchByTerm([]uint32{1}, []uint32{10}, "a", 1.2, 0.75, nil); len(out) != 1 || out[0] != 0 {
		t.Fatal("nil StatsOverlay BM25ScoreBatchByTerm failed")
	}
}

func TestExtendedAPICoverageAndEdgeCases(t *testing.T) {
	// 1. Exercise StatsFile & StatsOverlay scoring variants, Header, early stop iterators, BuildBytes, WithPanicOnFault(false).
	b, err := NewBuilder(BuilderConfig{BaseGen: 55, LiveDocCount: 100, LiveTotalDocLen: 2000})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	_ = b.AddTerm("alpha", 10)
	_ = b.AddTerm("beta", 40)
	_ = b.AddTerm("gamma", 80)
	if b.VocabSize() != 3 {
		t.Fatalf("VocabSize = %d, want 3", b.VocabSize())
	}
	raw, _, err := b.BuildBytes()
	if err != nil {
		t.Fatalf("BuildBytes: %v", err)
	}
	sf, err := OpenBytes(raw, WithPanicOnFault(false))
	if err != nil {
		t.Fatalf("OpenBytes(WithPanicOnFault(false)): %v", err)
	}
	defer func() { _ = sf.Close() }()

	if err := sf.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity(panicOnFault=false): %v", err)
	}
	if err := sf.WithFaultGuard(nil); err != nil {
		t.Fatalf("sf.WithFaultGuard(nil): %v", err)
	}
	hdr := sf.Header()
	if hdr.BaseGen != 55 || hdr.LiveDocCount != 100 || hdr.VocabSize != 3 {
		t.Fatalf("Header mismatch: %+v", hdr)
	}

	// RSJIDF, BM25BoostedScore, BM25PlusScoreBatch on StatsFile.
	if sf.RSJIDF(0) <= 0 || sf.RSJIDF(2) >= 0 {
		t.Fatalf("RSJIDF signs unexpected: rare=%v common=%v", sf.RSJIDF(0), sf.RSJIDF(2))
	}
	if got, want := sf.BM25BoostedScore(2, 20, 0, 1.5, 1.2, 0.75), BM25Boosted(2, 20, sf.IDF(0), 20, 1.5, 1.2, 0.75); math.Float64bits(got) != math.Float64bits(want) {
		t.Fatalf("BM25BoostedScore mismatch: %v vs %v", got, want)
	}
	tfs := []uint32{1, 3}
	dls := []uint32{15, 30}
	pBatch := sf.BM25PlusScoreBatch(tfs, dls, 0, 1.2, 0.75, 1.0, nil)
	for i := range tfs {
		if want := sf.BM25PlusScore(tfs[i], dls[i], 0, 1.2, 0.75, 1.0); math.Float64bits(pBatch[i]) != math.Float64bits(want) {
			t.Fatalf("sf.BM25PlusScoreBatch[%d] mismatch", i)
		}
	}

	// Early stop in ForEachTermStat & ForEachTerm, plus out-of-bounds TermStatAt / TermAt.
	seen := 0
	sf.ForEachTermStat(func(uint32, uint64) bool {
		seen++
		return false
	})
	if seen != 1 {
		t.Fatalf("ForEachTermStat early stop visited %d, want 1", seen)
	}
	seen = 0
	sf.ForEachTerm(func([]byte, uint32, uint64) bool {
		seen++
		return false
	})
	if seen != 1 {
		t.Fatalf("ForEachTerm early stop visited %d, want 1", seen)
	}
	if _, _, ok := sf.TermStatAt(99); ok {
		t.Fatal("TermStatAt(99) expected false")
	}
	if _, _, _, ok := sf.TermAt(99); ok {
		t.Fatal("TermAt(99) expected false")
	}

	// Overlay scoring variants, BuildBytes, BaseGen, OverrideCount, WithFaultGuard(nil).
	db, _ := delta.NewBuilder(55, 1, delta.BuilderConfig{MinOrdinal: 500})
	_ = db.AddDoc(delta.DeltaDocInput{
		ExternalID: 9001,
		TokenCount: 20,
		Terms:      []delta.TermFreq{{Term: "alpha", TF: 1}, {Term: "omega", TF: 2}},
	})
	dBytes, _, _ := db.BuildBytes()
	st, err := delta.OpenStackBytes([][]byte{dBytes})
	if err != nil {
		t.Fatalf("OpenStackBytes: %v", err)
	}
	defer func() { _ = st.Close() }()

	ov, err := NewOverlay(sf, st, OverlayOptions{})
	if err != nil {
		t.Fatalf("NewOverlay: %v", err)
	}
	defer func() { _ = ov.Close() }()

	if ov.BaseGen() != 55 || ov.OverrideCount() != 2 {
		t.Fatalf("ov metadata mismatch: baseGen=%d overrides=%d", ov.BaseGen(), ov.OverrideCount())
	}
	if err := ov.WithFaultGuard(nil); err != nil {
		t.Fatalf("ov.WithFaultGuard(nil): %v", err)
	}
	if ov.RSJIDF(0) <= 0 || ov.RSJIDF(2) >= 0 {
		t.Fatal("ov.RSJIDF sign mismatch")
	}
	if got, want := ov.BM25BoostedScore(2, 20, 0, 2.0, 1.2, 0.75), BM25Boosted(2, 20, ov.IDF(0), ov.AvgDocLen(), 2.0, 1.2, 0.75); math.Float64bits(got) != math.Float64bits(want) {
		t.Fatalf("ov.BM25BoostedScore mismatch")
	}
	ovPlus := ov.BM25PlusScoreBatch(tfs, dls, 0, 1.2, 0.75, 1.0, nil)
	ovByTerm := ov.BM25ScoreBatchByTerm(tfs, dls, "alpha", 1.2, 0.75, nil)
	for i := range tfs {
		if want := ov.BM25PlusScoreByTerm(tfs[i], dls[i], "alpha", 1.2, 0.75, 1.0); math.Float64bits(ovPlus[i]) != math.Float64bits(want) {
			t.Fatalf("ov.BM25PlusScoreBatch[%d] mismatch", i)
		}
		if want := ov.BM25ScoreByTerm(tfs[i], dls[i], "alpha", 1.2, 0.75); math.Float64bits(ovByTerm[i]) != math.Float64bits(want) {
			t.Fatalf("ov.BM25ScoreBatchByTerm[%d] mismatch", i)
		}
	}
	ovBytes, ovSum, err := ov.BuildBytes()
	if err != nil || ovSum.VocabSize != 4 || ovSum.DocCount != 101 || len(ovBytes) == 0 {
		t.Fatalf("ov.BuildBytes failed: sum=%+v err=%v", ovSum, err)
	}

	// 2. Base with 0 total tokens + shadowed base ordinal (no DocLens needed when baseTotalDocLen == 0).
	dZero, _ := delta.NewBuilder(60, 1, delta.BuilderConfig{MinOrdinal: 500})
	_ = dZero.ShadowBaseOrdinal(1)
	dZeroBytes, _, _ := dZero.BuildBytes()
	stZero, _ := delta.OpenStackBytes([][]byte{dZeroBytes})
	defer func() { _ = stZero.Close() }()

	sfZero, err := BuildCombined(BaseCorpusStats{BaseGen: 60, DocCount: 3, TotalDocLen: 0}, stZero)
	if err != nil {
		t.Fatalf("BuildCombined zero-len base: %v", err)
	}
	if sfZero.LiveDocCount() != 2 || sfZero.LiveTotalDocLen() != 0 {
		t.Fatalf("zero-len base reconciled mismatch: N=%d DL=%d", sfZero.LiveDocCount(), sfZero.LiveTotalDocLen())
	}
	_ = sfZero.Close()

	// Out-of-bounds shadowed base ordinal on zero-len base fails closed.
	if _, err := BuildCombined(BaseCorpusStats{BaseGen: 60, DocCount: 1, TotalDocLen: 0}, stZero); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("out-of-bounds zero-len base err = %v, want ErrInvalidStats", err)
	}

	// 3. Explicit AddTermID & AddTermWithID validation paths.
	bNum, _ := NewBuilder(BuilderConfig{LiveDocCount: 5, LiveTotalDocLen: 50})
	_ = bNum.AddTermID(1, 2)
	if err := bNum.AddTermID(1, 2); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("duplicate AddTermID err = %v", err)
	}
	if err := bNum.AddTermID(2, 0); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("zero df AddTermID err = %v", err)
	}
	if err := bNum.AddTermID(2, 6); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("df > N AddTermID err = %v", err)
	}
	if err := bNum.AddTerm("a", 1); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("mix AddTerm into AddTermID err = %v", err)
	}

	bExp, _ := NewBuilder(BuilderConfig{LiveDocCount: 5, LiveTotalDocLen: 50})
	_ = bExp.AddTermWithID(1, "alpha", 2)
	if err := bExp.AddTermWithID(1, "beta", 2); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("duplicate ID AddTermWithID err = %v", err)
	}
	if err := bExp.AddTermWithID(2, "alpha", 2); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("duplicate term AddTermWithID err = %v", err)
	}
	if err := bExp.AddTermWithID(2, "", 2); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("empty term AddTermWithID err = %v", err)
	}
	if err := bExp.AddTermWithID(2, "beta", 0); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("zero df AddTermWithID err = %v", err)
	}

	// 4. mapDeltaErr & mapStoreIOErr coverage.
	if !errors.Is(mapDeltaErr(delta.ErrFault), ErrFault) ||
		!errors.Is(mapDeltaErr(delta.ErrClosed), ErrClosed) ||
		!errors.Is(mapDeltaErr(delta.ErrCorruptDelta), ErrCorruptStats) ||
		!errors.Is(mapDeltaErr(delta.ErrTooLarge), ErrTooLarge) {
		t.Fatal("mapDeltaErr sentinel mapping failed")
	}

	// 5. Additional header & section corruption invariants.
	extraCorrupt := []struct {
		name   string
		mutate func([]byte)
	}{
		{
			name: "provenance shadowed > base",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[64:72], 999)
			},
		},
		{
			name: "provenance sum != liveDocCount",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[72:80], 5)
			},
		},
		{
			name: "maxDF exceeds liveDocCount",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[112:120], 999)
			},
		},
		{
			name: "misaligned section 0 offset",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[headerSectionsOff:headerSectionsOff+8], SectionAlign+16)
			},
		},
		{
			name: "section 0 bad record size",
			mutate: func(img []byte) {
				sec0 := int(binary.LittleEndian.Uint64(img[headerSectionsOff : headerSectionsOff+8]))
				binary.LittleEndian.PutUint32(img[sec0+4:sec0+8], 8)
			},
		},
		{
			name: "section 0 non-zero sub-header reserved",
			mutate: func(img []byte) {
				sec0 := int(binary.LittleEndian.Uint64(img[headerSectionsOff : headerSectionsOff+8]))
				img[sec0+10] = 1
			},
		},
		{
			name: "section 1 bad entry size",
			mutate: func(img []byte) {
				sec1 := int(binary.LittleEndian.Uint64(img[headerSectionsOff+16 : headerSectionsOff+24]))
				binary.LittleEndian.PutUint32(img[sec1+4:sec1+8], 8)
			},
		},
		{
			name: "section 1 non-zero sub-header reserved",
			mutate: func(img []byte) {
				sec1 := int(binary.LittleEndian.Uint64(img[headerSectionsOff+16 : headerSectionsOff+24]))
				img[sec1+20] = 1
			},
		},
		{
			name: "section 1 entry empty term",
			mutate: func(img []byte) {
				sec1 := int(binary.LittleEndian.Uint64(img[headerSectionsOff+16 : headerSectionsOff+24]))
				binary.LittleEndian.PutUint32(img[sec1+32+4:sec1+32+8], 0)
			},
		},
		{
			name: "section 1 non-contiguous TermOff",
			mutate: func(img []byte) {
				sec1 := int(binary.LittleEndian.Uint64(img[headerSectionsOff+16 : headerSectionsOff+24]))
				binary.LittleEndian.PutUint32(img[sec1+32:sec1+36], 1)
			},
		},
		{
			name: "section 1 out-of-range EntryIdx",
			mutate: func(img []byte) {
				sec1 := int(binary.LittleEndian.Uint64(img[headerSectionsOff+16 : headerSectionsOff+24]))
				binary.LittleEndian.PutUint32(img[sec1+32+12:sec1+32+16], 99)
			},
		},
	}
	for _, tc := range extraCorrupt {
		t.Run(tc.name, func(t *testing.T) {
			cp := make([]byte, len(raw))
			copy(cp, raw)
			tc.mutate(cp)
			resignVLXSImage(cp)
			if _, err := OpenBytes(cp); !errors.Is(err, ErrCorruptStats) {
				t.Fatalf("OpenBytes(%s) = %v, want ErrCorruptStats", tc.name, err)
			}
		})
	}
}

// TestFableR1BlockingRegressionMatrix covers every blocking and P2 finding
// surfaced during Fable R1 static audit:
//   - B1: overlapping Section 5 across 2+ deltas with BaseDocTermsFn == nil
//   - B2: omitted Section 5 and partial Section 5 leaving untouched df > N
//   - B3: nil ResolveExternalID with ExternalID tombstones against non-empty base
//   - B5: NewOverlay over an already-reconciled (non-pure) StatsFile
//   - P2: closed base uniform fail-closed on StatsOverlay, zero-value StatsOverlay,
//     and huge finite k1 overflow safety in BM25 / BM25Boosted / BM25Plus / Batch.
func TestFableR1BlockingRegressionMatrix(t *testing.T) {
	// Shared 7-doc base corpus: ord 0..6, extID 100..106.
	baseDocTerms := [][]string{
		{"common", "x"},
		{"common"},
		{"common"},
		{"common"},
		{"common"},
		{"common", "x"}, // ord 5
		{"common", "y"}, // ord 6
	}
	baseDocLens := []uint32{10, 10, 10, 10, 10, 10, 10}
	extToBase := map[uint64]uint32{100: 0, 101: 1, 102: 2, 103: 3, 104: 4, 105: 5, 106: 6}
	baseStats := BaseCorpusStats{
		BaseGen:     88,
		DocCount:    7,
		TotalDocLen: 70,
		Terms: []BaseTermStats{
			{Term: "common", DF: 7},
			{Term: "x", DF: 2},
			{Term: "y", DF: 1},
		},
		DocLens: baseDocLens,
		ResolveExternalID: func(extID uint64) (uint32, bool) {
			ord, ok := extToBase[extID]
			return ord, ok
		},
		BaseDocTermsFn: func(baseOrd uint32, fn func(term string) bool) {
			for _, term := range baseDocTerms[baseOrd] {
				if !fn(term) {
					return
				}
			}
		},
	}
	pureBase, err := BuildCombined(baseStats, nil)
	if err != nil {
		t.Fatalf("BuildCombined pureBase: %v", err)
	}
	defer func() { _ = pureBase.Close() }()
	if !pureBase.IsPureBase() {
		t.Fatal("pureBase.IsPureBase() expected true")
	}

	t.Run("B1_overlapping_section5_across_two_deltas", func(t *testing.T) {
		// D1 shadows base doc 5 via ShadowBaseOrdinal(5) and records Section 5 (x:1, common:1).
		d1, _ := delta.NewBuilder(88, 1, delta.BuilderConfig{MinOrdinal: 1000})
		_ = d1.ShadowBaseOrdinal(5)
		_ = d1.RecordShadowedTermDF("x", 1)
		_ = d1.RecordShadowedTermDF("common", 1)
		_ = d1.AddDoc(delta.DeltaDocInput{ExternalID: 105, TokenCount: 12, Terms: []delta.TermFreq{{Term: "z", TF: 1}}})
		raw1, _, _ := d1.BuildBytes()

		// D2 shadows doc 5 AGAIN via TombstoneExternalID(105) AND shadows doc 6 via ordinal 6,
		// recording overlapping Section 5 (x:1, y:1, common:2).
		d2, _ := delta.NewBuilder(88, 2, delta.BuilderConfig{MinOrdinal: 2000})
		_ = d2.TombstoneExternalID(105)
		_ = d2.ShadowBaseOrdinal(6)
		_ = d2.RecordShadowedTermDF("x", 1)
		_ = d2.RecordShadowedTermDF("y", 1)
		_ = d2.RecordShadowedTermDF("common", 2)
		raw2, _, _ := d2.BuildBytes()

		st, err := delta.OpenStackBytes([][]byte{raw1, raw2})
		if err != nil {
			t.Fatalf("OpenStackBytes: %v", err)
		}
		defer func() { _ = st.Close() }()

		// Without BaseDocTermsFn: MUST fail closed (no silent DF undercount!).
		noDocTerms := baseStats
		noDocTerms.BaseDocTermsFn = nil
		if _, err := Reconcile(noDocTerms, st); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("Reconcile overlapping sec5 without BaseDocTermsFn = %v, want ErrInvalidStats", err)
		}
		if _, err := NewOverlay(pureBase, st, OverlayOptions{
			DocLens:           baseDocLens,
			ResolveExternalID: baseStats.ResolveExternalID,
		}); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("NewOverlay overlapping sec5 without BaseDocTermsFn = %v, want ErrInvalidStats", err)
		}

		// With BaseDocTermsFn: succeeds with EXACT 0-diff DF (x:1, common:5, y:0, z:0, N:5).
		sf, err := BuildCombined(baseStats, st)
		if err != nil {
			t.Fatalf("BuildCombined with BaseDocTermsFn: %v", err)
		}
		defer func() { _ = sf.Close() }()
		if sf.LiveDocCount() != 5 || sf.DFByTerm("x") != 1 || sf.DFByTerm("common") != 5 || sf.DFByTerm("y") != 0 {
			t.Fatalf("exact B1 result mismatch: N=%d x=%d common=%d y=%d",
				sf.LiveDocCount(), sf.DFByTerm("x"), sf.DFByTerm("common"), sf.DFByTerm("y"))
		}
	})

	t.Run("B2_omitted_and_incomplete_section5", func(t *testing.T) {
		// Case 1: Omitted Section 5 completely when shadowing base doc 5.
		dOmit, _ := delta.NewBuilder(88, 1, delta.BuilderConfig{MinOrdinal: 1000})
		_ = dOmit.ShadowBaseOrdinal(5)
		rawOmit, _, _ := dOmit.BuildBytes()
		stOmit, _ := delta.OpenStackBytes([][]byte{rawOmit})
		defer func() { _ = stOmit.Close() }()

		noDocTerms := baseStats
		noDocTerms.BaseDocTermsFn = nil
		if _, err := Reconcile(noDocTerms, stOmit); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("Reconcile omitted sec5 = %v, want ErrInvalidStats", err)
		}
		if _, err := NewOverlay(pureBase, stOmit, OverlayOptions{
			DocLens:           baseDocLens,
			ResolveExternalID: baseStats.ResolveExternalID,
		}); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("NewOverlay omitted sec5 = %v, want ErrInvalidStats", err)
		}

		// Case 2: Partial Section 5 records x:1 but omits common (baseDF=7 > liveDocCount=6).
		dPartial, _ := delta.NewBuilder(88, 1, delta.BuilderConfig{MinOrdinal: 1000})
		_ = dPartial.ShadowBaseOrdinal(5)
		_ = dPartial.RecordShadowedTermDF("x", 1) // omits "common" (df=7 > N=6!)
		rawPartial, _, _ := dPartial.BuildBytes()
		stPartial, _ := delta.OpenStackBytes([][]byte{rawPartial})
		defer func() { _ = stPartial.Close() }()

		if _, err := Reconcile(noDocTerms, stPartial); !errors.Is(err, ErrInvalidStats) || !errors.Is(err, ErrCorruptStats) {
			t.Fatalf("Reconcile incomplete sec5 = %v, want ErrInvalidStats+ErrCorruptStats", err)
		}
		if _, err := NewOverlay(pureBase, stPartial, OverlayOptions{
			DocLens:           baseDocLens,
			ResolveExternalID: baseStats.ResolveExternalID,
		}); !errors.Is(err, ErrInvalidStats) || !errors.Is(err, ErrCorruptStats) {
			t.Fatalf("NewOverlay incomplete sec5 leaving df>N = %v, want ErrInvalidStats+ErrCorruptStats", err)
		}
	})

	t.Run("B3_nil_resolver_with_external_id_tombstones", func(t *testing.T) {
		dTomb, _ := delta.NewBuilder(88, 1, delta.BuilderConfig{MinOrdinal: 1000})
		_ = dTomb.TombstoneExternalID(105)
		rawTomb, _, _ := dTomb.BuildBytes()
		stTomb, _ := delta.OpenStackBytes([][]byte{rawTomb})
		defer func() { _ = stTomb.Close() }()

		noResolver := baseStats
		noResolver.ResolveExternalID = nil
		if _, err := Reconcile(noResolver, stTomb); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("Reconcile nil ResolveExternalID with ext tombstones = %v, want ErrInvalidStats", err)
		}
		if _, err := NewOverlay(pureBase, stTomb, OverlayOptions{
			DocLens:        baseDocLens,
			BaseDocTermsFn: baseStats.BaseDocTermsFn,
		}); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("NewOverlay nil ResolveExternalID with ext tombstones = %v, want ErrInvalidStats", err)
		}

		// Against empty base (DocCount == 0), ExternalID tombstones targeting earlier delta docs
		// succeed without ResolveExternalID.
		dA, _ := delta.NewBuilder(88, 1, delta.BuilderConfig{MinOrdinal: 1000})
		_ = dA.AddDoc(delta.DeltaDocInput{ExternalID: 500, TokenCount: 8, Terms: []delta.TermFreq{{Term: "k", TF: 1}}})
		dB, _ := delta.NewBuilder(88, 2, delta.BuilderConfig{MinOrdinal: 2000})
		_ = dB.TombstoneExternalID(500)
		rawA, _, _ := dA.BuildBytes()
		rawB, _, _ := dB.BuildBytes()
		stEmptyBase, _ := delta.OpenStackBytes([][]byte{rawA, rawB})
		defer func() { _ = stEmptyBase.Close() }()

		sfEmpty, err := BuildCombined(BaseCorpusStats{BaseGen: 88, DocCount: 0, TotalDocLen: 0}, stEmptyBase)
		if err != nil {
			t.Fatalf("BuildCombined empty base + delta ext tombstone: %v", err)
		}
		if sfEmpty.LiveDocCount() != 0 || sfEmpty.VocabSize() != 0 {
			t.Fatalf("empty base + tombstoned delta doc mismatch: N=%d V=%d", sfEmpty.LiveDocCount(), sfEmpty.VocabSize())
		}
		_ = sfEmpty.Close()
	})

	t.Run("B5_overlay_rejects_already_reconciled_base", func(t *testing.T) {
		d1, _ := delta.NewBuilder(88, 1, delta.BuilderConfig{MinOrdinal: 1000})
		_ = d1.ShadowBaseOrdinal(5)
		_ = d1.RecordShadowedTermDF("x", 1)
		_ = d1.RecordShadowedTermDF("common", 1)
		_ = d1.AddDoc(delta.DeltaDocInput{ExternalID: 999, TokenCount: 20, Terms: []delta.TermFreq{{Term: "fresh", TF: 2}}})
		raw1, _, _ := d1.BuildBytes()
		st1, _ := delta.OpenStackBytes([][]byte{raw1})
		defer func() { _ = st1.Close() }()

		reconciled, err := BuildCombined(baseStats, st1)
		if err != nil {
			t.Fatalf("BuildCombined: %v", err)
		}
		defer func() { _ = reconciled.Close() }()
		if reconciled.IsPureBase() {
			t.Fatal("reconciled.IsPureBase() expected false")
		}

		// Feeding reconciled output back into NewOverlay MUST fail closed with ErrInvalidStats.
		if _, err := NewOverlay(reconciled, st1, OverlayOptions{
			DocLens:           baseDocLens,
			ResolveExternalID: baseStats.ResolveExternalID,
			BaseDocTermsFn:    baseStats.BaseDocTermsFn,
		}); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("NewOverlay over reconciled StatsFile = %v, want ErrInvalidStats", err)
		}
		if _, err := NewOverlay(reconciled, nil, OverlayOptions{}); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("NewOverlay(reconciled, nil) = %v, want ErrInvalidStats", err)
		}

		// Pure base with nil or empty stack keeps DeltaSeq == 0.
		emptyStack, _ := delta.OpenStackBytes(nil, delta.WithExpectedBaseGen(88))
		defer func() { _ = emptyStack.Close() }()
		ovEmpty, err := NewOverlay(pureBase, emptyStack, OverlayOptions{})
		if err != nil {
			t.Fatalf("NewOverlay(pureBase, emptyStack): %v", err)
		}
		if ovEmpty.DeltaSeq() != 0 || ovEmpty.LiveDocCount() != 7 || ovEmpty.VocabSize() != 3 {
			t.Fatalf("ovEmpty mismatch: seq=%d N=%d V=%d", ovEmpty.DeltaSeq(), ovEmpty.LiveDocCount(), ovEmpty.VocabSize())
		}
		_ = ovEmpty.Close()
	})

	t.Run("P2_closed_base_uniform_fail_closed_and_zero_value_overlay", func(t *testing.T) {
		bLocal, err := BuildCombined(baseStats, nil)
		if err != nil {
			t.Fatalf("BuildCombined: %v", err)
		}
		d1, _ := delta.NewBuilder(88, 1, delta.BuilderConfig{MinOrdinal: 1000})
		_ = d1.AddDoc(delta.DeltaDocInput{ExternalID: 999, TokenCount: 15, Terms: []delta.TermFreq{{Term: "x", TF: 1}, {Term: "fresh", TF: 2}}})
		raw1, _, _ := d1.BuildBytes()
		st1, _ := delta.OpenStackBytes([][]byte{raw1})
		defer func() { _ = st1.Close() }()

		ov, err := NewOverlay(bLocal, st1, OverlayOptions{})
		if err != nil {
			t.Fatalf("NewOverlay: %v", err)
		}
		defer func() { _ = ov.Close() }()

		freshID, ok := ov.LookupTermID("fresh")
		if !ok || ov.CheckOpen() != nil {
			t.Fatal("overlay should be open before closing base")
		}
		if df, err := ov.DFChecked(freshID); err != nil || df != 1 {
			t.Fatalf("DFChecked before close = (%d, %v), want (1, nil)", df, err)
		}

		// Close base while overlay is still open -> overlay must fail closed uniformly!
		_ = bLocal.Close()
		if !ov.Closed() {
			t.Fatal("ov.Closed() expected true after base closed")
		}
		if err := ov.CheckOpen(); !errors.Is(err, ErrClosed) {
			t.Fatalf("ov.CheckOpen() = %v, want ErrClosed", err)
		}
		if _, err := ov.DFChecked(freshID); !errors.Is(err, ErrClosed) {
			t.Fatalf("ov.DFChecked(overridden) after base close = %v, want ErrClosed", err)
		}
		if _, err := ov.DFByTermChecked("fresh"); !errors.Is(err, ErrClosed) {
			t.Fatalf("ov.DFByTermChecked(overridden) after base close = %v, want ErrClosed", err)
		}
		if ov.DF(freshID) != 0 || ov.DFByTerm("fresh") != 0 {
			t.Fatal("overlay returned non-zero DF for overridden term after base closed")
		}
		if _, ok := ov.LookupTermID("fresh"); ok {
			t.Fatal("overlay LookupTermID returned true after base closed")
		}
		if _, err := ov.Materialize(); !errors.Is(err, ErrClosed) {
			t.Fatalf("ov.Materialize() after base close = %v, want ErrClosed", err)
		}

		// Zero-value StatsOverlay{} must report Closed() == true and never hang on Close().
		var zeroOV StatsOverlay
		if !zeroOV.Closed() || !errors.Is(zeroOV.CheckOpen(), ErrClosed) || zeroOV.Close() != nil {
			t.Fatal("zero-value StatsOverlay did not fail closed cleanly")
		}
	})

	t.Run("P2_huge_finite_k1_never_produces_Inf_or_NaN", func(t *testing.T) {
		idfVal := IDF(2, 100)
		avg := 25.0
		hugeK1 := 1e308
		s1 := BM25(5, 25, idfVal, avg, hugeK1, DefaultBM25B)
		s2 := BM25Boosted(5, 25, idfVal, avg, 2.0, hugeK1, DefaultBM25B)
		s3 := BM25Plus(5, 25, idfVal, avg, hugeK1, DefaultBM25B, DefaultBM25PlusDelta)
		b1 := BM25Batch([]uint32{5}, []uint32{25}, idfVal, avg, hugeK1, DefaultBM25B, nil)
		b2 := BM25PlusBatch([]uint32{5}, []uint32{25}, idfVal, avg, hugeK1, DefaultBM25B, DefaultBM25PlusDelta, nil)

		// At dl == avg, norm == 1.0, asymptotic limit of f*(k1+1)/(f+k1*1) is f = 5.
		wantBM25 := idfVal * 5.0
		if math.IsNaN(s1) || math.IsInf(s1, 0) || math.Abs(s1-wantBM25) > 1e-12 {
			t.Fatalf("BM25(huge k1) = %v, want finite ~%v", s1, wantBM25)
		}
		if math.IsNaN(s2) || math.IsInf(s2, 0) || math.Abs(s2-2.0*wantBM25) > 1e-12 {
			t.Fatalf("BM25Boosted(huge k1) = %v, want finite ~%v", s2, 2.0*wantBM25)
		}
		if math.IsNaN(s3) || math.IsInf(s3, 0) || math.Abs(s3-idfVal*(5.0+DefaultBM25PlusDelta)) > 1e-12 {
			t.Fatalf("BM25Plus(huge k1) = %v, want finite ~%v", s3, idfVal*(5.0+DefaultBM25PlusDelta))
		}
		if math.Float64bits(b1[0]) != math.Float64bits(s1) || math.Float64bits(b2[0]) != math.Float64bits(s3) {
			t.Fatalf("batch huge-k1 mismatch: b1=%v s1=%v b2=%v s3=%v", b1[0], s1, b2[0], s3)
		}
		// Extreme norm==0 (b==1, dl==0) with MaxFloat64 k1 must stay finite (never Inf/NaN).
		sExtreme := BM25(5, 0, idfVal, avg, math.MaxFloat64, 1.0)
		if math.IsNaN(sExtreme) || math.IsInf(sExtreme, 0) {
			t.Fatalf("BM25(MaxFloat64 k1, norm=0) = %v, must be finite", sExtreme)
		}
	})
}

// TestCrossPackageTinBitExactParity imports VibeDB's real internal/tin scorer
// and proves bit-for-bit IEEE-754 identity (math.Float64bits) between tin.Index
// BM25 scores and lexstats.StatsFile / lexstats.StatsOverlay scores (both
// default boost=1 and custom boost=2.5) across a multi-document corpus.
func TestCrossPackageTinBitExactParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x71071071, 0xabcdef0123456789))
	vocab := []string{
		"alpha", "beta", "gamma", "delta", "epsilon",
		"vector", "matrix", "scalar", "bucket", "stream",
		"signal", "packet", "metric", "sensor", "widget",
	}

	const numDocs = 40
	type docInfo struct {
		id     uint64
		text   string
		docLen uint32
		tf     map[string]uint32
	}

	ix := tin.NewIndex()
	docs := make([]docInfo, numDocs)
	dfMap := make(map[string]uint64)
	var totalTokens uint64

	for i := 0; i < numDocs; i++ {
		nToks := 3 + rng.IntN(25)
		words := make([]string, nToks)
		tf := make(map[string]uint32)
		for j := 0; j < nToks; j++ {
			w := vocab[rng.IntN(len(vocab))]
			words[j] = w
			tf[w]++
		}
		text := strings.Join(words, " ")
		ix.Add(tin.DocID(i+1), text)
		docs[i] = docInfo{id: uint64(i + 1), text: text, docLen: uint32(nToks), tf: tf}
		totalTokens += uint64(nToks)
		for w := range tf {
			dfMap[w]++
		}
	}

	b, err := NewBuilder(BuilderConfig{
		BaseGen:         1,
		LiveDocCount:    numDocs,
		LiveTotalDocLen: totalTokens,
	})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	for w, df := range dfMap {
		if err := b.AddTerm(w, df); err != nil {
			t.Fatalf("AddTerm(%q): %v", w, err)
		}
	}
	sf, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer func() { _ = sf.Close() }()

	// Compare every term's BM25 scores bit-for-bit against internal/tin.Index.Score.
	for _, term := range vocab {
		if dfMap[term] == 0 {
			continue
		}
		q, err := ix.ParseTINQL(term)
		if err != nil {
			t.Fatalf("ParseTINQL(%q): %v", term, err)
		}
		hits := ix.Score(q, 0, nil)
		if uint64(len(hits)) != dfMap[term] {
			t.Fatalf("tin hits(%q) = %d, want %d", term, len(hits), dfMap[term])
		}
		termID, ok := sf.LookupTermID(term)
		if !ok {
			t.Fatalf("LookupTermID(%q) missing", term)
		}
		for _, h := range hits {
			d := docs[int(h.Doc)-1]
			got := sf.BM25Score(d.tf[term], d.docLen, termID, DefaultBM25K1, DefaultBM25B)
			if math.Float64bits(got) != math.Float64bits(h.Score) {
				t.Fatalf("bit-exact parity failed for term=%q doc=%d: lexstats=%.17g (0x%x) vs tin=%.17g (0x%x)",
					term, h.Doc, got, math.Float64bits(got), h.Score, math.Float64bits(h.Score))
			}
			gotByTerm := sf.BM25ScoreByTerm(d.tf[term], d.docLen, term, DefaultBM25K1, DefaultBM25B)
			if math.Float64bits(gotByTerm) != math.Float64bits(h.Score) {
				t.Fatalf("BM25ScoreByTerm parity failed for term=%q doc=%d", term, h.Doc)
			}
		}

		// Boosted query bit-exact parity (boost = 2.5).
		qBoost := q
		qBoost.Boost = 2.5
		hitsBoost := ix.Score(qBoost, 0, nil)
		for _, h := range hitsBoost {
			d := docs[int(h.Doc)-1]
			got := sf.BM25BoostedScore(d.tf[term], d.docLen, termID, 2.5, DefaultBM25K1, DefaultBM25B)
			if math.Float64bits(got) != math.Float64bits(h.Score) {
				t.Fatalf("boosted bit-exact parity failed for term=%q doc=%d: lexstats=%.17g (0x%x) vs tin=%.17g (0x%x)",
					term, h.Doc, got, math.Float64bits(got), h.Score, math.Float64bits(h.Score))
			}
		}
	}
}

func TestFableR2_B2ResidualExternalIDAbsentFromShadowBaseOrdinal(t *testing.T) {
	baseDocLens := []uint32{10, 10, 10, 10}
	baseDocTerms := map[uint32][]string{
		0: {"common", "alpha"},
		1: {"common", "beta"},
		2: {"common", "gamma"},
		3: {"common"},
	}
	extToBase := map[uint64]uint32{100: 0, 101: 1, 102: 2, 103: 3}
	baseStats := BaseCorpusStats{
		BaseGen:     91,
		DocCount:    4,
		TotalDocLen: 40,
		Terms: []BaseTermStats{
			{Term: "common", DF: 4},
			{Term: "alpha", DF: 1},
			{Term: "beta", DF: 1},
			{Term: "gamma", DF: 1},
		},
		DocLens: baseDocLens,
		ResolveExternalID: func(extID uint64) (uint32, bool) {
			ord, ok := extToBase[extID]
			return ord, ok
		},
		BaseDocTermsFn: func(baseOrd uint32, fn func(term string) bool) {
			for _, term := range baseDocTerms[baseOrd] {
				if !fn(term) {
					return
				}
			}
		},
	}
	pureBase, err := BuildCombined(baseStats, nil)
	if err != nil {
		t.Fatalf("BuildCombined pureBase: %v", err)
	}
	defer func() { _ = pureBase.Close() }()

	// Single delta segment shadows ord 0 explicitly (and populates Section 5 for ord 0),
	// PLUS tombstones ExternalID 101 (base ord 1) WITHOUT listing ord 1 in ShadowBaseOrdinal.
	t.Run("tombstone_external_id_absent_from_shadow_base_ordinal", func(t *testing.T) {
		d, err := delta.NewBuilder(91, 1, delta.BuilderConfig{MinOrdinal: 100})
		if err != nil {
			t.Fatalf("NewBuilder: %v", err)
		}
		_ = d.ShadowBaseOrdinal(0)
		_ = d.RecordShadowedTermDF("common", 1)
		_ = d.RecordShadowedTermDF("alpha", 1)
		_ = d.TombstoneExternalID(101)
		raw, _, err := d.BuildBytes()
		if err != nil {
			t.Fatalf("BuildBytes: %v", err)
		}
		st, err := delta.OpenStackBytes([][]byte{raw})
		if err != nil {
			t.Fatalf("OpenStackBytes: %v", err)
		}
		defer func() { _ = st.Close() }()

		noDocTerms := baseStats
		noDocTerms.BaseDocTermsFn = nil
		if _, err := Reconcile(noDocTerms, st); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("Reconcile without BaseDocTermsFn = %v, want ErrInvalidStats", err)
		}
		if _, err := NewOverlay(pureBase, st, OverlayOptions{
			DocLens:           baseDocLens,
			ResolveExternalID: baseStats.ResolveExternalID,
		}); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("NewOverlay without BaseDocTermsFn = %v, want ErrInvalidStats", err)
		}

		// With BaseDocTermsFn supplied: succeeds with exact deduplicated DF!
		ov, err := NewOverlay(pureBase, st, OverlayOptions{
			DocLens:           baseDocLens,
			ResolveExternalID: baseStats.ResolveExternalID,
			BaseDocTermsFn:    baseStats.BaseDocTermsFn,
		})
		if err != nil {
			t.Fatalf("NewOverlay with BaseDocTermsFn: %v", err)
		}
		defer func() { _ = ov.Close() }()
		if got := ov.LiveDocCount(); got != 2 {
			t.Fatalf("LiveDocCount = %d, want 2", got)
		}
		if got := ov.DFByTerm("beta"); got != 0 {
			t.Fatalf("DFByTerm(beta) = %d, want 0", got)
		}
		if got := ov.DFByTerm("common"); got != 2 {
			t.Fatalf("DFByTerm(common) = %d, want 2", got)
		}
	})

	// Single delta segment upserts ExternalID 102 (base ord 2) WITHOUT listing ord 2 in ShadowBaseOrdinal.
	t.Run("upsert_external_id_absent_from_shadow_base_ordinal", func(t *testing.T) {
		d, err := delta.NewBuilder(91, 1, delta.BuilderConfig{MinOrdinal: 100})
		if err != nil {
			t.Fatalf("NewBuilder: %v", err)
		}
		_ = d.ShadowBaseOrdinal(0)
		_ = d.RecordShadowedTermDF("common", 1)
		_ = d.RecordShadowedTermDF("alpha", 1)
		_ = d.AddDoc(delta.DeltaDocInput{ExternalID: 102, TokenCount: 8, Terms: []delta.TermFreq{{Term: "fresh", TF: 1}}})
		raw, _, err := d.BuildBytes()
		if err != nil {
			t.Fatalf("BuildBytes: %v", err)
		}
		st, err := delta.OpenStackBytes([][]byte{raw})
		if err != nil {
			t.Fatalf("OpenStackBytes: %v", err)
		}
		defer func() { _ = st.Close() }()

		noDocTerms := baseStats
		noDocTerms.BaseDocTermsFn = nil
		if _, err := Reconcile(noDocTerms, st); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("Reconcile upsert without BaseDocTermsFn = %v, want ErrInvalidStats", err)
		}
	})
}
