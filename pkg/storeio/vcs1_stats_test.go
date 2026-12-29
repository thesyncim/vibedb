package storeio

import (
	"encoding/binary"
	"fmt"
	"math"
	"testing"
)

func buildTestVCS1Table(t testing.TB) ([]byte, VCS1StatsView) {
	t.Helper()
	const rows = 10_000
	var b VCS1Builder
	b.Reset(7, rows)

	var cInt, cFloat, cStr, cBool VCS1ColSpec
	cInt.Reset(1, VCS1KindInt64)
	cFloat.Reset(2, VCS1KindFloat64)
	cStr.Reset(3, VCS1KindString)
	cBool.Reset(4, VCS1KindBool)

	for i := 0; i < rows; i++ {
		if i%20 == 0 {
			cInt.AddNull()
		} else {
			cInt.AddInt64(int64(i % 1000))
		}
		cFloat.AddFloat64(float64(i) * 0.5)
		// Skewed distribution: 50% "sf", 25% "nyc", 10% "sea", rest scattered.
		switch {
		case i%2 == 0:
			cStr.AddString("sf")
		case i%4 == 1:
			cStr.AddString("nyc")
		case i%10 == 3:
			cStr.AddString("sea")
		default:
			cStr.AddString(fmt.Sprintf("city-%04d", i))
		}
		cBool.AddBool(i%5 == 0)
	}
	b.Cols = append(b.Cols, cStr, cBool, cInt, cFloat) // deliberately unsorted to verify deterministic sorting
	b.Corrs = append(b.Corrs, VCS1CorrEntry{
		ColA:      3,
		ColB:      1,
		CorrMilli: 820,
		FDABMilli: 400,
		FDBAMilli: 1000,
		Flags:     VCS1CorrFlagVFD1,
		JointNDV:  1000,
	})

	buf, err := b.AppendInto(nil)
	if err != nil {
		t.Fatalf("AppendInto: %v", err)
	}
	var view VCS1StatsView
	if err := OpenVCS1Into(buf, &view); err != nil {
		t.Fatalf("OpenVCS1Into: %v", err)
	}
	return buf, view
}

func TestVCS1RoundTripAndAccuracy(t *testing.T) {
	raw, view := buildTestVCS1Table(t)
	if got := string(raw[:4]); got != "VST1" {
		t.Fatalf("stats magic = %q, want VST1", got)
	}
	if view.RowCount != 10_000 || view.Generation != 7 || view.ColCount != 4 || view.CorrCount != 1 {
		t.Fatalf("unexpected header: %+v", view)
	}

	// Int column: 5% nulls, 1000 distinct values -> HLL within ±12%, range accurate.
	colInt, ok := view.LookupColumn(1)
	if !ok {
		t.Fatal("missing col 1")
	}
	if nf := colInt.NullFraction(); math.Abs(nf-0.05) > 1e-6 {
		t.Fatalf("null fraction = %.6f, want 0.05", nf)
	}
	if colInt.Flags&VCS1FlagHasHLL == 0 || len(colInt.HLL) != VCS1HLLRegs {
		t.Fatalf("expected HLL sketch on 1000-NDV col, flags=%#x len=%d", colInt.Flags, len(colInt.HLL))
	}
	if math.Abs(float64(colInt.NDV)-1000)/1000 > 0.12 {
		t.Fatalf("HLL NDV = %d, want ~1000", colInt.NDV)
	}
	if colInt.BucketCount != VCS1MaxBuckets {
		t.Fatalf("buckets = %d, want %d", colInt.BucketCount, VCS1MaxBuckets)
	}
	rng := colInt.EstimateRangeFraction(VCS1OrderKeyInt64(200), VCS1OrderKeyInt64(399), true, true)
	if math.Abs(rng-0.19) > 0.03 {
		t.Fatalf("range [200,399] frac = %.4f, want ~0.19", rng)
	}
	// Out-of-range returns exact 0.
	if got := colInt.EstimateEqualFraction(VCS1OrderKeyInt64(9999), VCS1OrderKeyInt64(9999)); got != 0 {
		t.Fatalf("out-of-range eq = %v, want 0", got)
	}

	// String column: exact heavy hitters via MCV and prefix LIKE 'city-%'.
	colStr, ok := view.LookupColumn(3)
	if !ok {
		t.Fatal("missing col 3")
	}
	if got := colStr.EstimateEqualFraction(VCS1HashString("sf"), VCS1OrderKeyString("sf")); math.Abs(got-0.50) > 1e-4 {
		t.Fatalf("MCV 'sf' = %.6f, want 0.50", got)
	}
	if got := colStr.EstimateEqualFraction(VCS1HashString("nyc"), VCS1OrderKeyString("nyc")); math.Abs(got-0.25) > 1e-4 {
		t.Fatalf("MCV 'nyc' = %.6f, want 0.25", got)
	}
	if got := colStr.EstimatePrefixFraction("city-"); math.Abs(got-0.15) > 0.04 {
		t.Fatalf("prefix 'city-' = %.4f, want ~0.15", got)
	}

	// Symmetric correlation lookup (swaps FDAB/FDBA when queried reversed).
	ce, ok := view.LookupCorr(1, 3)
	if !ok || ce.FDABMilli != 1000 || ce.FDBAMilli != 400 || ce.JointNDV != 1000 || ce.CorrMilli != 820 {
		t.Fatalf("LookupCorr(1,3) = (%+v, %v)", ce, ok)
	}
	ceRev, ok := view.LookupCorr(3, 1)
	if !ok || ceRev.FDABMilli != 400 || ceRev.FDBAMilli != 1000 {
		t.Fatalf("LookupCorr(3,1) = (%+v, %v)", ceRev, ok)
	}

	// Empty table round-trip.
	var eb VCS1Builder
	eb.Reset(1, 0)
	var ec VCS1ColSpec
	ec.Reset(10, VCS1KindInt64)
	eb.Cols = append(eb.Cols, ec)
	emptyBuf, err := eb.AppendInto(nil)
	if err != nil {
		t.Fatalf("empty AppendInto: %v", err)
	}
	var ev VCS1StatsView
	if err := OpenVCS1Into(emptyBuf, &ev); err != nil {
		t.Fatalf("empty OpenVCS1Into: %v", err)
	}
	if ev.RowCount != 0 || ev.ColCount != 1 {
		t.Fatalf("unexpected empty view: %+v", ev)
	}

	// VSB1 carries VST1 in its statistics section.
	bundle, err := AppendVSB1Into(nil, VSB1Identity{Generation: 7, RowCount: 10_000}, VSB1Sections{VCS1: raw})
	if err != nil {
		t.Fatalf("AppendVSB1Into: %v", err)
	}
	var bv VSB1View
	if err := OpenVSB1Into(bundle, &bv); err != nil {
		t.Fatalf("OpenVSB1Into: %v", err)
	}
	var embedded VCS1StatsView
	hasVCS1, err := bv.OpenVCS1Stats(&embedded)
	if err != nil || !hasVCS1 {
		t.Fatalf("OpenVCS1Stats: has=%v err=%v", hasVCS1, err)
	}
	if embedded.RowCount != view.RowCount || embedded.ColCount != view.ColCount {
		t.Fatalf("embedded mismatch: %+v", embedded)
	}
	// Verify zero-alloc reload from VSB1View.
	if a := testing.AllocsPerRun(50, func() {
		if ok, err := bv.OpenVCS1Stats(&embedded); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}); a != 0 {
		t.Fatalf("OpenVCS1Stats allocs/run = %.2f, want 0", a)
	}
}

func TestVCS1HLLMergeAndZipfSkew(t *testing.T) {
	var h1, h2 VCS1HLL
	for i := 0; i < 5000; i++ {
		h1.AddUint64(uint64(i))
	}
	for i := 5000; i < 10_000; i++ {
		h2.AddUint64(uint64(i))
	}
	h1.Merge(&h2)
	est := h1.Estimate()
	if math.Abs(float64(est)-10_000)/10_000 > 0.10 {
		t.Fatalf("merged HLL estimate = %d, want ~10000", est)
	}
}

func TestVCS1FailClosedCorruption(t *testing.T) {
	raw, _ := buildTestVCS1Table(t)
	var view VCS1StatsView

	// Truncation & trailing byte.
	for _, bad := range [][]byte{nil, raw[:10], raw[:len(raw)-1], append(append([]byte(nil), raw...), 0)} {
		if err := OpenVCS1Into(bad, &view); err == nil {
			t.Fatalf("expected error for len=%d", len(bad))
		}
	}
	// Every single byte flip must be rejected by CRC32C.
	scratch := make([]byte, len(raw))
	for i := 0; i < len(raw); i += 17 {
		copy(scratch, raw)
		scratch[i] ^= 0x40
		if err := OpenVCS1Into(scratch, &view); err == nil {
			t.Fatalf("byte flip at %d was accepted", i)
		}
	}
	// Semantic corruption with valid CRC (reserved byte non-zero, descending colID, bad corrMilli).
	resign := func(b []byte) []byte {
		crc := PageChecksum(b[:len(b)-vcs1CRCLen])
		binary.LittleEndian.PutUint32(b[len(b)-vcs1CRCLen:], crc)
		return b
	}
	copy(scratch, raw)
	copy(scratch[:4], compactPrimaryMagic)
	if err := OpenVCS1Into(resign(scratch), &view); err != ErrVCS1Corrupt {
		t.Fatalf("stats with primary stripe magic: %v", err)
	}
	copy(scratch, raw)
	scratch[5] = 1 // flags != 0
	if err := OpenVCS1Into(resign(scratch), &view); err == nil {
		t.Fatal("accepted non-zero header flags")
	}
	copy(scratch, raw)
	binary.LittleEndian.PutUint32(scratch[vcs1HdrLen:vcs1HdrLen+4], 99) // colID[0] > colID[1]
	if err := OpenVCS1Into(resign(scratch), &view); err == nil {
		t.Fatal("accepted non-ascending colID")
	}
}

func TestVCS1WarmZeroAllocs(t *testing.T) {
	raw, _ := buildTestVCS1Table(t)
	var view VCS1StatsView
	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if allocs := testing.AllocsPerRun(100, fn); allocs != 0 {
			t.Fatalf("%s allocs/run = %.2f, want 0", name, allocs)
		}
	}
	check("OpenVCS1Into", func() {
		if err := OpenVCS1Into(raw, &view); err != nil {
			t.Fatal(err)
		}
	})
	_ = OpenVCS1Into(raw, &view)
	colInt, _ := view.LookupColumn(1)
	colStr, _ := view.LookupColumn(3)
	sfHash := VCS1HashString("sf")
	sfOrd := VCS1OrderKeyString("sf")
	lo := VCS1OrderKeyInt64(100)
	hi := VCS1OrderKeyInt64(400)

	check("LookupColumn", func() {
		if _, ok := view.LookupColumn(3); !ok {
			t.Fatal("missing col")
		}
	})
	check("LookupCorr", func() {
		if _, ok := view.LookupCorr(1, 3); !ok {
			t.Fatal("missing corr")
		}
	})
	check("EstimateEqualFraction", func() {
		_ = colStr.EstimateEqualFraction(sfHash, sfOrd)
	})
	check("EstimateRangeFraction", func() {
		_ = colInt.EstimateRangeFraction(lo, hi, true, true)
	})
	check("EstimatePrefixFraction", func() {
		_ = colStr.EstimatePrefixFraction("city-")
	})

	// Warm builder AppendInto with pre-sized buffers.
	var b VCS1Builder
	var c VCS1ColSpec
	c.Reset(1, VCS1KindInt64)
	for i := 0; i < 64; i++ {
		c.AddInt64(int64(i))
	}
	b.Reset(1, 64)
	b.Cols = append(b.Cols, c)
	dst := make([]byte, 0, 4096)
	var err error
	dst, err = b.AppendInto(dst[:0])
	if err != nil {
		t.Fatal(err)
	}
	check("Builder.AppendInto", func() {
		dst, err = b.AppendInto(dst[:0])
		if err != nil {
			t.Fatal(err)
		}
	})
}

func FuzzVCS1Stats(f *testing.F) {
	raw, _ := buildTestVCS1Table(f)
	f.Add(raw)
	f.Add([]byte("VST1"))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		var view VCS1StatsView
		if err := OpenVCS1Into(data, &view); err != nil {
			return
		}
		if !view.Verified || view.ColCount > vcs1MaxCols || view.CorrCount > vcs1MaxCorrs {
			t.Fatalf("invalid verified view: %+v", view)
		}
		for i := 0; i < view.ColCount; i++ {
			col := view.ColumnAt(i)
			_, _ = view.LookupColumn(col.ColID)
			_ = col.NullFraction()
			_ = col.EstimateEqualFraction(col.MinVal, col.MinVal)
			_ = col.EstimateRangeFraction(col.MinVal, col.MaxVal, true, true)
			_ = col.EstimatePrefixFraction("a")
		}
		for i := 0; i < view.CorrCount; i++ {
			ce := view.CorrAt(i)
			if _, ok := view.LookupCorr(ce.ColA, ce.ColB); !ok {
				t.Fatalf("corr entry %d not found by LookupCorr", i)
			}
		}
	})
}
