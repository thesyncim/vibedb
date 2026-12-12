package rangeidx

import (
	"testing"
)

func TestZeroAllocParseAndFormat(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping zero-alloc assertions under -race")
	}

	samples := [][]byte{
		[]byte("[2020-01-01,2024-06-30)"),
		[]byte("[2020-01-01,2024-06-30]"),
		[]byte("(2020-01-01,2024-06-30)"),
		[]byte("[2020-01-01,)"),
		[]byte("(,2024-06-30)"),
		[]byte("(,)"),
		[]byte("empty"),
		[]byte(`["2020-01-01","2024-06-30")`),
	}
	dateBytes := []byte("2024-06-30")
	buf := make([]byte, 0, 64)

	var sinkR DateRange
	var sinkD int32
	var sinkErr error

	check := func(name string, fn func()) {
		t.Helper()
		allocs := testing.AllocsPerRun(100, fn)
		if allocs != 0 {
			t.Errorf("%s allocated %v allocs/op, want 0", name, allocs)
		}
	}

	check("ParseDate", func() {
		sinkD, sinkErr = ParseDate(dateBytes)
	})
	check("FormatDateAppend", func() {
		buf = FormatDateAppend(buf[:0], sinkD)
	})

	for _, raw := range samples {
		raw := raw
		r, err := ParseDateRange(raw)
		if err != nil {
			t.Fatalf("ParseDateRange(%q): %v", raw, err)
		}
		check("ParseDateRange_"+string(raw), func() {
			sinkR, sinkErr = ParseDateRange(raw)
		})
		check("FormatAppend_"+string(raw), func() {
			buf = FormatAppend(buf[:0], r)
		})
	}
	_, _, _, _ = sinkR, sinkD, sinkErr, buf
}

func TestZeroAllocSIMDKernelsAndGlobalRangeIndex(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping zero-alloc assertions under -race")
	}

	globalIdx, _, queryDay, queryRange := buildLexSimplexDataset(4096, 1024)
	// Also test with active delta + tombstones on top of compacted base.
	globalIdx.Insert(999_001, DateRange{Lower: queryDay - 10, Upper: queryDay + 10})
	globalIdx.Delete(10)

	dst := make([]uint64, 0, 4096)
	adjRange := DateRange{Lower: queryRange.Upper, Upper: queryRange.Upper + 365}

	check := func(name string, fn func()) {
		t.Helper()
		// Warm up.
		fn()
		allocs := testing.AllocsPerRun(100, fn)
		if allocs != 0 {
			t.Errorf("%s allocated %v allocs/op, want 0", name, allocs)
		}
	}

	check("RangeIndex.LookupPointInto", func() {
		dst = globalIdx.LookupPointInto(queryDay, dst)
	})
	check("RangeIndex.LookupOverlapInto", func() {
		dst = globalIdx.LookupOverlapInto(queryRange, dst)
	})
	check("RangeIndex.LookupContainedByInto", func() {
		dst = globalIdx.LookupContainedByInto(queryRange, dst)
	})
	check("RangeIndex.LookupContainsRangeInto", func() {
		dst = globalIdx.LookupContainsRangeInto(DateRange{Lower: queryDay, Upper: queryDay + 1}, dst)
	})
	check("RangeIndex.LookupAdjacentInto", func() {
		dst = globalIdx.LookupAdjacentInto(adjRange, dst)
	})

	// Compacted state zero-alloc verification.
	globalIdx.Compact()
	check("RangeIndex.Compact.LookupPointInto", func() {
		dst = globalIdx.LookupPointInto(queryDay, dst)
	})
	check("RangeIndex.Compact.LookupOverlapInto", func() {
		dst = globalIdx.LookupOverlapInto(queryRange, dst)
	})
	_ = dst
}

func TestZeroAllocPartitionedRangeIndex(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping zero-alloc assertions under -race")
	}

	_, partIdx, queryDay, queryRange := buildLexSimplexDataset(10_000, 3_000)

	hotKey := []byte("diploma:000010/art:005")
	missKey := []byte("diploma:999999/art:999")
	noConflictRange := DateRange{Lower: 25000, Upper: 26000}
	conflictRange := DateRange{Lower: queryDay - 10, Upper: queryDay + 10}
	dst := make([]uint64, 0, 128)

	var sinkID uint64
	var sinkOK bool

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		allocs := testing.AllocsPerRun(100, fn)
		if allocs != 0 {
			t.Errorf("%s allocated %v allocs/op, want 0", name, allocs)
		}
	}

	// Test BOTH compacted arena AND mutated overflow paths, plus non-disjoint SIMD path.
	for _, state := range []string{"compacted_arena", "overflow_disjoint", "overflow_overlapping"} {
		switch state {
		case "compacted_arena":
			partIdx.Compact()
		case "overflow_disjoint":
			_ = partIdx.InsertChecked(hotKey, 8_888_888, DateRange{Lower: 28000, Upper: 28500})
		case "overflow_overlapping":
			partIdx.Insert(hotKey, 9_999_999, DateRange{Lower: queryDay - 5, Upper: queryDay + 5})
		}

		check(state+"/CheckExclude_NoConflict", func() {
			sinkID, sinkOK = partIdx.CheckExclude(hotKey, noConflictRange, 0)
		})
		check(state+"/CheckExclude_Conflict", func() {
			sinkID, sinkOK = partIdx.CheckExclude(hotKey, conflictRange, 0)
		})
		check(state+"/CheckExclude_MissKey", func() {
			sinkID, sinkOK = partIdx.CheckExclude(missKey, conflictRange, 0)
		})
		check(state+"/LookupPointInto", func() {
			dst = partIdx.LookupPointInto(hotKey, queryDay, dst)
		})
		check(state+"/LookupOverlapInto", func() {
			dst = partIdx.LookupOverlapInto(hotKey, queryRange, dst)
		})
		check(state+"/LookupContainedByInto", func() {
			dst = partIdx.LookupContainedByInto(hotKey, DateRange{Lower: 0, Upper: 30000}, dst)
		})
		check(state+"/LookupContainsRangeInto", func() {
			dst = partIdx.LookupContainsRangeInto(hotKey, DateRange{Lower: queryDay, Upper: queryDay + 1}, dst)
		})
		check(state+"/LookupAdjacentInto", func() {
			dst = partIdx.LookupAdjacentInto(hotKey, queryRange, dst)
		})
	}
	_, _, _ = sinkID, sinkOK, dst
}
