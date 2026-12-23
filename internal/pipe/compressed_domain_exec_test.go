package pipe

import (
	"fmt"
	"math"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"testing"
)

func compressedExecRaceEnabled() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func TestRLEGroupAndValParityAndZeroAllocs(t *testing.T) {
	// Empty input.
	var sc RLEGroupScratch
	if got := RLEGroupSumCountMinMaxInto(nil, &sc); len(got) != 0 {
		t.Fatalf("empty RLEGroup len=%d want 0", len(got))
	}
	if _, has := RLESumCountMinMaxInto(nil); has {
		t.Fatalf("empty RLEVal has=true want false")
	}

	// Single row + zero-len + NULL + negative + MinInt64/MaxInt64 wrap parity.
	runs := []RLEGroupRun{
		{GroupCode: 3, Val: 10, RunLen: 1},
		{GroupCode: 3, Val: 999, RunLen: 0},
		{GroupCode: 3, Val: 777, RunLen: 5, Null: true},
		{GroupCode: 0, Val: math.MinInt64, RunLen: 3},
		{GroupCode: 0, Val: math.MaxInt64, RunLen: 2},
		{GroupCode: 120, Val: -42, RunLen: 100},
		{GroupCode: 3, Val: -5, RunLen: 4},
	}
	got := RLEGroupSumCountMinMaxInto(runs, &sc)
	want := make(map[int64]GroupAgg)
	var vRuns []RLEValRun
	var wantAll GroupAgg
	hasAll := false
	for _, r := range runs {
		vRuns = append(vRuns, RLEValRun{Val: r.Val, RunLen: r.RunLen, Null: r.Null})
		if r.Null {
			continue
		}
		for range r.RunLen {
			k := int64(r.GroupCode)
			ag, ok := want[k]
			if !ok {
				want[k] = GroupAgg{Key: k, Count: 1, Sum: r.Val, Min: r.Val, Max: r.Val}
			} else {
				ag.Count++
				ag.Sum += r.Val
				if r.Val < ag.Min {
					ag.Min = r.Val
				}
				if r.Val > ag.Max {
					ag.Max = r.Val
				}
				want[k] = ag
			}
			if !hasAll {
				wantAll = GroupAgg{Count: 1, Sum: r.Val, Min: r.Val, Max: r.Val}
				hasAll = true
			} else {
				wantAll.Count++
				wantAll.Sum += r.Val
				if r.Val < wantAll.Min {
					wantAll.Min = r.Val
				}
				if r.Val > wantAll.Max {
					wantAll.Max = r.Val
				}
			}
		}
	}
	if len(got) != len(want) {
		t.Fatalf("RLEGroup len=%d want=%d", len(got), len(want))
	}
	for _, g := range got {
		if w, ok := want[g.Key]; !ok || w != g {
			t.Fatalf("RLEGroup key=%d got=%+v want=%+v", g.Key, g, w)
		}
	}
	gotAll, gotHas := RLESumCountMinMaxInto(vRuns)
	if !gotHas || gotAll != wantAll {
		t.Fatalf("RLEVal got=(%+v,%v) want=(%+v,%v)", gotAll, gotHas, wantAll, hasAll)
	}

	if compressedExecRaceEnabled() {
		return
	}
	if a := testing.AllocsPerRun(20, func() {
		_ = RLEGroupSumCountMinMaxInto(runs, &sc)
	}); a != 0 {
		t.Fatalf("RLEGroupSumCountMinMaxInto warm allocs=%v want 0", a)
	}
}

func TestDictDomainEquiJoinParityAndZeroAllocs(t *testing.T) {
	var sc DictJoinScratch
	// Empty cases.
	if p := DictDomainEquiJoinInto(nil, nil, -1, nil, nil, -1, &sc); len(p) != 0 {
		t.Fatalf("empty dict join got %d pairs", len(p))
	}

	// Dictionaries with duplicate entries, NULL entries, and unmatched keys.
	leftDict := [][]byte{
		[]byte("__NULL__"), // 0 (null)
		[]byte("alpha"),    // 1
		[]byte("beta"),     // 2
		[]byte("gamma"),    // 3
		[]byte("alpha"),    // 4 (duplicate spelling of alpha)
		[]byte("leftOnly"), // 5
	}
	rightDict := [][]byte{
		[]byte("rightOnly"), // 0
		[]byte("beta"),      // 1
		[]byte("alpha"),     // 2
		[]byte("__NULL__"),  // 3 (null)
		[]byte("gamma"),     // 4
	}
	leftCodes := []uint32{0, 1, 2, 4, 5, 1, 3, 2}
	rightCodes := []uint32{0, 1, 2, 3, 4, 2, 99} // 99 = out-of-range code ignored

	gotPairs := DictDomainEquiJoinInto(leftDict, leftCodes, 0, rightDict, rightCodes, 3, &sc)
	gotCnt := DictDomainEquiJoinCountInto(leftDict, leftCodes, 0, rightDict, rightCodes, 3, &sc)

	var wantPairs []JoinPair
	for ri, rc := range rightCodes {
		if int(rc) >= len(rightDict) || int(rc) == 3 {
			continue
		}
		rs := string(rightDict[rc])
		for li, lc := range leftCodes {
			if int(lc) >= len(leftDict) || int(lc) == 0 {
				continue
			}
			if string(leftDict[lc]) == rs {
				wantPairs = append(wantPairs, JoinPair{BuildRow: uint32(li), ProbeRow: uint32(ri)})
			}
		}
	}
	cmpPair := func(a, b JoinPair) int {
		if a.ProbeRow != b.ProbeRow {
			if a.ProbeRow < b.ProbeRow {
				return -1
			}
			return 1
		}
		if a.BuildRow < b.BuildRow {
			return -1
		}
		if a.BuildRow > b.BuildRow {
			return 1
		}
		return 0
	}
	gotSorted := slices.Clone(gotPairs)
	slices.SortFunc(gotSorted, cmpPair)
	slices.SortFunc(wantPairs, cmpPair)
	if !slices.Equal(gotSorted, wantPairs) {
		t.Fatalf("DictDomainEquiJoin mismatch:\n  got =%v\n  want=%v", gotSorted, wantPairs)
	}
	if gotCnt != uint64(len(wantPairs)) {
		t.Fatalf("DictDomainEquiJoinCount=%d want=%d", gotCnt, len(wantPairs))
	}

	if compressedExecRaceEnabled() {
		return
	}
	if a := testing.AllocsPerRun(20, func() {
		_ = DictDomainEquiJoinInto(leftDict, leftCodes, 0, rightDict, rightCodes, 3, &sc)
	}); a != 0 {
		t.Fatalf("DictDomainEquiJoinInto warm allocs=%v want 0", a)
	}
	if a := testing.AllocsPerRun(20, func() {
		_ = DictDomainEquiJoinCountInto(leftDict, leftCodes, 0, rightDict, rightCodes, 3, &sc)
	}); a != 0 {
		t.Fatalf("DictDomainEquiJoinCountInto warm allocs=%v want 0", a)
	}
}

func TestFORRangeSumCountParityAndZeroAllocs(t *testing.T) {
	rng := rand.New(rand.NewPCG(4242, 9999))
	const n = 4096
	u16 := make([]uint16, n)
	u32 := make([]uint32, n)
	nulls := make([]uint64, (n+63)>>6)
	for i := range n {
		u16[i] = uint16(rng.IntN(50000))
		u32[i] = uint32(rng.IntN(200000))
		if rng.IntN(7) == 0 {
			nulls[i>>6] |= 1 << (uint(i) & 63)
		}
	}

	bases := []int64{0, 1_000_000, -100_000, math.MinInt64, math.MaxInt64 - 500_000}
	for _, base := range bases {
		boundPairs := [][2]int64{
			{base, base + 10},
			{base + 100, base + 40000},
			{math.MinInt64, math.MaxInt64},
			{base + 500, base + 100}, // lo > hi -> full skip
			{base - 10, base - 1},    // strictly below base -> full skip
		}
		if base < math.MaxInt64-100000 {
			boundPairs = append(boundPairs, [2]int64{base + 100000, base + 200000})
		}
		if base > math.MinInt64+1000 {
			boundPairs = append(boundPairs, [2]int64{base - 1000, base + 500})
		}
		for _, bp := range boundPairs {
			lo, hi := bp[0], bp[1]
			for _, nm := range [][]uint64{nil, nulls} {
				// u16 parity
				got16 := FORRangeSumCountU16Into(u16, base, nm, lo, hi)
				var want16 FORRangeResult
				for i, c := range u16 {
					if isFORRowNull(nm, i) {
						continue
					}
					v := base + int64(c)
					if v >= lo && v <= hi {
						if !want16.HasValue {
							want16.Min, want16.Max, want16.HasValue = v, v, true
						} else {
							if v < want16.Min {
								want16.Min = v
							}
							if v > want16.Max {
								want16.Max = v
							}
						}
						want16.Count++
						want16.Sum += v
					}
				}
				if got16.HasValue != want16.HasValue || got16.Count != want16.Count ||
					got16.Sum != want16.Sum || got16.Min != want16.Min || got16.Max != want16.Max {
					t.Fatalf("FOR u16 base=%d [%d,%d] nulls=%v mismatch: got=%+v want=%+v",
						base, lo, hi, nm != nil, got16, want16)
				}

				// u32 parity
				got32 := FORRangeSumCountU32Into(u32, base, nm, lo, hi)
				var want32 FORRangeResult
				for i, c := range u32 {
					if isFORRowNull(nm, i) {
						continue
					}
					v := base + int64(c)
					if v >= lo && v <= hi {
						if !want32.HasValue {
							want32.Min, want32.Max, want32.HasValue = v, v, true
						} else {
							if v < want32.Min {
								want32.Min = v
							}
							if v > want32.Max {
								want32.Max = v
							}
						}
						want32.Count++
						want32.Sum += v
					}
				}
				if got32.HasValue != want32.HasValue || got32.Count != want32.Count ||
					got32.Sum != want32.Sum || got32.Min != want32.Min || got32.Max != want32.Max {
					t.Fatalf("FOR u32 base=%d [%d,%d] nulls=%v mismatch: got=%+v want=%+v",
						base, lo, hi, nm != nil, got32, want32)
				}
			}
		}
	}

	if compressedExecRaceEnabled() {
		return
	}
	if a := testing.AllocsPerRun(20, func() {
		_ = FORRangeSumCountU16Into(u16, 1000, nil, 1500, 30000)
	}); a != 0 {
		t.Fatalf("FORRangeSumCountU16Into warm allocs=%v want 0", a)
	}
	if a := testing.AllocsPerRun(20, func() {
		_ = FORRangeSumCountU32Into(u32, 1000, nulls, 1500, 100000)
	}); a != 0 {
		t.Fatalf("FORRangeSumCountU32Into warm allocs=%v want 0", a)
	}
}

var benchSinkU64 uint64
var benchSinkFOR FORRangeResult

func BenchmarkCompressedDomain1M(b *testing.B) {
	const rows = 1_000_000

	// 1. RLE-direct GROUP BY vs uncompressed 1M-row FastRadixGroupSumInto (avg run len = 1000 -> 1000 runs).
	const runLen = 1000
	numRuns := rows / runLen
	runs := make([]RLEGroupRun, numRuns)
	rawKeys := make([]int64, rows)
	rawVals := make([]int64, rows)
	rng := rand.New(rand.NewPCG(101, 202))
	for i := range numRuns {
		g := uint32(rng.IntN(64))
		v := int64(rng.IntN(1000) - 200)
		runs[i] = RLEGroupRun{GroupCode: g, Val: v, RunLen: runLen}
		base := i * runLen
		for j := range runLen {
			rawKeys[base+j] = int64(g)
			rawVals[base+j] = v
		}
	}
	var rleSc RLEGroupScratch
	var radixSc FastRadixScratch
	_ = RLEGroupSumCountMinMaxInto(runs, &rleSc)
	_ = FastRadixGroupSumInto(rawKeys, rawVals, &radixSc)

	b.Run("RLE_GroupBy_Uncompressed_1M", func(b *testing.B) {
		for range b.N {
			_ = FastRadixGroupSumInto(rawKeys, rawVals, &radixSc)
		}
	})
	b.Run("RLE_GroupBy_Direct_1000runs", func(b *testing.B) {
		for range b.N {
			_ = RLEGroupSumCountMinMaxInto(runs, &rleSc)
		}
	})

	// 2. Dictionary-domain equi-join count vs string hash-join (1M right x 64k left, 512 distinct strings).
	const (
		dictN  = 512
		leftN  = 65536
		rightN = rows
	)
	leftDict := make([][]byte, dictN)
	rightDict := make([][]byte, dictN)
	for i := range dictN {
		leftDict[i] = fmt.Appendf(nil, "tenant-region-key-%04d", i)
		rightDict[i] = fmt.Appendf(nil, "tenant-region-key-%04d", (i*7+3)%dictN)
	}
	leftCodes := make([]uint32, leftN)
	leftStrs := make([]string, leftN)
	for i := range leftN {
		c := uint32(rng.IntN(dictN))
		leftCodes[i] = c
		leftStrs[i] = string(leftDict[c])
	}
	rightCodes := make([]uint32, rightN)
	rightStrs := make([]string, rightN)
	for i := range rightN {
		c := uint32(rng.IntN(dictN))
		rightCodes[i] = c
		rightStrs[i] = string(rightDict[c])
	}
	var dictSc DictJoinScratch
	_ = DictDomainEquiJoinCountInto(leftDict, leftCodes, -1, rightDict, rightCodes, -1, &dictSc)

	b.Run("DictJoinCount_StringHashMap_1M", func(b *testing.B) {
		for range b.N {
			m := make(map[string]int64, dictN)
			for _, s := range leftStrs {
				m[s]++
			}
			var total uint64
			for _, s := range rightStrs {
				total += uint64(m[s])
			}
			benchSinkU64 = total
		}
	})
	b.Run("DictJoinCount_CodeDomain_1M", func(b *testing.B) {
		for range b.N {
			benchSinkU64 = DictDomainEquiJoinCountInto(leftDict, leftCodes, -1, rightDict, rightCodes, -1, &dictSc)
		}
	})

	// 3. FOR-base-shifted range filter+agg vs decoded int64 scan (1M rows).
	const base = int64(2026_0000)
	forCodes := make([]uint16, rows)
	decoded := make([]int64, rows)
	for i := range rows {
		c := uint16(rng.IntN(50000))
		forCodes[i] = c
		decoded[i] = base + int64(c)
	}
	lo, hi := base+5000, base+25000

	b.Run("FORRange_DecodedI64_1M", func(b *testing.B) {
		for range b.N {
			var cnt uint64
			var sum int64
			mn, mx := int64(math.MaxInt64), int64(math.MinInt64)
			for _, v := range decoded {
				if v >= lo && v <= hi {
					cnt++
					sum += v
					mn = min(mn, v)
					mx = max(mx, v)
				}
			}
			benchSinkU64 = cnt + uint64(sum+mn+mx)
		}
	})
	b.Run("FORRange_ShiftedU16_1M", func(b *testing.B) {
		for range b.N {
			benchSinkFOR = FORRangeSumCountU16Into(forCodes, base, nil, lo, hi)
		}
	})
}
