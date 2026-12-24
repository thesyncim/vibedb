package pipe

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
)

func TestCompressedExecFORDeltaParityAndZeroAllocs(t *testing.T) {
	rng := rand.New(rand.NewPCG(101, 202))

	// Empty input.
	res, sel, err := EvalFORDeltaRangeSumInto(nil, 0, 100, nil, true)
	if err != nil || res.Count != 0 || res.Sum != 0 || len(sel) != 0 {
		t.Fatalf("empty: got (%+v, %v, %v)", res, sel, err)
	}

	// Single constant block, unaligned bit widths 1..23, negative bases, and near-MaxInt64 bounds.
	var blocks []FORDeltaBlock
	var oracle []int64
	widths := []int{0, 1, 3, 5, 7, 9, 11, 13, 17, 23}
	for bi, w := range widths {
		n := 13 + bi*11
		vals := make([]int64, n)
		base := int64(bi*1000 - 4000)
		maxD := uint64(1) << uint(w)
		for i := range vals {
			if w == 0 {
				vals[i] = base
			} else {
				vals[i] = base + int64(rng.Uint64N(maxD))
			}
		}
		blocks = append(blocks, PackFORDeltaBlock(vals))
		oracle = append(oracle, vals...)
	}

	// Verify UnpackFORDeltaBlocks round-trip.
	unpacked, err := UnpackFORDeltaBlocks(blocks, nil)
	if err != nil {
		t.Fatalf("unpack: %v", err)
	}
	if len(unpacked) != len(oracle) {
		t.Fatalf("unpack len %d != %d", len(unpacked), len(oracle))
	}
	for i := range oracle {
		if unpacked[i] != oracle[i] {
			t.Fatalf("unpack[%d] = %d, want %d", i, unpacked[i], oracle[i])
		}
	}

	// Compare across disjoint, full, single-block, partial, and inverted ranges.
	ranges := [][2]int64{
		{100, 50},           // empty (lo > hi)
		{-100_000, -50_000}, // all skipped
		{-100_000, 100_000}, // all fast
		{-4000, -4000},      // constant block match
		{-2500, 2500},       // mixed skip / fast / partial
		{1000, 1020},        // narrow partial
		{math.MinInt64, -1}, // extreme lower bound
		{0, math.MaxInt64},  // extreme upper bound
	}
	selBuf := make([]uint32, 0, len(oracle))
	for _, rg := range ranges {
		lo, hi := rg[0], rg[1]
		var wantCnt, wantSum int64
		var wantSel []uint32
		if lo <= hi {
			for i, v := range oracle {
				if v >= lo && v <= hi {
					wantCnt++
					wantSum += v
					wantSel = append(wantSel, uint32(i))
				}
			}
		}
		got, gotSel, err := EvalFORDeltaRangeSumInto(blocks, lo, hi, selBuf, true)
		if err != nil {
			t.Fatalf("range [%d,%d]: %v", lo, hi, err)
		}
		if got.Overflow || got.Count != wantCnt || got.Sum != wantSum || len(gotSel) != len(wantSel) {
			t.Fatalf("range [%d,%d]: got (%+v, len=%d), want (cnt=%d sum=%d len=%d)",
				lo, hi, got, len(gotSel), wantCnt, wantSum, len(wantSel))
		}
		for i := range wantSel {
			if gotSel[i] != wantSel[i] {
				t.Fatalf("range [%d,%d] sel[%d] = %d, want %d", lo, hi, i, gotSel[i], wantSel[i])
			}
		}
		// Aggregate-only must agree identically.
		gotAgg, _, err := EvalFORDeltaRangeSumInto(blocks, lo, hi, nil, false)
		if err != nil || gotAgg != got {
			t.Fatalf("range [%d,%d] agg mismatch: %+v vs %+v (%v)", lo, hi, gotAgg, got, err)
		}
	}

	// Fail-closed validation.
	bad := FORDeltaBlock{BitWidth: 64, RowCount: 1}
	if _, _, err := EvalFORDeltaRangeSumInto([]FORDeltaBlock{bad}, 0, 1, nil, false); err != ErrInvalidFORBlock {
		t.Fatalf("expected ErrInvalidFORBlock, got %v", err)
	}
	trunc := FORDeltaBlock{BitWidth: 10, RowCount: 16, Codes: []uint64{1}}
	if _, _, err := EvalFORDeltaRangeSumInto([]FORDeltaBlock{trunc}, 0, 100, nil, false); err != ErrInvalidFORBlock {
		t.Fatalf("expected ErrInvalidFORBlock for truncated, got %v", err)
	}

	// Warm zero-alloc gate.
	var sink int64
	if allocs := testing.AllocsPerRun(200, func() {
		r, s, err := EvalFORDeltaRangeSumInto(blocks, -2500, 2500, selBuf, true)
		if err != nil {
			t.Fatal(err)
		}
		sink += r.Sum + int64(len(s))
	}); allocs != 0 {
		t.Fatalf("EvalFORDeltaRangeSumInto warm allocs = %.2f, want 0", allocs)
	}
	_ = sink
}

func TestCompressedExecRLEOverflowAndZeroAllocs(t *testing.T) {
	// Empty & all-null.
	if r := EvalRLEAgg(nil); r.HasValue || r.Count != 0 {
		t.Fatalf("empty RLE: %+v", r)
	}
	if r := EvalRLEAgg([]RLEValRun{{Val: 9, RunLen: 5, Null: true}, {Val: 1, RunLen: 0}}); r.HasValue {
		t.Fatalf("all-null RLE: %+v", r)
	}

	// Cancelling extremes: +MaxInt64 + -MaxInt64 == 0 with NO overflow!
	cancelling := []RLEValRun{
		{Val: math.MaxInt64, RunLen: 1},
		{Val: -math.MaxInt64, RunLen: 1},
	}
	if r := EvalRLEAgg(cancelling); !r.HasValue || r.Overflow || r.Sum != 0 || r.Count != 2 || r.Min != -math.MaxInt64 || r.Max != math.MaxInt64 {
		t.Fatalf("cancelling RLE: %+v", r)
	}

	// True overflow detected.
	ovfRuns := []RLEValRun{
		{Val: math.MaxInt64, RunLen: 2},
	}
	if r := EvalRLEAgg(ovfRuns); !r.Overflow {
		t.Fatalf("expected overflow: %+v", r)
	}
	if _, _, ovf := EvalRLEFilterSum(ovfRuns, 0, math.MaxInt64); !ovf {
		t.Fatal("expected filtered overflow")
	}

	// Skewed parity vs expanded oracle.
	runs := []RLEValRun{
		{Val: -50, RunLen: 1000},
		{Val: 0, RunLen: 25, Null: true},
		{Val: 7, RunLen: 1},
		{Val: 42, RunLen: 5000},
		{Val: 1000, RunLen: 300},
	}
	gotAgg := EvalRLEAgg(runs)
	var cnt, sum, mn, mx int64
	has := false
	for _, r := range runs {
		if r.Null {
			continue
		}
		for range r.RunLen {
			cnt++
			sum += r.Val
			if !has || r.Val < mn {
				mn = r.Val
			}
			if !has || r.Val > mx {
				mx = r.Val
			}
			has = true
		}
	}
	if gotAgg.Count != cnt || gotAgg.Sum != sum || gotAgg.Min != mn || gotAgg.Max != mx || gotAgg.Overflow {
		t.Fatalf("RLE agg mismatch: got %+v want cnt=%d sum=%d min=%d max=%d", gotAgg, cnt, sum, mn, mx)
	}
	fc, fs, fovf := EvalRLEFilterSum(runs, 0, 100)
	if fovf || fc != 5001 || fs != 7+42*5000 {
		t.Fatalf("RLE filter mismatch: (%d, %d, %v)", fc, fs, fovf)
	}

	// Warm zero-alloc gates.
	var sink int64
	if allocs := testing.AllocsPerRun(200, func() {
		a := EvalRLEAgg(runs)
		c, s, _ := EvalRLEFilterSum(runs, 0, 100)
		sink += a.Sum + c + s
	}); allocs != 0 {
		t.Fatalf("RLE warm allocs = %.2f, want 0", allocs)
	}
	_ = sink
}

func TestCompressedExecDictAndGroupZeroAllocs(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 13))
	vocab := [][]byte{
		[]byte("/api/v1/orders"),
		[]byte("/api/v1/users"),
		[]byte("/api/v2/events"),
		[]byte("/health"),
		[]byte("/metrics"),
	}
	const N = 4096
	raw := make([][]byte, N)
	vals := make([]int64, N)
	nulls := make([]uint64, (N+63)>>6)
	for i := range raw {
		if i%37 == 0 {
			nulls[i>>6] |= uint64(1) << (uint(i) & 63)
			continue
		}
		raw[i] = vocab[rng.IntN(len(vocab))]
		vals[i] = int64(rng.IntN(1000) - 200)
	}
	dc := BuildDictColumn(raw, nulls)
	var bs DictBitset
	sel := make([]uint32, 0, N)

	// Eq hit & miss.
	checkEq := func(target []byte) {
		t.Helper()
		got := EvalDictEqFilter(dc, target, &bs, sel)
		var want []uint32
		for i, r := range raw {
			if (nulls[i>>6]&(uint64(1)<<(uint(i)&63))) == 0 && bytes.Equal(r, target) {
				want = append(want, uint32(i))
			}
		}
		if len(got) != len(want) {
			t.Fatalf("Eq(%q) len=%d want=%d", target, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("Eq(%q)[%d]=%d want=%d", target, i, got[i], want[i])
			}
		}
	}
	checkEq([]byte("/api/v1/orders"))
	checkEq([]byte("/missing"))

	// Prefix hit (multi-code) & miss & all-match.
	for _, pfx := range [][]byte{[]byte("/api/v1/"), []byte("/api/"), []byte("/nope"), []byte("")} {
		got := EvalDictPrefixFilter(dc, pfx, &bs, sel)
		var want []uint32
		for i, r := range raw {
			if (nulls[i>>6]&(uint64(1)<<(uint(i)&63))) == 0 && bytes.HasPrefix(r, pfx) {
				want = append(want, uint32(i))
			}
		}
		if len(got) != len(want) {
			t.Fatalf("Prefix(%q) len=%d want=%d", pfx, len(got), len(want))
		}
	}

	// IN filter.
	targets := [][]byte{[]byte("/health"), []byte("/metrics"), []byte("/missing")}
	gotIn := EvalDictInFilter(dc, targets, &bs, sel)
	var wantIn int
	for i, r := range raw {
		if (nulls[i>>6]&(uint64(1)<<(uint(i)&63))) == 0 && (bytes.Equal(r, targets[0]) || bytes.Equal(r, targets[1])) {
			wantIn++
		}
	}
	if len(gotIn) != wantIn {
		t.Fatalf("In len=%d want=%d", len(gotIn), wantIn)
	}

	// GroupBy parity.
	var sc DictGroupScratch
	gotGrp := EvalDictGroupSumInto(dc.Codes, vals, nulls, dc.Card(), &sc)
	ref := make(map[uint32]GroupAgg)
	for i := 0; i < N; i++ {
		if (nulls[i>>6] & (uint64(1) << (uint(i) & 63))) != 0 {
			continue
		}
		c := dc.Codes[i]
		g, ok := ref[c]
		if !ok {
			ref[c] = GroupAgg{Key: int64(c), Count: 1, Sum: vals[i], Min: vals[i], Max: vals[i]}
		} else {
			g.Count++
			g.Sum += vals[i]
			g.Min = min(g.Min, vals[i])
			g.Max = max(g.Max, vals[i])
			ref[c] = g
		}
	}
	if len(gotGrp) != len(ref) {
		t.Fatalf("group count %d != %d", len(gotGrp), len(ref))
	}
	for _, g := range gotGrp {
		w := ref[uint32(g.Key)]
		if g != w {
			t.Fatalf("group %d mismatch: got %+v want %+v", g.Key, g, w)
		}
	}

	// Warm zero-alloc gates.
	var sink int64
	if allocs := testing.AllocsPerRun(200, func() {
		sel = EvalDictEqFilter(dc, vocab[0], &bs, sel)
		sel = EvalDictPrefixFilter(dc, []byte("/api/v1/"), &bs, sel)
		sel = EvalDictInFilter(dc, targets, &bs, sel)
		grps := EvalDictGroupSumInto(dc.Codes, vals, nulls, dc.Card(), &sc)
		sink += int64(len(sel) + len(grps))
	}); allocs != 0 {
		t.Fatalf("Dict operators warm allocs = %.2f, want 0", allocs)
	}
	_ = sink
}

func TestCompressedExecFDPushdownAndZeroAllocs(t *testing.T) {
	// col_a (country): 0=US, 1=CA, 2=DE, 3=FR
	// col_b (currency): 0=USD, 1=CAD, 2=EUR
	const N = 2048
	parent := make([]uint32, N)
	actualB := make([]uint32, N)
	fdMap := []uint32{0, 1, 2, 2}
	var resRows, resCodes []uint32
	for i := 0; i < N; i++ {
		a := uint32(i % 4)
		parent[i] = a
		b := fdMap[a]
		// Residuals override both miss->match and match->miss, plus NULL.
		switch i % 101 {
		case 0:
			b = 2 // override to EUR
		case 17:
			b = 0 // override to USD
		case 31:
			b = FDNullCode
		}
		actualB[i] = b
		if b != fdMap[a] {
			resRows = append(resRows, uint32(i))
			resCodes = append(resCodes, b)
		}
	}

	fdExact := &FDMapping{ParentCodes: parent, Map: fdMap, CardB: 3}
	fdSoft := &FDMapping{ParentCodes: parent, Map: fdMap, ResidualRows: resRows, ResidualCodes: resCodes, CardB: 3}
	var sc FDFilterScratch
	sel := make([]uint32, 0, N)

	// Exact FD parity.
	gotExact, err := EvalFDFilterInto(fdExact, []uint32{2}, &sc, sel)
	if err != nil {
		t.Fatal(err)
	}
	var wantExact int
	for _, a := range parent {
		if fdMap[a] == 2 {
			wantExact++
		}
	}
	if len(gotExact) != wantExact {
		t.Fatalf("exact FD len=%d want=%d", len(gotExact), wantExact)
	}

	// Soft FD parity (single target + IN target + missing target).
	for _, targets := range [][]uint32{{2}, {0, 2}, {99}} {
		got, err := EvalFDFilterInto(fdSoft, targets, &sc, sel)
		if err != nil {
			t.Fatal(err)
		}
		var want []uint32
		for i, b := range actualB {
			if b == FDNullCode {
				continue
			}
			for _, tc := range targets {
				if b == tc {
					want = append(want, uint32(i))
					break
				}
			}
		}
		if len(got) != len(want) {
			t.Fatalf("soft FD %v len=%d want=%d", targets, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("soft FD %v [%d]=%d want=%d", targets, i, got[i], want[i])
			}
		}
	}

	// Unsorted residuals fail closed.
	badFD := &FDMapping{ParentCodes: parent, Map: fdMap, ResidualRows: []uint32{10, 5}, ResidualCodes: []uint32{0, 1}, CardB: 3}
	if _, err := EvalFDFilterInto(badFD, []uint32{0}, &sc, sel); err != ErrInvalidFDMapping {
		t.Fatalf("expected ErrInvalidFDMapping, got %v", err)
	}

	// Warm zero-alloc gate.
	targets := []uint32{2}
	var sink int
	if allocs := testing.AllocsPerRun(200, func() {
		var err error
		sel, err = EvalFDFilterInto(fdSoft, targets, &sc, sel)
		if err != nil {
			t.Fatal(err)
		}
		sink += len(sel)
	}); allocs != 0 {
		t.Fatalf("EvalFDFilterInto warm allocs = %.2f, want 0", allocs)
	}
	_ = sink
}

func BenchmarkCompressedDomainVsDecompress(b *testing.B) {
	const N = 262_144 // 256K rows
	rng := rand.New(rand.NewPCG(20261224, 42))

	// 1. FOR-delta blocks (256 blocks × 1024 rows, ~80% disjoint, ~15% full, ~5% partial).
	const blockRows = 1024
	numBlocks := N / blockRows
	blocks := make([]FORDeltaBlock, numBlocks)
	for bi := 0; bi < numBlocks; bi++ {
		vals := make([]int64, blockRows)
		base := int64(bi * 1000)
		for i := range vals {
			vals[i] = base + int64(rng.IntN(900))
		}
		blocks[bi] = PackFORDeltaBlock(vals)
	}
	lo, hi := int64(100_500), int64(145_500)
	unpackBuf := make([]int64, 0, N)

	b.Run("FORDelta/decompress_then_eval", func(b *testing.B) {
		var sink int64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			vals, _ := UnpackFORDeltaBlocks(blocks, unpackBuf)
			var cnt, sum int64
			for _, v := range vals {
				if v >= lo && v <= hi {
					cnt++
					sum += v
				}
			}
			sink += cnt + sum
		}
		ceBenchSink = sink
	})
	b.Run("FORDelta/compressed_exec", func(b *testing.B) {
		var sink int64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			r, _, _ := EvalFORDeltaRangeSumInto(blocks, lo, hi, nil, false)
			sink += r.Count + r.Sum
		}
		ceBenchSink = sink
	})

	// 2. RLE (256K rows collapsed into 256 runs of 1024 rows).
	runs := make([]RLEValRun, 256)
	rawRLE := make([]int64, 0, N)
	for i := range runs {
		v := int64(i * 10)
		runs[i] = RLEValRun{Val: v, RunLen: 1024}
		for range 1024 {
			rawRLE = append(rawRLE, v)
		}
	}
	b.Run("RLEAgg/decompress_scan", func(b *testing.B) {
		var sink int64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var sum int64
			mn, mx := rawRLE[0], rawRLE[0]
			for _, v := range rawRLE {
				sum += v
				if v < mn {
					mn = v
				}
				if v > mx {
					mx = v
				}
			}
			sink += sum + mn + mx
		}
		ceBenchSink = sink
	})
	b.Run("RLEAgg/compressed_O_runs", func(b *testing.B) {
		var sink int64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			r := EvalRLEAgg(runs)
			sink += r.Sum + r.Min + r.Max
		}
		ceBenchSink = sink
	})

	// 3. Dict prefix LIKE '/api/v1/%'.
	vocab := make([][]byte, 32)
	for i := range vocab {
		if i < 4 {
			vocab[i] = []byte(fmt.Sprintf("/api/v1/endpoint_%02d/resource", i))
		} else {
			vocab[i] = []byte(fmt.Sprintf("/api/v2/service_%02d/handler", i))
		}
	}
	rawStr := make([][]byte, N)
	for i := range rawStr {
		rawStr[i] = vocab[rng.IntN(len(vocab))]
	}
	dc := BuildDictColumn(rawStr, nil)
	prefix := []byte("/api/v1/")
	var bs DictBitset
	sel := make([]uint32, 0, N)

	b.Run("DictPrefix/decode_strings", func(b *testing.B) {
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := sel[:0]
			for r, c := range dc.Codes {
				if bytes.HasPrefix(dc.Entry(c), prefix) {
					out = append(out, uint32(r))
				}
			}
			sink += len(out)
		}
		ceBenchSink = int64(sink)
	})
	b.Run("DictPrefix/code_bitset", func(b *testing.B) {
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			sel = EvalDictPrefixFilter(dc, prefix, &bs, sel)
			sink += len(sel)
		}
		ceBenchSink = int64(sink)
	})

	// 4. FD functional-dependency pushdown (1% residuals).
	parent := make([]uint32, N)
	actualB := make([]uint32, N)
	fdMap := []uint32{0, 1, 2, 2, 3, 3, 4, 5}
	var resRows, resCodes []uint32
	for i := 0; i < N; i++ {
		a := uint32(rng.IntN(len(fdMap)))
		parent[i] = a
		bb := fdMap[a]
		if i%100 == 0 {
			bb = (bb + 1) % 6
			resRows = append(resRows, uint32(i))
			resCodes = append(resCodes, bb)
		}
		actualB[i] = bb
	}
	fd := &FDMapping{ParentCodes: parent, Map: fdMap, ResidualRows: resRows, ResidualCodes: resCodes, CardB: 6}
	var fsc FDFilterScratch
	targets := []uint32{2}

	b.Run("FDFilter/scan_col_b", func(b *testing.B) {
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := sel[:0]
			for r, c := range actualB {
				if c == 2 {
					out = append(out, uint32(r))
				}
			}
			sink += len(out)
		}
		ceBenchSink = int64(sink)
	})
	b.Run("FDFilter/pushdown_parent", func(b *testing.B) {
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			sel, _ = EvalFDFilterInto(fd, targets, &fsc, sel)
			sink += len(sel)
		}
		ceBenchSink = int64(sink)
	})
}

var ceBenchSink int64
