package codec

import (
	"encoding/binary"
	"errors"
	"math/bits"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

func condRaceEnabled() bool {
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

func verifyCondRoundTrip(t *testing.T, model *CondModel, cols [][]uint32, edgeIdx int) *CondColumn {
	t.Helper()
	e := &model.Edges[edgeIdx]
	var p0, p1 []uint32
	if e.ParentCount >= 1 {
		p0 = cols[e.Parent0]
	}
	if e.ParentCount == 2 {
		p1 = cols[e.Parent1]
	}
	cc, err := e.EncodeColumn(cols[edgeIdx], p0, p1)
	if err != nil {
		t.Fatalf("EncodeCondColumn(col %d): %v", edgeIdx, err)
	}
	// Wire round-trip via CNCD CRC32C frame.
	wire, err := cc.MarshalInto(nil)
	if err != nil {
		t.Fatalf("MarshalInto(col %d): %v", edgeIdx, err)
	}
	opened, err := OpenCondColumn(wire, e)
	if err != nil {
		t.Fatalf("OpenCondColumn(col %d): %v", edgeIdx, err)
	}
	// Bit-exact batch decode.
	got := opened.DecodeBatchInto(nil, p0, p1)
	if !slices.Equal(got, cols[edgeIdx]) {
		t.Fatalf("col %d batch decode mismatch", edgeIdx)
	}
	// Bit-exact O(1) point decode.
	for r := range len(cols[edgeIdx]) {
		var pv0, pv1 uint32
		if e.ParentCount >= 1 {
			pv0 = p0[r]
		}
		if e.ParentCount == 2 {
			pv1 = p1[r]
		}
		if v := opened.DecodeCodeAt(uint32(r), pv0, pv1); v != cols[edgeIdx][r] {
			t.Fatalf("col %d row %d point decode=%d want=%d", edgeIdx, r, v, cols[edgeIdx][r])
		}
	}
	// Exact FilterEq pushdown parity on every code value.
	var sel []uint32
	var tBuf []int32
	for target := range e.ChildCard {
		sel, tBuf = opened.FilterEqInto(sel[:0], target, p0, p1, tBuf)
		var want []uint32
		for r, v := range cols[edgeIdx] {
			if v == target {
				want = append(want, uint32(r))
			}
		}
		if !slices.Equal(sel, want) {
			t.Fatalf("col %d FilterEq(%d) mismatch: got=%d want=%d", edgeIdx, target, len(sel), len(want))
		}
	}
	return opened
}

func TestCondStrictFDZeroBitRank(t *testing.T) {
	const n = 8192
	rng := rand.New(rand.NewPCG(0xFD01, 0x2026))
	// country (0..15) -> currency (0..7) strict functional dependency.
	country := make([]uint32, n)
	currency := make([]uint32, n)
	fdMap := [16]uint32{0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7}
	for i := range n {
		c := uint32(rng.IntN(16))
		country[i] = c
		currency[i] = fdMap[c]
	}
	cols := [][]uint32{country, currency}
	cards := []uint32{16, 8}
	model, err := LearnCondModel(cols, cards, CondLearnOptions{Epoch: 7})
	if err != nil {
		t.Fatalf("LearnCondModel: %v", err)
	}
	e := &model.Edges[1]
	if e.ParentCount != 1 || e.Parent0 != 0 || e.BitWidth != 0 {
		t.Fatalf("expected strict FD country->currency with b*=0, got %+v", e)
	}
	cc := verifyCondRoundTrip(t, model, cols, 1)
	if cc.PayloadBitsPerRow() != 0 {
		t.Fatalf("strict FD payload bits/row=%.4f, want 0", cc.PayloadBitsPerRow())
	}
	if len(cc.Patches) != 0 {
		t.Fatalf("strict FD patches=%d, want 0", len(cc.Patches))
	}
}

func TestCondTwoParentClusterWithExceptions(t *testing.T) {
	const n = 16384
	rng := rand.New(rand.NewPCG(0xC102, 0x5678))
	// (region 0..3, tier 0..3) -> plan_code (0..15) with 98% concentration + 2% exceptions.
	region := make([]uint32, n)
	tier := make([]uint32, n)
	plan := make([]uint32, n)
	for i := range n {
		r := uint32(rng.IntN(4))
		tr := uint32(rng.IntN(4))
		region[i] = r
		tier[i] = tr
		dom := (r*4 + tr) % 16
		if rng.IntN(50) == 0 {
			plan[i] = uint32(rng.IntN(16))
		} else {
			plan[i] = dom
		}
	}
	cols := [][]uint32{region, tier, plan}
	cards := []uint32{4, 4, 16}
	model, err := LearnCondModel(cols, cards, CondLearnOptions{Epoch: 11})
	if err != nil {
		t.Fatalf("LearnCondModel: %v", err)
	}
	e := &model.Edges[2]
	if e.ParentCount != 2 || e.BitWidth >= 4 {
		t.Fatalf("expected 2-parent edge with b*<4, got parentCount=%d bw=%d", e.ParentCount, e.BitWidth)
	}
	cc := verifyCondRoundTrip(t, model, cols, 2)
	if cc.PayloadBitsPerRow() >= 2.5 {
		t.Fatalf("expected <2.5 bits/row payload on 2-parent cluster, got %.2f", cc.PayloadBitsPerRow())
	}
}

func TestCondRejectsIndependentUniform(t *testing.T) {
	const n = 8192
	rng := rand.New(rand.NewPCG(0xBEEF, 0xDEAD))
	cols := make([][]uint32, 4)
	cards := []uint32{8, 8, 8, 8}
	for c := range 4 {
		cols[c] = make([]uint32, n)
		for i := range n {
			cols[c][i] = uint32(rng.IntN(8))
		}
	}
	model, err := LearnCondModel(cols, cards, CondLearnOptions{Epoch: 3})
	if err != nil {
		t.Fatal(err)
	}
	for c := range 4 {
		if model.Edges[c].ParentCount != 0 {
			t.Fatalf("MDL must reject edge on independent uniform col %d, got parentCount=%d gain=%.2f",
				c, model.Edges[c].ParentCount, model.Edges[c].MDLGainBits)
		}
	}
}

func TestCondQueryHeatPenaltyKeepsHotColMarginal(t *testing.T) {
	const n = 8192
	rng := rand.New(rand.NewPCG(0x4EA7, 0x1111))
	a := make([]uint32, n)
	b := make([]uint32, n)
	for i := range n {
		v := uint32(rng.IntN(8))
		a[i] = v
		if rng.IntN(20) == 0 {
			b[i] = uint32(rng.IntN(8))
		} else {
			b[i] = v
		}
	}
	cols := [][]uint32{a, b}
	cards := []uint32{8, 8}
	// Without heat penalty, b conditions on a.
	mCold, err := LearnCondModel(cols, cards, CondLearnOptions{Epoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	if mCold.Edges[0].ParentCount == 0 && mCold.Edges[1].ParentCount == 0 {
		t.Fatal("expected correlation to be learned when heat penalty is 0")
	}
	// With high heat penalty on both columns, both stay marginal.
	mHot, err := LearnCondModel(cols, cards, CondLearnOptions{
		Epoch:           1,
		QueryHeatPenBit: []float64{10.0, 10.0},
	})
	if err != nil {
		t.Fatal(err)
	}
	if mHot.Edges[0].ParentCount != 0 || mHot.Edges[1].ParentCount != 0 {
		t.Fatalf("expected hot filter columns to stay marginal, got (%d,%d)",
			mHot.Edges[0].ParentCount, mHot.Edges[1].ParentCount)
	}
}

func TestCondFailClosedCorruptionCyclesAndDepth(t *testing.T) {
	// 1. Cycle detection.
	cyc := []CondEdge{
		{Child: 0, ParentCount: 1, Parent0: 1, ChildCard: 2},
		{Child: 1, ParentCount: 1, Parent0: 0, ChildCard: 2},
	}
	if err := validateDAG(cyc, cmdlMaxDepth); !errors.Is(err, ErrCondCycle) {
		t.Fatalf("expected ErrCondCycle, got %v", err)
	}
	// 2. Depth > 3 rejection.
	deep := []CondEdge{
		{Child: 0, ParentCount: 0, ChildCard: 2},
		{Child: 1, ParentCount: 1, Parent0: 0, ChildCard: 2},
		{Child: 2, ParentCount: 1, Parent0: 1, ChildCard: 2},
		{Child: 3, ParentCount: 1, Parent0: 2, ChildCard: 2},
		{Child: 4, ParentCount: 1, Parent0: 3, ChildCard: 2},
	}
	if err := validateDAG(deep, cmdlMaxDepth); !errors.Is(err, ErrCondDepth) {
		t.Fatalf("expected ErrCondDepth, got %v", err)
	}
	// 3. Valid model round-trip + CRC32C bit flips + truncation + trailing bytes.
	const n = 2048
	rng := rand.New(rand.NewPCG(0xF00D, 0xCAFE))
	c0 := make([]uint32, n)
	c1 := make([]uint32, n)
	for i := range n {
		c0[i] = uint32(rng.IntN(8))
		c1[i] = c0[i] % 4
	}
	model, err := LearnCondModel([][]uint32{c0, c1}, []uint32{8, 4}, CondLearnOptions{Epoch: 42})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := model.MarshalModelInto(nil)
	if err != nil {
		t.Fatalf("MarshalModelInto: %v", err)
	}
	opened, err := OpenCondModel(raw)
	if err != nil {
		t.Fatalf("OpenCondModel: %v", err)
	}
	if opened.Epoch != 42 || opened.Cols != 2 {
		t.Fatalf("opened metadata mismatch: epoch=%d cols=%d", opened.Epoch, opened.Cols)
	}
	if _, err := OpenCondModel(raw[:len(raw)-1]); err == nil {
		t.Fatal("expected error on truncated CMDL frame")
	}
	if _, err := OpenCondModel(append(append([]byte(nil), raw...), 0x55)); err == nil {
		t.Fatal("expected error on trailing byte")
	}
	mut := make([]byte, len(raw))
	for _, pos := range []int{0, 4, 8, 16, len(raw) / 2, len(raw) - 1} {
		copy(mut, raw)
		mut[pos] ^= 1
		if _, err := OpenCondModel(mut); err == nil {
			t.Fatalf("expected error for bit flip at byte %d", pos)
		}
	}
	// Valid CRC over bad version must fail closed.
	copy(mut, raw)
	mut[4] = 99
	binary.LittleEndian.PutUint32(mut[len(mut)-4:], crc32c.Checksum(mut[:len(mut)-4]))
	if _, err := OpenCondModel(mut); err == nil {
		t.Fatal("expected error for bad version with valid CRC")
	}
}

func makeMixed8ColSchema(n int) ([][]uint32, []uint32) {
	rng := rand.New(rand.NewPCG(0x8C01, 0x2026))
	// 0: country (16), 1: currency (8, FD<-country), 2: timezone (8, FD<-country)
	// 3: region (4), 4: tier (4), 5: plan (16, 98%<-region+tier)
	// 6: channel (8, 95%<-tier), 7: rand_bucket (16, independent uniform)
	cols := make([][]uint32, 8)
	for i := range 8 {
		cols[i] = make([]uint32, n)
	}
	cards := []uint32{16, 8, 8, 4, 4, 16, 8, 16}
	for i := range n {
		cty := uint32(rng.IntN(16))
		reg := uint32(rng.IntN(4))
		tr := uint32(rng.IntN(4))
		cols[0][i] = cty
		cols[1][i] = cty % 8
		cols[2][i] = (cty / 2) % 8
		cols[3][i] = reg
		cols[4][i] = tr
		if rng.IntN(50) == 0 {
			cols[5][i] = uint32(rng.IntN(16))
		} else {
			cols[5][i] = (reg*4 + tr) % 16
		}
		if rng.IntN(20) == 0 {
			cols[6][i] = uint32(rng.IntN(8))
		} else {
			cols[6][i] = tr * 2
		}
		cols[7][i] = uint32(rng.IntN(16))
	}
	return cols, cards
}

func TestCondZeroAllocsWarmAndWholeTableReport(t *testing.T) {
	const n = 16384
	cols, cards := makeMixed8ColSchema(n)
	model, err := LearnCondModel(cols, cards, CondLearnOptions{Epoch: 99})
	if err != nil {
		t.Fatal(err)
	}
	marginalBits := 0.0
	fdOnlyBits := 0.0
	condBits := 0.0
	for c := range 8 {
		mb := float64(bits.Len32(cards[c] - 1))
		marginalBits += mb
		cc := verifyCondRoundTrip(t, model, cols, c)
		cb := cc.PayloadBitsPerRow()
		condBits += cb
		if model.Edges[c].ParentCount > 0 && model.Edges[c].BitWidth == 0 && len(cc.Patches) == 0 {
			fdOnlyBits += 0
		} else {
			fdOnlyBits += mb
		}
	}
	t.Logf("8-col mixed schema (%d rows): marginal=%.2f b/row  FD-only=%.2f b/row  Cond=%.2f b/row (%.2fx vs marginal, %.2fx vs FD-only)",
		n, marginalBits, fdOnlyBits, condBits, marginalBits/condBits, fdOnlyBits/condBits)
	if condBits >= fdOnlyBits {
		t.Fatalf("expected Cond (%.2f) strictly smaller than FD-only (%.2f)", condBits, fdOnlyBits)
	}

	if condRaceEnabled() {
		return
	}
	// Verify 0.00 allocs/run warm on both point decode and batch decode.
	e := &model.Edges[5]
	p0 := cols[e.Parent0]
	var p1 []uint32
	if e.ParentCount == 2 {
		p1 = cols[e.Parent1]
	}
	cc, err := e.EncodeColumn(cols[5], p0, p1)
	if err != nil {
		t.Fatal(err)
	}
	var pv1 uint32
	if e.ParentCount == 2 {
		pv1 = p1[42]
	}
	dst := make([]uint32, n)
	if a := testing.AllocsPerRun(500, func() {
		_ = cc.DecodeCodeAt(42, p0[42], pv1)
	}); a != 0 {
		t.Fatalf("DecodeCodeAt warm allocs=%.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		dst = cc.DecodeBatchInto(dst[:0], p0, p1)
	}); a != 0 {
		t.Fatalf("DecodeBatchInto warm allocs=%.2f, want 0", a)
	}
}

func BenchmarkCond64k(b *testing.B) {
	const n = 65536
	cols, cards := makeMixed8ColSchema(n)
	model, err := LearnCondModel(cols, cards, CondLearnOptions{Epoch: 1})
	if err != nil {
		b.Fatal(err)
	}
	ePlan := &model.Edges[5]
	p0 := cols[ePlan.Parent0]
	var p1 []uint32
	if ePlan.ParentCount == 2 {
		p1 = cols[ePlan.Parent1]
	}
	ccCond, err := ePlan.EncodeColumn(cols[5], p0, p1)
	if err != nil {
		b.Fatal(err)
	}
	eMarg := CondEdge{Child: 5, ChildCard: cards[5], BitWidth: uint8(bits.Len32(cards[5] - 1)), Parent0: cmdlNoParent, Parent1: cmdlNoParent}
	ccMarg, err := eMarg.EncodeColumn(cols[5], nil, nil)
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("plan_code (64k): marginal=%.2f b/row  cond=%.2f b/row (bw=%d, patches=%d, parents=%d)",
		ccMarg.PayloadBitsPerRow(), ccCond.PayloadBitsPerRow(), ccCond.BitWidth, len(ccCond.Patches), ccCond.ParentCount)

	dst := make([]uint32, n)
	var sel []uint32
	var tBuf []int32
	b.Run("decode_point_cond", func(b *testing.B) {
		b.ReportAllocs()
		var sum uint32
		for i := range b.N {
			r := uint32(i & (n - 1))
			var pv1 uint32
			if ccCond.ParentCount == 2 {
				pv1 = p1[r]
			}
			sum += ccCond.DecodeCodeAt(r, p0[r], pv1)
		}
		_ = sum
	})
	b.Run("decode_batch_cond", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			dst = ccCond.DecodeBatchInto(dst[:0], p0, p1)
		}
	})
	b.Run("decode_batch_marginal", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			dst = ccMarg.DecodeBatchInto(dst[:0], nil, nil)
		}
	})
	b.Run("filter_eq_cond", func(b *testing.B) {
		sel, tBuf = ccCond.FilterEqInto(sel[:0], 7, p0, p1, tBuf)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			sel, tBuf = ccCond.FilterEqInto(sel[:0], 7, p0, p1, tBuf)
		}
	})
	b.Run("filter_eq_marginal", func(b *testing.B) {
		sel, tBuf = ccMarg.FilterEqInto(sel[:0], 7, nil, nil, tBuf)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			sel, tBuf = ccMarg.FilterEqInto(sel[:0], 7, nil, nil, tBuf)
		}
	})
}

func TestCondLearnPoolBounds(t *testing.T) {
	sc := condLearnScratch{
		margEnt:   make([]float64, cmdlMaxCols+1),
		margOrder: make([]uint32, condPoolMaxCodes+1),
		tbl:       make([]uint32, 4, 16),
	}
	if !sc.resetForPool() || sc.margEnt != nil || sc.margOrder != nil || len(sc.tbl) != 0 || cap(sc.tbl) != 16 {
		t.Fatal("unexpected conditional model scratch retention")
	}
}
