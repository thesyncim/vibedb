package query

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func bruteLeafSummary(rows []int64) CubeLeafSummary {
	if len(rows) == 0 {
		return EmptyCubeLeafSummary()
	}
	out := EmptyCubeLeafSummary()
	for _, v := range rows {
		s := CubeLeafSummary{
			Count: 1,
			Sum:   cubeI64To128(v),
			SumSq: cubeI64Square(v),
			Min:   v,
			Max:   v,
		}
		out = out.Merge(s)
	}
	return out
}

func TestVAC1ExactParityEdgeAndOverflowCases(t *testing.T) {
	// Include extreme int64 values that overflow int64 sum and u128 sumSq.
	leaves := [][]int64{
		{math.MaxInt64, math.MaxInt64},
		{math.MinInt64, math.MinInt64},
		{},
		{-50, -25, 0, 25, 50},
		{1000000000, 1000000000, 1000000000},
		{math.MaxInt64, math.MaxInt64, math.MaxInt64, math.MaxInt64},
		{-7},
		{math.MinInt64, math.MaxInt64},
	}
	sums := make([]CubeLeafSummary, len(leaves))
	for i, rows := range leaves {
		sums[i] = bruteLeafSummary(rows)
	}
	cube, err := BuildAlgebraicCubeIndex(sums)
	if err != nil {
		t.Fatalf("BuildAlgebraicCubeIndex: %v", err)
	}

	// Verify exact parity over ALL (lo, hi) leaf ranges.
	for lo := range leaves {
		for hi := lo; hi < len(leaves); hi++ {
			got, err := cube.QueryLeaves(lo, hi)
			if err != nil {
				t.Fatalf("QueryLeaves(%d,%d): %v", lo, hi, err)
			}
			var flat []int64
			for k := lo; k <= hi; k++ {
				flat = append(flat, leaves[k]...)
			}
			want := bruteLeafSummary(flat)
			if got != want {
				t.Fatalf("range [%d,%d]: got %+v, want %+v", lo, hi, got, want)
			}
		}
	}

	// Leaf 0 overflows int64 sum cleanly.
	s0, _ := cube.QueryLeaves(0, 0)
	if _, ok := s0.SumInt64(); ok {
		t.Fatalf("expected SumInt64 overflow flag for 2*MaxInt64")
	}
	// Leaves [0, 1] cancel exactly to sum = -2.
	s01, _ := cube.QueryLeaves(0, 1)
	if v, ok := s01.SumInt64(); !ok || v != -2 {
		t.Fatalf("2*MaxInt64 + 2*MinInt64 = (%d,%v), want (-2,true)", v, ok)
	}
	// Constant leaf 4 has exact variance 0.
	s4, _ := cube.QueryLeaves(4, 4)
	if vp, ok := s4.VarPop(); !ok || vp != 0 {
		t.Fatalf("constant leaf VarPop = (%v,%v), want (0,true)", vp, ok)
	}
	// Leaf 3: {-50,-25,0,25,50}, mean=0, var_pop=6250/5=1250, stddev=sqrt(1250).
	s3, _ := cube.QueryLeaves(3, 3)
	if mean, ok := s3.Avg(); !ok || mean != 0 {
		t.Fatalf("leaf 3 avg = (%v,%v), want (0,true)", mean, ok)
	}
	if vp, ok := s3.VarPop(); !ok || math.Abs(vp-1250.0) > 1e-9 {
		t.Fatalf("leaf 3 var_pop = (%v,%v), want 1250", vp, ok)
	}
	// Empty leaf 2 reports ok=false for avg/var/stddev.
	s2, _ := cube.QueryLeaves(2, 2)
	if _, ok := s2.Avg(); ok {
		t.Fatalf("empty leaf Avg returned ok=true")
	}
	if _, ok := s2.StddevPop(); ok {
		t.Fatalf("empty leaf StddevPop returned ok=true")
	}
	// Check QueryRange with partial boundaries + interior cube.
	qr, err := cube.QueryRange(2, 5,
		func() CubeLeafSummary { return bruteLeafSummary([]int64{10}) },
		func() CubeLeafSummary { return bruteLeafSummary([]int64{20}) },
	)
	if err != nil {
		t.Fatalf("QueryRange: %v", err)
	}
	interior, _ := cube.QueryLeaves(3, 4)
	wantQR := bruteLeafSummary([]int64{10, 20}).Merge(interior)
	if qr != wantQR {
		t.Fatalf("QueryRange mismatch: got %+v, want %+v", qr, wantQR)
	}
}

func TestVAC1InlineIncrementalMaintenanceAndWireRoundTrip(t *testing.T) {
	const numLeaves = 64
	cube, err := NewAlgebraicCubeIndex(numLeaves)
	if err != nil {
		t.Fatalf("NewAlgebraicCubeIndex: %v", err)
	}
	ref := make([][]int64, numLeaves)
	rng := rand.New(rand.NewPCG(7, 13))

	for step := range 1000 {
		idx := rng.IntN(numLeaves)
		switch rng.IntN(5) {
		case 0:
			if len(ref[idx]) == 0 {
				continue
			}
			pos := rng.IntN(len(ref[idx]))
			oldVal := ref[idx][pos]
			ref[idx] = slices.Delete(ref[idx], pos, pos+1)
			needRescan, err := cube.DeleteRow(idx, oldVal)
			if err != nil {
				t.Fatalf("step %d DeleteRow: %v", step, err)
			}
			if needRescan {
				if err := cube.SetLeaf(idx, bruteLeafSummary(ref[idx])); err != nil {
					t.Fatalf("step %d SetLeaf rescan: %v", step, err)
				}
			}
		case 1:
			if len(ref[idx]) == 0 {
				continue
			}
			pos := rng.IntN(len(ref[idx]))
			oldVal := ref[idx][pos]
			newVal := rng.Int64N(200000) - 100000
			ref[idx][pos] = newVal
			needRescan, err := cube.UpdateRow(idx, oldVal, newVal)
			if err != nil {
				t.Fatalf("step %d UpdateRow: %v", step, err)
			}
			if needRescan {
				if err := cube.SetLeaf(idx, bruteLeafSummary(ref[idx])); err != nil {
					t.Fatalf("step %d SetLeaf rescan: %v", step, err)
				}
			}
		default:
			val := rng.Int64N(200000) - 100000
			ref[idx] = append(ref[idx], val)
			if err := cube.InsertRow(idx, val); err != nil {
				t.Fatalf("step %d InsertRow: %v", step, err)
			}
		}

		if step%50 == 0 {
			lo := rng.IntN(numLeaves)
			hi := lo + rng.IntN(numLeaves-lo)
			got, err := cube.QueryLeaves(lo, hi)
			if err != nil {
				t.Fatalf("QueryLeaves: %v", err)
			}
			var want CubeLeafSummary = EmptyCubeLeafSummary()
			for k := lo; k <= hi; k++ {
				want = want.Merge(bruteLeafSummary(ref[k]))
			}
			if got != want {
				t.Fatalf("step %d range [%d,%d] mismatch: got %+v, want %+v", step, lo, hi, got, want)
			}
		}
	}

	// VAC1 wire round-trip + fail-closed corruption tests.
	wire, err := cube.MarshalVAC1Into(nil)
	if err != nil {
		t.Fatalf("MarshalVAC1Into: %v", err)
	}
	reopened, err := NewAlgebraicCubeIndex(0)
	if err != nil {
		t.Fatalf("NewAlgebraicCubeIndex(0): %v", err)
	}
	if err := OpenVAC1Into(reopened, wire); err != nil {
		t.Fatalf("OpenVAC1Into: %v", err)
	}
	fullGot, _ := reopened.QueryLeaves(0, numLeaves-1)
	fullWant, _ := cube.QueryLeaves(0, numLeaves-1)
	if fullGot != fullWant {
		t.Fatalf("reopened full range mismatch: %+v vs %+v", fullGot, fullWant)
	}

	// Corruption / bounds checks.
	if err := OpenVAC1Into(reopened, wire[:10]); err != ErrVAC1Corrupt {
		t.Fatalf("truncation: got %v, want ErrVAC1Corrupt", err)
	}
	badHdr := slices.Clone(wire)
	badHdr[8] ^= 1
	if err := OpenVAC1Into(reopened, badHdr); err != ErrVAC1Corrupt {
		t.Fatalf("header flip: got %v, want ErrVAC1Corrupt", err)
	}
	badPay := slices.Clone(wire)
	badPay[vac1HdrLen+5] ^= 0x40
	if err := OpenVAC1Into(reopened, badPay); err != ErrVAC1Corrupt {
		t.Fatalf("payload flip: got %v, want ErrVAC1Corrupt", err)
	}
	if _, err := cube.QueryLeaves(-1, 5); err != ErrVAC1Bounds {
		t.Fatalf("neg lo: got %v, want ErrVAC1Bounds", err)
	}
	if _, err := cube.QueryLeaves(10, 5); err != ErrVAC1Bounds {
		t.Fatalf("inverted range: got %v, want ErrVAC1Bounds", err)
	}
}

func TestVAC1ZeroAllocsWarm(t *testing.T) {
	cube, err := NewAlgebraicCubeIndex(4096)
	if err != nil {
		t.Fatalf("NewAlgebraicCubeIndex: %v", err)
	}
	for i := range 4096 {
		_ = cube.InsertRow(i, int64(i*3-1000))
	}
	wire := make([]byte, 0, vac1HdrLen+4096*vac1LeafWireBytes+vac1TrailerLen)
	wire, err = cube.MarshalVAC1Into(wire[:0])
	if err != nil {
		t.Fatalf("MarshalVAC1Into: %v", err)
	}
	reopen, _ := NewAlgebraicCubeIndex(4096)
	if err := OpenVAC1Into(reopen, wire); err != nil {
		t.Fatalf("OpenVAC1Into: %v", err)
	}

	if a := alloctest.PerRun(200, func() {
		_, _ = cube.QueryLeaves(17, 3981)
	}); a != 0 {
		t.Fatalf("QueryLeaves allocs = %v, want 0", a)
	}
	if a := alloctest.PerRun(200, func() {
		_ = cube.InsertRow(1024, 42)
		_, _ = cube.UpdateRow(1024, 42, 99)
		_, _ = cube.DeleteRow(1024, 99)
	}); a != 0 {
		t.Fatalf("Insert/Update/Delete allocs = %v, want 0", a)
	}
	if a := alloctest.PerRun(20, func() {
		wire, _ = cube.MarshalVAC1Into(wire[:0])
		_ = OpenVAC1Into(reopen, wire)
	}); a != 0 {
		t.Fatalf("Marshal/Open allocs = %v, want 0", a)
	}
}

func BenchmarkVAC1Cube(b *testing.B) {
	for _, n := range []int{10_000, 100_000} {
		leaves := make([]CubeLeafSummary, n)
		for i := range n {
			leaves[i] = CubeLeafSummary{
				Count: 65536,
				Sum:   cubeI64To128(int64(i) * 1000),
				SumSq: cubeI64Square(int64(i)),
				Min:   int64(i),
				Max:   int64(i + 65535),
			}
		}
		cube, err := BuildAlgebraicCubeIndex(leaves)
		if err != nil {
			b.Fatal(err)
		}
		name := "10k"
		if n == 100_000 {
			name = "100k"
		}
		b.Run("QueryRange_"+name, func(b *testing.B) {
			var sink uint64
			for i := range b.N {
				lo := (i * 131) % (n / 2)
				hi := lo + (n / 2) - 1
				s, _ := cube.QueryLeaves(lo, hi)
				sink += s.Count
			}
			_ = sink
		})
		b.Run("UpdateInline_"+name, func(b *testing.B) {
			for i := range b.N {
				idx := (i * 1009) % n
				_ = cube.InsertRow(idx, int64(i))
			}
		})
	}
}
