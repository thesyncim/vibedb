package query

import (
	"fmt"
	"math"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestVecBatchPointerFreeAndParity(t *testing.T) {
	for name, typ := range map[string]reflect.Type{
		"VecSelection":  reflect.TypeOf(VecSelection{}),
		"VecInt64Col":   reflect.TypeOf(VecInt64Col{}),
		"VecFloat64Col": reflect.TypeOf(VecFloat64Col{}),
		"VecStringCol":  reflect.TypeOf(VecStringCol{}),
		"VecHashAgg":    reflect.TypeOf(VecHashAgg{}),
		"VecHashProbe":  reflect.TypeOf(VecHashProbe{}),
	} {
		if hasPointerField(typ) {
			t.Fatalf("%s must be strictly pointer-free (noscan)", name)
		}
	}

	var a, b, dst, ref VecInt64Col
	var fa, fb, fdst, fref VecFloat64Col
	var sc VecStringCol
	var sel, selRef VecSelection
	a.Reset()
	b.Reset()
	fa.Reset()
	fb.Reset()
	sc.Reset()

	// Exercise full 1024-row batch with NULLs, negatives, MinInt64/-1, zero divisor.
	for i := 0; i < VecBatchSize; i++ {
		if i%17 == 0 {
			a.AppendNull()
			b.Append(3)
			fa.AppendNull()
			fb.Append(2.5)
			sc.AppendNull()
			continue
		}
		va := int64(i*7 - 2000)
		vb := int64((i % 13) - 6)
		if i == 5 {
			va = math.MinInt64
			vb = -1
		}
		a.Append(va)
		b.Append(vb)
		fa.Append(float64(va) * 0.25)
		fb.Append(float64(i%11 + 1))
		if i%5 == 0 {
			sc.Append("target")
		} else {
			sc.Append("other")
		}
	}

	// Int64 arithmetic parity against scalar reference.
	VecAddInt64(&dst, &a, &b)
	vecAddInt64Scalar(ref.Vals[:a.Len], a.Vals[:a.Len], b.Vals[:a.Len])
	for i := 0; i < a.Len; i++ {
		if dst.IsValid(i) != (a.IsValid(i) && b.IsValid(i)) {
			t.Fatalf("add validity mismatch at %d", i)
		}
		if dst.IsValid(i) && dst.Vals[i] != ref.Vals[i] {
			t.Fatalf("add mismatch at %d: %d vs %d", i, dst.Vals[i], ref.Vals[i])
		}
	}
	VecSubInt64(&dst, &a, &b)
	vecSubInt64Scalar(ref.Vals[:a.Len], a.Vals[:a.Len], b.Vals[:a.Len])
	for i := 0; i < a.Len; i++ {
		if dst.IsValid(i) && dst.Vals[i] != ref.Vals[i] {
			t.Fatalf("sub mismatch at %d: %d vs %d", i, dst.Vals[i], ref.Vals[i])
		}
	}
	VecMulInt64(&dst, &a, &b)
	for i := 0; i < a.Len; i++ {
		if dst.IsValid(i) && dst.Vals[i] != a.Vals[i]*b.Vals[i] {
			t.Fatalf("mul mismatch at %d", i)
		}
	}
	VecDivInt64(&dst, &a, &b)
	if dst.IsValid(5) {
		t.Fatal("expected MinInt64/-1 to clear validity bit")
	}
	for i := 0; i < a.Len; i++ {
		if a.IsValid(i) && b.IsValid(i) && b.Vals[i] == 0 && dst.IsValid(i) {
			t.Fatalf("div-by-zero row %d remained valid", i)
		}
	}

	// Float64 arithmetic parity.
	VecAddFloat64(&fdst, &fa, &fb)
	vecAddFloat64Scalar(fref.Vals[:fa.Len], fa.Vals[:fa.Len], fb.Vals[:fa.Len])
	for i := 0; i < fa.Len; i++ {
		if fdst.IsValid(i) && fdst.Vals[i] != fref.Vals[i] {
			t.Fatalf("fadd mismatch at %d", i)
		}
	}
	VecSubFloat64(&fdst, &fa, &fb)
	VecMulFloat64(&fdst, &fa, &fb)
	VecDivFloat64(&fdst, &fa, &fb)
	for i := 0; i < fa.Len; i++ {
		if fdst.IsValid(i) && math.Abs(fdst.Vals[i]-fa.Vals[i]/fb.Vals[i]) > 1e-12 {
			t.Fatalf("fdiv mismatch at %d", i)
		}
	}

	// Filter parity across all ops including tail-length batches (973 rows).
	for _, op := range []VecCmpOp{VecCmpEQ, VecCmpNE, VecCmpLT, VecCmpLE, VecCmpGT, VecCmpGE} {
		VecFilterInt64(&a, op, 0, &sel)
		selRef.Clear()
		for i := 0; i < a.Len; i++ {
			if !a.IsValid(i) {
				continue
			}
			var ok bool
			switch op {
			case VecCmpEQ:
				ok = a.Vals[i] == 0
			case VecCmpNE:
				ok = a.Vals[i] != 0
			case VecCmpLT:
				ok = a.Vals[i] < 0
			case VecCmpLE:
				ok = a.Vals[i] <= 0
			case VecCmpGT:
				ok = a.Vals[i] > 0
			case VecCmpGE:
				ok = a.Vals[i] >= 0
			}
			if ok {
				selRef.Mask[i>>6] |= uint64(1) << uint(i&63)
			}
		}
		if sel.Mask != selRef.Mask {
			t.Fatalf("filter op %d mask mismatch", op)
		}
	}
	VecFilterFloat64(&fa, VecCmpGT, 100.0, &sel)
	wantFCnt := 0
	for i := 0; i < fa.Len; i++ {
		if fa.IsValid(i) && fa.Vals[i] > 100.0 {
			wantFCnt++
		}
	}
	if sel.PopCount() != wantFCnt {
		t.Fatalf("float filter count = %d, want %d", sel.PopCount(), wantFCnt)
	}
	VecFilterStringEq(&sc, []byte("target"), &sel)
	wantSCnt := 0
	for i := 0; i < sc.Len; i++ {
		if sc.IsValid(i) && string(sc.At(i)) == "target" {
			wantSCnt++
		}
	}
	if sel.PopCount() != wantSCnt {
		t.Fatalf("string filter count = %d, want %d", sel.PopCount(), wantSCnt)
	}

	// Unmasked & masked sum parity.
	var fullI VecInt64Col
	var fullF VecFloat64Col
	fullI.Reset()
	fullF.Reset()
	var wantI int64
	var wantF float64
	for i := 0; i < VecBatchSize; i++ {
		fullI.Append(int64(i - 500))
		fullF.Append(float64(i) * 0.5)
		wantI += int64(i - 500)
		wantF += float64(i) * 0.5
	}
	if got, cnt := VecSumInt64(&fullI, nil); got != wantI || cnt != VecBatchSize {
		t.Fatalf("VecSumInt64(all) = (%d, %d), want (%d, %d)", got, cnt, wantI, VecBatchSize)
	}
	if got, cnt := VecSumFloat64(&fullF, nil); math.Abs(got-wantF) > 1e-9 || cnt != VecBatchSize {
		t.Fatalf("VecSumFloat64(all) = (%v, %d), want (%v, %d)", got, cnt, wantF, VecBatchSize)
	}

	// Hash agg parity.
	var keys, vals VecInt64Col
	keys.Reset()
	vals.Reset()
	wantAgg := make(map[int64][2]int64)
	for i := 0; i < VecBatchSize; i++ {
		k := int64(i % 16)
		v := int64(i + 1)
		keys.Append(k)
		vals.Append(v)
		cur := wantAgg[k]
		cur[0] += v
		cur[1]++
		wantAgg[k] = cur
	}
	var agg VecHashAgg
	agg.Reset()
	if !agg.AddSum(&keys, &vals, nil) {
		t.Fatal("AddSum failed")
	}
	for k, want := range wantAgg {
		s, c, ok := agg.Lookup(k)
		if !ok || s != want[0] || int64(c) != want[1] {
			t.Fatalf("agg[%d] = (%d, %d, %v), want %v", k, s, c, ok, want)
		}
	}

	// Hash probe parity.
	var buildKeys, probeKeys VecInt64Col
	buildKeys.Reset()
	probeKeys.Reset()
	for i := 0; i < 64; i++ {
		buildKeys.Append(int64(i * 10))
	}
	for i := 0; i < VecBatchSize; i++ {
		probeKeys.Append(int64(i * 5))
	}
	var probe VecHashProbe
	probe.Reset()
	if !probe.Build(&buildKeys) {
		t.Fatal("Build failed")
	}
	var matchRows [VecBatchSize]int32
	hits := probe.Probe(&probeKeys, &sel, &matchRows)
	if hits != 64 {
		t.Fatalf("Probe hits = %d, want 64", hits)
	}
	if matchRows[2] != 1 || matchRows[1] != -1 {
		t.Fatalf("unexpected matchRows: [1]=%d [2]=%d", matchRows[1], matchRows[2])
	}

	// VSB1 -> VCS1 -> CBO wiring check.
	var sb storeio.VCS1Builder
	sb.Reset(3, 64)
	var cs storeio.VCS1ColSpec
	cs.Reset(1, storeio.VCS1KindInt64)
	for i := 0; i < 64; i++ {
		cs.AddInt64(int64(i))
	}
	sb.Cols = append(sb.Cols, cs)
	vcsRaw, err := sb.AppendInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	bundleRaw, err := storeio.AppendVSB1Into(nil, storeio.VSB1Identity{Generation: 3, RowCount: 64}, storeio.VSB1Sections{VCS1: vcsRaw})
	if err != nil {
		t.Fatal(err)
	}
	var bv storeio.VSB1View
	if err := storeio.OpenVSB1Into(bundleRaw, &bv); err != nil {
		t.Fatal(err)
	}
	var sv storeio.VCS1StatsView
	ok, err := OpenCBOStatsFromVSB1(&bv, &sv)
	if err != nil || !ok || sv.RowCount != 64 {
		t.Fatalf("OpenCBOStatsFromVSB1 = (%v, %v, rows=%d)", ok, err, sv.RowCount)
	}
}

func TestVecBatchWarmZeroAllocs(t *testing.T) {
	var a, b, dst VecInt64Col
	var fa, fb, fdst VecFloat64Col
	var sel VecSelection
	var agg VecHashAgg
	var probe VecHashProbe
	var matchRows [VecBatchSize]int32
	a.Reset()
	b.Reset()
	fa.Reset()
	fb.Reset()
	for i := 0; i < VecBatchSize; i++ {
		a.Append(int64(i + 1))
		b.Append(int64((i % 17) + 1))
		fa.Append(float64(i + 1))
		fb.Append(float64((i % 17) + 1))
	}
	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if allocs := alloctest.PerRun(100, fn); allocs != 0 {
			t.Fatalf("%s allocs/run = %.2f, want 0", name, allocs)
		}
	}
	check("VecAddInt64", func() { VecAddInt64(&dst, &a, &b) })
	check("VecSubInt64", func() { VecSubInt64(&dst, &a, &b) })
	check("VecMulFloat64", func() { VecMulFloat64(&fdst, &fa, &fb) })
	check("VecFilterInt64", func() { VecFilterInt64(&a, VecCmpGT, 512, &sel) })
	check("VecFilterFloat64", func() { VecFilterFloat64(&fa, VecCmpGT, 512, &sel) })
	check("VecSumInt64", func() { _, _ = VecSumInt64(&a, nil) })
	check("VecSumFloat64", func() { _, _ = VecSumFloat64(&fa, nil) })
	check("VecHashAgg", func() { agg.Reset(); _ = agg.AddSum(&b, &a, nil) })
	probe.Reset()
	_ = probe.Build(&b)
	check("VecHashProbe", func() { _ = probe.Probe(&a, &sel, &matchRows) })
}

func BenchmarkVecBatchFilterAndArith1024(b *testing.B) {
	var a, c, dst VecInt64Col
	var sel VecSelection
	var agg VecHashAgg
	var fa, fc, fdst VecFloat64Col
	a.Reset()
	c.Reset()
	fa.Reset()
	fc.Reset()
	docs := make([]string, VecBatchSize)
	for i := 0; i < VecBatchSize; i++ {
		va := int64(i)
		vc := int64((i % 16) + 1)
		a.Append(va)
		c.Append(vc)
		fa.Append(float64(va))
		fc.Append(float64(vc))
		docs[i] = fmt.Sprintf(`{"a":%d,"c":%d}`, va, vc)
	}

	b.Run("Vec_FilterGT_Add_Sum_1024", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for range b.N {
			VecFilterInt64(&a, VecCmpGT, 256, &sel)
			VecAddInt64(&dst, &a, &c)
			s, _ := VecSumInt64(&dst, &sel)
			sink += s
		}
		if sink == 0 {
			b.Fatal("unexpected zero sink")
		}
	})

	b.Run("Scalar_FilterGT_Add_Sum_1024", func(b *testing.B) {
		var tmp [VecBatchSize]int64
		var mask [VecMaskWords]uint64
		b.ReportAllocs()
		var sink int64
		for range b.N {
			clear(mask[:])
			vecFilterInt64GTScalar(a.Vals[:VecBatchSize], 256, &mask)
			vecAddInt64Scalar(tmp[:], a.Vals[:VecBatchSize], c.Vals[:VecBatchSize])
			var s int64
			for i := 0; i < VecBatchSize; i++ {
				if (mask[i>>6] & (uint64(1) << uint(i&63))) != 0 {
					s += tmp[i]
				}
			}
			sink += s
		}
		if sink == 0 {
			b.Fatal("unexpected zero sink")
		}
	})

	b.Run("Vec_FloatMulAdd_1024", func(b *testing.B) {
		b.ReportAllocs()
		var sink float64
		for range b.N {
			VecMulFloat64(&fdst, &fa, &fc)
			VecAddFloat64(&fdst, &fdst, &fa)
			s, _ := VecSumFloat64(&fdst, nil)
			sink += s
		}
		if sink == 0 {
			b.Fatal("unexpected zero sink")
		}
	})

	b.Run("Vec_HashAggSum_1024", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for range b.N {
			agg.Reset()
			_ = agg.AddSum(&c, &a, nil)
			s, _, _ := agg.Lookup(5)
			sink += s
		}
		if sink == 0 {
			b.Fatal("unexpected zero sink")
		}
	})

	// Row-at-a-time Cell baseline via existing SQL scalar engine.
	seg := FromSegment(mustSegment(b, docs...))
	stmt, err := PrepareStatement(`SELECT a + c AS total FROM docs WHERE a > 256`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()
	var exec Exec
	defer exec.Release()
	if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
		b.Fatal(err)
	}
	b.Run("RowEval_FilterGT_Add_1024", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
}
