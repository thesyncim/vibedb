package olapbench

import (
	"cmp"
	"errors"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/query"
)

func typeContainsPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Map, reflect.Slice, reflect.String, reflect.Func, reflect.Chan, reflect.Interface:
		return true
	case reflect.Array:
		return typeContainsPointer(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if typeContainsPointer(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func makeNullBitmap(n int, every int) []uint64 {
	if every <= 0 {
		return nil
	}
	bm := make([]uint64, (n+63)>>6)
	for i := 0; i < n; i += every {
		bm[i>>6] |= uint64(1) << uint(i&63)
	}
	return bm
}

func bitIsSet(bm []uint64, i int) bool {
	return bm != nil && (bm[i>>6]>>(uint(i)&63))&1 != 0
}

func TestVecVMPointerFreeLayout(t *testing.T) {
	instrType := reflect.TypeFor[VecInstr]()
	if typeContainsPointer(instrType) || instrType.Size() != 24 {
		t.Fatalf("VecInstr ptr=%v size=%d, want (false, 24)", typeContainsPointer(instrType), instrType.Size())
	}
	entryType := reflect.TypeFor[VecTopKEntry]()
	if typeContainsPointer(entryType) || entryType.Size() != 16 {
		t.Fatalf("VecTopKEntry ptr=%v size=%d, want (false, 16)", typeContainsPointer(entryType), entryType.Size())
	}
}

func TestVecVMValidationErrors(t *testing.T) {
	vm := NewVecVM()
	in := &VecVMInput{
		I64: [][]int64{make([]int64, 16)},
		U32: [][]uint32{make([]uint32, 16)},
	}
	cases := []struct {
		name string
		prog []VecInstr
	}{
		{"unknown_op", []VecInstr{{Op: VecOp(255)}}},
		{"scan_bad_reg", []VecInstr{{Op: VecOpScanI64, Dst: VecVMNumI64Regs, Aux: 0}}},
		{"scan_bad_col", []VecInstr{{Op: VecOpScanI64, Dst: 0, Aux: 1}}},
		{"filter_sum_bad_col", []VecInstr{{Op: VecOpFilterAndSumI64, Dst: 0, SrcA: 2, Aux: 0, Flags: VecFlagDirectCol}}},
		{"topk_zero_k", []VecInstr{{Op: VecOpFilterAndTopKI64, SrcA: 0, SrcB: 0, Aux: 0, Flags: VecFlagDirectCol}}},
		{"dict_group_bad_val_col", []VecInstr{{Op: VecOpDictEqAndGroupSumU32, SrcA: 0, SrcB: 0, Aux: 9, Flags: VecFlagDirectCol}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := vm.Run(tc.prog, in, 16); !errors.Is(err, ErrVecVMInvalidProgram) {
				t.Fatalf("got err=%v, want ErrVecVMInvalidProgram", err)
			}
		})
	}
}

func TestVecVMScanFilterAndSumParity(t *testing.T) {
	const n = 2573
	rng := rand.New(rand.NewPCG(11, 29))
	fcol := make([]int64, n)
	scol := make([]int64, n)
	f64col := make([]float64, n)
	u32col := make([]uint32, n)
	for i := range n {
		fcol[i] = int64(rng.IntN(2001) - 1000)
		scol[i] = int64(rng.IntN(20001) - 10000)
		f64col[i] = float64(fcol[i]) / 3.0
		u32col[i] = uint32(rng.IntN(16))
	}
	f64col[7] = math.NaN()
	f64col[13] = math.Copysign(0, -1)

	fnulls := makeNullBitmap(n, 17)
	snulls := makeNullBitmap(n, 23)
	in := &VecVMInput{
		I64:      [][]int64{fcol, scol},
		I64Nulls: [][]uint64{fnulls, snulls},
		F64:      [][]float64{f64col},
		U32:      [][]uint32{u32col},
	}
	inNoNull := &VecVMInput{
		I64: [][]int64{fcol, scol},
		F64: [][]float64{f64col},
		U32: [][]uint32{u32col},
	}
	vm := NewVecVM()
	const threshold = int64(125)
	ops := []query.VecCmpOp{query.VecCmpEQ, query.VecCmpNE, query.VecCmpLT, query.VecCmpLE, query.VecCmpGT, query.VecCmpGE}

	for _, withNulls := range []bool{false, true} {
		curIn := inNoNull
		var fn, sn []uint64
		if withNulls {
			curIn = in
			fn, sn = fnulls, snulls
		}
		for _, op := range ops {
			var wantSum, wantCnt int64
			for i := range n {
				if bitIsSet(fn, i) || bitIsSet(sn, i) {
					continue
				}
				if vecCmpI64(op, fcol[i], threshold) {
					wantSum += scol[i]
					wantCnt++
				}
			}

			vm.Reset()
			progFused := []VecInstr{
				{Op: VecOpFilterAndSumI64, Dst: 0, SrcA: 0, Aux: 1, Cmp: op, Flags: VecFlagDirectCol, Imm: threshold},
			}
			if err := vm.Run(progFused, curIn, n); err != nil {
				t.Fatalf("fused op=%d nulls=%v: %v", op, withNulls, err)
			}
			if vm.AccSum(0) != wantSum || vm.AccCount(0) != wantCnt {
				t.Fatalf("fused op=%d nulls=%v: got (%d,%d), want (%d,%d)",
					op, withNulls, vm.AccSum(0), vm.AccCount(0), wantSum, wantCnt)
			}

			if !withNulls {
				vm.Reset()
				progUnfused := []VecInstr{
					{Op: VecOpScanI64, Dst: 0, Aux: 0},
					{Op: VecOpScanI64, Dst: 1, Aux: 1},
					{Op: VecOpFilterCmpI64, Dst: 0, SrcA: 0, Cmp: op, Imm: threshold},
					{Op: VecOpSumI64, Dst: 0, SrcA: 1, SrcB: 0, Flags: VecFlagUseSel},
				}
				if err := vm.Run(progUnfused, curIn, n); err != nil {
					t.Fatalf("unfused op=%d: %v", op, err)
				}
				if vm.AccSum(0) != wantSum || vm.AccCount(0) != wantCnt {
					t.Fatalf("unfused op=%d: got (%d,%d), want (%d,%d)",
						op, vm.AccSum(0), vm.AccCount(0), wantSum, wantCnt)
				}
			}

			vm.Reset()
			progMask := []VecInstr{
				{Op: VecOpFilterCmpI64, Dst: 0, SrcA: 0, Cmp: op, Flags: VecFlagDirectCol | VecFlagOutMask, Imm: threshold},
			}
			if err := vm.execTile(progMask, curIn, 0, VecVMVectorLen); err != nil {
				t.Fatalf("mask op=%d nulls=%v: %v", op, withNulls, err)
			}
			for i := range VecVMVectorLen {
				got := (vm.mask[0][i>>6]>>(uint(i)&63))&1 != 0
				want := !bitIsSet(fn, i) && vecCmpI64(op, fcol[i], threshold)
				if got != want {
					t.Fatalf("mask op=%d nulls=%v row=%d: got=%v want=%v", op, withNulls, i, got, want)
				}
			}
		}
	}

	vm.Reset()
	if err := vm.execTile([]VecInstr{
		{Op: VecOpScanF64, Dst: 0, Aux: 0},
		{Op: VecOpFilterCmpF64, Dst: 0, SrcA: 0, Cmp: query.VecCmpEQ, Imm: int64(math.Float64bits(0.0))},
	}, inNoNull, 0, VecVMVectorLen); err != nil {
		t.Fatal(err)
	}
	wantF64Cnt := 0
	for i := range VecVMVectorLen {
		if f64col[i] == 0.0 {
			wantF64Cnt++
		}
	}
	if vm.selLen[0] != wantF64Cnt {
		t.Fatalf("FilterCmpF64 == 0.0 got %d, want %d", vm.selLen[0], wantF64Cnt)
	}
	vm.Reset()
	if err := vm.execTile([]VecInstr{
		{Op: VecOpFilterCmpF64, Dst: 0, SrcA: 0, Cmp: query.VecCmpNE, Flags: VecFlagDirectCol, Imm: int64(math.Float64bits(0.0))},
	}, inNoNull, 0, VecVMVectorLen); err != nil {
		t.Fatal(err)
	}
	if vm.selLen[0] != VecVMVectorLen-wantF64Cnt {
		t.Fatalf("FilterCmpF64 != 0.0 got %d, want %d", vm.selLen[0], VecVMVectorLen-wantF64Cnt)
	}

	const wantCode = uint32(5)
	var wantDictSum, wantDictCnt int64
	for i := range n {
		if u32col[i] == wantCode && fcol[i] > 0 {
			wantDictSum += scol[i]
			wantDictCnt++
		}
	}
	vm.Reset()
	if err := vm.Run([]VecInstr{
		{Op: VecOpScanDictU32, Dst: 0, Aux: 0},
		{Op: VecOpFilterDictEqU32, Dst: 0, SrcA: 0, Imm: int64(wantCode)},
		{Op: VecOpFilterAndSumI64, Dst: 1, SrcA: 0, Aux: 1, SrcB: 0, Cmp: query.VecCmpGT, Flags: VecFlagDirectCol | VecFlagUseSel, Imm: 0},
	}, inNoNull, n); err != nil {
		t.Fatal(err)
	}
	if vm.AccSum(1) != wantDictSum || vm.AccCount(1) != wantDictCnt {
		t.Fatalf("dict sel FilterAndSum got (%d,%d), want (%d,%d)", vm.AccSum(1), vm.AccCount(1), wantDictSum, wantDictCnt)
	}
}

func TestVecVMArithMulAddI64Parity(t *testing.T) {
	const n = 2201
	a := make([]int64, n)
	b := make([]int64, n)
	var wantImm, wantBin int64
	for i := range n {
		a[i] = int64(i%97) - 48
		b[i] = int64((i * 13) % 101)
		wantImm += a[i]*7 - 19
		wantBin += a[i]*3 + b[i]
	}
	vm := NewVecVM()
	if err := vm.Run([]VecInstr{
		{Op: VecOpScanI64, Dst: 0, Aux: 0},
		{Op: VecOpArithMulAddI64, Dst: 1, SrcA: 0, Imm: 7, Imm2: -19},
		{Op: VecOpSumI64, Dst: 0, SrcA: 1},
		{Op: VecOpScanI64, Dst: 2, Aux: 1},
		{Op: VecOpArithMulAddI64, Dst: 3, SrcA: 0, SrcB: 2, Flags: VecFlagBinAdd, Imm: 3},
		{Op: VecOpSumI64, Dst: 1, SrcA: 3},
	}, &VecVMInput{I64: [][]int64{a, b}}, n); err != nil {
		t.Fatal(err)
	}
	if vm.AccSum(0) != wantImm || vm.AccSum(1) != wantBin {
		t.Fatalf("arith got (%d,%d), want (%d,%d)", vm.AccSum(0), vm.AccSum(1), wantImm, wantBin)
	}
}

func TestVecVMDictEqAndGroupSumU32Parity(t *testing.T) {
	const n = 3111
	rng := rand.New(rand.NewPCG(77, 88))
	dcol := make([]uint32, n)
	gcol := make([]uint32, n)
	vcol := make([]int64, n)
	for i := range n {
		dcol[i] = uint32(rng.IntN(12))
		gcol[i] = uint32(rng.IntN(128))
		vcol[i] = int64(rng.IntN(1000) - 500)
	}
	dnulls := makeNullBitmap(n, 19)
	gnulls := makeNullBitmap(n, 29)
	vnulls := makeNullBitmap(n, 31)
	const target = uint32(3)

	vm := NewVecVM()
	vm.ConfigureGroupDomain(128)
	for _, tc := range []struct {
		name     string
		noFilter bool
		nulls    bool
	}{
		{"filtered_nonull", false, false},
		{"filtered_null", false, true},
		{"unfiltered_nonull", true, false},
		{"unfiltered_null", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := &VecVMInput{U32: [][]uint32{dcol, gcol}, I64: [][]int64{vcol}}
			var dn, gn, vn []uint64
			if tc.nulls {
				dn, gn, vn = dnulls, gnulls, vnulls
				in.U32Nulls = [][]uint64{dn, gn}
				in.I64Nulls = [][]uint64{vn}
			}
			wantSum := make(map[uint32]int64)
			wantCnt := make(map[uint32]uint64)
			for i := range n {
				if !tc.noFilter && (bitIsSet(dn, i) || dcol[i] != target) {
					continue
				}
				if bitIsSet(gn, i) || bitIsSet(vn, i) {
					continue
				}
				wantSum[gcol[i]] += vcol[i]
				wantCnt[gcol[i]]++
			}
			flags := VecFlagDirectCol
			if tc.noFilter {
				flags |= VecFlagNoFilter
			}
			vm.Reset()
			if err := vm.Run([]VecInstr{
				{Op: VecOpDictEqAndGroupSumU32, SrcA: 0, SrcB: 1, Aux: 0, Flags: flags, Imm: int64(target)},
			}, in, n); err != nil {
				t.Fatal(err)
			}
			for g := range uint32(128) {
				if gs, gc := vm.GroupSum(g); gs != wantSum[g] || gc != wantCnt[g] {
					t.Fatalf("group %d: got (%d,%d), want (%d,%d)", g, gs, gc, wantSum[g], wantCnt[g])
				}
			}
		})
	}

	bad := []uint32{uint32(vm.groupCap)}
	vm.Reset()
	if err := vm.Run([]VecInstr{
		{Op: VecOpDictEqAndGroupSumU32, SrcA: 0, SrcB: 1, Aux: 0, Flags: VecFlagDirectCol | VecFlagNoFilter},
	}, &VecVMInput{U32: [][]uint32{bad, bad}, I64: [][]int64{{1}}}, 1); !errors.Is(err, ErrVecVMGroupDomainExceeded) {
		t.Fatalf("got err=%v, want ErrVecVMGroupDomainExceeded", err)
	}
}

func TestVecVMFilterAndTopKI64Parity(t *testing.T) {
	const n = 4123
	rng := rand.New(rand.NewPCG(42, 99))
	fcol := make([]int64, n)
	vcol := make([]int64, n)
	for i := range n {
		fcol[i] = int64(rng.IntN(100))
		vcol[i] = int64(rng.IntN(500) - 250)
	}
	fnulls := makeNullBitmap(n, 13)
	vnulls := makeNullBitmap(n, 21)
	vm := NewVecVM()
	var dst []VecTopKEntry

	for _, isMin := range []bool{false, true} {
		for _, withNulls := range []bool{false, true} {
			for _, k := range []int{1, 16, 64} {
				in := &VecVMInput{I64: [][]int64{fcol, vcol}}
				var fn, vn []uint64
				if withNulls {
					fn, vn = fnulls, vnulls
					in.I64Nulls = [][]uint64{fn, vn}
				}
				var ref []VecTopKEntry
				for i := range n {
					if bitIsSet(fn, i) || bitIsSet(vn, i) || fcol[i] < 50 {
						continue
					}
					ref = append(ref, VecTopKEntry{Val: vcol[i], RowID: int64(i)})
				}
				slices.SortFunc(ref, func(a, b VecTopKEntry) int {
					if a.Val != b.Val {
						if isMin {
							return cmp.Compare(a.Val, b.Val)
						}
						return cmp.Compare(b.Val, a.Val)
					}
					return cmp.Compare(a.RowID, b.RowID)
				})
				if len(ref) > k {
					ref = ref[:k]
				}
				flags := VecFlagDirectCol
				if isMin {
					flags |= VecFlagTopKMin
				}
				vm.Reset()
				if err := vm.Run([]VecInstr{
					{Op: VecOpFilterAndTopKI64, SrcA: 0, SrcB: 1, Cmp: query.VecCmpGE, Flags: flags, Aux: uint16(k), Imm: 50},
				}, in, n); err != nil {
					t.Fatal(err)
				}
				got := vm.TopKResults(dst)
				dst = got
				if !slices.Equal(got, ref) {
					t.Fatalf("isMin=%v nulls=%v k=%d:\ngot =%v\nwant=%v", isMin, withNulls, k, got, ref)
				}
			}
		}
	}
}

func TestVecVMZeroAllocWarm(t *testing.T) {
	const n = 4096
	fcol := make([]int64, n)
	scol := make([]int64, n)
	dcol := make([]uint32, n)
	gcol := make([]uint32, n)
	for i := range n {
		fcol[i] = int64(i % 100)
		scol[i] = int64(i*7 + 3)
		dcol[i] = uint32(i % 8)
		gcol[i] = uint32(i % 64)
	}
	in := &VecVMInput{I64: [][]int64{fcol, scol}, U32: [][]uint32{dcol, gcol}}
	vm := NewVecVM()
	vm.ConfigureGroupDomain(64)
	topKOut := make([]VecTopKEntry, 0, 16)

	cases := []struct {
		name string
		prog []VecInstr
	}{
		{"FilterAndSumI64", []VecInstr{
			{Op: VecOpFilterAndSumI64, Dst: 0, SrcA: 0, Aux: 1, Cmp: query.VecCmpGT, Flags: VecFlagDirectCol, Imm: 50},
		}},
		{"ScanFilterArithSum", []VecInstr{
			{Op: VecOpScanI64, Dst: 0, Aux: 0},
			{Op: VecOpScanI64, Dst: 1, Aux: 1},
			{Op: VecOpFilterCmpI64, Dst: 0, SrcA: 0, Cmp: query.VecCmpGT, Imm: 50},
			{Op: VecOpArithMulAddI64, Dst: 2, SrcA: 1, SrcB: 0, Flags: VecFlagUseSel, Imm: 3, Imm2: 11},
			{Op: VecOpSumI64, Dst: 0, SrcA: 2, SrcB: 0, Flags: VecFlagUseSel},
		}},
		{"DictEqAndGroupSumU32", []VecInstr{
			{Op: VecOpDictEqAndGroupSumU32, SrcA: 0, SrcB: 1, Aux: 1, Flags: VecFlagDirectCol, Imm: 3},
		}},
		{"FilterAndTopKI64", []VecInstr{
			{Op: VecOpFilterAndTopKI64, SrcA: 0, SrcB: 1, Cmp: query.VecCmpGE, Flags: VecFlagDirectCol, Aux: 16, Imm: 50},
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vm.Reset()
			if err := vm.Run(tc.prog, in, n); err != nil {
				t.Fatal(err)
			}
			allocs := alloctest.PerRun(100, func() {
				vm.Reset()
				if err := vm.Run(tc.prog, in, n); err != nil {
					t.Fatal(err)
				}
				if tc.name == "FilterAndTopKI64" {
					topKOut = vm.TopKResults(topKOut)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s allocated %.2f allocs/run, want 0.00", tc.name, allocs)
			}
		})
	}
}

type unfusedBatch struct {
	i64 [][]int64
	u32 [][]uint32
	sel []uint16
	n   int
}

type unfusedOp interface {
	next(b *unfusedBatch) bool
}

type unfusedScanOp struct {
	in     *VecVMInput
	total  int
	offset int
}

func (o *unfusedScanOp) next(b *unfusedBatch) bool {
	if o.offset >= o.total {
		return false
	}
	n := min(VecVMVectorLen, o.total-o.offset)
	b.i64 = b.i64[:len(o.in.I64)]
	for i, c := range o.in.I64 {
		b.i64[i] = c[o.offset : o.offset+n]
	}
	b.u32 = b.u32[:len(o.in.U32)]
	for i, c := range o.in.U32 {
		b.u32[i] = c[o.offset : o.offset+n]
	}
	b.sel = b.sel[:0]
	b.n = n
	o.offset += n
	return true
}

type unfusedFilterGTI64Op struct {
	child  unfusedOp
	colIdx int
	target int64
	selBuf [VecVMVectorLen]uint16
}

func (o *unfusedFilterGTI64Op) next(b *unfusedBatch) bool {
	if !o.child.next(b) {
		return false
	}
	col := b.i64[o.colIdx][:b.n]
	k := 0
	for i, v := range col {
		if v > o.target {
			o.selBuf[k] = uint16(i)
			k++
		}
	}
	b.sel = o.selBuf[:k]
	return true
}

type unfusedFilterDictEqOp struct {
	child  unfusedOp
	colIdx int
	target uint32
	selBuf [VecVMVectorLen]uint16
}

func (o *unfusedFilterDictEqOp) next(b *unfusedBatch) bool {
	if !o.child.next(b) {
		return false
	}
	col := b.u32[o.colIdx][:b.n]
	k := 0
	for i, v := range col {
		if v == o.target {
			o.selBuf[k] = uint16(i)
			k++
		}
	}
	b.sel = o.selBuf[:k]
	return true
}

var vecBenchSink int64

func BenchmarkVecVMFilterAndSum(b *testing.B) {
	const totalRows = 1 << 16
	rng := rand.New(rand.NewPCG(123, 456))
	fcol := make([]int64, totalRows)
	scol := make([]int64, totalRows)
	for i := range totalRows {
		fcol[i] = int64(rng.IntN(100))
		scol[i] = int64(rng.IntN(1000))
	}
	in := &VecVMInput{I64: [][]int64{fcol, scol}}
	vm := NewVecVM()

	for _, tc := range []struct {
		name      string
		threshold int64
	}{{"sel01", 98}, {"sel10", 89}, {"sel50", 49}, {"sel90", 9}} {
		b.Run(tc.name+"/UnfusedInterface", func(b *testing.B) {
			batch := unfusedBatch{i64: make([][]int64, 2)}
			b.ResetTimer()
			for range b.N {
				scan := &unfusedScanOp{in: in, total: totalRows}
				filt := &unfusedFilterGTI64Op{child: scan, colIdx: 0, target: tc.threshold}
				var sum int64
				for filt.next(&batch) {
					vals := batch.i64[1]
					for _, r := range batch.sel {
						sum += vals[r]
					}
				}
				vecBenchSink = sum
			}
			el := b.Elapsed().Seconds()
			b.ReportMetric(el*1e9/float64(b.N*totalRows), "ns/row")
			b.ReportMetric(float64(b.N*totalRows)/el, "rows/s")
		})
		b.Run(tc.name+"/FusedVecVM", func(b *testing.B) {
			prog := []VecInstr{
				{Op: VecOpFilterAndSumI64, Dst: 0, SrcA: 0, Aux: 1, Cmp: query.VecCmpGT, Flags: VecFlagDirectCol, Imm: tc.threshold},
			}
			b.ResetTimer()
			for range b.N {
				vm.Reset()
				if err := vm.Run(prog, in, totalRows); err != nil {
					b.Fatal(err)
				}
				vecBenchSink = vm.AccSum(0)
			}
			el := b.Elapsed().Seconds()
			b.ReportMetric(el*1e9/float64(b.N*totalRows), "ns/row")
			b.ReportMetric(float64(b.N*totalRows)/el, "rows/s")
		})
	}
}

func BenchmarkVecVMDictEqGroupSum(b *testing.B) {
	const totalRows = 1 << 16
	rng := rand.New(rand.NewPCG(7, 13))
	dcol := make([]uint32, totalRows)
	gcol := make([]uint32, totalRows)
	vcol := make([]int64, totalRows)
	for i := range totalRows {
		dcol[i] = uint32(rng.IntN(10))
		gcol[i] = uint32(rng.IntN(64))
		vcol[i] = int64(rng.IntN(1000))
	}
	in := &VecVMInput{U32: [][]uint32{dcol, gcol}, I64: [][]int64{vcol}}
	vm := NewVecVM()
	vm.ConfigureGroupDomain(64)

	b.Run("UnfusedInterface", func(b *testing.B) {
		batch := unfusedBatch{i64: make([][]int64, 1), u32: make([][]uint32, 2)}
		b.ResetTimer()
		for range b.N {
			var sums [64]int64
			var cnts [64]uint64
			scan := &unfusedScanOp{in: in, total: totalRows}
			filt := &unfusedFilterDictEqOp{child: scan, colIdx: 0, target: 3}
			for filt.next(&batch) {
				gs, vs := batch.u32[1], batch.i64[0]
				for _, r := range batch.sel {
					sums[gs[r]] += vs[r]
					cnts[gs[r]]++
				}
			}
			vecBenchSink = sums[0] + int64(cnts[0])
		}
		el := b.Elapsed().Seconds()
		b.ReportMetric(el*1e9/float64(b.N*totalRows), "ns/row")
		b.ReportMetric(float64(b.N*totalRows)/el, "rows/s")
	})
	b.Run("FusedVecVM", func(b *testing.B) {
		prog := []VecInstr{
			{Op: VecOpDictEqAndGroupSumU32, SrcA: 0, SrcB: 1, Aux: 0, Flags: VecFlagDirectCol, Imm: 3},
		}
		b.ResetTimer()
		for range b.N {
			vm.Reset()
			if err := vm.Run(prog, in, totalRows); err != nil {
				b.Fatal(err)
			}
			s, c := vm.GroupSum(0)
			vecBenchSink = s + int64(c)
		}
		el := b.Elapsed().Seconds()
		b.ReportMetric(el*1e9/float64(b.N*totalRows), "ns/row")
		b.ReportMetric(float64(b.N*totalRows)/el, "rows/s")
	})
}

func BenchmarkVecVMFilterAndTopK(b *testing.B) {
	const totalRows = 1 << 16
	const topK = 16
	rng := rand.New(rand.NewPCG(91, 97))
	fcol := make([]int64, totalRows)
	vcol := make([]int64, totalRows)
	for i := range totalRows {
		fcol[i] = int64(rng.IntN(100))
		vcol[i] = rng.Int64()
	}
	in := &VecVMInput{I64: [][]int64{fcol, vcol}}
	vm := NewVecVM()
	out := make([]VecTopKEntry, 0, topK)
	prog := []VecInstr{
		{Op: VecOpFilterAndTopKI64, SrcA: 0, SrcB: 1, Cmp: query.VecCmpGE, Flags: VecFlagDirectCol, Aux: topK, Imm: 50},
	}
	b.ResetTimer()
	for range b.N {
		vm.Reset()
		if err := vm.Run(prog, in, totalRows); err != nil {
			b.Fatal(err)
		}
		out = vm.TopKResults(out)
		vecBenchSink = out[0].Val
	}
	el := b.Elapsed().Seconds()
	b.ReportMetric(el*1e9/float64(b.N*totalRows), "ns/row")
	b.ReportMetric(float64(b.N*totalRows)/el, "rows/s")
}

func TestLane30IVecVMFilterTopKDuplicatesAndMin(t *testing.T) {
	const totalRows = 4096
	const topK = 16
	rng := rand.New(rand.NewPCG(30, 99))
	fcol := make([]int64, totalRows)
	vcol := make([]int64, totalRows)
	for i := range totalRows {
		fcol[i] = int64(rng.IntN(10))
		// Heavy duplicates force frequent tie-breaking against cutVal.
		vcol[i] = int64(rng.IntN(5))
	}
	in := &VecVMInput{I64: [][]int64{fcol, vcol}}
	vm := NewVecVM()

	for _, op := range []query.VecCmpOp{query.VecCmpGT, query.VecCmpGE, query.VecCmpLT, query.VecCmpLE, query.VecCmpEQ, query.VecCmpNE} {
		for _, isMin := range []bool{false, true} {
			var flags uint8 = VecFlagDirectCol
			if isMin {
				flags |= VecFlagTopKMin
			}
			prog := []VecInstr{
				{Op: VecOpFilterAndTopKI64, SrcA: 0, SrcB: 1, Cmp: op, Flags: flags, Aux: topK, Imm: 5},
			}
			vm.Reset()
			if err := vm.Run(prog, in, totalRows); err != nil {
				t.Fatalf("op=%d isMin=%v run err: %v", op, isMin, err)
			}
			got := vm.TopKResults(nil)

			var want []VecTopKEntry
			for i := range totalRows {
				if vecCmpI64(op, fcol[i], 5) {
					want = append(want, VecTopKEntry{Val: vcol[i], RowID: int64(i)})
				}
			}
			slices.SortFunc(want, func(a, b VecTopKEntry) int {
				if a.Val != b.Val {
					if isMin {
						if a.Val < b.Val {
							return -1
						}
						return 1
					}
					if a.Val > b.Val {
						return -1
					}
					return 1
				}
				if a.RowID < b.RowID {
					return -1
				}
				if a.RowID > b.RowID {
					return 1
				}
				return 0
			})
			if len(want) > topK {
				want = want[:topK]
			}
			if !slices.Equal(got, want) {
				t.Fatalf("op=%d isMin=%v mismatch: got %v want %v", op, isMin, got, want)
			}
		}
	}
}
