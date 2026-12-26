package query

import "math"

func (vm *VecVM) execTile(prog []VecInstr, in *VecVMInput, offset, n int) error {
	for pc := range len(prog) {
		ins := prog[pc]
		switch ins.Op {
		case VecOpHalt:
			return nil

		case VecOpScanI64:
			copy(vm.i64[ins.Dst][:n], in.I64[ins.Aux][offset:offset+n])

		case VecOpScanF64:
			copy(vm.f64[ins.Dst][:n], in.F64[ins.Aux][offset:offset+n])

		case VecOpScanDictU32:
			copy(vm.u32[ins.Dst][:n], in.U32[ins.Aux][offset:offset+n])

		case VecOpFilterCmpI64:
			var col []int64
			var colNulls []uint64
			if ins.Flags&VecFlagDirectCol != 0 {
				col = in.I64[ins.SrcA][offset : offset+n]
				colNulls = vecNullSlice(in.I64Nulls, int(ins.SrcA))
			} else {
				col = vm.i64[ins.SrcA][:n]
			}
			var selIn []uint16
			if ins.Flags&VecFlagUseSel != 0 {
				selIn = vm.sel[ins.SrcB][:vm.selLen[ins.SrcB]]
			}
			if ins.Flags&VecFlagOutMask != 0 {
				vecFilterCmpI64Mask(ins.Cmp, col, colNulls, offset, ins.Imm, &vm.mask[ins.Dst])
			} else {
				vm.selLen[ins.Dst] = vecFilterCmpI64Sel(ins.Cmp, col, colNulls, offset, ins.Imm, selIn, vm.sel[ins.Dst][:0])
			}

		case VecOpFilterCmpF64:
			var col []float64
			var colNulls []uint64
			if ins.Flags&VecFlagDirectCol != 0 {
				col = in.F64[ins.SrcA][offset : offset+n]
				colNulls = vecNullSlice(in.F64Nulls, int(ins.SrcA))
			} else {
				col = vm.f64[ins.SrcA][:n]
			}
			var selIn []uint16
			if ins.Flags&VecFlagUseSel != 0 {
				selIn = vm.sel[ins.SrcB][:vm.selLen[ins.SrcB]]
			}
			vm.selLen[ins.Dst] = vecFilterCmpF64Sel(ins.Cmp, col, colNulls, offset, math.Float64frombits(uint64(ins.Imm)), selIn, vm.sel[ins.Dst][:0])

		case VecOpFilterDictEqU32:
			var col []uint32
			var colNulls []uint64
			if ins.Flags&VecFlagDirectCol != 0 {
				col = in.U32[ins.SrcA][offset : offset+n]
				colNulls = vecNullSlice(in.U32Nulls, int(ins.SrcA))
			} else {
				col = vm.u32[ins.SrcA][:n]
			}
			var selIn []uint16
			if ins.Flags&VecFlagUseSel != 0 {
				selIn = vm.sel[ins.SrcB][:vm.selLen[ins.SrcB]]
			}
			vm.selLen[ins.Dst] = vecFilterDictEqU32Sel(col, colNulls, offset, uint32(ins.Imm), selIn, vm.sel[ins.Dst][:0])

		case VecOpArithMulAddI64:
			dst := vm.i64[ins.Dst][:n]
			srcA := vm.i64[ins.SrcA][:n]
			mul := ins.Imm
			if ins.Flags&VecFlagBinAdd != 0 {
				vecArithMulAddBinI64(dst, srcA, vm.i64[ins.SrcB][:n], mul)
			} else if ins.Flags&VecFlagUseSel != 0 {
				sel := vm.sel[ins.SrcB][:vm.selLen[ins.SrcB]]
				add := ins.Imm2
				for _, r := range sel {
					dst[r] = srcA[r]*mul + add
				}
			} else {
				vecArithMulAddImmI64(dst, srcA, mul, ins.Imm2)
			}

		case VecOpSumI64:
			src := vm.i64[ins.SrcA][:n]
			var s, c int64
			if ins.Flags&VecFlagUseSel != 0 {
				sel := vm.sel[ins.SrcB][:vm.selLen[ins.SrcB]]
				for _, r := range sel {
					s += src[r]
				}
				c = int64(len(sel))
			} else {
				s = vecSumInt64AllImpl(src)
				c = int64(n)
			}
			vm.accSum[ins.Dst] += s
			vm.accCount[ins.Dst] += c

		case VecOpFilterAndSumI64:
			var fcol, scol []int64
			var fnulls, snulls []uint64
			if ins.Flags&VecFlagDirectCol != 0 {
				fcol = in.I64[ins.SrcA][offset : offset+n]
				scol = in.I64[ins.Aux][offset : offset+n]
				fnulls = vecNullSlice(in.I64Nulls, int(ins.SrcA))
				snulls = vecNullSlice(in.I64Nulls, int(ins.Aux))
			} else {
				fcol = vm.i64[ins.SrcA][:n]
				scol = vm.i64[ins.Aux][:n]
			}
			var selIn []uint16
			if ins.Flags&VecFlagUseSel != 0 {
				selIn = vm.sel[ins.SrcB][:vm.selLen[ins.SrcB]]
			}
			s, c := vecFilterAndSumI64(ins.Cmp, fcol, scol, fnulls, snulls, offset, ins.Imm, selIn)
			vm.accSum[ins.Dst] += s
			vm.accCount[ins.Dst] += c

		case VecOpDictEqAndGroupSumU32:
			var dcol, gcol []uint32
			var vcol []int64
			var dnulls, gnulls, vnulls []uint64
			noFilter := ins.Flags&VecFlagNoFilter != 0
			if ins.Flags&VecFlagDirectCol != 0 {
				if !noFilter {
					dcol = in.U32[ins.SrcA][offset : offset+n]
					dnulls = vecNullSlice(in.U32Nulls, int(ins.SrcA))
				}
				gcol = in.U32[ins.SrcB][offset : offset+n]
				gnulls = vecNullSlice(in.U32Nulls, int(ins.SrcB))
				vcol = in.I64[ins.Aux][offset : offset+n]
				vnulls = vecNullSlice(in.I64Nulls, int(ins.Aux))
			} else {
				if !noFilter {
					dcol = vm.u32[ins.SrcA][:n]
				}
				gcol = vm.u32[ins.SrcB][:n]
				vcol = vm.i64[ins.Aux][:n]
			}
			maxUsed, err := vecDictEqAndGroupSumU32(
				dcol, gcol, vcol, dnulls, gnulls, vnulls, offset,
				uint32(ins.Imm), noFilter, vm.groupSums, vm.groupCounts, vm.groupMaxUsed,
			)
			if err != nil {
				return err
			}
			vm.groupMaxUsed = maxUsed

		case VecOpFilterAndTopKI64:
			var fcol, vcol []int64
			var fnulls, vnulls []uint64
			if ins.Flags&VecFlagDirectCol != 0 {
				fcol = in.I64[ins.SrcA][offset : offset+n]
				vcol = in.I64[ins.SrcB][offset : offset+n]
				fnulls = vecNullSlice(in.I64Nulls, int(ins.SrcA))
				vnulls = vecNullSlice(in.I64Nulls, int(ins.SrcB))
			} else {
				fcol = vm.i64[ins.SrcA][:n]
				vcol = vm.i64[ins.SrcB][:n]
			}
			k := int(ins.Aux)
			isMin := ins.Flags&VecFlagTopKMin != 0
			vm.topKK = k
			vm.topKIsMin = isMin
			vm.ensureTopKCap(k)
			vm.execFilterAndTopKI64(ins.Cmp, fcol, vcol, fnulls, vnulls, offset, ins.Imm, k, isMin)

		default:
			return ErrVecVMInvalidProgram
		}
	}
	return nil
}

// vecFilterCmpI64Mask writes a 1024-bit predicate mask, reusing the dispatched
// NEON/AVX2 kernels from vec_batch.go for GT/EQ/LT on non-null columns.
func vecFilterCmpI64Mask(op VecCmpOp, col []int64, nulls []uint64, offset int, target int64, dst *[VecVMMaskWords]uint64) {
	if nulls == nil {
		switch op {
		case VecCmpGT:
			clear(dst[:])
			vecFilterInt64GTImpl(col, target, dst)
			return
		case VecCmpEQ:
			clear(dst[:])
			vecFilterInt64EQImpl(col, target, dst)
			return
		case VecCmpLT:
			clear(dst[:])
			vecFilterInt64LTImpl(col, target, dst)
			return
		}
	}
	n := len(col)
	words := (n + 63) >> 6
	for w := range words {
		base := w << 6
		end := min(base+64, n)
		var bits uint64
		if nulls == nil {
			for i := base; i < end; i++ {
				if vecCmpI64(op, col[i], target) {
					bits |= uint64(1) << uint(i-base)
				}
			}
		} else {
			for i := base; i < end; i++ {
				if !vecIsNull(nulls, offset+i) && vecCmpI64(op, col[i], target) {
					bits |= uint64(1) << uint(i-base)
				}
			}
		}
		dst[w] = bits
	}
	for w := words; w < VecVMMaskWords; w++ {
		dst[w] = 0
	}
}

func vecFilterCmpI64Sel(op VecCmpOp, col []int64, nulls []uint64, offset int, target int64, selIn, selOut []uint16) int {
	n := len(col)
	out := selOut[:cap(selOut)]
	k := 0
	if selIn != nil {
		if nulls == nil {
			switch op {
			case VecCmpGT:
				for _, r := range selIn {
					if col[r] > target {
						out[k] = r
						k++
					}
				}
			case VecCmpGE:
				for _, r := range selIn {
					if col[r] >= target {
						out[k] = r
						k++
					}
				}
			case VecCmpLT:
				for _, r := range selIn {
					if col[r] < target {
						out[k] = r
						k++
					}
				}
			case VecCmpLE:
				for _, r := range selIn {
					if col[r] <= target {
						out[k] = r
						k++
					}
				}
			case VecCmpEQ:
				for _, r := range selIn {
					if col[r] == target {
						out[k] = r
						k++
					}
				}
			case VecCmpNE:
				for _, r := range selIn {
					if col[r] != target {
						out[k] = r
						k++
					}
				}
			}
			return k
		}
		for _, r := range selIn {
			if !vecIsNull(nulls, offset+int(r)) && vecCmpI64(op, col[r], target) {
				out[k] = r
				k++
			}
		}
		return k
	}

	if nulls == nil {
		i := 0
		switch op {
		case VecCmpGT:
			for ; i+8 <= n; i += 8 {
				m := vecBoolU64(col[i] > target) | (vecBoolU64(col[i+1] > target) << 1) |
					(vecBoolU64(col[i+2] > target) << 2) | (vecBoolU64(col[i+3] > target) << 3) |
					(vecBoolU64(col[i+4] > target) << 4) | (vecBoolU64(col[i+5] > target) << 5) |
					(vecBoolU64(col[i+6] > target) << 6) | (vecBoolU64(col[i+7] > target) << 7)
				k = vecEmitMask8(out, k, i, m)
			}
		case VecCmpGE:
			for ; i+8 <= n; i += 8 {
				m := vecBoolU64(col[i] >= target) | (vecBoolU64(col[i+1] >= target) << 1) |
					(vecBoolU64(col[i+2] >= target) << 2) | (vecBoolU64(col[i+3] >= target) << 3) |
					(vecBoolU64(col[i+4] >= target) << 4) | (vecBoolU64(col[i+5] >= target) << 5) |
					(vecBoolU64(col[i+6] >= target) << 6) | (vecBoolU64(col[i+7] >= target) << 7)
				k = vecEmitMask8(out, k, i, m)
			}
		case VecCmpLT:
			for ; i+8 <= n; i += 8 {
				m := vecBoolU64(col[i] < target) | (vecBoolU64(col[i+1] < target) << 1) |
					(vecBoolU64(col[i+2] < target) << 2) | (vecBoolU64(col[i+3] < target) << 3) |
					(vecBoolU64(col[i+4] < target) << 4) | (vecBoolU64(col[i+5] < target) << 5) |
					(vecBoolU64(col[i+6] < target) << 6) | (vecBoolU64(col[i+7] < target) << 7)
				k = vecEmitMask8(out, k, i, m)
			}
		case VecCmpLE:
			for ; i+8 <= n; i += 8 {
				m := vecBoolU64(col[i] <= target) | (vecBoolU64(col[i+1] <= target) << 1) |
					(vecBoolU64(col[i+2] <= target) << 2) | (vecBoolU64(col[i+3] <= target) << 3) |
					(vecBoolU64(col[i+4] <= target) << 4) | (vecBoolU64(col[i+5] <= target) << 5) |
					(vecBoolU64(col[i+6] <= target) << 6) | (vecBoolU64(col[i+7] <= target) << 7)
				k = vecEmitMask8(out, k, i, m)
			}
		case VecCmpEQ:
			for ; i+8 <= n; i += 8 {
				m := vecBoolU64(col[i] == target) | (vecBoolU64(col[i+1] == target) << 1) |
					(vecBoolU64(col[i+2] == target) << 2) | (vecBoolU64(col[i+3] == target) << 3) |
					(vecBoolU64(col[i+4] == target) << 4) | (vecBoolU64(col[i+5] == target) << 5) |
					(vecBoolU64(col[i+6] == target) << 6) | (vecBoolU64(col[i+7] == target) << 7)
				k = vecEmitMask8(out, k, i, m)
			}
		case VecCmpNE:
			for ; i+8 <= n; i += 8 {
				m := vecBoolU64(col[i] != target) | (vecBoolU64(col[i+1] != target) << 1) |
					(vecBoolU64(col[i+2] != target) << 2) | (vecBoolU64(col[i+3] != target) << 3) |
					(vecBoolU64(col[i+4] != target) << 4) | (vecBoolU64(col[i+5] != target) << 5) |
					(vecBoolU64(col[i+6] != target) << 6) | (vecBoolU64(col[i+7] != target) << 7)
				k = vecEmitMask8(out, k, i, m)
			}
		}
		for ; i < n; i++ {
			if vecCmpI64(op, col[i], target) {
				out[k] = uint16(i)
				k++
			}
		}
		return k
	}

	for i := range n {
		if !vecIsNull(nulls, offset+i) && vecCmpI64(op, col[i], target) {
			out[k] = uint16(i)
			k++
		}
	}
	return k
}

func vecFilterCmpF64Sel(op VecCmpOp, col []float64, nulls []uint64, offset int, target float64, selIn, selOut []uint16) int {
	out := selOut[:cap(selOut)]
	k := 0
	if selIn != nil {
		for _, r := range selIn {
			if (nulls == nil || !vecIsNull(nulls, offset+int(r))) && vecCmpF64(op, col[r], target) {
				out[k] = r
				k++
			}
		}
		return k
	}
	for i := range col {
		if (nulls == nil || !vecIsNull(nulls, offset+i)) && vecCmpF64(op, col[i], target) {
			out[k] = uint16(i)
			k++
		}
	}
	return k
}

func vecFilterDictEqU32Sel(col []uint32, nulls []uint64, offset int, target uint32, selIn, selOut []uint16) int {
	n := len(col)
	out := selOut[:cap(selOut)]
	k := 0
	if selIn != nil {
		for _, r := range selIn {
			if (nulls == nil || !vecIsNull(nulls, offset+int(r))) && col[r] == target {
				out[k] = r
				k++
			}
		}
		return k
	}
	if nulls == nil {
		i := 0
		for ; i+8 <= n; i += 8 {
			m := vecBoolU64(col[i] == target) | (vecBoolU64(col[i+1] == target) << 1) |
				(vecBoolU64(col[i+2] == target) << 2) | (vecBoolU64(col[i+3] == target) << 3) |
				(vecBoolU64(col[i+4] == target) << 4) | (vecBoolU64(col[i+5] == target) << 5) |
				(vecBoolU64(col[i+6] == target) << 6) | (vecBoolU64(col[i+7] == target) << 7)
			k = vecEmitMask8(out, k, i, m)
		}
		for ; i < n; i++ {
			if col[i] == target {
				out[k] = uint16(i)
				k++
			}
		}
		return k
	}
	for i := range n {
		if !vecIsNull(nulls, offset+i) && col[i] == target {
			out[k] = uint16(i)
			k++
		}
	}
	return k
}

func vecArithMulAddImmI64(dst, src []int64, mul, add int64) {
	n := len(src)
	i := 0
	for ; i+8 <= n; i += 8 {
		dst[i] = src[i]*mul + add
		dst[i+1] = src[i+1]*mul + add
		dst[i+2] = src[i+2]*mul + add
		dst[i+3] = src[i+3]*mul + add
		dst[i+4] = src[i+4]*mul + add
		dst[i+5] = src[i+5]*mul + add
		dst[i+6] = src[i+6]*mul + add
		dst[i+7] = src[i+7]*mul + add
	}
	for ; i < n; i++ {
		dst[i] = src[i]*mul + add
	}
}

func vecArithMulAddBinI64(dst, srcA, srcB []int64, mul int64) {
	n := len(srcA)
	i := 0
	for ; i+8 <= n; i += 8 {
		dst[i] = srcA[i]*mul + srcB[i]
		dst[i+1] = srcA[i+1]*mul + srcB[i+1]
		dst[i+2] = srcA[i+2]*mul + srcB[i+2]
		dst[i+3] = srcA[i+3]*mul + srcB[i+3]
		dst[i+4] = srcA[i+4]*mul + srcB[i+4]
		dst[i+5] = srcA[i+5]*mul + srcB[i+5]
		dst[i+6] = srcA[i+6]*mul + srcB[i+6]
		dst[i+7] = srcA[i+7]*mul + srcB[i+7]
	}
	for ; i < n; i++ {
		dst[i] = srcA[i]*mul + srcB[i]
	}
}

// vecFilterAndSumI64 fuses predicate evaluation and summation with branchless
// 8-way unrolled accumulation (no intermediate selection vector).
func vecFilterAndSumI64(op VecCmpOp, fcol, scol []int64, fnulls, snulls []uint64, offset int, target int64, selIn []uint16) (sum, count int64) {
	n := min(len(fcol), len(scol))
	fcol, scol = fcol[:n], scol[:n]
	if selIn != nil {
		if fnulls == nil && snulls == nil {
			switch op {
			case VecCmpGT:
				for _, r := range selIn {
					if fcol[r] > target {
						sum += scol[r]
						count++
					}
				}
			case VecCmpGE:
				for _, r := range selIn {
					if fcol[r] >= target {
						sum += scol[r]
						count++
					}
				}
			case VecCmpLT:
				for _, r := range selIn {
					if fcol[r] < target {
						sum += scol[r]
						count++
					}
				}
			case VecCmpLE:
				for _, r := range selIn {
					if fcol[r] <= target {
						sum += scol[r]
						count++
					}
				}
			case VecCmpEQ:
				for _, r := range selIn {
					if fcol[r] == target {
						sum += scol[r]
						count++
					}
				}
			case VecCmpNE:
				for _, r := range selIn {
					if fcol[r] != target {
						sum += scol[r]
						count++
					}
				}
			}
			return sum, count
		}
		for _, r := range selIn {
			ri := int(r)
			if (fnulls != nil && vecIsNull(fnulls, offset+ri)) || (snulls != nil && vecIsNull(snulls, offset+ri)) {
				continue
			}
			if vecCmpI64(op, fcol[ri], target) {
				sum += scol[ri]
				count++
			}
		}
		return sum, count
	}
	if fnulls == nil && snulls == nil {
		var s0, s1, s2, s3, c0, c1, c2, c3 int64
		i := 0
		switch op {
		case VecCmpGT:
			for ; i+8 <= n; i += 8 {
				f := fcol[i : i+8]
				s := scol[i : i+8]
				m0, m1 := vecBoolI64(f[0] > target), vecBoolI64(f[1] > target)
				m2, m3 := vecBoolI64(f[2] > target), vecBoolI64(f[3] > target)
				s0 += s[0] & -m0
				s1 += s[1] & -m1
				s2 += s[2] & -m2
				s3 += s[3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
				m4, m5 := vecBoolI64(f[4] > target), vecBoolI64(f[5] > target)
				m6, m7 := vecBoolI64(f[6] > target), vecBoolI64(f[7] > target)
				s0 += s[4] & -m4
				s1 += s[5] & -m5
				s2 += s[6] & -m6
				s3 += s[7] & -m7
				c0 += m4
				c1 += m5
				c2 += m6
				c3 += m7
			}
			for ; i+4 <= n; i += 4 {
				m0, m1 := vecBoolI64(fcol[i] > target), vecBoolI64(fcol[i+1] > target)
				m2, m3 := vecBoolI64(fcol[i+2] > target), vecBoolI64(fcol[i+3] > target)
				s0 += scol[i] & -m0
				s1 += scol[i+1] & -m1
				s2 += scol[i+2] & -m2
				s3 += scol[i+3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
			}
		case VecCmpGE:
			for ; i+8 <= n; i += 8 {
				f := fcol[i : i+8]
				s := scol[i : i+8]
				m0, m1 := vecBoolI64(f[0] >= target), vecBoolI64(f[1] >= target)
				m2, m3 := vecBoolI64(f[2] >= target), vecBoolI64(f[3] >= target)
				s0 += s[0] & -m0
				s1 += s[1] & -m1
				s2 += s[2] & -m2
				s3 += s[3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
				m4, m5 := vecBoolI64(f[4] >= target), vecBoolI64(f[5] >= target)
				m6, m7 := vecBoolI64(f[6] >= target), vecBoolI64(f[7] >= target)
				s0 += s[4] & -m4
				s1 += s[5] & -m5
				s2 += s[6] & -m6
				s3 += s[7] & -m7
				c0 += m4
				c1 += m5
				c2 += m6
				c3 += m7
			}
			for ; i+4 <= n; i += 4 {
				m0, m1 := vecBoolI64(fcol[i] >= target), vecBoolI64(fcol[i+1] >= target)
				m2, m3 := vecBoolI64(fcol[i+2] >= target), vecBoolI64(fcol[i+3] >= target)
				s0 += scol[i] & -m0
				s1 += scol[i+1] & -m1
				s2 += scol[i+2] & -m2
				s3 += scol[i+3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
			}
		case VecCmpLT:
			for ; i+8 <= n; i += 8 {
				f := fcol[i : i+8]
				s := scol[i : i+8]
				m0, m1 := vecBoolI64(f[0] < target), vecBoolI64(f[1] < target)
				m2, m3 := vecBoolI64(f[2] < target), vecBoolI64(f[3] < target)
				s0 += s[0] & -m0
				s1 += s[1] & -m1
				s2 += s[2] & -m2
				s3 += s[3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
				m4, m5 := vecBoolI64(f[4] < target), vecBoolI64(f[5] < target)
				m6, m7 := vecBoolI64(f[6] < target), vecBoolI64(f[7] < target)
				s0 += s[4] & -m4
				s1 += s[5] & -m5
				s2 += s[6] & -m6
				s3 += s[7] & -m7
				c0 += m4
				c1 += m5
				c2 += m6
				c3 += m7
			}
			for ; i+4 <= n; i += 4 {
				m0, m1 := vecBoolI64(fcol[i] < target), vecBoolI64(fcol[i+1] < target)
				m2, m3 := vecBoolI64(fcol[i+2] < target), vecBoolI64(fcol[i+3] < target)
				s0 += scol[i] & -m0
				s1 += scol[i+1] & -m1
				s2 += scol[i+2] & -m2
				s3 += scol[i+3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
			}
		case VecCmpLE:
			for ; i+8 <= n; i += 8 {
				f := fcol[i : i+8]
				s := scol[i : i+8]
				m0, m1 := vecBoolI64(f[0] <= target), vecBoolI64(f[1] <= target)
				m2, m3 := vecBoolI64(f[2] <= target), vecBoolI64(f[3] <= target)
				s0 += s[0] & -m0
				s1 += s[1] & -m1
				s2 += s[2] & -m2
				s3 += s[3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
				m4, m5 := vecBoolI64(f[4] <= target), vecBoolI64(f[5] <= target)
				m6, m7 := vecBoolI64(f[6] <= target), vecBoolI64(f[7] <= target)
				s0 += s[4] & -m4
				s1 += s[5] & -m5
				s2 += s[6] & -m6
				s3 += s[7] & -m7
				c0 += m4
				c1 += m5
				c2 += m6
				c3 += m7
			}
			for ; i+4 <= n; i += 4 {
				m0, m1 := vecBoolI64(fcol[i] <= target), vecBoolI64(fcol[i+1] <= target)
				m2, m3 := vecBoolI64(fcol[i+2] <= target), vecBoolI64(fcol[i+3] <= target)
				s0 += scol[i] & -m0
				s1 += scol[i+1] & -m1
				s2 += scol[i+2] & -m2
				s3 += scol[i+3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
			}
		case VecCmpEQ:
			for ; i+8 <= n; i += 8 {
				f := fcol[i : i+8]
				s := scol[i : i+8]
				m0, m1 := vecBoolI64(f[0] == target), vecBoolI64(f[1] == target)
				m2, m3 := vecBoolI64(f[2] == target), vecBoolI64(f[3] == target)
				s0 += s[0] & -m0
				s1 += s[1] & -m1
				s2 += s[2] & -m2
				s3 += s[3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
				m4, m5 := vecBoolI64(f[4] == target), vecBoolI64(f[5] == target)
				m6, m7 := vecBoolI64(f[6] == target), vecBoolI64(f[7] == target)
				s0 += s[4] & -m4
				s1 += s[5] & -m5
				s2 += s[6] & -m6
				s3 += s[7] & -m7
				c0 += m4
				c1 += m5
				c2 += m6
				c3 += m7
			}
			for ; i+4 <= n; i += 4 {
				m0, m1 := vecBoolI64(fcol[i] == target), vecBoolI64(fcol[i+1] == target)
				m2, m3 := vecBoolI64(fcol[i+2] == target), vecBoolI64(fcol[i+3] == target)
				s0 += scol[i] & -m0
				s1 += scol[i+1] & -m1
				s2 += scol[i+2] & -m2
				s3 += scol[i+3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
			}
		case VecCmpNE:
			for ; i+8 <= n; i += 8 {
				f := fcol[i : i+8]
				s := scol[i : i+8]
				m0, m1 := vecBoolI64(f[0] != target), vecBoolI64(f[1] != target)
				m2, m3 := vecBoolI64(f[2] != target), vecBoolI64(f[3] != target)
				s0 += s[0] & -m0
				s1 += s[1] & -m1
				s2 += s[2] & -m2
				s3 += s[3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
				m4, m5 := vecBoolI64(f[4] != target), vecBoolI64(f[5] != target)
				m6, m7 := vecBoolI64(f[6] != target), vecBoolI64(f[7] != target)
				s0 += s[4] & -m4
				s1 += s[5] & -m5
				s2 += s[6] & -m6
				s3 += s[7] & -m7
				c0 += m4
				c1 += m5
				c2 += m6
				c3 += m7
			}
			for ; i+4 <= n; i += 4 {
				m0, m1 := vecBoolI64(fcol[i] != target), vecBoolI64(fcol[i+1] != target)
				m2, m3 := vecBoolI64(fcol[i+2] != target), vecBoolI64(fcol[i+3] != target)
				s0 += scol[i] & -m0
				s1 += scol[i+1] & -m1
				s2 += scol[i+2] & -m2
				s3 += scol[i+3] & -m3
				c0 += m0
				c1 += m1
				c2 += m2
				c3 += m3
			}
		}
		sum = (s0 + s1) + (s2 + s3)
		count = (c0 + c1) + (c2 + c3)
		for ; i < n; i++ {
			m := vecBoolI64(vecCmpI64(op, fcol[i], target))
			sum += scol[i] & -m
			count += m
		}
		return sum, count
	}
	for i := range n {
		if (fnulls != nil && vecIsNull(fnulls, offset+i)) || (snulls != nil && vecIsNull(snulls, offset+i)) {
			continue
		}
		if vecCmpI64(op, fcol[i], target) {
			sum += scol[i]
			count++
		}
	}
	return sum, count
}
