package query

import "math"

// UniversalVecVM holds reusable register and output-string-arena storage so
// warm EvalBatch calls execute with 0 B/op, 0 allocs/op.
// Not safe for concurrent use by multiple goroutines.
type UniversalVecVM struct {
	Regs     []UVecReg
	OutArena []byte
	tmpLower []byte
}

func (vm *UniversalVecVM) ensureRegs(n int) {
	if cap(vm.Regs) < n {
		vm.Regs = make([]UVecReg, n)
	} else {
		vm.Regs = vm.Regs[:n]
	}
}

func (vm *UniversalVecVM) copySelectedLane(dst, src *UVecReg, i int, srcAr []byte, copyToOut bool) {
	if src.Null.IsNull(i) {
		dst.Null.SetNull(i)
		return
	}
	dst.Null.SetValid(i)
	switch dst.Kind {
	case UVecTypeFloat64:
		dst.F64[i] = src.F64[i]
	case UVecTypeString:
		sv := src.Str[i]
		if copyToOut && sv.Len > UVecShortMax {
			var buf [UVecShortMax]byte
			sv = MakeVecStringViewBytes(sv.Bytes(srcAr, &buf), &vm.OutArena)
		}
		dst.Str[i] = sv
	default:
		dst.I64[i] = src.I64[i]
	}
}

// EvalBatch executes prog over batch (up to 1,024 rows) with exact 3-valued
// SQL NULL semantics and zero heap allocations warm.
func (vm *UniversalVecVM) EvalBatch(prog *UVecProgram, batch *UVecBatch) error {
	if prog == nil || batch == nil || prog.NumRegs <= 0 || batch.Rows < 0 || batch.Rows > UVecBatchRows {
		return ErrUVecInvalidProgram
	}
	n := batch.Rows
	vm.ensureRegs(prog.NumRegs)
	vm.OutArena = vm.OutArena[:0]
	inArena := batch.StrArena
	var outBacked uint64

	regArena := func(r int) []byte {
		if r < 64 && outBacked&(uint64(1)<<uint(r)) != 0 {
			return vm.OutArena
		}
		return inArena
	}
	isOutBacked := func(r int) bool {
		return r < 64 && outBacked&(uint64(1)<<uint(r)) != 0
	}
	setOutBacked := func(r int, v bool) {
		if r >= 64 {
			return
		}
		if v {
			outBacked |= uint64(1) << uint(r)
		} else {
			outBacked &^= uint64(1) << uint(r)
		}
	}

	words := (n + 63) >> 6
	for idx := range prog.Instrs {
		ins := &prog.Instrs[idx]
		if ins.Dst < 0 || ins.Dst >= len(vm.Regs) {
			return ErrUVecInvalidProgram
		}
		dst := &vm.Regs[ins.Dst]

		switch ins.Op {
		case UVecOpLoadCol:
			if ins.A < 0 || ins.A >= len(batch.Cols) {
				return ErrUVecInvalidProgram
			}
			src := &batch.Cols[ins.A]
			dst.Kind = src.Kind
			dst.Null = src.Null
			setOutBacked(ins.Dst, false)
			switch src.Kind {
			case UVecTypeFloat64:
				copy(dst.F64[:n], src.F64[:n])
			case UVecTypeString:
				copy(dst.Str[:n], src.Str[:n])
			default:
				copy(dst.I64[:n], src.I64[:n])
			}

		case UVecOpConstInt:
			dst.Kind = ins.Kind
			if dst.Kind == 0 {
				dst.Kind = UVecTypeInt64
			}
			dst.Null.ClearAll()
			for i := range n {
				dst.I64[i] = ins.ImmI64
			}

		case UVecOpConstFloat:
			dst.Kind = UVecTypeFloat64
			dst.Null.ClearAll()
			for i := range n {
				dst.F64[i] = ins.ImmF64
			}

		case UVecOpConstString:
			dst.Kind = UVecTypeString
			dst.Null.ClearAll()
			lit := prog.StrLits[ins.ImmLitID]
			if lit.Len > UVecShortMax {
				var buf [UVecShortMax]byte
				lit = MakeVecStringViewBytes(lit.Bytes(prog.LitArena, &buf), &vm.OutArena)
				setOutBacked(ins.Dst, true)
			} else {
				setOutBacked(ins.Dst, false)
			}
			for i := range n {
				dst.Str[i] = lit
			}

		case UVecOpConstNull:
			dst.Kind = ins.Kind
			dst.Null.SetAll()

		case UVecOpAdd, UVecOpSub, UVecOpMul, UVecOpDiv, UVecOpMod:
			a, b := &vm.Regs[ins.A], &vm.Regs[ins.B]
			dst.Kind = a.Kind
			for w := range words {
				dst.Null[w] = a.Null[w] | b.Null[w]
			}
			if a.Kind == UVecTypeFloat64 {
				for i := range n {
					if dst.Null.IsNull(i) {
						continue
					}
					switch ins.Op {
					case UVecOpAdd:
						dst.F64[i] = a.F64[i] + b.F64[i]
					case UVecOpSub:
						dst.F64[i] = a.F64[i] - b.F64[i]
					case UVecOpMul:
						dst.F64[i] = a.F64[i] * b.F64[i]
					case UVecOpDiv:
						if b.F64[i] == 0 {
							dst.Null.SetNull(i)
						} else {
							dst.F64[i] = a.F64[i] / b.F64[i]
						}
					case UVecOpMod:
						if b.F64[i] == 0 {
							dst.Null.SetNull(i)
						} else {
							dst.F64[i] = math.Mod(a.F64[i], b.F64[i])
						}
					}
				}
			} else {
				for i := range n {
					if dst.Null.IsNull(i) {
						continue
					}
					switch ins.Op {
					case UVecOpAdd:
						dst.I64[i] = a.I64[i] + b.I64[i]
					case UVecOpSub:
						dst.I64[i] = a.I64[i] - b.I64[i]
					case UVecOpMul:
						dst.I64[i] = a.I64[i] * b.I64[i]
					case UVecOpDiv:
						if b.I64[i] == 0 {
							dst.Null.SetNull(i)
						} else {
							dst.I64[i] = a.I64[i] / b.I64[i]
						}
					case UVecOpMod:
						if b.I64[i] == 0 {
							dst.Null.SetNull(i)
						} else {
							dst.I64[i] = a.I64[i] % b.I64[i]
						}
					}
				}
			}

		case UVecOpEq, UVecOpNE, UVecOpLT, UVecOpLE, UVecOpGT, UVecOpGE:
			a, b := &vm.Regs[ins.A], &vm.Regs[ins.B]
			cmpOp := uvecCmpToVecCmp(ins.Op)
			dst.Kind = UVecTypeBool
			for w := range words {
				dst.Null[w] = a.Null[w] | b.Null[w]
			}
			switch a.Kind {
			case UVecTypeFloat64:
				for i := range n {
					if dst.Null.IsNull(i) {
						dst.I64[i] = 0
						continue
					}
					dst.I64[i] = vecBoolI64(vecCmpF64(cmpOp, a.F64[i], b.F64[i]))
				}
			case UVecTypeString:
				arA, arB := regArena(ins.A), regArena(ins.B)
				for i := range n {
					if dst.Null.IsNull(i) {
						dst.I64[i] = 0
						continue
					}
					var ok bool
					switch ins.Op {
					case UVecOpEq:
						ok = a.Str[i].Equal(b.Str[i], arA, arB)
					case UVecOpNE:
						ok = !a.Str[i].Equal(b.Str[i], arA, arB)
					case UVecOpLT:
						ok = a.Str[i].Compare(b.Str[i], arA, arB) < 0
					case UVecOpLE:
						ok = a.Str[i].Compare(b.Str[i], arA, arB) <= 0
					case UVecOpGT:
						ok = a.Str[i].Compare(b.Str[i], arA, arB) > 0
					case UVecOpGE:
						ok = a.Str[i].Compare(b.Str[i], arA, arB) >= 0
					}
					dst.I64[i] = vecBoolI64(ok)
				}
			default:
				for i := range n {
					if dst.Null.IsNull(i) {
						dst.I64[i] = 0
						continue
					}
					dst.I64[i] = vecBoolI64(vecCmpI64(cmpOp, a.I64[i], b.I64[i]))
				}
			}

		case UVecOpAnd:
			a, b := &vm.Regs[ins.A], &vm.Regs[ins.B]
			dst.Kind = UVecTypeBool
			for i := range n {
				aNull, bNull := a.Null.IsNull(i), b.Null.IsNull(i)
				if (!aNull && a.I64[i] == 0) || (!bNull && b.I64[i] == 0) {
					dst.I64[i] = 0
					dst.Null.SetValid(i)
				} else if !aNull && !bNull {
					dst.I64[i] = 1
					dst.Null.SetValid(i)
				} else {
					dst.I64[i] = 0
					dst.Null.SetNull(i)
				}
			}

		case UVecOpOr:
			a, b := &vm.Regs[ins.A], &vm.Regs[ins.B]
			dst.Kind = UVecTypeBool
			for i := range n {
				aNull, bNull := a.Null.IsNull(i), b.Null.IsNull(i)
				if (!aNull && a.I64[i] != 0) || (!bNull && b.I64[i] != 0) {
					dst.I64[i] = 1
					dst.Null.SetValid(i)
				} else if !aNull && !bNull {
					dst.I64[i] = 0
					dst.Null.SetValid(i)
				} else {
					dst.I64[i] = 0
					dst.Null.SetNull(i)
				}
			}

		case UVecOpNot:
			a := &vm.Regs[ins.A]
			dst.Kind = UVecTypeBool
			dst.Null = a.Null
			for i := range n {
				if dst.Null.IsNull(i) {
					dst.I64[i] = 0
				} else {
					dst.I64[i] = vecBoolI64(a.I64[i] == 0)
				}
			}

		case UVecOpIsNull:
			a := &vm.Regs[ins.A]
			dst.Kind = UVecTypeBool
			dst.Null.ClearAll()
			for i := range n {
				dst.I64[i] = vecBoolI64(a.Null.IsNull(i))
			}

		case UVecOpIsNotNull:
			a := &vm.Regs[ins.A]
			dst.Kind = UVecTypeBool
			dst.Null.ClearAll()
			for i := range n {
				dst.I64[i] = vecBoolI64(!a.Null.IsNull(i))
			}

		case UVecOpCaseWhen, UVecOpCoalesce:
			a, b := &vm.Regs[ins.A], &vm.Regs[ins.B]
			var cond *UVecReg
			if ins.Op == UVecOpCaseWhen {
				cond = &vm.Regs[ins.C]
			}
			dst.Kind = a.Kind
			arA, arB := regArena(ins.A), regArena(ins.B)
			aInOut, bInOut := isOutBacked(ins.A), isOutBacked(ins.B)
			strFromOut := a.Kind == UVecTypeString && (aInOut || bInOut)
			setOutBacked(ins.Dst, strFromOut)
			for i := range n {
				takeA := !a.Null.IsNull(i)
				if cond != nil {
					takeA = !cond.Null.IsNull(i) && cond.I64[i] != 0
				}
				if takeA {
					vm.copySelectedLane(dst, a, i, arA, strFromOut && !aInOut)
				} else {
					vm.copySelectedLane(dst, b, i, arB, strFromOut && !bInOut)
				}
			}

		case UVecOpInInt64:
			a := &vm.Regs[ins.A]
			set := &prog.InIntSets[ins.ImmLitID]
			dst.Kind = UVecTypeBool
			for i := range n {
				if a.Null.IsNull(i) {
					dst.I64[i] = 0
					dst.Null.SetNull(i)
					continue
				}
				found := false
				for _, v := range set.Values {
					if v == a.I64[i] {
						found = true
						break
					}
				}
				setInResult(dst, i, found, set.HasNull)
			}

		case UVecOpInString:
			a := &vm.Regs[ins.A]
			set := &prog.InStrSets[ins.ImmLitID]
			arA := regArena(ins.A)
			dst.Kind = UVecTypeBool
			for i := range n {
				if a.Null.IsNull(i) {
					dst.I64[i] = 0
					dst.Null.SetNull(i)
					continue
				}
				found := false
				for _, sv := range set.Values {
					if a.Str[i].Equal(sv, arA, set.Arena) {
						found = true
						break
					}
				}
				setInResult(dst, i, found, set.HasNull)
			}

		case UVecOpLike:
			a := &vm.Regs[ins.A]
			pat := &prog.LikePats[ins.ImmLitID]
			arA := regArena(ins.A)
			dst.Kind = UVecTypeBool
			dst.Null = a.Null
			var buf [UVecShortMax]byte
			for i := range n {
				if dst.Null.IsNull(i) {
					dst.I64[i] = 0
				} else {
					dst.I64[i] = vecBoolI64(pat.match(a.Str[i], arA, &buf))
				}
			}

		case UVecOpStartsWith:
			a := &vm.Regs[ins.A]
			lit := prog.StrLits[ins.ImmLitID]
			var litBuf [UVecShortMax]byte
			litBytes := lit.Bytes(prog.LitArena, &litBuf)
			arA := regArena(ins.A)
			dst.Kind = UVecTypeBool
			dst.Null = a.Null
			for i := range n {
				if dst.Null.IsNull(i) {
					dst.I64[i] = 0
				} else {
					dst.I64[i] = vecBoolI64(a.Str[i].StartsWith(lit, litBytes, arA))
				}
			}

		case UVecOpLowerASCII:
			a := &vm.Regs[ins.A]
			arA := regArena(ins.A)
			dst.Kind = UVecTypeString
			dst.Null = a.Null
			setOutBacked(ins.Dst, true)
			var buf [UVecShortMax]byte
			var outShort [UVecShortMax]byte
			for i := range n {
				if dst.Null.IsNull(i) {
					dst.Str[i] = VecStringView{}
					continue
				}
				srcB := a.Str[i].Bytes(arA, &buf)
				slen := len(srcB)
				if slen == 0 {
					dst.Str[i] = VecStringView{}
					continue
				}
				if slen <= UVecShortMax {
					uvecLowerASCIIFixed(srcB, outShort[:slen])
					dst.Str[i] = MakeVecStringViewBytes(outShort[:slen], &vm.OutArena)
					continue
				}
				off := len(vm.OutArena)
				if cap(vm.OutArena)-off < slen {
					grown := make([]byte, off+slen, max(cap(vm.OutArena)*2, off+slen))
					copy(grown, vm.OutArena)
					vm.OutArena = grown
				} else {
					vm.OutArena = vm.OutArena[:off+slen]
				}
				uvecLowerASCIIFixed(srcB, vm.OutArena[off:off+slen])
				var v VecStringView
				v.Len = uint32(slen)
				copy(v.Prefix[:], vm.OutArena[off:off+4])
				v.Offset = uint64(off)
				dst.Str[i] = v
			}

		case UVecOpSubstr:
			a := &vm.Regs[ins.A]
			arA := regArena(ins.A)
			start1, length, hasLen := ins.B, ins.C, ins.ImmI64 != 0
			dst.Kind = UVecTypeString
			dst.Null = a.Null
			setOutBacked(ins.Dst, true)
			var buf [UVecShortMax]byte
			for i := range n {
				if dst.Null.IsNull(i) || (hasLen && length <= 0) {
					dst.Str[i] = VecStringView{}
					continue
				}
				srcB := a.Str[i].Bytes(arA, &buf)
				sIdx := start1 - 1
				if sIdx < 0 {
					if hasLen {
						lengthAdj := min(length+sIdx, len(srcB))
						if lengthAdj <= 0 {
							dst.Str[i] = VecStringView{}
							continue
						}
						dst.Str[i] = MakeVecStringViewBytes(srcB[:lengthAdj], &vm.OutArena)
						continue
					}
					sIdx = 0
				}
				if sIdx >= len(srcB) {
					dst.Str[i] = VecStringView{}
					continue
				}
				end := len(srcB)
				if hasLen && sIdx+length < end {
					end = sIdx + length
				}
				dst.Str[i] = MakeVecStringViewBytes(srcB[sIdx:end], &vm.OutArena)
			}

		case UVecOpDateTrunc:
			a := &vm.Regs[ins.A]
			dst.Kind = a.Kind
			dst.Null = a.Null
			if a.Kind == UVecTypeDate {
				hasPrev := false
				var prevIn, prevOut int64
				for i := range n {
					if !dst.Null.IsNull(i) {
						v := a.I64[i]
						if hasPrev && v == prevIn {
							dst.I64[i] = prevOut
						} else {
							prevIn = v
							prevOut = uvecDateTruncDay(v, ins.Unit)
							hasPrev = true
							dst.I64[i] = prevOut
						}
					}
				}
			} else if ins.Unit == UVecUnitDay || ins.Unit == UVecUnitWeek || ins.Unit == UVecUnitMonth || ins.Unit == UVecUnitQuarter || ins.Unit == UVecUnitYear {
				hasPrev := false
				var prevStart, prevEnd, prevOut int64
				for i := range n {
					if !dst.Null.IsNull(i) {
						v := a.I64[i]
						if hasPrev && v >= prevStart && v < prevEnd {
							dst.I64[i] = prevOut
						} else {
							day := uvecFloorDiv(v, uvecMicrosPerDay)
							prevStart = day * uvecMicrosPerDay
							if prevStart <= math.MaxInt64-uvecMicrosPerDay {
								prevEnd = prevStart + uvecMicrosPerDay
								hasPrev = true
							} else {
								hasPrev = false
							}
							if ins.Unit == UVecUnitDay {
								prevOut = prevStart
							} else {
								prevOut = uvecDateTruncDay(day, ins.Unit) * uvecMicrosPerDay
							}
							dst.I64[i] = prevOut
						}
					}
				}
			} else {
				for i := range n {
					if !dst.Null.IsNull(i) {
						dst.I64[i] = uvecDateTruncMicros(a.I64[i], ins.Unit)
					}
				}
			}

		case UVecOpExtract:
			a := &vm.Regs[ins.A]
			dst.Kind = UVecTypeInt64
			dst.Null = a.Null
			if a.Kind == UVecTypeDate {
				hasPrev := false
				var prevIn, prevOut int64
				for i := range n {
					if !dst.Null.IsNull(i) {
						v := a.I64[i]
						if hasPrev && v == prevIn {
							dst.I64[i] = prevOut
						} else {
							prevIn = v
							prevOut = uvecExtractFromDays(v, ins.Unit)
							hasPrev = true
							dst.I64[i] = prevOut
						}
					}
				}
			} else if ins.Unit == UVecUnitYear || ins.Unit == UVecUnitQuarter || ins.Unit == UVecUnitMonth || ins.Unit == UVecUnitDay || ins.Unit == UVecUnitDOW || ins.Unit == UVecUnitDOY {
				hasPrev := false
				var prevStart, prevEnd, prevOut int64
				for i := range n {
					if !dst.Null.IsNull(i) {
						v := a.I64[i]
						if hasPrev && v >= prevStart && v < prevEnd {
							dst.I64[i] = prevOut
						} else {
							day := uvecFloorDiv(v, uvecMicrosPerDay)
							prevStart = day * uvecMicrosPerDay
							if prevStart <= math.MaxInt64-uvecMicrosPerDay {
								prevEnd = prevStart + uvecMicrosPerDay
								hasPrev = true
							} else {
								hasPrev = false
							}
							prevOut = uvecExtractFromDays(day, ins.Unit)
							dst.I64[i] = prevOut
						}
					}
				}
			} else {
				for i := range n {
					if !dst.Null.IsNull(i) {
						dst.I64[i] = uvecExtractFromMicros(a.I64[i], ins.Unit)
					}
				}
			}

		default:
			return ErrUVecInvalidProgram
		}
	}
	return nil
}

func setInResult(dst *UVecReg, i int, found, hasNull bool) {
	if found {
		dst.I64[i] = 1
		dst.Null.SetValid(i)
	} else if hasNull {
		dst.I64[i] = 0
		dst.Null.SetNull(i)
	} else {
		dst.I64[i] = 0
		dst.Null.SetValid(i)
	}
}

// FilterInto appends all row indices in [0, rows) where condReg is strictly TRUE
// (non-NULL and I64[i] != 0) into dst[:0]. Zero allocations.
func (vm *UniversalVecVM) FilterInto(dst []uint16, condReg, rows int) []uint16 {
	dst = dst[:0]
	if condReg < 0 || condReg >= len(vm.Regs) {
		return dst
	}
	r := &vm.Regs[condReg]
	for i := range rows {
		if !r.Null.IsNull(i) && r.I64[i] != 0 {
			dst = append(dst, uint16(i))
		}
	}
	return dst
}
