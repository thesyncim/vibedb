package exprjit

import "math"

// EvalInterpreted evaluates a verified program using pure safe Go with exact
// SQL 3-valued NULL semantics. Serves as both the automatic fallback (on -tags nojit,
// unsupported arch/OS, or rejected IR) and the differential fuzz oracle.
// Performs 0 B/op and 0 allocs/op warm.
func EvalInterpreted(p *Program, in *EvalInput, res *EvalResult) error {
	if err := p.CheckBounds(in); err != nil {
		return err
	}
	if res == nil {
		return ErrBounds
	}
	if in.RowCount == 0 {
		return nil
	}
	return p.evalRows(in, res)
}

func b2i64(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

func f64bits(v int64) float64 { return math.Float64frombits(uint64(v)) }

func evalColNull(colNulls []uint64, wordIdx int, bitMask uint64) bool {
	return len(colNulls) > 0 && (colNulls[wordIdx]&bitMask) != 0
}

func (p *Program) evalRows(in *EvalInput, res *EvalResult) error {
	var vals [MaxOps]int64
	var nulls [MaxOps]bool
	nodes := p.Nodes
	nRows := in.RowCount
	bitsetBits := in.BitsetBits
	if bitsetBits == 0 && len(in.Bitset) > 0 {
		bitsetBits = uint64(len(in.Bitset)) * 64
	}
	var slotBits [MaxBitsets]uint64
	for s := range MaxBitsets {
		if in.BitsetSlotsBits[s] > 0 {
			slotBits[s] = in.BitsetSlotsBits[s]
		} else if len(in.Bitsets[s]) > 0 {
			slotBits[s] = uint64(len(in.Bitsets[s])) * 64
		}
	}

	if p.Sink == SinkFilterBitmask && len(in.OutBitmask) > 0 {
		clear(in.OutBitmask[:(nRows+63)>>6])
	}
	if (p.Sink == SinkProjectI64 || p.Sink == SinkProjectF64) && len(in.OutNulls) > 0 {
		clear(in.OutNulls[:(nRows+63)>>6])
	}

	for r := range nRows {
		wordIdx := r >> 6
		bitMask := uint64(1) << (uint(r) & 63)
		for i := range nodes {
			evalNode(&nodes[i], i, r, wordIdx, bitMask, in, bitsetBits, &slotBits, &vals, &nulls)
		}
		p.applyRowSink(in, res, r, wordIdx, bitMask, &vals, &nulls)
	}
	return nil
}

func evalNode(n *Node, i, r, wordIdx int, bitMask uint64, in *EvalInput, bitsetBits uint64, slotBits *[MaxBitsets]uint64, vals *[MaxOps]int64, nulls *[MaxOps]bool) {
	switch n.Op {
	case OpColRef:
		c := int(n.Col)
		vals[i] = in.Cols[c][r]
		nulls[i] = evalColNull(in.ColNulls[c], wordIdx, bitMask)
	case OpF64ColRef:
		c := int(n.Col)
		vals[i] = int64(math.Float64bits(in.F64Cols[c][r]))
		nulls[i] = evalColNull(in.ColNulls[c], wordIdx, bitMask)
	case OpConstI64, OpF64Const:
		vals[i] = n.Imm
		nulls[i] = false
	case OpNeg:
		vals[i] = -vals[n.A]
		nulls[i] = nulls[n.A]
	case OpAbs:
		v := vals[n.A]
		if v < 0 {
			v = -v
		}
		vals[i] = v
		nulls[i] = nulls[n.A]
	case OpAdd:
		vals[i] = vals[n.A] + vals[n.B]
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpSub:
		vals[i] = vals[n.A] - vals[n.B]
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpMul:
		vals[i] = vals[n.A] * vals[n.B]
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpBitAnd:
		vals[i] = vals[n.A] & vals[n.B]
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpBitOr:
		vals[i] = vals[n.A] | vals[n.B]
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpBitXor:
		vals[i] = vals[n.A] ^ vals[n.B]
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpShl:
		vals[i] = vals[n.A] << (uint64(vals[n.B]) & 63)
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpShr:
		vals[i] = vals[n.A] >> (uint64(vals[n.B]) & 63)
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpEq:
		vals[i] = b2i64(vals[n.A] == vals[n.B])
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpNe:
		vals[i] = b2i64(vals[n.A] != vals[n.B])
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpLt:
		vals[i] = b2i64(vals[n.A] < vals[n.B])
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpLe:
		vals[i] = b2i64(vals[n.A] <= vals[n.B])
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpGt:
		vals[i] = b2i64(vals[n.A] > vals[n.B])
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpGe:
		vals[i] = b2i64(vals[n.A] >= vals[n.B])
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpBetween:
		v := vals[n.A]
		vals[i] = b2i64(v >= vals[n.B] && v <= vals[n.C])
		nulls[i] = nulls[n.A] || nulls[n.B] || nulls[n.C]
	case OpNot:
		vals[i] = vals[n.A] ^ 1
		nulls[i] = nulls[n.A]
	case OpAnd:
		aF := !nulls[n.A] && vals[n.A] == 0
		bF := !nulls[n.B] && vals[n.B] == 0
		if aF || bF {
			vals[i], nulls[i] = 0, false
		} else if nulls[n.A] || nulls[n.B] {
			vals[i], nulls[i] = 0, true
		} else {
			vals[i], nulls[i] = vals[n.A]&vals[n.B], false
		}
	case OpOr:
		aT := !nulls[n.A] && vals[n.A] != 0
		bT := !nulls[n.B] && vals[n.B] != 0
		if aT || bT {
			vals[i], nulls[i] = 1, false
		} else if nulls[n.A] || nulls[n.B] {
			vals[i], nulls[i] = 0, true
		} else {
			vals[i], nulls[i] = 0, false
		}
	case OpSelect, OpF64Select:
		if !nulls[n.A] && vals[n.A] != 0 {
			vals[i], nulls[i] = vals[n.B], nulls[n.B]
		} else {
			vals[i], nulls[i] = vals[n.C], nulls[n.C]
		}
	case OpCoalesce, OpF64Coalesce:
		if !nulls[n.A] {
			vals[i], nulls[i] = vals[n.A], false
		} else {
			vals[i], nulls[i] = vals[n.B], nulls[n.B]
		}
	case OpIsNull, OpF64IsNull:
		vals[i], nulls[i] = b2i64(nulls[n.A]), false
	case OpIsNotNull, OpF64IsNotNull:
		vals[i], nulls[i] = b2i64(!nulls[n.A]), false
	case OpMin2:
		vals[i] = min(vals[n.A], vals[n.B])
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpMax2:
		vals[i] = max(vals[n.A], vals[n.B])
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpDivConst:
		if n.Imm == -1 {
			vals[i] = -vals[n.A]
		} else {
			vals[i] = vals[n.A] / n.Imm
		}
		nulls[i] = nulls[n.A]
	case OpModConst:
		if n.Imm == -1 {
			vals[i] = 0
		} else {
			vals[i] = vals[n.A] % n.Imm
		}
		nulls[i] = nulls[n.A]
	case OpInBitset64:
		d := uint64(vals[n.A]) - uint64(n.Imm)
		vals[i] = b2i64(d < 64 && ((n.Mask>>d)&1) != 0)
		nulls[i] = nulls[n.A]
	case OpBitsetLookup:
		k := uint64(vals[n.A])
		vals[i] = b2i64(k < bitsetBits && ((in.Bitset[k>>6]>>(k&63))&1) != 0)
		nulls[i] = nulls[n.A]
	case OpBitsetSlot:
		s := int(n.Imm)
		k := uint64(vals[n.A])
		vals[i] = b2i64(k < slotBits[s] && ((in.Bitsets[s][k>>6]>>(k&63))&1) != 0)
		nulls[i] = nulls[n.A]
	case OpF64Neg:
		vals[i] = int64(uint64(vals[n.A]) ^ (uint64(1) << 63))
		nulls[i] = nulls[n.A]
	case OpF64Abs:
		vals[i] = int64(uint64(vals[n.A]) &^ (uint64(1) << 63))
		nulls[i] = nulls[n.A]
	case OpF64Add:
		vals[i] = int64(math.Float64bits(f64bits(vals[n.A]) + f64bits(vals[n.B])))
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpF64Sub:
		vals[i] = int64(math.Float64bits(f64bits(vals[n.A]) - f64bits(vals[n.B])))
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpF64Mul:
		vals[i] = int64(math.Float64bits(f64bits(vals[n.A]) * f64bits(vals[n.B])))
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpF64Div:
		vals[i] = int64(math.Float64bits(f64bits(vals[n.A]) / f64bits(vals[n.B])))
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpF64Eq:
		vals[i] = b2i64(f64bits(vals[n.A]) == f64bits(vals[n.B]))
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpF64Ne:
		vals[i] = b2i64(f64bits(vals[n.A]) != f64bits(vals[n.B]))
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpF64Lt:
		vals[i] = b2i64(f64bits(vals[n.A]) < f64bits(vals[n.B]))
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpF64Le:
		vals[i] = b2i64(f64bits(vals[n.A]) <= f64bits(vals[n.B]))
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpF64Gt:
		vals[i] = b2i64(f64bits(vals[n.A]) > f64bits(vals[n.B]))
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpF64Ge:
		vals[i] = b2i64(f64bits(vals[n.A]) >= f64bits(vals[n.B]))
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpI64ToF64:
		vals[i] = int64(math.Float64bits(float64(vals[n.A])))
		nulls[i] = nulls[n.A]
	case OpPrefixEq:
		vals[i] = b2i64(uint64(vals[n.A]) == uint64(vals[n.B]))
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpPrefixLt:
		vals[i] = b2i64(uint64(vals[n.A]) < uint64(vals[n.B]))
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpHashMix64:
		vals[i] = int64(HashMix64(uint64(vals[n.A])))
		nulls[i] = nulls[n.A]
	case OpNullIf:
		if !nulls[n.A] && !nulls[n.B] && vals[n.A] == vals[n.B] {
			vals[i], nulls[i] = 0, true
		} else {
			vals[i], nulls[i] = vals[n.A], nulls[n.A]
		}
	case OpIsDistinctFrom:
		if nulls[n.A] && nulls[n.B] {
			vals[i] = 0
		} else {
			vals[i] = b2i64(nulls[n.A] != nulls[n.B] || vals[n.A] != vals[n.B])
		}
		nulls[i] = false
	case OpF64Between:
		a := f64bits(vals[n.A])
		vals[i] = b2i64(a >= f64bits(vals[n.B]) && a <= f64bits(vals[n.C]))
		nulls[i] = nulls[n.A] || nulls[n.B] || nulls[n.C]
	case OpF64Min2:
		if f64bits(vals[n.A]) <= f64bits(vals[n.B]) {
			vals[i] = vals[n.A]
		} else {
			vals[i] = vals[n.B]
		}
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpF64Max2:
		if f64bits(vals[n.A]) >= f64bits(vals[n.B]) {
			vals[i] = vals[n.A]
		} else {
			vals[i] = vals[n.B]
		}
		nulls[i] = nulls[n.A] || nulls[n.B]
	case OpF64Sqrt:
		vals[i] = int64(math.Float64bits(math.Sqrt(f64bits(vals[n.A]))))
		nulls[i] = nulls[n.A]
	case OpF64ToI64Trunc:
		vals[i] = F64ToI64Trunc(f64bits(vals[n.A]))
		nulls[i] = nulls[n.A]
	}
}

func (p *Program) applyRowSink(in *EvalInput, res *EvalResult, r, wordIdx int, bitMask uint64, vals *[MaxOps]int64, nulls *[MaxOps]bool) {
	valIdx := p.ValueNode
	if p.Sink == SinkProjectI64 || p.Sink == SinkProjectF64 {
		if p.Sink == SinkProjectI64 {
			in.OutI64[r] = vals[valIdx]
		} else {
			in.OutF64[r] = f64bits(vals[valIdx])
		}
		if nulls[valIdx] {
			if len(in.OutNulls) > 0 {
				in.OutNulls[wordIdx] |= bitMask
			}
		} else {
			res.Count++
		}
		return
	}
	if p.FilterNode >= 0 && (nulls[p.FilterNode] || vals[p.FilterNode] == 0) {
		return
	}
	grpCol := p.GroupCol
	maxGrp := uint64(p.MaxGroups)
	rowBase := uint32(in.RowBase)
	switch p.Sink {
	case SinkCount:
		res.Count++
	case SinkSumI64:
		if !nulls[valIdx] {
			res.Sum += vals[valIdx]
			res.Count++
		}
	case SinkMinMaxSumCount:
		if !nulls[valIdx] {
			v := vals[valIdx]
			res.Sum += v
			if !res.HasMin {
				res.Min, res.Max, res.HasMin = v, v, true
			} else {
				res.Min = min(res.Min, v)
				res.Max = max(res.Max, v)
			}
			res.Count++
		}
	case SinkFilterIndices:
		in.OutIndices[res.Count] = rowBase + uint32(r)
		res.Count++
	case SinkFilterBitmask:
		in.OutBitmask[wordIdx] |= bitMask
		res.Count++
	case SinkGroupCodeSum, SinkGroupMinMaxSumCount:
		if nulls[valIdx] || evalColNull(in.ColNulls[grpCol], wordIdx, bitMask) {
			return
		}
		g := uint64(in.Cols[grpCol][r])
		if g >= maxGrp {
			return
		}
		v := vals[valIdx]
		in.GroupSums[g] += v
		if p.Sink == SinkGroupMinMaxSumCount {
			if in.GroupCounts[g] == 0 {
				in.GroupMins[g], in.GroupMaxs[g] = v, v
			} else {
				in.GroupMins[g] = min(in.GroupMins[g], v)
				in.GroupMaxs[g] = max(in.GroupMaxs[g], v)
			}
		}
		in.GroupCounts[g]++
		res.Count++
	case SinkSumF64:
		if !nulls[valIdx] {
			res.SumF64 += f64bits(vals[valIdx])
			res.Count++
		}
	case SinkMinMaxSumCountF64:
		if !nulls[valIdx] {
			v := f64bits(vals[valIdx])
			res.SumF64 += v
			if !res.HasMin {
				res.MinF64, res.MaxF64, res.HasMin = v, v, true
			} else {
				if v < res.MinF64 {
					res.MinF64 = v
				}
				if v > res.MaxF64 {
					res.MaxF64 = v
				}
			}
			res.Count++
		}
	case SinkGroupCodeSumF64:
		if nulls[valIdx] || evalColNull(in.ColNulls[grpCol], wordIdx, bitMask) {
			return
		}
		g := uint64(in.Cols[grpCol][r])
		if g < maxGrp {
			cur := f64bits(in.GroupSums[g])
			in.GroupSums[g] = int64(math.Float64bits(cur + f64bits(vals[valIdx])))
			in.GroupCounts[g]++
			res.Count++
		}
	case SinkHashGroupSum:
		if nulls[valIdx] || evalColNull(in.ColNulls[grpCol], wordIdx, bitMask) {
			return
		}
		key := in.Cols[grpCol][r]
		val := vals[valIdx]
		hCap := uint64(len(in.HashKeys))
		hMask := hCap - 1
		slot := HashMix64(uint64(key)) & hMask
		for range hCap {
			if in.HashCounts[slot] == 0 {
				in.HashKeys[slot], in.HashSums[slot], in.HashCounts[slot] = key, val, 1
				res.Count++
				return
			}
			if in.HashKeys[slot] == key {
				in.HashSums[slot] += val
				in.HashCounts[slot]++
				res.Count++
				return
			}
			slot = (slot + 1) & hMask
		}
		res.HashOverflow = true
	case SinkTopKF64:
		if !nulls[valIdx] && in.TopK > 0 {
			in.topKF64Insert(res, int32(rowBase+uint32(r)), f64bits(vals[valIdx]))
		}
	}
}
