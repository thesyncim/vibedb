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

func (p *Program) evalRows(in *EvalInput, res *EvalResult) error {
	var vals [MaxOps]int64
	var nulls [MaxOps]bool
	nodes := p.Nodes
	nRows := in.RowCount
	rowBase := uint32(in.RowBase)
	filtIdx := p.FilterNode
	valIdx := p.ValueNode
	grpCol := p.GroupCol
	maxGrp := uint64(p.MaxGroups)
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
			n := &nodes[i]
			switch n.Op {
			case OpColRef:
				c := int(n.Col)
				vals[i] = in.Cols[c][r]
				if len(in.ColNulls[c]) > 0 {
					nulls[i] = (in.ColNulls[c][wordIdx] & bitMask) != 0
				} else {
					nulls[i] = false
				}
			case OpConstI64:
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
				if vals[n.A] == vals[n.B] {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpNe:
				if vals[n.A] != vals[n.B] {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpLt:
				if vals[n.A] < vals[n.B] {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpLe:
				if vals[n.A] <= vals[n.B] {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpGt:
				if vals[n.A] > vals[n.B] {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpGe:
				if vals[n.A] >= vals[n.B] {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpBetween:
				v := vals[n.A]
				if v >= vals[n.B] && v <= vals[n.C] {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B] || nulls[n.C]
			case OpNot:
				vals[i] = vals[n.A] ^ 1
				nulls[i] = nulls[n.A]
			case OpAnd:
				aF := !nulls[n.A] && vals[n.A] == 0
				bF := !nulls[n.B] && vals[n.B] == 0
				if aF || bF {
					vals[i] = 0
					nulls[i] = false
				} else if nulls[n.A] || nulls[n.B] {
					vals[i] = 0
					nulls[i] = true
				} else {
					vals[i] = vals[n.A] & vals[n.B]
					nulls[i] = false
				}
			case OpOr:
				aT := !nulls[n.A] && vals[n.A] != 0
				bT := !nulls[n.B] && vals[n.B] != 0
				if aT || bT {
					vals[i] = 1
					nulls[i] = false
				} else if nulls[n.A] || nulls[n.B] {
					vals[i] = 0
					nulls[i] = true
				} else {
					vals[i] = 0
					nulls[i] = false
				}
			case OpSelect:
				if !nulls[n.A] && vals[n.A] != 0 {
					vals[i] = vals[n.B]
					nulls[i] = nulls[n.B]
				} else {
					vals[i] = vals[n.C]
					nulls[i] = nulls[n.C]
				}
			case OpCoalesce:
				if !nulls[n.A] {
					vals[i] = vals[n.A]
					nulls[i] = false
				} else {
					vals[i] = vals[n.B]
					nulls[i] = nulls[n.B]
				}
			case OpIsNull:
				if nulls[n.A] {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = false
			case OpIsNotNull:
				if !nulls[n.A] {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = false
			case OpMin2:
				if vals[n.A] <= vals[n.B] {
					vals[i] = vals[n.A]
				} else {
					vals[i] = vals[n.B]
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpMax2:
				if vals[n.A] >= vals[n.B] {
					vals[i] = vals[n.A]
				} else {
					vals[i] = vals[n.B]
				}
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
				if d < 64 && ((n.Mask>>d)&1) != 0 {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A]
			case OpBitsetLookup:
				k := uint64(vals[n.A])
				if k < bitsetBits && ((in.Bitset[k>>6]>>(k&63))&1) != 0 {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A]
			case OpBitsetSlot:
				s := int(n.Imm)
				k := uint64(vals[n.A])
				if k < slotBits[s] && ((in.Bitsets[s][k>>6]>>(k&63))&1) != 0 {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A]
			case OpF64ColRef:
				c := int(n.Col)
				vals[i] = int64(math.Float64bits(in.F64Cols[c][r]))
				if len(in.ColNulls[c]) > 0 {
					nulls[i] = (in.ColNulls[c][wordIdx] & bitMask) != 0
				} else {
					nulls[i] = false
				}
			case OpF64Const:
				vals[i] = n.Imm
				nulls[i] = false
			case OpF64Neg:
				vals[i] = int64(uint64(vals[n.A]) ^ (uint64(1) << 63))
				nulls[i] = nulls[n.A]
			case OpF64Abs:
				vals[i] = int64(uint64(vals[n.A]) &^ (uint64(1) << 63))
				nulls[i] = nulls[n.A]
			case OpF64Add:
				a := math.Float64frombits(uint64(vals[n.A]))
				b := math.Float64frombits(uint64(vals[n.B]))
				vals[i] = int64(math.Float64bits(a + b))
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpF64Sub:
				a := math.Float64frombits(uint64(vals[n.A]))
				b := math.Float64frombits(uint64(vals[n.B]))
				vals[i] = int64(math.Float64bits(a - b))
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpF64Mul:
				a := math.Float64frombits(uint64(vals[n.A]))
				b := math.Float64frombits(uint64(vals[n.B]))
				vals[i] = int64(math.Float64bits(a * b))
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpF64Div:
				a := math.Float64frombits(uint64(vals[n.A]))
				b := math.Float64frombits(uint64(vals[n.B]))
				vals[i] = int64(math.Float64bits(a / b))
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpF64Eq:
				a := math.Float64frombits(uint64(vals[n.A]))
				b := math.Float64frombits(uint64(vals[n.B]))
				if a == b {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpF64Ne:
				a := math.Float64frombits(uint64(vals[n.A]))
				b := math.Float64frombits(uint64(vals[n.B]))
				if a != b {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpF64Lt:
				a := math.Float64frombits(uint64(vals[n.A]))
				b := math.Float64frombits(uint64(vals[n.B]))
				if a < b {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpF64Le:
				a := math.Float64frombits(uint64(vals[n.A]))
				b := math.Float64frombits(uint64(vals[n.B]))
				if a <= b {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpF64Gt:
				a := math.Float64frombits(uint64(vals[n.A]))
				b := math.Float64frombits(uint64(vals[n.B]))
				if a > b {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpF64Ge:
				a := math.Float64frombits(uint64(vals[n.A]))
				b := math.Float64frombits(uint64(vals[n.B]))
				if a >= b {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpI64ToF64:
				vals[i] = int64(math.Float64bits(float64(vals[n.A])))
				nulls[i] = nulls[n.A]
			case OpPrefixEq:
				if uint64(vals[n.A]) == uint64(vals[n.B]) {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpPrefixLt:
				if uint64(vals[n.A]) < uint64(vals[n.B]) {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpHashMix64:
				vals[i] = int64(HashMix64(uint64(vals[n.A])))
				nulls[i] = nulls[n.A]
			case OpNullIf:
				if !nulls[n.A] && !nulls[n.B] && vals[n.A] == vals[n.B] {
					vals[i] = 0
					nulls[i] = true
				} else {
					vals[i] = vals[n.A]
					nulls[i] = nulls[n.A]
				}
			case OpIsDistinctFrom:
				if nulls[n.A] && nulls[n.B] {
					vals[i] = 0
				} else if nulls[n.A] != nulls[n.B] || vals[n.A] != vals[n.B] {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = false
			case OpF64Between:
				a := math.Float64frombits(uint64(vals[n.A]))
				b := math.Float64frombits(uint64(vals[n.B]))
				c := math.Float64frombits(uint64(vals[n.C]))
				if a >= b && a <= c {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = nulls[n.A] || nulls[n.B] || nulls[n.C]
			case OpF64Min2:
				a := math.Float64frombits(uint64(vals[n.A]))
				b := math.Float64frombits(uint64(vals[n.B]))
				if a <= b {
					vals[i] = vals[n.A]
				} else {
					vals[i] = vals[n.B]
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpF64Max2:
				a := math.Float64frombits(uint64(vals[n.A]))
				b := math.Float64frombits(uint64(vals[n.B]))
				if a >= b {
					vals[i] = vals[n.A]
				} else {
					vals[i] = vals[n.B]
				}
				nulls[i] = nulls[n.A] || nulls[n.B]
			case OpF64Sqrt:
				a := math.Float64frombits(uint64(vals[n.A]))
				vals[i] = int64(math.Float64bits(math.Sqrt(a)))
				nulls[i] = nulls[n.A]
			case OpF64Select:
				if !nulls[n.A] && vals[n.A] != 0 {
					vals[i] = vals[n.B]
					nulls[i] = nulls[n.B]
				} else {
					vals[i] = vals[n.C]
					nulls[i] = nulls[n.C]
				}
			case OpF64Coalesce:
				if !nulls[n.A] {
					vals[i] = vals[n.A]
					nulls[i] = false
				} else {
					vals[i] = vals[n.B]
					nulls[i] = nulls[n.B]
				}
			case OpF64IsNull:
				if nulls[n.A] {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = false
			case OpF64IsNotNull:
				if !nulls[n.A] {
					vals[i] = 1
				} else {
					vals[i] = 0
				}
				nulls[i] = false
			case OpF64ToI64Trunc:
				a := math.Float64frombits(uint64(vals[n.A]))
				vals[i] = F64ToI64Trunc(a)
				nulls[i] = nulls[n.A]
			}
		}

		if p.Sink == SinkProjectI64 || p.Sink == SinkProjectF64 {
			if p.Sink == SinkProjectI64 {
				in.OutI64[r] = vals[valIdx]
			} else {
				in.OutF64[r] = math.Float64frombits(uint64(vals[valIdx]))
			}
			if nulls[valIdx] {
				if len(in.OutNulls) > 0 {
					in.OutNulls[wordIdx] |= bitMask
				}
			} else {
				res.Count++
			}
			continue
		}
		if filtIdx >= 0 && (nulls[filtIdx] || vals[filtIdx] == 0) {
			continue
		}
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
					if v < res.Min {
						res.Min = v
					}
					if v > res.Max {
						res.Max = v
					}
				}
				res.Count++
			}
		case SinkFilterIndices:
			in.OutIndices[res.Count] = rowBase + uint32(r)
			res.Count++
		case SinkGroupCodeSum:
			if !nulls[valIdx] {
				gNull := len(in.ColNulls[grpCol]) > 0 && (in.ColNulls[grpCol][wordIdx]&bitMask) != 0
				if !gNull {
					g := uint64(in.Cols[grpCol][r])
					if g < maxGrp {
						in.GroupSums[g] += vals[valIdx]
						in.GroupCounts[g]++
						res.Count++
					}
				}
			}
		case SinkGroupMinMaxSumCount:
			if !nulls[valIdx] {
				gNull := len(in.ColNulls[grpCol]) > 0 && (in.ColNulls[grpCol][wordIdx]&bitMask) != 0
				if !gNull {
					g := uint64(in.Cols[grpCol][r])
					if g < maxGrp {
						v := vals[valIdx]
						in.GroupSums[g] += v
						if in.GroupCounts[g] == 0 {
							in.GroupMins[g] = v
							in.GroupMaxs[g] = v
						} else {
							if v < in.GroupMins[g] {
								in.GroupMins[g] = v
							}
							if v > in.GroupMaxs[g] {
								in.GroupMaxs[g] = v
							}
						}
						in.GroupCounts[g]++
						res.Count++
					}
				}
			}
		case SinkSumF64:
			if !nulls[valIdx] {
				res.SumF64 += math.Float64frombits(uint64(vals[valIdx]))
				res.Count++
			}
		case SinkMinMaxSumCountF64:
			if !nulls[valIdx] {
				v := math.Float64frombits(uint64(vals[valIdx]))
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
			if !nulls[valIdx] {
				gNull := len(in.ColNulls[grpCol]) > 0 && (in.ColNulls[grpCol][wordIdx]&bitMask) != 0
				if !gNull {
					g := uint64(in.Cols[grpCol][r])
					if g < maxGrp {
						cur := math.Float64frombits(uint64(in.GroupSums[g]))
						in.GroupSums[g] = int64(math.Float64bits(cur + math.Float64frombits(uint64(vals[valIdx]))))
						in.GroupCounts[g]++
						res.Count++
					}
				}
			}
		case SinkHashGroupSum:
			if !nulls[valIdx] {
				gNull := len(in.ColNulls[grpCol]) > 0 && (in.ColNulls[grpCol][wordIdx]&bitMask) != 0
				if !gNull {
					key := in.Cols[grpCol][r]
					val := vals[valIdx]
					hCap := uint64(len(in.HashKeys))
					hMask := hCap - 1
					slot := HashMix64(uint64(key)) & hMask
					inserted := false
					for range hCap {
						if in.HashCounts[slot] == 0 {
							in.HashKeys[slot] = key
							in.HashSums[slot] = val
							in.HashCounts[slot] = 1
							res.Count++
							inserted = true
							break
						}
						if in.HashKeys[slot] == key {
							in.HashSums[slot] += val
							in.HashCounts[slot]++
							res.Count++
							inserted = true
							break
						}
						slot = (slot + 1) & hMask
					}
					if !inserted {
						res.HashOverflow = true
					}
				}
			}
		case SinkFilterBitmask:
			in.OutBitmask[wordIdx] |= bitMask
			res.Count++
		case SinkTopKF64:
			if !nulls[valIdx] && in.TopK > 0 {
				score := math.Float64frombits(uint64(vals[valIdx]))
				in.topKF64Insert(res, int32(rowBase+uint32(r)), score)
			}
		}
	}
	return nil
}
