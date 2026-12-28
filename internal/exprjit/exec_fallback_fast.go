package exprjit

// evalFallbackFastNoNull evaluates common NOT-NULL SinkCount and SinkSumI64
// programs with a 4x-unrolled pure-Go loop (zero allocations, zero ColNulls
// checks) for non-JIT targets (ppc64le/s390x/loong64/wasm/386/arm/-tags nojit).
// Returns false when the program or input requires the full 3VL interpreter.
func (p *Program) evalFallbackFastNoNull(in *EvalInput, res *EvalResult) bool {
	if p == nil || in == nil || res == nil {
		return false
	}
	if p.Sink != SinkCount && p.Sink != SinkSumI64 && p.Sink != SinkFilterBitmask {
		return false
	}
	for c := range p.NumCols {
		if len(in.ColNulls[c]) > 0 {
			return false
		}
	}
	// Fast path handles compact DAGs (<= 8 nodes) with pure NOT-NULL ops.
	nodes := p.Nodes
	if len(nodes) > 8 {
		return false
	}
	for i := range nodes {
		switch nodes[i].Op {
		case OpColRef, OpConstI64, OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor,
			OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpAnd, OpOr, OpNot, OpSelect, OpBetween,
			OpMin2, OpMax2, OpInBitset64, OpPrefixEq, OpPrefixLt, OpHashMix64, OpIsDistinctFrom:
		default:
			return false
		}
	}

	nRows := in.RowCount
	if nRows == 0 {
		return true
	}
	filtIdx := p.FilterNode
	valIdx := p.ValueNode
	count := res.Count
	sum := res.Sum
	isSum := p.Sink == SinkSumI64
	isMask := p.Sink == SinkFilterBitmask
	if isMask {
		clear(in.OutBitmask[:(nRows+63)>>6])
	}

	evalOne := func(r int) {
		var vals [8]int64
		for i := range nodes {
			n := &nodes[i]
			switch n.Op {
			case OpColRef:
				vals[i] = in.Cols[n.Col][r]
			case OpConstI64:
				vals[i] = n.Imm
			case OpAdd:
				vals[i] = vals[n.A] + vals[n.B]
			case OpSub:
				vals[i] = vals[n.A] - vals[n.B]
			case OpMul:
				vals[i] = vals[n.A] * vals[n.B]
			case OpBitAnd, OpAnd:
				vals[i] = vals[n.A] & vals[n.B]
			case OpBitOr, OpOr:
				vals[i] = vals[n.A] | vals[n.B]
			case OpBitXor:
				vals[i] = vals[n.A] ^ vals[n.B]
			case OpNot:
				vals[i] = vals[n.A] ^ 1
			case OpEq:
				if vals[n.A] == vals[n.B] {
					vals[i] = 1
				}
			case OpNe:
				if vals[n.A] != vals[n.B] {
					vals[i] = 1
				}
			case OpLt:
				if vals[n.A] < vals[n.B] {
					vals[i] = 1
				}
			case OpLe:
				if vals[n.A] <= vals[n.B] {
					vals[i] = 1
				}
			case OpGt:
				if vals[n.A] > vals[n.B] {
					vals[i] = 1
				}
			case OpGe:
				if vals[n.A] >= vals[n.B] {
					vals[i] = 1
				}
			case OpBetween:
				if vals[n.A] >= vals[n.B] && vals[n.A] <= vals[n.C] {
					vals[i] = 1
				}
			case OpSelect:
				if vals[n.A] != 0 {
					vals[i] = vals[n.B]
				} else {
					vals[i] = vals[n.C]
				}
			case OpMin2:
				if vals[n.A] <= vals[n.B] {
					vals[i] = vals[n.A]
				} else {
					vals[i] = vals[n.B]
				}
			case OpMax2:
				if vals[n.A] >= vals[n.B] {
					vals[i] = vals[n.A]
				} else {
					vals[i] = vals[n.B]
				}
			case OpInBitset64:
				d := uint64(vals[n.A]) - uint64(n.Imm)
				if d < 64 && ((n.Mask>>d)&1) != 0 {
					vals[i] = 1
				}
			case OpPrefixEq:
				if uint64(vals[n.A]) == uint64(vals[n.B]) {
					vals[i] = 1
				}
			case OpPrefixLt:
				if uint64(vals[n.A]) < uint64(vals[n.B]) {
					vals[i] = 1
				}
			case OpHashMix64:
				vals[i] = int64(HashMix64(uint64(vals[n.A])))
			case OpIsDistinctFrom:
				if vals[n.A] != vals[n.B] {
					vals[i] = 1
				}
			}
		}
		if filtIdx < 0 || vals[filtIdx] != 0 {
			count++
			if isSum {
				sum += vals[valIdx]
			}
			if isMask {
				in.OutBitmask[r>>6] |= uint64(1) << (uint(r) & 63)
			}
		}
	}

	// 4x-unrolled main loop for ILP on non-JIT targets.
	r := 0
	for ; r+3 < nRows; r += 4 {
		evalOne(r)
		evalOne(r + 1)
		evalOne(r + 2)
		evalOne(r + 3)
	}
	for ; r < nRows; r++ {
		evalOne(r)
	}
	res.Count = count
	res.Sum = sum
	return true
}
