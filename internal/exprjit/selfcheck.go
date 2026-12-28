package exprjit

import (
	"fmt"
	"math"
)

// VerifyAgainstOracle runs deterministic corner-case vectors through
// cp and compares every output against EvalInterpreted. Any mismatch fails
// closed so callers can fall back to the pure-Go interpreter instead of ever
// publishing silently wrong native results.
func (cp *CompiledProgram) VerifyAgainstOracle(vp *VerifiedProgram) error {
	if cp == nil || vp == nil {
		return ErrInvalidIR
	}
	p := &vp.Program

	cornerVals := [...]int64{
		math.MinInt64, math.MinInt64 + 1, -100, -7, -3, -2, -1,
		0, 1, 2, 3, 7, 63, 64, 100, math.MaxInt64 - 1, math.MaxInt64,
	}
	// Cover empty, SIMD, unrolled, and word-boundary tail lengths.
	tailLens := [...]int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17}
	maxLen := 65 // covers 64-bit null-bitmap word boundary

	// Collect any OpInBitset64 bases so boundary rows (base-1, base, base+63, base+64)
	// are always exercised during oracle verification.
	var inBases []int64
	for i := range p.Nodes {
		if p.Nodes[i].Op == OpInBitset64 {
			inBases = append(inBases, p.Nodes[i].Imm)
		}
	}

	var cols [MaxCols][]int64
	for c := range p.NumCols {
		buf := make([]int64, maxLen)
		for r := range maxLen {
			buf[r] = cornerVals[(r+c*5)%len(cornerVals)]
		}
		if len(inBases) > 0 && !(p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount) {
			b := inBases[c%len(inBases)]
			probes := [...]int64{b - 1, b, b + 1, b + 31, b + 62, b + 63, b + 64}
			for r := range min(len(probes), maxLen) {
				buf[r] = probes[r]
			}
		}
		if p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount {
			if c == p.GroupCol {
				// Mix valid group codes [0..MaxGroups-1] with OOB codes.
				oob := [...]int64{-1, int64(p.MaxGroups), int64(p.MaxGroups) + 1, math.MinInt64, math.MaxInt64}
				for r := range maxLen {
					if r%4 == 0 {
						buf[r] = oob[(r/4)%len(oob)]
					} else {
						buf[r] = int64(r % p.MaxGroups)
					}
				}
			}
		}
		cols[c] = buf
	}

	var f64Cols [MaxCols][]float64
	f64Edges := [...]float64{
		0.0, math.Copysign(0, -1), 1.0, -1.0, 2.5, -3.25,
		math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64,
		1e-308, -1e-308, 1e12, -1e12,
		math.Inf(1), math.Inf(-1), math.NaN(),
	}
	for c := range p.NumCols {
		if (vp.F64ColMask & (1 << uint8(c))) != 0 {
			fb := make([]float64, maxLen)
			for r := range maxLen {
				fb[r] = f64Edges[(r+c*3)%len(f64Edges)]
			}
			f64Cols[c] = fb
		}
	}
	var bitset []uint64
	var bitsetBits uint64
	if vp.UsesBitset {
		bitsetBits = 65
		bitset = []uint64{0x8000_0000_0000_0055, 0x1}
	}
	var bitsets [MaxBitsets][]uint64
	var bitsetSlotsBits [MaxBitsets]uint64
	if vp.BitsetSlotMask != 0 {
		for s := range MaxBitsets {
			if (vp.BitsetSlotMask & (1 << uint8(s))) != 0 {
				bitsetSlotsBits[s] = 65
				bitsets[s] = []uint64{0x8000_0000_0000_0055 ^ (uint64(s) * 0x1111_1111_1111_1111), uint64(s&1) | 1}
			}
		}
	}

	// Null bitmap modes: none, all-null, alternating, word-boundary (63/64/65).
	nullWords := (maxLen + 63) >> 6
	buildNulls := func(mode int) [MaxCols][]uint64 {
		var ns [MaxCols][]uint64
		if mode == 0 {
			return ns
		}
		for c := range p.NumCols {
			w := make([]uint64, nullWords)
			switch mode {
			case 1: // all null
				for i := range w {
					w[i] = ^uint64(0)
				}
			case 2: // alternating per-column phase
				for r := range maxLen {
					if (r+c)%2 == 0 {
						w[r>>6] |= uint64(1) << uint(r&63)
					}
				}
			case 3: // word boundary edges
				for _, r := range []int{0, 1, 3, 62, 63, 64} {
					if r < maxLen {
						w[r>>6] |= uint64(1) << uint(r&63)
					}
				}
			}
			ns[c] = w
		}
		return ns
	}

	f64Match := func(a, b float64, allowReassoc bool) bool {
		if math.IsNaN(a) && math.IsNaN(b) {
			return true
		}
		if math.Float64bits(a) == math.Float64bits(b) {
			return true
		}
		if allowReassoc && !math.IsNaN(a) && !math.IsNaN(b) && !math.IsInf(a, 0) && !math.IsInf(b, 0) {
			diff := math.Abs(a - b)
			scale := math.Max(1.0, math.Max(math.Abs(a), math.Abs(b)))
			return diff <= scale*1e-11
		}
		return false
	}

	type oracleScratch struct {
		outIndices  []uint32
		groupSums   []int64
		groupCounts []uint64
		groupMins   []int64
		groupMaxs   []int64
		hashKeys    []int64
		hashSums    []int64
		hashCounts  []uint64
		outI64      []int64
		outF64      []float64
		outNulls    []uint64
		outBitmask  []uint64
		topKIdx     []int32
		topKScore   []float64
	}
	const selfHashCap = 128 // power of 2 covering 65 rows with collisions
	newScratch := func() oracleScratch {
		var s oracleScratch
		switch p.Sink {
		case SinkFilterIndices:
			s.outIndices = make([]uint32, maxLen)
		case SinkGroupCodeSum, SinkGroupCodeSumF64:
			s.groupSums = make([]int64, p.MaxGroups)
			s.groupCounts = make([]uint64, p.MaxGroups)
		case SinkGroupMinMaxSumCount:
			s.groupSums = make([]int64, p.MaxGroups)
			s.groupCounts = make([]uint64, p.MaxGroups)
			s.groupMins = make([]int64, p.MaxGroups)
			s.groupMaxs = make([]int64, p.MaxGroups)
		case SinkHashGroupSum:
			s.hashKeys = make([]int64, selfHashCap)
			s.hashSums = make([]int64, selfHashCap)
			s.hashCounts = make([]uint64, selfHashCap)
		case SinkProjectI64:
			s.outI64 = make([]int64, maxLen)
			s.outNulls = make([]uint64, nullWords)
		case SinkProjectF64:
			s.outF64 = make([]float64, maxLen)
			s.outNulls = make([]uint64, nullWords)
		case SinkFilterBitmask:
			s.outBitmask = make([]uint64, nullWords)
		case SinkTopKF64:
			s.topKIdx = make([]int32, 4)
			s.topKScore = make([]float64, 4)
		}
		return s
	}
	gotBuf := newScratch()
	wantBuf := newScratch()

	runCase := func(mode, rowCount int, nulls [MaxCols][]uint64) error {
		caseName := func() string {
			if mode == 0 {
				return fmt.Sprintf("nonull_n%d", rowCount)
			}
			return fmt.Sprintf("nullmode%d_n%d", mode, rowCount)
		}
		makeInput := func(s *oracleScratch) EvalInput {
			in := EvalInput{
				RowCount:        rowCount,
				RowBase:         17,
				Bitset:          bitset,
				BitsetBits:      bitsetBits,
				Bitsets:         bitsets,
				BitsetSlotsBits: bitsetSlotsBits,
			}
			for c := range p.NumCols {
				if (vp.F64ColMask & (1 << uint8(c))) != 0 {
					in.F64Cols[c] = f64Cols[c][:rowCount]
				} else {
					in.Cols[c] = cols[c][:rowCount]
				}
				if len(nulls[c]) > 0 {
					nw := (rowCount + 63) >> 6
					in.ColNulls[c] = nulls[c][:nw]
				}
			}
			if p.Sink == SinkFilterIndices && rowCount > 0 {
				clear(s.outIndices[:rowCount])
				in.OutIndices = s.outIndices[:rowCount]
			}
			if p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount || p.Sink == SinkGroupCodeSumF64 {
				clear(s.groupSums)
				clear(s.groupCounts)
				in.GroupSums = s.groupSums
				in.GroupCounts = s.groupCounts
			}
			if p.Sink == SinkGroupMinMaxSumCount {
				clear(s.groupMins)
				clear(s.groupMaxs)
				in.GroupMins = s.groupMins
				in.GroupMaxs = s.groupMaxs
			}
			if p.Sink == SinkHashGroupSum {
				clear(s.hashKeys)
				clear(s.hashSums)
				clear(s.hashCounts)
				in.HashKeys = s.hashKeys
				in.HashSums = s.hashSums
				in.HashCounts = s.hashCounts
			}
			if p.Sink == SinkProjectI64 && rowCount > 0 {
				nw := (rowCount + 63) >> 6
				clear(s.outI64[:rowCount])
				clear(s.outNulls[:nw])
				in.OutI64 = s.outI64[:rowCount]
				in.OutNulls = s.outNulls[:nw]
			}
			if p.Sink == SinkProjectF64 && rowCount > 0 {
				nw := (rowCount + 63) >> 6
				clear(s.outF64[:rowCount])
				clear(s.outNulls[:nw])
				in.OutF64 = s.outF64[:rowCount]
				in.OutNulls = s.outNulls[:nw]
			}
			if p.Sink == SinkFilterBitmask && rowCount > 0 {
				nw := (rowCount + 63) >> 6
				clear(s.outBitmask[:nw])
				in.OutBitmask = s.outBitmask[:nw]
			}
			if p.Sink == SinkTopKF64 {
				clear(s.topKIdx)
				clear(s.topKScore)
				in.TopK = 4
				in.OutTopKIdx = s.topKIdx
				in.OutTopKScore = s.topKScore
			}
			return in
		}

		inGot := makeInput(&gotBuf)
		inWant := makeInput(&wantBuf)
		var got, want EvalResult
		if err := cp.Eval(&inGot, &got); err != nil {
			return fmt.Errorf("selfcheck %s: compiled eval failed: %w", caseName(), err)
		}
		if err := EvalInterpreted(p, &inWant, &want); err != nil {
			return fmt.Errorf("selfcheck %s: oracle eval failed: %w", caseName(), err)
		}
		if got.Count != want.Count || got.Sum != want.Sum || got.Min != want.Min || got.Max != want.Max || got.HasMin != want.HasMin ||
			got.HashOverflow != want.HashOverflow ||
			!f64Match(got.SumF64, want.SumF64, vp.UsesF64) ||
			!f64Match(got.MinF64, want.MinF64, false) ||
			!f64Match(got.MaxF64, want.MaxF64, false) {
			return fmt.Errorf("selfcheck %s: result mismatch got=%+v want=%+v", caseName(), got, want)
		}
		if p.Sink == SinkHashGroupSum {
			for s := range selfHashCap {
				if inGot.HashCounts[s] != inWant.HashCounts[s] || inGot.HashKeys[s] != inWant.HashKeys[s] || inGot.HashSums[s] != inWant.HashSums[s] {
					return fmt.Errorf("selfcheck %s: hash slot %d got=(k=%d c=%d s=%d) want=(k=%d c=%d s=%d)",
						caseName(), s, inGot.HashKeys[s], inGot.HashCounts[s], inGot.HashSums[s],
						inWant.HashKeys[s], inWant.HashCounts[s], inWant.HashSums[s])
				}
			}
		}
		if p.Sink == SinkProjectI64 && rowCount > 0 {
			for r := range rowCount {
				wantNull := (inWant.OutNulls[r>>6] & (uint64(1) << uint(r&63))) != 0
				gotNull := (inGot.OutNulls[r>>6] & (uint64(1) << uint(r&63))) != 0
				if gotNull != wantNull {
					return fmt.Errorf("selfcheck %s: OutNulls[%d] got=%v want=%v", caseName(), r, gotNull, wantNull)
				}
				if !wantNull && inGot.OutI64[r] != inWant.OutI64[r] {
					return fmt.Errorf("selfcheck %s: OutI64[%d] got=%d want=%d", caseName(), r, inGot.OutI64[r], inWant.OutI64[r])
				}
			}
		}
		if p.Sink == SinkProjectF64 && rowCount > 0 {
			for r := range rowCount {
				wantNull := (inWant.OutNulls[r>>6] & (uint64(1) << uint(r&63))) != 0
				gotNull := (inGot.OutNulls[r>>6] & (uint64(1) << uint(r&63))) != 0
				if gotNull != wantNull {
					return fmt.Errorf("selfcheck %s: OutNulls[%d] got=%v want=%v", caseName(), r, gotNull, wantNull)
				}
				if !wantNull && !f64Match(inGot.OutF64[r], inWant.OutF64[r], false) {
					return fmt.Errorf("selfcheck %s: OutF64[%d] got=%g want=%g", caseName(), r, inGot.OutF64[r], inWant.OutF64[r])
				}
			}
		}
		if p.Sink == SinkFilterBitmask && rowCount > 0 {
			nw := (rowCount + 63) >> 6
			for w := range nw {
				if inGot.OutBitmask[w] != inWant.OutBitmask[w] {
					return fmt.Errorf("selfcheck %s: OutBitmask[%d] got=%#x want=%#x", caseName(), w, inGot.OutBitmask[w], inWant.OutBitmask[w])
				}
			}
		}
		if p.Sink == SinkTopKF64 {
			for k := range int(want.Count) {
				if inGot.OutTopKIdx[k] != inWant.OutTopKIdx[k] || !f64Match(inGot.OutTopKScore[k], inWant.OutTopKScore[k], false) {
					return fmt.Errorf("selfcheck %s: topK[%d] got=(%d,%g) want=(%d,%g)",
						caseName(), k, inGot.OutTopKIdx[k], inGot.OutTopKScore[k], inWant.OutTopKIdx[k], inWant.OutTopKScore[k])
				}
			}
		}
		if p.Sink == SinkFilterIndices && rowCount > 0 {
			for i := range int(want.Count) {
				if inGot.OutIndices[i] != inWant.OutIndices[i] {
					return fmt.Errorf("selfcheck %s: OutIndices[%d] got=%d want=%d", caseName(), i, inGot.OutIndices[i], inWant.OutIndices[i])
				}
			}
		}
		if p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount || p.Sink == SinkGroupCodeSumF64 {
			for g := range p.MaxGroups {
				if inGot.GroupCounts[g] != inWant.GroupCounts[g] {
					return fmt.Errorf("selfcheck %s: group %d count got=%d want=%d", caseName(), g, inGot.GroupCounts[g], inWant.GroupCounts[g])
				}
				if p.Sink == SinkGroupCodeSumF64 {
					if !f64Match(math.Float64frombits(uint64(inGot.GroupSums[g])), math.Float64frombits(uint64(inWant.GroupSums[g])), false) {
						return fmt.Errorf("selfcheck %s: group %d f64 sum mismatch", caseName(), g)
					}
				} else if inGot.GroupSums[g] != inWant.GroupSums[g] {
					return fmt.Errorf("selfcheck %s: group %d got=(c=%d s=%d) want=(c=%d s=%d)",
						caseName(), g, inGot.GroupCounts[g], inGot.GroupSums[g], inWant.GroupCounts[g], inWant.GroupSums[g])
				}
				if p.Sink == SinkGroupMinMaxSumCount && inWant.GroupCounts[g] > 0 {
					if inGot.GroupMins[g] != inWant.GroupMins[g] || inGot.GroupMaxs[g] != inWant.GroupMaxs[g] {
						return fmt.Errorf("selfcheck %s: group %d minmax got=(%d,%d) want=(%d,%d)",
							caseName(), g, inGot.GroupMins[g], inGot.GroupMaxs[g], inWant.GroupMins[g], inWant.GroupMaxs[g])
					}
				}
			}
		}
		return nil
	}

	// Test every tail length with no nulls (hits SIMD / unrolled fast paths).
	noNulls := buildNulls(0)
	for _, n := range tailLens {
		if err := runCase(0, n, noNulls); err != nil {
			return err
		}
	}
	// Test 3VL null combos at full 65-row word boundary plus 17-row tail.
	for mode := 1; mode <= 3; mode++ {
		ns := buildNulls(mode)
		for _, n := range []int{17, 65} {
			if err := runCase(mode, n, ns); err != nil {
				return err
			}
		}
	}
	return nil
}
