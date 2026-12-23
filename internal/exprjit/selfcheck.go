package exprjit

import (
	"fmt"
	"math"
)

// VerifyCompiledAgainstOracle runs deterministic corner-case vectors through
// cp and compares every output against EvalInterpreted. Any mismatch fails
// closed so callers can fall back to the pure-Go interpreter instead of ever
// publishing silently wrong native results.
func VerifyCompiledAgainstOracle(cp *CompiledProgram, vp *VerifiedProgram) error {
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

	runCase := func(name string, rowCount int, nulls [MaxCols][]uint64) error {
		makeInput := func() EvalInput {
			in := EvalInput{RowCount: rowCount, RowBase: 17}
			for c := range p.NumCols {
				in.Cols[c] = cols[c][:rowCount]
				if len(nulls[c]) > 0 {
					nw := (rowCount + 63) >> 6
					in.ColNulls[c] = nulls[c][:nw]
				}
			}
			if p.Sink == SinkFilterIndices && rowCount > 0 {
				in.OutIndices = make([]uint32, rowCount)
			}
			if p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount {
				in.GroupSums = make([]int64, p.MaxGroups)
				in.GroupCounts = make([]uint64, p.MaxGroups)
			}
			if p.Sink == SinkGroupMinMaxSumCount {
				in.GroupMins = make([]int64, p.MaxGroups)
				in.GroupMaxs = make([]int64, p.MaxGroups)
			}
			return in
		}

		inGot := makeInput()
		inWant := makeInput()
		var got, want EvalResult
		if err := cp.Eval(&inGot, &got); err != nil {
			return fmt.Errorf("selfcheck %s: compiled eval failed: %w", name, err)
		}
		if err := EvalInterpreted(p, &inWant, &want); err != nil {
			return fmt.Errorf("selfcheck %s: oracle eval failed: %w", name, err)
		}
		if got != want {
			return fmt.Errorf("selfcheck %s: result mismatch got=%+v want=%+v", name, got, want)
		}
		if p.Sink == SinkFilterIndices && rowCount > 0 {
			for i := range int(want.Count) {
				if inGot.OutIndices[i] != inWant.OutIndices[i] {
					return fmt.Errorf("selfcheck %s: OutIndices[%d] got=%d want=%d", name, i, inGot.OutIndices[i], inWant.OutIndices[i])
				}
			}
		}
		if p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount {
			for g := range p.MaxGroups {
				if inGot.GroupCounts[g] != inWant.GroupCounts[g] || inGot.GroupSums[g] != inWant.GroupSums[g] {
					return fmt.Errorf("selfcheck %s: group %d got=(c=%d s=%d) want=(c=%d s=%d)",
						name, g, inGot.GroupCounts[g], inGot.GroupSums[g], inWant.GroupCounts[g], inWant.GroupSums[g])
				}
				if p.Sink == SinkGroupMinMaxSumCount && inWant.GroupCounts[g] > 0 {
					if inGot.GroupMins[g] != inWant.GroupMins[g] || inGot.GroupMaxs[g] != inWant.GroupMaxs[g] {
						return fmt.Errorf("selfcheck %s: group %d minmax got=(%d,%d) want=(%d,%d)",
							name, g, inGot.GroupMins[g], inGot.GroupMaxs[g], inWant.GroupMins[g], inWant.GroupMaxs[g])
					}
				}
			}
		}
		return nil
	}

	// Test every tail length with no nulls (hits SIMD / unrolled fast paths).
	noNulls := buildNulls(0)
	for _, n := range tailLens {
		if err := runCase(fmt.Sprintf("nonull_n%d", n), n, noNulls); err != nil {
			return err
		}
	}
	// Test 3VL null combos at full 65-row word boundary plus 17-row tail.
	for mode := 1; mode <= 3; mode++ {
		ns := buildNulls(mode)
		for _, n := range []int{17, 65} {
			if err := runCase(fmt.Sprintf("nullmode%d_n%d", mode, n), n, ns); err != nil {
				return err
			}
		}
	}
	return nil
}
