package exprjit

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/rand"
	"slices"
	"strconv"
	"testing"
)

// refCell models a classic boxed row-by-row Cell executor value used as an
// independent semantic oracle and benchmark baseline.
type refCell struct {
	kind   uint8 // 0=null, 1=i64, 2=f64, 3=bool, 4=bytes
	i64    int64
	f64    float64
	b      bool
	raw    []byte
	isNull bool
}

func refBitsetHas(words []uint64, logicalBits uint64, id int64) bool {
	if id < 0 || len(words) == 0 {
		return false
	}
	u := uint64(id)
	lim := logicalBits
	if lim == 0 {
		lim = uint64(len(words)) * 64
	}
	if u >= lim {
		return false
	}
	return (words[u>>6] & (uint64(1) << (u & 63))) != 0
}

func refColNull(cols *PipelineCols, c, r int) bool {
	n := cols.ColNulls[c]
	return len(n) > 0 && (n[r>>6]&(uint64(1)<<(uint(r)&63))) != 0
}

func refEvalRow(nodes []Node, cols *PipelineCols, bs *PipelineBitsets, r int, out []refCell) {
	for i, n := range nodes {
		switch n.Op {
		case OpColRef:
			c := int(n.Col)
			if refColNull(cols, c, r) {
				out[i] = refCell{isNull: true}
			} else {
				out[i] = refCell{kind: 1, i64: cols.Cols[c][r]}
			}
		case OpConstI64:
			out[i] = refCell{kind: 1, i64: n.Imm}
		case OpF64ColRef:
			c := int(n.Col)
			if refColNull(cols, c, r) {
				out[i] = refCell{isNull: true}
			} else {
				out[i] = refCell{kind: 2, f64: cols.F64Cols[c][r]}
			}
		case OpF64Const:
			out[i] = refCell{kind: 2, f64: math.Float64frombits(uint64(n.Imm))}
		case OpAdd:
			a, b := out[n.A], out[n.B]
			out[i] = refCell{kind: 1, i64: a.i64 + b.i64, isNull: a.isNull || b.isNull}
		case OpSub:
			a, b := out[n.A], out[n.B]
			out[i] = refCell{kind: 1, i64: a.i64 - b.i64, isNull: a.isNull || b.isNull}
		case OpMul:
			a, b := out[n.A], out[n.B]
			out[i] = refCell{kind: 1, i64: a.i64 * b.i64, isNull: a.isNull || b.isNull}
		case OpEq:
			a, b := out[n.A], out[n.B]
			out[i] = refCell{kind: 3, b: a.i64 == b.i64, isNull: a.isNull || b.isNull}
		case OpGt:
			a, b := out[n.A], out[n.B]
			out[i] = refCell{kind: 3, b: a.i64 > b.i64, isNull: a.isNull || b.isNull}
		case OpGe:
			a, b := out[n.A], out[n.B]
			out[i] = refCell{kind: 3, b: a.i64 >= b.i64, isNull: a.isNull || b.isNull}
		case OpBetween:
			a, b, c := out[n.A], out[n.B], out[n.C]
			out[i] = refCell{kind: 3, b: a.i64 >= b.i64 && a.i64 <= c.i64, isNull: a.isNull || b.isNull || c.isNull}
		case OpAnd:
			a, b := out[n.A], out[n.B]
			switch {
			case (!a.isNull && !a.b) || (!b.isNull && !b.b):
				out[i] = refCell{kind: 3, b: false}
			case a.isNull || b.isNull:
				out[i] = refCell{kind: 3, isNull: true}
			default:
				out[i] = refCell{kind: 3, b: true}
			}
		case OpOr:
			a, b := out[n.A], out[n.B]
			switch {
			case (!a.isNull && a.b) || (!b.isNull && b.b):
				out[i] = refCell{kind: 3, b: true}
			case a.isNull || b.isNull:
				out[i] = refCell{kind: 3, isNull: true}
			default:
				out[i] = refCell{kind: 3, b: false}
			}
		case OpNot:
			a := out[n.A]
			out[i] = refCell{kind: 3, b: !a.b, isNull: a.isNull}
		case OpBitsetLookup:
			a := out[n.A]
			if a.isNull {
				out[i] = refCell{kind: 3, isNull: true}
			} else if bs == nil {
				out[i] = refCell{kind: 3, b: false}
			} else {
				out[i] = refCell{kind: 3, b: refBitsetHas(bs.SemiJoin, bs.SemiJoinBits, a.i64)}
			}
		case OpBitsetSlot:
			a := out[n.A]
			if a.isNull {
				out[i] = refCell{kind: 3, isNull: true}
			} else if bs == nil {
				out[i] = refCell{kind: 3, b: false}
			} else {
				s := int(n.Imm)
				out[i] = refCell{kind: 3, b: refBitsetHas(bs.Slots[s], bs.SlotBits[s], a.i64)}
			}
		case OpF64Add:
			a, b := out[n.A], out[n.B]
			out[i] = refCell{kind: 2, f64: a.f64 + b.f64, isNull: a.isNull || b.isNull}
		case OpF64Mul:
			a, b := out[n.A], out[n.B]
			out[i] = refCell{kind: 2, f64: a.f64 * b.f64, isNull: a.isNull || b.isNull}
		case OpF64Div:
			a, b := out[n.A], out[n.B]
			out[i] = refCell{kind: 2, f64: a.f64 / b.f64, isNull: a.isNull || b.isNull}
		case OpF64Select:
			a, b, c := out[n.A], out[n.B], out[n.C]
			if !a.isNull && a.b {
				out[i] = b
			} else {
				out[i] = c
			}
		default:
			panic("unexpected op in refEvalRow: " + strconv.Itoa(int(n.Op)))
		}
	}
}

type refResult struct {
	count     uint64
	sumI64    int64
	groups    map[int64][2]int64 // key -> [sum, count]
	topKIdx   []int32
	topKScore []float64
	wire      []byte
}

func refAppendPGv3Field(dst []byte, c refCell, binaryFmt bool) []byte {
	if c.isNull {
		return append(dst, 0xff, 0xff, 0xff, 0xff)
	}
	var payload []byte
	switch c.kind {
	case 1:
		if binaryFmt {
			var b [8]byte
			binary.BigEndian.PutUint64(b[:], uint64(c.i64))
			payload = b[:]
		} else {
			payload = strconv.AppendInt(nil, c.i64, 10)
		}
	case 2:
		if binaryFmt {
			var b [8]byte
			binary.BigEndian.PutUint64(b[:], math.Float64bits(c.f64))
			payload = b[:]
		} else {
			abs := math.Abs(c.f64)
			switch {
			case math.IsNaN(c.f64):
				payload = []byte("NaN")
			case math.IsInf(c.f64, 1):
				payload = []byte("Infinity")
			case math.IsInf(c.f64, -1):
				payload = []byte("-Infinity")
			default:
				fmtByte := byte('e')
				if abs >= 1e-4 && abs < 1e15 || abs == 0 {
					fmtByte = 'f'
				}
				payload = strconv.AppendFloat(nil, c.f64, fmtByte, -1, 64)
			}
		}
	case 3:
		if binaryFmt {
			if c.b {
				payload = []byte{1}
			} else {
				payload = []byte{0}
			}
		} else {
			if c.b {
				payload = []byte{'t'}
			} else {
				payload = []byte{'f'}
			}
		}
	case 4:
		payload = c.raw
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	dst = append(dst, hdr[:]...)
	return append(dst, payload...)
}

func refExecPipeline(spec PipelineSpec, cols *PipelineCols, bs *PipelineBitsets, dst []byte) refResult {
	var res refResult
	if spec.Sink == PipelineSinkHashGroupSum {
		res.groups = make(map[int64][2]int64)
	}
	if spec.Sink == PipelineSinkDirectPGv3 {
		res.wire = dst
	}
	cells := make([]refCell, len(spec.Nodes))
	rowCells := make([]refCell, len(spec.WireCols))
	for r := range cols.RowCount {
		refEvalRow(spec.Nodes, cols, bs, r, cells)
		if spec.FilterNode >= 0 {
			f := cells[spec.FilterNode]
			if f.isNull || !f.b {
				continue
			}
		}
		switch spec.Sink {
		case PipelineSinkCount:
			res.count++
		case PipelineSinkSumI64:
			v := cells[spec.ValueNode]
			if !v.isNull {
				res.sumI64 += v.i64
				res.count++
			}
		case PipelineSinkHashGroupSum:
			v := cells[spec.ValueNode]
			if !v.isNull && !refColNull(cols, spec.GroupCol, r) {
				k := cols.Cols[spec.GroupCol][r]
				prev := res.groups[k]
				prev[0] += v.i64
				prev[1]++
				res.groups[k] = prev
				res.count++
			}
		case PipelineSinkTopKF64:
			v := cells[spec.ValueNode]
			if !v.isNull && !math.IsNaN(v.f64) {
				res.topKIdx = append(res.topKIdx, int32(r))
				res.topKScore = append(res.topKScore, v.f64)
			}
		case PipelineSinkDirectPGv3:
			res.count++
			for i, wc := range spec.WireCols {
				if refColNull(cols, wc.ColIdx, r) {
					rowCells[i] = refCell{isNull: true}
					continue
				}
				switch wc.Kind {
				case WireColInt64:
					rowCells[i] = refCell{kind: 1, i64: cols.Cols[wc.ColIdx][r]}
				case WireColFloat64:
					rowCells[i] = refCell{kind: 2, f64: cols.F64Cols[wc.ColIdx][r]}
				case WireColBool:
					rowCells[i] = refCell{kind: 3, b: cols.Cols[wc.ColIdx][r] != 0}
				case WireColBytes:
					rowCells[i] = refCell{kind: 4, raw: cols.BytesCols[wc.ColIdx][r]}
				}
			}
			var hdr [7]byte
			hdr[0] = 'D'
			binary.BigEndian.PutUint16(hdr[5:7], uint16(len(spec.WireCols)))
			start := len(res.wire)
			res.wire = append(res.wire, hdr[:]...)
			for i, wc := range spec.WireCols {
				res.wire = refAppendPGv3Field(res.wire, rowCells[i], wc.Binary)
			}
			binary.BigEndian.PutUint32(res.wire[start+1:start+5], uint32(len(res.wire)-start-1))
		}
	}
	if spec.Sink == PipelineSinkTopKF64 {
		// Honest O(N log N) baseline sort (descending score, lowest rowID wins ties).
		order := make([]int, len(res.topKIdx))
		for i := range order {
			order[i] = i
		}
		slices.SortFunc(order, func(a, b int) int {
			sa, sb := res.topKScore[a], res.topKScore[b]
			switch {
			case sa > sb:
				return -1
			case sa < sb:
				return 1
			case res.topKIdx[a] < res.topKIdx[b]:
				return -1
			case res.topKIdx[a] > res.topKIdx[b]:
				return 1
			default:
				return 0
			}
		})
		limit := min(len(order), spec.TopK)
		sortedIdx := make([]int32, limit)
		sortedScore := make([]float64, limit)
		for i := range limit {
			k := order[i]
			sortedIdx[i] = res.topKIdx[k]
			sortedScore[i] = res.topKScore[k]
		}
		res.topKIdx = sortedIdx
		res.topKScore = sortedScore
		res.count = uint64(len(res.topKIdx))
	}
	return res
}

func makeTestPipelineData(rowCount int, withNulls bool, seed int64) (*PipelineCols, *PipelineBitsets) {
	rng := rand.New(rand.NewSource(seed))
	cols := &PipelineCols{RowCount: rowCount}
	cols.Cols[0] = make([]int64, rowCount)      // docID / rowID
	cols.Cols[1] = make([]int64, rowCount)      // group key / int64 attribute
	cols.Cols[2] = make([]int64, rowCount)      // int64 value
	cols.Cols[3] = make([]int64, rowCount)      // bool flag (0/1)
	cols.F64Cols[4] = make([]float64, rowCount) // float64 score / metric
	cols.F64Cols[5] = make([]float64, rowCount) // float64 doclen / multiplier
	cols.BytesCols[6] = make([][]byte, rowCount)

	nWords := (rowCount + 63) >> 6
	if withNulls {
		cols.ColNulls[1] = make([]uint64, nWords)
		cols.ColNulls[2] = make([]uint64, nWords)
		cols.ColNulls[4] = make([]uint64, nWords)
		cols.ColNulls[6] = make([]uint64, nWords)
	}

	bs := &PipelineBitsets{
		SemiJoin:     make([]uint64, nWords),
		SemiJoinBits: uint64(rowCount),
	}
	bs.Slots[0] = make([]uint64, nWords)
	bs.SlotBits[0] = uint64(rowCount)
	bs.Slots[1] = make([]uint64, nWords)
	bs.SlotBits[1] = uint64(rowCount)

	for r := range rowCount {
		cols.Cols[0][r] = int64(r)
		// Include 0, negative keys, and bounded groups for hash aggregation.
		cols.Cols[1][r] = int64(rng.Intn(97) - 32)
		cols.Cols[2][r] = int64(rng.Intn(500) - 100)
		cols.Cols[3][r] = int64(rng.Intn(2))
		// Mix normal scores, ties, special values (for PGv3 text parity).
		switch {
		case r%257 == 0:
			cols.F64Cols[4][r] = 42.5
		case withNulls && r%199 == 0:
			cols.F64Cols[4][r] = math.NaN()
		case r%389 == 0:
			cols.F64Cols[4][r] = 1e-6
		case r%401 == 0:
			cols.F64Cols[4][r] = 1e18
		default:
			cols.F64Cols[4][r] = float64(rng.Intn(1000)) * 0.25
		}
		cols.F64Cols[5][r] = 1.0 + float64(rng.Intn(5))*0.5
		if r%11 == 0 {
			cols.BytesCols[6][r] = nil // empty non-NULL when null bit is 0
		} else {
			cols.BytesCols[6][r] = []byte("row-" + strconv.Itoa(r))
		}

		if withNulls {
			w, b := r>>6, uint64(1)<<(uint(r)&63)
			if r%13 == 0 {
				cols.ColNulls[1][w] |= b
			}
			if r%17 == 0 {
				cols.ColNulls[2][w] |= b
			}
			if r%23 == 0 {
				cols.ColNulls[4][w] |= b
			}
			if r%29 == 0 {
				cols.ColNulls[6][w] |= b
			}
		}

		w, b := r>>6, uint64(1)<<(uint(r)&63)
		if rng.Intn(3) != 0 {
			bs.SemiJoin[w] |= b
		}
		if rng.Intn(2) == 0 {
			bs.Slots[0][w] |= b
		}
		if rng.Intn(3) != 0 {
			bs.Slots[1][w] |= b
		}
	}
	return cols, bs
}

// buildHybridFilterDAG builds:
//
//	(BitsetLookup(col0) AND (BitsetSlot(0, col0) OR BitsetSlot(1, col0))) AND (col2 BETWEEN -50 AND 300)
func buildHybridFilterDAG() (nodes []Node, filterIdx, valIdx int) {
	nodes = []Node{
		ColRef(0),                   // 0: docID
		BitsetLookup(0),             // 1: semi-join
		BitsetSlot(0, 0),            // 2: JSONB/TIN posting 0
		BitsetSlot(1, 0),            // 3: JSONB/TIN posting 1
		Binary(OpOr, 2, 3),          // 4: slot0 OR slot1
		Binary(OpAnd, 1, 4),         // 5: semi AND (slot0 OR slot1)
		ColRef(2),                   // 6: val
		ConstI64(-50),               // 7: lo
		ConstI64(300),               // 8: hi
		Ternary(OpBetween, 6, 7, 8), // 9: val BETWEEN -50 AND 300
		Binary(OpAnd, 5, 9),         // 10: final filter
		ConstI64(10),                // 11: bonus
		Binary(OpAdd, 6, 11),        // 12: val + 10
	}
	return nodes, 10, 12
}

// buildTopKScoreDAG builds:
//
//	filter: BitsetLookup(col0) AND BitsetSlot(0, col0)
//	score:  f64col4 * f64col5 + 1.5
func buildTopKScoreDAG() (nodes []Node, filterIdx, valIdx int) {
	nodes = []Node{
		ColRef(0),              // 0: docID
		BitsetLookup(0),        // 1: semi-join
		BitsetSlot(0, 0),       // 2: TIN posting 0
		Binary(OpAnd, 1, 2),    // 3: filter
		F64ColRef(4),           // 4: score
		F64ColRef(5),           // 5: weight
		Binary(OpF64Mul, 4, 5), // 6: score * weight
		F64Const(1.5),          // 7: bias
		Binary(OpF64Add, 6, 7), // 8: final score
	}
	return nodes, 3, 8
}

func TestPipelineParityAllSinks(t *testing.T) {
	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	wireText := []PipelineWireCol{
		{ColIdx: 0, Kind: WireColInt64, Binary: false},
		{ColIdx: 1, Kind: WireColInt64, Binary: false},
		{ColIdx: 3, Kind: WireColBool, Binary: false},
		{ColIdx: 4, Kind: WireColFloat64, Binary: false},
		{ColIdx: 6, Kind: WireColBytes},
	}
	wireBin := []PipelineWireCol{
		{ColIdx: 0, Kind: WireColInt64, Binary: true},
		{ColIdx: 1, Kind: WireColInt64, Binary: true},
		{ColIdx: 3, Kind: WireColBool, Binary: true},
		{ColIdx: 4, Kind: WireColFloat64, Binary: true},
		{ColIdx: 6, Kind: WireColBytes},
	}

	hybridNodes, hybridFilt, hybridVal := buildHybridFilterDAG()
	topKNodes, topKFilt, topKVal := buildTopKScoreDAG()

	specs := []struct {
		name string
		spec PipelineSpec
	}{
		{
			name: "Count",
			spec: PipelineSpec{
				NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: -1, GroupCol: -1,
				Sink: PipelineSinkCount,
			},
		},
		{
			name: "SumI64",
			spec: PipelineSpec{
				NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: hybridVal, GroupCol: -1,
				Sink: PipelineSinkSumI64,
			},
		},
		{
			name: "HashGroupSum",
			spec: PipelineSpec{
				NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: hybridVal, GroupCol: 1, MaxGroups: 256,
				Sink: PipelineSinkHashGroupSum,
			},
		},
		{
			name: "TopKF64",
			spec: PipelineSpec{
				NumCols: 6, Nodes: topKNodes, FilterNode: topKFilt, ValueNode: topKVal, GroupCol: -1, TopK: 16,
				Sink: PipelineSinkTopKF64,
			},
		},
		{
			name: "DirectPGv3_Text",
			spec: PipelineSpec{
				NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: -1, GroupCol: -1,
				Sink: PipelineSinkDirectPGv3, WireCols: wireText,
			},
		},
		{
			name: "DirectPGv3_Binary",
			spec: PipelineSpec{
				NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: -1, GroupCol: -1,
				Sink: PipelineSinkDirectPGv3, WireCols: wireBin,
			},
		},
	}

	rowCounts := []int{0, 1, 63, 64, 65, 2501} // exercises 0, tail, boundary, multi-morsel (>1024)
	modes := []struct {
		name  string
		cache *CodeCache
	}{
		{"cached", cache},
		{"portable", nil},
	}

	for _, mode := range modes {
		for _, withNulls := range []bool{false, true} {
			for _, nRows := range rowCounts {
				cols, bs := makeTestPipelineData(nRows, withNulls, 20261224+int64(nRows))
				for _, tc := range specs {
					cp, err := CompilePipeline(mode.cache, tc.spec)
					if err != nil {
						t.Fatalf("%s/%s/nulls=%v/rows=%d: CompilePipeline failed: %v", mode.name, tc.name, withNulls, nRows, err)
					}
					scratch := NewPipelineScratch(tc.spec.MaxGroups, tc.spec.TopK)
					// Run twice to verify scratch reset across repeated warm executions.
					var res PipelineResult
					for iter := range 2 {
						dst := make([]byte, 0, nRows*64+64)
						res, err = cp.ExecInto(scratch, cols, bs, dst)
						if err != nil {
							cp.Release()
							t.Fatalf("%s/%s/nulls=%v/rows=%d/iter=%d: ExecInto failed: %v", mode.name, tc.name, withNulls, nRows, iter, err)
						}
					}
					want := refExecPipeline(tc.spec, cols, bs, nil)

					if res.Count != want.count {
						t.Fatalf("%s/%s/nulls=%v/rows=%d: count got %d want %d", mode.name, tc.name, withNulls, nRows, res.Count, want.count)
					}
					switch tc.spec.Sink {
					case PipelineSinkSumI64:
						if res.SumI64 != want.sumI64 {
							t.Fatalf("%s/%s/nulls=%v/rows=%d: sum got %d want %d", mode.name, tc.name, withNulls, nRows, res.SumI64, want.sumI64)
						}
					case PipelineSinkHashGroupSum:
						if res.HashOverflow {
							t.Fatalf("%s/%s/nulls=%v/rows=%d: unexpected hash overflow", mode.name, tc.name, withNulls, nRows)
						}
						if res.HashGroups != len(want.groups) {
							t.Fatalf("%s/%s/nulls=%v/rows=%d: groups got %d want %d", mode.name, tc.name, withNulls, nRows, res.HashGroups, len(want.groups))
						}
						got := make(map[int64][2]int64, res.HashGroups)
						for i, cnt := range scratch.HashCounts {
							if cnt != 0 {
								got[scratch.HashKeys[i]] = [2]int64{scratch.HashSums[i], int64(cnt)}
							}
						}
						for k, wv := range want.groups {
							if gv := got[k]; gv != wv {
								t.Fatalf("%s/%s/nulls=%v/rows=%d: group %d got %v want %v", mode.name, tc.name, withNulls, nRows, k, gv, wv)
							}
						}
					case PipelineSinkTopKF64:
						if res.TopKLen != len(want.topKIdx) {
							t.Fatalf("%s/%s/nulls=%v/rows=%d: topk len got %d want %d", mode.name, tc.name, withNulls, nRows, res.TopKLen, len(want.topKIdx))
						}
						for i := range res.TopKLen {
							if scratch.TopKIdx[i] != want.topKIdx[i] || math.Float64bits(scratch.TopKScore[i]) != math.Float64bits(want.topKScore[i]) {
								t.Fatalf("%s/%s/nulls=%v/rows=%d: topk[%d] got (%d,%g) want (%d,%g)",
									mode.name, tc.name, withNulls, nRows, i,
									scratch.TopKIdx[i], scratch.TopKScore[i],
									want.topKIdx[i], want.topKScore[i])
							}
						}
					case PipelineSinkDirectPGv3:
						if res.WireRows != int(want.count) {
							t.Fatalf("%s/%s/nulls=%v/rows=%d: wire rows got %d want %d", mode.name, tc.name, withNulls, nRows, res.WireRows, want.count)
						}
						if res.WireBytes != len(want.wire) {
							t.Fatalf("%s/%s/nulls=%v/rows=%d: wire bytes got %d want %d", mode.name, tc.name, withNulls, nRows, res.WireBytes, len(want.wire))
						}
						if !bytes.Equal(res.Wire, want.wire) {
							t.Fatalf("%s/%s/nulls=%v/rows=%d: wire bytes mismatch (got %dB want %dB)", mode.name, tc.name, withNulls, nRows, len(res.Wire), len(want.wire))
						}
					}
					cp.Release()
				}
			}
		}
	}
}

func TestPipelineFailClosedValidation(t *testing.T) {
	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	okNodes := []Node{ConstI64(1)}
	badSpecs := []struct {
		name string
		spec PipelineSpec
	}{
		{"invalid_sink", PipelineSpec{NumCols: 1, Nodes: okNodes, FilterNode: -1, ValueNode: -1, GroupCol: -1}},
		{"negative_maxgroups", PipelineSpec{NumCols: 1, Nodes: okNodes, FilterNode: -1, ValueNode: -1, GroupCol: -1, MaxGroups: -1, Sink: PipelineSinkCount}},
		{"topk_zero", PipelineSpec{NumCols: 1, Nodes: []Node{F64Const(1.0)}, FilterNode: -1, ValueNode: 0, GroupCol: -1, TopK: 0, Sink: PipelineSinkTopKF64}},
		{"topk_on_count", PipelineSpec{NumCols: 1, Nodes: okNodes, FilterNode: -1, ValueNode: -1, GroupCol: -1, TopK: 5, Sink: PipelineSinkCount}},
		{"wire_empty", PipelineSpec{NumCols: 1, Nodes: okNodes, FilterNode: -1, ValueNode: -1, GroupCol: -1, Sink: PipelineSinkDirectPGv3}},
		{"wire_bad_col", PipelineSpec{NumCols: 1, Nodes: okNodes, FilterNode: -1, ValueNode: -1, GroupCol: -1, Sink: PipelineSinkDirectPGv3, WireCols: []PipelineWireCol{{ColIdx: MaxCols, Kind: WireColInt64}}}},
		{"wire_bad_kind", PipelineSpec{NumCols: 1, Nodes: okNodes, FilterNode: -1, ValueNode: -1, GroupCol: -1, Sink: PipelineSinkDirectPGv3, WireCols: []PipelineWireCol{{ColIdx: 0, Kind: WireColInvalid}}}},
		{"wire_on_count", PipelineSpec{NumCols: 1, Nodes: okNodes, FilterNode: -1, ValueNode: -1, GroupCol: -1, Sink: PipelineSinkCount, WireCols: []PipelineWireCol{{ColIdx: 0, Kind: WireColInt64}}}},
		{"empty_nodes", PipelineSpec{NumCols: 1, Nodes: nil, FilterNode: -1, ValueNode: -1, GroupCol: -1, Sink: PipelineSinkCount}},
		{"bad_groupcol", PipelineSpec{NumCols: 1, Nodes: okNodes, FilterNode: -1, ValueNode: 0, GroupCol: 3, Sink: PipelineSinkHashGroupSum}},
	}
	for _, tc := range badSpecs {
		if _, err := CompilePipeline(cache, tc.spec); !errors.Is(err, ErrInvalidIR) {
			t.Fatalf("%s: got err=%v, want ErrInvalidIR", tc.name, err)
		}
	}

	// Undersized scratch & column bounds checks.
	cols, bs := makeTestPipelineData(128, false, 7)
	nodes, filt, val := buildHybridFilterDAG()

	cpHash, err := CompilePipeline(cache, PipelineSpec{
		NumCols: 4, Nodes: nodes, FilterNode: filt, ValueNode: val, GroupCol: 1, MaxGroups: 16, Sink: PipelineSinkHashGroupSum,
	})
	if err != nil {
		t.Fatalf("compile hash: %v", err)
	}
	defer cpHash.Release()
	badHashScratch := &PipelineScratch{
		HashKeys:   make([]int64, 15), // not power of 2
		HashSums:   make([]int64, 15),
		HashCounts: make([]uint64, 15),
	}
	if _, err := cpHash.ExecInto(badHashScratch, cols, bs, nil); !errors.Is(err, ErrBounds) {
		t.Fatalf("non-pow2 hash scratch: got %v want ErrBounds", err)
	}

	cpWire, err := CompilePipeline(cache, PipelineSpec{
		NumCols: 4, Nodes: nodes, FilterNode: filt, ValueNode: -1, GroupCol: -1,
		Sink: PipelineSinkDirectPGv3, WireCols: []PipelineWireCol{{ColIdx: 6, Kind: WireColBytes}},
	})
	if err != nil {
		t.Fatalf("compile wire: %v", err)
	}
	defer cpWire.Release()

	shortScratch := &PipelineScratch{Indices: make([]uint32, 32)} // < 64 with RowCount=128
	if _, err := cpWire.ExecInto(shortScratch, cols, bs, nil); !errors.Is(err, ErrBounds) {
		t.Fatalf("short indices scratch: got %v want ErrBounds", err)
	}

	shortBytes := *cols
	shortBytes.BytesCols[6] = cols.BytesCols[6][:10]
	if _, err := cpWire.ExecInto(NewPipelineScratch(0, 0), &shortBytes, bs, nil); !errors.Is(err, ErrBounds) {
		t.Fatalf("short bytes col: got %v want ErrBounds", err)
	}

	if _, err := cpWire.ExecInto(nil, cols, bs, nil); !errors.Is(err, ErrBounds) {
		t.Fatalf("nil scratch: got %v want ErrBounds", err)
	}
}

func TestPipelineZeroAllocsWarm(t *testing.T) {
	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	const nRows = 2048
	hybridNodes, hybridFilt, hybridVal := buildHybridFilterDAG()
	topKNodes, topKFilt, topKVal := buildTopKScoreDAG()

	wireText := []PipelineWireCol{
		{ColIdx: 0, Kind: WireColInt64, Binary: false},
		{ColIdx: 3, Kind: WireColBool, Binary: false},
		{ColIdx: 4, Kind: WireColFloat64, Binary: false},
		{ColIdx: 6, Kind: WireColBytes},
	}
	wireBin := []PipelineWireCol{
		{ColIdx: 0, Kind: WireColInt64, Binary: true},
		{ColIdx: 3, Kind: WireColBool, Binary: true},
		{ColIdx: 4, Kind: WireColFloat64, Binary: true},
		{ColIdx: 6, Kind: WireColBytes},
	}

	cases := []struct {
		name      string
		spec      PipelineSpec
		withNulls bool
	}{
		{"Count", PipelineSpec{NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: -1, GroupCol: -1, Sink: PipelineSinkCount}, false},
		{"SumI64", PipelineSpec{NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: hybridVal, GroupCol: -1, Sink: PipelineSinkSumI64}, true},
		{"HashGroupSum", PipelineSpec{NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: hybridVal, GroupCol: 1, MaxGroups: 256, Sink: PipelineSinkHashGroupSum}, true},
		{"TopKF64", PipelineSpec{NumCols: 6, Nodes: topKNodes, FilterNode: topKFilt, ValueNode: topKVal, GroupCol: -1, TopK: 16, Sink: PipelineSinkTopKF64}, true},
		{"DirectPGv3_Text_NoNull", PipelineSpec{NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: -1, GroupCol: -1, Sink: PipelineSinkDirectPGv3, WireCols: wireText}, false},
		{"DirectPGv3_Text_Null", PipelineSpec{NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: -1, GroupCol: -1, Sink: PipelineSinkDirectPGv3, WireCols: wireText}, true},
		{"DirectPGv3_Bin_NoNull", PipelineSpec{NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: -1, GroupCol: -1, Sink: PipelineSinkDirectPGv3, WireCols: wireBin}, false},
		{"DirectPGv3_Bin_Null", PipelineSpec{NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: -1, GroupCol: -1, Sink: PipelineSinkDirectPGv3, WireCols: wireBin}, true},
	}

	for _, tc := range cases {
		cols, bs := makeTestPipelineData(nRows, tc.withNulls, 99)
		cp, err := CompilePipeline(cache, tc.spec)
		if err != nil {
			t.Fatalf("%s: compile: %v", tc.name, err)
		}
		scratch := NewPipelineScratch(tc.spec.MaxGroups, tc.spec.TopK)
		dst := make([]byte, 0, nRows*128)
		// Warm up.
		for range 5 {
			if _, err := cp.ExecInto(scratch, cols, bs, dst[:0]); err != nil {
				cp.Release()
				t.Fatalf("%s: warmup: %v", tc.name, err)
			}
		}
		allocs := testing.AllocsPerRun(50, func() {
			if _, err := cp.ExecInto(scratch, cols, bs, dst[:0]); err != nil {
				t.Fatalf("%s: exec: %v", tc.name, err)
			}
		})
		cp.Release()
		if allocs != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0.00", tc.name, allocs)
		}
	}
}

func BenchmarkPipelineCompiledVsRowCell(b *testing.B) {
	cache := NewCodeCache(DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()

	const nRows = 65536
	cols, bs := makeTestPipelineData(nRows, false, 1337)
	hybridNodes, hybridFilt, hybridVal := buildHybridFilterDAG()
	topKNodes, topKFilt, topKVal := buildTopKScoreDAG()

	wireText := []PipelineWireCol{
		{ColIdx: 0, Kind: WireColInt64, Binary: false},
		{ColIdx: 1, Kind: WireColInt64, Binary: false},
		{ColIdx: 3, Kind: WireColBool, Binary: false},
		{ColIdx: 4, Kind: WireColFloat64, Binary: false},
		{ColIdx: 6, Kind: WireColBytes},
	}
	wireBin := []PipelineWireCol{
		{ColIdx: 0, Kind: WireColInt64, Binary: true},
		{ColIdx: 1, Kind: WireColInt64, Binary: true},
		{ColIdx: 3, Kind: WireColBool, Binary: true},
		{ColIdx: 4, Kind: WireColFloat64, Binary: true},
		{ColIdx: 6, Kind: WireColBytes},
	}

	benches := []struct {
		name string
		spec PipelineSpec
	}{
		{"Count", PipelineSpec{NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: -1, GroupCol: -1, Sink: PipelineSinkCount}},
		{"SumI64", PipelineSpec{NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: hybridVal, GroupCol: -1, Sink: PipelineSinkSumI64}},
		{"HashGroupSum", PipelineSpec{NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: hybridVal, GroupCol: 1, MaxGroups: 256, Sink: PipelineSinkHashGroupSum}},
		{"TopKF64", PipelineSpec{NumCols: 6, Nodes: topKNodes, FilterNode: topKFilt, ValueNode: topKVal, GroupCol: -1, TopK: 16, Sink: PipelineSinkTopKF64}},
		{"DirectPGv3_Text", PipelineSpec{NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: -1, GroupCol: -1, Sink: PipelineSinkDirectPGv3, WireCols: wireText}},
		{"DirectPGv3_Binary", PipelineSpec{NumCols: 4, Nodes: hybridNodes, FilterNode: hybridFilt, ValueNode: -1, GroupCol: -1, Sink: PipelineSinkDirectPGv3, WireCols: wireBin}},
	}

	dst := make([]byte, 0, nRows*64)
	for _, bc := range benches {
		cp, err := CompilePipeline(cache, bc.spec)
		if err != nil {
			b.Fatalf("%s: compile: %v", bc.name, err)
		}
		scratch := NewPipelineScratch(bc.spec.MaxGroups, bc.spec.TopK)

		b.Run(bc.name+"/Compiled", func(b *testing.B) {
			b.ReportAllocs()
			var sink uint64
			for range b.N {
				res, err := cp.ExecInto(scratch, cols, bs, dst[:0])
				if err != nil {
					b.Fatal(err)
				}
				sink += res.Count + uint64(res.WireBytes)
			}
			_ = sink
		})

		b.Run(bc.name+"/RowCell", func(b *testing.B) {
			b.ReportAllocs()
			var sink uint64
			for range b.N {
				res := refExecPipeline(bc.spec, cols, bs, dst[:0])
				sink += res.count + uint64(len(res.wire))
			}
			_ = sink
		})

		cp.Release()
	}
}
