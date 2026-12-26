package query

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

// FusedColEncoding identifies the physical layout of an input int64 column.
type FusedColEncoding uint8

const (
	// FusedEncDense stores values verbatim in Dense.
	FusedEncDense FusedColEncoding = iota
	// FusedEncFOR stores Frame-of-Reference unsigned offsets bit-packed in Packed
	// relative to Base with width BitWidth (0..64 bits per row).
	FusedEncFOR
	// FusedEncDict stores dictionary values in Dict and row codes in either
	// bit-packed Packed (BitWidth > 0) or verbatim Codes (BitWidth == 0).
	FusedEncDict
)

// FusedPredOp identifies one scalar comparison executed in registers.
type FusedPredOp uint8

const (
	FusedPredTrue FusedPredOp = iota
	FusedPredEq
	FusedPredNe
	FusedPredLt
	FusedPredLe
	FusedPredGt
	FusedPredGe
	FusedPredBetween
)

// FusedCombiner joins PredA and PredB inside the register-fused predicate stage.
type FusedCombiner uint8

const (
	FusedCombNone FusedCombiner = iota
	FusedCombAnd
	FusedCombOr
)

// FusedSinkKind selects the fused terminal operator.
type FusedSinkKind uint8

const (
	FusedSinkScalarAgg FusedSinkKind = iota
	FusedSinkDirectCodeAgg
	FusedSinkTopK
)

// FusedPred describes one single-column comparison predicate.
type FusedPred struct {
	Col int
	Op  FusedPredOp
	Lo  int64
	Hi  int64
}

// FusedArithExpr represents the affine register expression Mul*x + Add.
type FusedArithExpr struct {
	Enabled bool
	Mul     int64
	Add     int64
}

// FusedColInput describes one immutable input column for a batch.
// Valid is an optional LSB-first bitmap (bit 1 = non-NULL, bit 0 = NULL).
type FusedColInput struct {
	Enc      FusedColEncoding
	Rows     int
	Dense    []int64
	Base     int64
	BitWidth uint8
	Packed   []byte
	Dict     []int64
	Codes    []uint32
	Valid    []uint64
}

// FusedBatch holds columnar inputs for a single fused VM invocation.
type FusedBatch struct {
	Rows       int
	Cols       []FusedColInput
	GroupCodes []uint32
	GroupValid []uint64
}

// FusedProgramSpec defines the logical pipeline compiled into a FusedProgram.
type FusedProgramSpec struct {
	NumCols    int
	PredA      FusedPred
	PredB      FusedPred
	Combiner   FusedCombiner
	ValCol     int
	Arith      FusedArithExpr
	Sink       FusedSinkKind
	TopKLimit  int
	TopKOrder  OrderSpec
	DirectHint int
}

// FusedProgram is a validated, immutable register-fused superinstruction plan.
// Safe for concurrent read-only execution with per-caller FusedVMScratch.
// Uses zero background goroutines and zero unsafe.
type FusedProgram struct {
	spec         FusedProgramSpec
	valSameAsA   bool
	valSameAsB   bool
	predBSameAsA bool
	hasPredA     bool
	hasPredB     bool
	usedColsMask uint64
	topKBetterFn func(a, b FusedTopKRow) bool
}

// FusedScalarAgg holds scalar aggregate results from FusedSinkScalarAgg.
type FusedScalarAgg struct {
	CountAll uint64
	CountVal uint64
	Sum      int64
	Min      int64
	Max      int64
	HasVal   bool
}

// FusedTopKRow is one ranked output entry produced by FusedSinkTopK.
type FusedTopKRow struct {
	RowID uint32
	Valid bool
	Value int64
}

// FusedVMScratch is single-consumer caller-owned working storage reused across
// executions for 0 B/op, 0 allocs/op warm.
type FusedVMScratch struct {
	GroupAgg DirectCodeAgg
	TopKHeap []FusedTopKRow
	TopKOut  []FusedTopKRow
}

// ResetTopK clears Top-K slices while retaining capacity.
func (sc *FusedVMScratch) ResetTopK() {
	sc.TopKHeap = sc.TopKHeap[:0]
	sc.TopKOut = sc.TopKOut[:0]
}

// FusedResult holds scalar aggregate output, match count, and Top-K output.
type FusedResult struct {
	Matched uint64
	Scalar  FusedScalarAgg
	TopK    []FusedTopKRow
}

var (
	errFusedInvalidSpec   = errors.New("query: invalid fused superop program spec")
	errFusedInvalidBatch  = errors.New("query: invalid fused superop batch")
	errFusedColOutOfRange = errors.New("query: fused superop column index out of range")
)

const fusedBatchWidth = 8

// CompileFusedProgram validates spec fail-closed and produces an immutable plan.
func CompileFusedProgram(spec FusedProgramSpec) (*FusedProgram, error) {
	if spec.NumCols <= 0 || spec.NumCols > 64 {
		return nil, fmt.Errorf("%w: NumCols=%d must be in [1, 64]", errFusedInvalidSpec, spec.NumCols)
	}
	if spec.PredA.Op > FusedPredBetween || spec.PredB.Op > FusedPredBetween ||
		spec.Combiner > FusedCombOr || spec.Sink > FusedSinkTopK ||
		(spec.Sink == FusedSinkTopK && spec.TopKLimit < 0) {
		return nil, fmt.Errorf("%w: invalid op, combiner, sink, or limit", errFusedInvalidSpec)
	}
	p := &FusedProgram{
		spec:     spec,
		hasPredA: spec.PredA.Op != FusedPredTrue,
		hasPredB: spec.Combiner != FusedCombNone && spec.PredB.Op != FusedPredTrue,
	}
	if p.hasPredA {
		if spec.PredA.Col < 0 || spec.PredA.Col >= spec.NumCols {
			return nil, fmt.Errorf("%w: PredA.Col=%d", errFusedColOutOfRange, spec.PredA.Col)
		}
		p.usedColsMask |= uint64(1) << uint(spec.PredA.Col)
	}
	if p.hasPredB {
		if spec.PredB.Col < 0 || spec.PredB.Col >= spec.NumCols {
			return nil, fmt.Errorf("%w: PredB.Col=%d", errFusedColOutOfRange, spec.PredB.Col)
		}
		p.usedColsMask |= uint64(1) << uint(spec.PredB.Col)
		p.predBSameAsA = p.hasPredA && spec.PredB.Col == spec.PredA.Col
	}
	if spec.ValCol < 0 || spec.ValCol >= spec.NumCols {
		return nil, fmt.Errorf("%w: ValCol=%d", errFusedColOutOfRange, spec.ValCol)
	}
	p.usedColsMask |= uint64(1) << uint(spec.ValCol)
	p.valSameAsA = p.hasPredA && spec.ValCol == spec.PredA.Col
	p.valSameAsB = p.hasPredB && spec.ValCol == spec.PredB.Col
	if spec.Sink == FusedSinkTopK {
		order := spec.TopKOrder
		p.topKBetterFn = func(a, b FusedTopKRow) bool {
			return order.Outranks(a.Value, a.Valid, uint64(a.RowID), b.Value, b.Valid, uint64(b.RowID))
		}
	}
	return p, nil
}

// unpack8 unpacks chunk (<=8) LSB-first bw-bit integers into dst using purely
// register-local accumulator state. Returns updated (pos, acc, accBits).
func unpack8(packed []byte, bw int, mask uint64, pos int, acc uint64, accBits, baseRow, chunk int, dst *[fusedBatchWidth]uint64) (int, uint64, int) {
	if bw == 12 && chunk == 8 && pos+12 <= len(packed) {
		lo := binary.LittleEndian.Uint64(packed[pos : pos+8])
		hi := uint64(binary.LittleEndian.Uint32(packed[pos+8 : pos+12]))
		dst[0] = lo & 0xfff
		dst[1] = (lo >> 12) & 0xfff
		dst[2] = (lo >> 24) & 0xfff
		dst[3] = (lo >> 36) & 0xfff
		dst[4] = (lo >> 48) & 0xfff
		dst[5] = ((lo >> 60) | (hi << 4)) & 0xfff
		dst[6] = (hi >> 8) & 0xfff
		dst[7] = (hi >> 20) & 0xfff
		return pos + 12, 0, 0
	}
	if chunk == 8 && accBits == 0 {
		switch {
		case bw >= 1 && bw <= 7 && pos+8 <= len(packed):
			w := binary.LittleEndian.Uint64(packed[pos : pos+8])
			dst[0] = w & mask
			dst[1] = (w >> uint(bw)) & mask
			dst[2] = (w >> uint(2*bw)) & mask
			dst[3] = (w >> uint(3*bw)) & mask
			dst[4] = (w >> uint(4*bw)) & mask
			dst[5] = (w >> uint(5*bw)) & mask
			dst[6] = (w >> uint(6*bw)) & mask
			dst[7] = (w >> uint(7*bw)) & mask
			return pos + 8, w >> uint(8*bw), 64 - 8*bw
		case bw == 8 && pos+8 <= len(packed):
			w := binary.LittleEndian.Uint64(packed[pos : pos+8])
			dst[0] = w & 0xff
			dst[1] = (w >> 8) & 0xff
			dst[2] = (w >> 16) & 0xff
			dst[3] = (w >> 24) & 0xff
			dst[4] = (w >> 32) & 0xff
			dst[5] = (w >> 40) & 0xff
			dst[6] = (w >> 48) & 0xff
			dst[7] = w >> 56
			return pos + 8, 0, 0
		case bw == 16 && pos+16 <= len(packed):
			w0 := binary.LittleEndian.Uint64(packed[pos : pos+8])
			w1 := binary.LittleEndian.Uint64(packed[pos+8 : pos+16])
			dst[0] = w0 & 0xffff
			dst[1] = (w0 >> 16) & 0xffff
			dst[2] = (w0 >> 32) & 0xffff
			dst[3] = w0 >> 48
			dst[4] = w1 & 0xffff
			dst[5] = (w1 >> 16) & 0xffff
			dst[6] = (w1 >> 32) & 0xffff
			dst[7] = w1 >> 48
			return pos + 16, 0, 0
		case bw == 32 && pos+32 <= len(packed):
			w0 := binary.LittleEndian.Uint64(packed[pos : pos+8])
			w1 := binary.LittleEndian.Uint64(packed[pos+8 : pos+16])
			w2 := binary.LittleEndian.Uint64(packed[pos+16 : pos+24])
			w3 := binary.LittleEndian.Uint64(packed[pos+24 : pos+32])
			dst[0] = w0 & 0xffffffff
			dst[1] = w0 >> 32
			dst[2] = w1 & 0xffffffff
			dst[3] = w1 >> 32
			dst[4] = w2 & 0xffffffff
			dst[5] = w2 >> 32
			dst[6] = w3 & 0xffffffff
			dst[7] = w3 >> 32
			return pos + 32, 0, 0
		}
	}
	n := len(packed)
	for i := range chunk {
		if accBits < bw && pos < n {
			if accBits == 0 && pos+8 <= n {
				acc = binary.LittleEndian.Uint64(packed[pos : pos+8])
				pos += 8
				accBits = 64
			} else {
				for accBits <= 56 && pos < n {
					acc |= uint64(packed[pos]) << uint(accBits)
					pos++
					accBits += 8
				}
			}
		}
		if accBits >= bw {
			dst[i] = acc & mask
			acc >>= uint(bw)
			accBits -= bw
		} else {
			dst[i] = readPackedOffset(packed, uint8(bw), uint64(baseRow+i)*uint64(bw), mask)
		}
	}
	return pos, acc, accBits
}

func readPackedOffset(packed []byte, bw uint8, bitPos, mask uint64) uint64 {
	byteLen := uint64(len(packed))
	bIdx, shift := bitPos>>3, uint(bitPos&7)
	var raw uint64
	if bIdx+8 <= byteLen {
		raw = binary.LittleEndian.Uint64(packed[bIdx:bIdx+8]) >> shift
	} else {
		for k := uint64(0); k < 8 && bIdx+k < byteLen; k++ {
			raw |= uint64(packed[bIdx+k]) << (8 * k)
		}
		raw >>= shift
	}
	if shift+uint(bw) > 64 && bIdx+8 < byteLen {
		raw |= uint64(packed[bIdx+8]) << (64 - shift)
	}
	return raw & mask
}

func bitMask(bw uint8) uint64 {
	if bw >= 64 {
		return math.MaxUint64
	}
	return (uint64(1) << bw) - 1
}

type colStream struct {
	col     *FusedColInput
	pos     int
	acc     uint64
	accBits int
	bw      int
	mask    uint64
}

func newColStream(col *FusedColInput) colStream {
	if col == nil {
		return colStream{}
	}
	return colStream{col: col, bw: int(col.BitWidth), mask: bitMask(col.BitWidth)}
}

func (cs *colStream) decode8(base, chunk int, dst *[fusedBatchWidth]int64, valid *[fusedBatchWidth]bool) error {
	c := cs.col
	if bm := c.Valid; bm == nil {
		for i := range chunk {
			valid[i] = true
		}
	} else {
		for i := range chunk {
			row := base + i
			valid[i] = (bm[row>>6] & (uint64(1) << uint(row&63))) != 0
		}
	}
	switch c.Enc {
	case FusedEncDense:
		src := c.Dense[base : base+chunk]
		for i := range chunk {
			dst[i] = src[i]
		}
	case FusedEncFOR:
		bv := c.Base
		if cs.bw == 0 {
			for i := range chunk {
				dst[i] = bv
			}
			return nil
		}
		var raw [fusedBatchWidth]uint64
		cs.pos, cs.acc, cs.accBits = unpack8(c.Packed, cs.bw, cs.mask, cs.pos, cs.acc, cs.accBits, base, chunk, &raw)
		for i := range chunk {
			dst[i] = bv + int64(raw[i])
		}
	case FusedEncDict:
		dict, dl := c.Dict, uint64(len(c.Dict))
		if cs.bw == 0 {
			codes := c.Codes[base : base+chunk]
			for i := range chunk {
				if !valid[i] {
					continue
				}
				if uint64(codes[i]) >= dl {
					return fmt.Errorf("%w: dict code %d out of range [0,%d)", errFusedInvalidBatch, codes[i], dl)
				}
				dst[i] = dict[codes[i]]
			}
			return nil
		}
		var raw [fusedBatchWidth]uint64
		cs.pos, cs.acc, cs.accBits = unpack8(c.Packed, cs.bw, cs.mask, cs.pos, cs.acc, cs.accBits, base, chunk, &raw)
		for i := range chunk {
			if !valid[i] {
				continue
			}
			if raw[i] >= dl {
				return fmt.Errorf("%w: packed dict code %d out of range [0,%d)", errFusedInvalidBatch, raw[i], dl)
			}
			dst[i] = dict[raw[i]]
		}
	}
	return nil
}

// Execute runs the register-fused 8-row-unrolled superinstruction loop over
// batch, storing group or Top-K state inside sc. Warm calls allocate 0 B/op.
func (p *FusedProgram) Execute(batch *FusedBatch, sc *FusedVMScratch) (FusedResult, error) {
	if p == nil || batch == nil {
		return FusedResult{}, errFusedInvalidBatch
	}
	if err := p.validateBatch(batch); err != nil {
		return FusedResult{}, err
	}
	switch p.spec.Sink {
	case FusedSinkDirectCodeAgg:
		if sc == nil {
			return FusedResult{}, fmt.Errorf("%w: nil scratch for DirectCodeAgg", errFusedInvalidBatch)
		}
		if p.spec.DirectHint > 0 && len(sc.GroupAgg.slots) == 0 {
			sc.GroupAgg.ReserveDirect(p.spec.DirectHint)
		}
		sc.GroupAgg.Reset()
	case FusedSinkTopK:
		if sc == nil {
			return FusedResult{}, fmt.Errorf("%w: nil scratch for TopK", errFusedInvalidBatch)
		}
		sc.ResetTopK()
		if p.spec.TopKLimit > 0 && cap(sc.TopKHeap) < p.spec.TopKLimit {
			sc.TopKHeap = make([]FusedTopKRow, 0, p.spec.TopKLimit)
		}
	}
	if batch.Rows == 0 || (p.spec.Sink == FusedSinkTopK && p.spec.TopKLimit == 0) {
		return FusedResult{}, nil
	}

	// Specialized register-resident superinstructions for hot compressed pipelines.
	if !p.hasPredB && p.spec.Combiner == FusedCombNone && p.hasPredA && p.valSameAsA &&
		batch.Cols[p.spec.PredA.Col].Enc == FusedEncFOR && batch.Cols[p.spec.PredA.Col].Valid == nil {
		col := &batch.Cols[p.spec.PredA.Col]
		if p.spec.Sink == FusedSinkScalarAgg && !p.spec.Arith.Enabled {
			return p.execFORScalarAgg(col, batch.Rows), nil
		}
		if p.spec.Sink == FusedSinkTopK {
			return p.execFORTopK(col, batch.Rows, sc), nil
		}
	}
	if p.spec.Sink == FusedSinkDirectCodeAgg && p.spec.Combiner == FusedCombAnd &&
		p.hasPredA && p.hasPredB && p.valSameAsA && !p.predBSameAsA &&
		batch.Cols[p.spec.PredA.Col].Enc == FusedEncFOR && batch.Cols[p.spec.PredA.Col].Valid == nil &&
		batch.Cols[p.spec.PredB.Col].Enc == FusedEncDict && batch.Cols[p.spec.PredB.Col].Valid == nil &&
		batch.Cols[p.spec.PredB.Col].BitWidth > 0 && len(batch.Cols[p.spec.PredB.Col].Dict) <= 64 &&
		batch.GroupValid == nil {
		return p.execFORAndDictGroupAgg(batch, &sc.GroupAgg)
	}
	return p.execGeneral(batch, sc)
}

func (p *FusedProgram) execGeneral(batch *FusedBatch, sc *FusedVMScratch) (FusedResult, error) {
	var stA, stB, stV colStream
	if p.hasPredA {
		stA = newColStream(&batch.Cols[p.spec.PredA.Col])
	}
	if p.hasPredB && !p.predBSameAsA {
		stB = newColStream(&batch.Cols[p.spec.PredB.Col])
	}
	if !p.valSameAsA && !p.valSameAsB {
		stV = newColStream(&batch.Cols[p.spec.ValCol])
	}
	var (
		regA, regB, regV [fusedBatchWidth]int64
		valA, valB, valV [fusedBatchWidth]bool
		arithOn          = p.spec.Arith.Enabled
		mul, add         = p.spec.Arith.Mul, p.spec.Arith.Add
		sink, comb       = p.spec.Sink, p.spec.Combiner
		predA, predB     = p.spec.PredA, p.spec.PredB
		minV, maxV       = int64(math.MaxInt64), int64(math.MinInt64)
		sum              int64
		cntVal, matched  uint64
		groupCodes       = batch.GroupCodes
		groupValid       = batch.GroupValid
		topKLimit        = p.spec.TopKLimit
		topKBetter       = p.topKBetterFn
		heapBuf          []FusedTopKRow
	)
	if sink == FusedSinkTopK {
		heapBuf = sc.TopKHeap
	}
	for base := 0; base < batch.Rows; base += fusedBatchWidth {
		chunk := min(fusedBatchWidth, batch.Rows-base)
		if stA.col != nil {
			if err := stA.decode8(base, chunk, &regA, &valA); err != nil {
				return FusedResult{}, err
			}
		}
		if stB.col != nil {
			if err := stB.decode8(base, chunk, &regB, &valB); err != nil {
				return FusedResult{}, err
			}
		}
		if stV.col != nil {
			if err := stV.decode8(base, chunk, &regV, &valV); err != nil {
				return FusedResult{}, err
			}
		}
		pB, vB := &regB, &valB
		if p.predBSameAsA {
			pB, vB = &regA, &valA
		}
		pV, vV := &regV, &valV
		if p.valSameAsA {
			pV, vV = &regA, &valA
		} else if p.valSameAsB {
			pV, vV = pB, vB
		}
		for lane := range chunk {
			passA := !p.hasPredA || evalFusedPred(predA, regA[lane], valA[lane])
			pass := passA
			if comb == FusedCombAnd {
				pass = passA && (!p.hasPredB || evalFusedPred(predB, pB[lane], vB[lane]))
			} else if comb == FusedCombOr {
				pass = passA || (!p.hasPredB || evalFusedPred(predB, pB[lane], vB[lane]))
			}
			if !pass {
				continue
			}
			matched++
			rowOK := vV[lane]
			var outVal int64
			if rowOK {
				outVal = pV[lane]
				if arithOn {
					outVal = outVal*mul + add
				}
			}
			switch sink {
			case FusedSinkScalarAgg:
				if rowOK {
					cntVal++
					sum += outVal
					minV, maxV = min(minV, outVal), max(maxV, outVal)
				}
			case FusedSinkDirectCodeAgg:
				rowIdx := base + lane
				kNull := groupValid != nil && (groupValid[rowIdx>>6]&(uint64(1)<<uint(rowIdx&63))) == 0
				sc.GroupAgg.AddRow(groupCodes[rowIdx], kNull, outVal, !rowOK)
			case FusedSinkTopK:
				heapBuf, _ = TopKPush(heapBuf, topKLimit, FusedTopKRow{RowID: uint32(base + lane), Valid: rowOK, Value: outVal}, topKBetter)
			}
		}
	}
	res := FusedResult{Matched: matched}
	if sink == FusedSinkScalarAgg {
		res.Scalar = FusedScalarAgg{CountAll: matched, CountVal: cntVal, Sum: sum, HasVal: cntVal > 0}
		if cntVal > 0 {
			res.Scalar.Min, res.Scalar.Max = minV, maxV
		}
	} else if sink == FusedSinkTopK {
		sc.TopKHeap = heapBuf
		sc.TopKOut = TopKDrainInto(sc.TopKOut, heapBuf, topKBetter)
		res.TopK = sc.TopKOut
	}
	return res, nil
}

func (p *FusedProgram) execFORScalarAgg(col *FusedColInput, n int) FusedResult {
	baseVal, pred, mask := col.Base, p.spec.PredA, bitMask(col.BitWidth)
	if col.BitWidth == 0 {
		if evalFusedPred(pred, baseVal, true) {
			return finalizeScalarAgg(uint64(n), baseVal*int64(n), baseVal, baseVal)
		}
		return FusedResult{}
	}
	loOff, span, invert, empty, all, ok := forPredBounds(baseVal, mask, pred)
	if ok && empty {
		return FusedResult{}
	}
	var matched uint64
	var sumOff uint64
	var minOff, maxOff uint64 = math.MaxUint64, 0
	var regs [fusedBatchWidth]uint64
	packed := col.Packed
	pos, acc, accBits, bw := 0, uint64(0), 0, int(col.BitWidth)
	if ok && all {
		for base := 0; base < n; base += fusedBatchWidth {
			chunk := min(fusedBatchWidth, n-base)
			pos, acc, accBits = unpack8(packed, bw, mask, pos, acc, accBits, base, chunk, &regs)
			for lane := range chunk {
				off := regs[lane]
				sumOff += off
				if off < minOff {
					minOff = off
				}
				if off > maxOff {
					maxOff = off
				}
			}
		}
		matched = uint64(n)
		return finalizeScalarAgg(matched, int64(matched)*baseVal+int64(sumOff), baseVal+int64(minOff), baseVal+int64(maxOff))
	}
	if ok {
		for base := 0; base < n; base += fusedBatchWidth {
			chunk := min(fusedBatchWidth, n-base)
			pos, acc, accBits = unpack8(packed, bw, mask, pos, acc, accBits, base, chunk, &regs)
			for lane := range chunk {
				off := regs[lane]
				if (off-loOff <= span) == invert {
					continue
				}
				matched++
				sumOff += off
				if off < minOff {
					minOff = off
				}
				if off > maxOff {
					maxOff = off
				}
			}
		}
		if matched == 0 {
			return FusedResult{}
		}
		return finalizeScalarAgg(matched, int64(matched)*baseVal+int64(sumOff), baseVal+int64(minOff), baseVal+int64(maxOff))
	}
	var sum int64
	minV, maxV := int64(math.MaxInt64), int64(math.MinInt64)
	for base := 0; base < n; base += fusedBatchWidth {
		chunk := min(fusedBatchWidth, n-base)
		pos, acc, accBits = unpack8(packed, bw, mask, pos, acc, accBits, base, chunk, &regs)
		for lane := range chunk {
			v := baseVal + int64(regs[lane])
			if !evalFusedPred(pred, v, true) {
				continue
			}
			matched++
			sum += v
			minV, maxV = min(minV, v), max(maxV, v)
		}
	}
	return finalizeScalarAgg(matched, sum, minV, maxV)
}

func (p *FusedProgram) execFORTopK(col *FusedColInput, n int, sc *FusedVMScratch) FusedResult {
	baseVal, pred, mask := col.Base, p.spec.PredA, bitMask(col.BitWidth)
	loOff, span, invert, empty, all, ok := forPredBounds(baseVal, mask, pred)
	if ok && empty {
		return FusedResult{}
	}
	arithOn, mul, add := p.spec.Arith.Enabled, p.spec.Arith.Mul, p.spec.Arith.Add
	limit, better, heapBuf := p.spec.TopKLimit, p.topKBetterFn, sc.TopKHeap
	var matched uint64
	var regs [fusedBatchWidth]uint64
	packed := col.Packed
	pos, acc, accBits, bw := 0, uint64(0), 0, int(col.BitWidth)
	for base := 0; base < n; base += fusedBatchWidth {
		chunk := min(fusedBatchWidth, n-base)
		if bw == 0 {
			for i := range chunk {
				regs[i] = 0
			}
		} else {
			pos, acc, accBits = unpack8(packed, bw, mask, pos, acc, accBits, base, chunk, &regs)
		}
		for lane := range chunk {
			off := regs[lane]
			var v int64
			if ok {
				if !all && (off-loOff <= span) == invert {
					continue
				}
				v = baseVal + int64(off)
			} else {
				v = baseVal + int64(off)
				if !evalFusedPred(pred, v, true) {
					continue
				}
			}
			if arithOn {
				v = v*mul + add
			}
			matched++
			heapBuf, _ = TopKPush(heapBuf, limit, FusedTopKRow{RowID: uint32(base + lane), Valid: true, Value: v}, better)
		}
	}
	sc.TopKHeap = heapBuf
	sc.TopKOut = TopKDrainInto(sc.TopKOut, heapBuf, better)
	return FusedResult{Matched: matched, TopK: sc.TopKOut}
}

func (p *FusedProgram) execFORAndDictGroupAgg(batch *FusedBatch, agg *DirectCodeAgg) (FusedResult, error) {
	colA, colB := &batch.Cols[p.spec.PredA.Col], &batch.Cols[p.spec.PredB.Col]
	dict, dl := colB.Dict, uint64(len(colB.Dict))
	var dictMask uint64
	for id, dv := range dict {
		if evalFusedPred(p.spec.PredB, dv, true) {
			dictMask |= 1 << uint(id)
		}
	}
	maskA, maskB := bitMask(colA.BitWidth), bitMask(colB.BitWidth)
	fullDict := maskB < dl
	loOff, span, invert, empty, all, ok := forPredBounds(colA.Base, maskA, p.spec.PredA)
	if ok && empty {
		return FusedResult{}, nil
	}
	baseVal := colA.Base
	arithOn, mul, add := p.spec.Arith.Enabled, p.spec.Arith.Mul, p.spec.Arith.Add
	groups := batch.GroupCodes
	packedA, packedB := colA.Packed, colB.Packed
	var matched uint64
	var regA, regB [fusedBatchWidth]uint64
	posA, accA, bitsA, bwA := 0, uint64(0), 0, int(colA.BitWidth)
	posB, accB, bitsB, bwB := 0, uint64(0), 0, int(colB.BitWidth)
	for base := 0; base < batch.Rows; base += fusedBatchWidth {
		chunk := min(fusedBatchWidth, batch.Rows-base)
		if bwA == 0 {
			for i := range chunk {
				regA[i] = 0
			}
		} else {
			posA, accA, bitsA = unpack8(packedA, bwA, maskA, posA, accA, bitsA, base, chunk, &regA)
		}
		posB, accB, bitsB = unpack8(packedB, bwB, maskB, posB, accB, bitsB, base, chunk, &regB)
		for lane := range chunk {
			code := regB[lane]
			if !fullDict && code >= dl {
				return FusedResult{}, fmt.Errorf("%w: packed dict code %d out of range [0,%d)", errFusedInvalidBatch, code, dl)
			}
			if dictMask&(uint64(1)<<code) == 0 {
				continue
			}
			off := regA[lane]
			var v int64
			if ok {
				if !all && (off-loOff <= span) == invert {
					continue
				}
				v = baseVal + int64(off)
			} else {
				v = baseVal + int64(off)
				if !evalFusedPred(p.spec.PredA, v, true) {
					continue
				}
			}
			if arithOn {
				v = v*mul + add
			}
			matched++
			agg.AddRow(groups[base+lane], false, v, false)
		}
	}
	return FusedResult{Matched: matched}, nil
}

func finalizeScalarAgg(matched uint64, sum, minV, maxV int64) FusedResult {
	out := FusedResult{Matched: matched, Scalar: FusedScalarAgg{CountAll: matched, CountVal: matched, Sum: sum, HasVal: matched > 0}}
	if matched > 0 {
		out.Scalar.Min, out.Scalar.Max = minV, maxV
	}
	return out
}

func forPredBounds(baseVal int64, maxOff uint64, pred FusedPred) (loOff, span uint64, invert, empty, all, ok bool) {
	hiVal := baseVal + int64(maxOff)
	if maxOff > uint64(math.MaxInt64) || hiVal < baseVal {
		return 0, 0, false, false, false, false
	}
	lo, hi := pred.Lo, pred.Hi
	switch pred.Op {
	case FusedPredTrue:
		return 0, maxOff, false, false, true, true
	case FusedPredEq:
		if lo < baseVal || lo > hiVal {
			return 0, 0, false, true, false, true
		}
		return uint64(lo - baseVal), 0, false, false, false, true
	case FusedPredNe:
		if lo < baseVal || lo > hiVal {
			return 0, maxOff, false, false, true, true
		}
		return uint64(lo - baseVal), 0, true, false, false, true
	case FusedPredLt:
		if lo <= baseVal {
			return 0, 0, false, true, false, true
		} else if lo > hiVal {
			return 0, maxOff, false, false, true, true
		}
		return 0, uint64(lo-baseVal) - 1, false, false, false, true
	case FusedPredLe:
		if lo < baseVal {
			return 0, 0, false, true, false, true
		} else if lo >= hiVal {
			return 0, maxOff, false, false, true, true
		}
		return 0, uint64(lo - baseVal), false, false, false, true
	case FusedPredGt:
		if lo >= hiVal {
			return 0, 0, false, true, false, true
		} else if lo < baseVal {
			return 0, maxOff, false, false, true, true
		}
		return uint64(lo-baseVal) + 1, maxOff - uint64(lo-baseVal) - 1, false, false, false, true
	case FusedPredGe:
		if lo > hiVal {
			return 0, 0, false, true, false, true
		} else if lo <= baseVal {
			return 0, maxOff, false, false, true, true
		}
		return uint64(lo - baseVal), maxOff - uint64(lo-baseVal), false, false, false, true
	case FusedPredBetween:
		if hi < lo || hi < baseVal || lo > hiVal {
			return 0, 0, false, true, false, true
		}
		l, h := max(lo, baseVal), min(hi, hiVal)
		return uint64(l - baseVal), uint64(h - l), false, false, false, true
	default:
		return 0, 0, false, true, false, true
	}
}

func evalFusedPred(pred FusedPred, val int64, valid bool) bool {
	if pred.Op == FusedPredTrue {
		return true
	}
	if !valid {
		return false
	}
	switch pred.Op {
	case FusedPredEq:
		return val == pred.Lo
	case FusedPredNe:
		return val != pred.Lo
	case FusedPredLt:
		return val < pred.Lo
	case FusedPredLe:
		return val <= pred.Lo
	case FusedPredGt:
		return val > pred.Lo
	case FusedPredGe:
		return val >= pred.Lo
	case FusedPredBetween:
		return val >= pred.Lo && val <= pred.Hi
	default:
		return false
	}
}

func (p *FusedProgram) validateBatch(batch *FusedBatch) error {
	if batch.Rows < 0 || len(batch.Cols) < p.spec.NumCols {
		return errFusedInvalidBatch
	}
	if p.spec.Sink == FusedSinkTopK && uint64(batch.Rows) > math.MaxUint32 {
		return fmt.Errorf("%w: TopK batch rows %d exceeds uint32 RowID range", errFusedInvalidBatch, batch.Rows)
	}
	if p.spec.Sink == FusedSinkDirectCodeAgg {
		if len(batch.GroupCodes) < batch.Rows || (batch.GroupValid != nil && len(batch.GroupValid) < (batch.Rows+63)>>6) {
			return fmt.Errorf("%w: group column too short", errFusedInvalidBatch)
		}
	}
	needWords := (batch.Rows + 63) >> 6
	for idx := range p.spec.NumCols {
		if p.usedColsMask&(uint64(1)<<uint(idx)) == 0 {
			continue
		}
		c := &batch.Cols[idx]
		if c.Rows < batch.Rows || (c.Valid != nil && len(c.Valid) < needWords) {
			return fmt.Errorf("%w: col %d rows/valid too short", errFusedInvalidBatch, idx)
		}
		switch c.Enc {
		case FusedEncDense:
			if len(c.Dense) < batch.Rows {
				return fmt.Errorf("%w: col %d dense short", errFusedInvalidBatch, idx)
			}
		case FusedEncFOR:
			if c.BitWidth > 64 || uint64(len(c.Packed)) < (uint64(batch.Rows)*uint64(c.BitWidth)+7)>>3 {
				return fmt.Errorf("%w: col %d FOR invalid/truncated", errFusedInvalidBatch, idx)
			}
		case FusedEncDict:
			if (len(c.Dict) == 0 && batch.Rows > 0) || c.BitWidth > 64 {
				return fmt.Errorf("%w: col %d dict invalid", errFusedInvalidBatch, idx)
			}
			if c.BitWidth == 0 {
				if len(c.Codes) < batch.Rows {
					return fmt.Errorf("%w: col %d dict codes short", errFusedInvalidBatch, idx)
				}
			} else if uint64(len(c.Packed)) < (uint64(batch.Rows)*uint64(c.BitWidth)+7)>>3 {
				return fmt.Errorf("%w: col %d dict packed truncated", errFusedInvalidBatch, idx)
			}
		default:
			return fmt.Errorf("%w: col %d unknown encoding %d", errFusedInvalidBatch, idx, c.Enc)
		}
	}
	return nil
}
