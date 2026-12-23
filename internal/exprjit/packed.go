package exprjit

import (
	"fmt"
	"math"
)

// PackedCol describes a zero-decompression FOR or dictionary-code column stripe.
// Logical row value is Base + int64(code), where code is uint8 (Width=8) or
// little-endian uint16 (Width=16).
type PackedCol struct {
	Width uint8  // 8 or 16
	Base  int64  // FOR offset (0 for raw dictionary codes)
	Data  []byte // len >= rowCount * int(Width/8)
}

// PackedQuery describes a single-column predicate and sink executed directly
// over compressed uint8/uint16 bytes without unpacking to int64.
type PackedQuery struct {
	Width  uint8    // 8 or 16
	Op     Op       // OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpBetween, OpInBitset64
	C0     int64    // comparison constant or Between low (logical value)
	C1     int64    // Between high (logical value)
	InBase int64    // OpInBitset64 base (logical value)
	InMask uint64   // OpInBitset64 membership mask
	Base   int64    // FOR base matching PackedCol.Base
	Sink   SinkKind // SinkCount, SinkSumI64, SinkFilterIndices
}

// packedArgs is the fixed 64-byte pointer-free ABI passed to packed native code.
type packedArgs struct {
	DataPtr    uintptr // offset 0  (read-only byte slice base)
	RowCount   uint64  // offset 8
	RowBase    uint64  // offset 16
	OutCount   uint64  // offset 24
	OutSum     uint64  // offset 32 (raw sum of matching codes; Base*count added once by caller)
	OutIndices uintptr // offset 40 (optional SinkFilterIndices output)
	Reserved0  uint64  // offset 48
	Reserved1  uint64  // offset 56
}

const (
	offPData       = 0
	offPRowCnt     = 8
	offPRowBase    = 16
	offPOutCnt     = 24
	offPOutSum     = 32
	offPOutIdx     = 40
	packedArgsSize = 64
)

type packedPlanKind uint8

const (
	packedAlwaysFalse packedPlanKind = iota
	packedAlwaysTrue
	packedEq
	packedNe
	packedRange // lo <= code <= hi (covers Lt, Le, Gt, Ge, Between)
	packedInBitset
)

type packedPlan struct {
	width   uint8
	kind    packedPlanKind
	lo, hi  uint16 // reduced raw unsigned code range (for Eq: lo==hi, for Ne: lo==hi)
	inBase  int64  // reduced base in logical space (checked against Base+code)
	inMask  uint64
	forBase int64
	sink    SinkKind
}

func validatePackedQuery(q PackedQuery) error {
	if q.Width != 8 && q.Width != 16 {
		return fmt.Errorf("%w: packed width %d (want 8 or 16)", ErrInvalidIR, q.Width)
	}
	switch q.Op {
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpBetween, OpInBitset64:
	default:
		return fmt.Errorf("%w: unsupported packed op %d", ErrInvalidIR, q.Op)
	}
	switch q.Sink {
	case SinkCount, SinkSumI64, SinkFilterIndices:
	default:
		return fmt.Errorf("%w: unsupported packed sink %d", ErrInvalidIR, q.Sink)
	}
	return nil
}

// buildPackedPlan reduces logical predicates Base + code <op> C onto the exact
// unsigned raw code domain [0..maxCode] without overflow or wraparound bugs.
func buildPackedPlan(q PackedQuery) (packedPlan, error) {
	if err := validatePackedQuery(q); err != nil {
		return packedPlan{}, err
	}
	maxCode := int64(255)
	if q.Width == 16 {
		maxCode = 65535
	}
	pl := packedPlan{
		width:   q.Width,
		forBase: q.Base,
		sink:    q.Sink,
		inBase:  q.InBase,
		inMask:  q.InMask,
	}

	// Safe logical-value interval comparison helper: returns (codeLo, codeHi)
	// of codes c in [0..maxCode] satisfying q.Base + c in [valLo..valHi].
	// Uses 2's-complement-safe arithmetic even when q.Base == MinInt64/MaxInt64.
	subClamp := func(val, base int64) (int64, bool) {
		// Returns val - base if it fits in [0..maxCode], plus sign indicator if outside.
		if base >= 0 && val < base {
			return -1, false
		}
		if base < 0 && val > math.MaxInt64+base {
			// val - base overflows past MaxInt64 > maxCode
			return maxCode + 1, false
		}
		if base > 0 && val < math.MinInt64+base {
			return -1, false
		}
		diff := val - base
		if diff < 0 {
			return -1, false
		}
		if diff > maxCode {
			return maxCode + 1, false
		}
		return diff, true
	}

	clampRange := func(loVal, hiVal int64) (int64, int64, bool) {
		if loVal > hiVal {
			return 0, 0, false
		}
		// Handle wrap-safe lower bound.
		loD, loIn := subClamp(loVal, q.Base)
		hiD, hiIn := subClamp(hiVal, q.Base)
		if !loIn && loVal > q.Base {
			// loVal - Base > maxCode
			return 0, 0, false
		}
		if !hiIn && hiVal < q.Base {
			// hiVal - Base < 0
			return 0, 0, false
		}
		lo := int64(0)
		if loIn {
			lo = loD
		} else if loD > maxCode {
			return 0, 0, false
		}
		hi := maxCode
		if hiIn {
			hi = hiD
		} else if hiD < 0 {
			return 0, 0, false
		}
		if lo > hi {
			return 0, 0, false
		}
		return lo, hi, true
	}

	switch q.Op {
	case OpEq:
		d, ok := subClamp(q.C0, q.Base)
		if !ok {
			pl.kind = packedAlwaysFalse
			return pl, nil
		}
		pl.kind = packedEq
		pl.lo, pl.hi = uint16(d), uint16(d)
	case OpNe:
		d, ok := subClamp(q.C0, q.Base)
		if !ok {
			pl.kind = packedAlwaysTrue
			return pl, nil
		}
		pl.kind = packedNe
		pl.lo, pl.hi = uint16(d), uint16(d)
	case OpLt:
		if q.C0 == math.MinInt64 {
			pl.kind = packedAlwaysFalse
			return pl, nil
		}
		lo, hi, ok := clampRange(math.MinInt64, q.C0-1)
		if !ok {
			pl.kind = packedAlwaysFalse
		} else if lo == 0 && hi == maxCode {
			pl.kind = packedAlwaysTrue
		} else {
			pl.kind = packedRange
			pl.lo, pl.hi = uint16(lo), uint16(hi)
		}
	case OpLe:
		lo, hi, ok := clampRange(math.MinInt64, q.C0)
		if !ok {
			pl.kind = packedAlwaysFalse
		} else if lo == 0 && hi == maxCode {
			pl.kind = packedAlwaysTrue
		} else {
			pl.kind = packedRange
			pl.lo, pl.hi = uint16(lo), uint16(hi)
		}
	case OpGt:
		if q.C0 == math.MaxInt64 {
			pl.kind = packedAlwaysFalse
			return pl, nil
		}
		lo, hi, ok := clampRange(q.C0+1, math.MaxInt64)
		if !ok {
			pl.kind = packedAlwaysFalse
		} else if lo == 0 && hi == maxCode {
			pl.kind = packedAlwaysTrue
		} else {
			pl.kind = packedRange
			pl.lo, pl.hi = uint16(lo), uint16(hi)
		}
	case OpGe:
		lo, hi, ok := clampRange(q.C0, math.MaxInt64)
		if !ok {
			pl.kind = packedAlwaysFalse
		} else if lo == 0 && hi == maxCode {
			pl.kind = packedAlwaysTrue
		} else {
			pl.kind = packedRange
			pl.lo, pl.hi = uint16(lo), uint16(hi)
		}
	case OpBetween:
		lo, hi, ok := clampRange(q.C0, q.C1)
		if !ok {
			pl.kind = packedAlwaysFalse
		} else if lo == 0 && hi == maxCode {
			pl.kind = packedAlwaysTrue
		} else if lo == hi {
			pl.kind = packedEq
			pl.lo, pl.hi = uint16(lo), uint16(hi)
		} else {
			pl.kind = packedRange
			pl.lo, pl.hi = uint16(lo), uint16(hi)
		}
	case OpInBitset64:
		if q.InMask == 0 {
			pl.kind = packedAlwaysFalse
		} else {
			pl.kind = packedInBitset
		}
	}
	return pl, nil
}

// EvalPackedFallback evaluates a PackedQuery directly over compressed uint8/uint16
// bytes in pure safe Go (0 allocs warm). Serves as both the non-JIT fallback
// and the differential oracle for all native SIMD packed backends.
func EvalPackedFallback(q PackedQuery, col PackedCol, rowCount, rowBase int, outIndices []uint32, res *EvalResult) error {
	if res == nil || rowCount < 0 {
		return ErrBounds
	}
	if q.Width != col.Width || q.Base != col.Base {
		return ErrInvalidIR
	}
	pl, err := buildPackedPlan(q)
	if err != nil {
		return err
	}
	stride := int(q.Width >> 3)
	if len(col.Data) < rowCount*stride {
		return ErrBounds
	}
	if q.Sink == SinkFilterIndices && len(outIndices) < rowCount {
		return ErrBounds
	}
	if rowCount == 0 || pl.kind == packedAlwaysFalse {
		return nil
	}
	if pl.kind == packedAlwaysTrue && q.Sink == SinkCount {
		res.Count += uint64(rowCount)
		return nil
	}

	data := col.Data[:rowCount*stride]
	cnt := res.Count
	sumCodes := uint64(0)
	lo, hi := uint32(pl.lo), uint32(pl.hi)
	span := hi - lo
	matchCnt := uint64(0)

	if q.Width == 8 {
		for r := range rowCount {
			code := uint32(data[r])
			ok := false
			switch pl.kind {
			case packedAlwaysTrue:
				ok = true
			case packedEq:
				ok = code == lo
			case packedNe:
				ok = code != lo
			case packedRange:
				ok = (code-lo)&0xFF <= span
			case packedInBitset:
				d := uint64(q.Base+int64(code)) - uint64(q.InBase)
				ok = d < 64 && ((q.InMask>>d)&1) != 0
			}
			if ok {
				if q.Sink == SinkFilterIndices {
					outIndices[cnt] = uint32(rowBase + r)
				}
				cnt++
				matchCnt++
				sumCodes += uint64(code)
			}
		}
	} else {
		for r := range rowCount {
			off := r * 2
			code := uint32(data[off]) | (uint32(data[off+1]) << 8)
			ok := false
			switch pl.kind {
			case packedAlwaysTrue:
				ok = true
			case packedEq:
				ok = code == lo
			case packedNe:
				ok = code != lo
			case packedRange:
				ok = (code-lo)&0xFFFF <= span
			case packedInBitset:
				d := uint64(q.Base+int64(code)) - uint64(q.InBase)
				ok = d < 64 && ((q.InMask>>d)&1) != 0
			}
			if ok {
				if q.Sink == SinkFilterIndices {
					outIndices[cnt] = uint32(rowBase + r)
				}
				cnt++
				matchCnt++
				sumCodes += uint64(code)
			}
		}
	}
	res.Count = cnt
	if q.Sink == SinkSumI64 {
		res.Sum += int64(sumCodes) + int64(matchCnt)*q.Base
	}
	return nil
}

// verifyPackedSelfCheck runs boundary codes (0, 1, 127, 128, 255, 32767, 32768, 65535)
// and unaligned tail lengths (0..33) comparing native execution against EvalPackedFallback.
func verifyPackedSelfCheck(q PackedQuery, run func(col PackedCol, rowCount, rowBase int, outIdx []uint32, res *EvalResult) error) error {
	stride := int(q.Width >> 3)
	maxLen := 273 // exercises chunked uint8 NEON accumulator flush (255+16+1)
	buf := make([]byte, maxLen*stride)
	if q.Width == 8 {
		edges := [...]uint8{0, 1, 2, 126, 127, 128, 129, 254, 255}
		for r := range maxLen {
			if r < len(edges) {
				buf[r] = edges[r]
			} else {
				buf[r] = uint8((r*37 + 13) & 0xFF)
			}
		}
	} else {
		edges := [...]uint16{0, 1, 127, 128, 255, 256, 32767, 32768, 65534, 65535}
		for r := range maxLen {
			var v uint16
			if r < len(edges) {
				v = edges[r]
			} else {
				v = uint16((r*251 + 17) & 0xFFFF)
			}
			buf[r*2] = byte(v)
			buf[r*2+1] = byte(v >> 8)
		}
	}
	col := PackedCol{Width: q.Width, Base: q.Base, Data: buf}
	for _, n := range []int{0, 1, 7, 8, 9, 15, 16, 17, 31, 32, 33, maxLen} {
		outW := make([]uint32, n)
		outG := make([]uint32, n)
		var want, got EvalResult
		if err := EvalPackedFallback(q, col, n, 11, outW, &want); err != nil {
			return err
		}
		if err := run(col, n, 11, outG, &got); err != nil {
			return err
		}
		if got.Count != want.Count || got.Sum != want.Sum {
			return fmt.Errorf("packed selfcheck n=%d width=%d op=%d sink=%d got=(c=%d s=%d) want=(c=%d s=%d)",
				n, q.Width, q.Op, q.Sink, got.Count, got.Sum, want.Count, want.Sum)
		}
		if q.Sink == SinkFilterIndices {
			for i := range int(want.Count) {
				if outG[i] != outW[i] {
					return fmt.Errorf("packed selfcheck n=%d idx[%d] got=%d want=%d", n, i, outG[i], outW[i])
				}
			}
		}
	}
	return nil
}
