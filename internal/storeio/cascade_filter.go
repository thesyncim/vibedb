package storeio

import (
	"encoding/binary"
	"math"
)

// --- Compressed-Domain Predicate Filtering (0 B/op, 0 allocs/op warm) ---

func evalOrderedPred[T ~int64 | ~float64](v T, op CascadePredOp, lo, hi T, inSet []T) bool {
	switch op {
	case CascadeOpEq:
		return v == lo
	case CascadeOpNe:
		return v != lo
	case CascadeOpLt:
		return v < lo
	case CascadeOpLe:
		return v <= lo
	case CascadeOpGt:
		return v > lo
	case CascadeOpGe:
		return v >= lo
	case CascadeOpBetween:
		return v >= lo && v <= hi
	case CascadeOpIn:
		for _, x := range inSet {
			if v == x {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func (v *CascadeView) remapNonNulls(dst []uint32, start int, sc *SotaCascadeScratch) []uint32 {
	if !v.hasNulls || len(dst) == start {
		return dst
	}
	if cap(sc.nonNullMap) < v.nonNullRows {
		sc.nonNullMap = make([]uint32, 0, v.nonNullRows)
	}
	nnMap := sc.nonNullMap[:0]
	for i := range v.rows {
		if v.nullBitmap[i>>3]&(1<<(uint(i)&7)) != 0 {
			nnMap = append(nnMap, uint32(i))
		}
	}
	sc.nonNullMap = nnMap
	for i := start; i < len(dst); i++ {
		dst[i] = nnMap[dst[i]]
	}
	return dst
}

// FilterInt64Into evaluates an int64 predicate directly on compressed CSC1
// codes, appending matching original row indices to dst at 0 B/op warm.
func (v *CascadeView) FilterInt64Into(dst []uint32, op CascadePredOp, lo, hi int64, inSet []int64, sc *SotaCascadeScratch) ([]uint32, error) {
	if v == nil || v.colType != CascadeTypeInt64 {
		return nil, ErrSotaCascadeCorrupt
	}
	if sc == nil {
		sc = &SotaCascadeScratch{}
	}
	start := len(dst)
	dst, err := filterIntNodeInto(dst, v.rootNode, v.nonNullRows, op, lo, hi, inSet, sc)
	if err != nil {
		return nil, err
	}
	return v.remapNonNulls(dst, start, sc), nil
}

func filterIntNodeInto(dst []uint32, node []byte, rows int, op CascadePredOp, lo, hi int64, inSet []int64, sc *SotaCascadeScratch) ([]uint32, error) {
	if rows == 0 {
		return dst, nil
	}
	scheme := CascadeScheme(node[0])
	body := node[1:]
	switch scheme {
	case CascadeConstant:
		val := int64(binary.LittleEndian.Uint64(body))
		if evalOrderedPred(val, op, lo, hi, inSet) {
			for i := range rows {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadeBitPackFOR:
		base := int64(binary.LittleEndian.Uint64(body))
		w := body[8]
		packed := body[9:]
		maxOff := cascadeBitMask(w)
		// Zone-map skip & offset-domain comparison (never adds base per row on eq/lt/le/gt/ge/between).
		switch op {
		case CascadeOpEq:
			off := uint64(lo - base)
			if lo < base || off > maxOff {
				return dst, nil
			}
			bitPos := 0
			i := 0
			if w <= 57 && len(packed) >= 8 {
				safeBytes := len(packed) - 8
				wi := int(w)
				for ; i < rows && (bitPos>>3) <= safeBytes; i++ {
					if ((binary.LittleEndian.Uint64(packed[bitPos>>3:]) >> uint(bitPos&7)) & maxOff) == off {
						dst = append(dst, uint32(i))
					}
					bitPos += wi
				}
			}
			for ; i < rows; i++ {
				if cascadeReadBits(packed, bitPos, w) == off {
					dst = append(dst, uint32(i))
				}
				bitPos += int(w)
			}
			return dst, nil
		case CascadeOpLt:
			if lo <= base {
				return dst, nil
			}
			limit := uint64(lo - base)
			if limit > maxOff {
				for i := range rows {
					dst = append(dst, uint32(i))
				}
				return dst, nil
			}
			bitPos := 0
			i := 0
			if w <= 57 && len(packed) >= 8 {
				safeBytes := len(packed) - 8
				wi := int(w)
				for ; i < rows && (bitPos>>3) <= safeBytes; i++ {
					if ((binary.LittleEndian.Uint64(packed[bitPos>>3:]) >> uint(bitPos&7)) & maxOff) < limit {
						dst = append(dst, uint32(i))
					}
					bitPos += wi
				}
			}
			for ; i < rows; i++ {
				if cascadeReadBits(packed, bitPos, w) < limit {
					dst = append(dst, uint32(i))
				}
				bitPos += int(w)
			}
			return dst, nil
		case CascadeOpLe:
			if lo < base {
				return dst, nil
			}
			limit := uint64(lo - base)
			if limit >= maxOff {
				for i := range rows {
					dst = append(dst, uint32(i))
				}
				return dst, nil
			}
			bitPos := 0
			i := 0
			if w <= 57 && len(packed) >= 8 {
				safeBytes := len(packed) - 8
				wi := int(w)
				for ; i < rows && (bitPos>>3) <= safeBytes; i++ {
					if ((binary.LittleEndian.Uint64(packed[bitPos>>3:]) >> uint(bitPos&7)) & maxOff) <= limit {
						dst = append(dst, uint32(i))
					}
					bitPos += wi
				}
			}
			for ; i < rows; i++ {
				if cascadeReadBits(packed, bitPos, w) <= limit {
					dst = append(dst, uint32(i))
				}
				bitPos += int(w)
			}
			return dst, nil
		case CascadeOpGt:
			if lo < base {
				for i := range rows {
					dst = append(dst, uint32(i))
				}
				return dst, nil
			}
			off := uint64(lo - base)
			if off >= maxOff {
				return dst, nil
			}
			bitPos := 0
			i := 0
			if w <= 57 && len(packed) >= 8 {
				safeBytes := len(packed) - 8
				wi := int(w)
				for ; i < rows && (bitPos>>3) <= safeBytes; i++ {
					if ((binary.LittleEndian.Uint64(packed[bitPos>>3:]) >> uint(bitPos&7)) & maxOff) > off {
						dst = append(dst, uint32(i))
					}
					bitPos += wi
				}
			}
			for ; i < rows; i++ {
				if cascadeReadBits(packed, bitPos, w) > off {
					dst = append(dst, uint32(i))
				}
				bitPos += int(w)
			}
			return dst, nil
		case CascadeOpGe:
			if lo <= base {
				for i := range rows {
					dst = append(dst, uint32(i))
				}
				return dst, nil
			}
			off := uint64(lo - base)
			if off > maxOff {
				return dst, nil
			}
			bitPos := 0
			i := 0
			if w <= 57 && len(packed) >= 8 {
				safeBytes := len(packed) - 8
				wi := int(w)
				for ; i < rows && (bitPos>>3) <= safeBytes; i++ {
					if ((binary.LittleEndian.Uint64(packed[bitPos>>3:]) >> uint(bitPos&7)) & maxOff) >= off {
						dst = append(dst, uint32(i))
					}
					bitPos += wi
				}
			}
			for ; i < rows; i++ {
				if cascadeReadBits(packed, bitPos, w) >= off {
					dst = append(dst, uint32(i))
				}
				bitPos += int(w)
			}
			return dst, nil
		case CascadeOpBetween:
			if hi < base {
				return dst, nil
			}
			if lo <= base && uint64(hi-base) >= maxOff {
				for i := range rows {
					dst = append(dst, uint32(i))
				}
				return dst, nil
			}
			loOff := uint64(0)
			if lo > base {
				loOff = uint64(lo - base)
				if loOff > maxOff {
					return dst, nil
				}
			}
			hiOff := maxOff
			if uint64(hi-base) < maxOff {
				hiOff = uint64(hi - base)
			}
			span := hiOff - loOff
			bitPos := 0
			i := 0
			if w <= 57 && len(packed) >= 8 {
				safeBytes := len(packed) - 8
				wi := int(w)
				for ; i < rows && (bitPos>>3) <= safeBytes; i++ {
					c := (binary.LittleEndian.Uint64(packed[bitPos>>3:]) >> uint(bitPos&7)) & maxOff
					if c-loOff <= span {
						dst = append(dst, uint32(i))
					}
					bitPos += wi
				}
			}
			for ; i < rows; i++ {
				c := cascadeReadBits(packed, bitPos, w)
				if c-loOff <= span {
					dst = append(dst, uint32(i))
				}
				bitPos += int(w)
			}
			return dst, nil
		}
		bitPos := 0
		for i := range rows {
			val := base + int64(cascadeReadBits(packed, bitPos, w))
			if evalOrderedPred(val, op, lo, hi, inSet) {
				dst = append(dst, uint32(i))
			}
			bitPos += int(w)
		}
		return dst, nil
	case CascadeDeltaFOR:
		cur := int64(binary.LittleEndian.Uint64(body))
		dMin := int64(binary.LittleEndian.Uint64(body[8:]))
		w := body[16]
		packed := body[17:]
		if evalOrderedPred(cur, op, lo, hi, inSet) {
			dst = append(dst, 0)
		}
		bitPos := 0
		for i := 1; i < rows; i++ {
			cur += dMin + int64(cascadeReadBits(packed, bitPos, w))
			bitPos += int(w)
			if evalOrderedPred(cur, op, lo, hi, inSet) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadeUncompressedInt:
		for i := range rows {
			val := int64(binary.LittleEndian.Uint64(body[i*8:]))
			if evalOrderedPred(val, op, lo, hi, inSet) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		vl := cascadeNodeLenFast(body[4:], CascadeTypeInt64, rc)
		rVals, err := decodeCascadeIntNodeInto(sc.runValInt, body[4:4+vl], rc, nil)
		if err != nil {
			return nil, err
		}
		sc.runValInt = rVals
		rLens, err := decodeCascadeIntNodeInto(sc.runLens, body[4+vl:], rc, nil)
		if err != nil {
			return nil, err
		}
		sc.runLens = rLens
		row := uint32(0)
		for r := range rc {
			rl := uint32(rLens[r])
			if evalOrderedPred(rVals[r], op, lo, hi, inSet) {
				for k := range rl {
					dst = append(dst, row+k)
				}
			}
			row += rl
		}
		return dst, nil
	case CascadeDict:
		dc := int(binary.LittleEndian.Uint32(body))
		dl := cascadeNodeLenFast(body[4:], CascadeTypeInt64, dc)
		dict, err := decodeCascadeIntNodeInto(sc.dictInt, body[4:4+dl], dc, nil)
		if err != nil {
			return nil, err
		}
		sc.dictInt = dict
		words := (dc + 63) >> 6
		if cap(sc.dictBits) < words {
			sc.dictBits = make([]uint64, words)
		}
		match := sc.dictBits[:words]
		clear(match)
		anyMatch := false
		for id := range dc {
			if evalOrderedPred(dict[id], op, lo, hi, inSet) {
				match[id>>6] |= 1 << (uint(id) & 63)
				anyMatch = true
			}
		}
		sc.dictBits = match
		if !anyMatch {
			return dst, nil
		}
		codes, err := decodeCascadeIntNodeInto(sc.dictCodes, body[4+dl:], rows, nil)
		if err != nil {
			return nil, err
		}
		sc.dictCodes = codes
		for i := range rows {
			c := uint(codes[i])
			if match[c>>6]&(1<<(c&63)) != 0 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	default:
		return nil, ErrSotaCascadeCorrupt
	}
}

// FilterFloat64Into evaluates a float64 predicate directly on compressed CSC1
// codes, appending matching original row indices to dst at 0 B/op warm.
func (v *CascadeView) FilterFloat64Into(dst []uint32, op CascadePredOp, lo, hi float64, inSet []float64, sc *SotaCascadeScratch) ([]uint32, error) {
	if v == nil || v.colType != CascadeTypeFloat64 {
		return nil, ErrSotaCascadeCorrupt
	}
	if sc == nil {
		sc = &SotaCascadeScratch{}
	}
	start := len(dst)
	dst, err := filterFloatNodeInto(dst, v.rootNode, v.nonNullRows, op, lo, hi, inSet, sc)
	if err != nil {
		return nil, err
	}
	return v.remapNonNulls(dst, start, sc), nil
}

func filterFloatNodeInto(dst []uint32, node []byte, rows int, op CascadePredOp, lo, hi float64, inSet []float64, sc *SotaCascadeScratch) ([]uint32, error) {
	if rows == 0 {
		return dst, nil
	}
	scheme := CascadeScheme(node[0])
	body := node[1:]
	switch scheme {
	case CascadeConstant:
		val := math.Float64frombits(binary.LittleEndian.Uint64(body))
		if evalOrderedPred(val, op, lo, hi, inSet) {
			for i := range rows {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadeALP:
		var av ALPView
		if _, err := OpenALP(body, &av); err != nil {
			return nil, ErrSotaCascadeCorrupt
		}
		switch op {
		case CascadeOpBetween:
			return av.FilterALPFloat64RangeInto(dst, lo, hi, true, true)
		case CascadeOpEq:
			return av.FilterALPFloat64RangeInto(dst, lo, lo, true, true)
		case CascadeOpLt:
			return av.FilterALPFloat64RangeInto(dst, math.Inf(-1), lo, true, false)
		case CascadeOpLe:
			return av.FilterALPFloat64RangeInto(dst, math.Inf(-1), lo, true, true)
		case CascadeOpGt:
			return av.FilterALPFloat64RangeInto(dst, lo, math.Inf(1), false, true)
		case CascadeOpGe:
			return av.FilterALPFloat64RangeInto(dst, lo, math.Inf(1), true, true)
		}
		vals, err := av.DecodeALPFloat64Into(sc.fltScratch[:0], &sc.alp)
		if err != nil {
			return nil, err
		}
		sc.fltScratch = vals
		for i, val := range vals {
			if evalOrderedPred(val, op, lo, hi, inSet) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadePseudoDecimal:
		scale := body[0]
		excN := int(binary.LittleEndian.Uint32(body[1:]))
		ml := cascadeNodeLenFast(body[5:], CascadeTypeInt64, rows)
		mul := cscPow10F[scale]
		excData := body[5+ml:]
		// Fast path: filter directly on integer mantissas for range/eq predicates!
		// Guard against extreme/infinite float bounds before converting to int64.
		if (op == CascadeOpBetween || op == CascadeOpEq || op == CascadeOpLt || op == CascadeOpLe || op == CascadeOpGt || op == CascadeOpGe) &&
			!math.IsNaN(lo) && !math.IsNaN(hi) && excN == 0 &&
			math.Abs(lo*mul) < 9e15 && (op != CascadeOpBetween || math.Abs(hi*mul) < 9e15) {
			loM, hiM := int64(math.MinInt64), int64(math.MaxInt64)
			var iOp CascadePredOp = CascadeOpBetween
			switch op {
			case CascadeOpBetween:
				if lo > hi {
					return dst, nil
				}
				loM = int64(math.Ceil(lo * mul))
				if float64(loM-1)/mul >= lo {
					loM--
				}
				if float64(loM)/mul < lo {
					loM++
				}
				hiM = int64(math.Floor(hi * mul))
				if float64(hiM+1)/mul <= hi {
					hiM++
				}
				if float64(hiM)/mul > hi {
					hiM--
				}
				if loM > hiM {
					return dst, nil
				}
			case CascadeOpEq:
				s := math.Round(lo * mul)
				if math.Float64bits(s/mul) != math.Float64bits(lo) && lo != 0 {
					return dst, nil
				}
				iOp = CascadeOpEq
				loM = int64(s)
			case CascadeOpGe:
				loM = int64(math.Ceil(lo * mul))
				if float64(loM)/mul < lo {
					loM++
				}
				iOp = CascadeOpGe
			case CascadeOpGt:
				loM = int64(math.Floor(lo * mul))
				if float64(loM)/mul <= lo {
					loM++
				}
				iOp = CascadeOpGe
			case CascadeOpLe:
				hiM = int64(math.Floor(lo * mul))
				if float64(hiM)/mul > lo {
					hiM--
				}
				iOp = CascadeOpLe
				loM = hiM
			case CascadeOpLt:
				hiM = int64(math.Ceil(lo * mul))
				if float64(hiM)/mul >= lo {
					hiM--
				}
				iOp = CascadeOpLe
				loM = hiM
			}
			return filterIntNodeInto(dst, body[5:5+ml], rows, iOp, loM, hiM, nil, sc)
		}
		vals, err := decodeCascadeFloatNodeInto(sc.fltScratch, node, rows, sc)
		if err != nil {
			return nil, err
		}
		sc.fltScratch = vals
		_ = excData
		for i, val := range vals {
			if evalOrderedPred(val, op, lo, hi, inSet) {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		vl := cascadeNodeLenFast(body[4:], CascadeTypeFloat64, rc)
		rVals, err := decodeCascadeFloatNodeInto(sc.runValFlt, body[4:4+vl], rc, sc)
		if err != nil {
			return nil, err
		}
		sc.runValFlt = rVals
		rLens, err := decodeCascadeIntNodeInto(sc.runLens, body[4+vl:], rc, sc)
		if err != nil {
			return nil, err
		}
		sc.runLens = rLens
		row := uint32(0)
		for r := range rc {
			rl := uint32(rLens[r])
			if evalOrderedPred(rVals[r], op, lo, hi, inSet) {
				for k := range rl {
					dst = append(dst, row+k)
				}
			}
			row += rl
		}
		return dst, nil
	case CascadeDict:
		dc := int(binary.LittleEndian.Uint32(body))
		dl := cascadeNodeLenFast(body[4:], CascadeTypeFloat64, dc)
		dict, err := decodeCascadeFloatNodeInto(sc.dictFlt, body[4:4+dl], dc, sc)
		if err != nil {
			return nil, err
		}
		sc.dictFlt = dict
		words := (dc + 63) >> 6
		if cap(sc.dictBits) < words {
			sc.dictBits = make([]uint64, words)
		}
		match := sc.dictBits[:words]
		clear(match)
		anyMatch := false
		for id := range dc {
			if evalOrderedPred(dict[id], op, lo, hi, inSet) {
				match[id>>6] |= 1 << (uint(id) & 63)
				anyMatch = true
			}
		}
		sc.dictBits = match
		if !anyMatch {
			return dst, nil
		}
		codes, err := decodeCascadeIntNodeInto(sc.dictCodes, body[4+dl:], rows, sc)
		if err != nil {
			return nil, err
		}
		sc.dictCodes = codes
		for i := range rows {
			c := uint(codes[i])
			if match[c>>6]&(1<<(c&63)) != 0 {
				dst = append(dst, uint32(i))
			}
		}
		return dst, nil
	default:
		return nil, ErrSotaCascadeCorrupt
	}
}
