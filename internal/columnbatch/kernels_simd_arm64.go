//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package columnbatch

import (
	"math"
	"simd/archsimd"
)

var (
	neonBitWeights64_01 = [2]uint64{1, 2}
	neonBitWeights64_23 = [2]uint64{4, 8}
	neonBitWeights64_45 = [2]uint64{16, 32}
	neonBitWeights64_67 = [2]uint64{64, 128}
	neonBitWeights32_03 = [4]uint32{1, 2, 4, 8}
	neonBitWeights32_47 = [4]uint32{16, 32, 64, 128}
	neonSeq07           = [8]uint16{0, 1, 2, 3, 4, 5, 6, 7}
)

func emitMask8U16Branchless(dst []uint16, pos int, baseVec archsimd.Uint16x8, mask uint8) int {
	archsimd.LoadUint16x8Array(&compressOffsets8[mask]).Add(baseVec).StoreArray((*[8]uint16)(dst[pos : pos+8]))
	return pos + int(compressCount8[mask])
}

type neonI64Cmp interface {
	cmp(a, b archsimd.Int64x2) archsimd.Mask64x2
	match(a, b int64) bool
	sparse() bool
}

type (
	neonI64EQ struct{}
	neonI64NE struct{}
	neonI64LT struct{}
	neonI64LE struct{}
	neonI64GT struct{}
	neonI64GE struct{}
)

func (neonI64EQ) cmp(a, b archsimd.Int64x2) archsimd.Mask64x2 { return a.Equal(b) }
func (neonI64EQ) match(a, b int64) bool                       { return a == b }
func (neonI64EQ) sparse() bool                                { return true }
func (neonI64NE) cmp(a, b archsimd.Int64x2) archsimd.Mask64x2 { return a.NotEqual(b) }
func (neonI64NE) match(a, b int64) bool                       { return a != b }
func (neonI64NE) sparse() bool                                { return false }
func (neonI64LT) cmp(a, b archsimd.Int64x2) archsimd.Mask64x2 { return a.Less(b) }
func (neonI64LT) match(a, b int64) bool                       { return a < b }
func (neonI64LT) sparse() bool                                { return false }
func (neonI64LE) cmp(a, b archsimd.Int64x2) archsimd.Mask64x2 { return a.LessEqual(b) }
func (neonI64LE) match(a, b int64) bool                       { return a <= b }
func (neonI64LE) sparse() bool                                { return false }
func (neonI64GT) cmp(a, b archsimd.Int64x2) archsimd.Mask64x2 { return a.Greater(b) }
func (neonI64GT) match(a, b int64) bool                       { return a > b }
func (neonI64GT) sparse() bool                                { return false }
func (neonI64GE) cmp(a, b archsimd.Int64x2) archsimd.Mask64x2 { return a.GreaterEqual(b) }
func (neonI64GE) match(a, b int64) bool                       { return a >= b }
func (neonI64GE) sparse() bool                                { return false }

func filterInt64DenseNEON[C neonI64Cmp](vals []int64, target int64, hasNulls bool, nulls []uint64, selOut []uint16) []uint16 {
	var c C
	n := len(vals)
	if n == 0 {
		return selOut[:0]
	}
	dst := growScratch(selOut, n)
	pos := 0
	tgt := archsimd.BroadcastInt64x2(target)
	w01 := archsimd.LoadUint64x2Array(&neonBitWeights64_01)
	w23 := archsimd.LoadUint64x2Array(&neonBitWeights64_23)
	w45 := archsimd.LoadUint64x2Array(&neonBitWeights64_45)
	w67 := archsimd.LoadUint64x2Array(&neonBitWeights64_67)
	baseVec := archsimd.BroadcastUint16x8(0)
	eightVec := archsimd.BroadcastUint16x8(8)
	emit := func(m uint8) {
		if c.sparse() {
			if m != 0 {
				pos = emitMask8U16Branchless(dst, pos, baseVec, m)
			}
		} else {
			pos = emitMask8U16Branchless(dst, pos, baseVec, m)
		}
		baseVec = baseVec.Add(eightVec)
	}
	cmp8 := func(w *[8]int64) archsimd.Uint64x2 {
		return c.cmp(archsimd.LoadInt64x2Array((*[2]int64)(w[0:2])), tgt).ToInt64x2().ToBits().And(w01).
			Or(c.cmp(archsimd.LoadInt64x2Array((*[2]int64)(w[2:4])), tgt).ToInt64x2().ToBits().And(w23)).
			Or(c.cmp(archsimd.LoadInt64x2Array((*[2]int64)(w[4:6])), tgt).ToInt64x2().ToBits().And(w45).
				Or(c.cmp(archsimd.LoadInt64x2Array((*[2]int64)(w[6:8])), tgt).ToInt64x2().ToBits().And(w67)))
	}
	i := 0
	if !hasNulls {
		for ; i+16 <= n; i += 16 {
			w := (*[16]int64)(vals[i : i+16])
			pair := cmp8((*[8]int64)(w[0:8])).ConcatAddPairs(cmp8((*[8]int64)(w[8:16])))
			emit(uint8(pair.GetElem(0)))
			emit(uint8(pair.GetElem(1)))
		}
	}
	for ; i+8 <= n; i += 8 {
		all := cmp8((*[8]int64)(vals[i : i+8]))
		mask := uint8(all.ConcatAddPairs(all).GetElem(0))
		if hasNulls {
			mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
		}
		emit(mask)
	}
	for ; i < n; i++ {
		if (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) && c.match(vals[i], target) {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
}

func (col *Column) filterInt64Dense(op CompareOp, target int64, selOut []uint16) []uint16 {
	vals := col.I64[:col.Rows]
	switch op {
	case OpEQ:
		return filterInt64DenseNEON[neonI64EQ](vals, target, col.hasNulls, col.Nulls, selOut)
	case OpNE:
		return filterInt64DenseNEON[neonI64NE](vals, target, col.hasNulls, col.Nulls, selOut)
	case OpLT:
		return filterInt64DenseNEON[neonI64LT](vals, target, col.hasNulls, col.Nulls, selOut)
	case OpLE:
		return filterInt64DenseNEON[neonI64LE](vals, target, col.hasNulls, col.Nulls, selOut)
	case OpGT:
		return filterInt64DenseNEON[neonI64GT](vals, target, col.hasNulls, col.Nulls, selOut)
	case OpGE:
		return filterInt64DenseNEON[neonI64GE](vals, target, col.hasNulls, col.Nulls, selOut)
	default:
		return selOut[:0]
	}
}

type neonF64Cmp interface {
	cmp(a, b archsimd.Float64x2) archsimd.Mask64x2
	match(a, b float64) bool
	sparse() bool
}

type (
	neonF64EQ struct{}
	neonF64NE struct{}
	neonF64LT struct{}
	neonF64LE struct{}
	neonF64GT struct{}
	neonF64GE struct{}
)

func (neonF64EQ) cmp(a, b archsimd.Float64x2) archsimd.Mask64x2 { return a.Equal(b) }
func (neonF64EQ) match(a, b float64) bool                       { return a == b }
func (neonF64EQ) sparse() bool                                  { return true }
func (neonF64NE) cmp(a, b archsimd.Float64x2) archsimd.Mask64x2 { return a.NotEqual(b) }
func (neonF64NE) match(a, b float64) bool                       { return a != b }
func (neonF64NE) sparse() bool                                  { return false }
func (neonF64LT) cmp(a, b archsimd.Float64x2) archsimd.Mask64x2 { return a.Less(b) }
func (neonF64LT) match(a, b float64) bool                       { return a < b }
func (neonF64LT) sparse() bool                                  { return false }
func (neonF64LE) cmp(a, b archsimd.Float64x2) archsimd.Mask64x2 { return a.LessEqual(b) }
func (neonF64LE) match(a, b float64) bool                       { return a <= b }
func (neonF64LE) sparse() bool                                  { return false }
func (neonF64GT) cmp(a, b archsimd.Float64x2) archsimd.Mask64x2 { return a.Greater(b) }
func (neonF64GT) match(a, b float64) bool                       { return a > b }
func (neonF64GT) sparse() bool                                  { return false }
func (neonF64GE) cmp(a, b archsimd.Float64x2) archsimd.Mask64x2 { return a.GreaterEqual(b) }
func (neonF64GE) match(a, b float64) bool                       { return a >= b }
func (neonF64GE) sparse() bool                                  { return false }

func filterFloat64DenseNEON[C neonF64Cmp](vals []float64, target float64, hasNulls bool, nulls []uint64, selOut []uint16) []uint16 {
	var c C
	n := len(vals)
	dst := growScratch(selOut, n)
	pos := 0
	tgt := archsimd.BroadcastFloat64x2(target)
	w01 := archsimd.LoadUint64x2Array(&neonBitWeights64_01)
	w23 := archsimd.LoadUint64x2Array(&neonBitWeights64_23)
	w45 := archsimd.LoadUint64x2Array(&neonBitWeights64_45)
	w67 := archsimd.LoadUint64x2Array(&neonBitWeights64_67)
	baseVec := archsimd.BroadcastUint16x8(0)
	eightVec := archsimd.BroadcastUint16x8(8)
	i := 0
	for ; i+8 <= n; i += 8 {
		w := (*[8]float64)(vals[i : i+8])
		all := c.cmp(archsimd.LoadFloat64x2Array((*[2]float64)(w[0:2])), tgt).ToInt64x2().ToBits().And(w01).
			Or(c.cmp(archsimd.LoadFloat64x2Array((*[2]float64)(w[2:4])), tgt).ToInt64x2().ToBits().And(w23)).
			Or(c.cmp(archsimd.LoadFloat64x2Array((*[2]float64)(w[4:6])), tgt).ToInt64x2().ToBits().And(w45).
				Or(c.cmp(archsimd.LoadFloat64x2Array((*[2]float64)(w[6:8])), tgt).ToInt64x2().ToBits().And(w67)))
		mask := uint8(all.ConcatAddPairs(all).GetElem(0))
		if hasNulls {
			mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
		}
		if !c.sparse() || mask != 0 {
			pos = emitMask8U16Branchless(dst, pos, baseVec, mask)
		}
		baseVec = baseVec.Add(eightVec)
	}
	for ; i < n; i++ {
		if (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) && c.match(vals[i], target) {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
}

func (col *Column) filterFloat64Dense(op CompareOp, target float64, selOut []uint16) []uint16 {
	vals := col.F64[:col.Rows]
	if len(vals) == 0 {
		return selOut[:0]
	}
	// Delegate NaN targets to scalar to guarantee exact IEEE 754 NaN semantics.
	if math.IsNaN(target) {
		return col.filterFloat64DenseScalar(op, target, selOut)
	}
	switch op {
	case OpEQ:
		return filterFloat64DenseNEON[neonF64EQ](vals, target, col.hasNulls, col.Nulls, selOut)
	case OpNE:
		return filterFloat64DenseNEON[neonF64NE](vals, target, col.hasNulls, col.Nulls, selOut)
	case OpLT:
		return filterFloat64DenseNEON[neonF64LT](vals, target, col.hasNulls, col.Nulls, selOut)
	case OpLE:
		return filterFloat64DenseNEON[neonF64LE](vals, target, col.hasNulls, col.Nulls, selOut)
	case OpGT:
		return filterFloat64DenseNEON[neonF64GT](vals, target, col.hasNulls, col.Nulls, selOut)
	case OpGE:
		return filterFloat64DenseNEON[neonF64GE](vals, target, col.hasNulls, col.Nulls, selOut)
	default:
		return selOut[:0]
	}
}

func fillSeqUint16(n int, selOut []uint16) []uint16 {
	dst := growScratch(selOut, n)
	v := archsimd.LoadUint16x8Array(&neonSeq07)
	step := archsimd.BroadcastUint16x8(8)
	i := 0
	for ; i+8 <= n; i += 8 {
		v.StoreArray((*[8]uint16)(dst[i : i+8]))
		v = v.Add(step)
	}
	for ; i < n; i++ {
		dst[i] = uint16(i)
	}
	return dst
}

func filterBitsetDense(words []uint64, rows int, invertBits bool, selOut []uint16) []uint16 {
	if rows == 0 {
		return selOut[:0]
	}
	dst := growScratch(selOut, rows)
	pos := 0
	fullWords := rows >> 6
	seq07 := archsimd.LoadUint16x8Array(&neonSeq07)
	eightVec := archsimd.BroadcastUint16x8(8)
	for w := range fullWords {
		word := words[w]
		if invertBits {
			word = ^word
		}
		if word == 0 {
			continue
		}
		baseVec := archsimd.BroadcastUint16x8(uint16(w << 6))
		if word == ^uint64(0) {
			v := seq07.Add(baseVec)
			for range 8 {
				v.StoreArray((*[8]uint16)(dst[pos : pos+8]))
				v = v.Add(eightVec)
				pos += 8
			}
			continue
		}
		for b := range 8 {
			m := uint8(word >> uint(b*8))
			if m != 0 {
				archsimd.LoadUint16x8Array(&compressOffsets8[m]).Add(baseVec).StoreArray((*[8]uint16)(dst[pos : pos+8]))
				pos += int(compressCount8[m])
			}
			baseVec = baseVec.Add(eightVec)
		}
	}
	pos = emitBitsetTailU16(dst, pos, words, fullWords, rows, invertBits)
	return dst[:pos]
}

type neonDictPred interface {
	vec(v archsimd.Uint32x4) archsimd.Mask32x4
	scalar(c uint32) bool
}

type neonDictSingle struct {
	tgt archsimd.Uint32x4
	c   uint32
}

func (p neonDictSingle) vec(v archsimd.Uint32x4) archsimd.Mask32x4 { return v.Equal(p.tgt) }
func (p neonDictSingle) scalar(c uint32) bool                      { return c == p.c }

type neonDictDual struct {
	t0, t1 archsimd.Uint32x4
	c0, c1 uint32
}

func (p neonDictDual) vec(v archsimd.Uint32x4) archsimd.Mask32x4 {
	return v.Equal(p.t0).Or(v.Equal(p.t1))
}
func (p neonDictDual) scalar(c uint32) bool { return c == p.c0 || c == p.c1 }

type neonDictRange struct {
	loVec, spanVec archsimd.Uint32x4
	lo, span       uint32
}

func (p neonDictRange) vec(v archsimd.Uint32x4) archsimd.Mask32x4 {
	return v.Sub(p.loVec).LessEqual(p.spanVec)
}
func (p neonDictRange) scalar(c uint32) bool { return c-p.lo <= p.span }

type neonDictIn4 struct {
	t0, t1, t2, t3 archsimd.Uint32x4
	c0, c1, c2, c3 uint32
}

func (p neonDictIn4) vec(v archsimd.Uint32x4) archsimd.Mask32x4 {
	return v.Equal(p.t0).Or(v.Equal(p.t1)).Or(v.Equal(p.t2).Or(v.Equal(p.t3)))
}
func (p neonDictIn4) scalar(c uint32) bool { return c == p.c0 || c == p.c1 || c == p.c2 || c == p.c3 }

func filterDictCodesNEON[P neonDictPred](col *Column, p P, tail8 bool, selOut []uint16) []uint16 {
	codes := col.DictCodes[:col.Rows]
	n := len(codes)
	if n == 0 {
		return selOut[:0]
	}
	dst := growScratch(selOut, n)
	pos := 0
	w0 := archsimd.LoadUint32x4Array(&neonBitWeights32_03)
	w1 := archsimd.LoadUint32x4Array(&neonBitWeights32_47)
	baseVec := archsimd.BroadcastUint16x8(0)
	eightVec := archsimd.BroadcastUint16x8(8)
	hasNulls := col.hasNulls
	nulls := col.Nulls
	i := 0
	for ; i+16 <= n; i += 16 {
		cw := (*[16]uint32)(codes[i : i+16])
		m01 := p.vec(archsimd.LoadUint32x4Array((*[4]uint32)(cw[0:4]))).ToInt32x4().ToBits().And(w0).
			Or(p.vec(archsimd.LoadUint32x4Array((*[4]uint32)(cw[4:8]))).ToInt32x4().ToBits().And(w1))
		m23 := p.vec(archsimd.LoadUint32x4Array((*[4]uint32)(cw[8:12]))).ToInt32x4().ToBits().And(w0).
			Or(p.vec(archsimd.LoadUint32x4Array((*[4]uint32)(cw[12:16]))).ToInt32x4().ToBits().And(w1))
		pr := m01.ConcatAddPairs(m23)
		pr = pr.ConcatAddPairs(pr)
		mask0 := uint8(pr.GetElem(0))
		mask1 := uint8(pr.GetElem(1))
		if hasNulls {
			nw := uint16(nulls[i>>6] >> (uint(i) & 63))
			mask0 &^= uint8(nw)
			mask1 &^= uint8(nw >> 8)
		}
		pos = emitMask8U16Branchless(dst, pos, baseVec, mask0)
		baseVec = baseVec.Add(eightVec)
		pos = emitMask8U16Branchless(dst, pos, baseVec, mask1)
		baseVec = baseVec.Add(eightVec)
	}
	if tail8 {
		for ; i+8 <= n; i += 8 {
			cw := (*[8]uint32)(codes[i : i+8])
			m0 := p.vec(archsimd.LoadUint32x4Array((*[4]uint32)(cw[0:4]))).ToInt32x4().ToBits().And(w0)
			m1 := p.vec(archsimd.LoadUint32x4Array((*[4]uint32)(cw[4:8]))).ToInt32x4().ToBits().And(w1)
			pr := m0.Or(m1)
			pr = pr.ConcatAddPairs(pr)
			mask := uint8(pr.ConcatAddPairs(pr).GetElem(0))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			pos = emitMask8U16Branchless(dst, pos, baseVec, mask)
			baseVec = baseVec.Add(eightVec)
		}
	}
	for ; i < n; i++ {
		if p.scalar(codes[i]) && (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
}

func (col *Column) filterDictCodeSingleDense(code uint32, selOut []uint16) []uint16 {
	return filterDictCodesNEON(col, neonDictSingle{archsimd.BroadcastUint32x4(code), code}, true, selOut)
}

func (col *Column) filterDictCodeDualDense(c0, c1 uint32, selOut []uint16) []uint16 {
	return filterDictCodesNEON(col, neonDictDual{archsimd.BroadcastUint32x4(c0), archsimd.BroadcastUint32x4(c1), c0, c1}, true, selOut)
}

func (col *Column) filterDictCodeRangeDense(lo, hi uint32, selOut []uint16) []uint16 {
	span := hi - lo
	return filterDictCodesNEON(col, neonDictRange{archsimd.BroadcastUint32x4(lo), archsimd.BroadcastUint32x4(span), lo, span}, false, selOut)
}

func (col *Column) filterDictCodeIn4Dense(c0, c1, c2, c3 uint32, selOut []uint16) []uint16 {
	return filterDictCodesNEON(col, neonDictIn4{
		archsimd.BroadcastUint32x4(c0), archsimd.BroadcastUint32x4(c1),
		archsimd.BroadcastUint32x4(c2), archsimd.BroadcastUint32x4(c3),
		c0, c1, c2, c3,
	}, false, selOut)
}
