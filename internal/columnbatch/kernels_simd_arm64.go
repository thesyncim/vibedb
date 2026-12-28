//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package columnbatch

import (
	"math"
	"math/bits"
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

func (col *Column) filterInt64Dense(op CompareOp, target int64, selOut []uint16) []uint16 {
	vals := col.I64[:col.Rows]
	n := len(vals)
	if n == 0 {
		return selOut[:0]
	}
	var dst []uint16
	if cap(selOut) >= n {
		dst = selOut[:n]
	} else {
		dst = make([]uint16, n)
	}
	pos := 0
	tgt := archsimd.BroadcastInt64x2(target)
	hasNulls := col.hasNulls
	nulls := col.Nulls

	w01 := archsimd.LoadUint64x2Array(&neonBitWeights64_01)
	w23 := archsimd.LoadUint64x2Array(&neonBitWeights64_23)
	w45 := archsimd.LoadUint64x2Array(&neonBitWeights64_45)
	w67 := archsimd.LoadUint64x2Array(&neonBitWeights64_67)
	baseVec := archsimd.BroadcastUint16x8(0)
	eightVec := archsimd.BroadcastUint16x8(8)
	lut := &compressOffsets8
	cnt := &compressCount8

	i := 0
	if !hasNulls {
		switch op {
		case OpEQ:
			for ; i+16 <= n; i += 16 {
				w := (*[16]int64)(vals[i : i+16])
				a0 := archsimd.LoadInt64x2Array((*[2]int64)(w[0:2])).Equal(tgt).ToInt64x2().ToBits().And(w01).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[2:4])).Equal(tgt).ToInt64x2().ToBits().And(w23)).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[4:6])).Equal(tgt).ToInt64x2().ToBits().And(w45).
						Or(archsimd.LoadInt64x2Array((*[2]int64)(w[6:8])).Equal(tgt).ToInt64x2().ToBits().And(w67)))
				a1 := archsimd.LoadInt64x2Array((*[2]int64)(w[8:10])).Equal(tgt).ToInt64x2().ToBits().And(w01).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[10:12])).Equal(tgt).ToInt64x2().ToBits().And(w23)).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[12:14])).Equal(tgt).ToInt64x2().ToBits().And(w45).
						Or(archsimd.LoadInt64x2Array((*[2]int64)(w[14:16])).Equal(tgt).ToInt64x2().ToBits().And(w67)))
				pair := a0.ConcatAddPairs(a1)
				m0 := uint8(pair.GetElem(0))
				m1 := uint8(pair.GetElem(1))
				if m0 != 0 {
					archsimd.LoadUint16x8Array(&lut[m0]).Add(baseVec).StoreArray((*[8]uint16)(dst[pos : pos+8]))
					pos += int(cnt[m0])
				}
				baseVec = baseVec.Add(eightVec)
				if m1 != 0 {
					archsimd.LoadUint16x8Array(&lut[m1]).Add(baseVec).StoreArray((*[8]uint16)(dst[pos : pos+8]))
					pos += int(cnt[m1])
				}
				baseVec = baseVec.Add(eightVec)
			}
		case OpNE:
			for ; i+16 <= n; i += 16 {
				w := (*[16]int64)(vals[i : i+16])
				a0 := archsimd.LoadInt64x2Array((*[2]int64)(w[0:2])).NotEqual(tgt).ToInt64x2().ToBits().And(w01).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[2:4])).NotEqual(tgt).ToInt64x2().ToBits().And(w23)).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[4:6])).NotEqual(tgt).ToInt64x2().ToBits().And(w45).
						Or(archsimd.LoadInt64x2Array((*[2]int64)(w[6:8])).NotEqual(tgt).ToInt64x2().ToBits().And(w67)))
				a1 := archsimd.LoadInt64x2Array((*[2]int64)(w[8:10])).NotEqual(tgt).ToInt64x2().ToBits().And(w01).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[10:12])).NotEqual(tgt).ToInt64x2().ToBits().And(w23)).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[12:14])).NotEqual(tgt).ToInt64x2().ToBits().And(w45).
						Or(archsimd.LoadInt64x2Array((*[2]int64)(w[14:16])).NotEqual(tgt).ToInt64x2().ToBits().And(w67)))
				pair := a0.ConcatAddPairs(a1)
				m0 := uint8(pair.GetElem(0))
				m1 := uint8(pair.GetElem(1))
				pos = emitMask8U16Branchless(dst, pos, baseVec, m0)
				baseVec = baseVec.Add(eightVec)
				pos = emitMask8U16Branchless(dst, pos, baseVec, m1)
				baseVec = baseVec.Add(eightVec)
			}
		case OpLT:
			for ; i+16 <= n; i += 16 {
				w := (*[16]int64)(vals[i : i+16])
				a0 := archsimd.LoadInt64x2Array((*[2]int64)(w[0:2])).Less(tgt).ToInt64x2().ToBits().And(w01).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[2:4])).Less(tgt).ToInt64x2().ToBits().And(w23)).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[4:6])).Less(tgt).ToInt64x2().ToBits().And(w45).
						Or(archsimd.LoadInt64x2Array((*[2]int64)(w[6:8])).Less(tgt).ToInt64x2().ToBits().And(w67)))
				a1 := archsimd.LoadInt64x2Array((*[2]int64)(w[8:10])).Less(tgt).ToInt64x2().ToBits().And(w01).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[10:12])).Less(tgt).ToInt64x2().ToBits().And(w23)).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[12:14])).Less(tgt).ToInt64x2().ToBits().And(w45).
						Or(archsimd.LoadInt64x2Array((*[2]int64)(w[14:16])).Less(tgt).ToInt64x2().ToBits().And(w67)))
				pair := a0.ConcatAddPairs(a1)
				m0 := uint8(pair.GetElem(0))
				m1 := uint8(pair.GetElem(1))
				pos = emitMask8U16Branchless(dst, pos, baseVec, m0)
				baseVec = baseVec.Add(eightVec)
				pos = emitMask8U16Branchless(dst, pos, baseVec, m1)
				baseVec = baseVec.Add(eightVec)
			}
		case OpLE:
			for ; i+16 <= n; i += 16 {
				w := (*[16]int64)(vals[i : i+16])
				a0 := archsimd.LoadInt64x2Array((*[2]int64)(w[0:2])).LessEqual(tgt).ToInt64x2().ToBits().And(w01).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[2:4])).LessEqual(tgt).ToInt64x2().ToBits().And(w23)).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[4:6])).LessEqual(tgt).ToInt64x2().ToBits().And(w45).
						Or(archsimd.LoadInt64x2Array((*[2]int64)(w[6:8])).LessEqual(tgt).ToInt64x2().ToBits().And(w67)))
				a1 := archsimd.LoadInt64x2Array((*[2]int64)(w[8:10])).LessEqual(tgt).ToInt64x2().ToBits().And(w01).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[10:12])).LessEqual(tgt).ToInt64x2().ToBits().And(w23)).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[12:14])).LessEqual(tgt).ToInt64x2().ToBits().And(w45).
						Or(archsimd.LoadInt64x2Array((*[2]int64)(w[14:16])).LessEqual(tgt).ToInt64x2().ToBits().And(w67)))
				pair := a0.ConcatAddPairs(a1)
				m0 := uint8(pair.GetElem(0))
				m1 := uint8(pair.GetElem(1))
				pos = emitMask8U16Branchless(dst, pos, baseVec, m0)
				baseVec = baseVec.Add(eightVec)
				pos = emitMask8U16Branchless(dst, pos, baseVec, m1)
				baseVec = baseVec.Add(eightVec)
			}
		case OpGT:
			for ; i+16 <= n; i += 16 {
				w := (*[16]int64)(vals[i : i+16])
				a0 := archsimd.LoadInt64x2Array((*[2]int64)(w[0:2])).Greater(tgt).ToInt64x2().ToBits().And(w01).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[2:4])).Greater(tgt).ToInt64x2().ToBits().And(w23)).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[4:6])).Greater(tgt).ToInt64x2().ToBits().And(w45).
						Or(archsimd.LoadInt64x2Array((*[2]int64)(w[6:8])).Greater(tgt).ToInt64x2().ToBits().And(w67)))
				a1 := archsimd.LoadInt64x2Array((*[2]int64)(w[8:10])).Greater(tgt).ToInt64x2().ToBits().And(w01).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[10:12])).Greater(tgt).ToInt64x2().ToBits().And(w23)).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[12:14])).Greater(tgt).ToInt64x2().ToBits().And(w45).
						Or(archsimd.LoadInt64x2Array((*[2]int64)(w[14:16])).Greater(tgt).ToInt64x2().ToBits().And(w67)))
				pair := a0.ConcatAddPairs(a1)
				m0 := uint8(pair.GetElem(0))
				m1 := uint8(pair.GetElem(1))
				pos = emitMask8U16Branchless(dst, pos, baseVec, m0)
				baseVec = baseVec.Add(eightVec)
				pos = emitMask8U16Branchless(dst, pos, baseVec, m1)
				baseVec = baseVec.Add(eightVec)
			}
		case OpGE:
			for ; i+16 <= n; i += 16 {
				w := (*[16]int64)(vals[i : i+16])
				a0 := archsimd.LoadInt64x2Array((*[2]int64)(w[0:2])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w01).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[2:4])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w23)).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[4:6])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w45).
						Or(archsimd.LoadInt64x2Array((*[2]int64)(w[6:8])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w67)))
				a1 := archsimd.LoadInt64x2Array((*[2]int64)(w[8:10])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w01).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[10:12])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w23)).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[12:14])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w45).
						Or(archsimd.LoadInt64x2Array((*[2]int64)(w[14:16])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w67)))
				pair := a0.ConcatAddPairs(a1)
				m0 := uint8(pair.GetElem(0))
				m1 := uint8(pair.GetElem(1))
				pos = emitMask8U16Branchless(dst, pos, baseVec, m0)
				baseVec = baseVec.Add(eightVec)
				pos = emitMask8U16Branchless(dst, pos, baseVec, m1)
				baseVec = baseVec.Add(eightVec)
			}
		}
	}

	switch op {
	case OpEQ:
		for ; i+8 <= n; i += 8 {
			w := (*[8]int64)(vals[i : i+8])
			all := archsimd.LoadInt64x2Array((*[2]int64)(w[0:2])).Equal(tgt).ToInt64x2().ToBits().And(w01).
				Or(archsimd.LoadInt64x2Array((*[2]int64)(w[2:4])).Equal(tgt).ToInt64x2().ToBits().And(w23)).
				Or(archsimd.LoadInt64x2Array((*[2]int64)(w[4:6])).Equal(tgt).ToInt64x2().ToBits().And(w45).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[6:8])).Equal(tgt).ToInt64x2().ToBits().And(w67)))
			mask := uint8(all.ConcatAddPairs(all).GetElem(0))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				archsimd.LoadUint16x8Array(&lut[mask]).Add(baseVec).StoreArray((*[8]uint16)(dst[pos : pos+8]))
				pos += int(cnt[mask])
			}
			baseVec = baseVec.Add(eightVec)
		}
	case OpNE:
		for ; i+8 <= n; i += 8 {
			w := (*[8]int64)(vals[i : i+8])
			all := archsimd.LoadInt64x2Array((*[2]int64)(w[0:2])).NotEqual(tgt).ToInt64x2().ToBits().And(w01).
				Or(archsimd.LoadInt64x2Array((*[2]int64)(w[2:4])).NotEqual(tgt).ToInt64x2().ToBits().And(w23)).
				Or(archsimd.LoadInt64x2Array((*[2]int64)(w[4:6])).NotEqual(tgt).ToInt64x2().ToBits().And(w45).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[6:8])).NotEqual(tgt).ToInt64x2().ToBits().And(w67)))
			mask := uint8(all.ConcatAddPairs(all).GetElem(0))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			pos = emitMask8U16Branchless(dst, pos, baseVec, mask)
			baseVec = baseVec.Add(eightVec)
		}
	case OpLT:
		for ; i+8 <= n; i += 8 {
			w := (*[8]int64)(vals[i : i+8])
			all := archsimd.LoadInt64x2Array((*[2]int64)(w[0:2])).Less(tgt).ToInt64x2().ToBits().And(w01).
				Or(archsimd.LoadInt64x2Array((*[2]int64)(w[2:4])).Less(tgt).ToInt64x2().ToBits().And(w23)).
				Or(archsimd.LoadInt64x2Array((*[2]int64)(w[4:6])).Less(tgt).ToInt64x2().ToBits().And(w45).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[6:8])).Less(tgt).ToInt64x2().ToBits().And(w67)))
			mask := uint8(all.ConcatAddPairs(all).GetElem(0))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			pos = emitMask8U16Branchless(dst, pos, baseVec, mask)
			baseVec = baseVec.Add(eightVec)
		}
	case OpLE:
		for ; i+8 <= n; i += 8 {
			w := (*[8]int64)(vals[i : i+8])
			all := archsimd.LoadInt64x2Array((*[2]int64)(w[0:2])).LessEqual(tgt).ToInt64x2().ToBits().And(w01).
				Or(archsimd.LoadInt64x2Array((*[2]int64)(w[2:4])).LessEqual(tgt).ToInt64x2().ToBits().And(w23)).
				Or(archsimd.LoadInt64x2Array((*[2]int64)(w[4:6])).LessEqual(tgt).ToInt64x2().ToBits().And(w45).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[6:8])).LessEqual(tgt).ToInt64x2().ToBits().And(w67)))
			mask := uint8(all.ConcatAddPairs(all).GetElem(0))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			pos = emitMask8U16Branchless(dst, pos, baseVec, mask)
			baseVec = baseVec.Add(eightVec)
		}
	case OpGT:
		for ; i+8 <= n; i += 8 {
			w := (*[8]int64)(vals[i : i+8])
			all := archsimd.LoadInt64x2Array((*[2]int64)(w[0:2])).Greater(tgt).ToInt64x2().ToBits().And(w01).
				Or(archsimd.LoadInt64x2Array((*[2]int64)(w[2:4])).Greater(tgt).ToInt64x2().ToBits().And(w23)).
				Or(archsimd.LoadInt64x2Array((*[2]int64)(w[4:6])).Greater(tgt).ToInt64x2().ToBits().And(w45).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[6:8])).Greater(tgt).ToInt64x2().ToBits().And(w67)))
			mask := uint8(all.ConcatAddPairs(all).GetElem(0))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			pos = emitMask8U16Branchless(dst, pos, baseVec, mask)
			baseVec = baseVec.Add(eightVec)
		}
	case OpGE:
		for ; i+8 <= n; i += 8 {
			w := (*[8]int64)(vals[i : i+8])
			all := archsimd.LoadInt64x2Array((*[2]int64)(w[0:2])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w01).
				Or(archsimd.LoadInt64x2Array((*[2]int64)(w[2:4])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w23)).
				Or(archsimd.LoadInt64x2Array((*[2]int64)(w[4:6])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w45).
					Or(archsimd.LoadInt64x2Array((*[2]int64)(w[6:8])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w67)))
			mask := uint8(all.ConcatAddPairs(all).GetElem(0))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			pos = emitMask8U16Branchless(dst, pos, baseVec, mask)
			baseVec = baseVec.Add(eightVec)
		}
	}

	for ; i < n; i++ {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			continue
		}
		v := vals[i]
		var match bool
		switch op {
		case OpEQ:
			match = v == target
		case OpNE:
			match = v != target
		case OpLT:
			match = v < target
		case OpLE:
			match = v <= target
		case OpGT:
			match = v > target
		case OpGE:
			match = v >= target
		}
		if match {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
}

func (col *Column) filterFloat64Dense(op CompareOp, target float64, selOut []uint16) []uint16 {
	vals := col.F64[:col.Rows]
	n := len(vals)
	if n == 0 {
		return selOut[:0]
	}
	// Delegate NaN targets to scalar to guarantee exact IEEE 754 NaN semantics.
	if math.IsNaN(target) {
		return col.filterFloat64DenseScalar(op, target, selOut)
	}
	var dst []uint16
	if cap(selOut) >= n {
		dst = selOut[:n]
	} else {
		dst = make([]uint16, n)
	}
	pos := 0
	tgt := archsimd.BroadcastFloat64x2(target)
	hasNulls := col.hasNulls
	nulls := col.Nulls

	w01 := archsimd.LoadUint64x2Array(&neonBitWeights64_01)
	w23 := archsimd.LoadUint64x2Array(&neonBitWeights64_23)
	w45 := archsimd.LoadUint64x2Array(&neonBitWeights64_45)
	w67 := archsimd.LoadUint64x2Array(&neonBitWeights64_67)
	baseVec := archsimd.BroadcastUint16x8(0)
	eightVec := archsimd.BroadcastUint16x8(8)
	lut := &compressOffsets8
	cnt := &compressCount8

	i := 0
	switch op {
	case OpEQ:
		for ; i+8 <= n; i += 8 {
			w := (*[8]float64)(vals[i : i+8])
			all := archsimd.LoadFloat64x2Array((*[2]float64)(w[0:2])).Equal(tgt).ToInt64x2().ToBits().And(w01).
				Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[2:4])).Equal(tgt).ToInt64x2().ToBits().And(w23)).
				Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[4:6])).Equal(tgt).ToInt64x2().ToBits().And(w45).
					Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[6:8])).Equal(tgt).ToInt64x2().ToBits().And(w67)))
			mask := uint8(all.ConcatAddPairs(all).GetElem(0))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				archsimd.LoadUint16x8Array(&lut[mask]).Add(baseVec).StoreArray((*[8]uint16)(dst[pos : pos+8]))
				pos += int(cnt[mask])
			}
			baseVec = baseVec.Add(eightVec)
		}
	case OpNE:
		for ; i+8 <= n; i += 8 {
			w := (*[8]float64)(vals[i : i+8])
			all := archsimd.LoadFloat64x2Array((*[2]float64)(w[0:2])).NotEqual(tgt).ToInt64x2().ToBits().And(w01).
				Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[2:4])).NotEqual(tgt).ToInt64x2().ToBits().And(w23)).
				Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[4:6])).NotEqual(tgt).ToInt64x2().ToBits().And(w45).
					Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[6:8])).NotEqual(tgt).ToInt64x2().ToBits().And(w67)))
			mask := uint8(all.ConcatAddPairs(all).GetElem(0))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			pos = emitMask8U16Branchless(dst, pos, baseVec, mask)
			baseVec = baseVec.Add(eightVec)
		}
	case OpLT:
		for ; i+8 <= n; i += 8 {
			w := (*[8]float64)(vals[i : i+8])
			all := archsimd.LoadFloat64x2Array((*[2]float64)(w[0:2])).Less(tgt).ToInt64x2().ToBits().And(w01).
				Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[2:4])).Less(tgt).ToInt64x2().ToBits().And(w23)).
				Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[4:6])).Less(tgt).ToInt64x2().ToBits().And(w45).
					Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[6:8])).Less(tgt).ToInt64x2().ToBits().And(w67)))
			mask := uint8(all.ConcatAddPairs(all).GetElem(0))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			pos = emitMask8U16Branchless(dst, pos, baseVec, mask)
			baseVec = baseVec.Add(eightVec)
		}
	case OpLE:
		for ; i+8 <= n; i += 8 {
			w := (*[8]float64)(vals[i : i+8])
			all := archsimd.LoadFloat64x2Array((*[2]float64)(w[0:2])).LessEqual(tgt).ToInt64x2().ToBits().And(w01).
				Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[2:4])).LessEqual(tgt).ToInt64x2().ToBits().And(w23)).
				Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[4:6])).LessEqual(tgt).ToInt64x2().ToBits().And(w45).
					Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[6:8])).LessEqual(tgt).ToInt64x2().ToBits().And(w67)))
			mask := uint8(all.ConcatAddPairs(all).GetElem(0))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			pos = emitMask8U16Branchless(dst, pos, baseVec, mask)
			baseVec = baseVec.Add(eightVec)
		}
	case OpGT:
		for ; i+8 <= n; i += 8 {
			w := (*[8]float64)(vals[i : i+8])
			all := archsimd.LoadFloat64x2Array((*[2]float64)(w[0:2])).Greater(tgt).ToInt64x2().ToBits().And(w01).
				Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[2:4])).Greater(tgt).ToInt64x2().ToBits().And(w23)).
				Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[4:6])).Greater(tgt).ToInt64x2().ToBits().And(w45).
					Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[6:8])).Greater(tgt).ToInt64x2().ToBits().And(w67)))
			mask := uint8(all.ConcatAddPairs(all).GetElem(0))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			pos = emitMask8U16Branchless(dst, pos, baseVec, mask)
			baseVec = baseVec.Add(eightVec)
		}
	case OpGE:
		for ; i+8 <= n; i += 8 {
			w := (*[8]float64)(vals[i : i+8])
			all := archsimd.LoadFloat64x2Array((*[2]float64)(w[0:2])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w01).
				Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[2:4])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w23)).
				Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[4:6])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w45).
					Or(archsimd.LoadFloat64x2Array((*[2]float64)(w[6:8])).GreaterEqual(tgt).ToInt64x2().ToBits().And(w67)))
			mask := uint8(all.ConcatAddPairs(all).GetElem(0))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			pos = emitMask8U16Branchless(dst, pos, baseVec, mask)
			baseVec = baseVec.Add(eightVec)
		}
	}

	for ; i < n; i++ {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			continue
		}
		v := vals[i]
		var match bool
		switch op {
		case OpEQ:
			match = v == target
		case OpNE:
			match = v != target
		case OpLT:
			match = v < target
		case OpLE:
			match = v <= target
		case OpGT:
			match = v > target
		case OpGE:
			match = v >= target
		}
		if match {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
}

func fillSeqUint16(n int, selOut []uint16) []uint16 {
	var dst []uint16
	if cap(selOut) >= n {
		dst = selOut[:n]
	} else {
		dst = make([]uint16, n)
	}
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
	var dst []uint16
	if cap(selOut) >= rows {
		dst = selOut[:rows]
	} else {
		dst = make([]uint16, rows)
	}
	pos := 0
	fullWords := rows >> 6
	seq07 := archsimd.LoadUint16x8Array(&neonSeq07)
	eightVec := archsimd.BroadcastUint16x8(8)
	for w := 0; w < fullWords; w++ {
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
			for k := 0; k < 8; k++ {
				v.StoreArray((*[8]uint16)(dst[pos : pos+8]))
				v = v.Add(eightVec)
				pos += 8
			}
			continue
		}
		for b := 0; b < 8; b++ {
			m := uint8(word >> uint(b*8))
			if m != 0 {
				archsimd.LoadUint16x8Array(&compressOffsets8[m]).Add(baseVec).StoreArray((*[8]uint16)(dst[pos : pos+8]))
				pos += int(compressCount8[m])
			}
			baseVec = baseVec.Add(eightVec)
		}
	}
	if rem := rows & 63; rem != 0 {
		word := words[fullWords]
		if invertBits {
			word = ^word
		}
		word &= (uint64(1) << uint(rem)) - 1
		base := uint16(fullWords << 6)
		for word != 0 {
			tz := uint16(bits.TrailingZeros64(word))
			dst[pos] = base + tz
			pos++
			word &= word - 1
		}
	}
	return dst[:pos]
}

func (col *Column) filterDictCodeSingleDense(code uint32, selOut []uint16) []uint16 {
	codes := col.DictCodes[:col.Rows]
	n := len(codes)
	if n == 0 {
		return selOut[:0]
	}
	var dst []uint16
	if cap(selOut) >= n {
		dst = selOut[:n]
	} else {
		dst = make([]uint16, n)
	}
	pos := 0
	tgt := archsimd.BroadcastUint32x4(code)
	w0 := archsimd.LoadUint32x4Array(&neonBitWeights32_03)
	w1 := archsimd.LoadUint32x4Array(&neonBitWeights32_47)
	baseVec := archsimd.BroadcastUint16x8(0)
	eightVec := archsimd.BroadcastUint16x8(8)
	hasNulls := col.hasNulls
	nulls := col.Nulls

	i := 0
	for ; i+16 <= n; i += 16 {
		cw := (*[16]uint32)(codes[i : i+16])
		v0 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[0:4]))
		v1 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[4:8]))
		v2 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[8:12]))
		v3 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[12:16]))

		m01 := v0.Equal(tgt).ToInt32x4().ToBits().And(w0).Or(v1.Equal(tgt).ToInt32x4().ToBits().And(w1))
		m23 := v2.Equal(tgt).ToInt32x4().ToBits().And(w0).Or(v3.Equal(tgt).ToInt32x4().ToBits().And(w1))
		p := m01.ConcatAddPairs(m23)
		p = p.ConcatAddPairs(p)
		mask0 := uint8(p.GetElem(0))
		mask1 := uint8(p.GetElem(1))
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
	for ; i+8 <= n; i += 8 {
		cw := (*[8]uint32)(codes[i : i+8])
		v0 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[0:4]))
		v1 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[4:8]))
		m0 := v0.Equal(tgt).ToInt32x4().ToBits().And(w0)
		m1 := v1.Equal(tgt).ToInt32x4().ToBits().And(w1)
		p := m0.Or(m1)
		p = p.ConcatAddPairs(p)
		mask := uint8(p.ConcatAddPairs(p).GetElem(0))
		if hasNulls {
			mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
		}
		pos = emitMask8U16Branchless(dst, pos, baseVec, mask)
		baseVec = baseVec.Add(eightVec)
	}
	for ; i < n; i++ {
		if codes[i] == code && (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
}

func (col *Column) filterDictCodeDualDense(c0, c1 uint32, selOut []uint16) []uint16 {
	codes := col.DictCodes[:col.Rows]
	n := len(codes)
	if n == 0 {
		return selOut[:0]
	}
	var dst []uint16
	if cap(selOut) >= n {
		dst = selOut[:n]
	} else {
		dst = make([]uint16, n)
	}
	pos := 0
	t0 := archsimd.BroadcastUint32x4(c0)
	t1 := archsimd.BroadcastUint32x4(c1)
	w0 := archsimd.LoadUint32x4Array(&neonBitWeights32_03)
	w1 := archsimd.LoadUint32x4Array(&neonBitWeights32_47)
	baseVec := archsimd.BroadcastUint16x8(0)
	eightVec := archsimd.BroadcastUint16x8(8)
	hasNulls := col.hasNulls
	nulls := col.Nulls

	i := 0
	for ; i+16 <= n; i += 16 {
		cw := (*[16]uint32)(codes[i : i+16])
		v0 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[0:4]))
		v1 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[4:8]))
		v2 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[8:12]))
		v3 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[12:16]))

		m01 := v0.Equal(t0).Or(v0.Equal(t1)).ToInt32x4().ToBits().And(w0).
			Or(v1.Equal(t0).Or(v1.Equal(t1)).ToInt32x4().ToBits().And(w1))
		m23 := v2.Equal(t0).Or(v2.Equal(t1)).ToInt32x4().ToBits().And(w0).
			Or(v3.Equal(t0).Or(v3.Equal(t1)).ToInt32x4().ToBits().And(w1))
		p := m01.ConcatAddPairs(m23)
		p = p.ConcatAddPairs(p)
		mask0 := uint8(p.GetElem(0))
		mask1 := uint8(p.GetElem(1))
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
	for ; i+8 <= n; i += 8 {
		cw := (*[8]uint32)(codes[i : i+8])
		v0 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[0:4]))
		v1 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[4:8]))
		m0 := v0.Equal(t0).Or(v0.Equal(t1)).ToInt32x4().ToBits().And(w0)
		m1 := v1.Equal(t0).Or(v1.Equal(t1)).ToInt32x4().ToBits().And(w1)
		p := m0.Or(m1)
		p = p.ConcatAddPairs(p)
		mask := uint8(p.ConcatAddPairs(p).GetElem(0))
		if hasNulls {
			mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
		}
		pos = emitMask8U16Branchless(dst, pos, baseVec, mask)
		baseVec = baseVec.Add(eightVec)
	}
	for ; i < n; i++ {
		c := codes[i]
		if (c == c0 || c == c1) && (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
}

func (col *Column) filterDictCodeRangeDense(lo, hi uint32, selOut []uint16) []uint16 {
	codes := col.DictCodes[:col.Rows]
	n := len(codes)
	if n == 0 {
		return selOut[:0]
	}
	var dst []uint16
	if cap(selOut) >= n {
		dst = selOut[:n]
	} else {
		dst = make([]uint16, n)
	}
	pos := 0
	span := hi - lo
	loVec := archsimd.BroadcastUint32x4(lo)
	spanVec := archsimd.BroadcastUint32x4(span)
	w0 := archsimd.LoadUint32x4Array(&neonBitWeights32_03)
	w1 := archsimd.LoadUint32x4Array(&neonBitWeights32_47)
	baseVec := archsimd.BroadcastUint16x8(0)
	eightVec := archsimd.BroadcastUint16x8(8)
	hasNulls := col.hasNulls
	nulls := col.Nulls

	i := 0
	for ; i+16 <= n; i += 16 {
		cw := (*[16]uint32)(codes[i : i+16])
		v0 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[0:4])).Sub(loVec)
		v1 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[4:8])).Sub(loVec)
		v2 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[8:12])).Sub(loVec)
		v3 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[12:16])).Sub(loVec)

		m01 := v0.LessEqual(spanVec).ToInt32x4().ToBits().And(w0).
			Or(v1.LessEqual(spanVec).ToInt32x4().ToBits().And(w1))
		m23 := v2.LessEqual(spanVec).ToInt32x4().ToBits().And(w0).
			Or(v3.LessEqual(spanVec).ToInt32x4().ToBits().And(w1))
		p := m01.ConcatAddPairs(m23)
		p = p.ConcatAddPairs(p)
		mask0 := uint8(p.GetElem(0))
		mask1 := uint8(p.GetElem(1))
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
	for ; i < n; i++ {
		if codes[i]-lo <= span && (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
}

func (col *Column) filterDictCodeIn4Dense(c0, c1, c2, c3 uint32, selOut []uint16) []uint16 {
	codes := col.DictCodes[:col.Rows]
	n := len(codes)
	if n == 0 {
		return selOut[:0]
	}
	var dst []uint16
	if cap(selOut) >= n {
		dst = selOut[:n]
	} else {
		dst = make([]uint16, n)
	}
	pos := 0
	t0 := archsimd.BroadcastUint32x4(c0)
	t1 := archsimd.BroadcastUint32x4(c1)
	t2 := archsimd.BroadcastUint32x4(c2)
	t3 := archsimd.BroadcastUint32x4(c3)
	w0 := archsimd.LoadUint32x4Array(&neonBitWeights32_03)
	w1 := archsimd.LoadUint32x4Array(&neonBitWeights32_47)
	baseVec := archsimd.BroadcastUint16x8(0)
	eightVec := archsimd.BroadcastUint16x8(8)
	hasNulls := col.hasNulls
	nulls := col.Nulls

	i := 0
	for ; i+16 <= n; i += 16 {
		cw := (*[16]uint32)(codes[i : i+16])
		v0 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[0:4]))
		v1 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[4:8]))
		v2 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[8:12]))
		v3 := archsimd.LoadUint32x4Array((*[4]uint32)(cw[12:16]))

		m0 := v0.Equal(t0).Or(v0.Equal(t1)).Or(v0.Equal(t2).Or(v0.Equal(t3))).ToInt32x4().ToBits().And(w0)
		m1 := v1.Equal(t0).Or(v1.Equal(t1)).Or(v1.Equal(t2).Or(v1.Equal(t3))).ToInt32x4().ToBits().And(w1)
		m2 := v2.Equal(t0).Or(v2.Equal(t1)).Or(v2.Equal(t2).Or(v2.Equal(t3))).ToInt32x4().ToBits().And(w0)
		m3 := v3.Equal(t0).Or(v3.Equal(t1)).Or(v3.Equal(t2).Or(v3.Equal(t3))).ToInt32x4().ToBits().And(w1)
		p := m0.Or(m1).ConcatAddPairs(m2.Or(m3))
		p = p.ConcatAddPairs(p)
		mask0 := uint8(p.GetElem(0))
		mask1 := uint8(p.GetElem(1))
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
	for ; i < n; i++ {
		v := codes[i]
		if (v == c0 || v == c1 || v == c2 || v == c3) && (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
}
