//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package columnbatch

import (
	"encoding/binary"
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

// forShuffleARM64 holds NEON TBL indices and negative USHL right-shift counts
// to unpack 8 consecutive packed values (4 pairs of 2 values) for widths 1..57.
type forShuffleARM64 struct {
	at    [4]int
	bytes [4][16]uint8
	shift [4][2]int64
}

var forShufflesARM64 = func() (t [58]forShuffleARM64) {
	for width := 1; width < len(t); width++ {
		s := &t[width]
		for pair := range 4 {
			at := (2 * pair * width) / 8
			s.at[pair] = at
			for lane := range 2 {
				v := 2*pair + lane
				bit := v*width - 8*at
				s.shift[pair][lane] = -int64(bit % 8)
				byteStart := bit / 8
				for b := range 8 {
					idx := byteStart + b
					if idx > 15 {
						s.bytes[pair][8*lane+b] = 0xff // LookupOrZero returns 0 for >= 16
					} else {
						s.bytes[pair][8*lane+b] = uint8(idx)
					}
				}
			}
		}
	}
	return t
}()

// Precomputed single-load NEON TBL + USHL tables for 8 values of bw=10 (10 B)
// and bw=12 (12 B). All 8 values fit in one 16-byte LoadUint8x16Array.
var (
	forBW10Bytes = func() (out [4][16]uint8) {
		for pair := range 4 {
			for lane := range 2 {
				bit := (2*pair + lane) * 10
				byteStart := bit / 8
				for b := range 8 {
					idx := byteStart + b
					if idx >= 10 {
						out[pair][8*lane+b] = 0xff
					} else {
						out[pair][8*lane+b] = uint8(idx)
					}
				}
			}
		}
		return out
	}()
	forBW10Shifts = [4][2]int64{{0, -2}, {-4, -6}, {0, -2}, {-4, -6}}

	forBW12Bytes = func() (out [4][16]uint8) {
		for pair := range 4 {
			for lane := range 2 {
				bit := (2*pair + lane) * 12
				byteStart := bit / 8
				for b := range 8 {
					idx := byteStart + b
					if idx >= 12 {
						out[pair][8*lane+b] = 0xff
					} else {
						out[pair][8*lane+b] = uint8(idx)
					}
				}
			}
		}
		return out
	}()
	forBW12Shifts = [4][2]int64{{0, -4}, {0, -4}, {0, -4}, {0, -4}}
)

func emitMask8U16Branchless(dst []uint16, pos int, baseVec archsimd.Uint16x8, mask uint8) int {
	archsimd.LoadUint16x8Array(&compressOffsets8[mask]).Add(baseVec).StoreArray((*[8]uint16)(dst[pos : pos+8]))
	return pos + int(compressCount8[mask])
}

func filterInt64Dense(op CompareOp, col *Column, target int64, selOut []uint16) []uint16 {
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

func filterFloat64Dense(op CompareOp, col *Column, target float64, selOut []uint16) []uint16 {
	vals := col.F64[:col.Rows]
	n := len(vals)
	if n == 0 {
		return selOut[:0]
	}
	// Delegate NaN targets to scalar to guarantee exact IEEE 754 NaN semantics.
	if math.IsNaN(target) {
		return filterFloat64DenseScalar(op, col, target, selOut)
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

func filterDictCodeSingleDense(col *Column, code uint32, selOut []uint16) []uint16 {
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

func filterDictCodeDualDense(col *Column, c0, c1 uint32, selOut []uint16) []uint16 {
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

// sumInt64Dense uses NEON 4x-unrolled Int64x2 accumulation with native ABS
// magnitude tracking. Because n <= MaxBatchRows (4096 = 2^12), if all values
// satisfy |v| < 2^50 (orAcc >> 50 == 0; note Abs(MinInt64) == MinInt64 has bit
// 63 set so it also triggers fallback), signed overflow is mathematically
// impossible. Otherwise it falls back to exact checked scalar.
func sumInt64Dense(col *Column) (sum int64, count int64, overflow bool) {
	if col.hasNulls {
		return sumInt64DenseScalar(col)
	}
	vals := col.I64[:col.Rows]
	n := len(vals)
	if n < 8 || n > MaxBatchRows {
		return sumInt64DenseScalar(col)
	}

	acc0 := archsimd.BroadcastInt64x2(0)
	acc1 := archsimd.BroadcastInt64x2(0)
	acc2 := archsimd.BroadcastInt64x2(0)
	acc3 := archsimd.BroadcastInt64x2(0)
	or0 := archsimd.BroadcastInt64x2(0)
	or1 := archsimd.BroadcastInt64x2(0)

	i := 0
	for ; i+8 <= n; i += 8 {
		w := (*[8]int64)(vals[i : i+8])
		v0 := archsimd.LoadInt64x2Array((*[2]int64)(w[0:2]))
		v1 := archsimd.LoadInt64x2Array((*[2]int64)(w[2:4]))
		v2 := archsimd.LoadInt64x2Array((*[2]int64)(w[4:6]))
		v3 := archsimd.LoadInt64x2Array((*[2]int64)(w[6:8]))

		acc0 = acc0.Add(v0)
		acc1 = acc1.Add(v1)
		acc2 = acc2.Add(v2)
		acc3 = acc3.Add(v3)

		or0 = or0.Or(v0.Abs()).Or(v1.Abs())
		or1 = or1.Or(v2.Abs()).Or(v3.Abs())
	}

	orAll := or0.Or(or1)
	hiBits := uint64(orAll.GetElem(0)) | uint64(orAll.GetElem(1))
	if (hiBits >> 50) != 0 {
		return sumInt64DenseScalar(col)
	}

	totalVec := acc0.Add(acc1).Add(acc2.Add(acc3))
	sum = totalVec.GetElem(0) + totalVec.GetElem(1)
	count = int64(i)
	for ; i < n; i++ {
		var ov bool
		sum, ov = addInt64Checked(sum, vals[i])
		if ov {
			return 0, count, true
		}
		count++
	}
	return sum, count, false
}

func minMaxInt64Dense(col *Column) (minVal, maxVal int64, count int64) {
	if col.hasNulls {
		return minMaxInt64DenseScalar(col)
	}
	vals := col.I64[:col.Rows]
	n := len(vals)
	if n < 8 {
		return minMaxInt64DenseScalar(col)
	}

	vMin0 := archsimd.LoadInt64x2Array((*[2]int64)(vals[0:2]))
	vMax0 := vMin0
	vMin1 := archsimd.LoadInt64x2Array((*[2]int64)(vals[2:4]))
	vMax1 := vMin1
	vMin2 := archsimd.LoadInt64x2Array((*[2]int64)(vals[4:6]))
	vMax2 := vMin2
	vMin3 := archsimd.LoadInt64x2Array((*[2]int64)(vals[6:8]))
	vMax3 := vMin3

	i := 8
	for ; i+8 <= n; i += 8 {
		w := (*[8]int64)(vals[i : i+8])
		a := archsimd.LoadInt64x2Array((*[2]int64)(w[0:2]))
		b := archsimd.LoadInt64x2Array((*[2]int64)(w[2:4]))
		c := archsimd.LoadInt64x2Array((*[2]int64)(w[4:6]))
		d := archsimd.LoadInt64x2Array((*[2]int64)(w[6:8]))

		vMin0 = a.IfElse(a.Less(vMin0), vMin0)
		vMax0 = a.IfElse(a.Greater(vMax0), vMax0)
		vMin1 = b.IfElse(b.Less(vMin1), vMin1)
		vMax1 = b.IfElse(b.Greater(vMax1), vMax1)
		vMin2 = c.IfElse(c.Less(vMin2), vMin2)
		vMax2 = c.IfElse(c.Greater(vMax2), vMax2)
		vMin3 = d.IfElse(d.Less(vMin3), vMin3)
		vMax3 = d.IfElse(d.Greater(vMax3), vMax3)
	}

	vMin01 := vMin0.IfElse(vMin0.Less(vMin1), vMin1)
	vMin23 := vMin2.IfElse(vMin2.Less(vMin3), vMin3)
	vMin := vMin01.IfElse(vMin01.Less(vMin23), vMin23)

	vMax01 := vMax0.IfElse(vMax0.Greater(vMax1), vMax1)
	vMax23 := vMax2.IfElse(vMax2.Greater(vMax3), vMax3)
	vMax := vMax01.IfElse(vMax01.Greater(vMax23), vMax23)

	minVal = vMin.GetElem(0)
	if v := vMin.GetElem(1); v < minVal {
		minVal = v
	}
	maxVal = vMax.GetElem(0)
	if v := vMax.GetElem(1); v > maxVal {
		maxVal = v
	}
	for ; i < n; i++ {
		v := vals[i]
		if v < minVal {
			minVal = v
		}
		if v > maxVal {
			maxVal = v
		}
	}
	return minVal, maxVal, int64(n)
}

func sumFloat64Dense(col *Column) (sum float64, count int64) {
	if col.hasNulls {
		return sumFloat64DenseScalar(col)
	}
	vals := col.F64[:col.Rows]
	n := len(vals)
	if n < 8 {
		return sumFloat64DenseScalar(col)
	}
	acc0 := archsimd.BroadcastFloat64x2(0)
	acc1 := archsimd.BroadcastFloat64x2(0)
	acc2 := archsimd.BroadcastFloat64x2(0)
	acc3 := archsimd.BroadcastFloat64x2(0)

	i := 0
	for ; i+8 <= n; i += 8 {
		w := (*[8]float64)(vals[i : i+8])
		acc0 = acc0.Add(archsimd.LoadFloat64x2Array((*[2]float64)(w[0:2])))
		acc1 = acc1.Add(archsimd.LoadFloat64x2Array((*[2]float64)(w[2:4])))
		acc2 = acc2.Add(archsimd.LoadFloat64x2Array((*[2]float64)(w[4:6])))
		acc3 = acc3.Add(archsimd.LoadFloat64x2Array((*[2]float64)(w[6:8])))
	}
	total := acc0.Add(acc1).Add(acc2.Add(acc3))
	sum = total.GetElem(0) + total.GetElem(1)
	for ; i < n; i++ {
		sum += vals[i]
	}
	return sum, int64(n)
}

func hashInt64DenseSIMD(vals []int64, hashesOut []uint64) {
	n := len(vals)
	seedA := archsimd.BroadcastUint64x2(hashSeedA)
	seedB := archsimd.BroadcastUint64x2(hashSeedB)
	seedC := archsimd.BroadcastUint64x2(hashSeedC)

	i := 0
	for ; i+8 <= n; i += 8 {
		vw := (*[8]int64)(vals[i : i+8])
		hw := (*[8]uint64)(hashesOut[i : i+8])
		v0 := archsimd.LoadInt64x2Array((*[2]int64)(vw[0:2])).ToBits()
		v1 := archsimd.LoadInt64x2Array((*[2]int64)(vw[2:4])).ToBits()
		v2 := archsimd.LoadInt64x2Array((*[2]int64)(vw[4:6])).ToBits()
		v3 := archsimd.LoadInt64x2Array((*[2]int64)(vw[6:8])).ToBits()
		p0 := archsimd.LoadUint64x2Array((*[2]uint64)(hw[0:2]))
		p1 := archsimd.LoadUint64x2Array((*[2]uint64)(hw[2:4]))
		p2 := archsimd.LoadUint64x2Array((*[2]uint64)(hw[4:6]))
		p3 := archsimd.LoadUint64x2Array((*[2]uint64)(hw[6:8]))

		x0 := p0.Xor(v0.Add(seedA).Add(p0.ShiftAllLeft(6)).Add(p0.ShiftAllRight(2)))
		x1 := p1.Xor(v1.Add(seedA).Add(p1.ShiftAllLeft(6)).Add(p1.ShiftAllRight(2)))
		x2 := p2.Xor(v2.Add(seedA).Add(p2.ShiftAllLeft(6)).Add(p2.ShiftAllRight(2)))
		x3 := p3.Xor(v3.Add(seedA).Add(p3.ShiftAllLeft(6)).Add(p3.ShiftAllRight(2)))

		x0 = x0.Xor(x0.ShiftAllRight(30)).Add(seedB)
		x1 = x1.Xor(x1.ShiftAllRight(30)).Add(seedB)
		x2 = x2.Xor(x2.ShiftAllRight(30)).Add(seedB)
		x3 = x3.Xor(x3.ShiftAllRight(30)).Add(seedB)

		x0 = x0.Xor(x0.ShiftAllRight(27))
		x1 = x1.Xor(x1.ShiftAllRight(27))
		x2 = x2.Xor(x2.ShiftAllRight(27))
		x3 = x3.Xor(x3.ShiftAllRight(27))

		x0 = x0.Add(x0.ShiftAllLeft(13).Xor(seedC))
		x1 = x1.Add(x1.ShiftAllLeft(13).Xor(seedC))
		x2 = x2.Add(x2.ShiftAllLeft(13).Xor(seedC))
		x3 = x3.Add(x3.ShiftAllLeft(13).Xor(seedC))

		x0 = x0.Xor(x0.ShiftAllRight(31))
		x1 = x1.Xor(x1.ShiftAllRight(31))
		x2 = x2.Xor(x2.ShiftAllRight(31))
		x3 = x3.Xor(x3.ShiftAllRight(31))

		x0.StoreArray((*[2]uint64)(hw[0:2]))
		x1.StoreArray((*[2]uint64)(hw[2:4]))
		x2.StoreArray((*[2]uint64)(hw[4:6]))
		x3.StoreArray((*[2]uint64)(hw[6:8]))
	}
	for ; i < n; i++ {
		hashesOut[i] = mixHash64(hashesOut[i], uint64(vals[i]))
	}
}

func analyzeInt64StatsDense(vals []int64) (minV, maxV, deltaMin, deltaMax int64, runs int) {
	n := len(vals)
	if n < 10 {
		return analyzeInt64StatsDenseScalar(vals)
	}

	vMin0 := archsimd.BroadcastInt64x2(vals[0])
	vMax0 := vMin0
	vMin1 := vMin0
	vMax1 := vMin0

	d0 := int64(uint64(vals[1]) - uint64(vals[0]))
	dMin0 := archsimd.BroadcastInt64x2(d0)
	dMax0 := dMin0
	dMin1 := dMin0
	dMax1 := dMin0
	runs0 := archsimd.BroadcastInt64x2(0)
	runs1 := archsimd.BroadcastInt64x2(0)

	i := 1
	for ; i+4 <= n; i += 4 {
		w := (*[5]int64)(vals[i-1 : i+4])
		c0 := archsimd.LoadInt64x2Array((*[2]int64)(w[1:3]))
		p0 := archsimd.LoadInt64x2Array((*[2]int64)(w[0:2]))
		c1 := archsimd.LoadInt64x2Array((*[2]int64)(w[3:5]))
		p1 := archsimd.LoadInt64x2Array((*[2]int64)(w[2:4]))

		vMin0 = c0.IfElse(c0.Less(vMin0), vMin0)
		vMax0 = c0.IfElse(c0.Greater(vMax0), vMax0)
		vMin1 = c1.IfElse(c1.Less(vMin1), vMin1)
		vMax1 = c1.IfElse(c1.Greater(vMax1), vMax1)

		diff0 := c0.Sub(p0)
		diff1 := c1.Sub(p1)

		dMin0 = diff0.IfElse(diff0.Less(dMin0), dMin0)
		dMax0 = diff0.IfElse(diff0.Greater(dMax0), dMax0)
		dMin1 = diff1.IfElse(diff1.Less(dMin1), dMin1)
		dMax1 = diff1.IfElse(diff1.Greater(dMax1), dMax1)

		runs0 = runs0.Sub(c0.NotEqual(p0).ToInt64x2())
		runs1 = runs1.Sub(c1.NotEqual(p1).ToInt64x2())
	}

	vMin := vMin0.IfElse(vMin0.Less(vMin1), vMin1)
	vMax := vMax0.IfElse(vMax0.Greater(vMax1), vMax1)
	dMin := dMin0.IfElse(dMin0.Less(dMin1), dMin1)
	dMax := dMax0.IfElse(dMax0.Greater(dMax1), dMax1)
	runsVec := runs0.Add(runs1)

	minV = min(vMin.GetElem(0), vMin.GetElem(1))
	maxV = max(vMax.GetElem(0), vMax.GetElem(1))
	deltaMin = min(dMin.GetElem(0), dMin.GetElem(1))
	deltaMax = max(dMax.GetElem(0), dMax.GetElem(1))
	runs = 1 + int(runsVec.GetElem(0)+runsVec.GetElem(1))

	prev := vals[i-1]
	for ; i < n; i++ {
		v := vals[i]
		if v < minV {
			minV = v
		} else if v > maxV {
			maxV = v
		}
		d := int64(uint64(v) - uint64(prev))
		if d < deltaMin {
			deltaMin = d
		} else if d > deltaMax {
			deltaMax = d
		}
		if v != prev {
			runs++
			prev = v
		}
	}
	return minV, maxV, deltaMin, deltaMax, runs
}

// unpackFORInt64Shuffled unpacks groups of 8 values of any bit width 1..57
// using ARM64 NEON TBL (LookupOrZero) + variable right shift (USHL).
func unpackFORInt64Shuffled(dst []int64, packed []byte, baseU uint64, bw int) int {
	if bw <= 0 || bw >= len(forShufflesARM64) {
		return 0
	}
	s := &forShufflesARM64[bw]
	a0, a1, a2, a3 := s.at[0], s.at[1], s.at[2], s.at[3]
	if a0 < 0 || a1 < a0 || a2 < a1 || a3 < a2 {
		return 0
	}
	winLen := a3 + 16
	idx0 := archsimd.LoadUint8x16Array(&s.bytes[0])
	idx1 := archsimd.LoadUint8x16Array(&s.bytes[1])
	idx2 := archsimd.LoadUint8x16Array(&s.bytes[2])
	idx3 := archsimd.LoadUint8x16Array(&s.bytes[3])
	sh0 := archsimd.LoadInt64x2Array(&s.shift[0])
	sh1 := archsimd.LoadInt64x2Array(&s.shift[1])
	sh2 := archsimd.LoadInt64x2Array(&s.shift[2])
	sh3 := archsimd.LoadInt64x2Array(&s.shift[3])
	mask := archsimd.BroadcastUint64x2((uint64(1) << uint(bw)) - 1)
	base := archsimd.BroadcastUint64x2(baseU)
	i := 0
	for p := packed; i+8 <= len(dst) && winLen <= len(p); i, p = i+8, p[bw:] {
		win := p[:winLen]
		d := (*[8]int64)(dst[i : i+8])
		l0 := archsimd.LoadUint8x16Array((*[16]uint8)(win[a0 : a0+16]))
		l1 := archsimd.LoadUint8x16Array((*[16]uint8)(win[a1 : a1+16]))
		l2 := archsimd.LoadUint8x16Array((*[16]uint8)(win[a2 : a2+16]))
		l3 := archsimd.LoadUint8x16Array((*[16]uint8)(win[a3 : a3+16]))
		l0.LookupOrZero(idx0).ReshapeToUint64s().Shift(sh0).And(mask).Add(base).BitsToInt64().StoreArray((*[2]int64)(d[0:2]))
		l1.LookupOrZero(idx1).ReshapeToUint64s().Shift(sh1).And(mask).Add(base).BitsToInt64().StoreArray((*[2]int64)(d[2:4]))
		l2.LookupOrZero(idx2).ReshapeToUint64s().Shift(sh2).And(mask).Add(base).BitsToInt64().StoreArray((*[2]int64)(d[4:6]))
		l3.LookupOrZero(idx3).ReshapeToUint64s().Shift(sh3).And(mask).Add(base).BitsToInt64().StoreArray((*[2]int64)(d[6:8]))
	}
	return i
}

func unpackFORInt64BW4(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	mask0f := archsimd.BroadcastUint8x16(0x0f)
	baseVec := archsimd.BroadcastUint64x2(baseU)
	i := 0
	for ; i+32 <= n; i += 32 {
		b := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i>>1 : (i>>1)+16]))
		loNib := b.And(mask0f)
		hiNib := b.ShiftAllRight(4)
		pair0 := loNib.InterleaveLo(hiNib)
		pair1 := loNib.InterleaveHi(hiNib)

		w0 := pair0.ExtendLo8ToUint16()
		w1 := pair0.HiToLo().ExtendLo8ToUint16()
		w2 := pair1.ExtendLo8ToUint16()
		w3 := pair1.HiToLo().ExtendLo8ToUint16()

		u0 := w0.ExtendLo4ToUint32()
		u1 := w0.HiToLo().ExtendLo4ToUint32()
		u2 := w1.ExtendLo4ToUint32()
		u3 := w1.HiToLo().ExtendLo4ToUint32()
		u4 := w2.ExtendLo4ToUint32()
		u5 := w2.HiToLo().ExtendLo4ToUint32()
		u6 := w3.ExtendLo4ToUint32()
		u7 := w3.HiToLo().ExtendLo4ToUint32()

		d := (*[32]int64)(dst[i : i+32])
		u0.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[0:2]))
		u0.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[2:4]))
		u1.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[4:6]))
		u1.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[6:8]))
		u2.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[8:10]))
		u2.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[10:12]))
		u3.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[12:14]))
		u3.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[14:16]))
		u4.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[16:18]))
		u4.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[18:20]))
		u5.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[20:22]))
		u5.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[22:24]))
		u6.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[24:26]))
		u6.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[26:28]))
		u7.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[28:30]))
		u7.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[30:32]))
	}
	if i < n {
		unpackFORInt64BW4Scalar(dst[i:], packed[i>>1:], baseU)
	}
}

func unpackFORInt64BW10(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n < 8 || len(packed) < 16 {
		unpackFORInt64BW10Scalar(dst, packed, baseU)
		return
	}
	idx0 := archsimd.LoadUint8x16Array(&forBW10Bytes[0])
	idx1 := archsimd.LoadUint8x16Array(&forBW10Bytes[1])
	idx2 := archsimd.LoadUint8x16Array(&forBW10Bytes[2])
	idx3 := archsimd.LoadUint8x16Array(&forBW10Bytes[3])
	sh0 := archsimd.LoadInt64x2Array(&forBW10Shifts[0])
	sh1 := archsimd.LoadInt64x2Array(&forBW10Shifts[1])
	sh2 := archsimd.LoadInt64x2Array(&forBW10Shifts[2])
	sh3 := archsimd.LoadInt64x2Array(&forBW10Shifts[3])
	mask := archsimd.BroadcastUint64x2(0x3ff)
	baseVec := archsimd.BroadcastUint64x2(baseU)

	i := 0
	p := packed
	for ; i+8 <= n && len(p) >= 16; i, p = i+8, p[10:] {
		raw := archsimd.LoadUint8x16Array((*[16]uint8)(p[0:16]))
		d := (*[8]int64)(dst[i : i+8])
		raw.LookupOrZero(idx0).ReshapeToUint64s().Shift(sh0).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[0:2]))
		raw.LookupOrZero(idx1).ReshapeToUint64s().Shift(sh1).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[2:4]))
		raw.LookupOrZero(idx2).ReshapeToUint64s().Shift(sh2).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[4:6]))
		raw.LookupOrZero(idx3).ReshapeToUint64s().Shift(sh3).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[6:8]))
	}
	if i < n {
		unpackFORInt64BW10Scalar(dst[i:], p, baseU)
	}
}

func unpackFORInt64BW12(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n < 8 || len(packed) < 16 {
		unpackFORInt64BW12Scalar(dst, packed, baseU)
		return
	}
	idx0 := archsimd.LoadUint8x16Array(&forBW12Bytes[0])
	idx1 := archsimd.LoadUint8x16Array(&forBW12Bytes[1])
	idx2 := archsimd.LoadUint8x16Array(&forBW12Bytes[2])
	idx3 := archsimd.LoadUint8x16Array(&forBW12Bytes[3])
	sh0 := archsimd.LoadInt64x2Array(&forBW12Shifts[0])
	sh1 := archsimd.LoadInt64x2Array(&forBW12Shifts[1])
	sh2 := archsimd.LoadInt64x2Array(&forBW12Shifts[2])
	sh3 := archsimd.LoadInt64x2Array(&forBW12Shifts[3])
	mask := archsimd.BroadcastUint64x2(0xfff)
	baseVec := archsimd.BroadcastUint64x2(baseU)

	i := 0
	p := packed
	for ; i+8 <= n && len(p) >= 16; i, p = i+8, p[12:] {
		raw := archsimd.LoadUint8x16Array((*[16]uint8)(p[0:16]))
		d := (*[8]int64)(dst[i : i+8])
		raw.LookupOrZero(idx0).ReshapeToUint64s().Shift(sh0).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[0:2]))
		raw.LookupOrZero(idx1).ReshapeToUint64s().Shift(sh1).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[2:4]))
		raw.LookupOrZero(idx2).ReshapeToUint64s().Shift(sh2).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[4:6]))
		raw.LookupOrZero(idx3).ReshapeToUint64s().Shift(sh3).And(mask).Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[6:8]))
	}
	if i < n {
		unpackFORInt64BW12Scalar(dst[i:], p, baseU)
	}
}

func unpackFORInt64BW8(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	baseVec := archsimd.BroadcastUint64x2(baseU)
	i := 0
	for ; i+16 <= n; i += 16 {
		b := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i : i+16]))
		wLo := b.ExtendLo8ToUint16()
		wHi := b.HiToLo().ExtendLo8ToUint16()

		u0 := wLo.ExtendLo4ToUint32()
		u1 := wLo.HiToLo().ExtendLo4ToUint32()
		u2 := wHi.ExtendLo4ToUint32()
		u3 := wHi.HiToLo().ExtendLo4ToUint32()

		d := (*[16]int64)(dst[i : i+16])
		u0.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[0:2]))
		u0.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[2:4]))
		u1.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[4:6]))
		u1.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[6:8]))
		u2.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[8:10]))
		u2.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[10:12]))
		u3.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[12:14]))
		u3.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[14:16]))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(packed[i]))
	}
}

func unpackFORInt64BW16(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	baseVec := archsimd.BroadcastUint64x2(baseU)
	i := 0
	for ; i+8 <= n; i += 8 {
		w := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i*2 : i*2+16])).ReshapeToUint16s()
		u0 := w.ExtendLo4ToUint32()
		u1 := w.HiToLo().ExtendLo4ToUint32()

		d := (*[8]int64)(dst[i : i+8])
		u0.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[0:2]))
		u0.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[2:4]))
		u1.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[4:6]))
		u1.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[6:8]))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(binary.LittleEndian.Uint16(packed[i*2:i*2+2])))
	}
}

func unpackFORInt64BW32(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	baseVec := archsimd.BroadcastUint64x2(baseU)
	i := 0
	for ; i+4 <= n; i += 4 {
		u := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i*4 : i*4+16])).ReshapeToUint32s()
		d := (*[4]int64)(dst[i : i+4])
		u.ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[0:2]))
		u.HiToLo().ExtendLo2ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[2]int64)(d[2:4]))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(binary.LittleEndian.Uint32(packed[i*4:i*4+4])))
	}
}

func unpackUint32BW4(dst []uint32, packed []byte) {
	n := len(dst)
	mask0f := archsimd.BroadcastUint8x16(0x0f)
	i := 0
	for ; i+32 <= n; i += 32 {
		b := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i>>1 : (i>>1)+16]))
		loNib := b.And(mask0f)
		hiNib := b.ShiftAllRight(4)
		pair0 := loNib.InterleaveLo(hiNib)
		pair1 := loNib.InterleaveHi(hiNib)

		w0 := pair0.ExtendLo8ToUint16()
		w1 := pair0.HiToLo().ExtendLo8ToUint16()
		w2 := pair1.ExtendLo8ToUint16()
		w3 := pair1.HiToLo().ExtendLo8ToUint16()

		d := (*[32]uint32)(dst[i : i+32])
		w0.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[0:4]))
		w0.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[4:8]))
		w1.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[8:12]))
		w1.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[12:16]))
		w2.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[16:20]))
		w2.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[20:24]))
		w3.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[24:28]))
		w3.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[28:32]))
	}
	if i < n {
		unpackUint32BW4Scalar(dst[i:], packed[i>>1:])
	}
}

func unpackUint32BW8(dst []uint32, packed []byte) {
	n := len(dst)
	i := 0
	for ; i+16 <= n; i += 16 {
		b := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i : i+16]))
		wLo := b.ExtendLo8ToUint16()
		wHi := b.HiToLo().ExtendLo8ToUint16()

		d := (*[16]uint32)(dst[i : i+16])
		wLo.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[0:4]))
		wLo.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[4:8]))
		wHi.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[8:12]))
		wHi.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[12:16]))
	}
	for ; i < n; i++ {
		dst[i] = uint32(packed[i])
	}
}

func unpackUint32BW16(dst []uint32, packed []byte) {
	n := len(dst)
	i := 0
	for ; i+8 <= n; i += 8 {
		w := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i*2 : i*2+16])).ReshapeToUint16s()
		d := (*[8]uint32)(dst[i : i+8])
		w.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[0:4]))
		w.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d[4:8]))
	}
	for ; i < n; i++ {
		dst[i] = uint32(binary.LittleEndian.Uint16(packed[i*2 : i*2+2]))
	}
}

func maxUint32Slice(vals []uint32) uint32 {
	n := len(vals)
	if n < 16 {
		return maxUint32SliceScalar(vals)
	}
	m0 := archsimd.LoadUint32x4Array((*[4]uint32)(vals[0:4]))
	m1 := archsimd.LoadUint32x4Array((*[4]uint32)(vals[4:8]))
	m2 := archsimd.LoadUint32x4Array((*[4]uint32)(vals[8:12]))
	m3 := archsimd.LoadUint32x4Array((*[4]uint32)(vals[12:16]))
	i := 16
	for ; i+16 <= n; i += 16 {
		w := (*[16]uint32)(vals[i : i+16])
		m0 = m0.Max(archsimd.LoadUint32x4Array((*[4]uint32)(w[0:4])))
		m1 = m1.Max(archsimd.LoadUint32x4Array((*[4]uint32)(w[4:8])))
		m2 = m2.Max(archsimd.LoadUint32x4Array((*[4]uint32)(w[8:12])))
		m3 = m3.Max(archsimd.LoadUint32x4Array((*[4]uint32)(w[12:16])))
	}
	mx := m0.Max(m1).Max(m2.Max(m3)).ReduceMax()
	for ; i < n; i++ {
		if vals[i] > mx {
			mx = vals[i]
		}
	}
	return mx
}

func filterDictCodeRangeDense(col *Column, lo, hi uint32, selOut []uint16) []uint16 {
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

func filterDictCodeIn4Dense(col *Column, c0, c1, c2, c3 uint32, selOut []uint16) []uint16 {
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

func sumInt64ByDictBitsetDense(codes []uint32, vals []int64, mask []uint64) (sum int64, count int64, overflow bool) {
	return sumInt64ByDictBitsetDenseScalar(codes, vals, mask)
}
