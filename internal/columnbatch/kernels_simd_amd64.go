//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package columnbatch

import (
	"encoding/binary"
	"math"
	"math/bits"
	"simd/archsimd"
)

var avxSeq07 = [8]uint16{0, 1, 2, 3, 4, 5, 6, 7}

func filterInt64Dense(op CompareOp, col *Column, target int64, selOut []uint16) []uint16 {
	if !archsimd.X86.AVX2() {
		return filterInt64DenseScalar(op, col, target, selOut)
	}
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
	tgt := archsimd.BroadcastInt64x4(target)
	hasNulls := col.hasNulls
	nulls := col.Nulls
	baseVec := archsimd.BroadcastUint16x8(0)
	eightVec := archsimd.BroadcastUint16x8(8)
	lut := &compressOffsets8
	cnt := &compressCount8

	// Use ONLY AVX2 VPCMPEQQ (Equal) and VPCMPGTQ (Greater) — zero EVEX/AVX-512.
	i := 0
	switch op {
	case OpEQ:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			v0 := archsimd.LoadInt64x4(w[0:4])
			v1 := archsimd.LoadInt64x4(w[4:8])
			mask := v0.Equal(tgt).ToBits() | (v1.Equal(tgt).ToBits() << 4)
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				archsimd.LoadUint16x8Array(&lut[mask]).Add(baseVec).Store(dst[pos : pos+8])
				pos += int(cnt[mask])
			}
			baseVec = baseVec.Add(eightVec)
		}
	case OpNE:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			v0 := archsimd.LoadInt64x4(w[0:4])
			v1 := archsimd.LoadInt64x4(w[4:8])
			mask := ^(v0.Equal(tgt).ToBits() | (v1.Equal(tgt).ToBits() << 4))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				archsimd.LoadUint16x8Array(&lut[mask]).Add(baseVec).Store(dst[pos : pos+8])
				pos += int(cnt[mask])
			}
			baseVec = baseVec.Add(eightVec)
		}
	case OpGT:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			v0 := archsimd.LoadInt64x4(w[0:4])
			v1 := archsimd.LoadInt64x4(w[4:8])
			mask := v0.Greater(tgt).ToBits() | (v1.Greater(tgt).ToBits() << 4)
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				archsimd.LoadUint16x8Array(&lut[mask]).Add(baseVec).Store(dst[pos : pos+8])
				pos += int(cnt[mask])
			}
			baseVec = baseVec.Add(eightVec)
		}
	case OpLT:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			v0 := archsimd.LoadInt64x4(w[0:4])
			v1 := archsimd.LoadInt64x4(w[4:8])
			mask := tgt.Greater(v0).ToBits() | (tgt.Greater(v1).ToBits() << 4)
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				archsimd.LoadUint16x8Array(&lut[mask]).Add(baseVec).Store(dst[pos : pos+8])
				pos += int(cnt[mask])
			}
			baseVec = baseVec.Add(eightVec)
		}
	case OpGE:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			v0 := archsimd.LoadInt64x4(w[0:4])
			v1 := archsimd.LoadInt64x4(w[4:8])
			mask := ^(tgt.Greater(v0).ToBits() | (tgt.Greater(v1).ToBits() << 4))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				archsimd.LoadUint16x8Array(&lut[mask]).Add(baseVec).Store(dst[pos : pos+8])
				pos += int(cnt[mask])
			}
			baseVec = baseVec.Add(eightVec)
		}
	case OpLE:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			v0 := archsimd.LoadInt64x4(w[0:4])
			v1 := archsimd.LoadInt64x4(w[4:8])
			mask := ^(v0.Greater(tgt).ToBits() | (v1.Greater(tgt).ToBits() << 4))
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				archsimd.LoadUint16x8Array(&lut[mask]).Add(baseVec).Store(dst[pos : pos+8])
				pos += int(cnt[mask])
			}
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
	archsimd.ClearAVXUpperBits()
	return dst[:pos]
}

func filterFloat64Dense(op CompareOp, col *Column, target float64, selOut []uint16) []uint16 {
	if !archsimd.X86.AVX2() || math.IsNaN(target) {
		return filterFloat64DenseScalar(op, col, target, selOut)
	}
	vals := col.F64[:col.Rows]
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
	tgt := archsimd.BroadcastFloat64x4(target)
	hasNulls := col.hasNulls
	nulls := col.Nulls
	baseVec := archsimd.BroadcastUint16x8(0)
	eightVec := archsimd.BroadcastUint16x8(8)
	lut := &compressOffsets8
	cnt := &compressCount8

	i := 0
	switch op {
	case OpEQ:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			v0 := archsimd.LoadFloat64x4(w[0:4])
			v1 := archsimd.LoadFloat64x4(w[4:8])
			mask := v0.Equal(tgt).ToBits() | (v1.Equal(tgt).ToBits() << 4)
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				archsimd.LoadUint16x8Array(&lut[mask]).Add(baseVec).Store(dst[pos : pos+8])
				pos += int(cnt[mask])
			}
			baseVec = baseVec.Add(eightVec)
		}
	case OpNE:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			v0 := archsimd.LoadFloat64x4(w[0:4])
			v1 := archsimd.LoadFloat64x4(w[4:8])
			mask := v0.NotEqual(tgt).ToBits() | (v1.NotEqual(tgt).ToBits() << 4)
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				archsimd.LoadUint16x8Array(&lut[mask]).Add(baseVec).Store(dst[pos : pos+8])
				pos += int(cnt[mask])
			}
			baseVec = baseVec.Add(eightVec)
		}
	case OpLT:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			v0 := archsimd.LoadFloat64x4(w[0:4])
			v1 := archsimd.LoadFloat64x4(w[4:8])
			mask := v0.Less(tgt).ToBits() | (v1.Less(tgt).ToBits() << 4)
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				archsimd.LoadUint16x8Array(&lut[mask]).Add(baseVec).Store(dst[pos : pos+8])
				pos += int(cnt[mask])
			}
			baseVec = baseVec.Add(eightVec)
		}
	case OpLE:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			v0 := archsimd.LoadFloat64x4(w[0:4])
			v1 := archsimd.LoadFloat64x4(w[4:8])
			mask := v0.LessEqual(tgt).ToBits() | (v1.LessEqual(tgt).ToBits() << 4)
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				archsimd.LoadUint16x8Array(&lut[mask]).Add(baseVec).Store(dst[pos : pos+8])
				pos += int(cnt[mask])
			}
			baseVec = baseVec.Add(eightVec)
		}
	case OpGT:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			v0 := archsimd.LoadFloat64x4(w[0:4])
			v1 := archsimd.LoadFloat64x4(w[4:8])
			mask := v0.Greater(tgt).ToBits() | (v1.Greater(tgt).ToBits() << 4)
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				archsimd.LoadUint16x8Array(&lut[mask]).Add(baseVec).Store(dst[pos : pos+8])
				pos += int(cnt[mask])
			}
			baseVec = baseVec.Add(eightVec)
		}
	case OpGE:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			v0 := archsimd.LoadFloat64x4(w[0:4])
			v1 := archsimd.LoadFloat64x4(w[4:8])
			mask := v0.GreaterEqual(tgt).ToBits() | (v1.GreaterEqual(tgt).ToBits() << 4)
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				archsimd.LoadUint16x8Array(&lut[mask]).Add(baseVec).Store(dst[pos : pos+8])
				pos += int(cnt[mask])
			}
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
	archsimd.ClearAVXUpperBits()
	return dst[:pos]
}

func fillSeqUint16(n int, selOut []uint16) []uint16 {
	if !archsimd.X86.AVX2() {
		return fillSeqUint16Scalar(n, selOut)
	}
	var dst []uint16
	if cap(selOut) >= n {
		dst = selOut[:n]
	} else {
		dst = make([]uint16, n)
	}
	v := archsimd.LoadUint16x8Array(&avxSeq07)
	step := archsimd.BroadcastUint16x8(8)
	i := 0
	for ; i+8 <= n; i += 8 {
		v.Store(dst[i : i+8])
		v = v.Add(step)
	}
	for ; i < n; i++ {
		dst[i] = uint16(i)
	}
	return dst
}

func filterBitsetDense(words []uint64, rows int, invertBits bool, selOut []uint16) []uint16 {
	if !archsimd.X86.AVX2() {
		return filterBitsetDenseScalar(words, rows, invertBits, selOut)
	}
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
	seq07 := archsimd.LoadUint16x8Array(&avxSeq07)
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
				v.Store(dst[pos : pos+8])
				v = v.Add(eightVec)
				pos += 8
			}
			continue
		}
		for b := 0; b < 8; b++ {
			m := uint8(word >> uint(b*8))
			if m != 0 {
				archsimd.LoadUint16x8Array(&compressOffsets8[m]).Add(baseVec).Store(dst[pos : pos+8])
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
	if !archsimd.X86.AVX2() {
		return filterDictCodeSingleDenseScalar(col, code, selOut)
	}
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
	tgt := archsimd.BroadcastUint32x8(code)
	baseVec := archsimd.BroadcastUint16x8(0)
	eightVec := archsimd.BroadcastUint16x8(8)
	hasNulls := col.hasNulls
	nulls := col.Nulls

	i := 0
	for ; i+8 <= n; i += 8 {
		v := archsimd.LoadUint32x8(codes[i : i+8])
		mask := v.Equal(tgt).ToBits()
		if hasNulls {
			mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
		}
		if mask != 0 {
			archsimd.LoadUint16x8Array(&compressOffsets8[mask]).Add(baseVec).Store(dst[pos : pos+8])
			pos += int(compressCount8[mask])
		}
		baseVec = baseVec.Add(eightVec)
	}
	for ; i < n; i++ {
		if codes[i] == code && (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) {
			dst[pos] = uint16(i)
			pos++
		}
	}
	archsimd.ClearAVXUpperBits()
	return dst[:pos]
}

func filterDictCodeDualDense(col *Column, c0, c1 uint32, selOut []uint16) []uint16 {
	if !archsimd.X86.AVX2() {
		return filterDictCodeDualDenseScalar(col, c0, c1, selOut)
	}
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
	t0 := archsimd.BroadcastUint32x8(c0)
	t1 := archsimd.BroadcastUint32x8(c1)
	baseVec := archsimd.BroadcastUint16x8(0)
	eightVec := archsimd.BroadcastUint16x8(8)
	hasNulls := col.hasNulls
	nulls := col.Nulls

	i := 0
	for ; i+8 <= n; i += 8 {
		v := archsimd.LoadUint32x8(codes[i : i+8])
		mask := v.Equal(t0).Or(v.Equal(t1)).ToBits()
		if hasNulls {
			mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
		}
		if mask != 0 {
			archsimd.LoadUint16x8Array(&compressOffsets8[mask]).Add(baseVec).Store(dst[pos : pos+8])
			pos += int(compressCount8[mask])
		}
		baseVec = baseVec.Add(eightVec)
	}
	for ; i < n; i++ {
		c := codes[i]
		if (c == c0 || c == c1) && (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) {
			dst[pos] = uint16(i)
			pos++
		}
	}
	archsimd.ClearAVXUpperBits()
	return dst[:pos]
}

// sumInt64Dense uses pure AVX2 (VPADDQ, VPCMPGTQ, VPXOR, VPOR — zero EVEX)
// with magnitude tracking. Because n <= MaxBatchRows (4096 = 2^12), if every
// element satisfies |v| < 2^50 (orAcc >> 50 == 0), signed overflow is
// mathematically impossible; otherwise it falls back to exact checked scalar.
func sumInt64Dense(col *Column) (sum int64, count int64, overflow bool) {
	if !archsimd.X86.AVX2() || col.hasNulls {
		return sumInt64DenseScalar(col)
	}
	vals := col.I64[:col.Rows]
	n := len(vals)
	if n < 8 || n > MaxBatchRows {
		return sumInt64DenseScalar(col)
	}

	zero := archsimd.BroadcastInt64x4(0)
	acc0 := zero
	acc1 := zero
	or0 := zero
	or1 := zero

	i := 0
	for ; i+8 <= n; i += 8 {
		w := vals[i : i+8 : i+8]
		v0 := archsimd.LoadInt64x4(w[0:4])
		v1 := archsimd.LoadInt64x4(w[4:8])

		acc0 = acc0.Add(v0)
		acc1 = acc1.Add(v1)

		// zero.Greater(v) is all-1s iff v < 0 (VPCMPGTQ, pure AVX2).
		sign0 := zero.Greater(v0).ToInt64x4()
		sign1 := zero.Greater(v1).ToInt64x4()
		or0 = or0.Or(v0.Xor(sign0))
		or1 = or1.Or(v1.Xor(sign1))
	}

	var orBuf [4]int64
	or0.Or(or1).StoreArray(&orBuf)
	hiBits := uint64(orBuf[0]) | uint64(orBuf[1]) | uint64(orBuf[2]) | uint64(orBuf[3])
	if (hiBits >> 50) != 0 {
		archsimd.ClearAVXUpperBits()
		return sumInt64DenseScalar(col)
	}

	var sumBuf [4]int64
	acc0.Add(acc1).StoreArray(&sumBuf)
	sum = sumBuf[0] + sumBuf[1] + sumBuf[2] + sumBuf[3]
	count = int64(i)
	for ; i < n; i++ {
		var ov bool
		sum, ov = addInt64Checked(sum, vals[i])
		if ov {
			archsimd.ClearAVXUpperBits()
			return 0, count, true
		}
		count++
	}
	archsimd.ClearAVXUpperBits()
	return sum, count, false
}

// minMaxInt64Dense uses pure AVX2 (VPCMPGTQ + VPAND + VPANDN + VPOR — zero EVEX).
func minMaxInt64Dense(col *Column) (minVal, maxVal int64, count int64) {
	if !archsimd.X86.AVX2() || col.hasNulls {
		return minMaxInt64DenseScalar(col)
	}
	vals := col.I64[:col.Rows]
	n := len(vals)
	if n < 8 {
		return minMaxInt64DenseScalar(col)
	}

	vMin0 := archsimd.LoadInt64x4(vals[0:4])
	vMax0 := vMin0
	vMin1 := archsimd.LoadInt64x4(vals[4:8])
	vMax1 := vMin1

	i := 8
	for ; i+8 <= n; i += 8 {
		w := vals[i : i+8 : i+8]
		a := archsimd.LoadInt64x4(w[0:4])
		b := archsimd.LoadInt64x4(w[4:8])

		gtMin0 := vMin0.Greater(a).ToInt64x4()
		vMin0 = a.And(gtMin0).Or(vMin0.AndNot(gtMin0))

		gtMax0 := a.Greater(vMax0).ToInt64x4()
		vMax0 = a.And(gtMax0).Or(vMax0.AndNot(gtMax0))

		gtMin1 := vMin1.Greater(b).ToInt64x4()
		vMin1 = b.And(gtMin1).Or(vMin1.AndNot(gtMin1))

		gtMax1 := b.Greater(vMax1).ToInt64x4()
		vMax1 = b.And(gtMax1).Or(vMax1.AndNot(gtMax1))
	}

	gtMin := vMin0.Greater(vMin1).ToInt64x4()
	vMin := vMin1.And(gtMin).Or(vMin0.AndNot(gtMin))

	gtMax := vMax0.Greater(vMax1).ToInt64x4()
	vMax := vMax0.And(gtMax).Or(vMax1.AndNot(gtMax))

	var minBuf, maxBuf [4]int64
	vMin.StoreArray(&minBuf)
	vMax.StoreArray(&maxBuf)

	minVal = minBuf[0]
	for k := 1; k < 4; k++ {
		if minBuf[k] < minVal {
			minVal = minBuf[k]
		}
	}
	maxVal = maxBuf[0]
	for k := 1; k < 4; k++ {
		if maxBuf[k] > maxVal {
			maxVal = maxBuf[k]
		}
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
	archsimd.ClearAVXUpperBits()
	return minVal, maxVal, int64(n)
}

func sumFloat64Dense(col *Column) (sum float64, count int64) {
	if !archsimd.X86.AVX2() || col.hasNulls {
		return sumFloat64DenseScalar(col)
	}
	vals := col.F64[:col.Rows]
	n := len(vals)
	if n < 8 {
		return sumFloat64DenseScalar(col)
	}
	acc0 := archsimd.BroadcastFloat64x4(0)
	acc1 := archsimd.BroadcastFloat64x4(0)

	i := 0
	for ; i+8 <= n; i += 8 {
		w := vals[i : i+8 : i+8]
		acc0 = acc0.Add(archsimd.LoadFloat64x4(w[0:4]))
		acc1 = acc1.Add(archsimd.LoadFloat64x4(w[4:8]))
	}
	var buf [4]float64
	acc0.Add(acc1).StoreArray(&buf)
	sum = (buf[0] + buf[1]) + (buf[2] + buf[3])
	for ; i < n; i++ {
		sum += vals[i]
	}
	archsimd.ClearAVXUpperBits()
	return sum, int64(n)
}

func hashInt64DenseSIMD(vals []int64, hashesOut []uint64) {
	if !archsimd.X86.AVX2() {
		hashInt64DenseScalar(vals, hashesOut)
		return
	}
	n := len(vals)
	seedA := archsimd.BroadcastUint64x4(hashSeedA)
	seedB := archsimd.BroadcastUint64x4(hashSeedB)
	seedC := archsimd.BroadcastUint64x4(hashSeedC)

	i := 0
	for ; i+8 <= n; i += 8 {
		vw := vals[i : i+8 : i+8]
		hw := hashesOut[i : i+8 : i+8]
		v0 := archsimd.LoadInt64x4(vw[0:4]).ToBits()
		v1 := archsimd.LoadInt64x4(vw[4:8]).ToBits()
		p0 := archsimd.LoadUint64x4(hw[0:4])
		p1 := archsimd.LoadUint64x4(hw[4:8])

		x0 := p0.Xor(v0.Add(seedA).Add(p0.ShiftAllLeft(6)).Add(p0.ShiftAllRight(2)))
		x1 := p1.Xor(v1.Add(seedA).Add(p1.ShiftAllLeft(6)).Add(p1.ShiftAllRight(2)))

		x0 = x0.Xor(x0.ShiftAllRight(30)).Add(seedB)
		x1 = x1.Xor(x1.ShiftAllRight(30)).Add(seedB)

		x0 = x0.Xor(x0.ShiftAllRight(27))
		x1 = x1.Xor(x1.ShiftAllRight(27))

		x0 = x0.Add(x0.ShiftAllLeft(13).Xor(seedC))
		x1 = x1.Add(x1.ShiftAllLeft(13).Xor(seedC))

		x0 = x0.Xor(x0.ShiftAllRight(31))
		x1 = x1.Xor(x1.ShiftAllRight(31))

		x0.Store(hw[0:4])
		x1.Store(hw[4:8])
	}
	for ; i < n; i++ {
		hashesOut[i] = mixHash64(hashesOut[i], uint64(vals[i]))
	}
	archsimd.ClearAVXUpperBits()
}

// analyzeInt64StatsDense uses pure AVX2 (VPCMPGTQ, VPCMPEQQ, VPSUBQ, VPAND, VPANDN, VPOR).
func analyzeInt64StatsDense(vals []int64) (minV, maxV, deltaMin, deltaMax int64, runs int) {
	n := len(vals)
	if !archsimd.X86.AVX2() || n < 10 {
		return analyzeInt64StatsDenseScalar(vals)
	}
	vMin := archsimd.BroadcastInt64x4(vals[0])
	vMax := vMin
	d0 := int64(uint64(vals[1]) - uint64(vals[0]))
	dMin := archsimd.BroadcastInt64x4(d0)
	dMax := dMin
	runs = 1

	i := 1
	for ; i+4 <= n; i += 4 {
		c := archsimd.LoadInt64x4(vals[i : i+4])
		p := archsimd.LoadInt64x4(vals[i-1 : i+3])

		gtMin := vMin.Greater(c).ToInt64x4()
		vMin = c.And(gtMin).Or(vMin.AndNot(gtMin))

		gtMax := c.Greater(vMax).ToInt64x4()
		vMax = c.And(gtMax).Or(vMax.AndNot(gtMax))

		diff := c.Sub(p)
		gtDMin := dMin.Greater(diff).ToInt64x4()
		dMin = diff.And(gtDMin).Or(dMin.AndNot(gtDMin))

		gtDMax := diff.Greater(dMax).ToInt64x4()
		dMax = diff.And(gtDMax).Or(dMax.AndNot(gtDMax))

		eqBits := c.Equal(p).ToBits()
		runs += bits.OnesCount8((^eqBits) & 0xF)
	}

	var vMinBuf, vMaxBuf, dMinBuf, dMaxBuf [4]int64
	vMin.StoreArray(&vMinBuf)
	vMax.StoreArray(&vMaxBuf)
	dMin.StoreArray(&dMinBuf)
	dMax.StoreArray(&dMaxBuf)

	minV, maxV = vMinBuf[0], vMaxBuf[0]
	deltaMin, deltaMax = dMinBuf[0], dMaxBuf[0]
	for k := 1; k < 4; k++ {
		if vMinBuf[k] < minV {
			minV = vMinBuf[k]
		}
		if vMaxBuf[k] > maxV {
			maxV = vMaxBuf[k]
		}
		if dMinBuf[k] < deltaMin {
			deltaMin = dMinBuf[k]
		}
		if dMaxBuf[k] > deltaMax {
			deltaMax = dMaxBuf[k]
		}
	}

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
	archsimd.ClearAVXUpperBits()
	return minV, maxV, deltaMin, deltaMax, runs
}

// forShuffle holds, for one width, how to bring eight consecutive packed values
// to the 64-bit lanes of two vectors: where each half's two loads start, which
// bytes each lane takes from its load, and how far to shift them.
type forShuffle struct {
	at    [4]int
	bytes [2][32]int8
	shift [2][4]uint64
}

// forShuffles covers every width whose values span at most 8 bytes at any bit
// offset, which are also those whose pairs span at most 16.
var forShuffles = func() (t [58]forShuffle) {
	for width := 1; width < len(t); width++ {
		s := &t[width]
		for v := range 8 {
			half, lane := v/4, v%4
			if v%2 == 0 {
				s.at[v/2] = v * width / 8
			}
			bit := v*width - 8*s.at[v/2]
			s.shift[half][lane] = uint64(bit % 8)
			for b := range 8 {
				s.bytes[half][8*lane+b] = int8(bit/8 + b)
				if bit/8+b > 15 { // past the value's last byte
					s.bytes[half][8*lane+b] = -1
				}
			}
		}
	}
	return t
}()

// unpackFORInt64Shuffled unpacks groups of eight values of any width up to 57
// and returns how many values it wrote; it stops where a load would pass the
// end of packed.
func unpackFORInt64Shuffled(dst []int64, packed []byte, baseU uint64, bw int) int {
	if bw >= len(forShuffles) || !archsimd.X86.AVX2() {
		return 0
	}
	s := &forShuffles[bw]
	shuffle0, shuffle1 := archsimd.LoadInt8x32Array(&s.bytes[0]), archsimd.LoadInt8x32Array(&s.bytes[1])
	shift0, shift1 := archsimd.LoadUint64x4Array(&s.shift[0]), archsimd.LoadUint64x4Array(&s.shift[1])
	mask, base := archsimd.BroadcastUint64x4(1<<uint(bw)-1), archsimd.BroadcastUint64x4(baseU)
	i := 0
	for p := packed; i+8 <= len(dst) && s.at[3]+16 <= len(p); i, p = i+8, p[bw:] {
		d := (*[8]int64)(dst[i : i+8])
		var none archsimd.Uint8x32
		a := none.SetLo(archsimd.LoadUint8x16Array((*[16]uint8)(p[s.at[0]:]))).SetHi(archsimd.LoadUint8x16Array((*[16]uint8)(p[s.at[1]:])))
		b := none.SetLo(archsimd.LoadUint8x16Array((*[16]uint8)(p[s.at[2]:]))).SetHi(archsimd.LoadUint8x16Array((*[16]uint8)(p[s.at[3]:])))
		a.PermuteOrZeroGrouped(shuffle0).ReshapeToUint64s().ShiftRight(shift0).And(mask).Add(base).BitsToInt64().StoreArray((*[4]int64)(d[0:4]))
		b.PermuteOrZeroGrouped(shuffle1).ReshapeToUint64s().ShiftRight(shift1).And(mask).Add(base).BitsToInt64().StoreArray((*[4]int64)(d[4:8]))
	}
	archsimd.ClearAVXUpperBits()
	return i
}

func widenFORBytes(d *[16]int64, v archsimd.Uint8x16, base archsimd.Uint64x4) {
	v.ExtendLo4ToUint64().Add(base).BitsToInt64().StoreArray((*[4]int64)(d[0:4]))
	v.ConcatShiftBytesRight(v, 4).ExtendLo4ToUint64().Add(base).BitsToInt64().StoreArray((*[4]int64)(d[4:8]))
	v.ConcatShiftBytesRight(v, 8).ExtendLo4ToUint64().Add(base).BitsToInt64().StoreArray((*[4]int64)(d[8:12]))
	v.ConcatShiftBytesRight(v, 12).ExtendLo4ToUint64().Add(base).BitsToInt64().StoreArray((*[4]int64)(d[12:16]))
}

func unpackFORInt64BW4(dst []int64, packed []byte, baseU uint64) {
	if !archsimd.X86.AVX2() {
		unpackFORInt64BW4Scalar(dst, packed, baseU)
		return
	}
	n := len(dst)
	nibbles := archsimd.BroadcastUint16x8(0x0f0f)
	baseVec := archsimd.BroadcastUint64x4(baseU)
	i := 0
	for ; i+32 <= n; i += 32 {
		// Widening each byte to 16 bits leaves room for its high nibble in the
		// upper byte, so one shift and mask yield 16 values a byte apart.
		b := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i>>1 : (i>>1)+16]))
		lo, hi := b.ExtendLo8ToUint16(), b.ConcatShiftBytesRight(b, 8).ExtendLo8ToUint16()
		d := (*[32]int64)(dst[i : i+32])
		widenFORBytes((*[16]int64)(d[:16]), lo.Or(lo.ShiftAllLeft(4)).And(nibbles).ReshapeToUint8s(), baseVec)
		widenFORBytes((*[16]int64)(d[16:]), hi.Or(hi.ShiftAllLeft(4)).And(nibbles).ReshapeToUint8s(), baseVec)
	}
	if i < n {
		unpackFORInt64BW4Scalar(dst[i:], packed[i>>1:], baseU)
	}
	archsimd.ClearAVXUpperBits()
}

func unpackFORInt64BW10(dst []int64, packed []byte, baseU uint64) {
	unpackFORInt64BW10Scalar(dst, packed, baseU)
}

func unpackFORInt64BW12(dst []int64, packed []byte, baseU uint64) {
	unpackFORInt64BW12Scalar(dst, packed, baseU)
}

func unpackFORInt64BW8(dst []int64, packed []byte, baseU uint64) {
	if !archsimd.X86.AVX2() {
		unpackFORInt64BW8Scalar(dst, packed, baseU)
		return
	}
	n := len(dst)
	baseVec := archsimd.BroadcastUint64x4(baseU)
	i := 0
	for ; i+16 <= n; i += 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i : i+16]))
		d := (*[16]int64)(dst[i : i+16])
		v.ExtendLo4ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[4]int64)(d[0:4]))
		v.ConcatShiftBytesRight(v, 4).ExtendLo4ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[4]int64)(d[4:8]))
		v.ConcatShiftBytesRight(v, 8).ExtendLo4ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[4]int64)(d[8:12]))
		v.ConcatShiftBytesRight(v, 12).ExtendLo4ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[4]int64)(d[12:16]))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(packed[i]))
	}
	archsimd.ClearAVXUpperBits()
}

func unpackFORInt64BW16(dst []int64, packed []byte, baseU uint64) {
	if !archsimd.X86.AVX2() {
		unpackFORInt64BW16Scalar(dst, packed, baseU)
		return
	}
	n := len(dst)
	baseVec := archsimd.BroadcastUint64x4(baseU)
	i := 0
	for ; i+8 <= n; i += 8 {
		raw := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i*2 : i*2+16]))
		d := (*[8]int64)(dst[i : i+8])
		raw.ReshapeToUint16s().ExtendLo4ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[4]int64)(d[0:4]))
		raw.ConcatShiftBytesRight(raw, 8).ReshapeToUint16s().ExtendLo4ToUint64().Add(baseVec).BitsToInt64().StoreArray((*[4]int64)(d[4:8]))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(binary.LittleEndian.Uint16(packed[i*2:i*2+2])))
	}
	archsimd.ClearAVXUpperBits()
}

func unpackFORInt64BW32(dst []int64, packed []byte, baseU uint64) {
	if !archsimd.X86.AVX2() {
		unpackFORInt64BW32Scalar(dst, packed, baseU)
		return
	}
	n := len(dst)
	baseVec := archsimd.BroadcastUint64x4(baseU)
	i := 0
	for ; i+4 <= n; i += 4 {
		u := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i*4 : i*4+16])).ReshapeToUint32s()
		u.ExtendToUint64().Add(baseVec).BitsToInt64().StoreArray((*[4]int64)(dst[i : i+4]))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(binary.LittleEndian.Uint32(packed[i*4:i*4+4])))
	}
	archsimd.ClearAVXUpperBits()
}

func unpackUint32BW4(dst []uint32, packed []byte) {
	if !archsimd.X86.AVX2() {
		unpackUint32BW4Scalar(dst, packed)
		return
	}
	n := len(dst)
	mask0f := archsimd.BroadcastUint32x4(0x0f)
	i := 0
	for ; i+32 <= n; i += 32 {
		b := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i>>1 : (i>>1)+16]))
		d := (*[32]uint32)(dst[i : i+32])

		v0 := b.ExtendLo4ToUint32()
		lo0 := v0.And(mask0f)
		hi0 := v0.ShiftAllRight(4)
		lo0.InterleaveLo(hi0).StoreArray((*[4]uint32)(d[0:4]))
		lo0.InterleaveHi(hi0).StoreArray((*[4]uint32)(d[4:8]))

		v1 := b.ConcatShiftBytesRight(b, 4).ExtendLo4ToUint32()
		lo1 := v1.And(mask0f)
		hi1 := v1.ShiftAllRight(4)
		lo1.InterleaveLo(hi1).StoreArray((*[4]uint32)(d[8:12]))
		lo1.InterleaveHi(hi1).StoreArray((*[4]uint32)(d[12:16]))

		v2 := b.ConcatShiftBytesRight(b, 8).ExtendLo4ToUint32()
		lo2 := v2.And(mask0f)
		hi2 := v2.ShiftAllRight(4)
		lo2.InterleaveLo(hi2).StoreArray((*[4]uint32)(d[16:20]))
		lo2.InterleaveHi(hi2).StoreArray((*[4]uint32)(d[20:24]))

		v3 := b.ConcatShiftBytesRight(b, 12).ExtendLo4ToUint32()
		lo3 := v3.And(mask0f)
		hi3 := v3.ShiftAllRight(4)
		lo3.InterleaveLo(hi3).StoreArray((*[4]uint32)(d[24:28]))
		lo3.InterleaveHi(hi3).StoreArray((*[4]uint32)(d[28:32]))
	}
	if i < n {
		unpackUint32BW4Scalar(dst[i:], packed[i>>1:])
	}
}

func unpackUint32BW8(dst []uint32, packed []byte) {
	if !archsimd.X86.AVX2() {
		unpackUint32BW8Scalar(dst, packed)
		return
	}
	n := len(dst)
	i := 0
	for ; i+16 <= n; i += 16 {
		b := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i : i+16]))
		d := (*[16]uint32)(dst[i : i+16])
		b.ExtendLo8ToUint32().StoreArray((*[8]uint32)(d[0:8]))
		b.ConcatShiftBytesRight(b, 8).ExtendLo8ToUint32().StoreArray((*[8]uint32)(d[8:16]))
	}
	for ; i < n; i++ {
		dst[i] = uint32(packed[i])
	}
	archsimd.ClearAVXUpperBits()
}

func unpackUint32BW16(dst []uint32, packed []byte) {
	if !archsimd.X86.AVX2() {
		unpackUint32BW16Scalar(dst, packed)
		return
	}
	n := len(dst)
	i := 0
	for ; i+8 <= n; i += 8 {
		w := archsimd.LoadUint8x16Array((*[16]uint8)(packed[i*2 : i*2+16])).ReshapeToUint16s()
		w.ExtendToUint32().StoreArray((*[8]uint32)(dst[i : i+8]))
	}
	for ; i < n; i++ {
		dst[i] = uint32(binary.LittleEndian.Uint16(packed[i*2 : i*2+2]))
	}
	archsimd.ClearAVXUpperBits()
}

func maxUint32Slice(vals []uint32) uint32 {
	n := len(vals)
	if !archsimd.X86.AVX2() || n < 16 {
		return maxUint32SliceScalar(vals)
	}
	m0 := archsimd.LoadUint32x8(vals[0:8])
	m1 := archsimd.LoadUint32x8(vals[8:16])
	i := 16
	for ; i+16 <= n; i += 16 {
		m0 = m0.Max(archsimd.LoadUint32x8(vals[i : i+8]))
		m1 = m1.Max(archsimd.LoadUint32x8(vals[i+8 : i+16]))
	}
	var buf [8]uint32
	m0.Max(m1).StoreArray(&buf)
	mx := buf[0]
	for k := 1; k < 8; k++ {
		if buf[k] > mx {
			mx = buf[k]
		}
	}
	for ; i < n; i++ {
		if vals[i] > mx {
			mx = vals[i]
		}
	}
	archsimd.ClearAVXUpperBits()
	return mx
}

func filterDictCodeRangeDense(col *Column, lo, hi uint32, selOut []uint16) []uint16 {
	return filterDictCodeRangeDenseScalar(col, lo, hi, selOut)
}

func filterDictCodeIn4Dense(col *Column, c0, c1, c2, c3 uint32, selOut []uint16) []uint16 {
	return filterDictCodeIn4DenseScalar(col, c0, c1, c2, c3, selOut)
}

func sumInt64ByDictBitsetDense(codes []uint32, vals []int64, mask []uint64) (sum int64, count int64, overflow bool) {
	return sumInt64ByDictBitsetDenseScalar(codes, vals, mask)
}
