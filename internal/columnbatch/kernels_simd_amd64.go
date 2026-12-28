//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package columnbatch

import (
	"math"
	"math/bits"
	"simd/archsimd"
)

var avxSeq07 = [8]uint16{0, 1, 2, 3, 4, 5, 6, 7}

func (col *Column) filterInt64Dense(op CompareOp, target int64, selOut []uint16) []uint16 {
	if !archsimd.X86.AVX2() {
		return col.filterInt64DenseScalar(op, target, selOut)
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

func (col *Column) filterFloat64Dense(op CompareOp, target float64, selOut []uint16) []uint16 {
	if !archsimd.X86.AVX2() || math.IsNaN(target) {
		return col.filterFloat64DenseScalar(op, target, selOut)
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

func (col *Column) filterDictCodeSingleDense(code uint32, selOut []uint16) []uint16 {
	if !archsimd.X86.AVX2() {
		return col.filterDictCodeSingleDenseScalar(code, selOut)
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

func (col *Column) filterDictCodeDualDense(c0, c1 uint32, selOut []uint16) []uint16 {
	if !archsimd.X86.AVX2() {
		return col.filterDictCodeDualDenseScalar(c0, c1, selOut)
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
func (col *Column) sumInt64Dense() (sum int64, count int64, overflow bool) {
	if !archsimd.X86.AVX2() || col.hasNulls {
		return col.sumInt64DenseScalar()
	}
	vals := col.I64[:col.Rows]
	n := len(vals)
	if n < 8 || n > MaxBatchRows {
		return col.sumInt64DenseScalar()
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
		return col.sumInt64DenseScalar()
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
func (col *Column) minMaxInt64Dense() (minVal, maxVal int64, count int64) {
	if !archsimd.X86.AVX2() || col.hasNulls {
		return col.minMaxInt64DenseScalar()
	}
	vals := col.I64[:col.Rows]
	n := len(vals)
	if n < 8 {
		return col.minMaxInt64DenseScalar()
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

func (col *Column) sumFloat64Dense() (sum float64, count int64) {
	if !archsimd.X86.AVX2() || col.hasNulls {
		return col.sumFloat64DenseScalar()
	}
	vals := col.F64[:col.Rows]
	n := len(vals)
	if n < 8 {
		return col.sumFloat64DenseScalar()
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

func (col *Column) filterDictCodeRangeDense(lo, hi uint32, selOut []uint16) []uint16 {
	return col.filterDictCodeRangeDenseScalar(lo, hi, selOut)
}

func (col *Column) filterDictCodeIn4Dense(c0, c1, c2, c3 uint32, selOut []uint16) []uint16 {
	return col.filterDictCodeIn4DenseScalar(c0, c1, c2, c3, selOut)
}

func sumInt64ByDictBitsetDense(codes []uint32, vals []int64, mask []uint64) (sum int64, count int64, overflow bool) {
	return sumInt64ByDictBitsetDenseScalar(codes, vals, mask)
}
