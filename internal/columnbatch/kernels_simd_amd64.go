//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package columnbatch

import (
	"math"
	"math/bits"
	"simd/archsimd"
)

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

	i := 0
	for ; i+4 <= n; i += 4 {
		v := archsimd.LoadInt64x4(vals[i : i+4])
		// Use ONLY AVX2 VPCMPEQQ (Equal) and VPCMPGTQ (Greater) — zero EVEX/AVX-512.
		var mask uint8
		switch op {
		case OpEQ:
			mask = v.Equal(tgt).ToBits()
		case OpNE:
			mask = (^v.Equal(tgt).ToBits()) & 0xF
		case OpGT:
			mask = v.Greater(tgt).ToBits()
		case OpLT:
			mask = tgt.Greater(v).ToBits()
		case OpGE:
			mask = (^tgt.Greater(v).ToBits()) & 0xF
		case OpLE:
			mask = (^v.Greater(tgt).ToBits()) & 0xF
		}
		if hasNulls {
			nullBits := uint8((nulls[i>>6] >> (uint(i) & 63)) & 0xF)
			mask &^= nullBits
		}
		for mask != 0 {
			tz := bits.TrailingZeros8(mask)
			dst[pos] = uint16(i + tz)
			pos++
			mask &= mask - 1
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

	i := 0
	for ; i+4 <= n; i += 4 {
		v := archsimd.LoadFloat64x4(vals[i : i+4])
		var mask uint8
		switch op {
		case OpEQ:
			mask = v.Equal(tgt).ToBits()
		case OpNE:
			mask = v.NotEqual(tgt).ToBits()
		case OpLT:
			mask = v.Less(tgt).ToBits()
		case OpLE:
			mask = v.LessEqual(tgt).ToBits()
		case OpGT:
			mask = v.Greater(tgt).ToBits()
		case OpGE:
			mask = v.GreaterEqual(tgt).ToBits()
		}
		if hasNulls {
			nullBits := uint8((nulls[i>>6] >> (uint(i) & 63)) & 0xF)
			mask &^= nullBits
		}
		for mask != 0 {
			tz := bits.TrailingZeros8(mask)
			dst[pos] = uint16(i + tz)
			pos++
			mask &= mask - 1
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
		v0 := archsimd.LoadInt64x4(vals[i : i+4])
		v1 := archsimd.LoadInt64x4(vals[i+4 : i+8])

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
			return 0, count, true
		}
		count++
	}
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
		a := archsimd.LoadInt64x4(vals[i : i+4])
		b := archsimd.LoadInt64x4(vals[i+4 : i+8])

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
		acc0 = acc0.Add(archsimd.LoadFloat64x4(vals[i : i+4]))
		acc1 = acc1.Add(archsimd.LoadFloat64x4(vals[i+4 : i+8]))
	}
	var buf [4]float64
	acc0.Add(acc1).StoreArray(&buf)
	sum = (buf[0] + buf[1]) + (buf[2] + buf[3])
	for ; i < n; i++ {
		sum += vals[i]
	}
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
	for ; i+4 <= n; i += 4 {
		v := archsimd.LoadInt64x4(vals[i : i+4]).ToBits()
		p := archsimd.LoadUint64x4(hashesOut[i : i+4])

		x := p.Xor(v.Add(seedA).Add(p.ShiftAllLeft(6)).Add(p.ShiftAllRight(2)))
		x = x.Xor(x.ShiftAllRight(30)).Add(seedB)
		x = x.Xor(x.ShiftAllRight(27))
		x = x.Add(x.ShiftAllLeft(13).Xor(seedC))
		x = x.Xor(x.ShiftAllRight(31))

		x.Store(hashesOut[i : i+4])
	}
	for ; i < n; i++ {
		hashesOut[i] = mixHash64(hashesOut[i], uint64(vals[i]))
	}
}
