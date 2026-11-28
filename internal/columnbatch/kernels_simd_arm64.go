//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package columnbatch

import (
	"math"
	"simd/archsimd"
)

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

	i := 0
	for ; i+4 <= n; i += 4 {
		v0 := archsimd.LoadInt64x2(vals[i : i+2])
		v1 := archsimd.LoadInt64x2(vals[i+2 : i+4])
		var m0, m1 archsimd.Mask64x2
		switch op {
		case OpEQ:
			m0 = v0.Equal(tgt)
			m1 = v1.Equal(tgt)
		case OpNE:
			m0 = v0.NotEqual(tgt)
			m1 = v1.NotEqual(tgt)
		case OpLT:
			m0 = v0.Less(tgt)
			m1 = v1.Less(tgt)
		case OpLE:
			m0 = v0.LessEqual(tgt)
			m1 = v1.LessEqual(tgt)
		case OpGT:
			m0 = v0.Greater(tgt)
			m1 = v1.Greater(tgt)
		case OpGE:
			m0 = v0.GreaterEqual(tgt)
			m1 = v1.GreaterEqual(tgt)
		}
		i0 := m0.ToInt64x2()
		i1 := m1.ToInt64x2()
		a0 := i0.GetElem(0)
		a1 := i0.GetElem(1)
		a2 := i1.GetElem(0)
		a3 := i1.GetElem(1)
		if (a0 | a1 | a2 | a3) == 0 {
			continue
		}
		var nullBits uint64
		if hasNulls {
			nullBits = (nulls[i>>6] >> (uint(i) & 63)) & 0xF
		}
		if a0 != 0 && (nullBits&1) == 0 {
			dst[pos] = uint16(i)
			pos++
		}
		if a1 != 0 && (nullBits&2) == 0 {
			dst[pos] = uint16(i + 1)
			pos++
		}
		if a2 != 0 && (nullBits&4) == 0 {
			dst[pos] = uint16(i + 2)
			pos++
		}
		if a3 != 0 && (nullBits&8) == 0 {
			dst[pos] = uint16(i + 3)
			pos++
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

	i := 0
	for ; i+4 <= n; i += 4 {
		v0 := archsimd.LoadFloat64x2(vals[i : i+2])
		v1 := archsimd.LoadFloat64x2(vals[i+2 : i+4])
		var m0, m1 archsimd.Mask64x2
		switch op {
		case OpEQ:
			m0 = v0.Equal(tgt)
			m1 = v1.Equal(tgt)
		case OpNE:
			m0 = v0.NotEqual(tgt)
			m1 = v1.NotEqual(tgt)
		case OpLT:
			m0 = v0.Less(tgt)
			m1 = v1.Less(tgt)
		case OpLE:
			m0 = v0.LessEqual(tgt)
			m1 = v1.LessEqual(tgt)
		case OpGT:
			m0 = v0.Greater(tgt)
			m1 = v1.Greater(tgt)
		case OpGE:
			m0 = v0.GreaterEqual(tgt)
			m1 = v1.GreaterEqual(tgt)
		}
		i0 := m0.ToInt64x2()
		i1 := m1.ToInt64x2()
		a0 := i0.GetElem(0)
		a1 := i0.GetElem(1)
		a2 := i1.GetElem(0)
		a3 := i1.GetElem(1)
		if (a0 | a1 | a2 | a3) == 0 {
			continue
		}
		var nullBits uint64
		if hasNulls {
			nullBits = (nulls[i>>6] >> (uint(i) & 63)) & 0xF
		}
		if a0 != 0 && (nullBits&1) == 0 {
			dst[pos] = uint16(i)
			pos++
		}
		if a1 != 0 && (nullBits&2) == 0 {
			dst[pos] = uint16(i + 1)
			pos++
		}
		if a2 != 0 && (nullBits&4) == 0 {
			dst[pos] = uint16(i + 2)
			pos++
		}
		if a3 != 0 && (nullBits&8) == 0 {
			dst[pos] = uint16(i + 3)
			pos++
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

// sumInt64Dense uses NEON 2x-unrolled Int64x2 accumulation with branchless
// magnitude tracking (v ^ (v >> 63)). Because n <= MaxBatchRows (4096 = 2^12),
// if all values satisfy |v| < 2^50 (orAcc >> 50 == 0), signed overflow is
// mathematically impossible. Otherwise it falls back to exact checked scalar.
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
		v0 := archsimd.LoadInt64x2(vals[i : i+2])
		v1 := archsimd.LoadInt64x2(vals[i+2 : i+4])
		v2 := archsimd.LoadInt64x2(vals[i+4 : i+6])
		v3 := archsimd.LoadInt64x2(vals[i+6 : i+8])

		acc0 = acc0.Add(v0)
		acc1 = acc1.Add(v1)
		acc2 = acc2.Add(v2)
		acc3 = acc3.Add(v3)

		or0 = or0.Or(v0.Xor(v0.ShiftAllRight(63))).Or(v1.Xor(v1.ShiftAllRight(63)))
		or1 = or1.Or(v2.Xor(v2.ShiftAllRight(63))).Or(v3.Xor(v3.ShiftAllRight(63)))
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
	if n < 4 {
		return minMaxInt64DenseScalar(col)
	}

	vMin0 := archsimd.LoadInt64x2(vals[0:2])
	vMax0 := vMin0
	vMin1 := archsimd.LoadInt64x2(vals[2:4])
	vMax1 := vMin1

	i := 4
	for ; i+4 <= n; i += 4 {
		a := archsimd.LoadInt64x2(vals[i : i+2])
		b := archsimd.LoadInt64x2(vals[i+2 : i+4])

		vMin0 = a.IfElse(a.Less(vMin0), vMin0)
		vMax0 = a.IfElse(a.Greater(vMax0), vMax0)
		vMin1 = b.IfElse(b.Less(vMin1), vMin1)
		vMax1 = b.IfElse(b.Greater(vMax1), vMax1)
	}

	vMin := vMin0.IfElse(vMin0.Less(vMin1), vMin1)
	vMax := vMax0.IfElse(vMax0.Greater(vMax1), vMax1)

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
		acc0 = acc0.Add(archsimd.LoadFloat64x2(vals[i : i+2]))
		acc1 = acc1.Add(archsimd.LoadFloat64x2(vals[i+2 : i+4]))
		acc2 = acc2.Add(archsimd.LoadFloat64x2(vals[i+4 : i+6]))
		acc3 = acc3.Add(archsimd.LoadFloat64x2(vals[i+6 : i+8]))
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
	for ; i+4 <= n; i += 4 {
		v0 := archsimd.LoadInt64x2(vals[i : i+2]).ToBits()
		v1 := archsimd.LoadInt64x2(vals[i+2 : i+4]).ToBits()
		p0 := archsimd.LoadUint64x2(hashesOut[i : i+2])
		p1 := archsimd.LoadUint64x2(hashesOut[i+2 : i+4])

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

		x0.Store(hashesOut[i : i+2])
		x1.Store(hashesOut[i+2 : i+4])
	}
	for ; i < n; i++ {
		hashesOut[i] = mixHash64(hashesOut[i], uint64(vals[i]))
	}
}
