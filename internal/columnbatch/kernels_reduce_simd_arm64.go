//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package columnbatch

import (
	"simd/archsimd"
)

// sumInt64Dense uses NEON 4x-unrolled Int64x2 accumulation with native ABS
// magnitude tracking. Because n <= MaxBatchRows (4096 = 2^12), if all values
// satisfy |v| < 2^50 (orAcc >> 50 == 0; note Abs(MinInt64) == MinInt64 has bit
// 63 set so it also triggers fallback), signed overflow is mathematically
// impossible. Otherwise it falls back to exact checked scalar.
func (col *Column) sumInt64Dense() (sum int64, count int64, overflow bool) {
	if col.hasNulls {
		return col.sumInt64DenseScalar()
	}
	vals := col.I64[:col.Rows]
	n := len(vals)
	if n < 8 || n > MaxBatchRows {
		return col.sumInt64DenseScalar()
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
		return col.sumInt64DenseScalar()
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

func (col *Column) minMaxInt64Dense() (minVal, maxVal int64, count int64) {
	if col.hasNulls {
		return col.minMaxInt64DenseScalar()
	}
	vals := col.I64[:col.Rows]
	n := len(vals)
	if n < 8 {
		return col.minMaxInt64DenseScalar()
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
		vMin0, vMax0 = a.IfElse(a.Less(vMin0), vMin0), a.IfElse(a.Greater(vMax0), vMax0)
		vMin1, vMax1 = b.IfElse(b.Less(vMin1), vMin1), b.IfElse(b.Greater(vMax1), vMax1)
		vMin2, vMax2 = c.IfElse(c.Less(vMin2), vMin2), c.IfElse(c.Greater(vMax2), vMax2)
		vMin3, vMax3 = d.IfElse(d.Less(vMin3), vMin3), d.IfElse(d.Greater(vMax3), vMax3)
	}
	vMin01 := vMin0.IfElse(vMin0.Less(vMin1), vMin1)
	vMin23 := vMin2.IfElse(vMin2.Less(vMin3), vMin3)
	vMin := vMin01.IfElse(vMin01.Less(vMin23), vMin23)
	vMax01 := vMax0.IfElse(vMax0.Greater(vMax1), vMax1)
	vMax23 := vMax2.IfElse(vMax2.Greater(vMax3), vMax3)
	vMax := vMax01.IfElse(vMax01.Greater(vMax23), vMax23)
	minVal = min(vMin.GetElem(0), vMin.GetElem(1))
	maxVal = max(vMax.GetElem(0), vMax.GetElem(1))
	for ; i < n; i++ {
		minVal = min(minVal, vals[i])
		maxVal = max(maxVal, vals[i])
	}
	return minVal, maxVal, int64(n)
}

func (col *Column) sumFloat64Dense() (sum float64, count int64) {
	if col.hasNulls {
		return col.sumFloat64DenseScalar()
	}
	vals := col.F64[:col.Rows]
	n := len(vals)
	if n < 8 {
		return col.sumFloat64DenseScalar()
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

func mixHashVec2(p, v, seedA, seedB, seedC archsimd.Uint64x2) archsimd.Uint64x2 {
	x := p.Xor(v.Add(seedA).Add(p.ShiftAllLeft(6)).Add(p.ShiftAllRight(2)))
	x = x.Xor(x.ShiftAllRight(30)).Add(seedB)
	x = x.Xor(x.ShiftAllRight(27))
	x = x.Add(x.ShiftAllLeft(13).Xor(seedC))
	return x.Xor(x.ShiftAllRight(31))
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
		for k := 0; k < 8; k += 2 {
			v := archsimd.LoadInt64x2Array((*[2]int64)(vw[k : k+2])).ToBits()
			p := archsimd.LoadUint64x2Array((*[2]uint64)(hw[k : k+2]))
			mixHashVec2(p, v, seedA, seedB, seedC).StoreArray((*[2]uint64)(hw[k : k+2]))
		}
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
	return finishInt64StatsTail(vals, i, minV, maxV, deltaMin, deltaMax, runs)
}

func sumInt64ByDictBitsetDense(codes []uint32, vals []int64, mask []uint64) (sum int64, count int64, overflow bool) {
	return sumInt64ByDictBitsetDenseScalar(codes, vals, mask)
}
