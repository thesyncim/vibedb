//go:build goexperiment.simd && arm64

package query

import "simd/archsimd"

func countInt64Order(vals []int64, op Op, target int64) int64 {
	n := len(vals)
	if n < 8 {
		return countInt64OrderScalar(vals, op, target)
	}
	tgt := archsimd.BroadcastInt64x2(target)
	acc0 := archsimd.BroadcastInt64x2(0)
	acc1 := archsimd.BroadcastInt64x2(0)
	acc2 := archsimd.BroadcastInt64x2(0)
	acc3 := archsimd.BroadcastInt64x2(0)
	i := 0
	switch op {
	case Eq:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			acc0 = acc0.Sub(archsimd.LoadInt64x2(w[0:2]).Equal(tgt).ToInt64x2())
			acc1 = acc1.Sub(archsimd.LoadInt64x2(w[2:4]).Equal(tgt).ToInt64x2())
			acc2 = acc2.Sub(archsimd.LoadInt64x2(w[4:6]).Equal(tgt).ToInt64x2())
			acc3 = acc3.Sub(archsimd.LoadInt64x2(w[6:8]).Equal(tgt).ToInt64x2())
		}
	case Ne:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			acc0 = acc0.Sub(archsimd.LoadInt64x2(w[0:2]).NotEqual(tgt).ToInt64x2())
			acc1 = acc1.Sub(archsimd.LoadInt64x2(w[2:4]).NotEqual(tgt).ToInt64x2())
			acc2 = acc2.Sub(archsimd.LoadInt64x2(w[4:6]).NotEqual(tgt).ToInt64x2())
			acc3 = acc3.Sub(archsimd.LoadInt64x2(w[6:8]).NotEqual(tgt).ToInt64x2())
		}
	case Lt:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			acc0 = acc0.Sub(archsimd.LoadInt64x2(w[0:2]).Less(tgt).ToInt64x2())
			acc1 = acc1.Sub(archsimd.LoadInt64x2(w[2:4]).Less(tgt).ToInt64x2())
			acc2 = acc2.Sub(archsimd.LoadInt64x2(w[4:6]).Less(tgt).ToInt64x2())
			acc3 = acc3.Sub(archsimd.LoadInt64x2(w[6:8]).Less(tgt).ToInt64x2())
		}
	case Le:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			acc0 = acc0.Sub(archsimd.LoadInt64x2(w[0:2]).LessEqual(tgt).ToInt64x2())
			acc1 = acc1.Sub(archsimd.LoadInt64x2(w[2:4]).LessEqual(tgt).ToInt64x2())
			acc2 = acc2.Sub(archsimd.LoadInt64x2(w[4:6]).LessEqual(tgt).ToInt64x2())
			acc3 = acc3.Sub(archsimd.LoadInt64x2(w[6:8]).LessEqual(tgt).ToInt64x2())
		}
	case Gt:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			acc0 = acc0.Sub(archsimd.LoadInt64x2(w[0:2]).Greater(tgt).ToInt64x2())
			acc1 = acc1.Sub(archsimd.LoadInt64x2(w[2:4]).Greater(tgt).ToInt64x2())
			acc2 = acc2.Sub(archsimd.LoadInt64x2(w[4:6]).Greater(tgt).ToInt64x2())
			acc3 = acc3.Sub(archsimd.LoadInt64x2(w[6:8]).Greater(tgt).ToInt64x2())
		}
	case Ge:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			acc0 = acc0.Sub(archsimd.LoadInt64x2(w[0:2]).GreaterEqual(tgt).ToInt64x2())
			acc1 = acc1.Sub(archsimd.LoadInt64x2(w[2:4]).GreaterEqual(tgt).ToInt64x2())
			acc2 = acc2.Sub(archsimd.LoadInt64x2(w[4:6]).GreaterEqual(tgt).ToInt64x2())
			acc3 = acc3.Sub(archsimd.LoadInt64x2(w[6:8]).GreaterEqual(tgt).ToInt64x2())
		}
	default:
		return 0
	}
	acc := acc0.Add(acc1).Add(acc2.Add(acc3))
	count := acc.GetElem(0) + acc.GetElem(1)
	if i < n {
		count += countInt64OrderScalar(vals[i:], op, target)
	}
	return count
}

func countInt64Interval(vals []int64, lower, upper int64, upperUnbounded bool) int64 {
	if upperUnbounded {
		return countInt64Order(vals, Ge, lower)
	}
	if lower >= upper {
		return 0
	}
	n := len(vals)
	if n < 8 {
		return countInt64IntervalScalar(vals, lower, upper, false)
	}
	span := uint64(upper-1) - uint64(lower)
	const signBit = uint64(1) << 63
	vLower := archsimd.BroadcastInt64x2(lower)
	vSign := archsimd.BroadcastInt64x2(-1 << 63)
	vSpan := archsimd.BroadcastInt64x2(int64(span ^ signBit))
	acc0 := archsimd.BroadcastInt64x2(0)
	acc1 := archsimd.BroadcastInt64x2(0)
	acc2 := archsimd.BroadcastInt64x2(0)
	acc3 := archsimd.BroadcastInt64x2(0)
	i := 0
	for ; i+8 <= n; i += 8 {
		w := vals[i : i+8 : i+8]
		acc0 = acc0.Sub(archsimd.LoadInt64x2(w[0:2]).Sub(vLower).Xor(vSign).LessEqual(vSpan).ToInt64x2())
		acc1 = acc1.Sub(archsimd.LoadInt64x2(w[2:4]).Sub(vLower).Xor(vSign).LessEqual(vSpan).ToInt64x2())
		acc2 = acc2.Sub(archsimd.LoadInt64x2(w[4:6]).Sub(vLower).Xor(vSign).LessEqual(vSpan).ToInt64x2())
		acc3 = acc3.Sub(archsimd.LoadInt64x2(w[6:8]).Sub(vLower).Xor(vSign).LessEqual(vSpan).ToInt64x2())
	}
	acc := acc0.Add(acc1).Add(acc2.Add(acc3))
	count := acc.GetElem(0) + acc.GetElem(1)
	if i < n {
		count += countInt64IntervalScalar(vals[i:], lower, upper, false)
	}
	return count
}
