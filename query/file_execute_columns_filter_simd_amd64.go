//go:build goexperiment.simd && amd64

package query

import "simd/archsimd"

func sumInt64x4(v archsimd.Int64x4) int64 {
	var buf [4]int64
	v.StoreArray(&buf)
	return buf[0] + buf[1] + buf[2] + buf[3]
}

func countInt64Order(vals []int64, op Op, target int64) int64 {
	if !archsimd.X86.AVX2() || len(vals) < 8 {
		return countInt64OrderScalar(vals, op, target)
	}
	n := len(vals)
	tgt := archsimd.BroadcastInt64x4(target)
	acc0 := archsimd.BroadcastInt64x4(0)
	acc1 := archsimd.BroadcastInt64x4(0)
	i := 0
	// Use only AVX2 VPCMPEQQ (Equal) and VPCMPGTQ (Greater) — zero EVEX/AVX-512.
	switch op {
	case Eq:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			acc0 = acc0.Sub(archsimd.LoadInt64x4(w[0:4]).Equal(tgt).ToInt64x4())
			acc1 = acc1.Sub(archsimd.LoadInt64x4(w[4:8]).Equal(tgt).ToInt64x4())
		}
	case Ne:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			acc0 = acc0.Add(archsimd.LoadInt64x4(w[0:4]).Equal(tgt).ToInt64x4())
			acc1 = acc1.Add(archsimd.LoadInt64x4(w[4:8]).Equal(tgt).ToInt64x4())
		}
		result := int64(i) + sumInt64x4(acc0.Add(acc1)) + countInt64OrderScalar(vals[i:], op, target)
		archsimd.ClearAVXUpperBits()
		return result
	case Gt:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			acc0 = acc0.Sub(archsimd.LoadInt64x4(w[0:4]).Greater(tgt).ToInt64x4())
			acc1 = acc1.Sub(archsimd.LoadInt64x4(w[4:8]).Greater(tgt).ToInt64x4())
		}
	case Lt:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			acc0 = acc0.Sub(tgt.Greater(archsimd.LoadInt64x4(w[0:4])).ToInt64x4())
			acc1 = acc1.Sub(tgt.Greater(archsimd.LoadInt64x4(w[4:8])).ToInt64x4())
		}
	case Le:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			acc0 = acc0.Add(archsimd.LoadInt64x4(w[0:4]).Greater(tgt).ToInt64x4())
			acc1 = acc1.Add(archsimd.LoadInt64x4(w[4:8]).Greater(tgt).ToInt64x4())
		}
		result := int64(i) + sumInt64x4(acc0.Add(acc1)) + countInt64OrderScalar(vals[i:], op, target)
		archsimd.ClearAVXUpperBits()
		return result
	case Ge:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			acc0 = acc0.Add(tgt.Greater(archsimd.LoadInt64x4(w[0:4])).ToInt64x4())
			acc1 = acc1.Add(tgt.Greater(archsimd.LoadInt64x4(w[4:8])).ToInt64x4())
		}
		result := int64(i) + sumInt64x4(acc0.Add(acc1)) + countInt64OrderScalar(vals[i:], op, target)
		archsimd.ClearAVXUpperBits()
		return result
	default:
		archsimd.ClearAVXUpperBits()
		return 0
	}
	count := sumInt64x4(acc0.Add(acc1))
	if i < n {
		count += countInt64OrderScalar(vals[i:], op, target)
	}
	archsimd.ClearAVXUpperBits()
	return count
}

func countInt64Interval(vals []int64, lower, upper int64, upperUnbounded bool) int64 {
	if upperUnbounded {
		return countInt64Order(vals, Ge, lower)
	}
	if lower >= upper {
		return 0
	}
	if !archsimd.X86.AVX2() || len(vals) < 8 {
		return countInt64IntervalScalar(vals, lower, upper, false)
	}
	n := len(vals)
	span := uint64(upper-1) - uint64(lower)
	const signBit = uint64(1) << 63
	vLower := archsimd.BroadcastInt64x4(lower)
	vSign := archsimd.BroadcastInt64x4(-1 << 63)
	vSpan := archsimd.BroadcastInt64x4(int64(span ^ signBit))
	acc0 := archsimd.BroadcastInt64x4(0)
	acc1 := archsimd.BroadcastInt64x4(0)
	i := 0
	for ; i+8 <= n; i += 8 {
		w := vals[i : i+8 : i+8]
		s0 := archsimd.LoadInt64x4(w[0:4]).Sub(vLower).Xor(vSign)
		s1 := archsimd.LoadInt64x4(w[4:8]).Sub(vLower).Xor(vSign)
		// Matches iff !(s > vSpan); Greater yields -1 for misses, so Add subtracts misses.
		acc0 = acc0.Add(s0.Greater(vSpan).ToInt64x4())
		acc1 = acc1.Add(s1.Greater(vSpan).ToInt64x4())
	}
	result := int64(i) + sumInt64x4(acc0.Add(acc1)) + countInt64IntervalScalar(vals[i:], lower, upper, false)
	archsimd.ClearAVXUpperBits()
	return result
}
