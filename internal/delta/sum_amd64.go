//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package delta

import "simd/archsimd"

func sumVisible(values []uint64) uint64 {
	if !archsimd.X86.AVX2() {
		return sumVisibleScalar(values)
	}
	// Independent accumulators hide add latency on full leaves and clean blocks.
	var a, b, c, d archsimd.Uint64x4
	i := 0
	for ; i <= len(values)-16; i += 16 {
		a = a.Add(archsimd.LoadUint64x4(values[i:]))
		b = b.Add(archsimd.LoadUint64x4(values[i+4:]))
		c = c.Add(archsimd.LoadUint64x4(values[i+8:]))
		d = d.Add(archsimd.LoadUint64x4(values[i+12:]))
	}
	var lanes [4]uint64
	a.Add(b).Add(c.Add(d)).Store(lanes[:])
	archsimd.ClearAVXUpperBits()
	return lanes[0] + lanes[1] + lanes[2] + lanes[3] + sumVisibleScalar(values[i:])
}
