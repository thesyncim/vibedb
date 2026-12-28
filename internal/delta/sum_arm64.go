//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package delta

import "simd/archsimd"

func sumVisible(values []uint64) uint64 {
	// Independent accumulators hide add latency on full leaves and clean blocks.
	var a, b, c, d archsimd.Uint64x2
	i := 0
	for ; i <= len(values)-8; i += 8 {
		a = a.Add(archsimd.LoadUint64x2(values[i:]))
		b = b.Add(archsimd.LoadUint64x2(values[i+2:]))
		c = c.Add(archsimd.LoadUint64x2(values[i+4:]))
		d = d.Add(archsimd.LoadUint64x2(values[i+6:]))
	}
	var lanes [2]uint64
	a.Add(b).Add(c.Add(d)).Store(lanes[:])
	return lanes[0] + lanes[1] + sumVisibleScalar(values[i:])
}
