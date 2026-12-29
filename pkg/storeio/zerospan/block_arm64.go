//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package zerospan

import "simd/archsimd"

type block [64]byte

func (p *block) zero() bool {
	a := archsimd.LoadUint8x16Array((*[16]byte)(p[:16]))
	b := archsimd.LoadUint8x16Array((*[16]byte)(p[16:32]))
	c := archsimd.LoadUint8x16Array((*[16]byte)(p[32:48]))
	d := archsimd.LoadUint8x16Array((*[16]byte)(p[48:]))
	w := a.Or(b).Or(c.Or(d)).ReshapeToUint64s()
	return w.GetElem(0)|w.GetElem(1) == 0
}
