//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package graph

import (
	"simd/archsimd"
	"slices"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/vgraph"
)

// A CSREdge is four pointer-free words with target first. Two stages of
// UZP1 extract four targets from four complete records. Both views stay
// within their original slices and the shard never aliases caller output.
func appendTargets(dst []NodeID, edges []vgraph.CSREdge) []NodeID {
	const words = unsafe.Sizeof(vgraph.CSREdge{}) / 4
	var _ [4]uint32 = [words]uint32{}
	var _ [0]byte = [unsafe.Offsetof(vgraph.CSREdge{}.Target)]byte{}
	n := len(edges)
	if n == 0 {
		return dst
	}
	start := len(dst)
	if cap(dst)-start < n {
		dst = slices.Grow(dst, n)
	}
	dst = dst[:start+n]
	out := dst[start:]
	i := 0
	for ; i <= n-8; i += 8 {
		a0 := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i])))
		b0 := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i+1])))
		c0 := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i+2])))
		d0 := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i+3])))
		a1 := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i+4])))
		b1 := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i+5])))
		c1 := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i+6])))
		d1 := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i+7])))
		a0.ConcatEven(b0).ConcatEven(c0.ConcatEven(d0)).StoreArray((*[4]uint32)(unsafe.Pointer(&out[i])))
		a1.ConcatEven(b1).ConcatEven(c1.ConcatEven(d1)).StoreArray((*[4]uint32)(unsafe.Pointer(&out[i+4])))
	}
	for ; i <= n-4; i += 4 {
		a := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i])))
		b := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i+1])))
		c := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i+2])))
		d := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i+3])))
		a.ConcatEven(b).ConcatEven(c.ConcatEven(d)).StoreArray((*[4]uint32)(unsafe.Pointer(&out[i])))
	}
	for ; i < n; i++ {
		out[i] = NodeID(edges[i].Target)
	}
	return dst
}
