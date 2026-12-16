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
	start := len(dst)
	dst = slices.Grow(dst, n)[:start+n]
	i := 0
	for ; i <= n-4; i += 4 {
		a := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i])))
		b := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i+1])))
		c := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i+2])))
		d := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Pointer(&edges[i+3])))
		a.ConcatEven(b).ConcatEven(c.ConcatEven(d)).StoreArray((*[4]uint32)(unsafe.Pointer(&dst[start+i])))
	}
	for ; i < n; i++ {
		dst[start+i] = NodeID(edges[i].Target)
	}
	return dst
}
