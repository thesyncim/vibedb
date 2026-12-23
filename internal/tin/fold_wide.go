//go:build go1.27 && !go1.28 && goexperiment.simd && (amd64 || arm64)

package tin

import (
	"simd/archsimd"
	"unsafe"
)

// Pre-broadcast fold constants live in rodata and load with one vector load
// each; they are never rebuilt per iteration.
var (
	foldWideA     = archsimd.BroadcastUint8x16('A')
	foldWideZ     = archsimd.BroadcastUint8x16('Z')
	foldWideDelta = archsimd.BroadcastUint8x16('a' - 'A')
)

// foldASCIIWide folds 32 bytes per iteration (2x unrolled 128-bit Uint8x16
// chains) with byte-compare, mask, and add — all fixed 128-bit ops, so the one
// spelling serves NEON and AVX2 with double ILP. Unsigned comparison keeps
// bytes >= 0x80 out of the [A,Z] range by value, which is exactly the
// passthrough the rune path requires. The tail stays 16-byte then scalar.
func foldASCIIWide(dst []byte, src string) {
	n := len(src)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	dst = dst[:n]
	// Each window derives from the base pointer: slice indexing would
	// bounds-check every vector, while carrying the pointer forward trips
	// checkptr under -race. The window borrows the string body without
	// copying or allocating and never escapes the load.
	base := unsafe.Pointer(unsafe.StringData(src))
	i := 0
	for ; i+32 <= n; i += 32 {
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, uintptr(i))))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, uintptr(i+16))))
		u0 := v0.GreaterEqual(foldWideA).And(v0.LessEqual(foldWideZ))
		u1 := v1.GreaterEqual(foldWideA).And(v1.LessEqual(foldWideZ))
		d := (*[32]uint8)(dst[i : i+32])
		v0.Add(foldWideDelta.Masked(u0)).StoreArray((*[16]uint8)(d[0:16]))
		v1.Add(foldWideDelta.Masked(u1)).StoreArray((*[16]uint8)(d[16:32]))
	}
	for ; i+16 <= n; i += 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, uintptr(i))))
		upper := v.GreaterEqual(foldWideA).And(v.LessEqual(foldWideZ))
		folded := v.Add(foldWideDelta.Masked(upper))
		folded.StoreArray((*[16]uint8)(dst[i : i+16]))
	}
	for ; i < n; i++ {
		dst[i] = foldByte(src[i])
	}
}

// foldASCIIWideBytes is foldASCIIWide over a caller-owned buffer: same
// 32-byte unrolled windows, same tail. The window borrows the slice body the
// same way the string lane borrows the string body.
func foldASCIIWideBytes(dst, src []byte) {
	n := len(src)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	dst = dst[:n]
	base := unsafe.Pointer(unsafe.SliceData(src))
	i := 0
	for ; i+32 <= n; i += 32 {
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, uintptr(i))))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, uintptr(i+16))))
		u0 := v0.GreaterEqual(foldWideA).And(v0.LessEqual(foldWideZ))
		u1 := v1.GreaterEqual(foldWideA).And(v1.LessEqual(foldWideZ))
		d := (*[32]uint8)(dst[i : i+32])
		v0.Add(foldWideDelta.Masked(u0)).StoreArray((*[16]uint8)(d[0:16]))
		v1.Add(foldWideDelta.Masked(u1)).StoreArray((*[16]uint8)(d[16:32]))
	}
	for ; i+16 <= n; i += 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, uintptr(i))))
		upper := v.GreaterEqual(foldWideA).And(v.LessEqual(foldWideZ))
		folded := v.Add(foldWideDelta.Masked(upper))
		folded.StoreArray((*[16]uint8)(dst[i : i+16]))
	}
	for ; i < n; i++ {
		dst[i] = foldByte(src[i])
	}
}
