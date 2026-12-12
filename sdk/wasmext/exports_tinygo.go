//go:build tinygo.wasm

package wasmext

//export vibedb_scratch_ptr
func vibedbScratchPtr() *byte {
	return &scratch[0]
}

//export vibedb_scratch_cap
func vibedbScratchCap() int32 {
	return int32(len(scratch))
}

//export vibedb_set_scratch_base
func vibedbSetScratchBase(base int32) {
	scratchBase = base
}

//go:wasmimport vibedb vibedb_simd_dot_f32
func hostSimdDotF32(aPtr, bPtr, count int32) float32

//go:wasmimport vibedb vibedb_simd_cosine_f32
func hostSimdCosineF32(aPtr, bPtr, count int32) float32

//go:wasmimport vibedb vibedb_simd_l2_f32
func hostSimdL2F32(aPtr, bPtr, count int32) float32
