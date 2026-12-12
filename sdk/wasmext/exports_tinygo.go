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
