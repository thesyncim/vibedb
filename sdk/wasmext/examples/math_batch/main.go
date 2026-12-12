// Command math_batch is a complete, zero-allocation TinyGo VibeDB extension
// implementing the canonical columnar batch kernels plus hardware-SIMD vector
// reductions:
//   - vibedb_eval_i64_batch:        y = x*3 + 7
//   - vibedb_eval_f64_batch:        y = x*1.5 + 2.25
//   - vibedb_eval_f32_batch:        y = x*1.5 + 2.25
//   - vibedb_eval_i64_binary_batch: y = a*a + b
//   - vibedb_eval_bytes_batch:      ASCII uppercase in-place into packed output
//   - vibedb_eval_f32_dot:          native hardware NEON/AVX2 dot product via vibedb host SIMD
//   - vibedb_eval_f32_cosine:       native hardware NEON/AVX2 cosine similarity
//   - vibedb_eval_f32_l2:           native hardware NEON/AVX2 squared L2 distance
//
// Build for VibeDB with TinyGo (+simd128 enabled):
//
//	tinygo build -target=wasip1 -scheduler=none -gc=leaking -no-debug -opt=2 -buildmode=c-shared -o math_batch.wasm .
package main

import "github.com/thesyncim/vibedb/sdk/wasmext"

//export vibedb_eval_i64_batch
func vibedbEvalI64Batch(inPtr, count, outPtr int32) int32 {
	return wasmext.RunI64Batch(inPtr, count, outPtr, func(v int64) int64 {
		return v*3 + 7
	})
}

//export vibedb_eval_f64_batch
func vibedbEvalF64Batch(inPtr, count, outPtr int32) int32 {
	return wasmext.RunF64Batch(inPtr, count, outPtr, func(v float64) float64 {
		return v*1.5 + 2.25
	})
}

//export vibedb_eval_f32_batch
func vibedbEvalF32Batch(inPtr, count, outPtr int32) int32 {
	return wasmext.RunF32Batch(inPtr, count, outPtr, func(v float32) float32 {
		return v*1.5 + 2.25
	})
}

//export vibedb_eval_i64_binary_batch
func vibedbEvalI64BinaryBatch(aPtr, bPtr, count, outPtr int32) int32 {
	return wasmext.RunI64BinaryBatch(aPtr, bPtr, count, outPtr, func(a, b int64) int64 {
		return a*a + b
	})
}

//export vibedb_eval_bytes_batch
func vibedbEvalBytesBatch(dataPtr, offsetsPtr, count, outDataPtr, outOffsetsPtr, outCap int32) int32 {
	return wasmext.RunBytesBatch(dataPtr, offsetsPtr, count, outDataPtr, outOffsetsPtr, outCap, func(in, out []byte) (int, bool) {
		if len(in) > len(out) {
			return 0, false
		}
		for i, b := range in {
			if b >= 'a' && b <= 'z' {
				b -= 'a' - 'A'
			}
			out[i] = b
		}
		return len(in), true
	})
}

//export vibedb_eval_f32_dot
func vibedbEvalF32Dot(aPtr, bPtr, count int32) float32 {
	return wasmext.HostSIMDDotF32(aPtr, bPtr, count)
}

//export vibedb_eval_f32_cosine
func vibedbEvalF32Cosine(aPtr, bPtr, count int32) float32 {
	return wasmext.HostSIMDCosineF32(aPtr, bPtr, count)
}

//export vibedb_eval_f32_l2
func vibedbEvalF32L2(aPtr, bPtr, count int32) float32 {
	return wasmext.HostSIMDL2F32(aPtr, bPtr, count)
}

func main() {}
