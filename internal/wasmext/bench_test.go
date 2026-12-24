//go:build !nowasm

package wasmext

import (
	"context"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"testing"
)

var (
	benchSinkI64 int64
	benchSinkF32 float32
)

// =============================================================================
// 1. i64 Batch (1,024 rows): Native Go vs TinyGo JIT vs WASM 128-bit SIMD i64x2
// =============================================================================

func BenchmarkNativeGoBatchI64_1024(b *testing.B) {
	const rows = 1024
	in := make([]int64, rows)
	dst := make([]int64, rows)
	for i := range in {
		in[i] = int64(i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j, v := range in {
			dst[j] = v*3 + 7
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
	benchSinkI64 = dst[rows-1]
}

func BenchmarkTinyGoJITBatchI64_1024(b *testing.B) {
	raw, err := os.ReadFile(filepath.Join("testdata", "tinygo_math_batch.wasm"))
	if err != nil {
		b.Fatal(err)
	}
	benchBatchI64(b, raw, 1024)
}

func BenchmarkWASMSIMDI64x2Batch_1024(b *testing.B) {
	benchBatchI64(b, buildSIMDBatchKernelModule(), 1024)
}

// =============================================================================
// 2. f64 Batch (1,024 rows): Native Go vs TinyGo JIT vs WASM 128-bit SIMD f64x2
// =============================================================================

func BenchmarkNativeGoBatchF64_1024(b *testing.B) {
	const rows = 1024
	in := make([]float64, rows)
	dst := make([]float64, rows)
	for i := range in {
		in[i] = float64(i) * 0.5
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j, v := range in {
			dst[j] = v*1.5 + 2.25
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
}

func BenchmarkTinyGoJITBatchF64_1024(b *testing.B) {
	raw, err := os.ReadFile(filepath.Join("testdata", "tinygo_math_batch.wasm"))
	if err != nil {
		b.Fatal(err)
	}
	benchBatchF64(b, raw, 1024)
}

func BenchmarkWASMSIMDF64x2Batch_1024(b *testing.B) {
	benchBatchF64(b, buildSIMDBatchKernelModule(), 1024)
}

// =============================================================================
// 3. f32 Batch (1,024 rows): Native Go vs TinyGo JIT vs WASM 128-bit SIMD f32x4
// =============================================================================

func BenchmarkNativeGoBatchF32_1024(b *testing.B) {
	const rows = 1024
	in := make([]float32, rows)
	dst := make([]float32, rows)
	for i := range in {
		in[i] = float32(i) * 0.5
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j, v := range in {
			dst[j] = v*1.5 + 2.25
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
	benchSinkF32 = dst[rows-1]
}

func BenchmarkTinyGoJITBatchF32_1024(b *testing.B) {
	raw, err := os.ReadFile(filepath.Join("testdata", "tinygo_math_batch.wasm"))
	if err != nil {
		b.Fatal(err)
	}
	benchBatchF32(b, raw, 1024)
}

func BenchmarkWASMSIMDF32x4Batch_1024(b *testing.B) {
	benchBatchF32(b, buildSIMDBatchKernelModule(), 1024)
}

// =============================================================================
// 4. 1536-dim Vector Dot Product: Native Go vs Native archsimd vs WASM SIMD vs TinyGo Host SIMD
// =============================================================================

func BenchmarkNativeGoDotF32_1536(b *testing.B) {
	const dims = 1536
	va := make([]float32, dims)
	vb := make([]float32, dims)
	for i := 0; i < dims; i++ {
		va[i] = float32(i%17) * 0.125
		vb[i] = float32(i%13) * 0.25
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sum float32
	for i := 0; i < b.N; i++ {
		var s float32
		for j := 0; j < dims; j++ {
			s += va[j] * vb[j]
		}
		sum = s
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*dims), "ns/dim")
	benchSinkF32 = sum
}

func BenchmarkNativeHostSIMDDotF32_1536(b *testing.B) {
	const dims = 1536
	aBytes := make([]byte, dims*4)
	bBytes := make([]byte, dims*4)
	for i := 0; i < dims; i++ {
		binary.LittleEndian.PutUint32(aBytes[i*4:], math.Float32bits(float32(i%17)*0.125))
		binary.LittleEndian.PutUint32(bBytes[i*4:], math.Float32bits(float32(i%13)*0.25))
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sum float32
	for i := 0; i < b.N; i++ {
		sum = dotF32Bytes(aBytes, bBytes)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*dims), "ns/dim")
	benchSinkF32 = sum
}

func BenchmarkWASMSIMDDotF32_1536(b *testing.B) {
	benchDotF32(b, buildSIMDBatchKernelModule(), 1536)
}

func BenchmarkTinyGoHostSIMDDotF32_1536(b *testing.B) {
	raw, err := os.ReadFile(filepath.Join("testdata", "tinygo_math_batch.wasm"))
	if err != nil {
		b.Fatal(err)
	}
	benchDotF32(b, raw, 1536)
}

// =============================================================================
// 5. Scalar Call & Packed Bytes Batch
// =============================================================================

func BenchmarkWASMCallScalarI64(b *testing.B) {
	ctx := context.Background()
	mod, err := Compile(ctx, buildSIMDBatchKernelModule(), Config{})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = mod.Close(ctx) }()
	inst, err := mod.NewInstance(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer inst.Close(ctx)
	fn, err := inst.ResolveFunc("scalar_eval_i64")
	if err != nil {
		b.Fatal(err)
	}

	var sink int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, err := inst.CallI64(ctx, fn, int64(i))
		if err != nil {
			b.Fatal(err)
		}
		sink = v
	}
	benchSinkI64 = sink
}

func BenchmarkTinyGoJITBatchBytes_256(b *testing.B) {
	ctx := context.Background()
	raw, err := os.ReadFile(filepath.Join("testdata", "tinygo_math_batch.wasm"))
	if err != nil {
		b.Fatal(err)
	}
	mod, err := Compile(ctx, raw, Config{})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = mod.Close(ctx) }()
	runner, err := NewBatchRunner(ctx, mod, PoolConfig{MaxInstances: 4, Prewarm: 1})
	if err != nil {
		b.Fatal(err)
	}
	defer runner.Close()

	const rows = 256
	var inData []byte
	inOffsets := make([]uint32, rows+1)
	for i := 0; i < rows; i++ {
		inOffsets[i] = uint32(len(inData))
		inData = append(inData, "vibedb-col-value"...)
	}
	inOffsets[rows] = uint32(len(inData))
	dstData := make([]byte, len(inData))
	dstOffsets := make([]uint32, rows+1)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := runner.EvalBytesBatch(ctx, inData, inOffsets, dstData, dstOffsets); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
}

// =============================================================================
// Shared Benchmark Helpers
// =============================================================================

func benchBatchI64(b *testing.B, wasmBytes []byte, rows int) {
	ctx := context.Background()
	mod, err := Compile(ctx, wasmBytes, Config{})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = mod.Close(ctx) }()
	runner, err := NewBatchRunner(ctx, mod, PoolConfig{MaxInstances: 4, Prewarm: 1})
	if err != nil {
		b.Fatal(err)
	}
	defer runner.Close()

	in := make([]int64, rows)
	dst := make([]int64, rows)
	for i := range in {
		in[i] = int64(i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := runner.EvalI64Batch(ctx, in, dst); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
}

func benchBatchF64(b *testing.B, wasmBytes []byte, rows int) {
	ctx := context.Background()
	mod, err := Compile(ctx, wasmBytes, Config{})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = mod.Close(ctx) }()
	runner, err := NewBatchRunner(ctx, mod, PoolConfig{MaxInstances: 4, Prewarm: 1})
	if err != nil {
		b.Fatal(err)
	}
	defer runner.Close()

	in := make([]float64, rows)
	dst := make([]float64, rows)
	for i := range in {
		in[i] = float64(i) * 0.5
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := runner.EvalF64Batch(ctx, in, dst); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
}

func benchBatchF32(b *testing.B, wasmBytes []byte, rows int) {
	ctx := context.Background()
	mod, err := Compile(ctx, wasmBytes, Config{})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = mod.Close(ctx) }()
	runner, err := NewBatchRunner(ctx, mod, PoolConfig{MaxInstances: 4, Prewarm: 1})
	if err != nil {
		b.Fatal(err)
	}
	defer runner.Close()

	in := make([]float32, rows)
	dst := make([]float32, rows)
	for i := range in {
		in[i] = float32(i) * 0.5
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := runner.EvalF32Batch(ctx, in, dst); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
}

func benchDotF32(b *testing.B, wasmBytes []byte, dims int) {
	ctx := context.Background()
	mod, err := Compile(ctx, wasmBytes, Config{})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = mod.Close(ctx) }()
	runner, err := NewBatchRunner(ctx, mod, PoolConfig{MaxInstances: 4, Prewarm: 1})
	if err != nil {
		b.Fatal(err)
	}
	defer runner.Close()

	va := make([]float32, dims)
	vb := make([]float32, dims)
	for i := 0; i < dims; i++ {
		va[i] = float32(i%17) * 0.125
		vb[i] = float32(i%13) * 0.25
	}

	b.ReportAllocs()
	b.ResetTimer()
	var sum float32
	for i := 0; i < b.N; i++ {
		v, err := runner.EvalF32Dot(ctx, va, vb)
		if err != nil {
			b.Fatal(err)
		}
		sum = v
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*dims), "ns/dim")
	benchSinkF32 = sum
}
