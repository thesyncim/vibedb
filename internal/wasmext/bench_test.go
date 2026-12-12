package wasmext

import (
	"os"
	"path/filepath"
	"testing"
)

func BenchmarkWASMCallScalarI64(b *testing.B) {
	mod, err := Compile(buildBatchKernelModule(), Config{FuelLimit: 1_000_000})
	if err != nil {
		b.Fatal(err)
	}
	defer mod.Close()
	inst, err := mod.NewInstance()
	if err != nil {
		b.Fatal(err)
	}
	defer inst.Close()
	fn, err := inst.ResolveFunc("scalar_eval_i64")
	if err != nil {
		b.Fatal(err)
	}

	var sink int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, err := inst.CallI64(fn, int64(i))
		if err != nil {
			b.Fatal(err)
		}
		sink = v
	}
	_ = sink
}

func BenchmarkWASMBatchI64_1024(b *testing.B) {
	benchBatchI64(b, buildBatchKernelModule(), 1024)
}

func BenchmarkWASMBatchF64_1024(b *testing.B) {
	benchBatchF64(b, buildBatchKernelModule(), 1024)
}

func BenchmarkWASMBatchBytes_256(b *testing.B) {
	benchBatchBytes(b, buildBatchKernelModule(), 256)
}

func BenchmarkTinyGoBatchI64_1024(b *testing.B) {
	raw, err := os.ReadFile(filepath.Join("testdata", "tinygo_math_batch.wasm"))
	if err != nil {
		b.Fatal(err)
	}
	benchBatchI64(b, raw, 1024)
}

func BenchmarkTinyGoBatchF64_1024(b *testing.B) {
	raw, err := os.ReadFile(filepath.Join("testdata", "tinygo_math_batch.wasm"))
	if err != nil {
		b.Fatal(err)
	}
	benchBatchF64(b, raw, 1024)
}

func BenchmarkTinyGoBatchI64Binary_1024(b *testing.B) {
	raw, err := os.ReadFile(filepath.Join("testdata", "tinygo_math_batch.wasm"))
	if err != nil {
		b.Fatal(err)
	}
	mod, err := Compile(raw, Config{FuelLimit: 10_000_000})
	if err != nil {
		b.Fatal(err)
	}
	defer mod.Close()
	runner, err := NewBatchRunner(mod, PoolConfig{MaxInstances: 4, Prewarm: 1})
	if err != nil {
		b.Fatal(err)
	}
	defer runner.Close()

	const rows = 1024
	a := make([]int64, rows)
	c := make([]int64, rows)
	dst := make([]int64, rows)
	for i := range a {
		a[i] = int64(i)
		c[i] = int64(i * 2)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := runner.EvalI64BinaryBatch(a, c, dst); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
}

func BenchmarkTinyGoBatchBytes_256(b *testing.B) {
	raw, err := os.ReadFile(filepath.Join("testdata", "tinygo_math_batch.wasm"))
	if err != nil {
		b.Fatal(err)
	}
	benchBatchBytes(b, raw, 256)
}

func benchBatchI64(b *testing.B, wasmBytes []byte, rows int) {
	mod, err := Compile(wasmBytes, Config{FuelLimit: 10_000_000})
	if err != nil {
		b.Fatal(err)
	}
	defer mod.Close()
	runner, err := NewBatchRunner(mod, PoolConfig{MaxInstances: 4, Prewarm: 1})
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
		if err := runner.EvalI64Batch(in, dst); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
}

func benchBatchF64(b *testing.B, wasmBytes []byte, rows int) {
	mod, err := Compile(wasmBytes, Config{FuelLimit: 10_000_000})
	if err != nil {
		b.Fatal(err)
	}
	defer mod.Close()
	runner, err := NewBatchRunner(mod, PoolConfig{MaxInstances: 4, Prewarm: 1})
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
		if err := runner.EvalF64Batch(in, dst); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
}

func benchBatchBytes(b *testing.B, wasmBytes []byte, rows int) {
	mod, err := Compile(wasmBytes, Config{FuelLimit: 10_000_000})
	if err != nil {
		b.Fatal(err)
	}
	defer mod.Close()
	runner, err := NewBatchRunner(mod, PoolConfig{MaxInstances: 4, Prewarm: 1})
	if err != nil {
		b.Fatal(err)
	}
	defer runner.Close()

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
		if _, _, err := runner.EvalBytesBatch(inData, inOffsets, dstData, dstOffsets); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
}
