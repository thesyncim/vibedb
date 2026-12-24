//go:build !nowasm

package wasmext

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func loadTinyGoFixture(t *testing.T) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "tinygo_math_batch.wasm"))
	if err != nil {
		t.Fatalf("read TinyGo fixture: %v", err)
	}
	return raw
}

func approxEqualF32(a, b, relTol float32) bool {
	diff := float32(math.Abs(float64(a - b)))
	scale := float32(math.Max(1.0, math.Max(math.Abs(float64(a)), math.Abs(float64(b)))))
	return diff <= relTol*scale
}

func TestTinyGoSIMDModuleColumnarBatchesAndHostSIMD(t *testing.T) {
	ctx := context.Background()
	wasmBytes := loadTinyGoFixture(t)

	for _, mode := range []struct {
		name  string
		inter bool
	}{
		{"jit", false},
		{"interpreter", true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			mod, err := Compile(ctx, wasmBytes, Config{ForceInterpreter: mode.inter})
			if err != nil {
				t.Fatalf("Compile TinyGo module: %v", err)
			}
			defer func() { _ = mod.Close(ctx) }()

			runner, err := NewBatchRunner(ctx, mod, PoolConfig{MaxInstances: 4, Prewarm: 2})
			if err != nil {
				t.Fatalf("NewBatchRunner: %v", err)
			}
			defer runner.Close()

			// 1. Unary i64 batch: 1,024 rows + multi-chunk 20,000 rows!
			for _, count := range []int{1024, 20000} {
				in := make([]int64, count)
				dst := make([]int64, count)
				for i := range in {
					in[i] = int64(i) - 500
				}
				if err := runner.EvalI64Batch(ctx, in, dst); err != nil {
					t.Fatalf("EvalI64Batch(%d): %v", count, err)
				}
				for i := range dst {
					want := in[i]*3 + 7
					if dst[i] != want {
						t.Fatalf("i64[%d] = %d, want %d", i, dst[i], want)
					}
				}
			}

			// 2. Unary f64 batch: 1,024 rows.
			f64In := make([]float64, 1024)
			f64Dst := make([]float64, 1024)
			for i := range f64In {
				f64In[i] = float64(i) * 0.25
			}
			if err := runner.EvalF64Batch(ctx, f64In, f64Dst); err != nil {
				t.Fatalf("EvalF64Batch: %v", err)
			}
			for i := range f64Dst {
				want := f64In[i]*1.5 + 2.25
				if f64Dst[i] != want {
					t.Fatalf("f64[%d] = %v, want %v", i, f64Dst[i], want)
				}
			}

			// 3. Unary f32 batch: 1,024 rows.
			f32In := make([]float32, 1024)
			f32Dst := make([]float32, 1024)
			for i := range f32In {
				f32In[i] = float32(i) * 0.25
			}
			if err := runner.EvalF32Batch(ctx, f32In, f32Dst); err != nil {
				t.Fatalf("EvalF32Batch: %v", err)
			}
			for i := range f32Dst {
				want := f32In[i]*1.5 + 2.25
				if f32Dst[i] != want {
					t.Fatalf("f32[%d] = %v, want %v", i, f32Dst[i], want)
				}
			}

			// 4. Binary i64 batch: 1,024 rows.
			aIn := make([]int64, 1024)
			bIn := make([]int64, 1024)
			binDst := make([]int64, 1024)
			for i := range aIn {
				aIn[i] = int64(i - 200)
				bIn[i] = int64(i * 5)
			}
			if err := runner.EvalI64BinaryBatch(ctx, aIn, bIn, binDst); err != nil {
				t.Fatalf("EvalI64BinaryBatch: %v", err)
			}
			for i := range binDst {
				want := aIn[i]*aIn[i] + bIn[i]
				if binDst[i] != want {
					t.Fatalf("binary[%d] = %d, want %d", i, binDst[i], want)
				}
			}

			// 5. Packed Arrow-style bytes batch: 256 rows ASCII uppercase.
			const nRows = 256
			var inData []byte
			inOffsets := make([]uint32, nRows+1)
			for i := 0; i < nRows; i++ {
				inOffsets[i] = uint32(len(inData))
				inData = append(inData, "vibedb-row-"...)
				inData = append(inData, byte('a'+i%26), byte('0'+i%10))
			}
			inOffsets[nRows] = uint32(len(inData))
			dstData := make([]byte, len(inData))
			dstOffsets := make([]uint32, nRows+1)

			outData, outOffs, err := runner.EvalBytesBatch(ctx, inData, inOffsets, dstData, dstOffsets)
			if err != nil {
				t.Fatalf("EvalBytesBatch: %v", err)
			}
			if len(outOffs) != nRows+1 || len(outData) != len(inData) {
				t.Fatalf("unexpected bytes batch dims: len(outData)=%d len(outOffs)=%d", len(outData), len(outOffs))
			}
			if !bytes.Equal(outData[:outOffs[1]], []byte("VIBEDB-ROW-A0")) {
				t.Fatalf("row 0 = %q, want VIBEDB-ROW-A0", outData[:outOffs[1]])
			}

			// 6. Native archsimd host vector intrinsics via TinyGo (1536-dim + tail sizes!).
			for _, dims := range []int{1, 3, 7, 15, 16, 33, 1536} {
				va := make([]float32, dims)
				vb := make([]float32, dims)
				var wantDot, wantNA, wantNB, wantL2 float64
				for i := 0; i < dims; i++ {
					af := float32((i%19)-9) * 0.125
					bf := float32((i%13)-6) * 0.25
					va[i], vb[i] = af, bf
					wantDot += float64(af) * float64(bf)
					wantNA += float64(af) * float64(af)
					wantNB += float64(bf) * float64(bf)
					d := float64(af) - float64(bf)
					wantL2 += d * d
				}
				wantCos := float32(0)
				if denom := math.Sqrt(wantNA * wantNB); denom > 0 {
					wantCos = float32(wantDot / denom)
				}

				gotDot, err := runner.EvalF32Dot(ctx, va, vb)
				if err != nil || !approxEqualF32(gotDot, float32(wantDot), 1e-4) {
					t.Fatalf("TinyGo HostSIMD dot(dims=%d) = %v, want %v (err=%v)", dims, gotDot, wantDot, err)
				}
				gotCos, err := runner.EvalF32Cosine(ctx, va, vb)
				if err != nil || !approxEqualF32(gotCos, wantCos, 1e-4) {
					t.Fatalf("TinyGo HostSIMD cosine(dims=%d) = %v, want %v (err=%v)", dims, gotCos, wantCos, err)
				}
				gotL2, err := runner.EvalF32L2(ctx, va, vb)
				if err != nil || !approxEqualF32(gotL2, float32(wantL2), 1e-4) {
					t.Fatalf("TinyGo HostSIMD l2(dims=%d) = %v, want %v (err=%v)", dims, gotL2, wantL2, err)
				}
			}
		})
	}
}

func TestWASMSIMDv128Kernels(t *testing.T) {
	ctx := context.Background()
	mod, err := Compile(ctx, buildSIMDBatchKernelModule(), Config{})
	if err != nil {
		t.Fatalf("Compile WASM SIMD module: %v", err)
	}
	defer func() { _ = mod.Close(ctx) }()

	runner, err := NewBatchRunner(ctx, mod, PoolConfig{MaxInstances: 4, Prewarm: 2})
	if err != nil {
		t.Fatalf("NewBatchRunner: %v", err)
	}
	defer runner.Close()

	// Test vector sizes covering full unrolled blocks AND non-aligned tails.
	for _, n := range []int{1, 3, 4, 7, 15, 16, 17, 1024, 1536} {
		// i64x2 SIMD
		iIn := make([]int64, n)
		iDst := make([]int64, n)
		for i := range iIn {
			iIn[i] = int64(i - 100)
		}
		if err := runner.EvalI64Batch(ctx, iIn, iDst); err != nil {
			t.Fatalf("WASM SIMD i64x2(%d): %v", n, err)
		}
		for i := range iDst {
			if want := iIn[i]*3 + 7; iDst[i] != want {
				t.Fatalf("i64x2[%d] = %d, want %d", i, iDst[i], want)
			}
		}

		// f64x2 SIMD
		dIn := make([]float64, n)
		dDst := make([]float64, n)
		for i := range dIn {
			dIn[i] = float64(i) * 0.5
		}
		if err := runner.EvalF64Batch(ctx, dIn, dDst); err != nil {
			t.Fatalf("WASM SIMD f64x2(%d): %v", n, err)
		}
		for i := range dDst {
			if want := dIn[i]*1.5 + 2.25; dDst[i] != want {
				t.Fatalf("f64x2[%d] = %v, want %v", i, dDst[i], want)
			}
		}

		// f32x4 SIMD batch + dot + cosine
		fA := make([]float32, n)
		fB := make([]float32, n)
		fDst := make([]float32, n)
		var wantDot, wantNA, wantNB float64
		for i := 0; i < n; i++ {
			fA[i] = float32((i%17)-8) * 0.25
			fB[i] = float32((i%11)-5) * 0.5
			wantDot += float64(fA[i]) * float64(fB[i])
			wantNA += float64(fA[i]) * float64(fA[i])
			wantNB += float64(fB[i]) * float64(fB[i])
		}
		if err := runner.EvalF32Batch(ctx, fA, fDst); err != nil {
			t.Fatalf("WASM SIMD f32x4(%d): %v", n, err)
		}
		for i := range fDst {
			if want := fA[i]*1.5 + 2.25; fDst[i] != want {
				t.Fatalf("f32x4[%d] = %v, want %v", i, fDst[i], want)
			}
		}

		gotDot, err := runner.EvalF32Dot(ctx, fA, fB)
		if err != nil || !approxEqualF32(gotDot, float32(wantDot), 1e-4) {
			t.Fatalf("WASM SIMD f32x4 dot(%d) = %v, want %v (err=%v)", n, gotDot, wantDot, err)
		}
		wantCos := float32(0)
		if denom := math.Sqrt(wantNA * wantNB); denom > 0 {
			wantCos = float32(wantDot / denom)
		}
		gotCos, err := runner.EvalF32Cosine(ctx, fA, fB)
		if err != nil || !approxEqualF32(gotCos, wantCos, 1e-4) {
			t.Fatalf("WASM SIMD f32x4 cosine(%d) = %v, want %v (err=%v)", n, gotCos, wantCos, err)
		}
	}
}

func TestZeroAllocAllHotPaths(t *testing.T) {
	if raceEnabled {
		t.Skip("skipping exact AllocsPerRun==0 check under -race instrumentation")
	}
	ctx := context.Background()

	// 1. WASM 128-bit SIMD module (scalar + i64x2 + f64x2 + f32x4 + 1536-dim dot & cosine).
	simdMod, err := Compile(ctx, buildSIMDBatchKernelModule(), Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = simdMod.Close(ctx) }()
	simdRunner, err := NewBatchRunner(ctx, simdMod, PoolConfig{MaxInstances: 2, Prewarm: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer simdRunner.Close()

	hScalar, err := simdMod.ResolveFunc("scalar_eval_i64")
	if err != nil {
		t.Fatal(err)
	}
	pool := simdRunner.Pool()
	if allocs := testing.AllocsPerRun(100, func() {
		inst, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		v, err := inst.CallI64(ctx, hScalar, 42)
		if err != nil || v != 133 {
			t.Fatalf("scalar(42) = %d, %v", v, err)
		}
		pool.Release(inst)
	}); allocs != 0 {
		t.Fatalf("Pool Acquire+CallI64+Release allocs = %v, want 0", allocs)
	}

	i64In, i64Dst := make([]int64, 1024), make([]int64, 1024)
	f64In, f64Dst := make([]float64, 1024), make([]float64, 1024)
	f32In, f32Dst := make([]float32, 1024), make([]float32, 1024)
	vecA, vecB := make([]float32, 1536), make([]float32, 1536)

	assertZero := func(name string, fn func()) {
		t.Helper()
		if allocs := testing.AllocsPerRun(50, fn); allocs != 0 {
			t.Fatalf("%s allocs = %v, want 0", name, allocs)
		}
	}

	assertZero("WASMSIMD.EvalI64Batch", func() {
		if err := simdRunner.EvalI64Batch(ctx, i64In, i64Dst); err != nil {
			t.Fatal(err)
		}
	})
	assertZero("WASMSIMD.EvalF64Batch", func() {
		if err := simdRunner.EvalF64Batch(ctx, f64In, f64Dst); err != nil {
			t.Fatal(err)
		}
	})
	assertZero("WASMSIMD.EvalF32Batch", func() {
		if err := simdRunner.EvalF32Batch(ctx, f32In, f32Dst); err != nil {
			t.Fatal(err)
		}
	})
	assertZero("WASMSIMD.EvalF32Dot_1536", func() {
		if _, err := simdRunner.EvalF32Dot(ctx, vecA, vecB); err != nil {
			t.Fatal(err)
		}
	})

	// 2. Real TinyGo +simd128 module (all 8 kernels!).
	tgMod, err := Compile(ctx, loadTinyGoFixture(t), Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tgMod.Close(ctx) }()
	tgRunner, err := NewBatchRunner(ctx, tgMod, PoolConfig{MaxInstances: 2, Prewarm: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer tgRunner.Close()

	var inData []byte
	inOffsets := make([]uint32, 257)
	for i := 0; i < 256; i++ {
		inOffsets[i] = uint32(len(inData))
		inData = append(inData, "vibedb-col-value"...)
	}
	inOffsets[256] = uint32(len(inData))
	dstData := make([]byte, len(inData))
	dstOffsets := make([]uint32, 257)

	assertZero("TinyGo.EvalI64Batch", func() {
		if err := tgRunner.EvalI64Batch(ctx, i64In, i64Dst); err != nil {
			t.Fatal(err)
		}
	})
	assertZero("TinyGo.EvalF64Batch", func() {
		if err := tgRunner.EvalF64Batch(ctx, f64In, f64Dst); err != nil {
			t.Fatal(err)
		}
	})
	assertZero("TinyGo.EvalF32Batch", func() {
		if err := tgRunner.EvalF32Batch(ctx, f32In, f32Dst); err != nil {
			t.Fatal(err)
		}
	})
	assertZero("TinyGo.EvalI64BinaryBatch", func() {
		if err := tgRunner.EvalI64BinaryBatch(ctx, i64In, i64In, i64Dst); err != nil {
			t.Fatal(err)
		}
	})
	assertZero("TinyGo.EvalBytesBatch", func() {
		if _, _, err := tgRunner.EvalBytesBatch(ctx, inData, inOffsets, dstData, dstOffsets); err != nil {
			t.Fatal(err)
		}
	})
	assertZero("TinyGo.HostSIMD.EvalF32Dot_1536", func() {
		if _, err := tgRunner.EvalF32Dot(ctx, vecA, vecB); err != nil {
			t.Fatal(err)
		}
	})
	assertZero("TinyGo.HostSIMD.EvalF32Cosine_1536", func() {
		if _, err := tgRunner.EvalF32Cosine(ctx, vecA, vecB); err != nil {
			t.Fatal(err)
		}
	})
	assertZero("TinyGo.HostSIMD.EvalF32L2_1536", func() {
		if _, err := tgRunner.EvalF32L2(ctx, vecA, vecB); err != nil {
			t.Fatal(err)
		}
	})
}

func TestWASISandboxAndZeroAllocStubs(t *testing.T) {
	ctx := context.Background()
	var b wasmBuilder
	b.addMemory(1, true, 2)
	b.addExportMemory("memory", 0)

	tFdWrite := b.addType([]ValType{ValI32, ValI32, ValI32, ValI32}, []ValType{ValI32})
	tProcExit := b.addType([]ValType{ValI32}, nil)
	tClockGet := b.addType([]ValType{ValI32, ValI64, ValI32}, []ValType{ValI32})
	tRandomGet := b.addType([]ValType{ValI32, ValI32}, []ValType{ValI32})
	tTwoPtrs := b.addType([]ValType{ValI32, ValI32}, []ValType{ValI32})
	tRetI32 := b.addType(nil, []ValType{ValI32})
	tI32Void := b.addType([]ValType{ValI32}, nil)

	impFdWrite := b.addFuncImport(wasiModuleName, "fd_write", tFdWrite)
	impProcExit := b.addFuncImport(wasiModuleName, "proc_exit", tProcExit)
	impClock := b.addFuncImport(wasiModuleName, "clock_time_get", tClockGet)
	impRand := b.addFuncImport(wasiModuleName, "random_get", tRandomGet)
	impPrestat := b.addFuncImport(wasiModuleName, "fd_prestat_get", tTwoPtrs)
	impEnvSz := b.addFuncImport(wasiModuleName, "environ_sizes_get", tTwoPtrs)

	msg := []byte("hello wasi\n")
	b.addActiveData(128, msg)
	var iov [8]byte
	binary.LittleEndian.PutUint32(iov[0:4], 128)
	binary.LittleEndian.PutUint32(iov[4:8], uint32(len(msg)))
	b.addActiveData(0, iov[:])

	var logBody []byte
	logBody = appendI32Const(logBody, 1)
	logBody = appendI32Const(logBody, 0)
	logBody = appendI32Const(logBody, 1)
	logBody = appendI32Const(logBody, 16)
	logBody = append(logBody, 0x10, byte(impFdWrite))
	b.addExportFunc("log_msg", b.addFunc(tRetI32, nil, logBody))

	var clkBody []byte
	clkBody = appendI32Const(clkBody, 1)
	clkBody = appendI64Const(clkBody, 0)
	clkBody = appendI32Const(clkBody, 32)
	clkBody = append(clkBody, 0x10, byte(impClock))
	b.addExportFunc("get_clock", b.addFunc(tRetI32, nil, clkBody))

	var rndBody []byte
	rndBody = appendI32Const(rndBody, 64)
	rndBody = appendI32Const(rndBody, 16)
	rndBody = append(rndBody, 0x10, byte(impRand))
	b.addExportFunc("get_rand", b.addFunc(tRetI32, nil, rndBody))

	var fsBody []byte
	fsBody = appendI32Const(fsBody, 3)
	fsBody = appendI32Const(fsBody, 96)
	fsBody = append(fsBody, 0x10, byte(impPrestat))
	b.addExportFunc("probe_fs", b.addFunc(tRetI32, nil, fsBody))

	var envBody []byte
	envBody = appendI32Const(envBody, 96)
	envBody = appendI32Const(envBody, 100)
	envBody = append(envBody, 0x10, byte(impEnvSz))
	b.addExportFunc("probe_env", b.addFunc(tRetI32, nil, envBody))

	b.addExportFunc("exit_code", b.addFunc(tI32Void, nil, []byte{0x20, 0, 0x10, byte(impProcExit)}))

	wasmBytes := b.build()
	mod, err := Compile(ctx, wasmBytes, Config{MaxLogBytes: 20})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mod.Close(ctx) }()
	inst, err := mod.NewInstance(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer inst.Close(ctx)

	hLog, _ := inst.ResolveFunc("log_msg")
	hClk, _ := inst.ResolveFunc("get_clock")
	hRnd, _ := inst.ResolveFunc("get_rand")
	hFS, _ := inst.ResolveFunc("probe_fs")
	hEnv, _ := inst.ResolveFunc("probe_env")
	hExit, _ := inst.ResolveFunc("exit_code")

	for i := 0; i < 5; i++ {
		if errno, err := inst.CallRetI32(ctx, hLog); err != nil || errno != 0 {
			t.Fatalf("log_msg[%d] = %d, %v", i, errno, err)
		}
	}
	if len(inst.Logs()) != 20 || !bytes.HasPrefix(inst.Logs(), msg) {
		t.Fatalf("unexpected bounded logs %q (len=%d)", inst.Logs(), len(inst.Logs()))
	}
	if errno, err := inst.CallRetI32(ctx, hFS); err != nil || uint64(errno) != wasiEBADF {
		t.Fatalf("fd_prestat_get = %d, %v; want EBADF(8)", errno, err)
	}
	if errno, err := inst.CallRetI32(ctx, hEnv); err != nil || errno != 0 {
		t.Fatalf("environ_sizes_get = %d, %v", errno, err)
	}
	if errno, err := inst.CallRetI32(ctx, hClk); err != nil || errno != 0 {
		t.Fatalf("clock_time_get = %d, %v", errno, err)
	}
	if errno, err := inst.CallRetI32(ctx, hRnd); err != nil || errno != 0 {
		t.Fatalf("random_get = %d, %v", errno, err)
	}

	if !raceEnabled {
		if allocs := testing.AllocsPerRun(50, func() {
			inst.ClearLogs()
			_, _ = inst.CallRetI32(ctx, hLog)
		}); allocs != 0 {
			t.Fatalf("wasi fd_write allocs = %v, want 0", allocs)
		}
		if allocs := testing.AllocsPerRun(50, func() {
			_, _ = inst.CallRetI32(ctx, hClk)
		}); allocs != 0 {
			t.Fatalf("wasi clock_time_get allocs = %v, want 0", allocs)
		}
		if allocs := testing.AllocsPerRun(50, func() {
			_, _ = inst.CallRetI32(ctx, hRnd)
		}); allocs != 0 {
			t.Fatalf("wasi random_get allocs = %v, want 0", allocs)
		}
	}

	err = inst.CallI32Void(ctx, hExit, 42)
	var trap *TrapError
	if !errors.As(err, &trap) || !errors.Is(err, ErrProcExit) || trap.ExitCode != 42 {
		t.Fatalf("proc_exit(42) err = %v", err)
	}

	// Deterministic clock & PRNG check.
	detMod, err := Compile(ctx, wasmBytes, Config{
		DeterministicSeed: 1337,
		ClockNowNanos:     func(uint32) uint64 { return 9876543210 },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = detMod.Close(ctx) }()
	i1, _ := detMod.NewInstance(ctx)
	i2, _ := detMod.NewInstance(ctx)
	defer i1.Close(ctx)
	defer i2.Close(ctx)
	hClkD, _ := detMod.ResolveFunc("get_clock")
	hRndD, _ := detMod.ResolveFunc("get_rand")
	_, _ = i1.CallRetI32(ctx, hClkD)
	_, _ = i1.CallRetI32(ctx, hRndD)
	_, _ = i2.CallRetI32(ctx, hRndD)
	gotClk, _ := i1.Memory().ReadUint64Le(32)
	if gotClk != 9876543210 {
		t.Fatalf("deterministic clock = %d, want 9876543210", gotClk)
	}
	r1, _ := i1.Memory().Read(64, 16)
	r2, _ := i2.Memory().Read(64, 16)
	if !bytes.Equal(r1, r2) {
		t.Fatal("deterministic random_get differed across instances")
	}
}

func TestSurvivabilityCancellationMemoryCapTrapsQuarantineAndUnload(t *testing.T) {
	ctx := context.Background()

	// 1. Infinite loop terminates deterministically on context timeout!
	t.Run("infinite_loop_timeout", func(t *testing.T) {
		var b wasmBuilder
		tVoid := b.addType(nil, nil)
		b.addExportFunc("spin", b.addFunc(tVoid, nil, []byte{0x03, 0x40, 0x0C, 0, 0x0B}))

		mod, err := Compile(ctx, b.build(), Config{EnableCancellation: true})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = mod.Close(ctx) }()

		inst, err := mod.NewInstance(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer inst.Close(ctx)

		hSpin, _ := inst.ResolveFunc("spin")
		tctx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
		defer cancel()

		start := time.Now()
		err = inst.Call0(tctx, hSpin)
		elapsed := time.Since(start)
		if !errors.Is(err, ErrCanceled) {
			t.Fatalf("spin err = %v, want ErrCanceled", err)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("spin cancellation took too long: %v", elapsed)
		}
		if !inst.Poisoned() {
			t.Fatal("canceled instance must be poisoned")
		}
	})

	// 2. Linear memory hard cap on Compile + memory.grow refusal + OOB trap isolation.
	t.Run("memory_cap_and_oob", func(t *testing.T) {
		var big wasmBuilder
		big.addMemory(10, false, 0)
		big.addExportMemory("memory", 0)
		if _, err := Compile(ctx, big.build(), Config{MaxMemoryPages: 4}); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("oversized memory err = %v, want ErrMemoryLimitExceeded", err)
		}

		var b wasmBuilder
		b.addMemory(1, false, 0)
		b.addExportMemory("memory", 0)
		tI32I32 := b.addType([]ValType{ValI32}, []ValType{ValI32})
		b.addExportFunc("grow", b.addFunc(tI32I32, nil, []byte{0x20, 0, 0x40, 0x00}))
		b.addExportFunc("load32", b.addFunc(tI32I32, nil, []byte{0x20, 0, 0x28, 2, 0}))

		mod, err := Compile(ctx, b.build(), Config{MaxMemoryPages: 2})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = mod.Close(ctx) }()
		inst, err := mod.NewInstance(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer inst.Close(ctx)

		hGrow, _ := inst.ResolveFunc("grow")
		hLoad, _ := inst.ResolveFunc("load32")

		if prev, err := inst.CallI32(ctx, hGrow, 1); err != nil || prev != 1 || inst.MemoryPages() != 2 {
			t.Fatalf("grow(1) = %d, pages=%d, err=%v", prev, inst.MemoryPages(), err)
		}
		if prev, err := inst.CallI32(ctx, hGrow, 1); err != nil || prev != -1 || inst.MemoryPages() != 2 {
			t.Fatalf("capped grow(1) = %d, pages=%d, err=%v", prev, inst.MemoryPages(), err)
		}
		if _, err := inst.CallI32(ctx, hLoad, 2*PageSize-2); !errors.Is(err, ErrOutOfBoundsMemory) {
			t.Fatalf("OOB load err = %v, want ErrOutOfBoundsMemory", err)
		}
		if _, err := inst.CallI32(ctx, hLoad, 0); !errors.Is(err, ErrInstancePoisoned) {
			t.Fatalf("poisoned call err = %v, want ErrInstancePoisoned", err)
		}
	})

	// 3. Divide-by-zero, unreachable, stack overflow + InstancePool quarantine & recovery!
	t.Run("traps_quarantine_and_unload", func(t *testing.T) {
		var b wasmBuilder
		tBin := b.addType([]ValType{ValI32, ValI32}, []ValType{ValI32})
		tVoid := b.addType(nil, nil)
		b.addExportFunc("div", b.addFunc(tBin, nil, []byte{0x20, 0, 0x20, 1, 0x6D}))
		b.addExportFunc("boom", b.addFunc(tVoid, nil, []byte{0x00}))
		b.addExportFunc("recurse", b.addFunc(tVoid, nil, []byte{0x10, 2}))

		mod, err := Compile(ctx, b.build(), Config{EnableCancellation: true})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = mod.Close(ctx) }()

		pool, err := NewInstancePool(ctx, mod, PoolConfig{MaxInstances: 1, Prewarm: 1})
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()

		hDiv, _ := mod.ResolveFunc("div")
		hBoom, _ := mod.ResolveFunc("boom")
		hRec, _ := mod.ResolveFunc("recurse")

		// Trap 1: div by zero -> quarantine & fresh instance replacement!
		inst, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := inst.CallI32_2(ctx, hDiv, 10, 0); !errors.Is(err, ErrIntegerDivideByZero) {
			t.Fatalf("div(10,0) err = %v", err)
		}
		pool.Release(inst)

		// Next acquire on the SAME single-slot pool succeeds cleanly!
		inst, err = pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := inst.CallI32_2(ctx, hDiv, 42, 6); err != nil || got != 7 {
			t.Fatalf("post-quarantine div(42,6) = %d, %v", got, err)
		}
		if err := inst.Call0(ctx, hBoom); !errors.Is(err, ErrUnreachable) {
			t.Fatalf("unreachable err = %v", err)
		}
		pool.Release(inst)

		// Trap 3: stack overflow
		inst, err = pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := inst.Call0(ctx, hRec); !errors.Is(err, ErrCallStackOverflow) {
			t.Fatalf("recursion err = %v, want ErrCallStackOverflow", err)
		}
		pool.Release(inst)

		if st := pool.Stats(); st.Quarantines != 3 {
			t.Fatalf("quarantines = %d, want 3", st.Quarantines)
		}

		// Clean instant unload.
		pool.Close()
		if _, err := pool.Acquire(ctx); !errors.Is(err, ErrPoolClosed) {
			t.Fatalf("Acquire after Close err = %v, want ErrPoolClosed", err)
		}
		_ = mod.Close(ctx)
		if _, err := mod.NewInstance(ctx); !errors.Is(err, ErrModuleClosed) {
			t.Fatalf("NewInstance after Module.Close err = %v, want ErrModuleClosed", err)
		}
	})
}

func TestConcurrent32GoroutinePoolStress(t *testing.T) {
	ctx := context.Background()
	mod, err := Compile(ctx, loadTinyGoFixture(t), Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mod.Close(ctx) }()

	runner, err := NewBatchRunner(ctx, mod, PoolConfig{MaxInstances: 8, Prewarm: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer runner.Close()

	const (
		goroutines = 32
		iters      = 25
		batchSize  = 256
	)
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			in := make([]int64, batchSize)
			dst := make([]int64, batchSize)
			for i := range in {
				in[i] = int64(id*1000 + i)
			}
			for iter := 0; iter < iters; iter++ {
				if err := runner.EvalI64Batch(ctx, in, dst); err != nil {
					errCh <- err
					return
				}
				for i, got := range dst {
					if want := in[i]*3 + 7; got != want {
						errCh <- errors.New("concurrent batch mismatch")
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent stress failure: %v", err)
	}
}
