package wasmext

import (
	"bytes"
	"errors"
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

func TestTinyGoRealModuleColumnarBatchesAndZeroAllocs(t *testing.T) {
	wasmBytes := loadTinyGoFixture(t)

	testBothFusionModes(t, func(t *testing.T, cfg Config) {
		cfg.FuelLimit = 50_000_000
		mod, err := Compile(wasmBytes, cfg)
		if err != nil {
			t.Fatalf("Compile TinyGo module: %v", err)
		}
		defer mod.Close()

		runner, err := NewBatchRunner(mod, PoolConfig{MaxInstances: 4, Prewarm: 2})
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
			if err := runner.EvalI64Batch(in, dst); err != nil {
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
		fIn := make([]float64, 1024)
		fDst := make([]float64, 1024)
		for i := range fIn {
			fIn[i] = float64(i) * 0.25
		}
		if err := runner.EvalF64Batch(fIn, fDst); err != nil {
			t.Fatalf("EvalF64Batch: %v", err)
		}
		for i := range fDst {
			want := fIn[i]*1.5 + 2.25
			if fDst[i] != want {
				t.Fatalf("f64[%d] = %v, want %v", i, fDst[i], want)
			}
		}

		// 3. Binary i64 batch: 1,024 rows.
		aIn := make([]int64, 1024)
		bIn := make([]int64, 1024)
		binDst := make([]int64, 1024)
		for i := range aIn {
			aIn[i] = int64(i - 200)
			bIn[i] = int64(i * 5)
		}
		if err := runner.EvalI64BinaryBatch(aIn, bIn, binDst); err != nil {
			t.Fatalf("EvalI64BinaryBatch: %v", err)
		}
		for i := range binDst {
			want := aIn[i]*aIn[i] + bIn[i]
			if binDst[i] != want {
				t.Fatalf("binary[%d] = %d, want %d", i, binDst[i], want)
			}
		}

		// 4. Packed bytes batch (Arrow offsets): 256 rows ASCII uppercase.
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

		outData, outOffs, err := runner.EvalBytesBatch(inData, inOffsets, dstData, dstOffsets)
		if err != nil {
			t.Fatalf("EvalBytesBatch: %v", err)
		}
		if len(outOffs) != nRows+1 || len(outData) != len(inData) {
			t.Fatalf("unexpected bytes batch dims: len(outData)=%d len(outOffs)=%d", len(outData), len(outOffs))
		}
		if !bytes.Equal(outData[:outOffs[1]], []byte("VIBEDB-ROW-A0")) {
			t.Fatalf("row 0 = %q, want VIBEDB-ROW-A0", outData[:outOffs[1]])
		}

		// 5. Strict 0 allocs/op verification on default warm TinyGo batch paths!
		if !cfg.DisableFusion {
			// Also verify superinstruction fusion materially compacted TinyGo's IR.
			unfusedMod, err := Compile(wasmBytes, Config{DisableFusion: true})
			if err != nil {
				t.Fatal(err)
			}
			defer unfusedMod.Close()
			for _, exp := range []string{ExportEvalI64Batch, ExportEvalF64Batch, ExportEvalI64BinaryBatch, ExportEvalBytesBatch} {
				hFused, _ := mod.ResolveFunc(exp)
				hUnfused, _ := unfusedMod.ResolveFunc(exp)
				fusedLen := len(mod.funcs[hFused.funcIdx].code)
				unfusedLen := len(unfusedMod.funcs[hUnfused.funcIdx].code)
				if fusedLen >= unfusedLen {
					t.Fatalf("%s: expected fusion compaction, fused=%d >= unfused=%d", exp, fusedLen, unfusedLen)
				}
			}

			in1024 := make([]int64, 1024)
			out1024 := make([]int64, 1024)
			if allocs := testing.AllocsPerRun(20, func() {
				if err := runner.EvalI64Batch(in1024, out1024); err != nil {
					t.Fatal(err)
				}
			}); allocs != 0 {
				t.Fatalf("TinyGo EvalI64Batch allocs = %v, want 0", allocs)
			}
			if allocs := testing.AllocsPerRun(20, func() {
				if err := runner.EvalF64Batch(fIn, fDst); err != nil {
					t.Fatal(err)
				}
			}); allocs != 0 {
				t.Fatalf("TinyGo EvalF64Batch allocs = %v, want 0", allocs)
			}
			if allocs := testing.AllocsPerRun(20, func() {
				if err := runner.EvalI64BinaryBatch(aIn, bIn, binDst); err != nil {
					t.Fatal(err)
				}
			}); allocs != 0 {
				t.Fatalf("TinyGo EvalI64BinaryBatch allocs = %v, want 0", allocs)
			}
			if allocs := testing.AllocsPerRun(20, func() {
				if _, _, err := runner.EvalBytesBatch(inData, inOffsets, dstData, dstOffsets); err != nil {
					t.Fatal(err)
				}
			}); allocs != 0 {
				t.Fatalf("TinyGo EvalBytesBatch allocs = %v, want 0", allocs)
			}
		}
	})
}

func TestHandTunedBatchAndScalarZeroAllocs(t *testing.T) {
	mod, err := Compile(buildBatchKernelModule(), Config{FuelLimit: 10_000_000})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	defer mod.Close()

	runner, err := NewBatchRunner(mod, PoolConfig{MaxInstances: 4, Prewarm: 2})
	if err != nil {
		t.Fatalf("NewBatchRunner: %v", err)
	}
	defer runner.Close()

	in := make([]int64, 1024)
	dst := make([]int64, 1024)
	for i := range in {
		in[i] = int64(i)
	}
	if err := runner.EvalI64Batch(in, dst); err != nil {
		t.Fatal(err)
	}
	for i, v := range dst {
		if v != int64(i)*3+7 {
			t.Fatalf("row %d = %d, want %d", i, v, int64(i)*3+7)
		}
	}

	// Verify 0 allocs on Pool.Acquire/Release + Scalar CallI64 + BatchRunner!
	pool := runner.Pool()
	hScalar, err := mod.ResolveFunc("scalar_eval_i64")
	if err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		inst, err := pool.Acquire()
		if err != nil {
			t.Fatal(err)
		}
		v, err := inst.CallI64(hScalar, 42)
		if err != nil || v != 133 {
			t.Fatalf("scalar(42) = %d, %v", v, err)
		}
		pool.Release(inst)
	}); allocs != 0 {
		t.Fatalf("Pool Acquire+CallI64+Release allocs = %v, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(50, func() {
		if err := runner.EvalI64Batch(in, dst); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("BatchRunner.EvalI64Batch allocs = %v, want 0", allocs)
	}
}

func TestSurvivabilityFuelMemoryTrapsQuarantineAndUnload(t *testing.T) {
	// 1. Infinite loop dies deterministically in <1ms with ErrOutOfFuel.
	t.Run("infinite_loop_fuel", func(t *testing.T) {
		var b wasmBuilder
		tVoid := b.addType(nil, nil)
		// loop { br 0 }
		b.addExport("spin", ExternFunc, b.addFunc(tVoid, nil, []byte{0x03, 0x40, 0x0C, 0, 0x0B}))
		// loop { i32.const 0; br_table 0 }
		b.addExport("spin_table", ExternFunc, b.addFunc(tVoid, nil, []byte{0x03, 0x40, 0x41, 0, 0x0E, 0, 0, 0x0B}))

		mod, err := Compile(b.build(), Config{FuelLimit: 10_000})
		if err != nil {
			t.Fatal(err)
		}
		defer mod.Close()
		inst, err := mod.NewInstance()
		if err != nil {
			t.Fatal(err)
		}
		defer inst.Close()

		for _, name := range []string{"spin", "spin_table"} {
			if err := inst.Reset(); err != nil {
				t.Fatal(err)
			}
			h, _ := inst.ResolveFunc(name)
			start := time.Now()
			err := inst.Call0(h)
			elapsed := time.Since(start)
			if !errors.Is(err, ErrOutOfFuel) {
				t.Fatalf("%s err = %v, want ErrOutOfFuel", name, err)
			}
			if elapsed > 50*time.Millisecond {
				t.Fatalf("%s took %v to exhaust fuel (expected sub-ms)", name, elapsed)
			}
			if !inst.Poisoned() {
				t.Fatalf("%s did not poison instance", name)
			}
		}
	})

	// 2. Linear memory hard cap on Compile AND memory.grow + OOB trap isolation.
	t.Run("memory_cap_and_oob", func(t *testing.T) {
		// Reject module requiring > MaxMemoryPages at Compile time.
		var big wasmBuilder
		big.addMemory(10, false, 0)
		if _, err := Compile(big.build(), Config{MaxMemoryPages: 4}); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("Compile oversized memory err = %v, want ErrMemoryLimitExceeded", err)
		}

		// Runtime memory.grow cap refusal + OOB read/write traps.
		var b wasmBuilder
		b.addMemory(1, false, 0)
		tI32I32 := b.addType([]ValType{ValI32}, []ValType{ValI32})
		tI32Void := b.addType([]ValType{ValI32}, nil)
		b.addExport("grow", ExternFunc, b.addFunc(tI32I32, nil, []byte{0x20, 0, 0x40, 0x00}))
		b.addExport("load32", ExternFunc, b.addFunc(tI32I32, nil, []byte{0x20, 0, 0x28, 2, 0}))
		b.addExport("store32", ExternFunc, b.addFunc(tI32Void, nil, []byte{0x20, 0, 0x41, 7, 0x36, 2, 0}))

		mod, err := Compile(b.build(), Config{MaxMemoryPages: 2})
		if err != nil {
			t.Fatal(err)
		}
		defer mod.Close()
		inst, err := mod.NewInstance()
		if err != nil {
			t.Fatal(err)
		}
		defer inst.Close()

		hGrow, _ := inst.ResolveFunc("grow")
		hLoad, _ := inst.ResolveFunc("load32")
		hStore, _ := inst.ResolveFunc("store32")

		// Grow by 1 page (1 -> 2) succeeds, returning old page count 1.
		if prev, err := inst.CallI32(hGrow, 1); err != nil || prev != 1 || inst.MemoryPages() != 2 {
			t.Fatalf("grow(1) = %d, pages=%d, err=%v", prev, inst.MemoryPages(), err)
		}
		// Grow by 1 more page exceeds MaxMemoryPages=2 -> returns -1 without OOM!
		if prev, err := inst.CallI32(hGrow, 1); err != nil || prev != -1 || inst.MemoryPages() != 2 {
			t.Fatalf("capped grow(1) = %d, pages=%d, err=%v", prev, inst.MemoryPages(), err)
		}
		// OOB read traps cleanly.
		if _, err := inst.CallI32(hLoad, 2*PageSize-2); !errors.Is(err, ErrOutOfBoundsMemory) {
			t.Fatalf("OOB load err = %v, want ErrOutOfBoundsMemory", err)
		}
		// Poisoned instance refuses calls until Reset!
		if _, err := inst.CallI32(hLoad, 0); !errors.Is(err, ErrInstancePoisoned) {
			t.Fatalf("poisoned call err = %v, want ErrInstancePoisoned", err)
		}
		if err := inst.Reset(); err != nil {
			t.Fatal(err)
		}
		// After Reset, memory is shrunk back to initial 1 page!
		if inst.MemoryPages() != 1 {
			t.Fatalf("pages after reset = %d, want 1", inst.MemoryPages())
		}
		if err := inst.CallI32Void(hStore, PageSize); !errors.Is(err, ErrOutOfBoundsMemory) {
			t.Fatalf("OOB store err = %v, want ErrOutOfBoundsMemory", err)
		}
	})

	// 3. Divide-by-zero, overflow, unreachable, call-stack overflow + pool quarantine recovery!
	t.Run("traps_and_pool_quarantine", func(t *testing.T) {
		var b wasmBuilder
		tBin := b.addType([]ValType{ValI32, ValI32}, []ValType{ValI32})
		tVoid := b.addType(nil, nil)
		b.addExport("div", ExternFunc, b.addFunc(tBin, nil, []byte{0x20, 0, 0x20, 1, 0x6D}))
		b.addExport("boom", ExternFunc, b.addFunc(tVoid, nil, []byte{0x00}))
		// Infinite recursion: funcIdx = 2 calls itself.
		b.addExport("recurse", ExternFunc, b.addFunc(tVoid, nil, []byte{0x10, 2}))

		mod, err := Compile(b.build(), Config{MaxCallDepth: 32, FuelLimit: 1_000_000})
		if err != nil {
			t.Fatal(err)
		}
		defer mod.Close()

		pool, err := NewInstancePool(mod, PoolConfig{MaxInstances: 1, Prewarm: 1})
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()

		hDiv, _ := mod.ResolveFunc("div")
		hBoom, _ := mod.ResolveFunc("boom")
		hRec, _ := mod.ResolveFunc("recurse")

		// Trap 1: divide by zero -> Release quarantines and resets!
		inst, err := pool.Acquire()
		if err != nil {
			t.Fatal(err)
		}
		var res [1]uint64
		if err := inst.Call(hDiv, []uint64{10, 0}, res[:]); !errors.Is(err, ErrIntegerDivideByZero) {
			t.Fatalf("div(10,0) err = %v", err)
		}
		pool.Release(inst)

		// Next acquire on the SAME single-slot pool succeeds cleanly!
		inst, err = pool.Acquire()
		if err != nil {
			t.Fatal(err)
		}
		if err := inst.Call(hDiv, []uint64{42, 6}, res[:]); err != nil || res[0] != 7 {
			t.Fatalf("post-quarantine div(42,6) = %d, %v", res[0], err)
		}
		// Trap 2: unreachable
		if err := inst.Call0(hBoom); !errors.Is(err, ErrUnreachable) {
			t.Fatalf("unreachable err = %v", err)
		}
		pool.Release(inst)

		// Trap 3: call stack overflow
		inst, err = pool.Acquire()
		if err != nil {
			t.Fatal(err)
		}
		if err := inst.Call0(hRec); !errors.Is(err, ErrCallStackOverflow) {
			t.Fatalf("recursion err = %v, want ErrCallStackOverflow", err)
		}
		pool.Release(inst)

		if st := pool.Stats(); st.Quarantines != 3 {
			t.Fatalf("pool quarantines = %d, want 3", st.Quarantines)
		}

		// Instant clean unload releases memory and rejects further acquires.
		pool.Close()
		if _, err := pool.Acquire(); !errors.Is(err, ErrPoolClosed) {
			t.Fatalf("Acquire after Close err = %v, want ErrPoolClosed", err)
		}
		mod.Close()
		if _, err := mod.NewInstance(); !errors.Is(err, ErrModuleClosed) {
			t.Fatalf("NewInstance after Module.Close err = %v, want ErrModuleClosed", err)
		}
	})
}

func TestConcurrent32GoroutinePoolStress(t *testing.T) {
	mod, err := Compile(loadTinyGoFixture(t), Config{FuelLimit: 10_000_000})
	if err != nil {
		t.Fatal(err)
	}
	defer mod.Close()

	runner, err := NewBatchRunner(mod, PoolConfig{MaxInstances: 8, Prewarm: 4})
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
				if err := runner.EvalI64Batch(in, dst); err != nil {
					errCh <- err
					return
				}
				for i, got := range dst {
					want := in[i]*3 + 7
					if got != want {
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
