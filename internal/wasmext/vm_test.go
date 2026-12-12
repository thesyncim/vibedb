package wasmext

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"testing"
)

func testBothFusionModes(t *testing.T, fn func(t *testing.T, cfg Config)) {
	t.Helper()
	t.Run("fused", func(t *testing.T) {
		fn(t, Config{DisableFusion: false})
	})
	t.Run("unfused", func(t *testing.T) {
		fn(t, Config{DisableFusion: true})
	})
}

func TestWASM10I32Instructions(t *testing.T) {
	testBothFusionModes(t, func(t *testing.T, cfg Config) {
		var b wasmBuilder
		tBin := b.addType([]ValType{ValI32, ValI32}, []ValType{ValI32})
		tUn := b.addType([]ValType{ValI32}, []ValType{ValI32})

		addBin := func(name string, op byte) {
			f := b.addFunc(tBin, nil, []byte{0x20, 0, 0x20, 1, op})
			b.addExport(name, ExternFunc, f)
		}
		addUn := func(name string, op byte) {
			f := b.addFunc(tUn, nil, []byte{0x20, 0, op})
			b.addExport(name, ExternFunc, f)
		}

		addUn("eqz", 0x45)
		addBin("eq", 0x46)
		addBin("ne", 0x47)
		addBin("lt_s", 0x48)
		addBin("lt_u", 0x49)
		addBin("gt_s", 0x4A)
		addBin("gt_u", 0x4B)
		addBin("le_s", 0x4C)
		addBin("le_u", 0x4D)
		addBin("ge_s", 0x4E)
		addBin("ge_u", 0x4F)
		addUn("clz", 0x67)
		addUn("ctz", 0x68)
		addUn("popcnt", 0x69)
		addBin("add", 0x6A)
		addBin("sub", 0x6B)
		addBin("mul", 0x6C)
		addBin("div_s", 0x6D)
		addBin("div_u", 0x6E)
		addBin("rem_s", 0x6F)
		addBin("rem_u", 0x70)
		addBin("and", 0x71)
		addBin("or", 0x72)
		addBin("xor", 0x73)
		addBin("shl", 0x74)
		addBin("shr_s", 0x75)
		addBin("shr_u", 0x76)
		addBin("rotl", 0x77)
		addBin("rotr", 0x78)
		addUn("extend8_s", 0xC0)
		addUn("extend16_s", 0xC1)

		mod, err := Compile(b.build(), cfg)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		defer mod.Close()
		inst, err := mod.NewInstance()
		if err != nil {
			t.Fatalf("NewInstance: %v", err)
		}
		defer inst.Close()

		callUn := func(name string, a int32) int32 {
			t.Helper()
			h, err := inst.ResolveFunc(name)
			if err != nil {
				t.Fatal(err)
			}
			res, err := inst.CallI32(h, a)
			if err != nil {
				t.Fatalf("%s(%d): %v", name, a, err)
			}
			return res
		}
		callBin := func(name string, a, c int32) int32 {
			t.Helper()
			var args = [2]uint64{uint64(uint32(a)), uint64(uint32(c))}
			var res [1]uint64
			if err := inst.CallByName(name, args[:], res[:]); err != nil {
				t.Fatalf("%s(%d,%d): %v", name, a, c, err)
			}
			return int32(res[0])
		}

		if callUn("eqz", 0) != 1 || callUn("eqz", 5) != 0 {
			t.Fatal("i32.eqz mismatch")
		}
		if callBin("eq", 7, 7) != 1 || callBin("ne", 7, 8) != 1 {
			t.Fatal("i32.eq/ne mismatch")
		}
		if callBin("lt_s", -5, 2) != 1 || callBin("lt_u", -5, 2) != 0 {
			t.Fatal("i32.lt_s/lt_u mismatch")
		}
		if callBin("gt_s", 2, -5) != 1 || callBin("gt_u", -1, 1) != 1 {
			t.Fatal("i32.gt_s/gt_u mismatch")
		}
		if callBin("le_s", -5, -5) != 1 || callBin("le_u", 1, -1) != 1 {
			t.Fatal("i32.le mismatch")
		}
		if callBin("ge_s", 5, 5) != 1 || callBin("ge_u", -1, 0) != 1 {
			t.Fatal("i32.ge mismatch")
		}
		if callUn("clz", 0x00100000) != 11 || callUn("ctz", 0x00100000) != 20 || callUn("popcnt", 0x0F0F0F0F) != 16 {
			t.Fatal("i32 bit counts mismatch")
		}
		if callBin("add", 10, -3) != 7 || callBin("sub", 10, 25) != -15 || callBin("mul", -6, 7) != -42 {
			t.Fatal("i32 add/sub/mul mismatch")
		}
		if callBin("div_s", -17, 5) != -3 || callBin("div_u", -1, 2) != 0x7FFFFFFF {
			t.Fatal("i32 div mismatch")
		}
		if callBin("rem_s", -17, 5) != -2 || callBin("rem_s", math.MinInt32, -1) != 0 || callBin("rem_u", 17, 5) != 2 {
			t.Fatal("i32 rem mismatch")
		}
		if callBin("and", 0xFF0F, 0x0FFF) != 0x0F0F || callBin("or", 0xF0, 0x0F) != 0xFF || callBin("xor", 0xFF, 0x0F) != 0xF0 {
			t.Fatal("i32 bitwise mismatch")
		}
		if callBin("shl", 1, 35) != 8 || callBin("shr_s", -8, 1) != -4 || callBin("shr_u", -8, 1) != 0x7FFFFFFC {
			t.Fatal("i32 shifts mismatch")
		}
		if callBin("rotl", 0x12345678, 8) != 0x34567812 || callBin("rotr", 0x12345678, 8) != 0x78123456 {
			t.Fatal("i32 rotates mismatch")
		}
		if callUn("extend8_s", 0xFF) != -1 || callUn("extend8_s", 0x7F) != 127 {
			t.Fatal("i32.extend8_s mismatch")
		}
		if callUn("extend16_s", 0x8000) != -32768 || callUn("extend16_s", 0x7FFF) != 32767 {
			t.Fatal("i32.extend16_s mismatch")
		}
	})
}

func TestWASM10I64AndFloatConversions(t *testing.T) {
	testBothFusionModes(t, func(t *testing.T, cfg Config) {
		var b wasmBuilder
		tI64Bin := b.addType([]ValType{ValI64, ValI64}, []ValType{ValI64})
		tI64Cmp := b.addType([]ValType{ValI64, ValI64}, []ValType{ValI32})
		tI64Un := b.addType([]ValType{ValI64}, []ValType{ValI64})
		tF64Bin := b.addType([]ValType{ValF64, ValF64}, []ValType{ValF64})
		tF64Un := b.addType([]ValType{ValF64}, []ValType{ValF64})
		tF64I64 := b.addType([]ValType{ValF64}, []ValType{ValI64})
		tF32Bin := b.addType([]ValType{ValF32, ValF32}, []ValType{ValF32})

		b.addExport("i64_mul", ExternFunc, b.addFunc(tI64Bin, nil, []byte{0x20, 0, 0x20, 1, 0x7E}))
		b.addExport("i64_div_s", ExternFunc, b.addFunc(tI64Bin, nil, []byte{0x20, 0, 0x20, 1, 0x7F}))
		b.addExport("i64_rem_s", ExternFunc, b.addFunc(tI64Bin, nil, []byte{0x20, 0, 0x20, 1, 0x81}))
		b.addExport("i64_rotl", ExternFunc, b.addFunc(tI64Bin, nil, []byte{0x20, 0, 0x20, 1, 0x89}))
		b.addExport("i64_lt_u", ExternFunc, b.addFunc(tI64Cmp, nil, []byte{0x20, 0, 0x20, 1, 0x54}))
		b.addExport("i64_ext32_s", ExternFunc, b.addFunc(tI64Un, nil, []byte{0x20, 0, 0xC4}))
		b.addExport("f64_min", ExternFunc, b.addFunc(tF64Bin, nil, []byte{0x20, 0, 0x20, 1, 0xA4}))
		b.addExport("f64_max", ExternFunc, b.addFunc(tF64Bin, nil, []byte{0x20, 0, 0x20, 1, 0xA5}))
		b.addExport("f64_nearest", ExternFunc, b.addFunc(tF64Un, nil, []byte{0x20, 0, 0x9E}))
		b.addExport("f64_sqrt", ExternFunc, b.addFunc(tF64Un, nil, []byte{0x20, 0, 0x9F}))
		b.addExport("f64_copysign", ExternFunc, b.addFunc(tF64Bin, nil, []byte{0x20, 0, 0x20, 1, 0xA6}))
		b.addExport("f64_reinterp", ExternFunc, b.addFunc(tF64I64, nil, []byte{0x20, 0, 0xBD}))
		b.addExport("i64_trunc_sat_s", ExternFunc, b.addFunc(tF64I64, nil, []byte{0x20, 0, 0xFC, 6}))
		b.addExport("i64_trunc_sat_u", ExternFunc, b.addFunc(tF64I64, nil, []byte{0x20, 0, 0xFC, 7}))
		b.addExport("i64_trunc_s", ExternFunc, b.addFunc(tF64I64, nil, []byte{0x20, 0, 0xB0}))
		b.addExport("f32_min", ExternFunc, b.addFunc(tF32Bin, nil, []byte{0x20, 0, 0x20, 1, 0x96}))

		mod, err := Compile(b.build(), cfg)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		defer mod.Close()
		inst, err := mod.NewInstance()
		if err != nil {
			t.Fatal(err)
		}
		defer inst.Close()

		var res [1]uint64
		minI64 := int64(math.MinInt64)
		if err := inst.CallByName("i64_rem_s", []uint64{uint64(minI64), ^uint64(0)}, res[:]); err != nil || res[0] != 0 {
			t.Fatalf("i64.rem_s(MinInt64,-1) = %d, %v", int64(res[0]), err)
		}
		if err := inst.CallByName("i64_ext32_s", []uint64{0x80000000}, res[:]); err != nil || int64(res[0]) != -2147483648 {
			t.Fatalf("i64.extend32_s = %d, %v", int64(res[0]), err)
		}
		// f64.min(-0, +0) must be -0; f64.min(NaN, 1) must be NaN.
		negZero := math.Copysign(0, -1)
		if err := inst.CallByName("f64_min", []uint64{math.Float64bits(0), math.Float64bits(negZero)}, res[:]); err != nil {
			t.Fatal(err)
		}
		if !math.Signbit(math.Float64frombits(res[0])) {
			t.Fatal("f64.min(+0, -0) did not preserve -0")
		}
		if err := inst.CallByName("f64_min", []uint64{math.Float64bits(math.NaN()), math.Float64bits(5)}, res[:]); err != nil {
			t.Fatal(err)
		}
		if !math.IsNaN(math.Float64frombits(res[0])) {
			t.Fatal("f64.min(NaN, 5) must be NaN")
		}
		// f64.nearest ties-to-even: 2.5 -> 2.0, 3.5 -> 4.0.
		hNearest, _ := inst.ResolveFunc("f64_nearest")
		if v, err := inst.CallF64(hNearest, 2.5); err != nil || v != 2.0 {
			t.Fatalf("nearest(2.5) = %v, %v", v, err)
		}
		if v, err := inst.CallF64(hNearest, 3.5); err != nil || v != 4.0 {
			t.Fatalf("nearest(3.5) = %v, %v", v, err)
		}
		// Reinterpret f64 -> i64.
		if err := inst.CallByName("f64_reinterp", []uint64{math.Float64bits(3.14159)}, res[:]); err != nil || res[0] != math.Float64bits(3.14159) {
			t.Fatalf("reinterpret mismatch")
		}
		// Saturating truncations never trap on NaN / Inf.
		if err := inst.CallByName("i64_trunc_sat_s", []uint64{math.Float64bits(math.NaN())}, res[:]); err != nil || res[0] != 0 {
			t.Fatalf("trunc_sat_s(NaN) = %d, %v", res[0], err)
		}
		if err := inst.CallByName("i64_trunc_sat_s", []uint64{math.Float64bits(math.Inf(1))}, res[:]); err != nil || int64(res[0]) != math.MaxInt64 {
			t.Fatalf("trunc_sat_s(+Inf) = %d, %v", int64(res[0]), err)
		}
		if err := inst.CallByName("i64_trunc_sat_u", []uint64{math.Float64bits(math.Inf(1))}, res[:]); err != nil || res[0] != math.MaxUint64 {
			t.Fatalf("trunc_sat_u(+Inf) = %d, %v", res[0], err)
		}
		// Trapping truncation traps cleanly on NaN.
		if err := inst.CallByName("i64_trunc_s", []uint64{math.Float64bits(math.NaN())}, res[:]); !errors.Is(err, ErrInvalidConversionToInt) {
			t.Fatalf("i64.trunc_f64_s(NaN) err = %v, want ErrInvalidConversionToInt", err)
		}
	})
}

func TestControlFlowCallIndirectAndBulkMemory(t *testing.T) {
	testBothFusionModes(t, func(t *testing.T, cfg Config) {
		var b wasmBuilder
		b.addMemory(1, true, 4)
		b.addTable(4, true, 4)

		// Global 0: mutable i32 = 100
		gInit := appendI32Const(nil, 100)
		gInit = append(gInit, 0x0B)
		b.addGlobal(ValI32, true, gInit)

		tVoid := b.addType(nil, nil)
		tI32I32 := b.addType([]ValType{ValI32}, []ValType{ValI32})
		tI32Bin := b.addType([]ValType{ValI32, ValI32}, []ValType{ValI32})

		// Start func sets global 0 = 123.
		startBody := appendI32Const(nil, 123)
		startBody = append(startBody, 0x24, 0) // global.set 0
		fStart := b.addFunc(tVoid, nil, startBody)
		b.hasStart = true
		b.startIdx = fStart

		// Recursive fib(n): tests call, if/else, recursion.
		var fib []byte
		fib = append(fib, 0x20, 0, 0x41, 2, 0x48)          // n < 2
		fib = append(fib, 0x04, 0x7F)                      // if (result i32)
		fib = append(fib, 0x20, 0)                         //   n
		fib = append(fib, 0x05)                            // else
		fib = append(fib, 0x20, 0, 0x41, 1, 0x6B, 0x10, 1) // fib(n-1) (funcIdx=1)
		fib = append(fib, 0x20, 0, 0x41, 2, 0x6B, 0x10, 1) // fib(n-2)
		fib = append(fib, 0x6A)                            // add
		fib = append(fib, 0x0B)                            // end if
		fFib := b.addFunc(tI32I32, nil, fib)
		b.addExport("fib", ExternFunc, fFib)

		// br_table switch(x): 0->10, 1->20, default->99 with stack unwind!
		var sw []byte
		sw = append(sw, 0x02, 0x7F)       // block outer (result i32)
		sw = append(sw, 0x02, 0x40)       // block c1
		sw = append(sw, 0x02, 0x40)       // block c0
		sw = append(sw, 0x41, 77)         // extra value on stack to test br_table unwind!
		sw = append(sw, 0x20, 0)          // switch index
		sw = append(sw, 0x0E, 2, 0, 1, 2) // br_table [0, 1] default=2? Wait: depth 2 needs i32 result -> use 0,1,default=1? Let's make 3 void blocks.
		sw = nil
		sw = append(sw, 0x02, 0x7F)        // outer (result i32)
		sw = append(sw, 0x02, 0x40)        // cDef (depth 2 from inner)
		sw = append(sw, 0x02, 0x40)        // c1   (depth 1)
		sw = append(sw, 0x02, 0x40)        // c0   (depth 0)
		sw = append(sw, 0x41, 55)          // junk value to unwind!
		sw = append(sw, 0x20, 0)           // index
		sw = append(sw, 0x0E, 2, 0, 1, 2)  // br_table 0->c0, 1->c1, def->cDef
		sw = append(sw, 0x0B)              // end c0
		sw = append(sw, 0x41, 10, 0x0C, 2) // br outer with 10
		sw = append(sw, 0x0B)              // end c1
		sw = append(sw, 0x41, 20, 0x0C, 1) // br outer with 20
		sw = append(sw, 0x0B)              // end cDef
		sw = appendI32Const(sw, 99)
		sw = append(sw, 0x0B) // end outer
		fSwitch := b.addFunc(tI32I32, nil, sw)
		b.addExport("switch", ExternFunc, fSwitch)

		// Functions for call_indirect: double(x) and add(a,b).
		fDouble := b.addFunc(tI32I32, nil, []byte{0x20, 0, 0x41, 2, 0x6C})
		fAdd := b.addFunc(tI32Bin, nil, []byte{0x20, 0, 0x20, 1, 0x6A})
		b.addElem(0, fDouble, fAdd) // table[0]=fDouble, table[1]=fAdd, table[2]=uninit

		// dispatch(idx, x) -> call_indirect(type=tI32I32, table=0)
		fDisp := b.addFunc(tI32Bin, nil, []byte{0x20, 1, 0x20, 0, 0x11, byte(tI32I32), 0x00})
		b.addExport("dispatch", ExternFunc, fDisp)

		// Bulk memory: passive data segment 0 = "VIBEDB", memory.init + memory.copy + memory.fill + data.drop.
		b.addPassiveData([]byte("VIBEDB"))
		var memOp []byte
		// memory.init seg=0: dst=16, src=0, len=6
		memOp = append(memOp, 0x41, 16, 0x41, 0, 0x41, 6, 0xFC, 8, 0, 0)
		// memory.copy dst=32, src=16, len=6
		memOp = append(memOp, 0x41, 32, 0x41, 16, 0x41, 6, 0xFC, 10, 0, 0)
		// memory.fill dst=48, val='!', len=4
		memOp = append(memOp, 0x41, 48, 0x41, '!', 0x41, 4, 0xFC, 11, 0)
		// data.drop seg=0
		memOp = append(memOp, 0xFC, 9, 0)
		// return global.get 0 (should be 123 from start func)
		memOp = append(memOp, 0x23, 0)
		fMemOp := b.addFunc(b.addType(nil, []ValType{ValI32}), nil, memOp)
		b.addExport("mem_ops", ExternFunc, fMemOp)

		mod, err := Compile(b.build(), cfg)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		defer mod.Close()
		inst, err := mod.NewInstance()
		if err != nil {
			t.Fatal(err)
		}
		defer inst.Close()

		// fib(10) == 55
		hFib, _ := inst.ResolveFunc("fib")
		if v, err := inst.CallI32(hFib, 10); err != nil || v != 55 {
			t.Fatalf("fib(10) = %d, %v", v, err)
		}

		// br_table switch
		hSw, _ := inst.ResolveFunc("switch")
		for idx, want := range map[int32]int32{0: 10, 1: 20, 2: 99, 999: 99} {
			if got, err := inst.CallI32(hSw, idx); err != nil || got != want {
				t.Fatalf("switch(%d) = %d, %v; want %d", idx, got, err, want)
			}
		}

		// call_indirect success
		var res [1]uint64
		if err := inst.CallByName("dispatch", []uint64{0, 21}, res[:]); err != nil || res[0] != 42 {
			t.Fatalf("dispatch(0,21) = %d, %v", res[0], err)
		}
		// call_indirect type mismatch (slot 1 is fAdd, expects 2 params)
		if err := inst.CallByName("dispatch", []uint64{1, 21}, res[:]); !errors.Is(err, ErrIndirectCallTypeMismatch) {
			t.Fatalf("dispatch type mismatch err = %v", err)
		}
		if err := inst.Reset(); err != nil {
			t.Fatal(err)
		}
		// call_indirect uninitialized element (slot 2)
		if err := inst.CallByName("dispatch", []uint64{2, 21}, res[:]); !errors.Is(err, ErrUninitializedElement) {
			t.Fatalf("dispatch uninit err = %v", err)
		}
		if err := inst.Reset(); err != nil {
			t.Fatal(err)
		}
		// call_indirect OOB element (slot 9)
		if err := inst.CallByName("dispatch", []uint64{9, 21}, res[:]); !errors.Is(err, ErrUndefinedElement) {
			t.Fatalf("dispatch OOB err = %v", err)
		}
		if err := inst.Reset(); err != nil {
			t.Fatal(err)
		}

		// Bulk memory + start global check.
		hMem, _ := inst.ResolveFunc("mem_ops")
		gVal, err := inst.CallRetI32(hMem)
		if err != nil || gVal != 123 {
			t.Fatalf("mem_ops = %d, %v (want 123)", gVal, err)
		}
		mem := inst.Memory()
		if !bytes.Equal(mem[16:22], []byte("VIBEDB")) || !bytes.Equal(mem[32:38], []byte("VIBEDB")) || !bytes.Equal(mem[48:52], []byte("!!!!")) {
			t.Fatalf("bulk memory contents mismatch: %q %q %q", mem[16:22], mem[32:38], mem[48:52])
		}
	})
}

func TestWASISandboxAndZeroAllocStubs(t *testing.T) {
	var b wasmBuilder
	b.addMemory(1, true, 2)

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

	// Active data: "hello wasi\n" at offset 128; iovec at offset 0: ptr=128, len=11.
	msg := []byte("hello wasi\n")
	b.addActiveData(128, msg)
	var iov [8]byte
	binary.LittleEndian.PutUint32(iov[0:4], 128)
	binary.LittleEndian.PutUint32(iov[4:8], uint32(len(msg)))
	b.addActiveData(0, iov[:])

	// log_msg() -> fd_write(1, 0, 1, 16)
	var logBody []byte
	logBody = appendI32Const(logBody, 1)
	logBody = appendI32Const(logBody, 0)
	logBody = appendI32Const(logBody, 1)
	logBody = appendI32Const(logBody, 16)
	logBody = append(logBody, 0x10, byte(impFdWrite))
	b.addExport("log_msg", ExternFunc, b.addFunc(tRetI32, nil, logBody))

	// get_clock() -> clock_time_get(1, 0, 32)
	var clkBody []byte
	clkBody = appendI32Const(clkBody, 1)
	clkBody = appendI64Const(clkBody, 0)
	clkBody = appendI32Const(clkBody, 32)
	clkBody = append(clkBody, 0x10, byte(impClock))
	b.addExport("get_clock", ExternFunc, b.addFunc(tRetI32, nil, clkBody))

	// get_rand() -> random_get(64, 16)
	var rndBody []byte
	rndBody = appendI32Const(rndBody, 64)
	rndBody = appendI32Const(rndBody, 16)
	rndBody = append(rndBody, 0x10, byte(impRand))
	b.addExport("get_rand", ExternFunc, b.addFunc(tRetI32, nil, rndBody))

	// probe_fs() -> fd_prestat_get(3, 96) (must return EBADF = 8!)
	var fsBody []byte
	fsBody = appendI32Const(fsBody, 3)
	fsBody = appendI32Const(fsBody, 96)
	fsBody = append(fsBody, 0x10, byte(impPrestat))
	b.addExport("probe_fs", ExternFunc, b.addFunc(tRetI32, nil, fsBody))

	// probe_env() -> environ_sizes_get(96, 100)
	var envBody []byte
	envBody = appendI32Const(envBody, 96)
	envBody = appendI32Const(envBody, 100)
	envBody = append(envBody, 0x10, byte(impEnvSz))
	b.addExport("probe_env", ExternFunc, b.addFunc(tRetI32, nil, envBody))

	// exit_code(code) -> proc_exit(code)
	b.addExport("exit_code", ExternFunc, b.addFunc(tI32Void, nil, []byte{0x20, 0, 0x10, byte(impProcExit)}))

	wasmBytes := b.build()

	// 1. Default config (real monotonic clock + crypto/rand), bounded MaxLogBytes=20.
	mod, err := Compile(wasmBytes, Config{MaxLogBytes: 20})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	defer mod.Close()
	inst, err := mod.NewInstance()
	if err != nil {
		t.Fatal(err)
	}
	defer inst.Close()

	hLog, _ := inst.ResolveFunc("log_msg")
	hClk, _ := inst.ResolveFunc("get_clock")
	hRnd, _ := inst.ResolveFunc("get_rand")
	hFS, _ := inst.ResolveFunc("probe_fs")
	hEnv, _ := inst.ResolveFunc("probe_env")
	hExit, _ := inst.ResolveFunc("exit_code")

	// fd_write captures bounded logs without error even past MaxLogBytes.
	for i := 0; i < 5; i++ {
		if errno, err := inst.CallRetI32(hLog); err != nil || errno != 0 {
			t.Fatalf("log_msg[%d] = %d, %v", i, errno, err)
		}
	}
	if len(inst.Logs()) != 20 {
		t.Fatalf("bounded logs len = %d, want 20", len(inst.Logs()))
	}
	if !bytes.HasPrefix(inst.Logs(), msg) {
		t.Fatalf("unexpected log prefix %q", inst.Logs())
	}

	// Zero filesystem escape: fd_prestat_get returns EBADF (8).
	if errno, err := inst.CallRetI32(hFS); err != nil || uint64(errno) != wasiEBADF {
		t.Fatalf("fd_prestat_get = %d, %v; want EBADF(8)", errno, err)
	}
	if errno, err := inst.CallRetI32(hEnv); err != nil || errno != 0 {
		t.Fatalf("environ_sizes_get = %d, %v", errno, err)
	}

	// Clock + crypto/rand work and allocate 0 B/op!
	if errno, err := inst.CallRetI32(hClk); err != nil || errno != 0 {
		t.Fatalf("clock_time_get = %d, %v", errno, err)
	}
	if errno, err := inst.CallRetI32(hRnd); err != nil || errno != 0 {
		t.Fatalf("random_get = %d, %v", errno, err)
	}

	// Assert 0 allocs/op on WASI fd_write, clock_time_get, and crypto/rand random_get!
	if allocs := testing.AllocsPerRun(100, func() {
		inst.ClearLogs()
		_, _ = inst.CallRetI32(hLog)
	}); allocs != 0 {
		t.Fatalf("wasi fd_write allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_, _ = inst.CallRetI32(hClk)
	}); allocs != 0 {
		t.Fatalf("wasi clock_time_get allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_, _ = inst.CallRetI32(hRnd)
	}); allocs != 0 {
		t.Fatalf("wasi random_get (crypto/rand) allocs = %v, want 0", allocs)
	}

	// proc_exit(42) traps cleanly with ExitCode=42.
	err = inst.CallI32Void(hExit, 42)
	var trap *TrapError
	if !errors.As(err, &trap) || !errors.Is(err, ErrProcExit) || trap.ExitCode != 42 {
		t.Fatalf("proc_exit(42) err = %v", err)
	}

	// Deterministic seed reproducibility test.
	detMod, err := Compile(wasmBytes, Config{
		DeterministicSeed: 1337,
		ClockNowNanos:     func(uint32) uint64 { return 9876543210 },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer detMod.Close()
	i1, _ := detMod.NewInstance()
	i2, _ := detMod.NewInstance()
	defer i1.Close()
	defer i2.Close()
	hClkDet, _ := detMod.ResolveFunc("get_clock")
	hRndDet, _ := detMod.ResolveFunc("get_rand")
	_, _ = i1.CallRetI32(hClkDet)
	_, _ = i1.CallRetI32(hRndDet)
	_, _ = i2.CallRetI32(hRndDet)
	if got := binary.LittleEndian.Uint64(i1.Memory()[32:40]); got != 9876543210 {
		t.Fatalf("deterministic clock = %d, want 9876543210", got)
	}
	if !bytes.Equal(i1.Memory()[64:80], i2.Memory()[64:80]) {
		t.Fatal("deterministic random_get differed across instances")
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_, _ = i1.CallRetI32(hRndDet)
	}); allocs != 0 {
		t.Fatalf("wasi random_get (deterministic) allocs = %v, want 0", allocs)
	}
}
