package wasmext

import (
	"bytes"
	"testing"
)

func TestSDKI64BatchAndZeroAllocs(t *testing.T) {
	SetScratchBase(4096)
	const count = 256
	inPtr := int32(4096)
	outPtr := int32(4096 + count*8)
	buf := Scratch()
	for i := 0; i < count; i++ {
		WriteI64(buf, i, int64(i-50))
	}

	fn := func(v int64) int64 { return v*3 + 7 }
	got := RunI64Batch(inPtr, count, outPtr, fn)
	if got != count {
		t.Fatalf("RunI64Batch = %d, want %d", got, count)
	}
	outBuf := buf[count*8:]
	for i := 0; i < count; i++ {
		want := int64(i-50)*3 + 7
		if v := ReadI64(outBuf, i); v != want {
			t.Fatalf("row %d: got %d, want %d", i, v, want)
		}
	}

	allocs := testing.AllocsPerRun(100, func() {
		if n := RunI64Batch(inPtr, count, outPtr, fn); n != count {
			t.Fatalf("unexpected count %d", n)
		}
	})
	if allocs != 0 {
		t.Fatalf("RunI64Batch allocs = %v, want 0", allocs)
	}
}

func TestSDKF64AndBinaryBatchesZeroAllocs(t *testing.T) {
	SetScratchBase(1024)
	const count = 128
	buf := Scratch()

	// F64 unary batch.
	inPtr := int32(1024)
	outPtr := int32(1024 + count*8)
	for i := 0; i < count; i++ {
		WriteF64(buf, i, float64(i)*0.5)
	}
	fFn := func(v float64) float64 { return v*1.5 + 2.25 }
	if got := RunF64Batch(inPtr, count, outPtr, fFn); got != count {
		t.Fatalf("RunF64Batch = %d, want %d", got, count)
	}
	for i := 0; i < count; i++ {
		want := float64(i)*0.5*1.5 + 2.25
		if v := ReadF64(buf[count*8:], i); v != want {
			t.Fatalf("f64 row %d: got %v, want %v", i, v, want)
		}
	}
	if allocs := testing.AllocsPerRun(100, func() {
		RunF64Batch(inPtr, count, outPtr, fFn)
	}); allocs != 0 {
		t.Fatalf("RunF64Batch allocs = %v, want 0", allocs)
	}

	// I64 binary batch.
	aPtr := int32(1024)
	bPtr := int32(1024 + count*8)
	cPtr := int32(1024 + count*16)
	for i := 0; i < count; i++ {
		WriteI64(buf, i, int64(i))
		WriteI64(buf[count*8:], i, int64(i*2))
	}
	binFn := func(a, b int64) int64 { return a*a + b }
	if got := RunI64BinaryBatch(aPtr, bPtr, count, cPtr, binFn); got != count {
		t.Fatalf("RunI64BinaryBatch = %d, want %d", got, count)
	}
	for i := 0; i < count; i++ {
		want := int64(i)*int64(i) + int64(i*2)
		if v := ReadI64(buf[count*16:], i); v != want {
			t.Fatalf("binary row %d: got %d, want %d", i, v, want)
		}
	}
	if allocs := testing.AllocsPerRun(100, func() {
		RunI64BinaryBatch(aPtr, bPtr, count, cPtr, binFn)
	}); allocs != 0 {
		t.Fatalf("RunI64BinaryBatch allocs = %v, want 0", allocs)
	}

	// F32 unary batch + host SIMD dot/cosine/l2 fallbacks.
	f32InPtr := int32(1024)
	f32OutPtr := int32(1024 + count*4)
	for i := 0; i < count; i++ {
		WriteF32(buf, i, float32(i)*0.5)
	}
	f32Fn := func(v float32) float32 { return v*1.5 + 2.25 }
	if got := RunF32Batch(f32InPtr, count, f32OutPtr, f32Fn); got != count {
		t.Fatalf("RunF32Batch = %d, want %d", got, count)
	}
	for i := 0; i < count; i++ {
		want := float32(i)*0.5*1.5 + 2.25
		if v := ReadF32(buf[count*4:], i); v != want {
			t.Fatalf("f32 row %d: got %v, want %v", i, v, want)
		}
	}
	if allocs := testing.AllocsPerRun(100, func() {
		RunF32Batch(f32InPtr, count, f32OutPtr, f32Fn)
	}); allocs != 0 {
		t.Fatalf("RunF32Batch allocs = %v, want 0", allocs)
	}
	if dot := HostSIMDDotF32(f32InPtr, f32InPtr, 4); dot != 0*0+0.5*0.5+1*1+1.5*1.5 {
		t.Fatalf("HostSIMDDotF32 = %v", dot)
	}
	if cos := HostSIMDCosineF32(f32InPtr, f32InPtr, 4); cos < 0.9999 || cos > 1.0001 {
		t.Fatalf("HostSIMDCosineF32 = %v, want ~1", cos)
	}
	if l2 := HostSIMDL2F32(f32InPtr, f32InPtr, 4); l2 != 0 {
		t.Fatalf("HostSIMDL2F32 = %v, want 0", l2)
	}
}

func TestSDKBytesBatchAndBounds(t *testing.T) {
	SetScratchBase(2048)
	buf := Scratch()
	rows := []string{"hello", "VibeDB", "", "tinygo-wasm"}
	var payload []byte
	offsets := []uint32{0}
	for _, s := range rows {
		payload = append(payload, s...)
		offsets = append(offsets, uint32(len(payload)))
	}

	inDataOff := 0
	copy(buf[inDataOff:], payload)
	inOffsetsOff := 64
	for i, o := range offsets {
		WriteU32(buf[inOffsetsOff:], i, o)
	}
	outOffsetsOff := 128
	outDataOff := 256
	outCap := int32(256)

	upper := func(in, out []byte) (int, bool) {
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
	}

	base := ScratchBase()
	written := RunBytesBatch(
		base+int32(inDataOff),
		base+int32(inOffsetsOff),
		int32(len(rows)),
		base+int32(outDataOff),
		base+int32(outOffsetsOff),
		outCap,
		upper,
	)
	if int(written) != len(payload) {
		t.Fatalf("RunBytesBatch written = %d, want %d", written, len(payload))
	}
	wantRows := []string{"HELLO", "VIBEDB", "", "TINYGO-WASM"}
	for i, want := range wantRows {
		s := ReadU32(buf[outOffsetsOff:], i)
		e := ReadU32(buf[outOffsetsOff:], i+1)
		got := buf[outDataOff+int(s) : outDataOff+int(e)]
		if !bytes.Equal(got, []byte(want)) {
			t.Fatalf("row %d = %q, want %q", i, got, want)
		}
	}

	// Verify output-too-small detection.
	if res := RunBytesBatch(base+int32(inDataOff), base+int32(inOffsetsOff), int32(len(rows)), base+int32(outDataOff), base+int32(outOffsetsOff), 4, upper); res != ErrOutputTooSmall {
		t.Fatalf("small cap returned %d, want ErrOutputTooSmall (%d)", res, ErrOutputTooSmall)
	}
	// Verify invalid negative count and out-of-range bounds.
	if res := RunI64Batch(base, -1, base, func(v int64) int64 { return v }); res != ErrInvalidArg {
		t.Fatalf("negative count returned %d, want ErrInvalidArg", res)
	}
	if res := RunI64BinaryBatch(base, base, 1<<30, base, func(a, b int64) int64 { return a + b }); res != ErrInvalidArg {
		t.Fatalf("oversized binary count returned %d, want ErrInvalidArg", res)
	}
	if res := RunBytesBatch(base+int32(inDataOff), base+int32(inOffsetsOff), int32(len(rows)), base+int32(outDataOff), base+int32(outOffsetsOff), 1<<30, upper); res != ErrInvalidArg {
		t.Fatalf("oversized bytes outCap returned %d, want ErrInvalidArg", res)
	}

	allocs := testing.AllocsPerRun(100, func() {
		RunBytesBatch(
			base+int32(inDataOff),
			base+int32(inOffsetsOff),
			int32(len(rows)),
			base+int32(outDataOff),
			base+int32(outOffsetsOff),
			outCap,
			upper,
		)
	})
	if allocs != 0 {
		t.Fatalf("RunBytesBatch allocs = %v, want 0", allocs)
	}
}
