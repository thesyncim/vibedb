// Package wasmext provides VibeDB's zero-allocation, zero-unsafe TinyGo guest
// SDK for building sandboxed, batched columnar WebAssembly extensions.
//
// Extensions import this package, implement one or more canonical batch kernel
// exports (vibedb_eval_i64_batch, vibedb_eval_f64_batch,
// vibedb_eval_i64_binary_batch, vibedb_eval_bytes_batch), and compile with:
//
//	tinygo build -target=wasip1 -scheduler=none -gc=leaking -no-debug -opt=2 -buildmode=c-shared -o myext.wasm .
//
// The package uses a static fixed-size linear-memory scratch buffer and
// performs zero guest heap allocations per batch call, preventing TinyGo GC
// pauses and heap growth across millions of batches.
package wasmext

import (
	"encoding/binary"
	"math"
)

// Canonical VibeDB Columnar Batch ABI export names.
const (
	ExportScratchPtr         = "vibedb_scratch_ptr"
	ExportScratchCap         = "vibedb_scratch_cap"
	ExportSetScratchBase     = "vibedb_set_scratch_base"
	ExportEvalI64Batch       = "vibedb_eval_i64_batch"
	ExportEvalF64Batch       = "vibedb_eval_f64_batch"
	ExportEvalF32Batch       = "vibedb_eval_f32_batch"
	ExportEvalI64BinaryBatch = "vibedb_eval_i64_binary_batch"
	ExportEvalBytesBatch     = "vibedb_eval_bytes_batch"
	ExportEvalF32Dot         = "vibedb_eval_f32_dot"
	ExportEvalF32Cosine      = "vibedb_eval_f32_cosine"
	ExportEvalF32L2          = "vibedb_eval_f32_l2"
)

// Canonical negative return codes for guest batch kernels.
const (
	ErrInvalidArg     int32 = -1
	ErrOutputTooSmall int32 = -2
	ErrGuestFault     int32 = -3
)

// DefaultScratchCap is the static linear-memory scratch buffer capacity (256 KiB = 4 pages).
// That fits up to 16,384 int64/float64 input + output rows in a single WASM call
// with zero guest heap allocations.
const DefaultScratchCap = 256 * 1024

// Static, zero-allocation guest scratch buffer in linear memory.
var scratch [DefaultScratchCap]byte
var scratchBase int32

// Scratch returns the backing static scratch buffer slice.
func Scratch() []byte {
	return scratch[:]
}

// ScratchCap returns the byte capacity of the static scratch buffer.
func ScratchCap() int32 {
	return int32(len(scratch))
}

// SetScratchBase records the linear-memory base address of scratch[0] supplied
// by the host during instance initialization.
func SetScratchBase(base int32) {
	scratchBase = base
}

// ScratchBase returns the currently configured linear-memory base address.
func ScratchBase() int32 {
	return scratchBase
}

// Offset translates a host-supplied linear-memory pointer inside the scratch
// region into a bounds-checked index into Scratch().
func Offset(ptr int32) (int, bool) {
	off := int(ptr - scratchBase)
	if off < 0 || off > len(scratch) {
		return 0, false
	}
	return off, true
}

// ReadI64 reads element idx from a packed little-endian int64 byte slice.
func ReadI64(buf []byte, idx int) int64 {
	off := idx * 8
	return int64(binary.LittleEndian.Uint64(buf[off : off+8]))
}

// WriteI64 writes element idx into a packed little-endian int64 byte slice.
func WriteI64(buf []byte, idx int, v int64) {
	off := idx * 8
	binary.LittleEndian.PutUint64(buf[off:off+8], uint64(v))
}

// ReadF64 reads element idx from a packed little-endian float64 byte slice.
func ReadF64(buf []byte, idx int) float64 {
	off := idx * 8
	return math.Float64frombits(binary.LittleEndian.Uint64(buf[off : off+8]))
}

// WriteF64 writes element idx into a packed little-endian float64 byte slice.
func WriteF64(buf []byte, idx int, v float64) {
	off := idx * 8
	binary.LittleEndian.PutUint64(buf[off:off+8], math.Float64bits(v))
}

// ReadF32 reads element idx from a packed little-endian float32 byte slice.
func ReadF32(buf []byte, idx int) float32 {
	off := idx * 4
	return math.Float32frombits(binary.LittleEndian.Uint32(buf[off : off+4]))
}

// WriteF32 writes element idx into a packed little-endian float32 byte slice.
func WriteF32(buf []byte, idx int, v float32) {
	off := idx * 4
	binary.LittleEndian.PutUint32(buf[off:off+4], math.Float32bits(v))
}

// ReadU32 reads element idx from a packed little-endian uint32 byte slice.
func ReadU32(buf []byte, idx int) uint32 {
	off := idx * 4
	return binary.LittleEndian.Uint32(buf[off : off+4])
}

// WriteU32 writes element idx into a packed little-endian uint32 byte slice.
func WriteU32(buf []byte, idx int, v uint32) {
	off := idx * 4
	binary.LittleEndian.PutUint32(buf[off:off+4], v)
}

// RunI64Batch executes a unary int64 transform across count elements directly
// inside the static scratch buffer with zero allocations.
func RunI64Batch(inPtr, count, outPtr int32, fn func(int64) int64) int32 {
	if count < 0 {
		return ErrInvalidArg
	}
	if count == 0 {
		return 0
	}
	inOff, ok := Offset(inPtr)
	if !ok {
		return ErrInvalidArg
	}
	outOff, ok := Offset(outPtr)
	if !ok {
		return ErrInvalidArg
	}
	byteLen := int(count) * 8
	if byteLen < 0 || inOff+byteLen > len(scratch) || outOff+byteLen > len(scratch) {
		return ErrInvalidArg
	}
	inBuf := scratch[inOff : inOff+byteLen]
	outBuf := scratch[outOff : outOff+byteLen]
	n := int(count)
	for i := 0; i < n; i++ {
		o := i * 8
		v := int64(binary.LittleEndian.Uint64(inBuf[o : o+8]))
		binary.LittleEndian.PutUint64(outBuf[o:o+8], uint64(fn(v)))
	}
	return count
}

// RunF64Batch executes a unary float64 transform across count elements directly
// inside the static scratch buffer with zero allocations.
func RunF64Batch(inPtr, count, outPtr int32, fn func(float64) float64) int32 {
	if count < 0 {
		return ErrInvalidArg
	}
	if count == 0 {
		return 0
	}
	inOff, ok := Offset(inPtr)
	if !ok {
		return ErrInvalidArg
	}
	outOff, ok := Offset(outPtr)
	if !ok {
		return ErrInvalidArg
	}
	byteLen := int(count) * 8
	if byteLen < 0 || inOff+byteLen > len(scratch) || outOff+byteLen > len(scratch) {
		return ErrInvalidArg
	}
	inBuf := scratch[inOff : inOff+byteLen]
	outBuf := scratch[outOff : outOff+byteLen]
	n := int(count)
	for i := 0; i < n; i++ {
		o := i * 8
		v := math.Float64frombits(binary.LittleEndian.Uint64(inBuf[o : o+8]))
		binary.LittleEndian.PutUint64(outBuf[o:o+8], math.Float64bits(fn(v)))
	}
	return count
}

// RunF32Batch executes a unary float32 transform across count elements directly
// inside the static scratch buffer with zero allocations.
func RunF32Batch(inPtr, count, outPtr int32, fn func(float32) float32) int32 {
	if count < 0 {
		return ErrInvalidArg
	}
	if count == 0 {
		return 0
	}
	inOff, ok := Offset(inPtr)
	if !ok {
		return ErrInvalidArg
	}
	outOff, ok := Offset(outPtr)
	if !ok {
		return ErrInvalidArg
	}
	byteLen := int(count) * 4
	if byteLen < 0 || inOff+byteLen > len(scratch) || outOff+byteLen > len(scratch) {
		return ErrInvalidArg
	}
	inBuf := scratch[inOff : inOff+byteLen]
	outBuf := scratch[outOff : outOff+byteLen]
	n := int(count)
	for i := 0; i < n; i++ {
		o := i * 4
		v := math.Float32frombits(binary.LittleEndian.Uint32(inBuf[o : o+4]))
		binary.LittleEndian.PutUint32(outBuf[o:o+4], math.Float32bits(fn(v)))
	}
	return count
}

// HostSIMDDotF32 delegates a float32 dot product directly to VibeDB's native
// hardware SIMD host intrinsic (arm64 NEON / amd64 AVX2) with zero copies.
func HostSIMDDotF32(aPtr, bPtr, count int32) float32 {
	return hostSimdDotF32(aPtr, bPtr, count)
}

// HostSIMDCosineF32 delegates float32 cosine similarity directly to VibeDB's
// native hardware SIMD host intrinsic with zero copies.
func HostSIMDCosineF32(aPtr, bPtr, count int32) float32 {
	return hostSimdCosineF32(aPtr, bPtr, count)
}

// HostSIMDL2F32 delegates squared L2 distance directly to VibeDB's native
// hardware SIMD host intrinsic with zero copies.
func HostSIMDL2F32(aPtr, bPtr, count int32) float32 {
	return hostSimdL2F32(aPtr, bPtr, count)
}

// RunI64BinaryBatch executes a binary int64 transform across count elements
// directly inside the static scratch buffer with zero allocations.
func RunI64BinaryBatch(aPtr, bPtr, count, outPtr int32, fn func(int64, int64) int64) int32 {
	if count < 0 {
		return ErrInvalidArg
	}
	if count == 0 {
		return 0
	}
	aOff, ok := Offset(aPtr)
	if !ok {
		return ErrInvalidArg
	}
	bOff, ok := Offset(bPtr)
	if !ok {
		return ErrInvalidArg
	}
	outOff, ok := Offset(outPtr)
	if !ok {
		return ErrInvalidArg
	}
	byteLen := int(count) * 8
	if byteLen < 0 || aOff+byteLen > len(scratch) || bOff+byteLen > len(scratch) || outOff+byteLen > len(scratch) {
		return ErrInvalidArg
	}
	aBuf := scratch[aOff : aOff+byteLen]
	bBuf := scratch[bOff : bOff+byteLen]
	outBuf := scratch[outOff : outOff+byteLen]
	n := int(count)
	for i := 0; i < n; i++ {
		o := i * 8
		av := int64(binary.LittleEndian.Uint64(aBuf[o : o+8]))
		bv := int64(binary.LittleEndian.Uint64(bBuf[o : o+8]))
		binary.LittleEndian.PutUint64(outBuf[o:o+8], uint64(fn(av, bv)))
	}
	return count
}

// RunBytesBatch evaluates a zero-allocation packed-bytes transform over count
// rows in Arrow offset layout. fn writes the transformed bytes for row i into
// out and returns (bytesWritten, true), or (_, false) if out lacks capacity.
func RunBytesBatch(
	dataPtr, offsetsPtr, count, outDataPtr, outOffsetsPtr, outCap int32,
	fn func(in []byte, out []byte) (int, bool),
) int32 {
	if count < 0 || outCap < 0 {
		return ErrInvalidArg
	}
	inDataOff, ok := Offset(dataPtr)
	if !ok {
		return ErrInvalidArg
	}
	inOffsetsOff, ok := Offset(offsetsPtr)
	if !ok {
		return ErrInvalidArg
	}
	outDataOff, ok := Offset(outDataPtr)
	if !ok {
		return ErrInvalidArg
	}
	outOffsetsOff, ok := Offset(outOffsetsPtr)
	if !ok {
		return ErrInvalidArg
	}

	offBytes := (int(count) + 1) * 4
	if offBytes < 4 || inOffsetsOff+offBytes > len(scratch) || outOffsetsOff+offBytes > len(scratch) {
		return ErrInvalidArg
	}
	if outDataOff+int(outCap) > len(scratch) {
		return ErrInvalidArg
	}

	inOffs := scratch[inOffsetsOff : inOffsetsOff+offBytes]
	outOffs := scratch[outOffsetsOff : outOffsetsOff+offBytes]
	outBuf := scratch[outDataOff : outDataOff+int(outCap)]

	binary.LittleEndian.PutUint32(outOffs[0:4], 0)
	if count == 0 {
		return 0
	}

	totalIn := int(binary.LittleEndian.Uint32(inOffs[int(count)*4 : int(count)*4+4]))
	if totalIn < 0 || inDataOff+totalIn > len(scratch) {
		return ErrInvalidArg
	}
	inBuf := scratch[inDataOff : inDataOff+totalIn]

	outPos := 0
	prevIn := 0
	n := int(count)
	for i := 0; i < n; i++ {
		nextIn := int(binary.LittleEndian.Uint32(inOffs[(i+1)*4 : (i+1)*4+4]))
		if nextIn < prevIn || nextIn > totalIn {
			return ErrInvalidArg
		}
		written, fit := fn(inBuf[prevIn:nextIn], outBuf[outPos:])
		if !fit || written < 0 || outPos+written > len(outBuf) {
			return ErrOutputTooSmall
		}
		outPos += written
		binary.LittleEndian.PutUint32(outOffs[(i+1)*4:(i+1)*4+4], uint32(outPos))
		prevIn = nextIn
	}
	return int32(outPos)
}
