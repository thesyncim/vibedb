//go:build !nowasm

package wasmext

import (
	"context"
	"encoding/binary"
	"fmt"
)

// Canonical VibeDB Columnar Batch ABI export names and guest error codes.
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

	GuestErrInvalidArg     int32 = -1
	GuestErrOutputTooSmall int32 = -2
	GuestErrFault          int32 = -3
)

// BatchHandles caches O(1) resolved export handles for the Columnar Batch ABI.
type BatchHandles struct {
	ScratchPtr     FuncHandle
	ScratchCap     FuncHandle
	SetScratchBase FuncHandle
	EvalI64        FuncHandle
	EvalF64        FuncHandle
	EvalF32        FuncHandle
	EvalI64Binary  FuncHandle
	EvalBytes      FuncHandle
	EvalF32Dot     FuncHandle
	EvalF32Cosine  FuncHandle
	EvalF32L2      FuncHandle
}

// ResolveBatchHandles resolves the canonical Columnar Batch ABI exports on m.
// vibedb_scratch_ptr and vibedb_scratch_cap are required; individual batch
// kernels are optional (modules export whichever kernels they implement).
func (m *Module) ResolveBatchHandles() (BatchHandles, error) {
	if m.Closed() {
		return BatchHandles{}, ErrModuleClosed
	}
	var h BatchHandles
	var err error

	h.ScratchPtr, err = m.resolveChecked(ExportScratchPtr, 0, 1)
	if err != nil {
		return BatchHandles{}, fmt.Errorf("%w: %v", ErrScratchUnavailable, err)
	}
	h.ScratchCap, err = m.resolveChecked(ExportScratchCap, 0, 1)
	if err != nil {
		return BatchHandles{}, fmt.Errorf("%w: %v", ErrScratchUnavailable, err)
	}
	if h.SetScratchBase, err = m.resolveOptional(ExportSetScratchBase, 1, 0); err != nil {
		return BatchHandles{}, err
	}
	if h.EvalI64, err = m.resolveOptional(ExportEvalI64Batch, 3, 1); err != nil {
		return BatchHandles{}, err
	}
	if h.EvalF64, err = m.resolveOptional(ExportEvalF64Batch, 3, 1); err != nil {
		return BatchHandles{}, err
	}
	if h.EvalF32, err = m.resolveOptional(ExportEvalF32Batch, 3, 1); err != nil {
		return BatchHandles{}, err
	}
	if h.EvalI64Binary, err = m.resolveOptional(ExportEvalI64BinaryBatch, 4, 1); err != nil {
		return BatchHandles{}, err
	}
	if h.EvalBytes, err = m.resolveOptional(ExportEvalBytesBatch, 6, 1); err != nil {
		return BatchHandles{}, err
	}
	if h.EvalF32Dot, err = m.resolveOptional(ExportEvalF32Dot, 3, 1); err != nil {
		return BatchHandles{}, err
	}
	if h.EvalF32Cosine, err = m.resolveOptional(ExportEvalF32Cosine, 3, 1); err != nil {
		return BatchHandles{}, err
	}
	if h.EvalF32L2, err = m.resolveOptional(ExportEvalF32L2, 3, 1); err != nil {
		return BatchHandles{}, err
	}
	return h, nil
}

func (m *Module) resolveChecked(name string, params, results uint16) (FuncHandle, error) {
	fn, err := m.ResolveFunc(name)
	if err != nil {
		return FuncHandle{}, err
	}
	if fn.numParams != params || fn.numResult != results {
		return FuncHandle{}, fmt.Errorf("%w: %s expects (%d)->(%d), got (%d)->(%d)", ErrSignatureMismatch, name, params, results, fn.numParams, fn.numResult)
	}
	return fn, nil
}

func (m *Module) resolveOptional(name string, params, results uint16) (FuncHandle, error) {
	fn, ok := m.funcHandles[name]
	if !ok {
		return FuncHandle{}, nil
	}
	if fn.numParams != params || fn.numResult != results {
		return FuncHandle{}, fmt.Errorf("%w: %s expects (%d)->(%d), got (%d)->(%d)", ErrSignatureMismatch, name, params, results, fn.numParams, fn.numResult)
	}
	return fn, nil
}

// BatchRunner executes columnar batch kernels across a pooled set of isolated
// JIT-compiled WebAssembly Instances with 0 B/op, 0 allocs/op on warm calls.
type BatchRunner struct {
	mod     *Module
	pool    *InstancePool
	handles BatchHandles
}

// NewBatchRunner creates a zero-alloc concurrent columnar BatchRunner backed
// by a bounded InstancePool.
func NewBatchRunner(ctx context.Context, mod *Module, poolCfg PoolConfig) (*BatchRunner, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	handles, err := mod.ResolveBatchHandles()
	if err != nil {
		return nil, err
	}
	if poolCfg.MaxInstances <= 0 {
		poolCfg.MaxInstances = DefaultMaxInstances
	}
	if poolCfg.Prewarm == 0 {
		poolCfg.Prewarm = 1
	}
	pool, err := NewInstancePool(ctx, mod, poolCfg)
	if err != nil {
		return nil, err
	}
	r := &BatchRunner{
		mod:     mod,
		pool:    pool,
		handles: handles,
	}
	// Eagerly initialize scratch metadata on all prewarmed instances so even
	// the very first batch invocation executes with 0 B/op, 0 allocs/op.
	if poolCfg.Prewarm > 0 {
		warm := make([]*Instance, 0, poolCfg.Prewarm)
		for i := 0; i < poolCfg.Prewarm; i++ {
			inst, err := pool.Acquire(ctx)
			if err != nil {
				for _, w := range warm {
					pool.Release(w)
				}
				pool.Close()
				return nil, err
			}
			if err := inst.ensureBatchScratch(ctx, handles); err != nil {
				pool.Release(inst)
				for _, w := range warm {
					pool.Release(w)
				}
				pool.Close()
				return nil, err
			}
			warm = append(warm, inst)
		}
		for _, w := range warm {
			pool.Release(w)
		}
	}
	return r, nil
}

// Close tears down the underlying InstancePool and immediately frees all
// linear memory owned by idle instances.
func (r *BatchRunner) Close() {
	if r != nil && r.pool != nil {
		r.pool.Close()
	}
}

// Drain closes the underlying InstancePool and waits until all in-flight
// instances are released and destroyed, or until ctx expires.
func (r *BatchRunner) Drain(ctx context.Context) error {
	if r == nil || r.pool == nil {
		return nil
	}
	return r.pool.Drain(ctx)
}

// Pool returns the underlying InstancePool for telemetry or direct scalar calls.
func (r *BatchRunner) Pool() *InstancePool { return r.pool }

// Handles returns the pre-resolved BatchHandles for this runner.
func (r *BatchRunner) Handles() BatchHandles { return r.handles }

func (inst *Instance) ensureBatchScratch(ctx context.Context, h BatchHandles) error {
	if inst.batchInit {
		return nil
	}
	if inst.mem == nil {
		return ErrScratchUnavailable
	}
	ptr, err := inst.CallRetI32(ctx, h.ScratchPtr)
	if err != nil {
		return err
	}
	capBytes, err := inst.CallRetI32(ctx, h.ScratchCap)
	if err != nil {
		return err
	}
	if ptr < 0 || capBytes <= 0 {
		return ErrScratchUnavailable
	}
	if _, ok := inst.mem.Read(uint32(ptr), uint32(capBytes)); !ok {
		return ErrScratchUnavailable
	}
	if h.SetScratchBase.valid {
		if err := inst.CallI32Void(ctx, h.SetScratchBase, ptr); err != nil {
			return err
		}
	}
	inst.scratchPtr = uint32(ptr)
	inst.scratchCap = uint32(capBytes)
	inst.batchInit = true
	return nil
}

func alignUp(v, align uint32) uint32 {
	return (v + align - 1) &^ (align - 1)
}

// EvalI64Batch evaluates vibedb_eval_i64_batch over contiguous int64 slices
// directly in zero-copy WASM linear memory with 0 B/op, 0 allocs/op.
func (r *BatchRunner) EvalI64Batch(ctx context.Context, in []int64, dst []int64) error {
	if !r.handles.EvalI64.valid {
		return ErrExportNotFound
	}
	if len(dst) < len(in) {
		return ErrOutputBufferTooSmall
	}
	if len(in) == 0 {
		return nil
	}
	inst, err := r.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	err = inst.evalI64Batch(ctx, r.handles, in, dst)
	r.pool.Release(inst)
	return err
}

func (inst *Instance) evalI64Batch(ctx context.Context, h BatchHandles, in []int64, dst []int64) error {
	if err := inst.ensureBatchScratch(ctx, h); err != nil {
		return err
	}
	start := alignUp(inst.scratchPtr, 16)
	end := inst.scratchPtr + inst.scratchCap
	if end <= start || end-start < 32 {
		return ErrScratchUnavailable
	}
	chunkCap := int(((end - start) / 2) / 8)
	// Round chunkCap down to multiple of 2 for 16-byte SIMD alignment of outPtr.
	if chunkCap >= 2 {
		chunkCap &^= 1
	}
	inPtr := start
	outPtr := alignUp(inPtr+uint32(chunkCap*8), 16)

	for off := 0; off < len(in); {
		n := len(in) - off
		if n > chunkCap {
			n = chunkCap
		}
		byteLen := uint32(n * 8)
		inBuf, ok := inst.mem.Read(inPtr, byteLen)
		if !ok {
			return ErrOutOfBoundsMemory
		}
		packI64ToLE(inBuf, in[off:off+n])

		written, err := inst.CallI32_3(ctx, h.EvalI64, int32(inPtr), int32(n), int32(outPtr))
		if err != nil {
			return err
		}
		if int(written) != n {
			return ErrGuestBatchFailure
		}

		outBuf, ok := inst.mem.Read(outPtr, byteLen)
		if !ok {
			return ErrOutOfBoundsMemory
		}
		unpackLEToI64(dst[off:off+n], outBuf)
		off += n
	}
	return nil
}

// EvalF64Batch evaluates vibedb_eval_f64_batch over contiguous float64 slices
// with 0 B/op, 0 allocs/op.
func (r *BatchRunner) EvalF64Batch(ctx context.Context, in []float64, dst []float64) error {
	if !r.handles.EvalF64.valid {
		return ErrExportNotFound
	}
	if len(dst) < len(in) {
		return ErrOutputBufferTooSmall
	}
	if len(in) == 0 {
		return nil
	}
	inst, err := r.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	err = inst.evalF64Batch(ctx, r.handles, in, dst)
	r.pool.Release(inst)
	return err
}

func (inst *Instance) evalF64Batch(ctx context.Context, h BatchHandles, in []float64, dst []float64) error {
	if err := inst.ensureBatchScratch(ctx, h); err != nil {
		return err
	}
	start := alignUp(inst.scratchPtr, 16)
	end := inst.scratchPtr + inst.scratchCap
	if end <= start || end-start < 32 {
		return ErrScratchUnavailable
	}
	chunkCap := int(((end - start) / 2) / 8)
	if chunkCap >= 2 {
		chunkCap &^= 1
	}
	inPtr := start
	outPtr := alignUp(inPtr+uint32(chunkCap*8), 16)

	for off := 0; off < len(in); {
		n := len(in) - off
		if n > chunkCap {
			n = chunkCap
		}
		byteLen := uint32(n * 8)
		inBuf, ok := inst.mem.Read(inPtr, byteLen)
		if !ok {
			return ErrOutOfBoundsMemory
		}
		packF64ToLE(inBuf, in[off:off+n])

		written, err := inst.CallI32_3(ctx, h.EvalF64, int32(inPtr), int32(n), int32(outPtr))
		if err != nil {
			return err
		}
		if int(written) != n {
			return ErrGuestBatchFailure
		}

		outBuf, ok := inst.mem.Read(outPtr, byteLen)
		if !ok {
			return ErrOutOfBoundsMemory
		}
		unpackLEToF64(dst[off:off+n], outBuf)
		off += n
	}
	return nil
}

// EvalF32Batch evaluates vibedb_eval_f32_batch over contiguous float32 slices
// (16-byte aligned for optimal f32x4 WASM SIMD) with 0 B/op, 0 allocs/op.
func (r *BatchRunner) EvalF32Batch(ctx context.Context, in []float32, dst []float32) error {
	if !r.handles.EvalF32.valid {
		return ErrExportNotFound
	}
	if len(dst) < len(in) {
		return ErrOutputBufferTooSmall
	}
	if len(in) == 0 {
		return nil
	}
	inst, err := r.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	err = inst.evalF32Batch(ctx, r.handles, in, dst)
	r.pool.Release(inst)
	return err
}

func (inst *Instance) evalF32Batch(ctx context.Context, h BatchHandles, in []float32, dst []float32) error {
	if err := inst.ensureBatchScratch(ctx, h); err != nil {
		return err
	}
	start := alignUp(inst.scratchPtr, 16)
	end := inst.scratchPtr + inst.scratchCap
	if end <= start || end-start < 32 {
		return ErrScratchUnavailable
	}
	chunkCap := int(((end - start) / 2) / 4)
	if chunkCap >= 4 {
		chunkCap &^= 3
	}
	inPtr := start
	outPtr := alignUp(inPtr+uint32(chunkCap*4), 16)

	for off := 0; off < len(in); {
		n := len(in) - off
		if n > chunkCap {
			n = chunkCap
		}
		byteLen := uint32(n * 4)
		inBuf, ok := inst.mem.Read(inPtr, byteLen)
		if !ok {
			return ErrOutOfBoundsMemory
		}
		packF32ToLE(inBuf, in[off:off+n])

		written, err := inst.CallI32_3(ctx, h.EvalF32, int32(inPtr), int32(n), int32(outPtr))
		if err != nil {
			return err
		}
		if int(written) != n {
			return ErrGuestBatchFailure
		}

		outBuf, ok := inst.mem.Read(outPtr, byteLen)
		if !ok {
			return ErrOutOfBoundsMemory
		}
		unpackLEToF32(dst[off:off+n], outBuf)
		off += n
	}
	return nil
}

// EvalI64BinaryBatch evaluates vibedb_eval_i64_binary_batch over two equal-length
// int64 columns into dst with 0 B/op, 0 allocs/op.
func (r *BatchRunner) EvalI64BinaryBatch(ctx context.Context, a, b, dst []int64) error {
	if !r.handles.EvalI64Binary.valid {
		return ErrExportNotFound
	}
	if len(a) != len(b) {
		return ErrInvalidBatchLayout
	}
	if len(dst) < len(a) {
		return ErrOutputBufferTooSmall
	}
	if len(a) == 0 {
		return nil
	}
	inst, err := r.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	err = inst.evalI64BinaryBatch(ctx, r.handles, a, b, dst)
	r.pool.Release(inst)
	return err
}

func (inst *Instance) evalI64BinaryBatch(ctx context.Context, h BatchHandles, a, b, dst []int64) error {
	if err := inst.ensureBatchScratch(ctx, h); err != nil {
		return err
	}
	start := alignUp(inst.scratchPtr, 16)
	end := inst.scratchPtr + inst.scratchCap
	if end <= start || end-start < 48 {
		return ErrScratchUnavailable
	}
	chunkCap := int(((end - start) / 3) / 8)
	if chunkCap >= 2 {
		chunkCap &^= 1
	}
	aPtr := start
	bPtr := alignUp(aPtr+uint32(chunkCap*8), 16)
	outPtr := alignUp(bPtr+uint32(chunkCap*8), 16)

	for off := 0; off < len(a); {
		n := len(a) - off
		if n > chunkCap {
			n = chunkCap
		}
		byteLen := uint32(n * 8)
		aBuf, ok := inst.mem.Read(aPtr, byteLen)
		if !ok {
			return ErrOutOfBoundsMemory
		}
		bBuf, ok := inst.mem.Read(bPtr, byteLen)
		if !ok {
			return ErrOutOfBoundsMemory
		}
		packI64ToLE(aBuf, a[off:off+n])
		packI64ToLE(bBuf, b[off:off+n])

		written, err := inst.CallI32_4(ctx, h.EvalI64Binary, int32(aPtr), int32(bPtr), int32(n), int32(outPtr))
		if err != nil {
			return err
		}
		if int(written) != n {
			return ErrGuestBatchFailure
		}

		outBuf, ok := inst.mem.Read(outPtr, byteLen)
		if !ok {
			return ErrOutOfBoundsMemory
		}
		unpackLEToI64(dst[off:off+n], outBuf)
		off += n
	}
	return nil
}

// EvalF32Dot evaluates vibedb_eval_f32_dot(aPtr, bPtr, count) -> f32 directly
// over 16-byte-aligned scratch buffers with 0 B/op, 0 allocs/op.
func (r *BatchRunner) EvalF32Dot(ctx context.Context, a, b []float32) (float32, error) {
	return r.evalF32PairReduction(ctx, r.handles.EvalF32Dot, a, b)
}

// EvalF32Cosine evaluates vibedb_eval_f32_cosine(aPtr, bPtr, count) -> f32
// with 0 B/op, 0 allocs/op.
func (r *BatchRunner) EvalF32Cosine(ctx context.Context, a, b []float32) (float32, error) {
	return r.evalF32PairReduction(ctx, r.handles.EvalF32Cosine, a, b)
}

// EvalF32L2 evaluates vibedb_eval_f32_l2(aPtr, bPtr, count) -> f32
// with 0 B/op, 0 allocs/op.
func (r *BatchRunner) EvalF32L2(ctx context.Context, a, b []float32) (float32, error) {
	return r.evalF32PairReduction(ctx, r.handles.EvalF32L2, a, b)
}

func (r *BatchRunner) evalF32PairReduction(ctx context.Context, fn FuncHandle, a, b []float32) (float32, error) {
	if !fn.valid {
		return 0, ErrExportNotFound
	}
	if len(a) != len(b) {
		return 0, ErrInvalidBatchLayout
	}
	if len(a) == 0 {
		return 0, nil
	}
	inst, err := r.pool.Acquire(ctx)
	if err != nil {
		return 0, err
	}
	res, err := inst.evalF32PairReduction(ctx, r.handles, fn, a, b)
	r.pool.Release(inst)
	return res, err
}

func (inst *Instance) evalF32PairReduction(ctx context.Context, h BatchHandles, fn FuncHandle, a, b []float32) (float32, error) {
	if err := inst.ensureBatchScratch(ctx, h); err != nil {
		return 0, err
	}
	n := len(a)
	byteLen := uint64(n) * 4
	aPtr := alignUp(inst.scratchPtr, 16)
	bPtr := alignUp(aPtr+uint32(byteLen), 16)
	scratchEnd := uint64(inst.scratchPtr) + uint64(inst.scratchCap)
	if uint64(bPtr)+byteLen > scratchEnd {
		return 0, ErrOutputBufferTooSmall
	}
	aBuf, ok := inst.mem.Read(aPtr, uint32(byteLen))
	if !ok {
		return 0, ErrOutOfBoundsMemory
	}
	bBuf, ok := inst.mem.Read(bPtr, uint32(byteLen))
	if !ok {
		return 0, ErrOutOfBoundsMemory
	}
	packF32ToLE(aBuf, a)
	packF32ToLE(bBuf, b)
	return inst.CallF32_3(ctx, fn, int32(aPtr), int32(bPtr), int32(n))
}

// EvalBytesBatch evaluates vibedb_eval_bytes_batch over an Arrow-style packed
// byte column (inData + monotonic uint32 inOffsets of length count+1) and
// writes results into caller-owned dstData and dstOffsets with 0 B/op, 0 allocs/op.
func (r *BatchRunner) EvalBytesBatch(ctx context.Context, inData []byte, inOffsets []uint32, dstData []byte, dstOffsets []uint32) ([]byte, []uint32, error) {
	if !r.handles.EvalBytes.valid {
		return nil, nil, ErrExportNotFound
	}
	if len(inOffsets) == 0 {
		return nil, nil, ErrInvalidBatchLayout
	}
	count := len(inOffsets) - 1
	if len(dstOffsets) < count+1 {
		return nil, nil, ErrOutputBufferTooSmall
	}
	if count == 0 {
		dstOffsets[0] = 0
		return dstData[:0], dstOffsets[:1], nil
	}
	baseOff := inOffsets[0]
	prev := baseOff
	for i := 1; i <= count; i++ {
		cur := inOffsets[i]
		if cur < prev || uint64(cur) > uint64(len(inData)) {
			return nil, nil, ErrInvalidBatchLayout
		}
		prev = cur
	}

	inst, err := r.pool.Acquire(ctx)
	if err != nil {
		return nil, nil, err
	}
	outData, outOffs, err := inst.evalBytesBatch(ctx, r.handles, inData, inOffsets, baseOff, dstData, dstOffsets)
	r.pool.Release(inst)
	return outData, outOffs, err
}

func (inst *Instance) evalBytesBatch(ctx context.Context, h BatchHandles, inData []byte, inOffsets []uint32, baseOff uint32, dstData []byte, dstOffsets []uint32) ([]byte, []uint32, error) {
	if err := inst.ensureBatchScratch(ctx, h); err != nil {
		return nil, nil, err
	}
	count := len(inOffsets) - 1
	endOff := inOffsets[count]
	payloadLen := uint64(endOff - baseOff)
	offsetsBytes := uint64(count+1) * 4

	scratchEnd := uint64(inst.scratchPtr) + uint64(inst.scratchCap)
	inDataPtr := uint64(alignUp(inst.scratchPtr, 4))
	inOffsetsPtr := uint64(alignUp(uint32(inDataPtr+payloadLen), 4))
	outOffsetsPtr := inOffsetsPtr + offsetsBytes
	outDataPtr := outOffsetsPtr + offsetsBytes
	if outDataPtr > scratchEnd {
		return nil, nil, ErrOutputBufferTooSmall
	}
	outCap := scratchEnd - outDataPtr

	if payloadLen > 0 {
		inBuf, ok := inst.mem.Read(uint32(inDataPtr), uint32(payloadLen))
		if !ok {
			return nil, nil, ErrOutOfBoundsMemory
		}
		copy(inBuf, inData[baseOff:endOff])
	}
	inOffBuf, ok := inst.mem.Read(uint32(inOffsetsPtr), uint32(offsetsBytes))
	if !ok {
		return nil, nil, ErrOutOfBoundsMemory
	}
	for i := 0; i <= count; i++ {
		binary.LittleEndian.PutUint32(inOffBuf[i*4:i*4+4], inOffsets[i]-baseOff)
	}

	outLen, err := inst.CallI32_6(
		ctx,
		h.EvalBytes,
		int32(inDataPtr),
		int32(inOffsetsPtr),
		int32(count),
		int32(outDataPtr),
		int32(outOffsetsPtr),
		int32(outCap),
	)
	if err != nil {
		return nil, nil, err
	}
	if outLen == GuestErrOutputTooSmall {
		return nil, nil, ErrOutputBufferTooSmall
	}
	if outLen < 0 {
		return nil, nil, ErrGuestBatchFailure
	}
	if uint64(outLen) > outCap {
		return nil, nil, ErrOutOfBoundsMemory
	}
	if len(dstData) < int(outLen) {
		return nil, nil, ErrOutputBufferTooSmall
	}

	outOffBuf, ok := inst.mem.Read(uint32(outOffsetsPtr), uint32(offsetsBytes))
	if !ok {
		return nil, nil, ErrOutOfBoundsMemory
	}
	prev := uint32(0)
	for i := 0; i <= count; i++ {
		v := binary.LittleEndian.Uint32(outOffBuf[i*4 : i*4+4])
		if i == 0 && v != 0 {
			return nil, nil, ErrGuestBatchFailure
		}
		if v < prev || v > uint32(outLen) {
			return nil, nil, ErrGuestBatchFailure
		}
		dstOffsets[i] = v
		prev = v
	}
	if outLen > 0 {
		outBuf, ok := inst.mem.Read(uint32(outDataPtr), uint32(outLen))
		if !ok {
			return nil, nil, ErrOutOfBoundsMemory
		}
		copy(dstData[:outLen], outBuf)
	}
	return dstData[:outLen], dstOffsets[:count+1], nil
}
