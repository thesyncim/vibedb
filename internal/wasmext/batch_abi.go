package wasmext

import (
	"encoding/binary"
	"fmt"
	"math"
)

// Canonical VibeDB Columnar Batch ABI export names and guest error codes.
const (
	ExportScratchPtr         = "vibedb_scratch_ptr"
	ExportScratchCap         = "vibedb_scratch_cap"
	ExportSetScratchBase     = "vibedb_set_scratch_base"
	ExportEvalI64Batch       = "vibedb_eval_i64_batch"
	ExportEvalF64Batch       = "vibedb_eval_f64_batch"
	ExportEvalI64BinaryBatch = "vibedb_eval_i64_binary_batch"
	ExportEvalBytesBatch     = "vibedb_eval_bytes_batch"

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
	EvalI64Binary  FuncHandle
	EvalBytes      FuncHandle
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
	if fn, ok := m.funcExports[ExportSetScratchBase]; ok {
		if fn.numParams != 1 || fn.numResult != 0 {
			return BatchHandles{}, fmt.Errorf("%w: %s must have signature (i32) -> ()", ErrSignatureMismatch, ExportSetScratchBase)
		}
		h.SetScratchBase = fn
	}
	if fn, ok := m.funcExports[ExportEvalI64Batch]; ok {
		if fn.numParams != 3 || fn.numResult != 1 {
			return BatchHandles{}, fmt.Errorf("%w: %s must have signature (i32, i32, i32) -> i32", ErrSignatureMismatch, ExportEvalI64Batch)
		}
		h.EvalI64 = fn
	}
	if fn, ok := m.funcExports[ExportEvalF64Batch]; ok {
		if fn.numParams != 3 || fn.numResult != 1 {
			return BatchHandles{}, fmt.Errorf("%w: %s must have signature (i32, i32, i32) -> i32", ErrSignatureMismatch, ExportEvalF64Batch)
		}
		h.EvalF64 = fn
	}
	if fn, ok := m.funcExports[ExportEvalI64BinaryBatch]; ok {
		if fn.numParams != 4 || fn.numResult != 1 {
			return BatchHandles{}, fmt.Errorf("%w: %s must have signature (i32, i32, i32, i32) -> i32", ErrSignatureMismatch, ExportEvalI64BinaryBatch)
		}
		h.EvalI64Binary = fn
	}
	if fn, ok := m.funcExports[ExportEvalBytesBatch]; ok {
		if fn.numParams != 6 || fn.numResult != 1 {
			return BatchHandles{}, fmt.Errorf("%w: %s must have signature (i32, i32, i32, i32, i32, i32) -> i32", ErrSignatureMismatch, ExportEvalBytesBatch)
		}
		h.EvalBytes = fn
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

// BatchRunner executes columnar batch kernels across a pooled set of isolated
// WebAssembly Instances with 0 B/op, 0 allocs/op on warm calls.
type BatchRunner struct {
	mod     *Module
	pool    *InstancePool
	handles BatchHandles
}

// NewBatchRunner creates a zero-alloc concurrent columnar BatchRunner backed
// by a bounded InstancePool.
func NewBatchRunner(mod *Module, poolCfg PoolConfig) (*BatchRunner, error) {
	handles, err := mod.ResolveBatchHandles()
	if err != nil {
		return nil, err
	}
	if poolCfg.MaxInstances <= 0 {
		poolCfg.MaxInstances = DefaultMaxInstances
	}
	if poolCfg.Prewarm == 0 {
		// Prewarm at least 1 instance by default so even the first batch call
		// executes with 0 allocs/op out of the box.
		poolCfg.Prewarm = 1
	}
	pool, err := NewInstancePool(mod, poolCfg)
	if err != nil {
		return nil, err
	}
	r := &BatchRunner{
		mod:     mod,
		pool:    pool,
		handles: handles,
	}
	// Eagerly initialize scratch metadata on all prewarmed instances.
	if poolCfg.Prewarm > 0 {
		warm := make([]*Instance, 0, poolCfg.Prewarm)
		for i := 0; i < poolCfg.Prewarm; i++ {
			inst, err := pool.Acquire()
			if err != nil {
				for _, w := range warm {
					pool.Release(w)
				}
				pool.Close()
				return nil, err
			}
			if err := inst.ensureBatchScratch(handles); err != nil {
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

// Pool returns the underlying InstancePool for telemetry or direct scalar calls.
func (r *BatchRunner) Pool() *InstancePool { return r.pool }

// Handles returns the pre-resolved BatchHandles for this runner.
func (r *BatchRunner) Handles() BatchHandles { return r.handles }

func (inst *Instance) ensureBatchScratch(h BatchHandles) error {
	if inst.batchInit {
		return nil
	}
	ptr, err := inst.CallRetI32(h.ScratchPtr)
	if err != nil {
		return err
	}
	capBytes, err := inst.CallRetI32(h.ScratchCap)
	if err != nil {
		return err
	}
	if ptr < 0 || capBytes <= 0 {
		return ErrScratchUnavailable
	}
	if uint64(uint32(ptr))+uint64(uint32(capBytes)) > uint64(len(inst.mem)) {
		return ErrScratchUnavailable
	}
	if h.SetScratchBase.valid {
		if err := inst.CallI32Void(h.SetScratchBase, ptr); err != nil {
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
// with 0 B/op, 0 allocs/op. Inputs larger than the guest scratch buffer are
// automatically chunked across multiple zero-alloc calls.
func (r *BatchRunner) EvalI64Batch(in []int64, dst []int64) error {
	if !r.handles.EvalI64.valid {
		return ErrExportNotFound
	}
	if len(dst) < len(in) {
		return ErrOutputBufferTooSmall
	}
	if len(in) == 0 {
		return nil
	}
	inst, err := r.pool.Acquire()
	if err != nil {
		return err
	}
	err = inst.evalI64Batch(r.handles, in, dst)
	r.pool.Release(inst)
	return err
}

func (inst *Instance) evalI64Batch(h BatchHandles, in []int64, dst []int64) error {
	if err := inst.ensureBatchScratch(h); err != nil {
		return err
	}
	start := alignUp(inst.scratchPtr, 8)
	end := inst.scratchPtr + inst.scratchCap
	if end <= start || end-start < 16 {
		return ErrScratchUnavailable
	}
	usable := end - start
	chunkCap := int((usable / 2) / 8)
	if chunkCap <= 0 {
		return ErrScratchUnavailable
	}

	inPtr := start
	outPtr := alignUp(inPtr+uint32(chunkCap*8), 8)
	if uint64(outPtr)+uint64(chunkCap*8) > uint64(len(inst.mem)) {
		return ErrScratchUnavailable
	}

	for off := 0; off < len(in); {
		n := len(in) - off
		if n > chunkCap {
			n = chunkCap
		}
		mem := inst.mem
		inBuf := mem[inPtr : inPtr+uint32(n*8)]
		src := in[off : off+n]
		for i, v := range src {
			binary.LittleEndian.PutUint64(inBuf[i*8:i*8+8], uint64(v))
		}

		written, err := inst.CallI32_3(h.EvalI64, int32(inPtr), int32(n), int32(outPtr))
		if err != nil {
			return err
		}
		if int(written) != n {
			return ErrGuestBatchFailure
		}

		mem = inst.mem
		if uint64(outPtr)+uint64(n*8) > uint64(len(mem)) {
			return ErrOutOfBoundsMemory
		}
		outBuf := mem[outPtr : outPtr+uint32(n*8)]
		outDst := dst[off : off+n]
		for i := range outDst {
			outDst[i] = int64(binary.LittleEndian.Uint64(outBuf[i*8 : i*8+8]))
		}
		off += n
	}
	return nil
}

// EvalF64Batch evaluates vibedb_eval_f64_batch over contiguous float64 slices
// with 0 B/op, 0 allocs/op.
func (r *BatchRunner) EvalF64Batch(in []float64, dst []float64) error {
	if !r.handles.EvalF64.valid {
		return ErrExportNotFound
	}
	if len(dst) < len(in) {
		return ErrOutputBufferTooSmall
	}
	if len(in) == 0 {
		return nil
	}
	inst, err := r.pool.Acquire()
	if err != nil {
		return err
	}
	err = inst.evalF64Batch(r.handles, in, dst)
	r.pool.Release(inst)
	return err
}

func (inst *Instance) evalF64Batch(h BatchHandles, in []float64, dst []float64) error {
	if err := inst.ensureBatchScratch(h); err != nil {
		return err
	}
	start := alignUp(inst.scratchPtr, 8)
	end := inst.scratchPtr + inst.scratchCap
	if end <= start || end-start < 16 {
		return ErrScratchUnavailable
	}
	usable := end - start
	chunkCap := int((usable / 2) / 8)
	if chunkCap <= 0 {
		return ErrScratchUnavailable
	}

	inPtr := start
	outPtr := alignUp(inPtr+uint32(chunkCap*8), 8)
	if uint64(outPtr)+uint64(chunkCap*8) > uint64(len(inst.mem)) {
		return ErrScratchUnavailable
	}

	for off := 0; off < len(in); {
		n := len(in) - off
		if n > chunkCap {
			n = chunkCap
		}
		mem := inst.mem
		inBuf := mem[inPtr : inPtr+uint32(n*8)]
		src := in[off : off+n]
		for i, v := range src {
			binary.LittleEndian.PutUint64(inBuf[i*8:i*8+8], math.Float64bits(v))
		}

		written, err := inst.CallI32_3(h.EvalF64, int32(inPtr), int32(n), int32(outPtr))
		if err != nil {
			return err
		}
		if int(written) != n {
			return ErrGuestBatchFailure
		}

		mem = inst.mem
		if uint64(outPtr)+uint64(n*8) > uint64(len(mem)) {
			return ErrOutOfBoundsMemory
		}
		outBuf := mem[outPtr : outPtr+uint32(n*8)]
		outDst := dst[off : off+n]
		for i := range outDst {
			outDst[i] = math.Float64frombits(binary.LittleEndian.Uint64(outBuf[i*8 : i*8+8]))
		}
		off += n
	}
	return nil
}

// EvalI64BinaryBatch evaluates vibedb_eval_i64_binary_batch over two equal-length
// int64 input columns into dst with 0 B/op, 0 allocs/op.
func (r *BatchRunner) EvalI64BinaryBatch(a, b, dst []int64) error {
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
	inst, err := r.pool.Acquire()
	if err != nil {
		return err
	}
	err = inst.evalI64BinaryBatch(r.handles, a, b, dst)
	r.pool.Release(inst)
	return err
}

func (inst *Instance) evalI64BinaryBatch(h BatchHandles, a, b, dst []int64) error {
	if err := inst.ensureBatchScratch(h); err != nil {
		return err
	}
	start := alignUp(inst.scratchPtr, 8)
	end := inst.scratchPtr + inst.scratchCap
	if end <= start || end-start < 24 {
		return ErrScratchUnavailable
	}
	usable := end - start
	chunkCap := int((usable / 3) / 8)
	if chunkCap <= 0 {
		return ErrScratchUnavailable
	}

	aPtr := start
	bPtr := alignUp(aPtr+uint32(chunkCap*8), 8)
	outPtr := alignUp(bPtr+uint32(chunkCap*8), 8)
	if uint64(outPtr)+uint64(chunkCap*8) > uint64(len(inst.mem)) {
		return ErrScratchUnavailable
	}

	for off := 0; off < len(a); {
		n := len(a) - off
		if n > chunkCap {
			n = chunkCap
		}
		mem := inst.mem
		aBuf := mem[aPtr : aPtr+uint32(n*8)]
		bBuf := mem[bPtr : bPtr+uint32(n*8)]
		srcA := a[off : off+n]
		srcB := b[off : off+n]
		for i := 0; i < n; i++ {
			binary.LittleEndian.PutUint64(aBuf[i*8:i*8+8], uint64(srcA[i]))
			binary.LittleEndian.PutUint64(bBuf[i*8:i*8+8], uint64(srcB[i]))
		}

		written, err := inst.CallI32_4(h.EvalI64Binary, int32(aPtr), int32(bPtr), int32(n), int32(outPtr))
		if err != nil {
			return err
		}
		if int(written) != n {
			return ErrGuestBatchFailure
		}

		mem = inst.mem
		if uint64(outPtr)+uint64(n*8) > uint64(len(mem)) {
			return ErrOutOfBoundsMemory
		}
		outBuf := mem[outPtr : outPtr+uint32(n*8)]
		outDst := dst[off : off+n]
		for i := range outDst {
			outDst[i] = int64(binary.LittleEndian.Uint64(outBuf[i*8 : i*8+8]))
		}
		off += n
	}
	return nil
}

// EvalBytesBatch evaluates vibedb_eval_bytes_batch over an Arrow-style packed
// byte column (inData + monotonic uint32 inOffsets of length count+1) and
// writes the packed result directly into caller-owned dstData and dstOffsets
// with 0 B/op, 0 allocs/op.
func (r *BatchRunner) EvalBytesBatch(inData []byte, inOffsets []uint32, dstData []byte, dstOffsets []uint32) ([]byte, []uint32, error) {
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
	// Validate monotonic input offsets.
	baseOff := inOffsets[0]
	prev := baseOff
	for i := 1; i <= count; i++ {
		cur := inOffsets[i]
		if cur < prev || uint64(cur) > uint64(len(inData)) {
			return nil, nil, ErrInvalidBatchLayout
		}
		prev = cur
	}

	inst, err := r.pool.Acquire()
	if err != nil {
		return nil, nil, err
	}
	outData, outOffs, err := inst.evalBytesBatch(r.handles, inData, inOffsets, baseOff, dstData, dstOffsets)
	r.pool.Release(inst)
	return outData, outOffs, err
}

func (inst *Instance) evalBytesBatch(h BatchHandles, inData []byte, inOffsets []uint32, baseOff uint32, dstData []byte, dstOffsets []uint32) ([]byte, []uint32, error) {
	if err := inst.ensureBatchScratch(h); err != nil {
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

	if outDataPtr > scratchEnd || scratchEnd > uint64(len(inst.mem)) {
		return nil, nil, ErrOutputBufferTooSmall
	}
	outCap := scratchEnd - outDataPtr

	mem := inst.mem
	copy(mem[inDataPtr:inDataPtr+payloadLen], inData[baseOff:endOff])

	inOffBuf := mem[inOffsetsPtr : inOffsetsPtr+offsetsBytes]
	for i := 0; i <= count; i++ {
		binary.LittleEndian.PutUint32(inOffBuf[i*4:i*4+4], inOffsets[i]-baseOff)
	}

	outLen, err := inst.CallI32_6(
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

	mem = inst.mem
	if outDataPtr+uint64(outLen) > uint64(len(mem)) || outOffsetsPtr+offsetsBytes > uint64(len(mem)) {
		return nil, nil, ErrOutOfBoundsMemory
	}

	outOffBuf := mem[outOffsetsPtr : outOffsetsPtr+offsetsBytes]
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
	copy(dstData[:outLen], mem[outDataPtr:outDataPtr+uint64(outLen)])
	return dstData[:outLen], dstOffsets[:count+1], nil
}
