//go:build !nowasm

package wasmext

import (
	"context"
	"errors"
	"math"
	"testing"
)

func TestBatchABIAlignUp64AndScratchOverflowGuards(t *testing.T) {
	if got := alignUp64(math.MaxUint32-3, 16); got <= math.MaxUint32 {
		t.Fatalf("alignUp64 wrapped: got %#x", got)
	}
	// High scratchPtr near uint32 max must fail cleanly without wrapping offsets.
	inst := &Instance{
		batchInit:  true,
		scratchPtr: math.MaxUint32 - 3,
		scratchCap: 16,
	}
	var out [4]int64
	if err := inst.evalUnaryBatch(context.Background(), BatchHandles{}, FuncHandle{}, []int64{1, 2, 3, 4}, out[:], 8, 1, packI64ToLE, unpackLEToI64); !errors.Is(err, ErrScratchUnavailable) {
		t.Fatalf("evalUnaryBatch err = %v, want ErrScratchUnavailable", err)
	}
	if err := inst.evalI64BinaryBatch(context.Background(), BatchHandles{}, []int64{1}, []int64{2}, out[:1]); !errors.Is(err, ErrScratchUnavailable) {
		t.Fatalf("evalI64BinaryBatch err = %v, want ErrScratchUnavailable", err)
	}
	if _, err := inst.evalF32PairReduction(context.Background(), BatchHandles{}, FuncHandle{}, []float32{1}, []float32{2}); !errors.Is(err, ErrOutputBufferTooSmall) {
		t.Fatalf("evalF32PairReduction err = %v, want ErrOutputBufferTooSmall", err)
	}
	if _, _, err := inst.evalBytesBatch(context.Background(), BatchHandles{}, []byte("abc"), []uint32{0, 3}, 0, make([]byte, 4), make([]uint32, 2)); !errors.Is(err, ErrOutputBufferTooSmall) {
		t.Fatalf("evalBytesBatch err = %v, want ErrOutputBufferTooSmall", err)
	}
}
