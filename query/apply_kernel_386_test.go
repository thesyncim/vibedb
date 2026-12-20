//go:build 386

package query

import (
	"errors"
	"math"
	"testing"
	"unsafe"
)

func TestApplyKernel386SizingRejectsIntOverflow(t *testing.T) {
	if _, err := applyMemoCapacity(math.MaxInt); !errors.Is(err, ErrApplySize) {
		t.Fatalf("memo capacity error = %v, want apply size error", err)
	}
	// A 32-bit int never wraps the int64 byte count: MaxInt slots and
	// entries size exactly, far below saturation.
	want := int64(math.MaxInt)*int64(unsafe.Sizeof(uint32(0))) +
		int64(math.MaxInt)*int64(unsafe.Sizeof(applyMemoEntry{}))
	if got := applyMemoIndexBytes(math.MaxInt, math.MaxInt); got != want {
		t.Fatalf("memo bytes = %d, want %d", got, want)
	}

	source := &applyShapeSource{rows: 1, columns: math.MaxInt}
	program := &applyTestProgram{}
	var kernel ApplyKernel
	if _, err := kernel.Run(source, program, ApplyOptions{
		Kind: ApplyCross, RightColumns: 1,
	}); !errors.Is(err, ErrApplySize) {
		t.Fatalf("overflow source error = %v, want apply size error", err)
	}
}
