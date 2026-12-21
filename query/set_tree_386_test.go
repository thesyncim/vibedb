//go:build 386

package query

import (
	"errors"
	"math"
	"testing"
	"unsafe"
)

func TestSetTree386SizingAndRowOverflow(t *testing.T) {
	// A 32-bit int never wraps the int64 byte count.
	perNode := int64(3*unsafe.Sizeof(int(0)) + unsafe.Sizeof(uint8(0)))
	perSlot := int64(unsafe.Sizeof(setTreeSlot{}) + unsafe.Sizeof(int(0)))
	want := int64(math.MaxInt)*perNode + int64(math.MaxInt)*perSlot
	if got := setTreeControlRetainedBytes(math.MaxInt, math.MaxInt); got != want {
		t.Fatalf("control bytes = %d, want %d", got, want)
	}
	var executor SetTreeExecutor
	executor.totalRows = math.MaxInt64
	if err := executor.admitRows(7, 1); !errors.Is(err, ErrSetTreeSize) {
		t.Fatalf("row overflow error = %v, want set-tree size", err)
	}
	if _, err := reserveSetTreeSlots(nil, -1); !errors.Is(err, ErrSetTreeSize) {
		t.Fatalf("negative slot reservation error = %v, want set-tree size", err)
	}
}
