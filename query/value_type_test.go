package query

import (
	"math/bits"
	"testing"
	"unsafe"
)

func TestValueTypesAreTheSixCurrentKinds(t *testing.T) {
	for kind, want := range []ValueType{
		TypeAny, TypeNull, TypeBool, TypeNumber, TypeString, TypeJSON,
	} {
		if want != ValueType(kind) {
			t.Fatalf("kind %d = %d", kind, want)
		}
	}
}

func TestExtensibleCellKeepsCompactLayout(t *testing.T) {
	// 56 bytes with 64-bit words, 32 on GOARCH=386.
	want := uintptr(32 + 24*(bits.UintSize/64))
	if got := unsafe.Sizeof(Cell{}); got != want {
		t.Fatalf("Cell size = %d, want %d", got, want)
	}
}
