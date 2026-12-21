package colwire

import "unsafe"

// hostLE reports a little-endian host, where wire vectors can be viewed in
// place.
var hostLE = func() bool {
	x := uint16(1)
	return *(*byte)(unsafe.Pointer(&x)) == 1
}()

// int64View returns b reinterpreted as []int64 when the host is
// little-endian and b's first byte is 8-byte aligned; otherwise nil. len(b)
// must be a multiple of 8. The view aliases b and shares its lifetime.
func int64View(b []byte) []int64 {
	if !hostLE || len(b) < 8 || uintptr(unsafe.Pointer(unsafe.SliceData(b)))&7 != 0 {
		return nil
	}
	return unsafe.Slice((*int64)(unsafe.Pointer(unsafe.SliceData(b))), len(b)/8)
}

// float64View is int64View for float64 vectors.
func float64View(b []byte) []float64 {
	if !hostLE || len(b) < 8 || uintptr(unsafe.Pointer(unsafe.SliceData(b)))&7 != 0 {
		return nil
	}
	return unsafe.Slice((*float64)(unsafe.Pointer(unsafe.SliceData(b))), len(b)/8)
}

// uint32View is int64View for u32 offset vectors (4-byte alignment).
func uint32View(b []byte) []uint32 {
	if !hostLE || len(b) < 4 || uintptr(unsafe.Pointer(unsafe.SliceData(b)))&3 != 0 {
		return nil
	}
	return unsafe.Slice((*uint32)(unsafe.Pointer(unsafe.SliceData(b))), len(b)/4)
}
