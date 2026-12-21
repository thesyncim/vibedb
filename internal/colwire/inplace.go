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

// textViewsSpelling reports whether text is the view of raw between its
// quotes (raw == `"` + text + `"` sharing memory), the shape a JSON parser
// gives an escape-free string. Such a raw holds no escapes and, being valid
// JSON, no bytes that need one, so it is exactly the canonical spelling of
// text. The test reads two bytes of raw and never the text itself.
func textViewsSpelling(text string, raw []byte) bool {
	n := len(raw)
	return n == len(text)+2 && n >= 2 && raw[0] == '"' && raw[n-1] == '"' &&
		(n == 2 || unsafe.StringData(text) == &raw[1])
}

// stringBytes views s as a byte slice that must not be modified.
func stringBytes(s string) []byte { return unsafe.Slice(unsafe.StringData(s), len(s)) }
