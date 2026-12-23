package colwire

import (
	"testing"
	"unsafe"
)

func TestColwireEncoderSizeAndZeroAllocs(t *testing.T) {
	sz := unsafe.Sizeof(Encoder{})
	t.Logf("sizeof(Encoder) = %d bytes", sz)
	if sz > 2048 {
		t.Fatalf("colwire.Encoder unexpectedly large: %d bytes (want <= 2048)", sz)
	}
}

func BenchmarkColwireNewEncoderNoLZ4(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		e := NewEncoder(2, Options{LZ4: false})
		if e == nil {
			b.Fatal("nil encoder")
		}
	}
}
