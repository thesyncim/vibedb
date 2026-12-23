package storeio

import (
	"bytes"
	"testing"
	"unsafe"
)

func TestPrimaryExactPackEncoderSizeAndZeroAllocs(t *testing.T) {
	sz := unsafe.Sizeof(PrimaryExactPackEncoder{})
	t.Logf("sizeof(PrimaryExactPackEncoder) = %d bytes", sz)
	if sz > 256 {
		t.Fatalf("PrimaryExactPackEncoder unexpectedly large: %d bytes (want <= 256)", sz)
	}

	var enc PrimaryExactPackEncoder
	if err := enc.Prepare(4, 16384); err != nil {
		t.Fatal(err)
	}
	leaf := bytes.Repeat([]byte("vibedb-exact-pack-"), 400)
	dst := make([]byte, 0, PrimaryExactPackMaxPayloadBytes)

	// Warm LZ4 path once.
	enc.Reset()
	if err := enc.Append(1, leaf); err != nil {
		t.Fatal(err)
	}
	if _, err := enc.Encode(dst[:0], 4096); err != nil {
		t.Fatal(err)
	}

	allocs := testing.AllocsPerRun(500, func() {
		enc.Reset()
		if err := enc.Append(1, leaf); err != nil {
			t.Fatal(err)
		}
		if _, err := enc.Encode(dst[:0], 4096); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("PrimaryExactPackEncoder warm LZ4 allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkPrimaryExactPackNewRaw(b *testing.B) {
	leaf := []byte("small-raw-leaf")
	dst := make([]byte, 0, PrimaryExactPackMaxPayloadBytes)
	b.ReportAllocs()
	for b.Loop() {
		var enc PrimaryExactPackEncoder
		if err := enc.Prepare(1, 64); err != nil {
			b.Fatal(err)
		}
		if err := enc.Append(1, leaf); err != nil {
			b.Fatal(err)
		}
		if _, err := enc.EncodeRaw(dst[:0], 4096); err != nil {
			b.Fatal(err)
		}
	}
}
