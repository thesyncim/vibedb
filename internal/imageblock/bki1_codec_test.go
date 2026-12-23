package imageblock

import (
	"bytes"
	"runtime"
	"testing"
)

func TestBKI1CodecRoundTripFailClosedAndZeroAllocs(t *testing.T) {
	raw := bytes.Repeat([]byte(`{"id":1042,"country":"US","currency":"USD","status":"ok","note":"standard order payload"}`+"\n"), 1500)
	c := BorrowBKI1Codec()
	defer c.Release()

	packed := make([]byte, 0, len(raw)+4096)
	var err error
	var encStats, decStats interface{ Ratio() float64 }
	packed, encStats, err = c.EncodeAllInto(packed[:0], raw)
	if err != nil {
		t.Fatal(err)
	}
	if encStats.Ratio() < 5 {
		t.Fatalf("expected strong BKI1 ratio, got %.2fx (%d -> %d)", encStats.Ratio(), len(raw), len(packed))
	}

	out := make([]byte, 0, len(raw))
	out, decStats, err = c.DecodeAllInto(out[:0], packed)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out, raw) {
		t.Fatal("round-trip mismatch")
	}
	_ = decStats

	// Corrupt byte must fail closed.
	bad := append([]byte(nil), packed...)
	bad[len(bad)/2] ^= 0xff
	if _, _, err := c.DecodeAllInto(out[:0], bad); err == nil {
		t.Fatal("expected corrupt BKI1 stream to fail closed")
	}
	// Truncated stream must fail closed.
	if _, _, err := c.DecodeAllInto(out[:0], packed[:len(packed)-1]); err == nil {
		t.Fatal("expected truncated BKI1 stream to fail closed")
	}

	// Warm zero-alloc gate.
	if a := testing.AllocsPerRun(50, func() {
		var e error
		packed, _, e = c.EncodeAllInto(packed[:0], raw)
		if e != nil {
			t.Fatal(e)
		}
		out, _, e = c.DecodeAllInto(out[:0], packed)
		if e != nil {
			t.Fatal(e)
		}
	}); a != 0 {
		t.Fatalf("warm BKI1Codec allocs = %.2f, want 0", a)
	}

	// Pool reuse across GC.
	c.Release()
	runtime.GC()
	runtime.GC()
	c2 := BorrowBKI1Codec()
	defer c2.Release()
	if c2 != c {
		t.Fatal("expected pooled BKI1Codec reuse across GC")
	}
}
