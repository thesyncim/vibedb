package storeio

import (
	"math"
	"testing"
)

func TestUnifiedCanonicalZigzagAndIntParity(t *testing.T) {
	var vb [16]byte
	for _, val := range []int64{0, 1, -1, 63, -64, 64, -65, 12345, -12345, math.MaxInt32, math.MinInt32, math.MaxInt64, math.MinInt64} {
		enc := AppendZigzagVarint(vb[:0], val)
		got, n := DecodeZigzagVarint(enc)
		if got != val || n != len(enc) {
			t.Fatalf("zigzag(%d): got (%d, %d), want (%d, %d)", val, got, n, val, len(enc))
		}
	}
	// Truncated and oversized fail closed.
	if _, n := DecodeZigzagVarint(nil); n != 0 {
		t.Fatalf("empty decode n=%d, want 0", n)
	}
	if _, n := DecodeZigzagVarint([]byte{0x80}); n != 0 {
		t.Fatalf("truncated 1B decode n=%d, want 0", n)
	}
	if _, n := DecodeZigzagVarint([]byte{0x80, 0x80}); n != 0 {
		t.Fatalf("truncated 2B decode n=%d, want 0", n)
	}
	if _, n := DecodeZigzagVarint([]byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02}); n != 0 {
		t.Fatalf("overflow 10B decode n=%d, want 0", n)
	}

	z3 := AppendZigzagVarint(nil, 12345)
	num := []byte("12345678901234567")
	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"decode_zigzag_3b", func() { _, _ = DecodeZigzagVarint(z3) }},
		{"canonical_int_value", func() { _, _ = CanonicalIntValue(num) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if a := testing.AllocsPerRun(500, tc.fn); a != 0 {
				t.Fatalf("%s allocs = %.2f, want 0", tc.name, a)
			}
		})
	}
}

func BenchmarkUnifiedCanonicalSOTA(b *testing.B) {
	z1 := AppendZigzagVarint(nil, 42)
	z3 := AppendZigzagVarint(nil, 54321)
	num := []byte("12345678901234567")

	b.Run("decode_zigzag_1b", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = DecodeZigzagVarint(z1)
		}
	})
	b.Run("decode_zigzag_3b", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = DecodeZigzagVarint(z3)
		}
	})
	b.Run("canonical_int_value", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = CanonicalIntValue(num)
		}
	})
}
