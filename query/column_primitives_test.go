package query

import (
	"bytes"
	"cmp"
	"math"
	"testing"
)

func refLoadBE64(b []byte, off int) uint64 {
	var w uint64
	for i := range 8 {
		idx := off + i
		if idx >= 0 && idx < len(b) {
			w |= uint64(b[idx]) << (56 - 8*i)
		}
	}
	return w
}

func TestColumnPrimitivesLoadBE64(t *testing.T) {
	raw := make([]byte, 80)
	for i := range raw {
		raw[i] = byte(0x11 + i*7)
	}
	for _, align := range []int{0, 1, 2, 3, 5, 7} {
		for n := 0; n <= 64; n++ {
			b := raw[align : align+n]
			for off := 0; off <= n+2; off++ {
				got := colLoadBE64(b, off)
				want := refLoadBE64(b, off)
				if got != want {
					t.Fatalf("align=%d len=%d off=%d: got %016x want %016x", align, n, off, got, want)
				}
			}
			if got := colLoadBE64(b, math.MaxInt); got != 0 {
				t.Fatalf("align=%d len=%d off=MaxInt: got %016x want 0", align, n, got)
			}
		}
	}
}

func TestColumnPrimitivesNextPow2(t *testing.T) {
	cases := []struct {
		in, want int
	}{
		{-10, 1},
		{-1, 1},
		{0, 1},
		{1, 1},
		{2, 2},
		{3, 4},
		{4, 4},
		{5, 8},
		{63, 64},
		{64, 64},
		{65, 128},
		{127, 128},
		{128, 128},
		{129, 256},
		{255, 256},
		{256, 256},
		{257, 512},
		{1 << 20, 1 << 20},
		{(1 << 20) + 1, 1 << 21},
		{1 << 30, 1 << 30},
	}
	for _, tc := range cases {
		if got := colNextPow2(tc.in); got != tc.want {
			t.Fatalf("colNextPow2(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestColumnPrimitivesFastBytesHash64(t *testing.T) {
	raw := make([]byte, 140)
	for i := range raw {
		raw[i] = byte(i*13 + 3)
	}
	for n := 0; n <= 128; n++ {
		base := raw[:n]
		hBase := colFastBytesHash64(base)
		if got := colFastBytesHash64(append([]byte(nil), base...)); got != hBase {
			t.Fatalf("len=%d non-deterministic hash: %x != %x", n, got, hBase)
		}
		for _, align := range []int{1, 3, 7} {
			unaligned := raw[align : align+n]
			copy(unaligned, base)
			if got := colFastBytesHash64(unaligned); got != hBase {
				t.Fatalf("len=%d align=%d hash mismatch: %x != %x", n, align, got, hBase)
			}
			// restore raw pattern for subsequent iterations
			for i := range raw {
				raw[i] = byte(i*13 + 3)
			}
		}
		if n > 0 {
			mut := append([]byte(nil), base...)
			for _, pos := range []int{0, n / 2, n - 1} {
				mut[pos] ^= 1
				if colFastBytesHash64(mut) == hBase {
					t.Fatalf("len=%d bit flip at %d collided", n, pos)
				}
				mut[pos] ^= 1
			}
		}
	}
}

func TestColumnPrimitivesCmpBytesFrom(t *testing.T) {
	rawA := make([]byte, 80)
	rawB := make([]byte, 80)
	for i := range rawA {
		rawA[i] = byte('a' + (i % 26))
	}
	for _, align := range []int{0, 1, 3, 7} {
		for la := 0; la <= 64; la++ {
			for _, lb := range []int{0, 1, 7, 8, 9, 15, 16, 23, 24, 32, 64} {
				if la > 16 && la%7 != 0 && la != 24 && la != 32 && la != 63 && la != 64 {
					continue
				}
				a := rawA[align : align+la]
				b := rawB[align : align+lb]
				// Equal prefix up to min(la, lb).
				copy(b, a)
				for _, off := range []int{0, 1, 7, 8, 16, la, lb, max(la, lb) + 2} {
					if off < 0 {
						continue
					}
					got := colCmpBytesFrom(a, b, off)
					want := cmp.Compare(la, lb)
					if off < la && off < lb {
						want = bytes.Compare(a[off:], b[off:])
					}
					if got != want {
						t.Fatalf("eq align=%d la=%d lb=%d off=%d: got %d want %d", align, la, lb, off, got, want)
					}
				}
				// Flip each byte position in min(la, lb) and check off <= pos.
				lim := min(la, lb)
				for _, pos := range []int{0, 1, 6, 7, 8, 15, lim / 2, lim - 1} {
					if pos < 0 || pos >= lim {
						continue
					}
					b[pos]++
					for _, off := range []int{0, pos, max(0, pos-7)} {
						if off > pos {
							continue
						}
						got := colCmpBytesFrom(a, b, off)
						want := bytes.Compare(a[off:], b[off:])
						if got != want {
							t.Fatalf("lt align=%d la=%d lb=%d pos=%d off=%d: got %d want %d", align, la, lb, pos, off, got, want)
						}
					}
					b[pos] -= 2
					for _, off := range []int{0, pos, max(0, pos-7)} {
						if off > pos {
							continue
						}
						got := colCmpBytesFrom(a, b, off)
						want := bytes.Compare(a[off:], b[off:])
						if got != want {
							t.Fatalf("gt align=%d la=%d lb=%d pos=%d off=%d: got %d want %d", align, la, lb, pos, off, got, want)
						}
					}
					b[pos]++
				}
			}
		}
	}
}

func TestColumnPrimitivesCmpBytesAtWord(t *testing.T) {
	rawA := make([]byte, 80)
	rawB := make([]byte, 80)
	for i := range rawA {
		rawA[i] = byte(i*3 + 5)
	}
	for _, align := range []int{0, 1, 5, 7} {
		for _, la := range []int{0, 1, 2, 7, 8, 9, 15, 16, 17, 24, 31, 32, 64} {
			for _, lb := range []int{0, 1, 2, 7, 8, 9, 15, 16, 17, 24, 31, 32, 64} {
				a := rawA[align : align+la]
				b := rawB[align : align+lb]
				copy(b, a)
				for _, off := range []int{0, 8, 16, 24, 32, 64, 66} {
					if colLoadBE64(a, off) == colLoadBE64(b, off) {
						got := colCmpBytesAtWord(a, b, off)
						want := cmp.Compare(la, lb)
						if off < la && off < lb {
							want = bytes.Compare(a[off:], b[off:])
						}
						if got != want {
							t.Fatalf("eq align=%d la=%d lb=%d off=%d: got %d want %d", align, la, lb, off, got, want)
						}
					}
					// Force a mismatch after the matched word at off.
					lim := min(la, lb)
					if lim > off+8 {
						for _, pos := range []int{off + 8, lim - 1} {
							b[pos] ^= 0x01
							got := colCmpBytesAtWord(a, b, off)
							want := bytes.Compare(a[off:], b[off:])
							if got != want {
								t.Fatalf("diff align=%d la=%d lb=%d off=%d pos=%d: got %d want %d", align, la, lb, off, pos, got, want)
							}
							b[pos] ^= 0x01
						}
					}
				}
			}
		}
	}
	// Short tails where the 8-byte words match only if zero-padded, or differ in tail.
	cases := []struct {
		a, b string
		off  int
	}{
		{"", "", 0},
		{"abc", "ab", 0},
		{"abc", "abd", 0},
		{"abc", "abc", 0},
		{"abcdefgh", "abcdefg", 0},
		{"abcdefgh", "abcdefgh\x00", 0},
		{"abcdefgh1", "abcdefgh2", 0},
		{"abcdefgh12345678x", "abcdefgh12345678y", 8},
		{"01234567abc", "01234567abd", 8},
		{"01234567abc", "01234567ab", 8},
	}
	for _, tc := range cases {
		a, b := []byte(tc.a), []byte(tc.b)
		got := colCmpBytesAtWord(a, b, tc.off)
		want := bytes.Compare(a[tc.off:], b[tc.off:])
		if got != want {
			t.Fatalf("tail a=%q b=%q off=%d: got %d want %d", tc.a, tc.b, tc.off, got, want)
		}
	}
}
